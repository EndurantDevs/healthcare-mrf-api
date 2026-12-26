# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Isolated logged-scratch prebuild and atomic adoption for factored composition."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Sequence
from dataclasses import dataclass
from uuid import UUID, uuid4

import asyncpg

from process.network_address_projection import _identifier
from process.network_factored_membership import (
    FACTORED_MEMBERSHIP_TABLE,
    FACTORED_SET_DICT_TABLE,
    _can_try_direct_factored_insert,
    _has_unique_network_set_id_pk,
    _insert_merged_factored_offices,
    _inserted_row_count,
    _is_factored_mem_pk_duplicate,
    _verify_factored_composition,
    create_factored_membership_tables,
    create_factored_office_table,
    factored_stage_membership_relation,
    factored_stage_sets_relation,
    has_c_default_database_collation,
    is_factored_source_stage,
)
from process.network_factored_stage_scratch import (
    _STAGE_SCRATCH_MARKER_TABLE,
    _STAGE_SCRATCH_MERGED_TABLE,
    sweep_orphaned_factored_stage_schemas,
)
from process.network_phase_transactions import (
    build_settings_scope,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
)
from process.network_provider_only_projection import TABLE_NAME as PROVIDER_ONLY_TABLE
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)

_SCRATCH_SCHEMA_PREFIX = "factored_build_scratch_"
_SCRATCH_SCHEMA_PATTERN = r"^factored_build_scratch_[0-9a-f]{32}$"
_SCRATCH_LOCK_PREFIX = "factored_build_scratch:"
_CANDIDATE_LOCK_PREFIX = "factored_build_candidate:"
_SCRATCH_MARKER_TABLE = "_factored_build_scratch_v1"
_MAX_LOCK_ATTEMPTS = 4
_SWEEP_SCAN_LIMIT = 256
_SWEEP_MAX_DROPS = 8
_INDEX_WORKER_COUNT = 3
_ALLOWED_SCRATCH_TABLES = frozenset(
    {_SCRATCH_MARKER_TABLE, FACTORED_SET_DICT_TABLE, FACTORED_MEMBERSHIP_TABLE, PROVIDER_ONLY_TABLE}
)
_ALLOWED_SCRATCH_INDEXES = frozenset(
    {
        f"{FACTORED_SET_DICT_TABLE}_pkey",
        f"{FACTORED_SET_DICT_TABLE}_network_ids_idx",
        f"{FACTORED_MEMBERSHIP_TABLE}_pkey",
        f"{FACTORED_MEMBERSHIP_TABLE}_set_provider_idx",
        f"{FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx",
        f"{PROVIDER_ONLY_TABLE}_pkey",
    }
)
_PROVIDER_ONLY_OVERLAP_SETTINGS = (
    ("maintenance_work_mem", "2GB"),
    ("max_parallel_maintenance_workers", "3"),
)


@dataclass(frozen=True, slots=True)
class _IndexBuildJob:
    name: str
    index_name: str
    statement: str
    extra_settings: tuple[tuple[str, str], ...]
    table_name: str
    is_mem_pk: bool = False


@dataclass(frozen=True, slots=True)
class PrebuiltFactoredComposition:
    """Isolated logged scratch tables ready for atomic SET SCHEMA adoption."""

    schema_name: str
    lock_key: str
    candidate_lock_key: str
    candidate_id: str
    candidate_schema: str
    approved_revision: int
    approved_generation: str
    inventory_recipes_sha256: str
    inventory_entries_sha256: str
    source_generation_sha256: str
    stage_identity: tuple
    stage_scratch: object = None


@dataclass(frozen=True, slots=True)
class _PreflightContext:
    recipes: tuple
    approved: object
    inventory_recipes_sha256: str
    inventory_entries_sha256: str
    source_generation_sha256: str
    stage_identity: tuple
    stage_scratch: object = None


@dataclass(frozen=True, slots=True)
class _OverlapPlan:
    scratch_schema: str
    copy_target: object
    preflight: _PreflightContext
    source_stage: object
    control_schema: str | None
    has_int_gin: bool
    is_direct_insert: bool
    direct_insert_elapsed: float
    direct_inserted_rows: int | None
    is_reusing_stage_scratch: bool = False
    should_build_provider_c_index: bool = False
    provider_only_settings: tuple[tuple[str, str], ...] = _PROVIDER_ONLY_OVERLAP_SETTINGS


class _PoolDuplicateDetected(Exception):
    """Internal sentinel raised inside the index pool when direct-insert PK hits 23505."""


def _is_idle_asyncpg(connection) -> bool:
    from process.network_phase_transactions import is_live_asyncpg_in_transaction, is_open_live_asyncpg_connection

    return is_open_live_asyncpg_connection(connection) and not is_live_asyncpg_in_transaction(connection)


async def _reset_aborted_transaction(connection) -> None:
    from process.network_phase_transactions import is_live_asyncpg_in_transaction

    if is_live_asyncpg_in_transaction(connection):
        with contextlib.suppress(Exception):
            await connection.execute("ROLLBACK")


def _source_stage_identity(source_stage) -> tuple:
    mappings = getattr(getattr(source_stage, "office_matches", None), "mappings", ())
    provider_only_relations = tuple(mapping.relation("provider_only") for mapping in mappings)
    native_stages = getattr(source_stage, "native_provider_stages", ())
    native_identities = tuple(
        (native.recipe_sha256, native.capture_sha256, native.provider_only_table) for native in native_stages
    )
    carried_po = getattr(getattr(source_stage, "network_preservation", None), "provider_only_table", None)
    scratch_schema = getattr(getattr(source_stage, "factored_scratch", None), "schema_name", None)
    po_spool_token = getattr(getattr(source_stage, "provider_only_spool", None), "token", None)
    po_carry = getattr(source_stage, "provider_only_carry", None)
    po_carry_id = (
        None
        if po_carry is None
        else (po_carry.predecessor_generation, po_carry.predecessor_candidate_id, po_carry.excluded_clean_network_ids)
    )
    return (
        source_stage.table_name,
        source_stage.factored_sets_table,
        scratch_schema,
        provider_only_relations,
        native_identities,
        carried_po,
        po_spool_token,
        po_carry_id,
    )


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


async def _has_dropped_orphan_scratch_schema(connection, schema_name: str) -> bool:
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
    except asyncpg.PostgresError, TimeoutError:
        return False


async def sweep_orphaned_factored_build_schemas(
    connection, *, max_drops: int = _SWEEP_MAX_DROPS, deadline_seconds: float = 4.0
) -> int:
    """Drop up to max_drops abandoned factored build scratch schemas outside any transaction."""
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
        if dropped_count >= max_drops or time.monotonic() >= deadline:
            break
        if not _is_idle_asyncpg(connection):
            break
        if await _has_dropped_orphan_scratch_schema(connection, str(candidate_row["nspname"])):
            dropped_count += 1
        else:
            skipped_count += 1
    if dropped_count or skipped_count:
        logger.info("factored_build_scratch_sweep dropped=%d skipped=%d", dropped_count, skipped_count)
    return dropped_count


async def _unlock_advisory_key(connection, lock_key: str) -> None:
    from process.network_phase_transactions import is_open_live_asyncpg_connection

    if not is_open_live_asyncpg_connection(connection):
        return
    await _reset_aborted_transaction(connection)
    try:
        await connection.fetchval("SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", lock_key)
    except Exception as error:
        logger.warning("factored_build_scratch_unlock_failed key=%s error=%s", lock_key, type(error).__name__)


async def _has_acquired_advisory_lock(connection, lock_key: str) -> bool:
    acquired_flags = [False]

    async def _has_acquired() -> bool:
        is_locked = bool(
            await connection.fetchval(
                "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", lock_key
            )
        )
        acquired_flags[0] = is_locked
        return is_locked

    try:
        return await drain_operation(_has_acquired(), preserve_cancellation=True)
    except BaseException:
        if acquired_flags[0]:
            await drain_operation(_unlock_advisory_key(connection, lock_key), preserve_cancellation=True)
        raise


async def _acquire_scratch_locks(connection, candidate_id: str) -> tuple[str, str, str] | None:
    candidate_lock_key = _CANDIDATE_LOCK_PREFIX + candidate_id
    if not await _has_acquired_advisory_lock(connection, candidate_lock_key):
        return None
    try:
        for _ in range(_MAX_LOCK_ATTEMPTS):
            schema_name = _SCRATCH_SCHEMA_PREFIX + uuid4().hex
            lock_key = _SCRATCH_LOCK_PREFIX + schema_name
            if await _has_acquired_advisory_lock(connection, lock_key):
                return schema_name, lock_key, candidate_lock_key
    except BaseException:
        await drain_operation(_unlock_advisory_key(connection, candidate_lock_key), preserve_cancellation=True)
        raise
    await drain_operation(_unlock_advisory_key(connection, candidate_lock_key), preserve_cancellation=True)
    return None


async def _drop_scratch_tables_and_schema(connection, schema_name: str) -> None:
    quoted_schema = _identifier(schema_name)
    await connection.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
    try:
        await _cap_sweep_lock_timeout(connection)
        for table_name in (
            PROVIDER_ONLY_TABLE,
            _STAGE_SCRATCH_MERGED_TABLE,
            FACTORED_MEMBERSHIP_TABLE,
            FACTORED_SET_DICT_TABLE,
            _SCRATCH_MARKER_TABLE,
            _STAGE_SCRATCH_MARKER_TABLE,
        ):
            await connection.execute(f"DROP TABLE IF EXISTS {quoted_schema}.{_identifier(table_name)} RESTRICT")
        await connection.execute(f"DROP SCHEMA IF EXISTS {quoted_schema} RESTRICT")
    except BaseException:
        with contextlib.suppress(Exception):
            await connection.execute("ROLLBACK")
        raise
    await connection.execute("COMMIT")


async def cleanup_factored_build_scratch(
    connection,
    schema_name: str,
    lock_key: str,
    *,
    candidate_lock_key: str | None = None,
    stage_scratch: object = None,
) -> None:
    """Drop only known attempt scratch tables and schema, then release both session advisory locks."""

    async def _drop_and_unlock() -> None:
        from process.network_phase_transactions import is_open_live_asyncpg_connection

        if not is_open_live_asyncpg_connection(connection):
            return
        await _reset_aborted_transaction(connection)
        try:
            await _drop_scratch_tables_and_schema(connection, schema_name)
        except Exception as error:
            logger.warning("factored_build_scratch_drop_failed schema=%s error=%s", schema_name, type(error).__name__)
        if stage_scratch is None:
            await _unlock_advisory_key(connection, lock_key)
        else:
            is_absent = False
            try:
                is_absent = bool(
                    await connection.fetchval(
                        "SELECT pg_catalog.to_regnamespace($1::text) IS NULL", _identifier(schema_name)
                    )
                )
            except Exception as error:
                logger.warning(
                    "factored_build_scratch_probe_failed schema=%s error=%s", schema_name, type(error).__name__
                )
            if is_absent:
                await _unlock_advisory_key(connection, lock_key)
                stage_scratch.is_unlocked = True
                stage_scratch.is_released = True
            else:
                logger.warning("factored_build_scratch_unlock_skipped schema=%s reason=schema_present", schema_name)
        if candidate_lock_key is not None:
            await _unlock_advisory_key(connection, candidate_lock_key)

    await drain_operation(_drop_and_unlock(), preserve_cancellation=True)


def _set_dict_index_jobs(target_sets: str, *, has_int_gin: bool) -> tuple[_IndexBuildJob, ...]:
    gin_opclass = " public.gin__int_ops" if has_int_gin else ""
    return (
        _IndexBuildJob(
            name="factored_sets_pk",
            index_name=f"{FACTORED_SET_DICT_TABLE}_pkey",
            statement=(
                f"CREATE UNIQUE INDEX {FACTORED_SET_DICT_TABLE}_pkey "
                f"ON {target_sets} (network_set_id) WITH (fillfactor = 100)"
            ),
            extra_settings=(("maintenance_work_mem", "256MB"), ("max_parallel_maintenance_workers", "0")),
            table_name=FACTORED_SET_DICT_TABLE,
        ),
        _IndexBuildJob(
            name="factored_sets_gin",
            index_name=f"{FACTORED_SET_DICT_TABLE}_network_ids_idx",
            statement=(
                f"CREATE INDEX {FACTORED_SET_DICT_TABLE}_network_ids_idx "
                f"ON {target_sets} USING gin (network_ids{gin_opclass}) WITH (fastupdate = off)"
            ),
            extra_settings=(("maintenance_work_mem", "512MB"), ("max_parallel_maintenance_workers", "1")),
            table_name=FACTORED_SET_DICT_TABLE,
        ),
    )


def _factored_index_jobs(
    scratch_namespace: str,
    *,
    has_int_gin: bool,
    should_include_sets: bool,
    should_build_provider_c_index: bool = False,
) -> tuple[_IndexBuildJob, ...]:
    """Return factored membership and optional set-dictionary index build jobs."""
    target_mem = f"{scratch_namespace}.{FACTORED_MEMBERSHIP_TABLE}"
    target_sets = f"{scratch_namespace}.{FACTORED_SET_DICT_TABLE}"
    pk_workers = "4" if should_build_provider_c_index else "5"
    set_mem = "1GB" if should_build_provider_c_index else "1536MB"
    set_workers = "3" if should_build_provider_c_index else "4"
    jobs: list[_IndexBuildJob] = [
        _IndexBuildJob(
            name="factored_mem_pk",
            index_name=f"{FACTORED_MEMBERSHIP_TABLE}_pkey",
            statement=(
                f"CREATE UNIQUE INDEX {FACTORED_MEMBERSHIP_TABLE}_pkey "
                f"ON {target_mem} (provider_system,provider_id,location_id,network_set_id) WITH (fillfactor = 100)"
            ),
            extra_settings=(("maintenance_work_mem", "2GB"), ("max_parallel_maintenance_workers", pk_workers)),
            table_name=FACTORED_MEMBERSHIP_TABLE,
            is_mem_pk=True,
        ),
        _IndexBuildJob(
            name="factored_mem_set_idx",
            index_name=f"{FACTORED_MEMBERSHIP_TABLE}_set_provider_idx",
            statement=(
                f"CREATE INDEX {FACTORED_MEMBERSHIP_TABLE}_set_provider_idx "
                f"ON {target_mem} (network_set_id, provider_system, provider_id) WITH (fillfactor = 100)"
            ),
            extra_settings=(("maintenance_work_mem", set_mem), ("max_parallel_maintenance_workers", set_workers)),
            table_name=FACTORED_MEMBERSHIP_TABLE,
        ),
    ]
    if should_build_provider_c_index:
        jobs.append(
            _IndexBuildJob(
                name="factored_mem_prov_idx",
                index_name=f"{FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx",
                statement=(
                    f"CREATE INDEX {FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx "
                    f'ON {target_mem} (provider_system COLLATE "C", provider_id COLLATE "C", network_set_id) '
                    "WITH (fillfactor = 100)"
                ),
                extra_settings=(("maintenance_work_mem", "1GB"), ("max_parallel_maintenance_workers", "3")),
                table_name=FACTORED_MEMBERSHIP_TABLE,
            )
        )
    if should_include_sets:
        jobs.extend(_set_dict_index_jobs(target_sets, has_int_gin=has_int_gin))
    return tuple(jobs)


async def _execute_index_job(
    worker_conn,
    job: _IndexBuildJob,
    *,
    scratch_schema: str,
    should_allow_mem_pk_duplicate: bool,
    duplicate_event: asyncio.Event | None = None,
) -> None:
    started = time.monotonic()
    try:
        async with worker_conn.transaction():
            await disable_coordinator_timeouts(worker_conn)
            await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
            async with build_settings_scope(worker_conn, extra_settings=job.extra_settings):
                await worker_conn.execute(job.statement)
    except Exception as error:
        if job.is_mem_pk and should_allow_mem_pk_duplicate and _is_factored_mem_pk_duplicate(error, scratch_schema):
            if duplicate_event is not None:
                duplicate_event.set()
            log_substep_elapsed(
                "factored_mem_pk",
                time.monotonic() - started,
                outcome="duplicate_fallback",
                metrics={"direct": 1, "parallel": 1},
            )
            raise _PoolDuplicateDetected from error
        raise
    metrics_by_name = {"parallel": 1, **({"direct": int(should_allow_mem_pk_duplicate)} if job.is_mem_pk else {})}
    log_substep_elapsed(job.name, time.monotonic() - started, metrics=metrics_by_name)


async def _run_factored_index_pool(
    pool,
    jobs: Sequence[_IndexBuildJob],
    *,
    scratch_schema: str,
    should_allow_mem_pk_duplicate: bool,
) -> str:
    """Run factored index jobs across workers, raising bare worker exceptions outside except*."""
    queue: asyncio.Queue[_IndexBuildJob] = asyncio.Queue()
    for job in jobs:
        queue.put_nowait(job)
    completed_jobs: list[str] = []
    duplicate_event = asyncio.Event()
    worker_count = max(1, min(_INDEX_WORKER_COUNT, len(jobs)))

    async def _worker() -> None:
        try:
            async with pool.acquire() as worker_conn:
                while True:
                    try:
                        job = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    await _execute_index_job(
                        worker_conn,
                        job,
                        scratch_schema=scratch_schema,
                        should_allow_mem_pk_duplicate=should_allow_mem_pk_duplicate,
                        duplicate_event=duplicate_event,
                    )
                    completed_jobs.append(job.name)
        except asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError:
            current = asyncio.current_task()
            if duplicate_event.is_set() and current is not None and current.cancelling() > 0:
                raise asyncio.CancelledError from None
            raise

    is_duplicate = False
    failure: Exception | None = None
    try:
        async with asyncio.TaskGroup() as group:
            for _ in range(worker_count):
                group.create_task(_worker())
    except* _PoolDuplicateDetected:
        is_duplicate = True
    except* Exception as exc_group:
        failure = exc_group.exceptions[0]
        if len(exc_group.exceptions) > 1:
            logger.warning("factored_index_pool_multiple_failures count=%d", len(exc_group.exceptions))
    if failure is not None:
        raise failure
    if is_duplicate:
        return "duplicate_fallback"
    if len(completed_jobs) != len(jobs):
        raise RuntimeError(f"Parallel factored index queue built {len(completed_jobs)} of {len(jobs)} indexes")
    return "ok"


async def _load_open_candidate_for_prebuild(connection, copy_target, namespace: str) -> dict | None:
    candidate_record = await connection.fetchrow(
        f"SELECT * FROM {namespace}.network_membership_candidate WHERE candidate_id=$1",
        UUID(copy_target.candidate_id),
    )
    if (
        candidate_record is None
        or candidate_record["state"] != "open"
        or candidate_record["accepted_rows"]
        or candidate_record["schema_name"] != copy_target.schema_name
        or any(
            str(candidate_record[field]) != getattr(copy_target, field)
            for field in ("dataset_id", "schema_id", "producer_id", "candidate_id")
        )
    ):
        logger.info("factored_prebuild_skipped reason=candidate_not_open_empty")
        return None
    if await connection.fetchval(
        "SELECT to_regclass($1) IS NOT NULL", f"{_identifier(copy_target.schema_name)}.{PROVIDER_ONLY_TABLE}"
    ):
        logger.info("factored_prebuild_skipped reason=provider_only_exists")
        return None
    return dict(candidate_record)


async def _load_preflight_metadata(
    connection, copy_target, control_schema, source_stage, command_stage
) -> _PreflightContext | None:
    """Read open factored candidate, inventory, and approval scope in one snapshot."""
    from process.network_approved_membership_source import pin_retained_approved_membership_source
    from process.network_membership_candidate_lifecycle import _control_namespace
    from process.registry_source_contribution_store import _inventory_source_metadata
    from process.registry_source_inventory_store import _registered_inventory_entries
    from process.registry_source_retention import verify_registry_source_retention

    namespace = _control_namespace(control_schema)
    async with connection.transaction(isolation="repeatable_read"):
        candidate_by_field = await _load_open_candidate_for_prebuild(connection, copy_target, namespace)
        if candidate_by_field is None:
            return None
        retention = verify_registry_source_retention(candidate_by_field)
        if (
            retention is None
            or retention.get("revision") != 3
            or retention.get("source_generation_sha256") != getattr(source_stage, "generation_sha256", None)
            or retention.get("source_rows") != getattr(source_stage, "membership_rows", None)
        ):
            logger.info("factored_prebuild_skipped reason=retention_mismatch")
            return None
        entries = await _registered_inventory_entries(
            connection, copy_target, candidate_by_field, control_schema=control_schema
        )
        if entries is None:
            logger.info("factored_prebuild_skipped reason=no_inventory_entries")
            return None
        root, recipes, _descriptors = _inventory_source_metadata(candidate_by_field, entries)
        if root is None:
            logger.info("factored_prebuild_skipped reason=no_inventory_root")
            return None
        approved = await pin_retained_approved_membership_source(
            connection,
            approved_revision=candidate_by_field["approved_custom_revision"],
            control_schema=control_schema,
        )
    command_source = getattr(command_stage, "source", None)
    if command_source is not None and (approved.approved_revision, approved.generation_id) != (
        command_source.approved_revision,
        command_source.generation_id,
    ):
        logger.info("factored_prebuild_skipped reason=command_source_mismatch")
        return None
    return _PreflightContext(
        recipes=tuple(recipes),
        approved=approved,
        inventory_recipes_sha256=root.recipes_sha256,
        inventory_entries_sha256=root.entries_sha256,
        source_generation_sha256=str(retention["source_generation_sha256"]),
        stage_identity=_source_stage_identity(source_stage),
    )


async def _preflight_scratch_context(
    connection, copy_target, control_schema, source_stage, command_stage
) -> _PreflightContext | None:
    from process.registry_typed_source_stage import is_typed_source_stage

    if not is_factored_source_stage(source_stage) or not is_typed_source_stage(source_stage):
        logger.info("factored_prebuild_skipped reason=stage_not_eligible")
        return None
    if command_stage.add_rows != 0 or command_stage.remove_rows != 0:
        logger.info("factored_prebuild_skipped reason=nonzero_commands")
        return None
    if source_stage.office_matches.legacy_stages:
        logger.info("factored_prebuild_skipped reason=legacy_stages_present")
        return None
    can_create = await connection.fetchval(
        "SELECT pg_catalog.has_database_privilege(current_user, pg_catalog.current_database(), 'CREATE')"
    )
    if can_create is not True:
        logger.info("factored_prebuild_skipped reason=no_create_privilege")
        return None
    stage_scratch = getattr(source_stage, "factored_scratch", None)
    if stage_scratch is not None and stage_scratch.is_released:
        logger.info("factored_prebuild_skipped reason=stage_tables_missing")
        return None
    for stage_relation in (
        factored_stage_membership_relation(source_stage),
        factored_stage_sets_relation(source_stage),
    ):
        if not await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", stage_relation):
            logger.info("factored_prebuild_skipped reason=stage_tables_missing")
            return None
    try:
        return await _load_preflight_metadata(connection, copy_target, control_schema, source_stage, command_stage)
    except (ValueError, TypeError, AttributeError) as error:
        logger.info("factored_prebuild_skipped reason=metadata_invalid error=%s", type(error).__name__)
        return None


async def _has_int_gin_opclass(connection) -> bool:
    return bool(
        await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_opclass c JOIN pg_namespace n ON n.oid=c.opcnamespace "
            "WHERE n.nspname='public' AND c.opcname='gin__int_ops')"
        )
    )


async def _populate_scratch_factored_heaps(
    connection, scratch_namespace: str, candidate_id: str, source_stage, *, is_direct_insert: bool
) -> tuple[bool, float, int | None]:
    source_sets = factored_stage_sets_relation(source_stage)
    source_mem = factored_stage_membership_relation(source_stage)
    target_sets = f"{scratch_namespace}.{FACTORED_SET_DICT_TABLE}"
    target_mem = f"{scratch_namespace}.{FACTORED_MEMBERSHIP_TABLE}"
    async with connection.transaction(isolation="read_committed"):
        await disable_coordinator_timeouts(connection)
        await connection.execute(f"CREATE SCHEMA {scratch_namespace}")
        await connection.execute(
            f"CREATE TABLE {scratch_namespace}.{_SCRATCH_MARKER_TABLE} (candidate_id uuid NOT NULL)"
        )
        await connection.execute(
            f"INSERT INTO {scratch_namespace}.{_SCRATCH_MARKER_TABLE}(candidate_id) VALUES ($1)",
            UUID(candidate_id),
        )
        await create_factored_membership_tables(connection, scratch_namespace)
        has_int_gin = await _has_int_gin_opclass(connection)
        async with build_settings_scope(
            connection, extra_settings=(("work_mem", "1GB"), ("hash_mem_multiplier", "4.0"))
        ):
            started = time.monotonic()
            await connection.execute(
                f"INSERT INTO {target_sets}(network_set_id,network_ids) "
                f"SELECT network_set_id,network_ids FROM {source_sets}"
            )
            log_substep_elapsed("factored_sets_insert", time.monotonic() - started)
            if is_direct_insert:
                insert_started = time.monotonic()
                status = await connection.execute(
                    f"INSERT INTO {target_mem}(provider_system,provider_id,location_id,network_set_id,membership_rows) "
                    f"SELECT provider_system,provider_id,location_id,network_set_id,membership_rows FROM {source_mem}"
                )
                return has_int_gin, time.monotonic() - insert_started, _inserted_row_count(status)
            await _insert_merged_factored_offices(connection, source_mem, target_mem)
    return has_int_gin, 0.0, None


async def _existing_valid_sets_indexes(connection, scratch_namespace: str) -> set[str]:
    target_sets = f"{scratch_namespace}.{FACTORED_SET_DICT_TABLE}"
    index_rows = await connection.fetch(
        """SELECT ic.relname AS index_name, i.indisvalid AND i.indisready AND i.indislive AS is_ready
           FROM pg_catalog.pg_index i
           JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
           WHERE i.indrelid = to_regclass($1)""",
        target_sets,
    )
    ready_names: set[str] = set()
    for index_entry in index_rows:
        index_name = str(index_entry["index_name"])
        if index_entry["is_ready"]:
            ready_names.add(index_name)
        else:
            await connection.execute(f"DROP INDEX IF EXISTS {scratch_namespace}.{_identifier(index_name)}")
    return ready_names


async def _rebuild_scratch_factored_offices_after_duplicate(
    connection,
    pool,
    scratch_schema: str,
    source_stage,
    *,
    has_int_gin: bool,
    is_reusing_stage_scratch: bool = False,
    should_build_provider_c_index: bool = False,
) -> None:
    scratch_namespace = _identifier(scratch_schema)
    target_mem = f"{scratch_namespace}.{FACTORED_MEMBERSHIP_TABLE}"
    async with connection.transaction(isolation="read_committed"):
        await disable_coordinator_timeouts(connection)
        if is_reusing_stage_scratch:
            merged_mem = f"{scratch_namespace}.{_STAGE_SCRATCH_MERGED_TABLE}"
            await connection.execute(f"DROP TABLE IF EXISTS {merged_mem} RESTRICT")
            await create_factored_office_table(connection, scratch_namespace, table_name=_STAGE_SCRATCH_MERGED_TABLE)
            async with build_settings_scope(
                connection, extra_settings=(("work_mem", "1GB"), ("hash_mem_multiplier", "4.0"))
            ):
                await _insert_merged_factored_offices(connection, target_mem, merged_mem)
            await connection.execute(f"DROP TABLE {target_mem} RESTRICT")
            await connection.execute(f"ALTER TABLE {merged_mem} RENAME TO {FACTORED_MEMBERSHIP_TABLE}")
        else:
            source_mem = factored_stage_membership_relation(source_stage)
            await connection.execute(f"DROP TABLE {target_mem} RESTRICT")
            await create_factored_office_table(connection, scratch_namespace)
            async with build_settings_scope(
                connection, extra_settings=(("work_mem", "1GB"), ("hash_mem_multiplier", "4.0"))
            ):
                await _insert_merged_factored_offices(connection, source_mem, target_mem)
        ready_sets_indexes = await _existing_valid_sets_indexes(connection, scratch_namespace)
    remaining_jobs = tuple(
        job
        for job in _factored_index_jobs(
            scratch_namespace,
            has_int_gin=has_int_gin,
            should_include_sets=True,
            should_build_provider_c_index=should_build_provider_c_index,
        )
        if job.table_name == FACTORED_MEMBERSHIP_TABLE or job.index_name not in ready_sets_indexes
    )
    outcome = await _run_factored_index_pool(
        pool, remaining_jobs, scratch_schema=scratch_schema, should_allow_mem_pk_duplicate=False
    )
    if outcome != "ok":
        raise RuntimeError(f"Unexpected fallback factored index outcome: {outcome}")


async def _finalize_scratch_factored_tables(connection, scratch_namespace: str) -> None:
    target_sets = f"{scratch_namespace}.{FACTORED_SET_DICT_TABLE}"
    target_mem = f"{scratch_namespace}.{FACTORED_MEMBERSHIP_TABLE}"
    async with connection.transaction(isolation="read_committed"):
        await disable_coordinator_timeouts(connection)
        await connection.execute(
            f"ALTER TABLE {target_sets} ADD PRIMARY KEY USING INDEX {FACTORED_SET_DICT_TABLE}_pkey"
        )
        await connection.execute(
            f"ALTER TABLE {target_mem} ADD PRIMARY KEY USING INDEX {FACTORED_MEMBERSHIP_TABLE}_pkey"
        )
        started = time.monotonic()
        await connection.execute(f"ANALYZE {target_sets}")
        await connection.execute(f"ANALYZE {target_mem}")
        log_substep_elapsed("factored_analyze", time.monotonic() - started)


async def _cancel_and_drain_tasks(*tasks: asyncio.Task) -> None:
    for task in tasks:
        if not task.done():
            task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def _supervise_overlapped_tasks(index_task: asyncio.Task[str], provider_task: asyncio.Task[None]) -> str:
    """Await both tasks with fail-fast cancellation on any fatal error, preserving primary exceptions."""
    try:
        done_tasks, _pending = await asyncio.wait({index_task, provider_task}, return_when=asyncio.FIRST_COMPLETED)
        if index_task in done_tasks:
            index_error = (
                index_task.exception()
                if not index_task.cancelled()
                else RuntimeError("Parallel factored index queue was cancelled")
            )
            if index_error is not None:
                await drain_operation(_cancel_and_drain_tasks(provider_task), preserve_cancellation=True)
                raise index_error
            await provider_task
            return index_task.result()
        provider_error = (
            provider_task.exception()
            if not provider_task.cancelled()
            else RuntimeError("Provider-only preparation task was cancelled")
        )
        if provider_error is not None:
            await drain_operation(_cancel_and_drain_tasks(index_task), preserve_cancellation=True)
            raise provider_error
        return await index_task
    except BaseException as error:
        await drain_operation(_cancel_and_drain_tasks(provider_task, index_task), preserve_cancellation=True)
        if isinstance(error, asyncio.CancelledError):
            current = asyncio.current_task()
            if current is None or current.cancelling() == 0:
                raise RuntimeError("Parallel factored prebuild task was cancelled") from None
        raise


async def _run_overlapped_indexes_and_provider_only(connection, pool, plan: _OverlapPlan) -> None:
    from process.network_provider_only_projection import prepare_scratch_typed_provider_only

    scratch_namespace = _identifier(plan.scratch_schema)
    jobs = _factored_index_jobs(
        scratch_namespace,
        has_int_gin=plan.has_int_gin,
        should_include_sets=True,
        should_build_provider_c_index=plan.should_build_provider_c_index,
    )

    async def _run_provider_only() -> None:
        async with connection.transaction(isolation="repeatable_read"):
            await disable_coordinator_timeouts(connection)
            await prepare_scratch_typed_provider_only(connection, plan)

    index_task = asyncio.create_task(
        _run_factored_index_pool(
            pool,
            jobs,
            scratch_schema=plan.scratch_schema,
            should_allow_mem_pk_duplicate=plan.is_direct_insert,
        )
    )
    provider_task = asyncio.create_task(_run_provider_only())
    outcome = await _supervise_overlapped_tasks(index_task, provider_task)
    if outcome == "duplicate_fallback":
        await _rebuild_scratch_factored_offices_after_duplicate(
            connection,
            pool,
            plan.scratch_schema,
            plan.source_stage,
            has_int_gin=plan.has_int_gin,
            is_reusing_stage_scratch=plan.is_reusing_stage_scratch,
            should_build_provider_c_index=plan.should_build_provider_c_index,
        )
    elif plan.is_direct_insert:
        metrics_by_name = {
            "direct": 1,
            "reused_stage": int(plan.is_reusing_stage_scratch),
            **({"rows": plan.direct_inserted_rows} if plan.direct_inserted_rows is not None else {}),
        }
        log_substep_elapsed("factored_merge", plan.direct_insert_elapsed, metrics=metrics_by_name)


async def _run_overlap_and_finalize(connection, pool_factory, overlap_plan: _OverlapPlan) -> None:
    async with pool_factory(max_workers=_INDEX_WORKER_COUNT) as pool:
        await _run_overlapped_indexes_and_provider_only(connection, pool, overlap_plan)
    await _finalize_scratch_factored_tables(connection, _identifier(overlap_plan.scratch_schema))


def _prebuilt_descriptor(
    acquired_entry: tuple[str, str, str], copy_target, preflight: _PreflightContext, *, stage_scratch: object = None
) -> PrebuiltFactoredComposition:
    scratch_schema, lock_key, candidate_lock_key = acquired_entry
    return PrebuiltFactoredComposition(
        schema_name=scratch_schema,
        lock_key=lock_key,
        candidate_lock_key=candidate_lock_key,
        candidate_id=copy_target.candidate_id,
        candidate_schema=copy_target.schema_name,
        approved_revision=preflight.approved.approved_revision,
        approved_generation=preflight.approved.generation_id,
        inventory_recipes_sha256=preflight.inventory_recipes_sha256,
        inventory_entries_sha256=preflight.inventory_entries_sha256,
        source_generation_sha256=preflight.source_generation_sha256,
        stage_identity=preflight.stage_identity,
        stage_scratch=stage_scratch,
    )


def _reusable_stage_scratch(source_stage, *, is_direct_insert: bool):
    stage_scratch = getattr(source_stage, "factored_scratch", None)
    if (
        is_direct_insert
        and stage_scratch is not None
        and not stage_scratch.is_adopted
        and not stage_scratch.is_released
        and not stage_scratch.has_mutated_rows
    ):
        return stage_scratch
    return None


async def _prepare_prebuild_scratch(connection, copy_target, source_stage, *, is_direct_insert: bool):
    reused_scratch = _reusable_stage_scratch(source_stage, is_direct_insert=is_direct_insert)
    if reused_scratch is not None:
        candidate_lock_key = _CANDIDATE_LOCK_PREFIX + copy_target.candidate_id
        if not await _has_acquired_advisory_lock(connection, candidate_lock_key):
            logger.info("factored_prebuild_skipped reason=lock_contended")
            return None
        return (reused_scratch.schema_name, reused_scratch.lock_key, candidate_lock_key), reused_scratch
    acquired_entry = await _acquire_scratch_locks(connection, copy_target.candidate_id)
    if acquired_entry is None:
        logger.info("factored_prebuild_skipped reason=lock_contended")
        return None
    return acquired_entry, None


async def _sweep_orphaned_factored_schemas(connection, source_stage) -> None:
    active_stage_scratch = getattr(source_stage, "factored_scratch", None)
    excluded_stage_schemas = (
        frozenset({active_stage_scratch.schema_name}) if active_stage_scratch is not None else frozenset()
    )
    try:
        await sweep_orphaned_factored_build_schemas(connection)
        await sweep_orphaned_factored_stage_schemas(connection, exclude_schemas=excluded_stage_schemas)
    except (asyncpg.PostgresError, TimeoutError) as error:
        logger.warning("factored_build_scratch_sweep_failed error=%s", type(error).__name__)


async def _prepare_prebuild_heaps(
    connection, scratch_schema: str, candidate_id: str, source_stage, *, is_direct_insert: bool, is_reusing: bool
) -> tuple[bool, float, int | None]:
    if is_reusing:
        return await _has_int_gin_opclass(connection), 0.0, None
    return await _populate_scratch_factored_heaps(
        connection,
        _identifier(scratch_schema),
        candidate_id,
        source_stage,
        is_direct_insert=is_direct_insert,
    )


async def prebuild_factored_composition_scratch(
    connection, copy_target, control_schema, source_stage, command_stage
) -> PrebuiltFactoredComposition | None:
    """Build factored indexes in parallel with coordinator provider-only prep in an isolated scratch schema."""
    if not _is_idle_asyncpg(connection):
        logger.info("factored_prebuild_skipped reason=no_pool_or_not_idle")
        return None
    await _sweep_orphaned_factored_schemas(connection, source_stage)
    pool_factory = current_worker_pool_factory()
    if pool_factory is None:
        logger.info("factored_prebuild_skipped reason=no_pool_or_not_idle")
        return None
    preflight = await _preflight_scratch_context(connection, copy_target, control_schema, source_stage, command_stage)
    if preflight is None:
        return None
    is_direct_insert = _can_try_direct_factored_insert(connection, source_stage)
    prepared_locks = await _prepare_prebuild_scratch(
        connection, copy_target, source_stage, is_direct_insert=is_direct_insert
    )
    if prepared_locks is None:
        return None
    acquired_entry, reused_scratch = prepared_locks
    scratch_schema, lock_key, candidate_lock_key = acquired_entry
    is_reusing_stage_scratch = reused_scratch is not None
    try:
        has_int_gin, direct_elapsed, direct_rows = await _prepare_prebuild_heaps(
            connection,
            scratch_schema,
            copy_target.candidate_id,
            source_stage,
            is_direct_insert=is_direct_insert,
            is_reusing=is_reusing_stage_scratch,
        )
        overlap_plan = _OverlapPlan(
            scratch_schema,
            copy_target,
            preflight,
            source_stage,
            control_schema,
            has_int_gin,
            is_direct_insert,
            direct_elapsed,
            direct_rows,
            is_reusing_stage_scratch=is_reusing_stage_scratch,
            should_build_provider_c_index=not await has_c_default_database_collation(connection),
        )
        await _run_overlap_and_finalize(connection, pool_factory, overlap_plan)
    except BaseException:
        await cleanup_factored_build_scratch(
            connection,
            scratch_schema,
            lock_key,
            candidate_lock_key=candidate_lock_key,
            stage_scratch=reused_scratch,
        )
        raise
    return _prebuilt_descriptor(acquired_entry, copy_target, preflight, stage_scratch=reused_scratch)


async def has_adopted_prebuilt_factored_composition(
    connection, copy_target, prebuilt: PrebuiltFactoredComposition, source_stage, command_stage, receipt
) -> bool:
    """Atomically adopt prebuilt factored tables if identity matches; return whether adoption occurred."""
    from process.registry_source_retention import (
        ADDED_MEMBERSHIP_TABLE,
        SUPPRESSED_SOURCE_TABLE,
        RegistrySourceRetentionError,
    )

    if command_stage.add_rows != 0 or command_stage.remove_rows != 0:
        raise RegistrySourceRetentionError("registry_composition_factored_commands_unsupported")
    if receipt.get("suppressed_source_rows", 0) != 0 or receipt.get("add_rows", 0) != 0:
        raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")
    command_source = getattr(command_stage, "source", None)
    if (
        source_stage is None
        or prebuilt.candidate_id != copy_target.candidate_id
        or prebuilt.candidate_schema != copy_target.schema_name
        or prebuilt.source_generation_sha256 != receipt.get("source_generation_sha256")
        or _source_stage_identity(source_stage) != prebuilt.stage_identity
        or (
            command_source is not None
            and (prebuilt.approved_revision, prebuilt.approved_generation)
            != (command_source.approved_revision, command_source.generation_id)
        )
    ):
        logger.info("factored_prebuild_adoption_skipped reason=identity_mismatch")
        return False
    candidate_ns = _identifier(copy_target.schema_name)
    scratch_ns = _identifier(prebuilt.schema_name)
    target_sets = f"{candidate_ns}.{FACTORED_SET_DICT_TABLE}"
    target_mem = f"{candidate_ns}.{FACTORED_MEMBERSHIP_TABLE}"
    suppressed_rel = f"{candidate_ns}.{SUPPRESSED_SOURCE_TABLE}"
    added_rel = f"{candidate_ns}.{ADDED_MEMBERSHIP_TABLE}"
    await connection.execute(
        f"LOCK TABLE {target_mem},{target_sets},{suppressed_rel},{added_rel} IN ACCESS EXCLUSIVE MODE"
    )
    for table_relation in (target_mem, target_sets, suppressed_rel, added_rel):
        if await connection.fetchval(f"SELECT EXISTS(SELECT FROM {table_relation})"):
            raise RegistrySourceRetentionError("registry_composition_effective_not_empty")
    await connection.execute(f"DROP TABLE {target_mem}, {target_sets} RESTRICT")
    await connection.execute(f"ALTER TABLE {scratch_ns}.{FACTORED_SET_DICT_TABLE} SET SCHEMA {candidate_ns}")
    await connection.execute(f"ALTER TABLE {scratch_ns}.{FACTORED_MEMBERSHIP_TABLE} SET SCHEMA {candidate_ns}")
    from process.network_phase_transactions import is_open_live_asyncpg_connection

    if is_open_live_asyncpg_connection(connection) and not await _has_unique_network_set_id_pk(connection, target_sets):
        raise RegistrySourceRetentionError("registry_composition_command_accounting_invalid")
    async with build_settings_scope(connection):
        await _verify_factored_composition(connection, target_mem, target_sets, receipt)
    if prebuilt.stage_scratch is not None:
        prebuilt.stage_scratch.adopted_schema = copy_target.schema_name
        prebuilt.stage_scratch.is_adopted = True
    return True

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Isolated logged-scratch storage for Stage 4 factored membership accumulation and direct adoption."""

from __future__ import annotations

import contextlib
import logging
import time
from dataclasses import dataclass
from uuid import uuid4

import asyncpg

from process.network_address_projection import _identifier
from process.network_ctid_waves import is_transaction_read_only
from process.network_factored_membership import (
    FACTORED_MEMBERSHIP_TABLE,
    FACTORED_SET_DICT_TABLE,
    create_factored_membership_tables,
)
from process.network_phase_transactions import (
    can_commit_phase,
    disable_coordinator_timeouts,
    is_phase_owner,
    is_phase_pinned,
    register_phase_rollback_cleanup,
    register_post_phase_cleanup,
)
from process.network_provider_only_projection import TABLE_NAME as PROVIDER_ONLY_TABLE
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)

_STAGE_SCRATCH_SCHEMA_PREFIX = "factored_stage_scratch_"
_STAGE_SCRATCH_SCHEMA_PATTERN = r"^factored_stage_scratch_[0-9a-f]{32}$"
_STAGE_SCRATCH_LOCK_PREFIX = "factored_stage_scratch:"
_STAGE_SCRATCH_MARKER_TABLE = "_factored_stage_scratch_v1"
_MAX_LOCK_ATTEMPTS = 4
_SWEEP_SCAN_LIMIT = 256
_SWEEP_MAX_DROPS = 8
_STAGE_SCRATCH_MERGED_TABLE = "_factored_mem_merged"
_ALLOWED_SCRATCH_TABLES = frozenset(
    {
        _STAGE_SCRATCH_MARKER_TABLE,
        FACTORED_SET_DICT_TABLE,
        FACTORED_MEMBERSHIP_TABLE,
        _STAGE_SCRATCH_MERGED_TABLE,
        PROVIDER_ONLY_TABLE,
    }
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


@dataclass(eq=False)
class FactoredStageScratch:
    """Isolated logged scratch schema holding Stage 4 factored membership and set dictionary heaps."""

    schema_name: str
    lock_key: str
    mem_table: str = FACTORED_MEMBERSHIP_TABLE
    sets_table: str = FACTORED_SET_DICT_TABLE
    has_mutated_rows: bool = False
    adopted_schema: str | None = None
    is_adopted: bool = False
    is_released: bool = False
    is_unlocked: bool = False

    def mem_relation_sql(self) -> str:
        """Return the schema-qualified SQL identifier for the factored office membership heap."""
        if self.adopted_schema is not None:
            return f"{_identifier(self.adopted_schema)}.{_identifier(self.mem_table)}"
        if self.is_released:
            raise RuntimeError("factored_stage_scratch_released")
        return f"{_identifier(self.schema_name)}.{_identifier(self.mem_table)}"

    def sets_relation_sql(self) -> str:
        """Return the schema-qualified SQL identifier for the factored network-set dictionary heap."""
        if self.adopted_schema is not None:
            return f"{_identifier(self.adopted_schema)}.{_identifier(self.sets_table)}"
        if self.is_released:
            raise RuntimeError("factored_stage_scratch_released")
        return f"{_identifier(self.schema_name)}.{_identifier(self.sets_table)}"


def _is_open_asyncpg(connection) -> bool:
    from process.network_phase_transactions import is_open_live_asyncpg_connection

    return is_open_live_asyncpg_connection(connection)


def _is_idle_asyncpg(connection) -> bool:
    from process.network_phase_transactions import is_live_asyncpg_in_transaction

    return _is_open_asyncpg(connection) and not is_live_asyncpg_in_transaction(connection)


async def _reset_aborted_transaction(connection) -> None:
    from process.network_phase_transactions import is_live_asyncpg_in_transaction

    if is_live_asyncpg_in_transaction(connection):
        with contextlib.suppress(Exception):
            await connection.execute("ROLLBACK")


async def _cap_sweep_lock_timeout(connection) -> None:
    current_timeout = await connection.fetchval("SELECT pg_catalog.current_setting('lock_timeout')")
    if current_timeout == "0":
        await connection.execute("SET LOCAL lock_timeout = '250ms'")
        return
    await connection.execute(
        "SELECT CASE WHEN pg_catalog.current_setting('lock_timeout')::interval > interval '250 milliseconds' "
        "THEN pg_catalog.set_config('lock_timeout', '250ms', true) END"
    )


def _is_known_stage_scratch_layout(rel_rows) -> bool:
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
            if relname == _STAGE_SCRATCH_MARKER_TABLE:
                has_marker = True
        elif relkind == "i":
            if relname not in _ALLOWED_SCRATCH_INDEXES:
                return False
        else:
            return False
    return has_marker


async def _has_dropped_orphan_stage_schema(connection, schema_name: str) -> bool:
    quoted_schema = _identifier(schema_name)
    lock_key = _STAGE_SCRATCH_LOCK_PREFIX + schema_name
    try:
        async with connection.transaction(isolation="read_committed"):
            await _cap_sweep_lock_timeout(connection)
            # pg_try_advisory_xact_lock is re-entrant on the holding backend, so skip locks held by this session.
            is_self_held = await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_locks "
                "WHERE pid = pg_catalog.pg_backend_pid() AND locktype = 'advisory' AND objsubid = 1 "
                "AND classid = ((pg_catalog.hashtextextended($1, 0) >> 32) & 4294967295)::oid "
                "AND objid = (pg_catalog.hashtextextended($1, 0) & 4294967295)::oid)",
                lock_key,
            )
            if is_self_held is True:
                return False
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
            if not _is_known_stage_scratch_layout(rel_rows):
                return False
            table_names = sorted(rel_entry["relname"] for rel_entry in rel_rows if rel_entry["relkind"] == "r")
            for table_name in table_names:
                await connection.execute(
                    f"LOCK TABLE ONLY {quoted_schema}.{_identifier(table_name)} IN ACCESS EXCLUSIVE MODE NOWAIT"
                )
            locked_rows = await connection.fetch(rel_sql, namespace_oid)
            if not _is_known_stage_scratch_layout(locked_rows):
                return False
            for table_name in table_names:
                await connection.execute(f"DROP TABLE {quoted_schema}.{_identifier(table_name)} RESTRICT")
            await connection.execute(f"DROP SCHEMA {quoted_schema} RESTRICT")
            return True
    except asyncpg.PostgresError, asyncpg.InterfaceError, TimeoutError, OSError:
        return False


async def sweep_orphaned_factored_stage_schemas(
    connection,
    *,
    max_drops: int = _SWEEP_MAX_DROPS,
    deadline_seconds: float = 4.0,
    exclude_schemas: frozenset[str] = frozenset(),
) -> int:
    """Drop up to max_drops abandoned factored stage scratch schemas outside any transaction."""
    if max_drops <= 0 or not _is_idle_asyncpg(connection):
        return 0
    candidate_rows = await connection.fetch(
        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1 ORDER BY md5(nspname || $2) LIMIT $3",
        _STAGE_SCRATCH_SCHEMA_PATTERN,
        uuid4().hex,
        _SWEEP_SCAN_LIMIT,
    )
    deadline = time.monotonic() + deadline_seconds
    dropped_count = 0
    skipped_count = 0
    for candidate_row in candidate_rows:
        if dropped_count >= max_drops or time.monotonic() >= deadline or not _is_idle_asyncpg(connection):
            break
        schema_name = str(candidate_row["nspname"])
        if schema_name in exclude_schemas:
            skipped_count += 1
            continue
        if await _has_dropped_orphan_stage_schema(connection, schema_name):
            dropped_count += 1
        else:
            skipped_count += 1
    if dropped_count or skipped_count:
        logger.info("factored_stage_scratch_sweep dropped=%d skipped=%d", dropped_count, skipped_count)
    return dropped_count


async def _drop_stage_scratch_safely(connection, schema_name: str) -> None:
    await _reset_aborted_transaction(connection)
    if not _is_idle_asyncpg(connection):
        return
    quoted_schema = _identifier(schema_name)
    with contextlib.suppress(Exception):
        async with connection.transaction(isolation="read_committed"):
            await connection.execute("SET LOCAL lock_timeout = '5s'")
            for table_name in (
                PROVIDER_ONLY_TABLE,
                _STAGE_SCRATCH_MERGED_TABLE,
                FACTORED_MEMBERSHIP_TABLE,
                FACTORED_SET_DICT_TABLE,
                _STAGE_SCRATCH_MARKER_TABLE,
            ):
                await connection.execute(f"DROP TABLE IF EXISTS {quoted_schema}.{_identifier(table_name)} RESTRICT")
            await connection.execute(f"DROP SCHEMA IF EXISTS {quoted_schema} RESTRICT")


async def _unlock_stage_scratch_if_absent(connection, scratch: FactoredStageScratch) -> None:
    """Release the session advisory lock only if the scratch schema has already been dropped."""

    async def _unlock() -> None:
        if scratch.is_unlocked:
            return
        await _reset_aborted_transaction(connection)
        if not _is_idle_asyncpg(connection):
            return
        try:
            is_absent = await connection.fetchval(
                "SELECT pg_catalog.to_regnamespace($1::text) IS NULL", _identifier(scratch.schema_name)
            )
            if is_absent is not True:
                return
            await connection.fetchval(
                "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", scratch.lock_key
            )
            scratch.is_unlocked = True
            scratch.is_released = True
        except Exception as error:
            logger.warning("factored_stage_scratch_unlock_failed error=%s", type(error).__name__)

    await drain_operation(_unlock(), preserve_cancellation=True)


async def _cleanup_and_unlock_stage_scratch(connection, scratch: FactoredStageScratch) -> None:
    """Drop any remaining factored stage scratch schema and release its session advisory lock once absent."""

    async def _drop_and_unlock() -> None:
        if scratch.is_unlocked:
            return
        await _reset_aborted_transaction(connection)
        if not _is_idle_asyncpg(connection):
            logger.warning("factored_stage_scratch_unlock_skipped reason=connection_not_idle")
            return
        try:
            is_absent = await connection.fetchval(
                "SELECT pg_catalog.to_regnamespace($1::text) IS NULL", _identifier(scratch.schema_name)
            )
            if is_absent is not True:
                await _drop_stage_scratch_safely(connection, scratch.schema_name)
                is_absent = await connection.fetchval(
                    "SELECT pg_catalog.to_regnamespace($1::text) IS NULL", _identifier(scratch.schema_name)
                )
            if is_absent is not True:
                logger.warning("factored_stage_scratch_unlock_skipped reason=schema_present")
                return
            await connection.fetchval(
                "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", scratch.lock_key
            )
            scratch.is_unlocked = True
            scratch.is_released = True
        except Exception as error:
            logger.warning("factored_stage_scratch_unlock_failed error=%s", type(error).__name__)

    await drain_operation(_drop_and_unlock(), preserve_cancellation=True)


async def _acquire_stage_scratch_lock(connection) -> FactoredStageScratch | None:
    for _ in range(_MAX_LOCK_ATTEMPTS):
        schema_name = _STAGE_SCRATCH_SCHEMA_PREFIX + uuid4().hex
        lock_key = _STAGE_SCRATCH_LOCK_PREFIX + schema_name
        is_locked = await connection.fetchval(
            "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", lock_key
        )
        if is_locked is True:
            scratch = FactoredStageScratch(schema_name=schema_name, lock_key=lock_key)

            async def _rollback_drop() -> None:
                scratch.adopted_schema = None
                scratch.is_adopted = False
                await _drop_stage_scratch_safely(connection, scratch.schema_name)

            async def _post_phase_release() -> None:
                # Only unlock if already dropped (by rollback or explicit in-tx drop); live handoff
                # schemas stay locked until _complete_composition adopts or drops them.
                await _unlock_stage_scratch_if_absent(connection, scratch)

            register_phase_rollback_cleanup(connection, _rollback_drop)
            register_post_phase_cleanup(connection, _post_phase_release)
            return scratch
    return None


async def _can_use_factored_stage_scratch(connection) -> bool:
    if (
        not _is_open_asyncpg(connection)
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


async def create_factored_stage_scratch(connection) -> FactoredStageScratch | None:
    """Create an isolated logged scratch schema for Stage 4 factored membership accumulation, or return None."""
    if not await _can_use_factored_stage_scratch(connection):
        return None
    scratch = await drain_operation(_acquire_stage_scratch_lock(connection), preserve_cancellation=True)
    if scratch is None:
        return None
    scratch_ns = _identifier(scratch.schema_name)
    await disable_coordinator_timeouts(connection)
    await connection.execute(f"CREATE SCHEMA {scratch_ns}")
    await connection.execute(
        f"CREATE TABLE {scratch_ns}.{_STAGE_SCRATCH_MARKER_TABLE}(id boolean NOT NULL DEFAULT true)"
    )
    await create_factored_membership_tables(connection, scratch_ns)
    return scratch


async def drop_factored_stage_scratch_in_tx(connection, stage) -> None:
    """Drop an unadopted factored stage scratch schema inside the active transaction, or drop and unlock when idle."""
    scratch = getattr(stage, "factored_scratch", None)
    if scratch is None or scratch.is_adopted or scratch.is_unlocked:
        return
    if _is_idle_asyncpg(connection):
        await _cleanup_and_unlock_stage_scratch(connection, scratch)
        return
    if scratch.is_released:
        return
    scratch_ns = _identifier(scratch.schema_name)
    for table_name in (
        PROVIDER_ONLY_TABLE,
        _STAGE_SCRATCH_MERGED_TABLE,
        FACTORED_MEMBERSHIP_TABLE,
        FACTORED_SET_DICT_TABLE,
        _STAGE_SCRATCH_MARKER_TABLE,
    ):
        await connection.execute(f"DROP TABLE IF EXISTS {scratch_ns}.{_identifier(table_name)} RESTRICT")
    await connection.execute(f"DROP SCHEMA IF EXISTS {scratch_ns} RESTRICT")
    scratch.is_released = True
    if is_phase_owner(connection):

        async def _release_after_phase() -> None:
            await _unlock_stage_scratch_if_absent(connection, scratch)

        register_post_phase_cleanup(connection, _release_after_phase)

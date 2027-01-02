# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL advisory lease, snapshot cleanup, and save-task lifecycle for NPI imports."""

from __future__ import annotations

import asyncio
from functools import wraps
from typing import Any

from process.importers.npi.compat import npi_facade
from process.importers.npi.constants import (
    _NPI_CONTROL_TERMINAL_COMMITTED_KEY,
    _NPI_IMPORT_LEASE_DOMAIN,
    _NPI_IMPORT_LEASE_KEY,
    _NPI_PENDING_SAVE_TASKS_KEY,
    _NPI_PRIOR_DATES_SNAPSHOT_KEY,
    NPIPrerequisiteError,
    _NpiImportLease,
)


async def _suppress_lease_manager_exit(manager: Any, error: BaseException) -> None:
    """Best-effort close a failed lease acquisition without masking its error."""
    try:
        await manager.__aexit__(type(error), error, error.__traceback__)
    except BaseException:
        return


async def _acquire_npi_import_lease(context: dict[str, Any]) -> None:
    """Hold one cross-process PostgreSQL session lock through publication."""
    if context.get(_NPI_IMPORT_LEASE_KEY) is not None:
        raise NPIPrerequisiteError("NPI import lease is already held")
    manager = npi_facade().db.acquire_driver()
    connection = await manager.__aenter__()
    try:
        is_locked = await connection.fetchval(
            "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
            _NPI_IMPORT_LEASE_DOMAIN,
        )
        backend_pid = await connection.fetchval("SELECT pg_backend_pid()")
        if is_locked is not True or type(backend_pid) is not int:
            raise NPIPrerequisiteError("Another NPI import is already active")
    except BaseException as error:
        await _suppress_lease_manager_exit(manager, error)
        raise
    context[_NPI_IMPORT_LEASE_KEY] = _NpiImportLease(
        manager=manager,
        connection=connection,
        backend_pid=backend_pid,
    )


async def _assert_npi_import_lease(context: dict[str, Any]) -> None:
    """Require the exact PostgreSQL session that owns the import lease."""
    lease = context.get(_NPI_IMPORT_LEASE_KEY)
    if type(lease) is not _NpiImportLease:
        raise NPIPrerequisiteError("NPI import lease is missing")
    backend_pid = await lease.connection.fetchval("SELECT pg_backend_pid()")
    is_lock_granted = await lease.connection.fetchval(
        """
        WITH lock_key AS (
            SELECT hashtextextended($1, 0)::bigint AS value
        )
        SELECT EXISTS (
            SELECT 1
              FROM pg_catalog.pg_locks AS held_lock, lock_key
             WHERE held_lock.pid = pg_backend_pid()
               AND held_lock.locktype = 'advisory'
               AND held_lock.mode = 'ExclusiveLock'
               AND held_lock.granted
               AND held_lock.database = (
                   SELECT database_record.oid
                     FROM pg_catalog.pg_database AS database_record
                    WHERE database_record.datname = current_database()
               )
               AND held_lock.classid::bigint =
                   ((lock_key.value >> 32) & 4294967295::bigint)
               AND held_lock.objid::bigint =
                   (lock_key.value & 4294967295::bigint)
               AND held_lock.objsubid = 1
        )
        """,
        _NPI_IMPORT_LEASE_DOMAIN,
    )
    if backend_pid != lease.backend_pid or is_lock_granted is not True:
        raise NPIPrerequisiteError("NPI import lease was lost")


async def _release_npi_import_lease(
    context: dict[str, Any],
    *,
    suppress_errors: bool,
) -> None:
    """Unlock and return the dedicated lease connection without pool leakage."""
    lease = context.pop(_NPI_IMPORT_LEASE_KEY, None)
    if lease is None:
        return
    if type(lease) is not _NpiImportLease:
        if suppress_errors:
            return
        raise NPIPrerequisiteError("NPI import lease is invalid")
    try:
        is_unlocked = await lease.connection.fetchval(
            "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
            _NPI_IMPORT_LEASE_DOMAIN,
        )
        if is_unlocked is not True:
            raise NPIPrerequisiteError("NPI import lease could not be released")
    except BaseException as error:
        await _suppress_lease_manager_exit(lease.manager, error)
        if not suppress_errors:
            raise NPIPrerequisiteError("NPI import lease release failed") from None
    else:
        await lease.manager.__aexit__(None, None, None)


async def _reclaim_abandoned_prior_dates_snapshots(db_schema: str, context: dict[str, Any]) -> None:
    """Drop stale generated npi_addr_prior_dates tables under bounded locks."""
    await npi_facade()._assert_npi_import_lease(context)
    lease = context.get(_NPI_IMPORT_LEASE_KEY)
    if type(lease) is not _NpiImportLease:
        return
    snapshot_rows = await lease.connection.fetch(
        "SELECT tablename FROM pg_catalog.pg_tables "
        "WHERE schemaname = $1 AND tablename ~ '^npi_addr_prior_dates_[0-9]{8}_[0-9a-f]{12}$'",
        db_schema,
    )
    for snapshot_row in snapshot_rows:
        name = str(snapshot_row["tablename"])
        try:
            async with lease.connection.transaction():
                await lease.connection.execute("SET LOCAL lock_timeout = '500ms';")
                await lease.connection.execute(f"DROP TABLE IF EXISTS {db_schema}.{name};")
        except Exception as cleanup_error:
            print(
                f"Warning: skipping reclaim of abandoned NPI prior-dates snapshot {db_schema}.{name}: {cleanup_error}"
            )


async def _drop_owned_prior_dates_snapshot(context: dict[str, Any]) -> None:
    """Drop only the exact temporary prior-address snapshot owned by this lease-holding attempt."""
    owned = context.get(_NPI_PRIOR_DATES_SNAPSHOT_KEY)
    if not owned:
        return
    db_schema, snapshot_table = owned
    try:
        await npi_facade()._assert_npi_import_lease(context)
    except Exception as lease_error:
        print(
            f"Warning: skipping drop of temporary NPI prior-dates snapshot "
            f"{db_schema}.{snapshot_table} without confirmed import lease: {lease_error}"
        )
        return
    lease = context.get(_NPI_IMPORT_LEASE_KEY)
    if type(lease) is not _NpiImportLease:
        return
    try:
        tx_factory = getattr(lease.connection, "transaction", None)
        if callable(tx_factory):
            async with tx_factory():
                await lease.connection.execute("SET LOCAL lock_timeout = '500ms';")
                await lease.connection.execute(f"DROP TABLE IF EXISTS {db_schema}.{snapshot_table};")
        else:
            await lease.connection.execute(f"DROP TABLE IF EXISTS {db_schema}.{snapshot_table};")
    except Exception as cleanup_error:
        print(
            f"Warning: failed to drop temporary NPI prior-dates snapshot {db_schema}.{snapshot_table}: {cleanup_error}"
        )
    else:
        context.pop(_NPI_PRIOR_DATES_SNAPSHOT_KEY, None)


async def _drain_npi_save_tasks(tasks: list[asyncio.Task[Any]]) -> None:
    """Wait for all staged writes and cancel every sibling on one failure."""
    if not tasks:
        return
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for pending_task in tasks:
            if not pending_task.done():
                pending_task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    finally:
        tasks.clear()


async def _cancel_npi_save_tasks(tasks: object) -> None:
    """Cancel and drain a failed attempt's exact owned write tasks."""
    if type(tasks) is not list:
        return
    for pending_task in tasks:
        if isinstance(pending_task, asyncio.Task) and not pending_task.done():
            pending_task.cancel()
    await asyncio.gather(
        *(task for task in tasks if isinstance(task, asyncio.Task)),
        return_exceptions=True,
    )
    tasks.clear()


def _release_lease_after_process_failure(process_attempt: Any) -> Any:
    """Decorate an NPI process attempt with failure-only lease cleanup."""

    @wraps(process_attempt)
    async def process_attempt_with_cleanup(ctx: dict[str, Any], task: dict[str, Any] | None = None) -> Any:
        """Release attempt-owned resources only when processing fails."""
        try:
            return await process_attempt(ctx, task)
        except BaseException:
            context = ctx.get("context") if isinstance(ctx, dict) else None
            if isinstance(context, dict):
                facade = npi_facade()
                try:
                    pending_tasks = context.pop(_NPI_PENDING_SAVE_TASKS_KEY, None)
                    await facade._cancel_npi_save_tasks(pending_tasks)
                    await facade._drop_owned_prior_dates_snapshot(context)
                finally:
                    await facade._release_npi_import_lease(context, suppress_errors=True)
            raise

    return process_attempt_with_cleanup


def _release_lease_after_shutdown(finalize_attempt: Any) -> Any:
    """Decorate NPI shutdown with unconditional lease cleanup."""

    @wraps(finalize_attempt)
    async def finalize_attempt_with_cleanup(ctx: dict[str, Any]) -> Any:
        """Release the attempt lease after shutdown succeeds or fails."""
        context = ctx.get("context") if isinstance(ctx, dict) else None
        facade = npi_facade()
        try:
            outcome = await finalize_attempt(ctx)
        except BaseException:
            if isinstance(context, dict):
                try:
                    await facade._drop_owned_prior_dates_snapshot(context)
                finally:
                    await facade._release_npi_import_lease(context, suppress_errors=True)
            raise
        if isinstance(context, dict):
            is_committed = bool(context.get(_NPI_CONTROL_TERMINAL_COMMITTED_KEY))
            try:
                await facade._release_npi_import_lease(
                    context,
                    suppress_errors=is_committed,
                )
            except BaseException:
                if not is_committed:
                    raise
        return outcome

    return finalize_attempt_with_cleanup

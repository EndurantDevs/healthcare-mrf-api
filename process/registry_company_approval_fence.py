# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Own the current-company fence before a scope approval's repeatable snapshot."""

from __future__ import annotations

import asyncio
import hashlib
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import AsyncAdaptedQueuePool

from process.network_address_projection import _identifier
from process.network_phase_transactions import restartable_phase
from process.uhc_flex_practitioner_async_safety import drain_operation


def _fence_key(control_schema):
    _identifier(control_schema)
    return int.from_bytes(
        hashlib.sha256(("registry_company_approval:v1:" + control_schema).encode()).digest()[:8], "big", signed=True
    )


def _source_engine(sessions):
    if type(sessions) is not async_sessionmaker:
        raise ValueError("registry_ptg_scope_company_fence_unavailable")
    engine = sessions.kw.get("bind")
    if (
        type(engine) is not AsyncEngine
        or sessions.class_ is not AsyncSession
        or sessions.kw.get("binds")
        or engine.dialect.name != "postgresql"
        or engine.dialect.driver != "asyncpg"
        or type(engine.pool) is not AsyncAdaptedQueuePool
        or engine.pool.size() != 1
        or engine.pool._max_overflow != 0
        or engine.pool.checkedout()
    ):
        raise ValueError("registry_ptg_scope_company_fence_unavailable")
    return engine


async def lock_registry_company_approval_writer(connection, control_schema):
    """Serialize the actual pointer writer before its existing native row lock."""
    if not connection.is_in_transaction():
        raise ValueError("registry_approval_requires_caller_transaction")
    await connection.execute("SELECT pg_catalog.pg_advisory_xact_lock($1)", _fence_key(control_schema))


async def require_registry_company_approval_fence(session, control_schema, *, is_exclusive=False):
    """Require active logical approval work; the owning lifecycle holds its native lock."""
    _identifier(control_schema)
    if type(is_exclusive) is not bool or not session.in_transaction():
        raise ValueError("registry_ptg_scope_company_fence_unavailable")


async def _release_connection_fence(connection, key, *, is_exclusive=False):
    try:
        if connection.in_transaction():
            raise ValueError("registry_ptg_scope_company_fence_unavailable")
        await connection.execution_options(isolation_level="AUTOCOMMIT")
        unlock_function = "pg_advisory_unlock" if is_exclusive else "pg_advisory_unlock_shared"
        released = await connection.scalar(text(f"SELECT pg_catalog.{unlock_function}(:key)"), {"key": key})
        await connection.commit()
        if released is not True:
            raise ValueError("registry_ptg_scope_company_fence_unavailable")
    except BaseException:
        await drain_operation(connection.invalidate(), preserve_cancellation=False)
        raise


async def _finish_connection(connection, has_failed):
    if connection.sync_connection is None:
        return
    try:
        if has_failed:
            await drain_operation(connection.invalidate(), preserve_cancellation=False)
    finally:
        try:
            await connection.close()
        except BaseException:
            await drain_operation(connection.invalidate(), preserve_cancellation=False)
            await drain_operation(connection.close(), preserve_cancellation=False)
            raise


@asynccontextmanager
async def _company_approval_connection(sessions):
    """Retain only the genuine single-factory connection through native phases."""
    engine = _source_engine(sessions)
    connection, has_failed, original_error = engine.connect(), True, None
    try:
        async with asyncio.timeout(5):
            await drain_operation(connection.start(), preserve_cancellation=True)
        yield connection
        has_failed = False
    except BaseException as error:
        original_error = error
        raise
    finally:
        try:
            await _finish_connection(connection, has_failed)
        except BaseException:
            if original_error is None:
                raise


@asynccontextmanager
async def _company_approval_snapshot(sessions, connection, *, control_schema, is_exclusive=False, phased=False):
    """Take the native session lock before RR and release after its actual commit.

    A phased owner may commit between bounded steps with network_phase_transactions.commit_phase.
    """
    if type(is_exclusive) is not bool or type(phased) is not bool:
        raise ValueError("registry_ptg_scope_company_fence_unavailable")
    key = _fence_key(control_schema)
    await connection.execution_options(isolation_level="AUTOCOMMIT")
    lock_function = "pg_try_advisory_lock" if is_exclusive else "pg_try_advisory_lock_shared"
    acquired = await connection.scalar(text(f"SELECT pg_catalog.{lock_function}(:key)"), {"key": key})
    await connection.commit()
    if acquired is not True:
        raise ValueError("registry_ptg_scope_company_busy")
    await connection.execution_options(isolation_level="REPEATABLE READ")
    if not phased:
        async with sessions(bind=connection) as session, session.begin():
            # Start the native transaction without taking its first data snapshot.
            await session.execute(text("SHOW transaction_isolation"))
            yield session
    else:
        async with _phased_approval_session(sessions, connection) as session:
            yield session
    await _release_connection_fence(connection, key, is_exclusive=is_exclusive)


@asynccontextmanager
async def _phased_approval_session(sessions, connection):
    """Own successive RR transactions on one backend; commit_phase restarts the current one."""
    async with sessions(bind=connection) as session:
        await session.execute(text("SHOW transaction_isolation"))
        driver = (await (await session.connection()).get_raw_connection()).driver_connection

        async def restart():
            """Commit the fenced snapshot and begin the next one on the same backend."""
            await session.commit()
            await session.execute(text("SHOW transaction_isolation"))

        try:
            with restartable_phase(driver, restart):
                yield session
        except BaseException:
            await session.rollback()
            raise
        await session.commit()


@asynccontextmanager
async def registry_company_approval_transaction(sessions, *, control_schema, is_exclusive=False, phased=False):
    """Take a session fence in AUTOCOMMIT, then own a fresh RR approval session.

    Failed/cancelled owners retire the retained connection, preventing pooled
    lock leakage. The preparation lock is released before long native COPY.
    """
    if type(is_exclusive) is not bool:
        raise ValueError("registry_ptg_scope_company_fence_unavailable")
    async with _company_approval_connection(sessions) as connection:
        async with _company_approval_snapshot(
            sessions, connection, control_schema=control_schema, is_exclusive=is_exclusive, phased=phased
        ) as session:
            yield session

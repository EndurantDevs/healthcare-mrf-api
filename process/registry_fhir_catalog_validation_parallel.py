# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded parallel read-only execution for frozen FHIR catalog validation and accounting."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar

import asyncpg

_VALIDATION_WORKERS = 3
_WORKER_LOCK_TIMEOUT = "10s"
_POOL_CLOSE_TIMEOUT_SECONDS = 5.0
_CHECK_PRIORITY = {
    "relationships": 0,
    "observation_totals": 1,
    "bindings": 2,
}
_CATALOG_VALIDATION_POOL_FACTORY = ContextVar("fhir_catalog_validation_pool_factory", default=None)


def current_catalog_validation_pool_factory():
    """Return the active auxiliary read-only pool factory for frozen catalog validation, if any."""
    return _CATALOG_VALIDATION_POOL_FACTORY.get()


@contextmanager
def catalog_validation_pool_factory(factory):
    """Bind an auxiliary read-only worker pool factory for parallel frozen catalog validation."""
    token = _CATALOG_VALIDATION_POOL_FACTORY.set(factory)
    try:
        yield
    finally:
        _CATALOG_VALIDATION_POOL_FACTORY.reset(token)


def url_worker_pool_factory(endpoint_url):
    """Build a bounded asyncpg pool factory for short-lived catalog indexing or validation work."""
    if endpoint_url is None:
        return None
    dsn = (
        endpoint_url.replace("postgresql+asyncpg://", "postgresql://", 1)
        if isinstance(endpoint_url, str)
        else endpoint_url.set(drivername="postgresql").render_as_string(hide_password=False)
    )

    @asynccontextmanager
    async def open_pool(*, max_workers):
        """Open and close a bounded worker pool for parallel catalog work."""
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max_workers)
        try:
            yield pool
        finally:
            try:
                await asyncio.wait_for(pool.close(), timeout=_POOL_CLOSE_TIMEOUT_SECONDS)
            except TimeoutError:
                pool.terminate()
            except BaseException:
                pool.terminate()
                raise

    return open_pool


def _flatten_exceptions(exc_group: BaseExceptionGroup) -> list[BaseException]:
    leaves: list[BaseException] = []
    for err in exc_group.exceptions:
        if isinstance(err, BaseExceptionGroup):
            leaves.extend(_flatten_exceptions(err))
        else:
            leaves.append(err)
    return leaves


def _unwrap_validation_error(exc_group: BaseExceptionGroup) -> BaseException:
    leaves = _flatten_exceptions(exc_group)
    for err in leaves:
        if not isinstance(err, Exception):
            return err
    for err in leaves:
        if type(err) is ValueError:
            return err
    return leaves[0]


async def _run_worker_query(pool, semaphore, query: str, params: tuple, invalid_fn) -> None:
    async with semaphore, pool.acquire() as worker, worker.transaction(isolation="read_committed", readonly=True):
        await worker.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        await worker.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
        await worker.execute("SET LOCAL work_mem = '256MB'")
        if await worker.fetchval(query, *params):
            invalid_fn("set_validation_failed")


async def _run_worker_accounting(pool, semaphore, namespace: str, account_fn, output_by_key: dict) -> None:
    async with semaphore, pool.acquire() as worker, worker.transaction(isolation="read_committed", readonly=True):
        await worker.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        await worker.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
        output_by_key["tables"] = await account_fn(worker, namespace)


def _schedule_check_specs(
    check_specs: tuple[tuple[str, str, tuple], ...],
) -> tuple[tuple[str, str, tuple], ...]:
    return tuple(sorted(check_specs, key=lambda spec: _CHECK_PRIORITY.get(spec[0], 3)))


async def run_parallel_catalog_validation(
    pool_factory,
    namespace: str,
    check_specs: tuple[tuple[str, str, tuple], ...],
    *,
    account_fn,
    invalid_fn,
) -> dict:
    """Run frozen catalog accounting and set checks concurrently across read-only workers."""
    # Order heaviest scans first so relationships, observation totals, and accounting overlap cleanly.
    ordered_checks = _schedule_check_specs(check_specs)
    worker_count = min(_VALIDATION_WORKERS, len(ordered_checks) + 1)
    semaphore = asyncio.Semaphore(worker_count)
    output_by_key: dict = {}
    tasks: list[asyncio.Task[None]] = []
    async with pool_factory(max_workers=worker_count) as pool:
        try:
            async with asyncio.TaskGroup() as group:
                for _name, query, params in ordered_checks[:2]:
                    tasks.append(group.create_task(_run_worker_query(pool, semaphore, query, params, invalid_fn)))
                tasks.append(
                    group.create_task(_run_worker_accounting(pool, semaphore, namespace, account_fn, output_by_key))
                )
                for _name, query, params in ordered_checks[2:]:
                    tasks.append(group.create_task(_run_worker_query(pool, semaphore, query, params, invalid_fn)))
        except BaseExceptionGroup as exc_group:
            raise _unwrap_validation_error(exc_group) from None
    for task in tasks:
        task.result()
    return output_by_key["tables"]

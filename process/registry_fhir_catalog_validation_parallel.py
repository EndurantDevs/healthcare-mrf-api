# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded parallel read-only execution for frozen FHIR catalog validation and accounting."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar

import asyncpg

_VALIDATION_WORKERS = 6
_WORKER_LOCK_TIMEOUT = "10s"
_POOL_CLOSE_TIMEOUT_SECONDS = 5.0
_CHECK_PRIORITY = {
    "relationships": 0,
    "observation_totals": 1,
    "bindings": 2,
}
_SMALL_ACCOUNTING_TABLES = (
    "registry_fhir_catalog_binding",
    "registry_fhir_catalog_network",
    "registry_fhir_catalog_source",
)
_ALL_CATALOG_TABLES = (
    "registry_fhir_catalog_binding",
    "registry_fhir_catalog_network",
    "registry_fhir_catalog_observation",
    "registry_fhir_catalog_relationship",
    "registry_fhir_catalog_source",
)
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


async def _configure_validation_worker(worker) -> None:
    await worker.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
    await worker.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
    await worker.execute("SET LOCAL work_mem = '256MB'")
    await worker.execute("SET LOCAL max_parallel_workers_per_gather = 4")


async def _fetch_scalar(worker, query: str, *params):
    if callable(getattr(worker, "fetch", None)):
        rows = await worker.fetch(query, *params)
        return rows[0][0] if rows else None
    return await worker.fetchval(query, *params)


async def _fetch_first_row(worker, query: str, *params):
    if callable(getattr(worker, "fetch", None)):
        rows = await worker.fetch(query, *params)
        return rows[0] if rows else None
    return await worker.fetchrow(query, *params)


async def _run_worker_query(pool, semaphore, query: str, params: tuple, invalid_fn) -> None:
    async with semaphore, pool.acquire() as worker, worker.transaction(isolation="read_committed", readonly=True):
        await _configure_validation_worker(worker)
        if await _fetch_scalar(worker, query, *params):
            invalid_fn("set_validation_failed")


async def _run_worker_accounting(pool, semaphore, namespace: str, account_fn, output_by_key: dict) -> None:
    async with semaphore, pool.acquire() as worker, worker.transaction(isolation="read_committed", readonly=True):
        await _configure_validation_worker(worker)
        output_by_key["tables"] = await account_fn(worker, namespace)


async def _run_fused_observation_worker(
    pool, semaphore, query: str, table_account_fn, invalid_fn, tables_by_name: dict
) -> None:
    async with semaphore, pool.acquire() as worker, worker.transaction(isolation="read_committed", readonly=True):
        await _configure_validation_worker(worker)
        result = await _fetch_first_row(worker, query)
        if result is None or result["invalid"]:
            invalid_fn("set_validation_failed")
        tables_by_name["registry_fhir_catalog_observation"] = table_account_fn(
            "registry_fhir_catalog_observation", int(result["rows"]), int(result["bytes"])
        )


async def _run_table_subset_accounting_worker(
    pool, semaphore, namespace: str, table_names: tuple[str, ...], table_account_fn, tables_by_name: dict
) -> None:
    columns = ",".join(
        f"(SELECT row(count(*),coalesce(sum(pg_column_size(stored)),0)::bigint) FROM {namespace}.{table} stored)"
        for table in table_names
    )
    async with semaphore, pool.acquire() as worker, worker.transaction(isolation="read_committed", readonly=True):
        await _configure_validation_worker(worker)
        counts = await _fetch_first_row(worker, f"SELECT {columns}")
        for index, table in enumerate(table_names):
            row_count, byte_count = counts[index]
            tables_by_name[table] = table_account_fn(table, int(row_count), int(byte_count))


def _schedule_check_specs(
    check_specs: tuple[tuple[str, str, tuple], ...],
) -> tuple[tuple[str, str, tuple], ...]:
    return tuple(sorted(check_specs, key=lambda spec: _CHECK_PRIORITY.get(spec[0], 3)))


async def _run_fused_parallel_tasks(
    pool,
    semaphore,
    namespace: str,
    ordered_checks: tuple[tuple[str, str, tuple], ...],
    *,
    fused_observation_sql: str,
    table_account_fn,
    invalid_fn,
) -> dict:
    tables_by_name: dict = {}
    remaining_checks = tuple(spec for spec in ordered_checks if spec[0] != "observation_totals")
    tasks: list[asyncio.Task[None]] = []
    selected_error: BaseException | None = None
    try:
        async with asyncio.TaskGroup() as group:
            tasks.append(
                group.create_task(
                    _run_fused_observation_worker(
                        pool, semaphore, fused_observation_sql, table_account_fn, invalid_fn, tables_by_name
                    )
                )
            )
            tasks.append(
                group.create_task(
                    _run_table_subset_accounting_worker(
                        pool,
                        semaphore,
                        namespace,
                        ("registry_fhir_catalog_relationship",),
                        table_account_fn,
                        tables_by_name,
                    )
                )
            )
            for _name, query, params in remaining_checks[:2]:
                tasks.append(group.create_task(_run_worker_query(pool, semaphore, query, params, invalid_fn)))
            tasks.append(
                group.create_task(
                    _run_table_subset_accounting_worker(
                        pool, semaphore, namespace, _SMALL_ACCOUNTING_TABLES, table_account_fn, tables_by_name
                    )
                )
            )
            for _name, query, params in remaining_checks[2:]:
                tasks.append(group.create_task(_run_worker_query(pool, semaphore, query, params, invalid_fn)))
    except BaseExceptionGroup as exc_group:
        selected_error = _unwrap_validation_error(exc_group)
    if selected_error is not None:
        raise selected_error
    for task in tasks:
        task.result()
    return {table: tables_by_name[table] for table in _ALL_CATALOG_TABLES}


async def run_parallel_catalog_validation(
    pool_factory,
    namespace: str,
    check_specs: tuple[tuple[str, str, tuple], ...],
    *,
    account_fn,
    invalid_fn,
    fused_observation_sql: str | None = None,
    table_account_fn=None,
) -> dict:
    """Run frozen catalog accounting and set checks concurrently across read-only workers."""
    # Order heaviest scans first so relationships, observation totals, and accounting overlap cleanly.
    ordered_checks = _schedule_check_specs(check_specs)
    has_obs_check = any(spec[0] == "observation_totals" for spec in ordered_checks)
    use_fused = fused_observation_sql is not None and table_account_fn is not None and has_obs_check
    job_count = (len(ordered_checks) + 2) if use_fused else (len(ordered_checks) + 1)
    worker_count = min(_VALIDATION_WORKERS, job_count)
    semaphore = asyncio.Semaphore(worker_count)
    async with pool_factory(max_workers=worker_count) as pool:
        if use_fused:
            return await _run_fused_parallel_tasks(
                pool,
                semaphore,
                namespace,
                ordered_checks,
                fused_observation_sql=fused_observation_sql,
                table_account_fn=table_account_fn,
                invalid_fn=invalid_fn,
            )
        output_by_key: dict = {}
        tasks: list[asyncio.Task[None]] = []
        selected_error: BaseException | None = None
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
            selected_error = _unwrap_validation_error(exc_group)
        if selected_error is not None:
            raise selected_error
        for task in tasks:
            task.result()
        return output_by_key["tables"]

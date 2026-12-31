# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Install native Source discovery and prepare the coupled catalogue candidate."""

import asyncio
import os
import time
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, replace

import asyncpg
from sqlalchemy.exc import DBAPIError


@dataclass(frozen=True, repr=False)
class NativeNetworkImportRuntime:
    """Worker-owned Source inventory and same-lifetime publisher capabilities."""

    inventory: object
    freeze_preparation: object

    @property
    def catalog_export(self):
        """Use the genuine export bound to the existing Source owner."""
        return self.inventory.catalog_export

    @property
    def config(self):
        """Expose the fixed server-owned inventory profile."""
        return self.inventory.config


FREEZE_ATTEMPTS = 40
FREEZE_RETRY_SECONDS = 30
VACUUM_LOCK_TIMEOUT_MS = 1000
_CONTENTION_SQLSTATES = frozenset({"55P03", "57014", "40P01"})  # lock not available, statement timeout, deadlock


def _is_lock_contention(error):
    if isinstance(error, TimeoutError):
        return True
    cause = error.orig if isinstance(error, DBAPIError) else error
    codes = {getattr(cause, "sqlstate", None), getattr(cause.__cause__, "sqlstate", None)}
    return not _CONTENTION_SQLSTATES.isdisjoint(codes)


async def _retried_freeze(freeze_preparation, handoff, preparation_roles):
    # The freeze takes short exclusive locks on freshly loaded tables that autovacuum may hold for minutes.
    # A failed attempt rolls back and a committed freeze returns its state, so retrying is safe.
    for attempt in range(1, FREEZE_ATTEMPTS + 1):
        try:
            return await freeze_preparation(handoff, preparation_roles)
        except (TimeoutError, DBAPIError, asyncpg.PostgresError) as error:
            if attempt == FREEZE_ATTEMPTS or not _is_lock_contention(error):
                raise
            await asyncio.sleep(FREEZE_RETRY_SECONDS)


async def _read_lock_timeout_state(connection):
    """Read the session's current lock_timeout text and millisecond limit before capping it."""
    if not callable(getattr(connection, "fetchval", None)):
        return None, None
    previous_setting = await connection.fetchval("SELECT current_setting('lock_timeout')")
    current_ms = await connection.fetchval("SELECT setting::bigint FROM pg_settings WHERE name='lock_timeout'")
    bounded_ms = (
        VACUUM_LOCK_TIMEOUT_MS
        if type(current_ms) is not int or current_ms <= 0
        else min(current_ms, VACUUM_LOCK_TIMEOUT_MS)
    )
    return previous_setting, bounded_ms


async def _restore_vacuum_lock_timeout(connection, previous_setting):
    if previous_setting is None:
        return
    if callable(getattr(connection, "is_closed", None)) and connection.is_closed():
        return
    await connection.execute("SELECT set_config('lock_timeout', $1::text, false)", previous_setting)


_NON_SERVING_RETENTION_TABLES = frozenset(
    {
        "network_membership_suppressed",
        "network_membership_added",
        "network_membership_source",
    }
)


@asynccontextmanager
async def _bounded_vacuum_lock_timeout(connection):
    from process.uhc_flex_practitioner_async_safety import drain_operation

    previous_setting, bounded_ms = await _read_lock_timeout_state(connection)
    has_failed = False
    try:
        if bounded_ms is not None:
            await connection.execute("SELECT set_config('lock_timeout', $1::text, false)", f"{bounded_ms}ms")
        yield
    except BaseException:
        has_failed = True
        raise
    finally:
        if not has_failed:
            await drain_operation(
                _restore_vacuum_lock_timeout(connection, previous_setting), preserve_cancellation=True
            )
        else:
            with suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
                await drain_operation(
                    _restore_vacuum_lock_timeout(connection, previous_setting), preserve_cancellation=True
                )


async def _analyzed_clean_tables(connection, table_pairs):
    """Return tables already analyzed cleanly, provably empty, or carrying committed pg_statistic entries."""
    if not callable(getattr(connection, "fetch", None)) or not table_pairs:
        return set()
    schema_names = [schema for schema, _table in table_pairs]
    table_names = [table for _schema, table in table_pairs]
    try:
        clean_entries = await connection.fetch(
            "SELECT t.schema_name AS schema_name, t.table_name AS table_name "
            "FROM unnest($1::text[], $2::text[]) AS t(schema_name, table_name) "
            "LEFT JOIN pg_catalog.pg_namespace AS n ON n.nspname = t.schema_name "
            "LEFT JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid AND c.relname = t.table_name "
            "LEFT JOIN pg_catalog.pg_stat_user_tables AS s "
            "  ON s.schemaname = t.schema_name AND s.relname = t.table_name "
            "WHERE (s.last_analyze IS NOT NULL AND COALESCE(s.n_mod_since_analyze, 0) = 0) "
            "   OR (c.oid IS NOT NULL "
            "       AND pg_catalog.pg_relation_size(c.oid) = 0 "
            "       AND COALESCE(c.relpages, 0) = 0) "
            "   OR (c.oid IS NOT NULL "
            "       AND s.last_analyze IS NULL "
            "       AND COALESCE(s.n_mod_since_analyze, 0) = 0 "
            "       AND EXISTS ("
            "           SELECT 1 FROM pg_catalog.pg_stats AS st "
            "           WHERE st.schemaname = t.schema_name "
            "             AND st.tablename = t.table_name "
            "             AND NOT st.inherited"
            "       ))",
            schema_names,
            table_names,
        )
    except Exception:
        return set()
    return {(str(entry["schema_name"]), str(entry["table_name"])) for entry in clean_entries}


_VACUUM_BUFFER_USAGE_LIMIT = "512MB"


async def _vacuum_freeze_target(connection, target, *, analyze=True, has_bounded_timeout=False):
    """Run optional pre-freeze VACUUM with a bounded lock wait, deferring on contention so mandatory freeze runs."""
    from db.plan_release_storage import storage_relation

    qualified_table = storage_relation(*target)
    options = (
        f"FREEZE, ANALYZE, INDEX_CLEANUP OFF, TRUNCATE OFF, BUFFER_USAGE_LIMIT '{_VACUUM_BUFFER_USAGE_LIMIT}'"
        if analyze
        else f"FREEZE, INDEX_CLEANUP OFF, TRUNCATE OFF, BUFFER_USAGE_LIMIT '{_VACUUM_BUFFER_USAGE_LIMIT}'"
    )
    if has_bounded_timeout:
        try:
            await connection.execute(f"VACUUM ({options}) {qualified_table}")
            return target
        except (TimeoutError, DBAPIError, asyncpg.PostgresError) as error:
            if not _is_lock_contention(error):
                raise
            return None
    async with _bounded_vacuum_lock_timeout(connection):
        try:
            await connection.execute(f"VACUUM ({options}) {qualified_table}")
            return target
        except (TimeoutError, DBAPIError, asyncpg.PostgresError) as error:
            if not _is_lock_contention(error):
                raise
            return None


_VACUUM_PARALLEL_WORKERS = 6


async def _ordered_vacuum_table_plan(connection, table_pairs):
    """Order handoff tables largest-first by physical heap + TOAST bytes and count non-empty tables."""
    if not callable(getattr(connection, "fetch", None)) or not table_pairs:
        return list(table_pairs), len(table_pairs)
    schema_names = [schema for schema, _table in table_pairs]
    table_names = [table for _schema, table in table_pairs]
    try:
        size_entries = await connection.fetch(
            "SELECT n.nspname AS schema_name, c.relname AS table_name, "
            "GREATEST("
            "  pg_catalog.pg_relation_size(c.oid)"
            "  + COALESCE(pg_catalog.pg_relation_size(NULLIF(c.reltoastrelid, 0)), 0), "
            "  COALESCE(c.relpages, 0)::bigint * 8192"
            ")::bigint AS rel_bytes "
            "FROM unnest($1::text[], $2::text[]) AS t(schema_name, table_name) "
            "JOIN pg_catalog.pg_namespace AS n ON n.nspname = t.schema_name "
            "JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid AND c.relname = t.table_name",
            schema_names,
            table_names,
        )
    except Exception:
        return list(table_pairs), len(table_pairs)
    if not size_entries:
        return list(table_pairs), len(table_pairs)
    bytes_by_pair = {
        (str(entry["schema_name"]), str(entry["table_name"])): int(entry["rel_bytes"]) for entry in size_entries
    }
    ordered_pairs = sorted(table_pairs, key=lambda pair: (-bytes_by_pair.get(pair, 0), pair))
    nonempty_count = sum(1 for pair in ordered_pairs if bytes_by_pair.get(pair, 0) > 0)
    return ordered_pairs, max(1, nonempty_count)


async def _ordered_vacuum_tables(connection, table_pairs):
    """Order handoff tables largest-first via lock-free physical heap + TOAST byte estimates."""
    ordered_pairs, _nonempty_count = await _ordered_vacuum_table_plan(connection, table_pairs)
    return ordered_pairs


def _should_analyze_handoff_table(pair, analyzed_clean) -> bool:
    return pair not in analyzed_clean and pair[1] not in _NON_SERVING_RETENTION_TABLES


async def _vacuum_tables_parallel(
    ordered_pairs, pool_factory, *, analyzed_clean=frozenset(), worker_limit=_VACUUM_PARALLEL_WORKERS
):
    """Run autocommit VACUUM FREEZE across a bounded worker queue and return frozen tables sorted."""
    worker_count = min(_VACUUM_PARALLEL_WORKERS, max(1, worker_limit), len(ordered_pairs))
    queue: asyncio.Queue[tuple[str, str]] = asyncio.Queue()
    for pair in ordered_pairs:
        queue.put_nowait(pair)
    frozen_tables: list[tuple[str, str]] = []
    processed_tables: list[tuple[str, str]] = []

    async with pool_factory(max_workers=worker_count) as pool:

        async def _worker():
            async with pool.acquire() as worker_conn, _bounded_vacuum_lock_timeout(worker_conn):
                while True:
                    try:
                        pair = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    frozen_pair = await _vacuum_freeze_target(
                        worker_conn,
                        pair,
                        analyze=_should_analyze_handoff_table(pair, analyzed_clean),
                        has_bounded_timeout=True,
                    )
                    if frozen_pair is not None:
                        frozen_tables.append(frozen_pair)
                    processed_tables.append(pair)

        tasks: list[asyncio.Task[None]] = []
        selected_error: BaseException | None = None
        try:
            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(_worker()) for _ in range(worker_count)]
        except ExceptionGroup as exc_group:
            selected_error = exc_group.exceptions[0]
        if selected_error is not None:
            raise selected_error
        for task in tasks:
            task.result()
    if len(processed_tables) != len(ordered_pairs):
        raise RuntimeError(f"Parallel VACUUM queue processed {len(processed_tables)} of {len(ordered_pairs)} tables")
    return tuple(sorted(frozen_tables)), worker_count


async def _vacuum_tables_serial(connection, ordered_pairs, *, analyzed_clean) -> tuple[tuple[str, str], ...]:
    frozen_tables: list[tuple[str, str]] = []
    async with _bounded_vacuum_lock_timeout(connection):
        for table_pair in ordered_pairs:
            frozen_table = await _vacuum_freeze_target(
                connection,
                table_pair,
                analyze=_should_analyze_handoff_table(table_pair, analyzed_clean),
                has_bounded_timeout=True,
            )
            if frozen_table is not None:
                frozen_tables.append(frozen_table)
    return tuple(sorted(frozen_tables))


async def vacuum_freeze_handoff_tables(connection, handoff, *, pool_factory=None):
    """Freeze visibility maps and refresh planner stats on closed immutable tables before ownership transfer."""
    from process.network_phase_transactions import current_worker_pool_factory
    from process.registry_network_import_progress import log_substep_elapsed

    if (
        connection is None
        or type(handoff) is not dict
        or not callable(getattr(connection, "is_in_transaction", None))
        or not callable(getattr(connection, "execute", None))
        or connection.is_in_transaction()
    ):
        return ()
    raw_tables = handoff.get("tables")
    if type(raw_tables) is not list:
        return ()
    table_pairs = sorted(
        {
            (entry["schema"], entry["name"])
            for entry in raw_tables
            if type(entry) is dict and type(entry.get("schema")) is str and type(entry.get("name")) is str
        }
    )
    if not table_pairs:
        return ()
    started = time.monotonic()
    analyzed_clean = await _analyzed_clean_tables(connection, table_pairs)
    ordered_pairs, nonempty_count = await _ordered_vacuum_table_plan(connection, table_pairs)
    analyzed_count = sum(1 for pair in ordered_pairs if _should_analyze_handoff_table(pair, analyzed_clean))
    active_pool_factory = pool_factory if pool_factory is not None else current_worker_pool_factory()
    if active_pool_factory is not None and len(ordered_pairs) > 1:
        frozen_tables, worker_count = await _vacuum_tables_parallel(
            ordered_pairs, active_pool_factory, analyzed_clean=analyzed_clean, worker_limit=nonempty_count
        )
    else:
        worker_count = 1
        frozen_tables = await _vacuum_tables_serial(connection, ordered_pairs, analyzed_clean=analyzed_clean)
    log_substep_elapsed(
        "handoff_vacuum_freeze",
        time.monotonic() - started,
        metrics={
            "tables": len(ordered_pairs),
            "frozen": len(frozen_tables),
            "analyzed": analyzed_count,
            "workers": worker_count,
        },
    )
    return frozen_tables


async def freeze_network_import_preparation(freeze_preparation, handoff, preparation_roles):
    """Freeze only the exact own catalog or network handoff using the existing publisher."""
    if (
        not callable(freeze_preparation)
        or type(handoff) is not dict
        or handoff.get("kind") not in {"catalog", "network"}
    ):
        raise ValueError("registry_imported_freeze_capability_invalid")
    receipt = await _retried_freeze(freeze_preparation, handoff, preparation_roles)
    if (
        type(receipt) is not dict
        or set(receipt) != {"preparation_id", "state"}
        or receipt["preparation_id"] != handoff["candidate_id"]
        or receipt["state"] not in {"frozen", "validated", "published"}
    ):
        raise ValueError("registry_imported_freeze_result_invalid")
    return receipt


def _pin_catalog_inventory(factory):
    """Reuse the first complete Source inventory for this run's catalog preparation."""
    pages_by_profile = {}

    @asynccontextmanager
    async def export(*, source_profile):
        """Open the normal Source export and reuse its completed inventory pages."""
        async with factory(source_profile=source_profile) as source:
            key = source_profile.schema_name, source_profile.catalog_schema

            async def inventory():
                """Retain pages only after the Source inventory reaches its end."""
                if key in pages_by_profile:
                    for page in pages_by_profile[key]:
                        yield page
                    return
                pages = []
                async for page in source["inventory"]():
                    pages.append(page)
                    yield page
                pages_by_profile[key] = tuple(pages)

            yield {**source, "inventory": inventory}

    return export


@asynccontextmanager
async def native_network_import_runtime(worker_config, cleanup):
    """Open genuine factories once and keep their lifetime inside the admitted run."""
    from directory_catalog_runtime import network_import_source_runtime

    from process.registry_fhir_catalog_worker import CONFIG_ENV as CATALOG_CONFIG_ENV
    from process.registry_fhir_catalog_worker import parse_fhir_catalog_sync_config
    from process.registry_imported_source_inventory import (
        ImportedSourceInventoryRuntime,
        imported_source_inventory_runtime,
    )
    from process.registry_membership_refresh_runtime import CONFIG_ENV, _settings
    from process.registry_publication_worker import _worker_sessions

    settings = _settings(os.environ.get(CONFIG_ENV))
    if settings.inventory_sources is None or settings.app_origin is not None:
        raise ValueError("registry_imported_native_inventory_required")
    capabilities = await cleanup.enter_async_context(network_import_source_runtime())
    if (
        type(capabilities) is not dict
        or set(capabilities) != {"catalog_export", "freeze_preparation"}
        or not all(callable(capability) for capability in capabilities.values())
    ):
        raise ValueError("registry_imported_freeze_capability_invalid")
    factory = _pin_catalog_inventory(capabilities["catalog_export"])
    catalog = parse_fhir_catalog_sync_config(os.environ.get(CATALOG_CONFIG_ENV), source_export=factory)
    if catalog.source_endpoint_ids is not None or catalog.consumer.control_schema != settings.control_schema:
        raise ValueError("registry_imported_catalog_configuration_invalid")
    from process.registry_source_recipe_composition import IMPORTED_FHIR_CAPTURE_WORKERS

    runtime = ImportedSourceInventoryRuntime(
        settings.inventory_sources,
        _worker_sessions(worker_config, cleanup, settings.source_reader_url, pool_size=IMPORTED_FHIR_CAPTURE_WORKERS),
        factory,
        control_schema=settings.control_schema,
        reader_concurrency=IMPORTED_FHIR_CAPTURE_WORKERS,
    )
    with imported_source_inventory_runtime(runtime):
        yield catalog, NativeNetworkImportRuntime(runtime, capabilities["freeze_preparation"])


async def prepare_network_import_catalog(catalog, runtime, cleanup):
    """Reuse the isolated catalogue builder; publish its pointer only with memberships."""
    from contextlib import AsyncExitStack

    from process.registry_imported_catalog_preparation import prepare_imported_catalog_snapshot
    from process.registry_imported_source_inventory import current_imported_source_inventory
    from process.registry_network_import_progress import network_import_stage

    _ = cleanup
    await network_import_stage("Source inventory")
    inventory = await current_imported_source_inventory()
    await network_import_stage("Catalog preparation")
    async with AsyncExitStack() as catalog_cleanup:
        pools = []
        for url, maximum in ((catalog.source_url, 6), (catalog.loader_url, 6), (catalog.sealer_url, 2)):
            pools.append(
                None
                if url is None
                else await catalog_cleanup.enter_async_context(
                    asyncpg.create_pool(
                        url.set(drivername="postgresql").render_as_string(hide_password=False),
                        min_size=1,
                        max_size=maximum,
                    )
                )
            )
        source_pool, loader_pool, sealer_pool = pools
        if loader_pool is None:
            raise RuntimeError("catalog_loader_pool_missing")
        async with loader_pool.acquire() as loader:
            key = "registry-fhir-catalog:" + catalog.consumer.control_schema
            if not await loader.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1,0))", key):
                raise ValueError("registry_fhir_catalog_sync_already_running")
            try:
                prepared = await prepare_imported_catalog_snapshot(
                    catalog,
                    loader,
                    source_pool,
                    sealer_pool,
                    source_export=runtime.catalog_export,
                    inventory=inventory,
                )
                finished = await _finish_import_catalog(catalog, runtime, prepared, sealer_pool, loader=loader)
                if finished.inventory_token != inventory.token:
                    runtime.inventory.observed[0] = inventory.at_date(finished.snapshot["as_of"].isoformat())
                return finished
            finally:
                await loader.execute("SELECT pg_advisory_unlock(hashtextextended($1,0))", key)


async def _finish_import_catalog(catalog, runtime, prepared, sealer_pool, *, loader=None):
    from process.registry_fhir_catalog_custody import FHIRCatalogTarget
    from process.registry_fhir_catalog_store import (
        catalog_snapshot_preparation,
        named_catalog_preparation,
        named_catalog_preparation_roles,
    )
    from process.registry_fhir_catalog_sync import _seal_catalog_snapshot

    if prepared.accounting.get("preparation_state") != "handed_off":
        return prepared
    handoff = named_catalog_preparation(prepared.snapshot, catalog.consumer.control_schema)
    loader_endpoint = getattr(catalog, "loader_url", None)
    catalog_loader_dsn = (
        loader_endpoint.set(drivername="postgresql").render_as_string(hide_password=False)
        if loader_endpoint is not None
        else None
    )

    @asynccontextmanager
    async def _catalog_vacuum_pool(*, max_workers):
        async with asyncpg.create_pool(catalog_loader_dsn, min_size=1, max_size=max_workers) as pool:
            yield pool

    await vacuum_freeze_handoff_tables(
        loader,
        handoff,
        pool_factory=_catalog_vacuum_pool if catalog_loader_dsn is not None else None,
    )
    await freeze_network_import_preparation(
        runtime.freeze_preparation, handoff, named_catalog_preparation_roles(catalog)
    )
    catalog_target = FHIRCatalogTarget(**catalog_snapshot_preparation(prepared.snapshot)["target"])
    state = await _seal_catalog_snapshot(catalog, catalog_target, prepared.snapshot, sealer_pool)
    if state != "validated":
        raise ValueError("registry_imported_catalog_preparation_incomplete")
    return replace(prepared, accounting={**prepared.accounting, "preparation_state": state})

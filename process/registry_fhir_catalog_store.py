# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded native loading and carry-forward for isolated FHIR metadata candidates."""

import asyncio
import json
import os
import re
from contextlib import asynccontextmanager, contextmanager, suppress
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from datetime import date, datetime
from uuid import UUID, uuid4

from asyncpg import InsufficientPrivilegeError, InvalidSchemaNameError, UndefinedTableError

from db.plan_release_storage import storage_identifier
from db.registry_fhir_catalog import (
    NETWORK_COMPANY_ROLLUP_TABLE,
    NETWORK_COMPANY_TABLE,
    network_company_index_sql,
    network_company_sql,
    network_company_table_sql,
    primary_key_index_sql,
    table_sql,
)
from process.registry_fhir_catalog_custody import (
    PHYSICAL_TABLES,
    FHIRCatalogTarget,
    validate_fhir_catalog_snapshot_record,
)
from process.registry_fhir_catalog_observation import CATALOG_OBSERVATION_CONTRACT
from process.registry_fhir_catalog_projection import BINDING_COLUMNS, NETWORK_COLUMNS, RELATIONSHIP_COLUMNS
from process.registry_fhir_catalog_validation import canonical_json, snapshot_inputs

TABLE_COLUMNS = {
    "registry_fhir_catalog_source": (
        "source_generation",
        "source_id",
        "descriptor_json",
        "profile",
        "source_rows",
        "observation_rows",
        "accepted_at",
        "created_at",
    ),
    "registry_fhir_catalog_observation": (
        "source_generation",
        "resource_type",
        "resource_id",
        "observation_kind",
        "ordinal",
        "document_json",
    ),
    "registry_fhir_catalog_network": NETWORK_COLUMNS,
    "registry_fhir_catalog_relationship": RELATIONSHIP_COLUMNS,
    "registry_fhir_catalog_binding": BINDING_COLUMNS,
}
_KEYS = {
    "registry_fhir_catalog_source": (("source_generation", "text"),),
    "registry_fhir_catalog_observation": (
        ("source_generation", "text"),
        ("resource_type", "text"),
        ("resource_id", "text"),
        ("observation_kind", "text"),
        ("ordinal", "integer"),
    ),
    "registry_fhir_catalog_network": (("metadata_generation", "text"), ("network_id", "integer")),
    "registry_fhir_catalog_relationship": (("metadata_generation", "text"), ("relationship_id", "text")),
    "registry_fhir_catalog_binding": (("metadata_generation", "text"), ("binding_id", "uuid")),
}
DEFAULT_ROWS = 1000
DEFAULT_BYTES = 8 * 1024 * 1024
MAX_BYTES = 34 * 1024 * 1024
_COPY_LANDINGS = ContextVar("fhir_catalog_copy_landings", default=None)
_CATALOG_INDEX_POOL_FACTORY = ContextVar("fhir_catalog_index_pool_factory", default=None)
_CATALOG_INDEX_WORKER_COUNT = 6
_TABLE_INDEX_WEIGHT = {
    "registry_fhir_catalog_relationship": 0,
    "registry_fhir_catalog_observation": 1,
    "registry_fhir_catalog_binding": 2,
    "registry_fhir_catalog_network": 3,
    "registry_fhir_catalog_source": 4,
}
_PREANALYZED_CATALOG_TABLES = frozenset({"registry_fhir_catalog_relationship", "registry_fhir_catalog_binding"})


@contextmanager
def catalog_index_pool_factory(factory):
    """Bind a task-local worker pool factory for parallel candidate catalog indexing."""
    token = _CATALOG_INDEX_POOL_FACTORY.set(factory)
    try:
        yield
    finally:
        _CATALOG_INDEX_POOL_FACTORY.reset(token)


def current_catalog_index_pool_factory():
    """Return the active task-local worker pool factory for catalog indexing, if any."""
    return _CATALOG_INDEX_POOL_FACTORY.get()


def named_catalog_preparation_roles(configured=None):
    """Read configured administrative role names outside portable snapshot metadata."""
    roles_by_name = configured
    if roles_by_name is None:
        from process.registry_fhir_catalog_worker import CONFIG_ENV, _validated_fhir_catalog_sync_config

        roles_by_name = _validated_fhir_catalog_sync_config(os.environ.get(CONFIG_ENV))
    if type(roles_by_name) is not dict:
        if getattr(roles_by_name, "preparation_roles", None) is not None:
            return named_catalog_preparation_roles(roles_by_name.preparation_roles)
        roles_by_name = {
            "namespace_owner_role": roles_by_name.consumer.physical_owner_role,
            "publisher_role": roles_by_name.sealer_url.username,
            "application_roles": sorted(
                {
                    roles_by_name.loader_role,
                    roles_by_name.sealer_url.username,
                    roles_by_name.lifecycle_url.username,
                    roles_by_name.execution_url.username,
                    *roles_by_name.reader_roles,
                    *roles_by_name.consumer.loader_roles,
                    *roles_by_name.consumer.reader_roles,
                }
            ),
        }
    if set(roles_by_name) != {"namespace_owner_role", "publisher_role", "application_roles"}:
        _invalid("preparation_roles_invalid")
    applications = roles_by_name["application_roles"]
    if (
        type(applications) not in {list, tuple}
        or not 1 <= len(applications) <= 128
        or any(type(role) is not str for role in applications)
        or list(applications) != sorted(set(applications))
    ):
        _invalid("preparation_roles_invalid")
    owner, publisher = roles_by_name["namespace_owner_role"], roles_by_name["publisher_role"]
    for role in (owner, publisher, *applications):
        storage_identifier(role)
    if owner in applications or owner == publisher or publisher not in applications:
        _invalid("preparation_roles_invalid")
    return {"namespace_owner_role": owner, "publisher_role": publisher, "application_roles": list(applications)}


def catalog_snapshot_preparation(snapshot):
    """Decode the bounded logical checkpoint retained with the catalog control row."""
    record = snapshot.get("custody_json")
    if type(record) is str:
        record = json.loads(record)
    if type(record) is not dict or "preparation" not in record:
        return None
    validation_fields = {"metadata_generation", "inputs", "tables", "content_sha256"}
    if set(record) not in ({"preparation"}, {"preparation"} | validation_fields):
        _invalid("preparation_invalid")
    preparation = record["preparation"]
    if type(preparation) is not dict or set(preparation) != {"target", "previous_metadata_generation", "accounting"}:
        _invalid("preparation_invalid")
    if type(preparation["target"]) is not dict or set(preparation["target"]) != set(
        FHIRCatalogTarget.__dataclass_fields__
    ):
        _invalid("preparation_invalid")
    target = FHIRCatalogTarget(**preparation["target"])
    if target.schema_name != snapshot["schema_name"]:
        _invalid("preparation_invalid")
    previous = preparation["previous_metadata_generation"]
    if previous is not None:
        _digest(previous)
    if type(preparation["accounting"]) is not dict:
        _invalid("preparation_invalid")
    if len(canonical_json(preparation).encode()) > DEFAULT_BYTES:
        _invalid("preparation_bounds")
    return preparation


def has_catalog_snapshot_validation(snapshot):
    """Distinguish complete table validation from logical inputs retained during loading."""
    record_by_field = snapshot.get("custody_json")
    if type(record_by_field) is str:
        record_by_field = json.loads(record_by_field)
    if type(record_by_field) is not dict:
        return False
    if "preparation" in record_by_field:
        catalog_snapshot_preparation(snapshot)
    return "tables" in record_by_field


def named_catalog_preparation(snapshot, control_schema):
    """Produce the stable common handoff from an actual persisted catalog checkpoint."""
    preparation = catalog_snapshot_preparation(snapshot)
    if preparation is None:
        return None
    _digest(snapshot["metadata_generation"])
    target = FHIRCatalogTarget(**preparation["target"])
    storage_identifier(control_schema)
    return {
        "kind": "catalog",
        "candidate_id": target.candidate_id,
        "catalog_schema": control_schema,
        "storage_schema": target.schema_name,
        "tables": [{"schema": target.schema_name, "name": table} for table in sorted(PHYSICAL_TABLES)],
        "snapshot": {
            "metadata_generation": snapshot["metadata_generation"],
            "target": preparation["target"],
            "previous_metadata_generation": preparation["previous_metadata_generation"],
        },
    }


async def load_named_catalog_preparation(connection, candidate_id, *, control_schema=None):
    """Load one candidate through its indexed qualified storage name."""
    from process.registry_source_observation_store import source_observation_namespace

    candidate = UUID(str(candidate_id))
    if not candidate.int or str(candidate) != str(candidate_id):
        _invalid("preparation_invalid")
    namespace = source_observation_namespace(control_schema)
    snapshot = await connection.fetchrow(
        f"SELECT metadata_generation,schema_name,custody_json FROM {namespace}.registry_fhir_catalog_snapshot "
        "WHERE schema_name=$1",
        "fhir_catalog_" + candidate.hex,
    )
    return None if snapshot is None else named_catalog_preparation(snapshot, namespace[1:-1])


async def checkpoint_fhir_catalog_snapshot(connection, target, snapshot, previous, accounting, *, control_schema):
    """Persist completed candidate loading before handing its permissions to the operator."""
    from db.registry_fhir_catalog import SNAPSHOT_COLUMNS

    _transaction(connection)
    preparation_by_field = {
        "target": asdict(target),
        "previous_metadata_generation": None if previous is None else previous["metadata_generation"],
        "accounting": json.loads(canonical_json(accounting)),
    }
    inputs_by_field = snapshot_inputs(snapshot)
    logical_accounting_by_key = (
        {"imported_source_inventory": inputs_by_field["imported_source_inventory"]}
        if "imported_source_inventory" in inputs_by_field
        else {}
    )
    snapshot.update(custody_json={"preparation": preparation_by_field}, accounting_json=logical_accounting_by_key)
    named_catalog_preparation(snapshot, control_schema)
    columns = tuple(column for column in SNAPSHOT_COLUMNS if column != "published_at")
    json_columns = {"custody_json", "accounting_json", "source_vector_json"}
    parameters = ",".join(
        f"${index}" + ("::jsonb" if column in json_columns else "") for index, column in enumerate(columns, 1)
    )
    await connection.execute(
        f"INSERT INTO {storage_identifier(control_schema)}.registry_fhir_catalog_snapshot"
        f"({','.join(columns)}) VALUES({parameters})",
        *(canonical_json(snapshot[column]) if column in json_columns else snapshot[column] for column in columns),
    )


async def admit_catalog_preparation(connection, snapshot, *, control_schema, roles):
    """Admit or resume the genuine catalog run recorded in the candidate checkpoint."""
    import hashlib

    from process.registry_named_preparation_records import NativePreparationAdmission
    from process.registry_named_preparation_store import NamedPreparationStore

    handoff = named_catalog_preparation(snapshot, control_schema)
    if handoff is None:
        _invalid("preparation_required")
    candidate, generation = handoff["candidate_id"], snapshot["metadata_generation"]
    request = NativePreparationAdmission(
        preparation_id=candidate,
        node_id=control_schema,
        importer_id="catalog",
        dataset_key=generation,
        run_id=candidate,
        generation_id=candidate,
        publication_fence=candidate,
        idempotency_key="catalog:" + generation,
        request_sha256=hashlib.sha256(canonical_json(handoff).encode()).hexdigest(),
    )
    store = NamedPreparationStore(connection, named_catalog_preparation_roles(roles), kind="catalog")
    row, claim = await store.admit_named(request, handoff, attempt_id=candidate)
    return store, row, claim


def _invalid(reason):
    raise ValueError("registry_fhir_catalog_store_" + reason)


def _target(target):
    if type(target) is not FHIRCatalogTarget:
        _invalid("target_invalid")
    return storage_identifier(target.schema_name)


def _bounds(max_rows, max_bytes):
    if (
        type(max_rows) is not int
        or not 1 <= max_rows <= 10000
        or type(max_bytes) is not int
        or not 1 <= max_bytes <= MAX_BYTES
    ):
        _invalid("bounds_invalid")


def _digest(generation):
    if type(generation) is not str or re.fullmatch(r"[0-9a-f]{64}", generation) is None:
        _invalid("generation_invalid")


def _transaction(connection):
    if not connection.is_in_transaction():
        _invalid("transaction_required")


def _table(table, columns=None):
    if table not in TABLE_COLUMNS:
        _invalid("table_invalid")
    selected_columns = TABLE_COLUMNS[table] if columns is None else tuple(columns)
    allowed_columns = (TABLE_COLUMNS[table],)
    if table == "registry_fhir_catalog_source":
        allowed_columns += (TABLE_COLUMNS[table][:-1],)
    if selected_columns not in allowed_columns:
        _invalid("columns_invalid")
    return selected_columns


async def _unregistered(connection, target, control_schema):
    if not connection.is_in_transaction():
        _invalid("transaction_required")
    if await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {storage_identifier(control_schema)}.registry_fhir_catalog_snapshot WHERE schema_name=$1)",
        target.schema_name,
    ):
        _invalid("snapshot_immutable")


async def _lock_candidate_heaps(connection, target):
    namespace = _target(target)
    heaps = ",".join(namespace + "." + table for table in sorted(PHYSICAL_TABLES))
    await connection.execute("LOCK TABLE " + heaps + " IN ROW EXCLUSIVE MODE")


async def _mutable(connection, target, loader_role, control_schema):
    storage_identifier(loader_role)
    if not connection.is_in_transaction():
        _invalid("transaction_required")
    scope = _COPY_LANDINGS.get()
    if not (scope and scope["writer"] is connection and scope["candidate"] is target):
        await _lock_candidate_heaps(connection, target)
    await _unregistered(connection, target, control_schema)


@asynccontextmanager
async def saved_catalog_maintenance_settings(
    connection, *, maintenance_work_mem="1GB", max_parallel_maintenance_workers="4"
):
    """Temporarily raise index build settings inside a transaction or savepoint without leaking."""
    if not hasattr(connection, "fetchval") or (
        hasattr(connection, "is_in_transaction") and not connection.is_in_transaction()
    ):
        yield
        return
    prior_mem = await connection.fetchval("SELECT current_setting('maintenance_work_mem')")
    prior_workers = await connection.fetchval("SELECT current_setting('max_parallel_maintenance_workers')")
    try:
        await connection.execute("SELECT set_config('maintenance_work_mem', $1, true)", maintenance_work_mem)
        await connection.execute(
            "SELECT set_config('max_parallel_maintenance_workers', $1, true)", max_parallel_maintenance_workers
        )
        yield
    finally:
        if not hasattr(connection, "is_in_transaction") or connection.is_in_transaction():
            with suppress(Exception):
                await connection.execute("SELECT set_config('maintenance_work_mem', $1, true)", prior_mem)
                await connection.execute(
                    "SELECT set_config('max_parallel_maintenance_workers', $1, true)", prior_workers
                )


_BINDING_EVIDENCE_INDEX_SQL = (
    "CREATE INDEX registry_fhir_catalog_binding_evidence_idx ON {namespace}.registry_fhir_catalog_binding "
    "((document_json->>'evidence_id') COLLATE \"C\")"
)


async def create_fhir_catalog_candidate(connection, target, *, loader_role, control_schema, defer_primary_keys=False):
    """Create fresh heaps and indexes needed while assembling their projection."""
    namespace = _target(target)
    role = storage_identifier(loader_role)
    await _unregistered(connection, target, control_schema)
    async with connection.transaction():
        await connection.execute(f"CREATE SCHEMA {namespace} AUTHORIZATION {role}")
        for table in sorted(PHYSICAL_TABLES):
            await connection.execute(table_sql(namespace, table, defer_primary_keys=defer_primary_keys)[0])
            # The configured loader writes its own candidate; a no-op when it created the heap.
            await connection.execute(f"ALTER TABLE {namespace}.{table} OWNER TO {role}")
        if not defer_primary_keys:
            await connection.execute(_BINDING_EVIDENCE_INDEX_SQL.format(namespace=namespace))
        await _mutable(connection, target, loader_role, control_schema)
    return len(PHYSICAL_TABLES)


async def has_discarded_fhir_catalog_candidate(connection, target, *, loader_role, control_schema):
    """Remove only an unregistered candidate through its configured loader."""
    _transaction(connection)
    namespace = _target(target)
    await _unregistered(connection, target, control_schema)
    if not await connection.fetchval("SELECT to_regnamespace($1) IS NOT NULL", target.schema_name):
        return False
    await _mutable(connection, target, loader_role, control_schema)
    heaps = ",".join(namespace + "." + table for table in sorted(PHYSICAL_TABLES))
    await connection.execute("LOCK TABLE " + heaps + " IN ACCESS EXCLUSIVE MODE")
    await _unregistered(connection, target, control_schema)
    await connection.execute("DROP TABLE " + heaps)
    # Built at the index step, so an interrupted candidate may not have it yet.
    await connection.execute(
        f"DROP TABLE IF EXISTS {namespace}.{NETWORK_COMPANY_TABLE},{namespace}.{NETWORK_COMPANY_ROLLUP_TABLE}"
    )
    await connection.execute("DROP SCHEMA " + namespace)
    return True


discard_fhir_catalog_candidate = has_discarded_fhir_catalog_candidate


async def _prepare_index_build_session(connection, namespace: str) -> None:
    """Drop any leftover transient staging indexes and tune maintenance workers for final indexing."""
    await connection.execute(
        f"DROP INDEX IF EXISTS {namespace}._staging_rel_source_gen_idx,{namespace}._staging_rel_binding_idx"
    )
    await connection.execute("SET LOCAL maintenance_work_mem = '2GB'")
    await connection.execute("SET LOCAL max_parallel_maintenance_workers = 4")


@dataclass(slots=True)
class _CatalogIndexProgress:
    """Track remaining per-table index jobs and total pending statements for one parallel run."""

    namespace: str
    remaining_by_table: dict[str, int]
    remaining_jobs: int
    worker_count: int


def _prioritize_gin_jobs(jobs):
    """Order GIN index jobs and heaviest catalog tables first for optimal multi-worker overlap."""
    return tuple(sorted(jobs, key=lambda job: (0 if "USING gin " in job[1] else 1, _TABLE_INDEX_WEIGHT.get(job[0], 5))))


def _pool_worker_limit(pool, max_workers: int) -> int:
    get_max_size = getattr(pool, "get_max_size", None)
    pool_limit = int(get_max_size()) if callable(get_max_size) else max_workers
    return max(1, min(int(max_workers), pool_limit))


def _enqueue_table_jobs(queue: asyncio.Queue[tuple[str | None, str] | None], jobs, namespace: str, table_names) -> None:
    """Push prioritized table index jobs and queue ANALYZE immediately for any index-free tables."""
    for job in jobs:
        queue.put_nowait(job)
    indexed_tables = {table_name for table_name, _stmt in jobs}
    for table_name in table_names:
        if table_name not in indexed_tables:
            queue.put_nowait((None, f"ANALYZE {namespace}.{table_name}"))


async def _run_catalog_index_worker(
    pool, queue: asyncio.Queue[tuple[str | None, str] | None], progress: _CatalogIndexProgress
) -> None:
    while True:
        job = await queue.get()
        if job is None:
            return
        table_name, statement = job
        async with pool.acquire() as worker_conn, worker_conn.transaction():
            await worker_conn.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
            await worker_conn.execute("SET LOCAL statement_timeout = '0'")
            await worker_conn.execute("SET LOCAL maintenance_work_mem = '1GB'")
            await worker_conn.execute("SET LOCAL max_parallel_maintenance_workers = 2")
            await worker_conn.execute(statement)
        if table_name is not None:
            progress.remaining_by_table[table_name] -= 1
            if progress.remaining_by_table[table_name] == 0 and table_name not in _PREANALYZED_CATALOG_TABLES:
                queue.put_nowait((None, f"ANALYZE {progress.namespace}.{table_name}"))
        progress.remaining_jobs -= 1
        if progress.remaining_jobs == 0:
            for _ in range(progress.worker_count):
                queue.put_nowait(None)


async def _run_catalog_index_queue(
    pool, queue: asyncio.Queue[tuple[str | None, str] | None], progress: _CatalogIndexProgress
) -> None:
    first_failure = None
    try:
        async with asyncio.TaskGroup() as group:
            tasks = [
                group.create_task(_run_catalog_index_worker(pool, queue, progress))
                for _ in range(progress.worker_count)
            ]
    except* Exception as exc_group:
        first_failure = exc_group.exceptions[0]
    if first_failure is not None:
        raise first_failure
    for task in tasks:
        task.result()


async def _populate_derived_catalog_table(
    connection, copy_target, table_name: str, create_sql: str, insert_sql: str, *, loader_role, control_schema
) -> None:
    """Create, assign ownership, and populate one derived catalog summary table."""
    namespace = _target(copy_target)
    owner = storage_identifier(loader_role)
    async with connection.transaction():
        await _unregistered(connection, copy_target, control_schema)
        await connection.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        await connection.execute("SET LOCAL work_mem = '512MB'")
        await connection.execute("SET LOCAL max_parallel_workers_per_gather = 4")
        await connection.execute(create_sql)
        await connection.execute(f"ALTER TABLE {namespace}.{table_name} OWNER TO {owner}")
        await connection.execute(insert_sql)


async def _cancel_and_drain_index_task(
    index_task: asyncio.Task, queue: asyncio.Queue[tuple[str | None, str] | None], worker_count: int
) -> None:
    for _ in range(worker_count):
        queue.put_nowait(None)
    if not index_task.done():
        index_task.cancel()
    with suppress(BaseException):
        await index_task


def _catalog_index_job_plan(namespace: str, trigram: str):
    """Build prioritized physical, summary, and rollup index job tuples plus per-table counts."""
    physical_jobs = _prioritize_gin_jobs(
        [
            (table, stmt)
            for table in sorted(PHYSICAL_TABLES)
            for stmt in table_sql(namespace, table, trigram_schema=trigram)[1:]
        ]
    )
    summary_statements, rollup_statements = network_company_index_sql(namespace, trigram_schema=trigram)
    summary_jobs = _prioritize_gin_jobs([(NETWORK_COMPANY_TABLE, stmt) for stmt in summary_statements])
    rollup_jobs = _prioritize_gin_jobs([(NETWORK_COMPANY_ROLLUP_TABLE, stmt) for stmt in rollup_statements])
    all_tables = (*sorted(PHYSICAL_TABLES), NETWORK_COMPANY_TABLE, NETWORK_COMPANY_ROLLUP_TABLE)
    remaining_by_table = dict.fromkeys(all_tables, 0)
    for table_name, _stmt in (*physical_jobs, *summary_jobs, *rollup_jobs):
        remaining_by_table[table_name] += 1
    return physical_jobs, summary_jobs, rollup_jobs, remaining_by_table


async def _run_parallel_catalog_index_pipeline(
    connection,
    copy_target,
    pool,
    job_plan,
    *,
    loader_role,
    control_schema,
) -> None:
    """Overlap physical indexes, derived summary tables, rollup indexes, and ANALYZE across workers."""
    from process.uhc_flex_practitioner_async_safety import drain_operation

    namespace = _target(copy_target)
    physical_jobs, summary_jobs, rollup_jobs, remaining_by_table = job_plan
    create_summary, insert_summary, create_rollup, insert_rollup = network_company_table_sql(namespace)
    worker_count = _pool_worker_limit(pool, _CATALOG_INDEX_WORKER_COUNT)
    progress = _CatalogIndexProgress(
        namespace=namespace,
        remaining_by_table=dict(remaining_by_table),
        remaining_jobs=(
            len(physical_jobs)
            + len(summary_jobs)
            + len(rollup_jobs)
            + sum(1 for table in remaining_by_table if table not in _PREANALYZED_CATALOG_TABLES)
        ),
        worker_count=worker_count,
    )
    queue: asyncio.Queue[tuple[str | None, str] | None] = asyncio.Queue()
    _enqueue_table_jobs(
        queue,
        physical_jobs,
        namespace,
        [table for table in sorted(PHYSICAL_TABLES) if table not in _PREANALYZED_CATALOG_TABLES],
    )
    index_task = asyncio.create_task(_run_catalog_index_queue(pool, queue, progress))
    derived_stages = (
        (NETWORK_COMPANY_TABLE, create_summary, insert_summary, summary_jobs),
        (NETWORK_COMPANY_ROLLUP_TABLE, create_rollup, insert_rollup, rollup_jobs),
    )
    try:
        for table_name, create_sql, insert_sql, stage_jobs in derived_stages:
            await _populate_derived_catalog_table(
                connection,
                copy_target,
                table_name,
                create_sql,
                insert_sql,
                loader_role=loader_role,
                control_schema=control_schema,
            )
            if index_task.done():
                index_task.result()
            _enqueue_table_jobs(queue, stage_jobs, namespace, (table_name,))
        await index_task
    except BaseException:
        await drain_operation(_cancel_and_drain_index_task(index_task, queue, worker_count), preserve_cancellation=True)
        raise


async def _analyze_table_on_worker(pool, namespace: str, table: str) -> None:
    async with pool.acquire() as worker_conn, worker_conn.transaction():
        await worker_conn.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        await worker_conn.execute("SET LOCAL statement_timeout = '0'")
        await worker_conn.execute(f"ANALYZE {namespace}.{table}")


async def _create_fhir_catalog_indexes_parallel(
    connection, copy_target, *, loader_role, control_schema, trigram_schema, pool_factory
) -> int:
    """Build physical and derived catalog indexes across a bounded worker pool while overlapping summaries."""
    namespace = _target(copy_target)
    trigram = storage_identifier(trigram_schema)
    job_plan = _catalog_index_job_plan(namespace, trigram)

    async with connection.transaction():
        await _mutable(connection, copy_target, loader_role, control_schema)
        await connection.execute(
            f"DROP INDEX IF EXISTS {namespace}._staging_rel_source_gen_idx,{namespace}._staging_rel_binding_idx"
        )

    async with pool_factory(max_workers=_CATALOG_INDEX_WORKER_COUNT) as pool:
        selected_error: BaseException | None = None
        try:
            async with asyncio.TaskGroup() as group:
                for table in sorted(_PREANALYZED_CATALOG_TABLES):
                    group.create_task(_analyze_table_on_worker(pool, namespace, table))
        except BaseExceptionGroup as exc_group:
            current: BaseException = exc_group
            while isinstance(current, BaseExceptionGroup) and current.exceptions:
                current = current.exceptions[0]
            selected_error = current
        if selected_error is not None:
            raise selected_error
        await _run_parallel_catalog_index_pipeline(
            connection,
            copy_target,
            pool,
            job_plan,
            loader_role=loader_role,
            control_schema=control_schema,
        )

    return len(job_plan[0])


async def _create_fhir_catalog_indexes_sequential(
    connection, copy_target, *, loader_role, control_schema, trigram_schema
) -> int:
    """Build catalog indexes and derived summaries sequentially inside the caller's transaction."""
    namespace = _target(copy_target)
    _transaction(connection)
    trigram = storage_identifier(trigram_schema)
    async with connection.transaction():
        await _mutable(connection, copy_target, loader_role, control_schema)
        await _prepare_index_build_session(connection, namespace)
        built_index_count = 0
        for table in sorted(PHYSICAL_TABLES):
            for statement in table_sql(namespace, table, trigram_schema=trigram)[1:]:
                await connection.execute(statement)
                built_index_count += 1
            await connection.execute(f"ANALYZE {namespace}.{table}")
        # Keep derived summary and rollup hash aggregations in memory to reduce spilling.
        await connection.execute("SET LOCAL work_mem = '512MB'")
        create, *summary = network_company_sql(namespace, trigram_schema=trigram)
        await connection.execute(create)
        await connection.execute(
            f"ALTER TABLE {namespace}.{NETWORK_COMPANY_TABLE} OWNER TO {storage_identifier(loader_role)}"
        )
        for statement in summary:
            await connection.execute(statement)
        await connection.execute(
            f"ALTER TABLE {namespace}.{NETWORK_COMPANY_ROLLUP_TABLE} OWNER TO {storage_identifier(loader_role)}"
        )
    return built_index_count


async def create_fhir_catalog_indexes(connection, target, *, loader_role, control_schema, trigram_schema="public"):
    """Prepare secondary indexes and statistics on the completed candidate."""
    pool_factory = current_catalog_index_pool_factory()
    if pool_factory is not None and not connection.is_in_transaction():
        return await _create_fhir_catalog_indexes_parallel(
            connection,
            target,
            loader_role=loader_role,
            control_schema=control_schema,
            trigram_schema=trigram_schema,
            pool_factory=pool_factory,
        )
    return await _create_fhir_catalog_indexes_sequential(
        connection,
        target,
        loader_role=loader_role,
        control_schema=control_schema,
        trigram_schema=trigram_schema,
    )


def _payload_size(value):
    if value is None:
        return 0
    if isinstance(value, str):
        return len(value.encode("utf-8")) + 1
    if isinstance(value, UUID):
        return 16
    if isinstance(value, bool):
        return 1
    if isinstance(value, int):
        return 8
    if isinstance(value, datetime | date):
        return max(8, len(value.isoformat().encode()))
    if isinstance(value, list | tuple):
        return 20 + sum(4 + _payload_size(entry) for entry in value)
    _invalid("row_value_invalid")


def _batches(rows, columns, max_rows, max_bytes):
    batch_rows, batch_bytes = [], 21
    for row in rows:
        if not isinstance(row, tuple | list) or len(row) != len(columns):
            _invalid("row_shape_invalid")
        row_bytes = 2 + sum(8 + _payload_size(value) for value in row)
        if row_bytes + 21 > max_bytes:
            _invalid("row_too_large")
        if batch_rows and (len(batch_rows) == max_rows or batch_bytes + row_bytes > max_bytes):
            yield batch_rows, batch_bytes
            batch_rows, batch_bytes = [], 21
        batch_rows.append(tuple(row))
        batch_bytes += row_bytes
    if batch_rows:
        yield batch_rows, batch_bytes


def _conflict(table, columns, mode):
    keys = tuple(name for name, _ in _KEYS[table])
    if mode == "preserve":
        return "ON CONFLICT (" + ",".join(keys) + ") DO NOTHING"
    if mode != "replace":
        _invalid("mode_invalid")
    update_columns = tuple(name for name in columns if name not in keys)
    assignments = ",".join(name + "=EXCLUDED." + name for name in update_columns)
    if len(update_columns) == 1:
        column = update_columns[0]
        distinct_guard = f" WHERE {table}.{column} IS DISTINCT FROM EXCLUDED.{column}"
    else:
        existing = ",".join(f"{table}.{name}" for name in update_columns)
        incoming = ",".join(f"EXCLUDED.{name}" for name in update_columns)
        distinct_guard = f" WHERE ({existing}) IS DISTINCT FROM ({incoming})"
    return "ON CONFLICT (" + ",".join(keys) + ") DO UPDATE SET " + assignments + distinct_guard


def _write_options(options):
    default_by_name = {"mode": "replace", "columns": None, "max_rows": DEFAULT_ROWS, "max_bytes": DEFAULT_BYTES}
    if set(options) - set(default_by_name):
        _invalid("options_invalid")
    option_by_name = {**default_by_name, **options}
    return tuple(option_by_name[name] for name in ("mode", "columns", "max_rows", "max_bytes"))


def _create_landing_sql(landing, namespace, table):
    return f"CREATE TEMP TABLE {landing} (LIKE {namespace}.{table} INCLUDING DEFAULTS) ON COMMIT DROP"


@asynccontextmanager
async def fhir_catalog_copy_landings(connection, target):
    """Create this private candidate's COPY tables in its outer transaction, before any per-write savepoints."""
    _transaction(connection)
    namespace = _target(target)
    await _lock_candidate_heaps(connection, target)
    landings_by_table = {table: "fhir_landing_" + uuid4().hex for table in TABLE_COLUMNS}
    await connection.execute(
        ";".join(_create_landing_sql(name, namespace, table) for table, name in landings_by_table.items())
    )
    scope_by_field = {"writer": connection, "candidate": target, "tables": landings_by_table}
    token = _COPY_LANDINGS.set(scope_by_field)
    try:
        yield
    finally:
        _COPY_LANDINGS.reset(token)
        scope_by_field.clear()  # Child tasks can inherit this context and outlive the transaction.


def _shared_landing(connection, target, table):
    scope = _COPY_LANDINGS.get()
    if scope and scope["writer"] is connection and scope["candidate"] is target:
        return scope["tables"][table]
    return None


async def write_fhir_catalog_rows(
    connection,
    copy_target,
    table,
    copy_rows,
    *,
    loader_role,
    control_schema,
    **options,
):
    """COPY bounded landing batches and apply one set upsert per batch."""
    mode, columns, max_rows, max_bytes = _write_options(options)
    selected_columns = _table(table, columns)
    _transaction(connection)
    conflict = _conflict(table, selected_columns, mode)
    _bounds(max_rows, max_bytes)
    namespace = _target(copy_target)
    shared_landing = _shared_landing(connection, copy_target, table)
    landing = shared_landing or "fhir_landing_" + uuid4().hex
    column_sql = ",".join(selected_columns)
    keys = ",".join(name for name, _ in _KEYS[table])
    accounting_by_name = {"input_rows": 0, "affected_rows": 0, "batches": 0, "payload_bytes": 0}
    async with connection.transaction():
        await _mutable(connection, copy_target, loader_role, control_schema)
        if shared_landing is None:
            await connection.execute(_create_landing_sql(landing, namespace, table))
        for batch_rows, batch_bytes in _batches(copy_rows, selected_columns, max_rows, max_bytes):
            await connection.execute(f"TRUNCATE pg_temp.{landing}")
            await connection.copy_records_to_table(
                landing, records=batch_rows, columns=selected_columns, schema_name="pg_temp"
            )
            command_status = await connection.execute(
                f"INSERT INTO {namespace}.{table} ({column_sql}) SELECT DISTINCT ON ({keys}) {column_sql} "
                f"FROM pg_temp.{landing} ORDER BY {keys},ctid DESC {conflict}"
            )
            accounting_by_name["input_rows"] += len(batch_rows)
            accounting_by_name["affected_rows"] += int(command_status.rsplit(" ", 1)[-1])
            accounting_by_name["batches"] += 1
            accounting_by_name["payload_bytes"] += batch_bytes
        if shared_landing is None:
            await connection.execute(f"DROP TABLE pg_temp.{landing}")
    return accounting_by_name


async def replace_fhir_catalog_relationships(connection, target, source_generations, *, loader_role, control_schema):
    """Remove selected derived edges only; observations and old editions stay retained."""
    generations = tuple(source_generations)
    _transaction(connection)
    for generation in generations:
        _digest(generation)
    if len(generations) > 10000:
        _invalid("bounds_invalid")
    namespace = _target(target)
    async with connection.transaction():
        await _mutable(connection, target, loader_role, control_schema)
        result = await connection.execute(
            f"DELETE FROM {namespace}.registry_fhir_catalog_relationship WHERE source_generation=ANY($1::text[])",
            generations,
        )
    return int(result.rsplit(" ", 1)[-1])


_COPY_TABLE_ORDER = (
    "registry_fhir_catalog_source",
    "registry_fhir_catalog_observation",
    "registry_fhir_catalog_binding",
    "registry_fhir_catalog_relationship",
    "registry_fhir_catalog_network",
)
_AUTOMATIC_BINDING_FILTER = (
    "document_json->>'source_system'='fhir' "
    "AND document_json->'source_scope' ? 'organization_id' "
    "AND split_part(document_json->>'evidence_id',':',1)=ANY($2::text[])"
)


def _binding_document_copy_expr(*, current_status_param: int | None) -> str:
    if current_status_param is None:
        return 'document_json||\'{"status":"last_good"}\'::jsonb'
    return (
        "document_json||CASE WHEN NOT(document_json->'source_scope' ? 'insurance_plan_id') "
        f"AND split_part(document_json->>'evidence_id',':',1)=ANY(${current_status_param}::text[]) "
        'THEN \'{"status":"current"}\'::jsonb ELSE \'{"status":"last_good"}\'::jsonb END'
    )


def _copy_sql(
    previous_schema,
    candidate_schema,
    table,
    *,
    skip_automatic_bindings=False,
    current_status_param: int | None = None,
    include_conflict: bool = True,
):
    columns = TABLE_COLUMNS[table]
    expressions = [
        "$1::text"
        if name == "metadata_generation"
        else _binding_document_copy_expr(current_status_param=current_status_param)
        if table.endswith("_binding") and name == "document_json"
        else name
        for name in columns
    ]
    conflict_suffix = f" {_conflict(table, columns, 'preserve')}" if include_conflict else ""
    if not skip_automatic_bindings or table in {"registry_fhir_catalog_source", "registry_fhir_catalog_observation"}:
        return (
            f"INSERT INTO {candidate_schema}.{table} ({','.join(columns)}) "
            f"SELECT {','.join(expressions)} FROM {previous_schema}.{table} "
            f"WHERE $1::text IS NOT NULL{conflict_suffix}"
        )
    if table == "registry_fhir_catalog_binding":
        return (
            f"INSERT INTO {candidate_schema}.{table} ({','.join(columns)}) "
            f"SELECT {','.join(expressions)} FROM {previous_schema}.{table} "
            f"WHERE $1::text IS NOT NULL AND NOT ({_AUTOMATIC_BINDING_FILTER}){conflict_suffix}"
        )
    if table == "registry_fhir_catalog_relationship":
        return (
            f"INSERT INTO {candidate_schema}.{table} ({','.join(columns)}) "
            f"SELECT {','.join(expressions)} FROM {previous_schema}.{table} "
            f"WHERE $1::text IS NOT NULL AND NOT (source_generation=ANY($2::text[])){conflict_suffix}"
        )
    prefixed_expressions = [
        expression if name == "metadata_generation" else f"prev.{expression}"
        for name, expression in zip(columns, expressions, strict=True)
    ]
    # De Morgan rewrite keeps top-level AND NOT EXISTS so PostgreSQL plans linear Hash Anti Joins.
    return (
        "WITH skipped_networks AS MATERIALIZED ("
        f"SELECT DISTINCT network_id FROM {previous_schema}.registry_fhir_catalog_binding "
        f"WHERE {_AUTOMATIC_BINDING_FILTER}), "
        "dropped_networks AS MATERIALIZED ("
        "SELECT skipped.network_id FROM skipped_networks skipped "
        f"WHERE NOT EXISTS(SELECT FROM {candidate_schema}.registry_fhir_catalog_binding kept_binding "
        "WHERE kept_binding.network_id=skipped.network_id) "
        f"AND NOT EXISTS(SELECT FROM {candidate_schema}.registry_fhir_catalog_relationship kept_edge "
        "WHERE kept_edge.network_id=skipped.network_id)) "
        f"INSERT INTO {candidate_schema}.{table} ({','.join(columns)}) "
        f"SELECT {','.join(prefixed_expressions)} FROM {previous_schema}.{table} prev "
        "WHERE $1::text IS NOT NULL "
        f"AND NOT EXISTS(SELECT FROM dropped_networks dropped WHERE dropped.network_id=prev.network_id){conflict_suffix}"
    )


def _previous_totals_sql(previous_schema, table_names):
    selects = ",".join(
        f"(SELECT jsonb_build_array(count(*),coalesce(sum(pg_column_size(stored)),0)::bigint)::text "
        f"FROM {previous_schema}.{table} stored) AS {table}"
        for table in table_names
    )
    return "SELECT " + selects


async def copy_pending_fhir_observations(
    connection, copy_target, snapshot, previous, current_by_generation, donor_reader, *, loader_role, control_schema
):
    """Copy exact observed facts from one validated, unpublished candidate before normal projection."""
    carried_generations = (
        {entry["source_generation"] for entry in previous["source_vector_json"]} if previous else set()
    )
    wanted_by_generation = {
        generation: disposition
        for generation, disposition in current_by_generation.items()
        if generation not in carried_generations
        and isinstance(disposition.descriptor, dict)
        and isinstance(admission := disposition.descriptor.get("admission"), dict)
        and admission.get("contract") == CATALOG_OBSERVATION_CONTRACT
    }
    if not wanted_by_generation:
        return {}
    transform_by_generation = {
        entry["source_generation"]: entry.get("extraction_transform")
        for entry in snapshot["source_vector_json"]
        if entry["source_generation"] in wanted_by_generation
    }
    donor = await _select_observation_donor(donor_reader, control_schema, snapshot, transform_by_generation)
    if donor is None:
        return {}
    donor_schema = storage_identifier(donor["schema_name"])
    candidate_schema = _target(copy_target)
    requested_descriptors = [
        {
            "generation": generation,
            "descriptor": wanted_by_generation[generation].descriptor,
            "accepted_at": wanted_by_generation[generation].accepted_at.isoformat(),
        }
        for generation in donor["generations"]
    ]
    try:
        async with connection.transaction():
            await _mutable(connection, copy_target, loader_role, control_schema)
            generations = await _copy_observation_rows(
                connection, candidate_schema, donor_schema, requested_descriptors
            )
    except UndefinedTableError, InvalidSchemaNameError, InsufficientPrivilegeError:
        # An unavailable optional donor rolls back the partial copy and falls back to ordinary extraction.
        return {}
    return dict.fromkeys(generations, donor["metadata_generation"])


async def _select_observation_donor(donor_reader, control_schema, snapshot, transform_by_generation):
    async with donor_reader as sealer:
        return await sealer.fetchrow(
            "SELECT s.schema_name,s.metadata_generation,overlap.generations "
            f"FROM {storage_identifier(control_schema)}.registry_fhir_catalog_snapshot s "
            "JOIN hp_snapshot_retention.preparation_relation r ON r.schema_name=s.schema_name "
            "AND r.relation_name='registry_fhir_catalog_observation' "
            "JOIN hp_snapshot_retention.preparation p ON p.preparation_id=r.preparation_id "
            "AND p.node_id=$5 AND p.importer_id='catalog' AND p.dataset_key=s.metadata_generation "
            "AND p.state='validated' AND NOT p.cancellation_requested "
            "CROSS JOIN LATERAL (SELECT array_agg(v->>'source_generation') AS generations "
            "FROM jsonb_array_elements(source_vector_json) v WHERE v->>'status'='current' "
            "AND $4::jsonb ? (v->>'source_generation') "
            "AND ($4::jsonb->>(v->>'source_generation')) IS NOT DISTINCT FROM (v->>'extraction_transform')) overlap "
            "WHERE standing_grant_sha256=$1 AND metadata_approved_revision=$2 AND projector_version=$3 "
            "AND s.published_at IS NULL "
            "AND overlap.generations IS NOT NULL "
            "ORDER BY cardinality(overlap.generations) DESC,as_of DESC,metadata_generation DESC LIMIT 1",
            snapshot["standing_grant_sha256"],
            snapshot["metadata_approved_revision"],
            snapshot["projector_version"],
            canonical_json(transform_by_generation),
            control_schema,
        )


async def _copy_observation_rows(connection, candidate_schema, donor_schema, requested_descriptors):
    source_rows = await connection.fetch(
        f"INSERT INTO {candidate_schema}.registry_fhir_catalog_source "
        "(source_generation,source_id,descriptor_json,profile,source_rows,observation_rows,accepted_at) "
        "SELECT s.source_generation,s.source_id,s.descriptor_json,s.profile,s.source_rows,s.observation_rows,r.accepted_at "
        f"FROM {donor_schema}.registry_fhir_catalog_source s JOIN jsonb_to_recordset($1::jsonb) "
        "AS r(generation text,descriptor jsonb,accepted_at timestamptz) "
        "ON s.source_generation=r.generation AND s.descriptor_json=r.descriptor "
        "RETURNING source_generation,observation_rows",
        canonical_json(requested_descriptors),
    )
    generations = [copied_source["source_generation"] for copied_source in source_rows]
    columns = ",".join(TABLE_COLUMNS["registry_fhir_catalog_observation"])
    copied = await connection.execute(
        f"INSERT INTO {candidate_schema}.registry_fhir_catalog_observation ({columns}) "
        f"SELECT {columns} FROM {donor_schema}.registry_fhir_catalog_observation WHERE source_generation=ANY($1::text[])",
        generations,
    )
    if int(copied.rsplit(" ", 1)[1]) != sum(copied_source["observation_rows"] for copied_source in source_rows):
        _invalid("observation_count_changed")
    return generations


def _validated_generation_tuple(generations) -> tuple[str, ...]:
    validated_generations = tuple(generations)
    for generation in validated_generations:
        _digest(generation)
    if len(validated_generations) > 10000:
        _invalid("bounds_invalid")
    return validated_generations


async def _require_empty_unindexed_candidate(connection, copy_target, namespace):
    """Fail closed before unindexed bulk copy if any physical table has existing indexes or rows."""
    has_indexes = await connection.fetchval(
        "SELECT EXISTS("
        "SELECT 1 FROM pg_catalog.pg_index i "
        "JOIN pg_catalog.pg_class c ON c.oid=i.indrelid "
        "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relname=ANY($2::text[]))",
        copy_target.schema_name,
        list(sorted(PHYSICAL_TABLES)),
    )
    if has_indexes:
        _invalid("candidate_indexed")
    nonempty_checks = " OR ".join(
        f"EXISTS(SELECT 1 FROM {namespace}.{table} LIMIT 1)" for table in sorted(PHYSICAL_TABLES)
    )
    if await connection.fetchval(f"SELECT {nonempty_checks}"):
        _invalid("candidate_not_empty")


async def _build_candidate_primary_keys(connection, namespace):
    """Build all five physical primary keys and the binding evidence index bottom-up after bulk copy."""
    async with saved_catalog_maintenance_settings(connection):
        for table in sorted(PHYSICAL_TABLES):
            for statement in primary_key_index_sql(namespace, table):
                await connection.execute(statement)
        await connection.execute(_BINDING_EVIDENCE_INDEX_SQL.format(namespace=namespace))


@dataclass(frozen=True, slots=True)
class _CatalogCopySpec:
    loader_role: str
    control_schema: str
    skip_automatic_binding_generations: tuple[str, ...] = ()
    skip_source_generations: tuple[str, ...] = ()
    current_status_generations: tuple[str, ...] = ()
    approved_revision: int | None = None
    build_primary_keys: bool = False
    pool_factory: object = None


async def _add_previous_totals_accounting(
    connection, previous_snapshot, previous: str, table_names: tuple[str, ...], accounting_by_name: dict
) -> None:
    from process.registry_fhir_catalog_copy_parallel import verified_previous_table_totals

    cached_totals = verified_previous_table_totals(previous_snapshot, table_names)
    if cached_totals is not None:
        for table in table_names:
            row_count, relation_bytes = cached_totals[table]
            accounting_by_name["input_rows"] += row_count
            if row_count:
                accounting_by_name["batches"] += 1
                accounting_by_name["payload_bytes"] += relation_bytes
        return
    totals_sql = _previous_totals_sql(previous, table_names)
    totals_rows = (
        await connection.fetch(totals_sql)
        if callable(getattr(connection, "fetch", None))
        else [await connection.fetchrow(totals_sql)]
    )
    totals_summary = totals_rows[0]
    for table in table_names:
        row_count, relation_bytes = json.loads(totals_summary[table])
        accounting_by_name["input_rows"] += row_count
        if row_count:
            accounting_by_name["batches"] += 1
            accounting_by_name["payload_bytes"] += relation_bytes


async def _run_sequential_catalog_copy(
    connection,
    copy_target,
    previous: str,
    namespace: str,
    table_names: tuple[str, ...],
    copy_params,
    spec: _CatalogCopySpec,
) -> int:
    """Execute filtered snapshot copy and optional deferred PK build on the caller's transaction."""
    from process.registry_fhir_catalog_copy_parallel import build_filtered_copy_query

    affected = 0
    async with connection.transaction():
        await _mutable(connection, copy_target, spec.loader_role, spec.control_schema)
        if spec.build_primary_keys:
            await _require_empty_unindexed_candidate(connection, copy_target, namespace)
        for table in table_names:
            conflict_suffix = (
                "" if spec.build_primary_keys else f" {_conflict(table, TABLE_COLUMNS[table], 'preserve')}"
            )
            copy_query, arguments = build_filtered_copy_query(
                previous, namespace, table, TABLE_COLUMNS[table], copy_params, conflict_suffix=conflict_suffix
            )
            command_status = await connection.execute(copy_query, *arguments)
            affected += int(command_status.rsplit(" ", 1)[-1])
        if spec.build_primary_keys:
            await _build_candidate_primary_keys(connection, namespace)
    return affected


async def _copy_fhir_catalog_snapshot_with_spec(
    connection,
    previous_snapshot,
    copy_target,
    metadata_generation,
    spec: _CatalogCopySpec,
):
    """Carry validated named metadata tables forward set-based while preserving retained generations."""
    from process.network_phase_transactions import can_commit_phase, commit_phase, disable_coordinator_timeouts
    from process.registry_fhir_catalog_copy_parallel import FilteredCopyParams, run_parallel_catalog_copy

    _transaction(connection)
    _digest(metadata_generation)
    skipped_generations = _validated_generation_tuple(spec.skip_automatic_binding_generations)
    retired_generations = _validated_generation_tuple(spec.skip_source_generations)
    current_generations = _validated_generation_tuple(spec.current_status_generations)
    if retired_generations and (type(spec.approved_revision) is not int or spec.approved_revision < 0):
        _invalid("options_invalid")
    namespace = _target(copy_target)
    previous = storage_identifier(previous_snapshot["schema_name"])
    if previous == namespace:
        _invalid("snapshot_immutable")
    await validate_fhir_catalog_snapshot_record(connection, previous_snapshot)
    accounting_by_name = {"input_rows": 0, "affected_rows": 0, "batches": 0, "payload_bytes": 0}
    table_names = _COPY_TABLE_ORDER if (skipped_generations or retired_generations) else tuple(sorted(PHYSICAL_TABLES))
    copy_params = FilteredCopyParams(
        metadata_generation=metadata_generation,
        skip_automatic_binding_generations=skipped_generations,
        skip_source_generations=retired_generations,
        current_status_generations=current_generations,
        approved_revision=spec.approved_revision,
        control_schema=spec.control_schema,
        include_conflict=not spec.build_primary_keys,
    )
    if spec.build_primary_keys and spec.pool_factory is not None and can_commit_phase(connection):
        await _mutable(connection, copy_target, spec.loader_role, spec.control_schema)
        await _require_empty_unindexed_candidate(connection, copy_target, namespace)
        await commit_phase(connection)
        await disable_coordinator_timeouts(connection)
        accounting_by_name["affected_rows"] += await run_parallel_catalog_copy(
            connection, spec.pool_factory, previous, namespace, TABLE_COLUMNS, copy_params
        )
        await commit_phase(connection)
        await disable_coordinator_timeouts(connection)
    else:
        accounting_by_name["affected_rows"] += await _run_sequential_catalog_copy(
            connection, copy_target, previous, namespace, table_names, copy_params, spec
        )
    await _add_previous_totals_accounting(connection, previous_snapshot, previous, table_names, accounting_by_name)
    return accounting_by_name


def _copy_generation_sequence(value):
    if type(value) not in {list, tuple, set, frozenset}:
        _invalid("options_invalid")
    return tuple(value)


def _copy_options(options):
    default_by_name = {
        "skip_automatic_binding_generations": (),
        "skip_source_generations": (),
        "current_status_generations": (),
        "approved_revision": None,
        "build_primary_keys": False,
        "pool_factory": None,
    }
    if set(options) - set(default_by_name):
        _invalid("options_invalid")
    option_by_name = {**default_by_name, **options}
    build_primary_keys = option_by_name["build_primary_keys"]
    approved_revision = option_by_name["approved_revision"]
    if type(build_primary_keys) is not bool:
        _invalid("options_invalid")
    if approved_revision is not None and (type(approved_revision) is not int or approved_revision < 0):
        _invalid("options_invalid")
    return (
        _copy_generation_sequence(option_by_name["skip_automatic_binding_generations"]),
        _copy_generation_sequence(option_by_name["skip_source_generations"]),
        _copy_generation_sequence(option_by_name["current_status_generations"]),
        approved_revision,
        build_primary_keys,
        option_by_name["pool_factory"],
    )


async def copy_fhir_catalog_snapshot(
    connection,
    previous_snapshot,
    copy_target,
    metadata_generation,
    *,
    loader_role,
    control_schema,
    **options,
):
    """Carry validated named metadata tables forward set-based while preserving retained generations."""
    (
        skip_generations,
        retired_generations,
        current_generations,
        approved_revision,
        build_primary_keys,
        pool_factory,
    ) = _copy_options(options)
    return await _copy_fhir_catalog_snapshot_with_spec(
        connection,
        previous_snapshot,
        copy_target,
        metadata_generation,
        _CatalogCopySpec(
            loader_role=loader_role,
            control_schema=control_schema,
            skip_automatic_binding_generations=skip_generations,
            skip_source_generations=retired_generations,
            current_status_generations=current_generations,
            approved_revision=approved_revision,
            build_primary_keys=build_primary_keys,
            pool_factory=pool_factory,
        ),
    )

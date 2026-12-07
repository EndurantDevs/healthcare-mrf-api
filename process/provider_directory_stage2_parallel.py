# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded read-only worker pooling for Stage 2 provider-directory verification."""

from __future__ import annotations

import asyncio
import contextvars
import logging
import os
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from typing import Any, Generic, TypeVar

from db import connection as db_connection
from db.connection import ConnectionProxy, Database
from process import provider_directory_generic_source_policy as policy_scope

_LOGGER = logging.getLogger(__name__)
_DEFAULT_STAGE2_WORKERS = 4
_MAX_STAGE2_WORKERS = 16
_STAGE2_WORKERS_ENV = "HLTHPRT_STAGE2_PARALLEL_WORKERS"
_FROZEN_READER_POOL: contextvars.ContextVar[tuple[Callable[[], Any], int | None] | None] = contextvars.ContextVar(
    "provider_directory_frozen_reader_pool",
    default=None,
)

_WorkT = TypeVar("_WorkT")
_OutputT = TypeVar("_OutputT")


@contextmanager
def frozen_reader_pool_scope(
    connect_readonly: Callable[[], Any],
    *,
    max_workers: int | None = None,
) -> Any:
    """Bind an asyncpg read-only connection context factory for Stage 3 parallel reads."""
    token = _FROZEN_READER_POOL.set((connect_readonly, max_workers))
    try:
        yield
    finally:
        _FROZEN_READER_POOL.reset(token)


def has_frozen_reader_pool() -> bool:
    """Return True when a Stage 3 parallel read-only connection factory is active."""
    return _FROZEN_READER_POOL.get() is not None


def _configured_worker_limit(max_workers: int | None = None) -> int:
    if max_workers is not None:
        return max(1, min(int(max_workers), _MAX_STAGE2_WORKERS))
    raw_limit = os.getenv(_STAGE2_WORKERS_ENV, "").strip()
    if not raw_limit:
        return _DEFAULT_STAGE2_WORKERS
    try:
        parsed_limit = int(raw_limit)
    except ValueError:
        return _DEFAULT_STAGE2_WORKERS
    return max(1, min(parsed_limit, _MAX_STAGE2_WORKERS))


def _engine_pool_headroom(engine: Any, *, reserve: int) -> int | None:
    pool = getattr(engine, "pool", None)
    size_fn = getattr(pool, "size", None)
    checkedout_fn = getattr(pool, "checkedout", None)
    if not (callable(size_fn) and callable(checkedout_fn)):
        return None
    raw_overflow = getattr(pool, "_max_overflow", 0)
    if isinstance(raw_overflow, int) and raw_overflow < 0:
        return None
    max_overflow = raw_overflow if isinstance(raw_overflow, int) else 0
    total_capacity = int(size_fn()) + max_overflow
    return max(0, total_capacity - int(checkedout_fn()) - max(0, reserve))


def _readonly_pool_headroom(factory: Any) -> int | None:
    if not callable(getattr(factory, "readonly_transaction", None)):
        return None
    factory_engines = getattr(factory, "_engines", None)
    readonly_engine = factory_engines.get("readonly") if isinstance(factory_engines, dict) else None
    if readonly_engine is not None:
        headroom = _engine_pool_headroom(readonly_engine, reserve=0)
        if headroom is not None:
            return headroom
    pool_size = getattr(factory, "readonly_pool_size", None)
    return max(0, pool_size) if type(pool_size) is int else None


def available_sibling_readers(
    database: Any,
    *,
    include_primary: bool = True,
    max_workers: int | None = None,
    reserve: int = 1,
) -> int:
    """Return how many extra read-only source connections can safely run alongside C1."""
    frozen_pool = _FROZEN_READER_POOL.get()
    if frozen_pool is not None and not isinstance(database, Database):
        _, pool_max_workers = frozen_pool
        target_workers = _configured_worker_limit(max_workers if max_workers is not None else pool_max_workers)
        return max(0, target_workers - (1 if include_primary else 0))
    if not isinstance(database, Database):
        return 0
    factory = policy_scope._FACTORY.get()
    if factory is None or not callable(getattr(factory, "transaction", None)):
        return 0
    target_workers = _configured_worker_limit(max_workers)
    desired_extra = max(0, target_workers - (1 if include_primary else 0))
    if desired_extra == 0:
        return 0
    readonly_headroom = _readonly_pool_headroom(factory)
    if readonly_headroom is not None:
        return min(desired_extra, readonly_headroom)
    factory_engines = getattr(factory, "_engines", None)
    transaction_engine = factory_engines.get("transaction") if isinstance(factory_engines, dict) else None
    headrooms: list[int] = []
    for candidate_engine in (
        getattr(database, "engine", None),
        getattr(factory, "engine", None),
        getattr(factory, "publisher_engine", None),
        getattr(factory, "_engine", None),
        transaction_engine,
    ):
        if candidate_engine is None:
            continue
        headroom = _engine_pool_headroom(candidate_engine, reserve=reserve)
        if headroom is not None:
            headrooms.append(headroom)
    if headrooms:
        return min(desired_extra, min(headrooms))
    return desired_extra


async def disable_idle_in_transaction_timeout(connection: Any) -> None:
    """Disable idle-in-transaction timeout for CPU-bound validation and proof transactions."""
    execute = getattr(connection, "execute", None)
    if not callable(execute):
        return
    in_transaction = getattr(connection, "is_in_transaction", None)
    if callable(in_transaction) and not in_transaction():
        return
    await execute("SET LOCAL idle_in_transaction_session_timeout = '0'")


async def _disable_bound_publisher_idle_timeout() -> None:
    publisher = policy_scope._PUBLISHER.get()
    if publisher is not None:
        await disable_idle_in_transaction_timeout(getattr(publisher, "connection", None))


@asynccontextmanager
async def _sibling_reader_transaction(database: Any) -> AsyncIterator[Any]:
    """Open an isolated repeatable-read source transaction on the dedicated reader pool when available."""
    factory = policy_scope._FACTORY.get()
    if factory is not None and callable(getattr(factory, "readonly_transaction", None)):
        async with policy_scope.source_readonly_transaction(database, isolation="repeatable read") as session:
            await _disable_bound_publisher_idle_timeout()
            yield session
        return
    async with policy_scope.source_transaction(database, isolation="repeatable read") as session:
        await _disable_bound_publisher_idle_timeout()
        yield session


def _isolated_reader_context() -> contextvars.Context:
    """Copy the current context while clearing active session/publisher bindings."""
    context = contextvars.copy_context()

    def _clear_active_bindings() -> None:
        policy_scope._PUBLISHER.set(None)
        policy_scope._OWNER.set(None)
        db_connection._SESSION.set(None)
        db_connection._TRANSACTION.set(())
        db_connection._READER.set(None)

    context.run(_clear_active_bindings)
    return context


async def _cancel_and_drain(tasks: Sequence[asyncio.Task[Any]]) -> None:
    for task in tasks:
        if not task.done():
            task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


@dataclass
class _ReaderPoolRunner(Generic[_WorkT, _OutputT]):
    """Run independent read-only work slices across bounded sibling connections."""

    database: Any
    work_slices: Sequence[_WorkT]
    worker_fn: Callable[[Any, _WorkT], Awaitable[_OutputT]]
    outputs: list[Any] = field(init=False)
    next_slot: int = 0
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)

    def __post_init__(self) -> None:
        self.outputs = [None] * len(self.work_slices)

    def _claim_slot(self) -> tuple[int, _WorkT] | None:
        if self.stop_event.is_set() or self.next_slot >= len(self.work_slices):
            return None
        slot_index = self.next_slot
        self.next_slot += 1
        return slot_index, self.work_slices[slot_index]

    async def run_on_connection(self, connection: Any) -> None:
        """Drain queued work slices sequentially on one already-open connection."""
        while True:
            claimed = self._claim_slot()
            if claimed is None:
                return
            slot_index, work_slice = claimed
            try:
                self.outputs[slot_index] = await self.worker_fn(connection, work_slice)
            except BaseException:
                self.stop_event.set()
                raise

    async def run_sibling(self) -> None:
        """Open one isolated repeatable-read source transaction and drain slices."""
        frozen_pool = _FROZEN_READER_POOL.get()
        if frozen_pool is not None and not isinstance(self.database, Database):
            connect_readonly, _ = frozen_pool
            async with connect_readonly() as connection:
                await disable_idle_in_transaction_timeout(connection)
                await self.run_on_connection(connection)
            return
        async with _sibling_reader_transaction(self.database):
            connection = policy_scope.bound_publisher().connection
            await self.run_on_connection(connection)


async def run_source_reader_tasks(
    database: Any,
    primary_connection: Any,
    work_slices: Sequence[_WorkT],
    worker_fn: Callable[[Any, _WorkT], Awaitable[_OutputT]],
    *,
    include_primary: bool = True,
    max_workers: int | None = None,
) -> list[_OutputT]:
    """Execute independent read-only work slices across pooled source connections."""
    slice_count = len(work_slices)
    if slice_count == 0:
        return []
    sibling_count = available_sibling_readers(
        database,
        include_primary=include_primary,
        max_workers=max_workers,
    )
    max_siblings = min(sibling_count, slice_count - (1 if include_primary else 0))
    if slice_count == 1 or max_siblings <= 0:
        return [await worker_fn(primary_connection, work_slice) for work_slice in work_slices]

    runner = _ReaderPoolRunner(database, work_slices, worker_fn)
    tasks: list[asyncio.Task[None]] = []
    if include_primary:
        tasks.append(asyncio.create_task(runner.run_on_connection(primary_connection)))
    for _ in range(max_siblings):
        tasks.append(asyncio.create_task(runner.run_sibling(), context=_isolated_reader_context()))
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        runner.stop_event.set()
        await _cancel_and_drain(tasks)
        raise
    return runner.outputs


@dataclass
class _OrderedMapRunner(Generic[_WorkT, _OutputT]):
    """Run bounded parallel range workers while emitting results in exact slot order."""

    database: Any
    work_slices: Sequence[_WorkT]
    worker_fn: Callable[[Any, Any, _WorkT], Awaitable[_OutputT]]
    window_slots: asyncio.Semaphore
    next_slot: int = 0
    outputs_by_slot: dict[int, _OutputT] = field(default_factory=dict)
    ready_event: asyncio.Event = field(default_factory=asyncio.Event)
    first_error: BaseException | None = None

    def _claim_slot(self) -> int | None:
        if self.first_error is not None or self.next_slot >= len(self.work_slices):
            return None
        slot_index = self.next_slot
        self.next_slot += 1
        return slot_index

    def _record_error(self, error: BaseException) -> None:
        if self.first_error is None:
            self.first_error = error
        self.ready_event.set()

    async def run_loop(self, driver: Any, proxy: Any) -> None:
        """Execute claimed range slices on one persistent read-only connection."""
        while True:
            await self.window_slots.acquire()
            slot_index = self._claim_slot()
            if slot_index is None:
                self.window_slots.release()
                return
            try:
                worker_output = await self.worker_fn(driver, proxy, self.work_slices[slot_index])
            except BaseException as exc:
                self._record_error(exc)
                self.window_slots.release()
                raise
            self.outputs_by_slot[slot_index] = worker_output
            self.ready_event.set()

    async def run_sibling(self) -> None:
        """Open one isolated repeatable-read connection for range execution."""
        try:
            frozen_pool = _FROZEN_READER_POOL.get()
            if frozen_pool is not None and not isinstance(self.database, Database):
                connect_readonly, _ = frozen_pool
                async with connect_readonly() as driver:
                    await disable_idle_in_transaction_timeout(driver)
                    await self.run_loop(driver, None)
                return
            async with _sibling_reader_transaction(self.database) as session:
                driver = policy_scope.bound_publisher().connection
                proxy = ConnectionProxy(self.database, session, None)
                await self.run_loop(driver, proxy)
        except BaseException as exc:
            self._record_error(exc)
            raise

    async def _wait_for_slot(self, expected_slot: int, tasks: Sequence[asyncio.Task[None]]) -> _OutputT:
        while expected_slot not in self.outputs_by_slot:
            if self.first_error is not None:
                raise self.first_error
            if all(task.done() for task in tasks):
                self._raise_first_task_exception(tasks)
            self.ready_event.clear()
            if expected_slot in self.outputs_by_slot or self.first_error is not None:
                break
            await self.ready_event.wait()
        slot_output = self.outputs_by_slot.pop(expected_slot)
        self.window_slots.release()
        return slot_output

    @staticmethod
    def _raise_first_task_exception(tasks: Sequence[asyncio.Task[None]]) -> None:
        for task in tasks:
            task_error = task.exception()
            if task_error is not None:
                raise task_error
        raise RuntimeError("provider_directory_stage2_parallel_reader_stopped")

    async def iter_ordered(self, tasks: Sequence[asyncio.Task[None]]) -> AsyncIterator[tuple[int, _OutputT]]:
        """Yield completed slice outputs in strictly increasing slot order."""
        for expected_slot in range(len(self.work_slices)):
            yield expected_slot, await self._wait_for_slot(expected_slot, tasks)
        await asyncio.gather(*tasks)


async def _empty_ordered_stream() -> AsyncIterator[tuple[int, Any]]:
    return
    yield


async def _sequential_ordered_stream(
    primary_driver: Any,
    primary_proxy: Any,
    work_slices: Sequence[_WorkT],
    worker_fn: Callable[[Any, Any, _WorkT], Awaitable[_OutputT]],
) -> AsyncIterator[tuple[int, _OutputT]]:
    for slot_index, work_slice in enumerate(work_slices):
        yield slot_index, await worker_fn(primary_driver, primary_proxy, work_slice)


@asynccontextmanager
async def ordered_parallel_source_map(
    database: Any,
    primary_driver: Any,
    primary_proxy: Any,
    work_slices: Sequence[_WorkT],
    worker_fn: Callable[[Any, Any, _WorkT], Awaitable[_OutputT]],
    *,
    include_primary: bool = True,
    max_workers: int | None = None,
    max_in_flight: int | None = None,
) -> AsyncGenerator[AsyncIterator[tuple[int, _OutputT]], None]:
    """Run read-only range tasks in parallel while guaranteeing structured teardown."""
    slice_count = len(work_slices)
    if slice_count == 0:
        yield _empty_ordered_stream()
        return
    sibling_count = available_sibling_readers(
        database,
        include_primary=include_primary,
        max_workers=max_workers,
    )
    total_workers = min(slice_count, sibling_count + (1 if include_primary else 0))
    actual_siblings = total_workers - (1 if include_primary else 0)
    if slice_count == 1 or actual_siblings <= 0:
        yield _sequential_ordered_stream(primary_driver, primary_proxy, work_slices, worker_fn)
        return

    window = max(total_workers, max_in_flight if max_in_flight is not None else total_workers * 2)
    runner = _OrderedMapRunner(database, work_slices, worker_fn, asyncio.Semaphore(window))
    tasks: list[asyncio.Task[None]] = []
    if include_primary:
        tasks.append(asyncio.create_task(runner.run_loop(primary_driver, primary_proxy)))
    for _ in range(actual_siblings):
        tasks.append(asyncio.create_task(runner.run_sibling(), context=_isolated_reader_context()))
    try:
        yield runner.iter_ordered(tasks)
    finally:
        await _cancel_and_drain(tasks)


def _can_split_validation_transactions(database: Any, adapters_module: Any) -> bool:
    """Commit prepared output before proof reads only when real parallel readers are available."""
    completed_scope = getattr(adapters_module, "completed_source_scope", None)
    is_default_scope = (
        getattr(completed_scope, "__module__", None) == adapters_module.__name__
        and getattr(completed_scope, "__qualname__", None) == "completed_source_scope"
    )
    return (
        is_default_scope
        and policy_scope._PUBLISHER.get() is None
        and isinstance(database, Database)
        and available_sibling_readers(database, include_primary=True) >= 1
    )


def _seal_precomputed_proof(proof_store: Any, proof_fast: Any, schema: str, lineage: Any, options: Any, merged: Any):
    public_descriptors = proof_store._verified_public_shards(lineage, merged)
    proof_metadata = proof_store._sealed_dataset_proof_metadata(
        lineage, merged, public_descriptors, options.expected_semantic_projection_as_of
    )
    proof_store._assert_expected_proof_contract(
        proof_metadata,
        options.expected_resource_hash_contract,
        options.expected_semantic_projection_as_of,
        lineage.proof_resource_scope,
    )
    stored_proof = proof_store.ProviderDirectoryStoredProof(
        dataset_hash=merged.dataset_hash,
        resource_count=merged.resource_count,
        resource_hashes=merged.resource_hash_by_type,
        resource_counts=merged.resource_count_by_type,
        source_metrics=merged.source_metrics_by_name,
        metadata=proof_metadata,
    )
    return proof_fast.PrecomputedStoredProof(
        schema=schema,
        dataset_id=lineage.dataset_id,
        endpoint_id=lineage.endpoint_id,
        acquisition_root_run_id=lineage.acquisition_root_run_id,
        source_ids=tuple(lineage.source_ids),
        selected_resources=tuple(lineage.selected_resources),
        proof_resource_scope=(
            tuple(lineage.proof_resource_scope) if lineage.proof_resource_scope is not None else None
        ),
        expected_resource_hash_contract=options.expected_resource_hash_contract,
        expected_semantic_projection_as_of=options.expected_semantic_projection_as_of,
        shard_inventory=proof_fast.shard_inventory_from_descriptors(public_descriptors),
        proof=stored_proof,
    )


async def _precompute_stored_proof_outside_tx(database: Any, directory_module: Any, candidate: Any) -> Any | None:
    """Load committed shards in a short read-only tx, close it immediately, then merge locally."""
    from process import provider_directory_generic_source_completion as generic_completion
    from process import provider_directory_proof_compaction as proof_compaction
    from process import provider_directory_proof_fast as proof_fast
    from process import provider_directory_proof_store as proof_store

    factory = policy_scope._FACTORY.get()
    root_run_id = directory_module._clean_text(getattr(candidate, "acquisition_root_run_id", None))
    if (
        factory is None
        or not callable(getattr(factory, "readonly_transaction", None))
        or generic_completion._uses_latest_observation_merge(directory_module, candidate)
        or getattr(candidate, "source_ids", None) == (getattr(directory_module, "UHC_RETAINED_SOURCE_ID", None),)
        or not root_run_id
        or not getattr(candidate, "endpoint_id", None)
    ):
        return None
    schema = directory_module._schema()
    options = proof_store.ProviderDirectoryStoredProofOptions(
        proof_resource_scope=directory_module._candidate_proof_resource_scope(candidate),
        expected_resource_hash_contract=candidate.resource_hash_contract,
        expected_semantic_projection_as_of=candidate.semantic_projection_as_of,
    )
    lineage = proof_store._validated_proof_lineage(
        dataset_id=candidate.dataset_id,
        endpoint_id=candidate.endpoint_id,
        acquisition_root_run_id=root_run_id,
        source_ids=candidate.source_ids,
        selected_resources=candidate.selected_resources,
        proof_resource_scope=options.proof_resource_scope,
    )
    stack = AsyncExitStack()
    try:
        session = await stack.enter_async_context(
            policy_scope.source_readonly_transaction(database, isolation="repeatable read")
        )
        await _disable_bound_publisher_idle_timeout()
        table_ref = proof_store._proof_relation(schema)
        shard_count = int(
            await policy_scope.bound_publisher().connection.fetchval(
                f"SELECT count(*) FROM {table_ref} WHERE dataset_id=$1", lineage.dataset_id
            )
            or 0
        )
        if shard_count == 0 or shard_count > proof_compaction.COMPACT_PROOF_SHARD_THRESHOLD:
            return None
        merged = await proof_store._merged_stored_dataset_proof(
            ConnectionProxy(database, session, None), schema, lineage, after_load=stack.aclose
        )
        return _seal_precomputed_proof(proof_store, proof_fast, schema, lineage, options, merged)
    except Exception as failure:
        _LOGGER.warning(
            "Stage 2 optional stored-proof precompute skipped for dataset_id=%s (%s); continuing inside validation tx",
            candidate.dataset_id,
            type(failure).__name__,
        )
        return None
    finally:
        await stack.aclose()


async def _validate_in_prepared_scope(
    database: Any,
    directory_module: Any,
    candidate: Any,
    diagnostics_by_family: dict[str, dict[str, Any]],
    precomputed_proof: Any,
) -> tuple[Any, Any]:
    from process import provider_directory_generic_source_storage as source_storage
    from process.provider_directory_compact_reader import is_compact_v2_binding, load_compact_resource_reader
    from process.provider_directory_content_proof import parallel_content_proof_scope
    from process.provider_directory_generic_source_completion import (
        _uses_latest_observation_merge,
        attach_generic_source_candidate,
        rebuild_latest_proof_shards_for_binding,
    )
    from process.provider_directory_proof_fast import precomputed_stored_proof_scope

    async with source_storage.generic_source_relation_scope(database, directory_module, candidate) as (
        publisher,
        binding_by_field,
    ):
        needs_native_verifier = directory_module.is_semantic_resource_hash_contract(
            getattr(candidate, "resource_hash_contract", None)
        ) or (_uses_latest_observation_merge(directory_module, candidate) and is_compact_v2_binding(binding_by_field))
        compact_reader = await load_compact_resource_reader(
            publisher.connection,
            publisher.policy.schema,
            binding_by_field,
            candidate.dataset_id,
            include_native_verifier=needs_native_verifier,
        )
        await rebuild_latest_proof_shards_for_binding(
            publisher,
            binding_by_field,
            candidate,
            directory_module,
            database=database,
            allow_parallel=True,
            compact_reader=compact_reader,
        )
        resource_table = binding_by_field["tables"][source_storage.RESOURCE]
        resource_relation = (resource_table["schema"], resource_table["name"])
        alias_table = binding_by_field["tables"].get("resource_output_aliases")
        index_relation = (alias_table["schema"], alias_table["name"]) if alias_table is not None else resource_relation
        with (
            precomputed_stored_proof_scope(precomputed_proof),
            parallel_content_proof_scope(database, index_relation, resource_relation, compact_reader=compact_reader),
        ):
            async with database.acquire() as connection:
                validation_outcome = await directory_module._persist_endpoint_dataset_validation(
                    connection, candidate, diagnostics_by_family
                )
        return validation_outcome, await attach_generic_source_candidate(publisher, binding_by_field)


async def _validate_with_committed_prepared_checkpoint(
    directory_module: Any,
    candidate: Any,
    diagnostics_by_family: dict[str, dict[str, Any]],
) -> tuple[Any, Any]:
    """Commit prepared output first so Tx 2 can stream proofs across parallel readers."""
    from process import provider_directory_generic_source_adapters as adapters
    from process.provider_directory_generic_source_completion import complete_generic_source_candidate

    database = directory_module.db
    async with policy_scope.source_transaction(database, isolation="repeatable read"):
        adapters.require_source_transaction(repeatable_read=True)
        await _disable_bound_publisher_idle_timeout()
        await complete_generic_source_candidate(database, directory_module, candidate, rebuild_proof_shards=False)
    precomputed_proof = await _precompute_stored_proof_outside_tx(database, directory_module, candidate)
    async with policy_scope.source_transaction(database, isolation="repeatable read"):
        adapters.require_source_transaction(repeatable_read=True)
        await _disable_bound_publisher_idle_timeout()
        return await _validate_in_prepared_scope(
            database, directory_module, candidate, diagnostics_by_family, precomputed_proof
        )


async def validate_endpoint_dataset_candidate_staged(
    directory_module: Any,
    candidate: Any,
    diagnostics_by_family: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Validate closed private heaps, splitting prepared/proof tx when parallel readers exist."""
    from process import provider_directory_generic_source_adapters as adapters
    from process.provider_directory_generic_source_completion import attach_generic_source_candidate

    database = directory_module.db
    if _can_split_validation_transactions(database, adapters):
        validation_outcome, source_handoff = await _validate_with_committed_prepared_checkpoint(
            directory_module, candidate, diagnostics_by_family
        )
    else:
        async with policy_scope.source_transaction(database, isolation="repeatable read"):
            adapters.require_source_transaction(repeatable_read=True)
            await _disable_bound_publisher_idle_timeout()
            async with adapters.completed_source_scope(directory_module, candidate) as (publisher, binding_by_field):
                async with database.acquire() as connection:
                    validation_outcome = await directory_module._persist_endpoint_dataset_validation(
                        connection, candidate, diagnostics_by_family
                    )
                source_handoff = await attach_generic_source_candidate(publisher, binding_by_field)
    summary_by_field = directory_module._endpoint_dataset_validation_summary(candidate, *validation_outcome)
    if source_handoff is not None:
        from process.provider_directory_source_storage_binding import FHIRSourceCandidateHandoff

        if type(source_handoff) is not FHIRSourceCandidateHandoff:
            raise RuntimeError("provider_directory_source_handoff_invalid")
        summary_by_field["source_candidate_handoff"] = {
            "document": source_handoff.document,
            "sha256": source_handoff.document_sha256,
        }
    return summary_by_field

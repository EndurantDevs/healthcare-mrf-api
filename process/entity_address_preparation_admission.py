# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Bound native Address execution and track declared temporary names."""

from __future__ import annotations

import asyncio
import importlib
import os
import re
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from db.models.entity_address_unified import ENTITY_ADDRESS_OFFICE_PAGE_INDEX, EntityAddressUnified
from process import entity_address_ordinary_preparation as ordinary_preparation
from process import entity_address_scratch_cleanup as scratch_cleanup
from process import entity_address_source_preparation as source_preparation
from process.entity_address_cutover_contract import preserve_transaction_sql_settings
from process.provider_directory_profile_temp_limit import apply_temp_file_limit
from process.uhc_flex_practitioner_async_safety import drain_operation

if TYPE_CHECKING:
    from process.provider_directory_cms_preparation import NonprofileAdmission


def _native():
    return importlib.import_module("process.entity_address_unified")


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", value):
        raise ValueError("entity-address preparation relation is invalid")
    return value


@dataclass
class _AdmittedPreparation:
    """Keep the trusted capacity carrier and captured native ownership out of worker payloads."""

    admission: NonprofileAdmission
    native_input_hash: str
    workers: asyncio.Semaphore
    worker_tasks: set[asyncio.Task] = field(default_factory=set)
    db_schema: str | None = None
    stage_relations: tuple[tuple[str, str], ...] = ()
    owned_relations: set[str] = field(default_factory=set)
    row_scratch_owners: dict[str, object] = field(default_factory=dict)
    retired_relations: list[tuple[str, str]] = field(default_factory=list)
    source_preparation: object = None

    @property
    def cleanup_relations(self) -> tuple[tuple[str, str], ...]:
        """Retain every created relation, including unfinished and intermediate heaps."""
        return tuple((name, name) for name in sorted(self.owned_relations)) + tuple(self.retired_relations)


_ADMISSION: ContextVar[_AdmittedPreparation | None] = ContextVar("entity_address_preparation_admission", default=None)
_ROW_SCRATCH: ContextVar[object | None] = ContextVar("entity_address_row_scratch", default=None)


def stage_indexes(stage_cls) -> list[dict]:
    """Build the office cover only on ordinary isolated address stages."""
    indexes = list(getattr(stage_cls, "__my_additional_indexes__", ()) or ())
    if (
        _ADMISSION.get() is None
        and getattr(stage_cls, "__main_table__", "") == EntityAddressUnified.__main_table__
        and stage_cls.__tablename__ != EntityAddressUnified.__tablename__
    ):
        indexes.append(ENTITY_ADDRESS_OFFICE_PAGE_INDEX)
    return indexes


@dataclass(eq=False)
class _RowScratchState:
    scope: _AdmittedPreparation
    owned_relations: set[str] = field(default_factory=set)
    active: bool = True


def issue_row_scratch():
    """Track each row runner's exact temporary names for concurrent cleanup."""
    _validate_row_context()
    scope = _ADMISSION.get()
    source_preparation.require_building(scope)
    return None if scope is None else _RowScratchState(scope)


def _row_scratch_state(state):
    if not isinstance(state, _RowScratchState) or not state.active:
        raise RuntimeError("entity-address row scratch scope is inactive")
    return state


def _validate_row_context():
    state = _ROW_SCRATCH.get()
    return None if state is None else _row_scratch_state(state)


def finish_row_scratch(state):
    """Release bookkeeping only after every named temporary relation was removed."""
    if state is None:
        return
    state = _row_scratch_state(state)
    if state.owned_relations:
        raise RuntimeError("entity-address row scratch remains owned")
    state.active = False


def _register_row_scratch(scope, name, row_scratch, state):
    if state is None:
        return
    if name in scope.row_scratch_owners:
        raise RuntimeError("entity-address row scratch registration changed")
    scope.row_scratch_owners[name] = row_scratch
    state.owned_relations.add(name)


def _retire_row_scratch(scope, name):
    state = scope.row_scratch_owners.pop(name, None)
    if state is not None:
        _row_scratch_state(state).owned_relations.discard(name)


def _locked_stage_names(scope):
    current = _ROW_SCRATCH.get()
    if current is None:
        return sorted(scope.owned_relations)
    _row_scratch_state(current)
    return sorted(
        name
        for name in scope.owned_relations
        if name not in scope.row_scratch_owners or scope.row_scratch_owners[name] is current
    )


def _admitted_preparation(admission, native_input_hash):
    """Accept only an in-process admitted plan with an explicit semantic input hash."""
    if admission is None and native_input_hash is None:
        return None
    module = importlib.import_module("process.provider_directory_cms_preparation")
    if (
        not isinstance(admission, module.NonprofileAdmission)
        or not isinstance(native_input_hash, str)
        or not re.fullmatch(r"[0-9a-f]{64}", native_input_hash)
        or native_input_hash != admission.plan.native_address_input_hash
    ):
        raise ValueError("entity-address preparation admission is invalid")
    limit = admission.plan.temp_file_limit_bytes_per_backend
    worker_count = admission.plan.worker_count
    if type(limit) is not int or limit <= 0 or limit % 1024 or type(worker_count) is not int or worker_count < 1:
        raise ValueError("entity-address preparation temp bound is invalid")
    admission._assert_lease()
    scope = _AdmittedPreparation(admission, native_input_hash, asyncio.Semaphore(worker_count))
    scope.source_preparation = source_preparation.issue_source_preparation(admission, native_input_hash)
    return scope


def assert_full_recipe(ctx, task) -> None:
    """Reject branches whose reused or partial scratch is outside this owned full build."""
    native = _native()
    context = ctx.get("context") or {}
    if (
        native._entity_address_refresh_mode(task) != native.ENTITY_ADDRESS_REFRESH_MODE_FULL
        or bool(task.get("test_mode", context.get("test_mode", False)))
        or any(context.get(name) for name in ("stage_prepared", "support_stage_prepared", "support_stage_populated"))
        or any(task.get(name) not in (None, "", 0) for name in ("limit_per_source", "source_limit"))
        or os.getenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_LIMIT_PER_SOURCE", "").strip()
        or native._is_env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_STAGE", False)
        or native._should_keep_raw_stage()
        or native._is_task_or_env_enabled(
            task, "reuse_raw_stage", "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_RAW_STAGE", False
        )
        or native._is_task_or_env_enabled(
            task,
            "serving_only_refresh",
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SERVING_ONLY",
            native.DEFAULT_SERVING_ONLY_REFRESH,
        )
    ):
        raise RuntimeError("entity-address admitted preparation requires a full fresh build")


def _fhir():
    return importlib.import_module("process.provider_directory_fhir")


async def check_owned_storage() -> None:
    """Recheck observed aggregate storage before growth; this is not a growth projection."""
    _validate_row_context()
    scope = _ADMISSION.get()
    if scope is not None:
        async with scope.admission.inventory_transition():
            if scope.owned_relations:
                name = next(iter(scope.owned_relations))
                await scope.admission.assert_external_relation(_fhir(), scope.db_schema, name)


async def lock_owned_relations(database) -> None:
    """Prevent a checked scratch name from being replaced on the executing backend."""
    _validate_row_context()
    await _native().candidate_preparation.lock_prepared_doctors(database)
    scope = _ADMISSION.get()
    source_preparation.require_building(scope)
    if scope is None or not scope.owned_relations:
        return
    async with scope.admission.inventory_transition():
        await _lock_stage_inventory(database, scope)


async def _lock_stage_inventory(database, scope):
    names = _locked_stage_names(scope)
    if not names:
        return
    for name in names:
        source_preparation.require_owned_relation(scope, name)
    relations = ", ".join(f"{_identifier(scope.db_schema)}.{_identifier(name)}" for name in names)
    await database.status(f"LOCK TABLE {relations} IN ACCESS SHARE MODE NOWAIT")


async def _finish_owned_operation(operation):
    """Drain a bounded DDL ownership transition before propagating cancellation."""
    task = asyncio.create_task(_bounded_owned_operation(operation))
    cancellation = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            cancellation = error
    task.result()
    if cancellation is not None:
        raise cancellation


async def _bounded_owned_operation(operation):
    """Keep cancellation shielding finite even if DDL or its admission check stalls."""
    async with asyncio.timeout(30):
        await operation()


def _is_live_ordinary_pg(database) -> bool:
    """Use locked ordinary DDL on live unpatched PostgreSQL pools (both bound and unbound)."""
    from process import entity_address_post_stage_fast as post_stage_fast

    return (
        getattr(database, "engine", None) is not None
        and callable(getattr(database, "transaction", None))
        and not post_stage_fast._has_monkeypatched_db_methods(database)
    )


def _bound_transaction_binding(database):
    tx_binding = getattr(database, "_transaction_binding", None)
    return tx_binding() if callable(tx_binding) else None


_SCOPE_LOCK_RETRY_DELAYS = (0.05, 0.1, 0.2, 0.4, 0.8)


async def _run_under_scratch_scope_lock(
    native,
    db_schema: str,
    import_date: str,
    operation,
    *,
    exclusive: bool = True,
) -> None:
    """Serialize tracked ordinary DDL/swaps in bound or unbound transactions with bounded retries."""
    binding = _bound_transaction_binding(native.db)
    if binding is not None:
        session = getattr(binding, "session", None)
        if session is None:
            raise RuntimeError("entity-address bound transaction session unavailable")
        if not await scratch_cleanup.has_scratch_scope_lock(native.db, db_schema, import_date, exclusive=exclusive):
            raise RuntimeError(f"entity-address scratch scope lock busy for {db_schema}.{import_date}")
        await operation(session)
        return
    max_attempts = len(_SCOPE_LOCK_RETRY_DELAYS) + 1
    for attempt in range(max_attempts):
        async with native.db.transaction() as session:
            if await scratch_cleanup.has_scratch_scope_lock(native.db, db_schema, import_date, exclusive=exclusive):
                await operation(session)
                return
        if attempt < len(_SCOPE_LOCK_RETRY_DELAYS):
            await asyncio.sleep(_SCOPE_LOCK_RETRY_DELAYS[attempt])
    raise RuntimeError(f"entity-address scratch scope lock busy for {db_schema}.{import_date}")


def _scratch_scope_import_date(ledger, relation_name: str) -> str:
    unique_suffix = scratch_cleanup.extract_attempt_unique_import_date(relation_name)
    if unique_suffix:
        return unique_suffix
    return ledger.import_date if ledger is not None else ""


def _require_non_protected_stage_target(native, db_schema: str, name: str) -> None:
    """Reject destructive DDL targeting live tables, rollback backups (*_old), or retained copies."""
    if scratch_cleanup.is_protected_relation_name(native, name):
        raise RuntimeError(f"Refusing to create or overwrite protected entity-address relation {db_schema}.{name}")


def _is_reusable_ordinary_family(native, ledger, name: str) -> bool:
    """Allow REUSE_STAGE replacement only for the active ordinary recovery suffix, never foreign/protected families."""
    if not native._is_env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REUSE_STAGE", False):
        return False
    if scratch_cleanup.is_protected_attempt_relation_name(name):
        return False
    if ledger is not None and ledger.is_attempt_unique:
        return False
    unique_suffix = scratch_cleanup.extract_attempt_unique_import_date(name)
    if unique_suffix:
        return ledger is not None and ledger.import_date.lower() == unique_suffix
    return True


def _should_refuse_occupied_stage_table(native, ledger, stage_cls, name: str) -> bool:
    """Protect occupied attempt-unique stages while allowing ordinary REUSE_STAGE support-table rebuilds."""
    if scratch_cleanup.is_protected_attempt_relation_name(name):
        return True
    is_reusing_ordinary_support = (
        _is_reusable_ordinary_family(native, ledger, name)
        and getattr(stage_cls, "__main_table__", "") != EntityAddressUnified.__main_table__
    )
    if is_reusing_ordinary_support:
        return False
    return (ledger is not None and ledger.is_attempt_unique) or bool(
        scratch_cleanup.is_attempt_unique_relation_name(name)
    )


def _is_reusing_ordinary_helper_sql(native, ledger, scope_import_date: str, name: str) -> bool:
    """Allow ordinary REUSE_STAGE recovery to rebuild non-main helper tables under an exclusive scope lock."""
    if not _is_reusable_ordinary_family(native, ledger, name):
        return False
    main_stage_name = f"{EntityAddressUnified.__main_table__}_{scope_import_date}".lower() if scope_import_date else ""
    return name.lower() != main_stage_name


def _should_refuse_occupied_stage_sql(native, ledger, scope_import_date: str, name: str) -> bool:
    """Protect occupied attempt-unique SQL scratch except ordinary helper rebuilds in REUSE_STAGE mode."""
    if scratch_cleanup.is_protected_attempt_relation_name(name):
        return True
    if _is_reusing_ordinary_helper_sql(native, ledger, scope_import_date, name):
        return False
    return (ledger is not None and ledger.is_attempt_unique) or bool(
        scratch_cleanup.is_attempt_unique_relation_name(name)
    )


async def _create_tracked_ordinary_stage_table(native, db_schema, stage_cls, *, unlogged: bool) -> None:
    """Serialize ordinary stage creation with checkfirst=False under the scratch scope lock."""
    name = stage_cls.__tablename__
    _require_non_protected_stage_target(native, db_schema, name)
    ledger = scratch_cleanup.current_ledger()
    scope_import_date = _scratch_scope_import_date(ledger, name)
    should_refuse_occupied = _should_refuse_occupied_stage_table(native, ledger, stage_cls, name)

    async def _create_locked(session) -> None:
        if should_refuse_occupied:
            exists = await native.db.scalar(
                "SELECT to_regclass(:relation) IS NOT NULL;", relation=f"{db_schema.lower()}.{name.lower()}"
            )
            if exists:
                raise RuntimeError(f"entity-address ordinary scratch name occupied: {db_schema}.{name}")
        else:
            await native.db.status(f"DROP TABLE IF EXISTS {db_schema}.{name};")
        connection = await session.connection()
        await connection.run_sync(stage_cls.__table__.create, checkfirst=False)
        if unlogged:
            await native.db.status(native._set_unlogged_table_sql(db_schema, name))

    await _run_under_scratch_scope_lock(native, db_schema, scope_import_date, _create_locked, exclusive=True)
    scratch_cleanup.record_created(native, db_schema, name, stage_cls=stage_cls)


async def _create_tracked_ordinary_stage_sql(native, db_schema, name, create_ordinary) -> None:
    """Serialize tracked ordinary SQL scratch creation under a shared (or exclusive reuse) scope lock."""
    db_schema_id, name_id = _identifier(db_schema), _identifier(name)
    _require_non_protected_stage_target(native, db_schema_id, name_id)
    ledger = scratch_cleanup.current_ledger()
    scope_import_date = _scratch_scope_import_date(ledger, name_id)
    should_refuse_occupied = _should_refuse_occupied_stage_sql(native, ledger, scope_import_date, name_id)
    is_reusing_helper = _is_reusing_ordinary_helper_sql(native, ledger, scope_import_date, name_id)

    async def _create_locked(session) -> None:
        if should_refuse_occupied:
            exists = await native.db.scalar(
                "SELECT to_regclass(:relation) IS NOT NULL;", relation=f"{db_schema_id.lower()}.{name_id.lower()}"
            )
            if exists:
                raise RuntimeError(f"entity-address ordinary scratch name occupied: {db_schema_id}.{name_id}")
        else:
            await native.db.status(f"DROP TABLE IF EXISTS {db_schema_id}.{name_id};")
        await create_ordinary(session)

    await _run_under_scratch_scope_lock(
        native,
        db_schema_id,
        scope_import_date,
        _create_locked,
        exclusive=is_reusing_helper,
    )
    scratch_cleanup.record_created(native, db_schema_id, name_id)


async def create_stage_table(db_schema, stage_cls, *, unlogged=False):
    """Create the native model exactly once and record its declared candidate name atomically."""
    _validate_row_context()
    native = _native()
    name = stage_cls.__tablename__

    async def create(session):
        """Keep model creation and candidate registration in the same native transaction."""
        connection = await session.connection()
        await connection.run_sync(stage_cls.__table__.create, checkfirst=False)
        if unlogged or _ADMISSION.get() is not None:
            await native.db.status(native._set_unlogged_table_sql(db_schema, name))

    if _ADMISSION.get() is None:
        if await ordinary_preparation.create(db_schema, name, create):
            return
        _require_non_protected_stage_target(native, db_schema, name)
        if _is_live_ordinary_pg(native.db) and (
            scratch_cleanup.current_ledger() is not None or scratch_cleanup.is_attempt_unique_relation_name(name)
        ):
            await _create_tracked_ordinary_stage_table(native, db_schema, stage_cls, unlogged=unlogged)
            return
        ledger = scratch_cleanup.current_ledger()
        should_refuse_occupied = _should_refuse_occupied_stage_table(native, ledger, stage_cls, name)
        if not should_refuse_occupied:
            await native.db.status(f"DROP TABLE IF EXISTS {db_schema}.{name};")
        await native.db.create_table(stage_cls.__table__, checkfirst=not should_refuse_occupied)
        scratch_cleanup.record_created(native, db_schema, name, stage_cls=stage_cls)
        if unlogged:
            await native.db.status(native._set_unlogged_table_sql(db_schema, name))
        return

    await _finish_owned_operation(lambda: _create_owned_relation(db_schema, name, create))


async def create_stage_sql(db_schema, name, statement, *, row_scratch=None, **phase_options):
    """Keep ordinary CREATE behavior while making admitted DDL and ownership atomic."""
    native = _native()
    _validate_row_context()
    row_state = None if row_scratch is None else _row_scratch_state(row_scratch)
    if _ADMISSION.get() is None:

        async def create_ordinary(_session):
            """Keep existing progress and SQL bounds inside the creation transaction."""
            if phase_options:
                await native._run_sql_phase(statement, **phase_options)
            else:
                await native.db.status(statement)

        if await ordinary_preparation.create(db_schema, name, create_ordinary):
            return
        _require_non_protected_stage_target(native, db_schema, name)
        if _is_live_ordinary_pg(native.db) and (
            scratch_cleanup.current_ledger() is not None or scratch_cleanup.is_attempt_unique_relation_name(name)
        ):
            await _create_tracked_ordinary_stage_sql(native, db_schema, name, create_ordinary)
            return
        ledger = scratch_cleanup.current_ledger()
        scope_import_date = _scratch_scope_import_date(ledger, name)
        should_refuse_occupied = _should_refuse_occupied_stage_sql(native, ledger, scope_import_date, name)
        if not should_refuse_occupied:
            await native.db.status(f"DROP TABLE IF EXISTS {db_schema}.{name};")
        await create_ordinary(None)
        scratch_cleanup.record_created(native, db_schema, name)
        return

    async def create(_session):
        """Keep admitted scratch unlogged until the complete family passes promotion."""
        await native.db.status(
            re.sub(r"^(\s*CREATE\s+)(?:UNLOGGED\s+)?TABLE\b", r"\1UNLOGGED TABLE", statement, count=1)
        )

    await _finish_owned_operation(lambda: _create_owned_relation(db_schema, name, create, row_scratch, row_state))


async def _create_owned_relation(db_schema, name, create, row_scratch=None, row_state=None):
    """Never adopt or delete an existing relation when a candidate name collides."""
    scope, native = _ADMISSION.get(), _native()
    db_schema, name = _identifier(db_schema), _identifier(name)
    if scope.db_schema not in (None, db_schema) or name in scope.owned_relations:
        raise RuntimeError("entity-address candidate stage ownership changed")
    scope.db_schema = db_schema
    async with _worker_slot():
        async with scope.admission.inventory_transition():
            await check_owned_storage()
            is_transaction_owner = native.db._transaction_binding() is None
            async with source_preparation.preparation_transaction(native.db, scope) as session:
                await _apply_owned_temp_entry(native.db, is_transaction_owner)
                await native._apply_entity_address_transaction_settings()
                await create(session)
                exists = await native.db.scalar(
                    "SELECT to_regclass(:relation) IS NOT NULL", relation=f"{db_schema}.{name}"
                )
                if not exists:
                    raise RuntimeError("entity-address created stage is missing")
                await source_preparation.register_source_relation(scope, name)
                scope.owned_relations.add(name)
                _register_row_scratch(scope, name, row_scratch, row_state)
                scope.admission._record_external_identity(db_schema, name)
            await scope.admission.register_external_relation(_fhir(), db_schema, name)


async def _lock_owned_stage(db_schema, name):
    """Pin a declared stage; actual native DDL controls its later mutation."""
    scope, native = _ADMISSION.get(), _native()
    if scope.db_schema != db_schema or name not in scope.owned_relations:
        raise RuntimeError("entity-address stage was not created by this build")
    source_preparation.require_owned_relation(scope, name)
    await native.db.status("SET LOCAL lock_timeout='500ms'")
    await native.db.status("SET LOCAL statement_timeout='5s'")
    await native.db.status(f"LOCK TABLE {db_schema}.{_identifier(name)} IN ACCESS SHARE MODE NOWAIT")
    return name


async def drop_stage(db_schema, name, **phase_options):
    """Retire only a declared intermediate heap through its native transaction."""
    _validate_row_context()
    if _ADMISSION.get() is None:
        if await ordinary_preparation.drop(db_schema, name):
            return
        _require_non_protected_stage_target(_native(), db_schema, name)
        statement = f"DROP TABLE IF EXISTS {db_schema}.{name};"
        if phase_options:
            await _native()._run_sql_phase(statement, **phase_options)
        else:
            await _native().db.status(statement)
        scratch_cleanup.record_dropped(db_schema, name)
        return
    await _finish_owned_operation(lambda: _drop_owned_relation(db_schema, name))


async def _drop_owned_relation(db_schema, name):
    """Commit native removal before retiring the declared name and storage reservation."""
    scope, native = _ADMISSION.get(), _native()
    async with scope.admission.inventory_transition():
        async with source_preparation.preparation_transaction(native.db, scope):
            await _lock_owned_stage(db_schema, name)
            await native.db.status(f"DROP TABLE {db_schema}.{name} RESTRICT")
        await scope.admission.retire_external_relation(_fhir(), db_schema, name)
        _retire_row_scratch(scope, name)
        scope.owned_relations.discard(name)


async def _replace_ordinary_compacted_stage(native, db_schema, stage, compact, context) -> None:
    """Swap an ordinary stage and compacted heap atomically under the scratch scope lock on live PG."""
    scratch_cleanup.record_swap_started(native, db_schema, stage, compact, context)
    if _is_live_ordinary_pg(native.db):
        scope_import_date = _scratch_scope_import_date(scratch_cleanup.current_ledger(), stage)

        async def _swap_atomic(_session) -> None:
            if _bound_transaction_binding(native.db) is not None:
                async with preserve_transaction_sql_settings(native.db, ["lock_timeout"], native._sql_literal):
                    await native.db.status("SET LOCAL lock_timeout = '5s';")
                    await native.db.status(f"DROP TABLE {db_schema}.{stage} RESTRICT;")
                    await native.db.status(f"ALTER TABLE {db_schema}.{compact} RENAME TO {stage};")
                return
            await native.db.status("SET LOCAL lock_timeout = '5s';")
            await native.db.status(f"DROP TABLE {db_schema}.{stage} RESTRICT;")
            await native.db.status(f"ALTER TABLE {db_schema}.{compact} RENAME TO {stage};")

        if scope_import_date:
            await _run_under_scratch_scope_lock(native, db_schema, scope_import_date, _swap_atomic, exclusive=True)
        elif _bound_transaction_binding(native.db) is not None:
            await _swap_atomic(None)
        else:
            async with native.db.transaction() as session:
                await _swap_atomic(session)
    else:
        for statement in (
            f"DROP TABLE {db_schema}.{stage};",
            f"ALTER TABLE {db_schema}.{compact} RENAME TO {stage};",
        ):
            await native._run_sql_phase(
                statement, context=context, phase="entity-address-unified compacting hot rows swap"
            )
    scratch_cleanup.record_swap_finished(db_schema, stage, compact, context)


async def replace_compacted_stage(db_schema, stage, compact, context):
    """Replace only the two owned heaps, with one admitted atomic DROP/rename transition."""
    _validate_row_context()
    native = _native()
    if _ADMISSION.get() is None:
        if await ordinary_preparation.replace(db_schema, stage, compact):
            return
        await _replace_ordinary_compacted_stage(native, db_schema, stage, compact, context)
        return
    await _finish_owned_operation(lambda: _replace_owned_relation(db_schema, stage, compact))


async def _replace_owned_relation(db_schema, stage, compact):
    """Keep both possible names through commit acknowledgement for failure cleanup."""
    scope, native = _ADMISSION.get(), _native()
    if stage in scope.row_scratch_owners or compact in scope.row_scratch_owners:
        raise RuntimeError("entity-address row scratch cannot be renamed")
    async with scope.admission.inventory_transition():
        await _replace_stage_inventory(scope, native, db_schema, stage, compact)


async def _replace_stage_inventory(scope, native, db_schema, stage, compact):
    async with source_preparation.preparation_transaction(native.db, scope):
        for name in sorted((stage, compact)):
            await _lock_owned_stage(db_schema, name)
        scope.retired_relations.extend(((stage, stage), (compact, compact)))
        await native.db.status(f"DROP TABLE {db_schema}.{stage} RESTRICT")
        await scope.admission.retire_external_relation(_fhir(), db_schema, stage)
        await native.db.status(f"ALTER TABLE {db_schema}.{compact} RENAME TO {stage}")
        source_preparation.record_source_rename(scope, compact, stage)
        await scope.admission.rename_external_relation(_fhir(), db_schema, compact, stage)
        scope.owned_relations.discard(compact)
        scope.owned_relations.add(stage)


@asynccontextmanager
async def _worker_slot():
    """Share one signed worker bound across nested source, shard, and index producers."""
    scope = _ADMISSION.get()
    _validate_row_context()
    source_preparation.require_building(scope)
    if scope is None:
        yield
        return
    task = asyncio.current_task()
    if task in scope.worker_tasks:
        if _native().db._transaction_binding() is None:
            raise RuntimeError("entity-address nested work requires its owned backend")
        yield
        return
    async with scope.workers:
        scope.worker_tasks.add(task)
        try:
            yield
        finally:
            scope.worker_tasks.remove(task)


async def gather(*operations, return_exceptions=False):
    """Drain failed sibling producers before their owner can remove scratch."""
    if _ADMISSION.get() is None and ordinary_preparation.current() is None:
        tasks = [asyncio.create_task(operation) for operation in operations]
        try:
            return await asyncio.gather(*tasks, return_exceptions=return_exceptions)
        except BaseException:
            for task in tasks:
                if not task.done() and not task.cancelling():
                    task.cancel()

            async def _drain() -> None:
                await asyncio.gather(*tasks, return_exceptions=True)

            await drain_operation(_drain(), preserve_cancellation=True)
            raise
    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(_gather_result(operation, return_exceptions)) for operation in operations]
    return [task.result() for task in tasks]


async def _gather_result(operation, return_exceptions):
    """Preserve native per-index exception handling while cancellation drains the group."""
    try:
        return await operation
    except Exception as error:
        if return_exceptions:
            return error
        raise


async def stage_status(statement, **params):
    """Apply captured ownership to direct native DDL and the nonchunked load path."""
    if _ADMISSION.get() is None:
        return await _native().db.status(statement, **params)
    return await tuned_status(statement, **params)


@asynccontextmanager
async def native_transaction(*, row_scratch=None):
    """Count the direct geo projection backend without reacquiring its slot in tuning."""
    database = _native().db
    current = _ROW_SCRATCH.get()
    if row_scratch is not None:
        if not _row_scratch_state(row_scratch).owned_relations:
            raise RuntimeError("entity-address row scratch capability is unregistered")
        if current not in (None, row_scratch) or (
            database._transaction_binding() is not None and current is not row_scratch
        ):
            raise RuntimeError("entity-address row scratch cannot replace transaction locks")
    token = _ROW_SCRATCH.set(row_scratch if row_scratch is not None else current)
    try:
        async with _native_transaction_body() as session:
            yield session
    finally:
        _ROW_SCRATCH.reset(token)


@asynccontextmanager
async def _native_transaction_body():
    async with _worker_slot():
        await check_owned_storage()
        database = _native().db
        is_transaction_owner = database._transaction_binding() is None
        async with source_preparation.preparation_transaction(database, _ADMISSION.get()) as session:
            await _apply_owned_temp_entry(database, is_transaction_owner)
            await lock_owned_relations(_native().db)
            yield session


async def _apply_owned_temp_entry(database, is_transaction_owner):
    """Retain a signed cap only on an owned transaction; require it on borrowed entries."""
    scope = _ADMISSION.get()
    if scope is None:
        return
    limit = scope.admission.plan.temp_file_limit_bytes_per_backend
    if is_transaction_owner:
        await apply_temp_file_limit(database, limit)
    elif await database.scalar("SELECT pg_size_bytes(current_setting('temp_file_limit'))::bigint") != limit:
        raise RuntimeError("entity_address_admitted_temp_limit_bounded_owner_required")


def sql_settings(settings: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Apply the signed native backend bounds only within admitted preparation."""
    scope = _ADMISSION.get()
    if scope is None:
        return settings
    settings_by_name = dict(settings)
    settings_by_name.update(
        temp_file_limit=f"{scope.admission.plan.temp_file_limit_bytes_per_backend // 1024}kB",
        max_parallel_workers_per_gather="0",
        max_parallel_maintenance_workers="0",
    )
    return list(settings_by_name.items())


def _admitted_temp_options() -> dict[str, int]:
    """Keep the historical tuning path unchanged outside signed admission."""
    scope = _ADMISSION.get()
    return {} if scope is None else {"temp_file_limit_bytes": scope.admission.plan.temp_file_limit_bytes_per_backend}


def native_sql_settings() -> list[tuple[str, str]]:
    """Keep ordinary native tuning while enforcing admitted execution limits."""
    native = _native()
    candidates = (
        ("work_mem", "HLTHPRT_ENTITY_ADDRESS_UNIFIED_WORK_MEM", native.DEFAULT_SQL_WORK_MEM),
        (
            "maintenance_work_mem",
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_MAINTENANCE_WORK_MEM",
            native.DEFAULT_SQL_MAINTENANCE_WORK_MEM,
        ),
        ("temp_file_limit", "HLTHPRT_ENTITY_ADDRESS_UNIFIED_TEMP_FILE_LIMIT", native.DEFAULT_SQL_TEMP_FILE_LIMIT),
        ("lock_timeout", "HLTHPRT_ENTITY_ADDRESS_UNIFIED_LOCK_TIMEOUT", native.DEFAULT_SQL_LOCK_TIMEOUT),
        ("statement_timeout", "HLTHPRT_ENTITY_ADDRESS_UNIFIED_STATEMENT_TIMEOUT", native.DEFAULT_SQL_STATEMENT_TIMEOUT),
        (
            "synchronous_commit",
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SYNCHRONOUS_COMMIT",
            native.DEFAULT_SQL_SYNCHRONOUS_COMMIT,
        ),
        ("jit", "HLTHPRT_ENTITY_ADDRESS_UNIFIED_JIT", native.DEFAULT_SQL_JIT),
        ("max_parallel_workers_per_gather", "HLTHPRT_ENTITY_ADDRESS_UNIFIED_MAX_PARALLEL_WORKERS_PER_GATHER", None),
    )
    return sql_settings(
        [
            (setting, setting_value)
            for setting, env_name, default in candidates
            if (setting_value := native._env_sql_setting(env_name, default)) is not None
        ]
    )


async def verify_sql_settings(database) -> None:
    """Verify the actual executing backend after even a denied SET LOCAL attempt."""
    scope = _ADMISSION.get()
    if scope is None:
        return
    bounded = await database.scalar(
        "SELECT pg_size_bytes(current_setting('temp_file_limit')) = :temp_bytes "
        "AND current_setting('max_parallel_workers_per_gather')::int = 0 "
        "AND current_setting('max_parallel_maintenance_workers')::int = 0",
        temp_bytes=scope.admission.plan.temp_file_limit_bytes_per_backend,
    )
    if bounded is not True:
        raise RuntimeError("entity-address admitted executing-session settings changed")


async def tuned_status(statement: str, *, statement_settings: tuple = (), **params) -> int | None:
    """Reuse native statement execution under the shared admitted worker bound."""
    async with _worker_slot():
        await check_owned_storage()
        return await _execute_tuned_status(statement, statement_settings=statement_settings, **params)


async def _execute_tuned_status(statement, *, statement_settings=(), **params):
    """Preserve legacy savepoint tuning and verify admitted settings before executing SQL."""
    native, database = _native(), _native().db
    settings = list({**dict(native._entity_address_sql_settings()), **dict(statement_settings)}.items())
    scope = _ADMISSION.get()
    if scope is not None and scope.source_preparation is not None:
        async with source_preparation.preparation_transaction(database, scope):
            await _apply_owned_temp_entry(database, True)
            async with native.entity_address_tuned_transaction(
                database,
                settings,
                native._sql_literal,
                native.logger,
                **_admitted_temp_options(),
            ):
                await verify_sql_settings(database)
                await lock_owned_relations(database)
                return native._coerce_rowcount(await database.status(statement, **params))
    transaction_binding = getattr(database, "_transaction_binding", None)
    if callable(transaction_binding) and transaction_binding() is not None:
        async with native.entity_address_tuned_transaction(
            database, settings, native._sql_literal, native.logger, **_admitted_temp_options()
        ):
            await verify_sql_settings(database)
            await lock_owned_relations(database)
            return native._coerce_rowcount(await database.status(statement, **params))
    acquire = getattr(database, "acquire", None)
    if _ADMISSION.get() is not None and not callable(acquire):
        raise RuntimeError("entity-address admitted executing-session binding unavailable")
    if not settings or not callable(acquire):
        await verify_sql_settings(database)
        await lock_owned_relations(database)
        return native._coerce_rowcount(await database.status(statement, **params))
    async with database.acquire() as connection:
        for index, (name, setting_value) in enumerate(settings):
            savepoint = f"entity_address_sql_setting_{index}"
            await connection.status(f"SAVEPOINT {savepoint};")
            try:
                await _apply_status_setting(connection, native, name, setting_value)
                await connection.status(f"RELEASE SAVEPOINT {savepoint};")
            except Exception as exc:
                await connection.status(f"ROLLBACK TO SAVEPOINT {savepoint};")
                await connection.status(f"RELEASE SAVEPOINT {savepoint};")
                if "permission denied to set parameter" not in str(exc).lower():
                    raise
                native.logger.warning(
                    "Skipping unprivileged entity-address SQL setting %s=%s: %s", name, setting_value, exc
                )
        await verify_sql_settings(connection)
        await lock_owned_relations(connection)
        return native._coerce_rowcount(await connection.status(statement, **params))


async def _apply_status_setting(connection, native, name, setting_value):
    """Use the verified cap helper for admitted temp settings on the owned backend."""
    scope = _ADMISSION.get()
    if name == "temp_file_limit" and scope is not None:
        limit = scope.admission.plan.temp_file_limit_bytes_per_backend
        if setting_value != f"{limit // 1024}kB":
            raise ValueError("entity_address_admitted_temp_limit_invalid")
        await apply_temp_file_limit(connection, limit)
    else:
        await connection.status(f"SET LOCAL {name} = {native._sql_literal(setting_value)};")


async def _bounded_read(database, operation):
    """Keep direct validation reads within the same worker and spill limits as build SQL."""
    native = _native()
    async with _worker_slot():
        is_transaction_owner = database._transaction_binding() is None
        async with source_preparation.preparation_transaction(database, _ADMISSION.get()):
            scope = _ADMISSION.get()
            if scope is not None and is_transaction_owner:
                await apply_temp_file_limit(database, scope.admission.plan.temp_file_limit_bytes_per_backend)
            async with native.entity_address_tuned_transaction(
                database, native_sql_settings(), native._sql_literal, native.logger, **_admitted_temp_options()
            ):
                await verify_sql_settings(database)
                await lock_owned_relations(database)
                return await operation()


async def validation_operations(database, *operations):
    """Bound concurrent native validation without changing its ordinary behavior."""
    if _ADMISSION.get() is None:
        return await _native().run_publish_validation_operations(database, *operations)
    if database._transaction_binding() is not None:
        return tuple([await _bounded_read(database, operation) for operation in operations])
    return await gather(*(_bounded_read(database, operation) for operation in operations))


async def _native_read(database, operation):
    """Reuse an owned projection backend; child tasks cannot inherit its session binding."""
    _validate_row_context()
    scope = _ADMISSION.get()
    if scope is None and not _native().candidate_preparation.has_prepared_doctors():
        return await operation()
    if database._transaction_binding() is not None and (scope is None or asyncio.current_task() in scope.worker_tasks):
        await verify_sql_settings(database)
        await lock_owned_relations(database)
        return await operation()
    return await _bounded_read(database, operation)


async def read_first(database, statement, **params):
    """Bound native shard and metadata reads on their actual executing sessions."""
    return await _native_read(database, lambda: database.first(statement, **params))


async def read_scalar(database, statement, **params):
    """Keep aggregate validation and source counts inside the signed spill limit."""
    return await _native_read(database, lambda: database.scalar(statement, **params))


async def read_all(database, statement, **params):
    """Keep multirow native validation inside the same backend reservation."""
    return await _native_read(database, lambda: database.all(statement, **params))


async def before_stage_logging(db_schema: str, stage: str) -> None:
    """Check captured aggregate ownership and the signed reservation before native logging."""
    scope = _ADMISSION.get()
    if scope is None:
        return
    if db_schema != scope.db_schema or stage not in {name for _target, name in scope.stage_relations}:
        raise RuntimeError("entity-address logging stage is not admitted")
    fhir = importlib.import_module("process.provider_directory_fhir")
    await scope.admission.before_logging(fhir, db_schema, stage)


@asynccontextmanager
async def stage_logging_scope(db_schema: str, stage: str):
    """Keep native logging within the signed budget and selected name under a read pin."""
    scope = _ADMISSION.get()
    if scope is None:
        yield
        return
    await before_stage_logging(db_schema, stage)
    native = _native()
    relation = f"{_identifier(db_schema)}.{_identifier(stage)}"
    async with native_transaction():
        async with native.entity_address_tuned_transaction(
            native.db, native_sql_settings(), native._sql_literal, native.logger, **_admitted_temp_options()
        ):
            await verify_sql_settings(native.db)
            await native.db.status(f"LOCK TABLE {relation} IN ACCESS SHARE MODE NOWAIT")
            yield

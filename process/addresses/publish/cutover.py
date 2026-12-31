# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Atomic table swap, NOWAIT lock acquisition, retry loop, and cutover orchestration."""

from __future__ import annotations

import importlib
from typing import Any

from db.models import db
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_cutover_blockers as cutover_blockers
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_result_generation as result_generation
from process import entity_address_scratch_cleanup as scratch_cleanup
from process import provider_directory_serving_recovery as serving_recovery
from process.address_corroboration_rust_runner import publish_context_source_stats
from process.addresses.compat import unified_attr, unified_logger, unified_module, unified_override
from process.addresses.constants import (
    DEFAULT_CUTOVER_LOCK_TIMEOUT,
    DEFAULT_CUTOVER_RETRY_ATTEMPTS,
    DEFAULT_CUTOVER_RETRY_BACKOFF_MS,
    DEFAULT_CUTOVER_RETRY_MAX_BACKOFF_MS,
    _CutoverLockUnavailable,
    _StageTableSwap,
)
from process.addresses.runtime import archived_identifier, env_int, sql_literal
from process.addresses.staging.profiles import set_logged_table_sql, stage_index_name
from process.entity_address_cutover_contract import (
    EntityAddressCutoverCallbacks,
    postgres_sqlstate,
    require_caller_owned_cutover_transaction,
)
from process.entity_address_cutover_contract import activate_named_geo_candidate as _activate_named_geo_candidate
from process.entity_address_cutover_contract import apply_cutover_support_patches as _apply_cutover_support_patches
from process.entity_address_cutover_contract import require_geo_candidate_stage as _require_geo_candidate_stage
from process.entity_address_dependency_bindings import (
    lock_selected_publication_dependencies,
)
from process.entity_address_dependency_bindings import (
    validate_schema_name as _validate_schema_name,
)
from process.entity_address_serving_receipt import ordinary_address_receipt_callbacks
from process.ext import address_alias_sql
from process.provider_directory_generic_source_artifacts import lock_address_source_fence

__all__ = (
    "acquire_cutover_locks",
    "cutover_relation_sets",
    "cutover_retry_settings",
    "ensure_promoted_stage_logged",
    "entity_address_cutover_plan",
    "existing_cutover_relations",
    "finish_cutover_after_swap",
    "is_retryable_cutover_lock_error",
    "publish_staged_address_tables",
    "run_entity_address_cutover",
    "stage_table_persistence",
    "swap_stage_table",
    "verify_logged_replacement_stage",
)


async def swap_stage_table(db_schema: str, live_cls: Any, stage_cls: Any) -> None:
    """Atomically rotate one staged table and its indexes into its live name."""
    active_db = unified_override("db", db)
    table = live_cls.__main_table__
    await active_db.status(f"DROP TABLE IF EXISTS {db_schema}.{table}_old;")
    await active_db.status(f"ALTER TABLE IF EXISTS {db_schema}.{table} RENAME TO {table}_old;")
    await active_db.status(f"ALTER TABLE {db_schema}.{stage_cls.__tablename__} RENAME TO {table};")

    archived = archived_identifier(f"{table}_idx_primary")
    await active_db.status(f"DROP INDEX IF EXISTS {db_schema}.{archived};")
    await active_db.status(f"ALTER INDEX IF EXISTS {db_schema}.{table}_idx_primary RENAME TO {archived};")
    await active_db.status(
        f"ALTER INDEX IF EXISTS {db_schema}.{stage_cls.__tablename__}_idx_primary RENAME TO {table}_idx_primary;"
    )

    for index in getattr(stage_cls, "__my_additional_indexes__", []) or []:
        index_name = index.get("name", "_".join(index.get("index_elements") or ()))
        old_live_name = f"{table}_idx_{index_name}"
        archived_live_name = archived_identifier(old_live_name)
        await active_db.status(f"DROP INDEX IF EXISTS {db_schema}.{archived_live_name};")
        await active_db.status(f"ALTER INDEX IF EXISTS {db_schema}.{old_live_name} RENAME TO {archived_live_name};")
        await active_db.status(
            f"ALTER INDEX IF EXISTS {db_schema}.{stage_index_name(stage_cls.__tablename__, index_name)} "
            f"RENAME TO {old_live_name};"
        )


async def stage_table_persistence(db_schema: str, table_name: str) -> str | None:
    """Read pg_class.relpersistence for a table or partitioned table."""
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    persistence_code = await admission.read_scalar(
        active_db,
        """
        SELECT c.relpersistence::text
          FROM pg_class AS c
          JOIN pg_namespace AS n ON n.oid = c.relnamespace
         WHERE n.nspname = :db_schema
           AND c.relname = :table_name
           AND c.relkind IN ('r', 'p');
        """,
        db_schema=db_schema,
        table_name=table_name,
    )
    return str(persistence_code) if persistence_code is not None else None


async def ensure_promoted_stage_logged(db_schema: str, table_name: str) -> None:
    """Convert an UNLOGGED stage table to LOGGED persistence before cutover."""
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    persistence_fn = unified_override("_stage_table_persistence", stage_table_persistence)
    async with admission.stage_logging_scope(db_schema, table_name):
        persistence = await persistence_fn(db_schema, table_name)
        if persistence is None:
            raise RuntimeError(f"Entity-address cutover stage {db_schema}.{table_name} does not exist")
        if persistence != "p":
            unified_logger().info(
                "Converting entity-address stage %s.%s to LOGGED before cutover", db_schema, table_name
            )
            await active_db.status(set_logged_table_sql(db_schema, table_name))
            persistence = await persistence_fn(db_schema, table_name)
        if persistence != "p":
            raise RuntimeError(
                f"Entity-address cutover stage {db_schema}.{table_name} is not permanent: "
                f"relpersistence={persistence!r}"
            )


async def verify_logged_replacement_stage(db_schema: str, table_name: str, context: dict[str, Any]) -> None:
    """Confirm a direct-logged partial replacement heap is permanent immediately after swap."""
    persistence_fn = unified_override("_stage_table_persistence", stage_table_persistence)
    persistence = await persistence_fn(db_schema, table_name)
    if persistence != "p":
        raise RuntimeError(
            f"Direct-logged replacement stage {db_schema}.{table_name} is not permanent: relpersistence={persistence!r}"
        )
    context["unlogged_stage"] = False


def cutover_relation_sets(
    swaps: list[_StageTableSwap],
    support_stage_class_map: dict[Any, Any],
    *,
    partial_support_patch: bool,
    affected_group_table: str,
) -> tuple[list[str], list[str]]:
    """Return sorted lockable and required relation names for a cutover plan."""
    relation_names: set[str] = set()
    required_names: set[str] = set()
    for swap in swaps:
        live_table = swap.live_cls.__main_table__
        stage_table = swap.stage_cls.__tablename__
        relation_names.update((live_table, f"{live_table}_old", stage_table))
        required_names.add(stage_table)
    if partial_support_patch:
        for live_cls, stage_cls in support_stage_class_map.items():
            relation_names.update((live_cls.__main_table__, stage_cls.__tablename__))
            required_names.add(stage_cls.__tablename__)
        if affected_group_table:
            relation_names.add(affected_group_table)
            required_names.add(affected_group_table)
    return sorted(relation_names), sorted(required_names)


async def existing_cutover_relations(db_schema: str, relation_names: list[str]) -> list[str]:
    """Return existing relation names in db_schema ordered deterministically."""
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    relation_rows = await admission.read_all(
        active_db,
        """
        SELECT c.relname
          FROM pg_class AS c
          JOIN pg_namespace AS n ON n.oid = c.relnamespace
         WHERE n.nspname = :db_schema
           AND c.relkind IN ('r', 'p')
           AND c.relname = ANY(CAST(:relation_names AS text[]))
         ORDER BY c.relname;
        """,
        db_schema=db_schema,
        relation_names=relation_names,
    )
    return [str(relation_row[0]) for relation_row in relation_rows]


async def acquire_cutover_locks(
    db_schema: str,
    relation_names: list[str],
    required_names: list[str],
    *,
    read_only: bool = False,
) -> None:
    """Pin the complete family; immutable adoption obtains exclusive locks through its bounded native DDL."""
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    existing_fn = unified_override("_existing_cutover_relations", existing_cutover_relations)
    publisher_lock = await admission.read_scalar(
        active_db,
        "SELECT pg_try_advisory_xact_lock(hashtextextended(:lock_name, 0));",
        lock_name=f"entity-address-unified:{db_schema}",
    )
    if not publisher_lock:
        raise _CutoverLockUnavailable("another entity-address publisher owns the cutover lock")

    existing_names = await existing_fn(db_schema, relation_names)
    missing_names = sorted(set(required_names) - set(existing_names))
    if missing_names:
        raise RuntimeError("Entity-address cutover is missing required staged relations: " + ", ".join(missing_names))
    if not existing_names:
        raise RuntimeError("Entity-address cutover found no relations to lock")

    schema = _validate_schema_name(db_schema)
    qualified_names = [f"{schema}.{_validate_schema_name(name)}" for name in existing_names]
    mode = "ACCESS SHARE" if read_only else "ACCESS EXCLUSIVE"
    await active_db.status(f"LOCK TABLE {', '.join(qualified_names)} IN {mode} MODE NOWAIT;")


def is_retryable_cutover_lock_error(error: BaseException) -> bool:
    """Return whether a cutover failure is a retryable lock-unavailable condition."""
    sqlstate_fn = unified_override("postgres_sqlstate", postgres_sqlstate)
    return isinstance(error, _CutoverLockUnavailable) or sqlstate_fn(error) == "55P03"


async def finish_cutover_after_swap(
    db_schema: str,
    patch_statements: list[tuple[str, str]],
    context: dict[str, Any],
    callbacks: EntityAddressCutoverCallbacks | None,
) -> None:
    """Apply support patches, activate receipts, and flush WAL before cutover commit."""
    native_mod = unified_module()
    active_db = unified_override("db", db)
    apply_patches = unified_override("_apply_cutover_support_patches", _apply_cutover_support_patches)
    activate_geo = unified_override("_activate_named_geo_candidate", _activate_named_geo_candidate)
    result_gen = unified_override("result_generation", result_generation)
    recovery = unified_override("serving_recovery", serving_recovery)

    await apply_patches(native_mod, patch_statements, context)
    await activate_geo(native_mod, db_schema, context)
    generation_authority = await result_gen.publish_cutover_entity_address_generation(
        active_db, schema_name=db_schema, context=context
    )
    if generation_authority is not None:
        context["result_generation"] = generation_authority.as_dict()
    if callbacks is not None and callbacks.after_publish is not None:
        await callbacks.after_publish()
    await recovery.after_address(active_db, db_schema, context)
    await active_db.status("SET LOCAL synchronous_commit = on;")


async def _apply_locked_cutover_swaps(
    db_schema: str,
    swaps: list[_StageTableSwap],
    patch_statements: list[tuple[str, str]],
    context: dict[str, Any],
    callbacks: EntityAddressCutoverCallbacks | None,
) -> None:
    """Validate dependent views, execute protected or ordinary swaps, and finish cutover."""
    from process import entity_address_snapshot_adoption as adoption

    active_db = unified_override("db", db)
    recovery = unified_override("serving_recovery", serving_recovery)
    assert_no_views = unified_attr("_assert_cutover_has_no_dependent_views")
    finish_cutover = unified_override("_finish_cutover_after_swap", finish_cutover_after_swap)

    serving_generation = await adoption._prepare_protected_ordinary_rotation(
        db_schema, swaps, bool(patch_statements), context
    )
    await adoption._require_protected_cutover(db_schema, swaps, context)
    await assert_no_views(db_schema, [swap.live_cls.__main_table__ for swap in swaps])
    if callbacks is not None and callbacks.before_cutover is not None:
        await callbacks.before_cutover()
    await recovery.before_address(active_db, db_schema, swaps, context)
    scratch_cleanup.mark_cutover_committing(context)
    await adoption._publish_result_swaps(db_schema, swaps, context, serving_generation=serving_generation)
    await finish_cutover(db_schema, patch_statements, context, callbacks)


async def run_entity_address_cutover(
    db_schema: str,
    swaps: list[_StageTableSwap],
    patch_statements: list[tuple[str, str]],
    relation_names: list[str],
    required_names: list[str],
    context: dict[str, Any],
    *,
    callbacks: EntityAddressCutoverCallbacks | None = None,
    require_caller_owned_transaction: bool = False,
) -> None:
    """Atomically publish an address stage with local semantic fences."""
    active_db = unified_override("db", db)
    admission = unified_override("preparation_admission", preparation_admission)
    recovery = unified_override("serving_recovery", serving_recovery)
    alias_sql = unified_override("address_alias_sql", address_alias_sql)

    unified_override("_require_geo_candidate_stage", _require_geo_candidate_stage)(
        unified_module(), db_schema, swaps, context
    )
    lock_timeout = unified_override("DEFAULT_CUTOVER_LOCK_TIMEOUT", DEFAULT_CUTOVER_LOCK_TIMEOUT)
    if require_caller_owned_transaction:
        unified_override("require_caller_owned_cutover_transaction", require_caller_owned_cutover_transaction)(
            active_db
        )
    has_outer_transaction = (
        callable(getattr(active_db, "_transaction_binding", None)) and active_db._transaction_binding() is not None
    )
    sql_literal_fn = unified_override("_sql_literal", sql_literal)
    async with recovery.address_transaction(active_db, lock_timeout, sql_literal_fn, context):
        await unified_override("lock_selected_publication_dependencies", lock_selected_publication_dependencies)(
            active_db, db_schema
        )
        directory = importlib.import_module("process.provider_directory_fhir")
        await unified_override("lock_address_source_fence", lock_address_source_fence)(
            directory, active_db, db_schema, context
        )
        await admission.read_scalar(active_db, alias_sql.alias_advisory_xact_lock_sql())
        expected_alias_generation = int(context.get("address_alias_generation") or 0)
        if await unified_attr("_address_alias_generation")(db_schema) != expected_alias_generation:
            raise RuntimeError("address alias generation changed during entity-address-unified build")
        await unified_attr("_assert_provider_directory_overlay_alias_fence")(db_schema, context)
        await recovery.prepare_address(active_db, db_schema, swaps, context)
        await unified_override("publish_context_source_stats", publish_context_source_stats)(
            active_db, db_schema, context
        )
        await unified_override("_acquire_cutover_locks", acquire_cutover_locks)(
            db_schema,
            relation_names,
            required_names,
            **({"read_only": True} if require_caller_owned_transaction else {}),
        )
        await _apply_locked_cutover_swaps(db_schema, swaps, patch_statements, context, callbacks)
    scratch_cleanup.mark_cutover_committed(
        context,
        is_caller_owned_transaction=require_caller_owned_transaction or has_outer_transaction,
    )


def entity_address_cutover_plan(*args: Any, **kwargs: Any) -> Any:
    """Keep the existing native planning seam in the snapshot adoption module."""
    from process.entity_address_snapshot_adoption import _entity_address_cutover_plan as plan

    return plan(*args, **kwargs)


def cutover_retry_settings() -> tuple[int, int, int]:
    """Read retry attempt count and backoff bounds for NOWAIT cutover retries."""
    env_int_fn = unified_override("_env_int", env_int)
    default_attempts = unified_override("DEFAULT_CUTOVER_RETRY_ATTEMPTS", DEFAULT_CUTOVER_RETRY_ATTEMPTS)
    default_backoff = unified_override("DEFAULT_CUTOVER_RETRY_BACKOFF_MS", DEFAULT_CUTOVER_RETRY_BACKOFF_MS)
    default_max_backoff = unified_override("DEFAULT_CUTOVER_RETRY_MAX_BACKOFF_MS", DEFAULT_CUTOVER_RETRY_MAX_BACKOFF_MS)
    return (
        env_int_fn("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_ATTEMPTS", default_attempts, minimum=1),
        env_int_fn("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_BACKOFF_MS", default_backoff),
        env_int_fn("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_MAX_BACKOFF_MS", default_max_backoff),
    )


async def publish_staged_address_tables(
    db_schema: str,
    stage_cls: Any,
    support_stage_class_map: dict[Any, Any],
    *,
    partial_support_patch: bool,
    affected_group_table: str,
    context: dict[str, Any],
) -> None:
    """Ensure stages are logged, analyze main stage, and retry NOWAIT cutover swaps."""
    active_db = unified_override("db", db)
    swaps, patch_statements, relation_names, required_names = unified_override(
        "_entity_address_cutover_plan", entity_address_cutover_plan
    )(
        db_schema,
        stage_cls,
        support_stage_class_map,
        partial_support_patch=partial_support_patch,
        affected_group_table=affected_group_table,
        context=context,
    )
    ensure_logged_fn = unified_override("_ensure_promoted_stage_logged", ensure_promoted_stage_logged)
    for swap in swaps:
        await ensure_logged_fn(db_schema, swap.stage_cls.__tablename__)
    await unified_override("candidate_preparation", candidate_preparation).analyze_staged_address_table(
        db_schema, stage_cls, context=context, phase="entity-address-unified analyzing staged main table"
    )
    context.update(stage_persistence="p", result_generation_mode="ordinary")
    callbacks = unified_override("ordinary_address_receipt_callbacks", ordinary_address_receipt_callbacks)(
        active_db, db_schema, unified_override("_sql_literal", sql_literal)
    )
    max_attempts, base_backoff_ms, max_backoff_ms = unified_override(
        "_cutover_retry_settings", cutover_retry_settings
    )()
    held_since_by_pid: dict[int, float] = {}
    for attempt in range(1, max_attempts + 1):
        context["cutover_attempts"] = attempt
        try:
            await unified_override("_run_entity_address_cutover", run_entity_address_cutover)(
                db_schema,
                swaps,
                patch_statements,
                relation_names,
                required_names,
                context,
                callbacks=callbacks,
            )
            return
        except Exception as exc:
            is_retryable = unified_override("_is_retryable_cutover_lock_error", is_retryable_cutover_lock_error)
            if attempt >= max_attempts or not is_retryable(exc):
                raise
            delay_ms = min(base_backoff_ms * (2 ** (attempt - 1)), max_backoff_ms)
            await unified_override("cutover_blockers", cutover_blockers).wait_before_retry(
                active_db, db_schema, relation_names, held_since_by_pid, attempt, max_attempts, delay_ms
            )

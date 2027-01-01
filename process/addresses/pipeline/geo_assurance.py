# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Geo assurance projection, validation, transaction settings, and stage compaction helpers."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from db.models import db as default_db
from process import address_corroboration_deferred_apply as deferred_apply
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_geo_rewrite as geo_rewrite
from process import entity_address_post_stage_fast as post_stage_fast
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_prepared_doctors as prepared_doctors
from process.addresses.compat import unified_logger, unified_module, unified_override
from process.addresses.constants import GEO_ASSURANCE_CHANGES_TABLE
from process.addresses.publish import (
    ensure_promoted_stage_logged,
    is_location_pk_validated,
    stage_table_persistence,
)
from process.addresses.runtime import (
    coerce_rowcount,
    entity_address_sql_settings,
    format_seconds,
    record_phase_timing,
    sql_literal,
)
from process.addresses.staging.profiles import compact_stage_table_name
from process.addresses.staging.stage_indexes import stage_index_name
from process.entity_address_cutover_contract import (
    apply_transaction_sql_settings,
    preserve_transaction_sql_settings,
)
from process.entity_address_dependency_bindings import validate_schema_name
from process.live_progress import write_phase_progress as default_emit_phase_progress
from process.registry.factory import lazy_module_proxy

geo_projection = lazy_module_proxy("api.ptg2_geo_projection")


def coordinate_invalid_sql(alias: str) -> str:
    prefix = f"{alias}." if alias else ""
    return (
        f"({prefix}lat IS NOT NULL AND ({prefix}lat < -90 OR {prefix}lat > 90)) "
        f"OR ({prefix}long IS NOT NULL AND ({prefix}long < -180 OR {prefix}long > 180)) "
        f"OR ({prefix}lat IS NOT NULL AND {prefix}long IS NOT NULL "
        f"AND ABS({prefix}lat) < 0.0000001 AND ABS({prefix}long) < 0.0000001)"
    )


def coordinate_missing_or_invalid_sql(alias: str) -> str:
    return (
        f"{alias}.lat IS NULL OR {alias}.long IS NULL "
        f"OR {alias}.lat < -90 OR {alias}.lat > 90 "
        f"OR {alias}.long < -180 OR {alias}.long > 180 "
        f"OR (ABS({alias}.lat) < 0.0000001 AND ABS({alias}.long) < 0.0000001)"
    )


def materialize_geo_assurance_sql(
    db_schema: str,
    stage_table: str,
    *,
    force: bool = False,
    dependency_bindings: Any = None,
    order_by_ctid: bool = False,
) -> str:
    """Collect the finalized stage rows whose exact evidence or spatial coherence changed.

    PostgreSQL never runs an UPDATE in parallel, so the classification is its own statement.
    """
    evidence_source_id_sql = geo_projection.evidence_source_id_case_sql(
        nppes_condition_sql="(target.address_source_mask & 1) <> 0 AND (evidence.source_bits & 1) <> 0",
        mrf_condition_sql="(evidence.source_bits & 2) <> 0",
        cms_condition_sql=(
            "(target.address_source_mask & 4) <> 0 AND (evidence.source_bits & 4) <> 0 AND anchor.npi IS NOT NULL"
        ),
    )
    targets_cte_sql = geo_rewrite.projection_targets_cte_sql(
        db_schema, stage_table, force=force, dependency_bindings=dependency_bindings
    )
    evidence_ctes_sql = geo_projection.projection_evidence_ctes_sql(
        db_schema, stage_table, dependency_bindings=dependency_bindings
    )
    select_prefix = "SELECT DISTINCT ON (stage_ctid)" if order_by_ctid else "SELECT"
    order_sql = " ORDER BY stage_ctid, geo_identity_coherent DESC, geo_point_coherent DESC" if order_by_ctid else ""
    return f"""
    CREATE TEMPORARY TABLE {GEO_ASSURANCE_CHANGES_TABLE} AS
    WITH {targets_cte_sql},{evidence_ctes_sql}
    {select_prefix} stage_ctid, location_key, geo_evidence_source_id, geo_identity_coherent, geo_point_coherent
      FROM (
            SELECT target.*, {evidence_source_id_sql} AS geo_evidence_source_id
              FROM projection_targets AS target
              LEFT JOIN projection_evidence AS evidence
                ON evidence.npi = target.npi
               AND evidence.address_key = target.address_key
              LEFT JOIN projection_nppes_anchors AS anchor
                ON anchor.npi = target.npi
               AND anchor.premise_key = target.premise_key
      ) AS classified
     WHERE (
            stored_evidence_source_id, stored_identity_coherent, stored_point_coherent, stored_assurance_version
           ) IS DISTINCT FROM (
            geo_evidence_source_id, geo_identity_coherent, geo_point_coherent, {geo_projection.GEO_ASSURANCE_VERSION}
           ){order_sql};
    """


def apply_geo_assurance_changes_sql(db_schema: str, stage_table: str) -> str:
    """Write only the projections that changed."""
    return f"""
    UPDATE {db_schema}.{stage_table} AS target
       SET geo_evidence_source_id = projection.geo_evidence_source_id,
           geo_identity_coherent = projection.geo_identity_coherent,
           geo_point_coherent = projection.geo_point_coherent,
           geo_assurance_version = {geo_projection.GEO_ASSURANCE_VERSION}
      FROM pg_temp.{GEO_ASSURANCE_CHANGES_TABLE} AS projection
     WHERE projection.location_key = target.location_key;
    """


async def can_rewrite_locked_geo_stage(db_schema: str, stage_table: str, context: dict[str, Any] | None) -> bool:
    """Stabilize a fresh stage before classification, leaving managed preparations unchanged."""
    if (
        not geo_rewrite.is_fresh_stage(stage_table, context)
        or candidate_preparation.current() is not None
        or preparation_admission._ADMISSION.get() is not None
        or preparation_admission.ordinary_preparation.current() is not None
    ):
        return False
    database = unified_override("db", default_db)
    persistence_fn = unified_override("_stage_table_persistence", stage_table_persistence)
    pk_validated_fn = unified_override("_is_location_primary_key_validated", is_location_pk_validated)
    schema = unified_override("_validate_schema_name", validate_schema_name)(db_schema)
    await database.status(f"LOCK TABLE {schema}.{stage_table} IN SHARE ROW EXCLUSIVE MODE NOWAIT")
    if geo_rewrite._has_real_pg_database(database) and not await geo_rewrite._is_private_ordinary_heap(
        database, schema, stage_table
    ):
        return False
    return await persistence_fn(schema, stage_table) == "u" and await pk_validated_fn(schema, stage_table)


async def apply_geo_assurance_projection(
    db_schema: str,
    stage_table: str,
    *,
    rewrite: bool,
    use_ordered_tid: bool = False,
    **options: Any,
) -> tuple[int, str]:
    """Classify the stage in parallel and return the changed count and table to validate."""
    database = unified_override("db", default_db)
    sql_literal_fn = unified_override("_sql_literal", sql_literal)
    materialize_sql_fn = unified_override("_materialize_geo_assurance_sql", materialize_geo_assurance_sql)
    apply_changes_sql_fn = unified_override("_apply_geo_assurance_changes_sql", apply_geo_assurance_changes_sql)
    # The evidence CTEs have no statistics; one misread row count would pick a quadratic nested loop.
    is_standalone = (
        not (rewrite or use_ordered_tid)
        or not geo_rewrite._has_real_pg_database(database)
        or await geo_rewrite._is_private_ordinary_heap(database, db_schema, stage_table)
    )
    can_rewrite = rewrite and is_standalone
    can_use_ordered_tid = use_ordered_tid and is_standalone
    order_options = {"order_by_ctid": True} if (can_rewrite or can_use_ordered_tid) else {}
    if geo_rewrite._has_real_pg_database(database):
        async with preserve_transaction_sql_settings(database, ["enable_nestloop"], sql_literal_fn):
            await database.status("SET LOCAL enable_nestloop = off;")
            await database.status(materialize_sql_fn(db_schema, stage_table, **order_options, **options))
    else:
        await database.status("SET LOCAL enable_nestloop = off;")
        await database.status(materialize_sql_fn(db_schema, stage_table, **order_options, **options))
        await database.status("SET LOCAL enable_nestloop TO DEFAULT;")
    projected_table = stage_table
    changed_rows = None
    if can_rewrite:
        compact = compact_stage_table_name(stage_table)
        changed_rows = await geo_rewrite.copy_if_complete(
            database, db_schema, stage_table, compact, GEO_ASSURANCE_CHANGES_TABLE
        )
        if changed_rows is not None:
            projected_table = compact
    if changed_rows is None:
        native_mod = unified_module()
        can_use_tid = can_use_ordered_tid or (
            can_rewrite and await geo_rewrite.is_rewrite_fallback_tid_eligible(native_mod, db_schema, stage_table)
        )
        if (
            can_use_tid
            and geo_rewrite._has_real_pg_database(database)
            and await geo_rewrite._has_stage_ctid(database, GEO_ASSURANCE_CHANGES_TABLE)
        ):
            changed_rows = await geo_rewrite.apply_ordered_tid_geo_update(
                native_mod, db_schema, stage_table, GEO_ASSURANCE_CHANGES_TABLE
            )
        else:
            changed_rows = coerce_rowcount(await database.status(apply_changes_sql_fn(db_schema, stage_table)))
    await database.status(f"DROP TABLE pg_temp.{GEO_ASSURANCE_CHANGES_TABLE};")
    return int(changed_rows or 0), projected_table


def invalid_geo_assurance_projection_sql(db_schema: str, stage_table: str) -> str:
    valid_source_ids = ", ".join(str(source_id) for source_id in geo_projection.GEO_EVIDENCE_SOURCE_IDS)
    return f"""
    SELECT COUNT(*)
      FROM {db_schema}.{stage_table}
     WHERE geo_assurance_version IS DISTINCT FROM {geo_projection.GEO_ASSURANCE_VERSION}
        OR geo_evidence_source_id IS NULL
        OR geo_evidence_source_id NOT IN ({valid_source_ids})
        OR geo_identity_coherent IS NULL
        OR geo_point_coherent IS NULL;
    """


async def validate_geo_assurance_projection(
    db_schema: str,
    stage_table: str,
) -> int:
    database = unified_override("db", default_db)
    invalid_sql_fn = unified_override("_invalid_geo_assurance_projection_sql", invalid_geo_assurance_projection_sql)
    invalid_rows = int(await preparation_admission.read_scalar(database, invalid_sql_fn(db_schema, stage_table)) or 0)
    if invalid_rows:
        raise RuntimeError(f"{invalid_rows} staged rows have incomplete geo assurance")
    return invalid_rows


async def emit_geo_assurance_progress(
    run_id: str,
    stage_rows: int,
    *,
    projected_rows: int = 0,
    elapsed: float | None = None,
) -> None:
    """Emit phase progress before and after geo assurance projection."""
    message = f"projecting durable provider geo assurance for {stage_rows:,} staged rows"
    if elapsed is not None:
        message = f"{message}: {projected_rows:,} row(s), {format_seconds(elapsed)}"
    emit_progress_fn = unified_override("_emit_phase_progress", default_emit_phase_progress)
    await emit_progress_fn(
        run_id,
        "entity-address-unified projecting geo assurance",
        unit="operations",
        done=int(elapsed is not None),
        total=1,
        message=message,
    )


async def materialize_geo_assurance(
    db_schema: str,
    stage_table: str,
    *,
    force: bool,
    context: dict[str, Any],
    run_id: str,
    stage_rows: int,
    dependency_bindings: Any = None,
    record_candidate: bool = True,
) -> int:
    """Project durable provider geo assurance and record timing and context receipts."""
    await emit_geo_assurance_progress(run_id, stage_rows)
    started = time.monotonic()
    project_tx_fn = unified_override("_project_geo_assurance_transaction", project_geo_assurance_transaction)
    (
        projected_rows,
        invalid_rows,
        _candidate_geo_version,
        should_force_projection,
    ) = await project_tx_fn(
        db_schema,
        stage_table,
        force=force,
        context=context,
        **({} if dependency_bindings is None else {"dependency_bindings": dependency_bindings}),
        **({} if record_candidate else {"record_candidate": False}),
    )
    if candidate_preparation.geo_dependency_options() and projected_rows != stage_rows:
        raise RuntimeError("entity_address_named_geo_projected_rows_changed")
    elapsed = time.monotonic() - started
    record_timing_fn = unified_override("_record_phase_timing", record_phase_timing)
    record_timing_fn(
        context,
        "entity-address-unified projecting geo assurance",
        elapsed,
        projected_rows,
    )
    context["geo_assurance_candidate_relation"] = {"schema_name": db_schema, "relation_name": stage_table}
    context["geo_assurance_forced_full_projection"] = should_force_projection
    context["invalid_geo_assurance_rows"] = invalid_rows
    await emit_geo_assurance_progress(
        run_id,
        stage_rows,
        projected_rows=projected_rows,
        elapsed=elapsed,
    )
    return projected_rows


def record_geo_projection_context(context: dict[str, Any] | None, *, changed_rows: int, is_direct_logged: bool) -> None:
    if context is None:
        return
    context["geo_assurance_changed_rows"] = changed_rows
    if is_direct_logged:
        context["geo_assurance_direct_logged"] = True
    else:
        context.pop("geo_assurance_direct_logged", None)


@dataclass(frozen=True)
class _LockedGeoProjectionInput:
    db_schema: str
    stage_table: str
    force: bool
    record_candidate: bool
    has_outer_transaction: bool
    can_parallel_geo: bool
    binding_options: dict[str, Any]
    dependency_bindings: Any
    named_bindings: Any


async def _execute_locked_geo_projection(
    native_mod: Any,
    projection_input: _LockedGeoProjectionInput,
    geo_cleanup: Any,
    applied_geo_settings: set[str],
    context: dict[str, Any] | None,
) -> tuple[tuple[int, int, int, str, bool], int]:
    apply_settings_fn = unified_override(
        "_apply_entity_address_transaction_settings", apply_entity_address_transaction_settings
    )
    can_rewrite_fn = unified_override("_can_rewrite_locked_geo_stage", can_rewrite_locked_geo_stage)
    applied_settings = await apply_settings_fn()
    if applied_settings:
        applied_geo_settings.update(applied_settings)
    await prepared_doctors._lock_geo_projection_inputs(
        projection_input.db_schema, projection_input.dependency_bindings, projection_input.named_bindings
    )
    rewrite = (
        not projection_input.has_outer_transaction
        and projection_input.record_candidate
        and not projection_input.force
        and await can_rewrite_fn(projection_input.db_schema, projection_input.stage_table, context)
    )
    deferred_score_table = (
        str(context.get("deferred_corroboration_score_table") or "").strip() or None if context else None
    )
    enforce_virtual_only = bool(context.get("deferred_corroboration_enforce_virtual_only")) if context else False
    req = geo_rewrite.GeoProjectionRequest(
        projection_input.db_schema,
        projection_input.stage_table,
        rewrite,
        projection_input.can_parallel_geo,
        True,
        projection_input.binding_options,
        projection_input.dependency_bindings,
        allow_tid_lock=not projection_input.has_outer_transaction,
        deferred_score_table=deferred_score_table,
        enforce_virtual_only=enforce_virtual_only,
    )
    projection_outcome = await geo_rewrite.execute_geo_projection_or_parallel(native_mod, req, geo_cleanup)
    candidate_geo_version = await geo_rewrite.record_geo_projection_receipt(
        native_mod,
        req,
        projection_outcome,
        record_candidate=projection_input.record_candidate,
        context=context,
        applied_settings=applied_geo_settings,
    )
    return projection_outcome, candidate_geo_version


async def project_geo_assurance_transaction(
    db_schema: str,
    stage_table: str,
    *,
    force: bool,
    dependency_bindings: Any = None,
    record_candidate: bool = True,
    context: dict[str, Any] | None = None,
) -> tuple[int, int, int, bool]:
    """Project and validate one source-stable stage; only its publisher records authority."""
    native_mod = unified_module()
    database = unified_override("db", default_db)
    named_bindings, dependency_bindings, binding_options = geo_rewrite.resolve_geo_projection_bindings(
        native_mod, db_schema, dependency_bindings, record_candidate=record_candidate
    )
    can_parallel_geo = post_stage_fast._can_use_fast_post_stage(native_mod)
    geo_cleanup = geo_rewrite.ParallelGeoRewriteCleanup()
    has_outer_transaction = (
        callable(getattr(database, "_transaction_binding", None)) and database._transaction_binding() is not None
    )
    projection_input = _LockedGeoProjectionInput(
        db_schema=db_schema,
        stage_table=stage_table,
        force=force,
        record_candidate=record_candidate,
        has_outer_transaction=has_outer_transaction,
        can_parallel_geo=can_parallel_geo,
        binding_options=binding_options,
        dependency_bindings=dependency_bindings,
        named_bindings=named_bindings,
    )
    try:
        async with geo_rewrite.borrowed_geo_settings_scope(
            native_mod, has_outer_transaction=has_outer_transaction
        ) as applied_geo_settings:
            async with preparation_admission.native_transaction():
                projection_outcome, candidate_geo_version = await _execute_locked_geo_projection(
                    native_mod,
                    projection_input,
                    geo_cleanup,
                    applied_geo_settings,
                    context,
                )
                changed_rows, projected_rows, invalid_rows, projected_table, _used_parallel = projection_outcome
        geo_cleanup.is_committed = True
    finally:
        await geo_rewrite.cleanup_parallel_geo_rewrite(database, db_schema, geo_cleanup)
        for dropped_table in geo_cleanup.temp_tables:
            deferred_apply.retire_deferred_score_owner(db_schema, dropped_table, context)
    record_geo_projection_context(context, changed_rows=changed_rows, is_direct_logged=projected_table != stage_table)
    return projected_rows, invalid_rows, candidate_geo_version, True


async def apply_entity_address_transaction_settings() -> tuple[str, ...]:
    database = unified_override("db", default_db)
    settings_fn = unified_override("_entity_address_sql_settings", entity_address_sql_settings)
    sql_literal_fn = unified_override("_sql_literal", sql_literal)
    applied_settings = await apply_transaction_sql_settings(database, settings_fn(), sql_literal_fn, unified_logger())
    await preparation_admission.verify_sql_settings(database)
    return applied_settings


async def drop_stage_secondary_indexes(stage_cls: Any, db_schema: str) -> int:
    dropped_count = 0
    for index in getattr(stage_cls, "__my_additional_indexes__", []) or []:
        index_name = index.get("name", "_".join(index.get("index_elements")))
        await preparation_admission.stage_status(
            f"DROP INDEX IF EXISTS {db_schema}.{stage_index_name(stage_cls.__tablename__, index_name)};"
        )
        dropped_count += 1
    return dropped_count


async def compact_geo_assurance_stage(
    db_schema: str,
    stage_table: str,
    *,
    mostly_unchanged: bool = False,
    allow_vacuum_full: bool = True,
    require_logged: bool = False,
) -> str:
    """Ensure a geo-projected stage is logged and compact or analyze its heap."""
    database = unified_override("db", default_db)
    persistence_fn = unified_override("_stage_table_persistence", stage_table_persistence)
    promote_logged_fn = unified_override("_ensure_promoted_stage_logged", ensure_promoted_stage_logged)
    persistence = await persistence_fn(db_schema, stage_table)
    if persistence is None:
        raise RuntimeError(f"Geo assurance stage {db_schema}.{stage_table} does not exist")
    if persistence != "p":
        if require_logged:
            raise RuntimeError(
                f"Direct-logged replacement stage {db_schema}.{stage_table} is unexpectedly unlogged "
                f"(relpersistence={persistence!r})"
            )
        await promote_logged_fn(db_schema, stage_table)
        return "set_logged"
    has_outer_transaction = (
        callable(getattr(database, "_transaction_binding", None)) and database._transaction_binding() is not None
    )
    if has_outer_transaction:
        await database.status(f"ANALYZE {db_schema}.{stage_table};")
        return "analyze_in_transaction"
    if mostly_unchanged or not allow_vacuum_full:
        await database.execute_ddl(f"VACUUM (ANALYZE) {db_schema}.{stage_table};")
        return "vacuum"
    await database.execute_ddl(f"VACUUM (FULL, ANALYZE) {db_schema}.{stage_table};")
    return "vacuum_full"

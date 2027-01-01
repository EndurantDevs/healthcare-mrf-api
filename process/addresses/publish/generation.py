# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Decomposed entity-address generation finalization, handoff, validation, and post-publish warmup."""

from __future__ import annotations

import datetime
import os
from dataclasses import dataclass
from typing import Any

from db.models import EntityAddressUnified, db
from process import entity_address_archive_fill as archive_fill
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_pre_cutover as pre_cutover
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_prepared_doctors as prepared_doctors
from process import entity_address_publish_validation as publish_guard
from process import entity_address_scratch_cleanup as scratch_cleanup
from process import provider_directory_serving_recovery as serving_recovery
from process import provider_geo_search
from process.addresses.compat import unified_attr, unified_logger, unified_module, unified_override
from process.addresses.constants import (
    DEFAULT_MIN_ROWS,
    ENTITY_ADDRESS_REFRESH_MODE_FULL,
    ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
)
from process.addresses.publish.cutover import publish_staged_address_tables
from process.addresses.publish.schema_ops import drop_stage_artifacts, has_table
from process.addresses.publish.validation import run_publish_validation, validate_publish_row_count
from process.addresses.runtime import int_context_metric, runtime_config_metrics
from process.addresses.staging.post_publish_indexes import (
    create_post_publish_indexes,
    post_publish_index_plan,
)
from process.addresses.staging.profiles import (
    post_publish_index_profile,
    should_build_post_publish_concurrently,
    should_defer_publish_validation,
    support_stage_classes,
)
from process.control_lifecycle import mark_control_run
from process.entity_address_dependency_bindings import (
    selected_publication_dependencies,
)
from process.entity_address_dependency_bindings import (
    validate_schema_name as _validate_schema_name,
)
from process.ext.utils import ensure_database, make_class, print_time_info
from process.import_free_space import _require_free_space, free_space_floor, run_above_free_space_floor

__all__ = ("publish_entity_address_unified_generation",)


@dataclass(frozen=True)
class _PublishGenerationPlan:
    ctx: dict[str, Any]
    context: dict[str, Any]
    import_date: str
    run_id: str
    live_schema: str
    db_schema: str
    stage_cls: Any
    support_stage_class_map: dict[type, type]
    affected_group_table: str
    affected_live_location_table: str
    coordinate_scope_table: str
    serving_only_refresh: bool
    partial_support_patch: bool
    is_partial_pd_refresh: bool
    prepare_only: bool
    protected_publication: bool
    has_named_preparation: bool
    geo_dependency_options: dict[str, Any]


def _validate_explicit_dependency_bindings(
    db_schema: str,
    dependency_bindings: Any,
    existing_options: dict[str, Any],
) -> dict[str, Any]:
    doctors_mod = unified_override("prepared_doctors", prepared_doctors)
    geo_proj = unified_attr("geo_projection")
    selected = doctors_mod._named_prepared_geo_bindings(db_schema, dependency_bindings)
    if selected is None:
        selected = geo_proj.validate_projection_dependency_bindings(db_schema, dependency_bindings)
    if existing_options and existing_options["dependency_bindings"] != selected:
        raise RuntimeError("entity-address desired dependency bindings differ")
    return {"dependency_bindings": selected}


async def _resolve_dependency_options(
    ctx: dict[str, Any],
    context: dict[str, Any],
    db_schema: str,
    dependency_bindings: Any,
    *,
    prepare_only: bool,
    protected_publication: bool,
) -> tuple[bool, Any, dict[str, Any]]:
    cand_prep = unified_override("candidate_preparation", candidate_preparation)
    geo_dependency_options = cand_prep.geo_dependency_options()
    if dependency_bindings is not None:
        return (
            False,
            None,
            _validate_explicit_dependency_bindings(db_schema, dependency_bindings, geo_dependency_options),
        )
    if geo_dependency_options or not context.get("publish_requested", True):
        return False, None, geo_dependency_options
    active_db = unified_override("db", db)
    selected_deps = unified_override("selected_publication_dependencies", selected_publication_dependencies)
    publish_fn = unified_override(
        "publish_entity_address_unified_generation", publish_entity_address_unified_generation
    )
    print_time = unified_override("print_time_info", print_time_info)
    publication_output: Any = None
    async with selected_deps(
        active_db,
        db_schema,
        **({"control_context": ctx} if protected_publication else {}),
    ) as selected:
        if selected is not None:
            publication_output = await publish_fn(
                ctx,
                prepare_only=prepare_only,
                dependency_bindings=selected,
                _defer_serving_refresh=True,
            )
    if selected is not None:
        # The dependency transaction's older snapshot prevents visibility during staged vacuum.
        if not prepare_only and not protected_publication:
            await cand_prep.refresh_published_address_serving(db_schema, context)
            print_time(context.get("start"))
        return True, publication_output, {}
    return False, None, geo_dependency_options


def _partial_scope_tables(context: dict[str, Any]) -> tuple[str, str, str, bool]:
    affected_group_table = str(
        context.get("partial_affected_group_table")
        or context.get("partial_provider_directory_affected_group_table")
        or ""
    ).strip()
    affected_live_location_table = str(
        context.get("partial_provider_directory_affected_live_location_table") or ""
    ).strip()
    is_partial_pd_refresh = context.get("refresh_mode") == ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    coordinate_scope_table = (
        str(context.get("partial_provider_directory_coordinate_scope_table") or "").strip()
        if is_partial_pd_refresh
        else ""
    )
    return affected_group_table, affected_live_location_table, coordinate_scope_table, is_partial_pd_refresh


async def _build_generation_plan(
    ctx: dict[str, Any],
    context: dict[str, Any],
    *,
    import_date: str,
    run_id: str,
    schemas: tuple[str, str],
    geo_dependency_options: dict[str, Any],
    flags: tuple[bool, bool],
) -> _PublishGenerationPlan:
    live_schema, db_schema = schemas
    prepare_only, protected_publication = flags
    cand_prep = unified_override("candidate_preparation", candidate_preparation)
    doctors_mod = unified_override("prepared_doctors", prepared_doctors)
    make_cls = unified_override("make_class", make_class)
    support_cls_fn = unified_override("_support_stage_classes", support_stage_classes)

    named_prepared_bindings = doctors_mod._named_prepared_geo_bindings(
        db_schema, geo_dependency_options.get("dependency_bindings")
    )
    has_named_preparation = named_prepared_bindings is not None and cand_prep.current() is not None
    if has_named_preparation and not prepare_only:
        raise RuntimeError("entity_address_named_geo_requires_prepare_only")

    stage_cls = publish_guard.stage_model_class(make_cls, EntityAddressUnified, import_date, db_schema)
    serving_only_refresh = bool(context.get("serving_only_refresh"))
    support_stage_class_map = (
        {}
        if serving_only_refresh
        else publish_guard.support_stage_classes_for_schema(
            support_cls_fn, EntityAddressUnified, import_date, db_schema
        )
    )
    group_table, live_loc_table, coord_scope_table, is_partial_pd = _partial_scope_tables(context)
    plan = _PublishGenerationPlan(
        ctx=ctx,
        context=context,
        import_date=import_date,
        run_id=run_id,
        live_schema=live_schema,
        db_schema=db_schema,
        stage_cls=stage_cls,
        support_stage_class_map=support_stage_class_map,
        affected_group_table=group_table,
        affected_live_location_table=live_loc_table,
        coordinate_scope_table=coord_scope_table,
        serving_only_refresh=serving_only_refresh,
        partial_support_patch=bool(context.get("partial_support_patch_publish")),
        is_partial_pd_refresh=is_partial_pd,
        prepare_only=prepare_only,
        protected_publication=protected_publication,
        has_named_preparation=has_named_preparation,
        geo_dependency_options=geo_dependency_options,
    )
    await _validate_partial_publish_guards(plan)
    return plan


async def _validate_partial_publish_guards(plan: _PublishGenerationPlan) -> None:
    has_table_fn = unified_override("_has_table", has_table)
    if plan.protected_publication and (plan.serving_only_refresh or plan.partial_support_patch):
        raise RuntimeError("protected address publication requires a complete isolated seven-table generation")
    partial_main_patch = bool(
        plan.context.get("partial_main_patch_publish")
        or plan.context.get("partial_provider_directory_main_patch_publish")
    )
    if partial_main_patch:
        raise RuntimeError(
            "entity-address-unified live main-table patch publishing is disabled; "
            "build a replacement stage table and publish through the table swap."
        )
    if plan.is_partial_pd_refresh and plan.partial_support_patch:
        raise RuntimeError(
            "entity-address-unified provider-directory-partial refresh must publish "
            "through replacement-stage table swap; live support patch publishing is disabled."
        )
    if plan.is_partial_pd_refresh and plan.context.get("partial_provider_directory_replacement_publish"):
        if not plan.coordinate_scope_table or not await has_table_fn(plan.db_schema, plan.coordinate_scope_table):
            raise RuntimeError(
                "entity-address-unified provider-directory-partial replacement publish requires "
                "the affected location scope through staged coordinate backfill."
            )


async def _resolve_stage_and_live_counts(plan: _PublishGenerationPlan) -> tuple[int, int]:
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    has_table_fn = unified_override("_has_table", has_table)
    stage_rows = unified_override("_int_context_metric", int_context_metric)(plan.context, "staged_rows")
    if stage_rows <= 0:
        stage_rows = int(
            await admission.read_scalar(
                active_db, f"SELECT COUNT(*) FROM {plan.db_schema}.{plan.stage_cls.__tablename__};"
            )
            or 0
        )
    plan.context["staged_rows"] = stage_rows
    previous_rows = 0
    if await has_table_fn(plan.db_schema, EntityAddressUnified.__main_table__):
        previous_rows = int(
            await admission.read_scalar(
                active_db, f"SELECT COUNT(*) FROM {plan.db_schema}.{EntityAddressUnified.__main_table__};"
            )
            or 0
        )
    if plan.context.get("test_mode"):
        unified_logger().info("EntityAddressUnified test mode: staged rows=%d", stage_rows)
    return stage_rows, previous_rows


def _skipped_publish_metrics(plan: _PublishGenerationPlan, stage_rows: int) -> dict[str, Any]:
    context = plan.context
    return {
        "rows": stage_rows,
        "publish_skipped": True,
        "refresh_mode": context.get("refresh_mode") or ENTITY_ADDRESS_REFRESH_MODE_FULL,
        "partial_provider_directory_affected_groups": int(
            context.get("partial_provider_directory_affected_groups") or 0
        ),
        "partial_provider_directory_patched_rows": int(context.get("partial_provider_directory_patched_rows") or 0),
        "partial_provider_directory_replacement_publish": bool(
            context.get("partial_provider_directory_replacement_publish")
        ),
        "partial_provider_directory_unaffected_live_rows_copied": int(
            context.get("partial_provider_directory_unaffected_live_rows_copied") or 0
        ),
        "partial_provider_directory_affected_stage_rows_copied": int(
            context.get("partial_provider_directory_affected_stage_rows_copied") or 0
        ),
        "partial_provider_directory_affected_live_locations": int(
            context.get("partial_provider_directory_affected_live_locations") or 0
        ),
        "npi_rows": int(context.get("npi_rows") or 0),
        "inferred_rows": int(context.get("inferred_rows") or 0),
        "multi_source_rows": int(context.get("multi_source_rows") or 0),
        "support_counts": context.get("support_counts") or {},
        "serving_only_refresh": plan.serving_only_refresh,
        "support_stage_skipped": bool(context.get("support_stage_skipped")),
        **unified_override("_runtime_config_metrics", runtime_config_metrics)(context),
        "publish_validation": {},
        "phase_timings": context.get("phase_timings") or {},
        "skipped_stage_indexes": context.get("skipped_stage_indexes") or [],
    }


async def _handle_skipped_publish(plan: _PublishGenerationPlan, stage_rows: int) -> None:
    """Drop staged artifacts including deferred score tables and record a skipped publish run."""
    drop_artifacts_fn = unified_override("_drop_stage_artifacts", drop_stage_artifacts)
    mark_run = unified_override("mark_control_run", mark_control_run)
    print_time = unified_override("print_time_info", print_time_info)
    context = plan.context
    context["publish_validation"] = {}
    unified_logger().info("EntityAddressUnified publish skipped: staged rows=%d", stage_rows)
    deferred_scores = str(context.pop("deferred_corroboration_score_table", "") or "").strip()
    await drop_artifacts_fn(
        plan.db_schema,
        plan.stage_cls,
        plan.support_stage_class_map,
        extra_tables=[plan.affected_group_table, plan.affected_live_location_table, deferred_scores],
    )
    await mark_run(
        plan.run_id,
        status="succeeded",
        phase_detail="entity-address-unified staged; publish skipped",
        progress_message="staged; publish skipped",
        progress={
            "unit": "rows",
            "done": stage_rows,
            "total": stage_rows,
            "pct": 100,
            "message": "staged; publish skipped",
            "phase": "entity-address-unified staged",
        },
        metrics=_skipped_publish_metrics(plan, stage_rows),
    )
    print_time(context.get("start"))


def _build_pre_cutover_plan(
    plan: _PublishGenerationPlan,
    stage_rows: int,
    defer_publish_validation: bool,
) -> pre_cutover.PreCutoverFinalizationPlan:
    return pre_cutover.PreCutoverFinalizationPlan(
        db_schema=plan.db_schema,
        stage_cls=plan.stage_cls,
        support_stage_class_map=plan.support_stage_class_map,
        coordinate_scope_table=plan.coordinate_scope_table,
        geo_dependency_options_dict=plan.geo_dependency_options,
        stage_rows=stage_rows,
        context=plan.context,
        run_id=plan.run_id,
        prepare_only=plan.prepare_only,
        protected_publication=plan.protected_publication,
        has_named_preparation=plan.has_named_preparation,
        defer_publish_validation=defer_publish_validation,
    )


@dataclass(frozen=True)
class _PreCutoverOutcome:
    defer_publish_validation: bool


async def _run_pre_cutover_finalization(
    plan: _PublishGenerationPlan,
    stage_rows: int,
    previous_rows: int,
) -> _PreCutoverOutcome:
    active_db = unified_override("db", db)
    publish_guard.require_safe_publish_target(
        db_schema=plan.db_schema,
        live_schema=plan.live_schema,
        context=plan.context,
        prepare_only=plan.prepare_only,
    )
    unified_override("_validate_publish_row_count", validate_publish_row_count)(
        stage_rows=stage_rows,
        previous_rows=previous_rows,
        test_mode=bool(plan.context.get("test_mode")),
        min_rows_required=unified_override("DEFAULT_MIN_ROWS", DEFAULT_MIN_ROWS),
    )
    plan.context.update(finalizing_phase_progress=True, control_run_id=plan.run_id)
    defer_publish_validation = (
        not plan.prepare_only
        and plan.serving_only_refresh
        and not plan.partial_support_patch
        and not plan.is_partial_pd_refresh
        and unified_override("_should_defer_publish_validation", should_defer_publish_validation)()
    )
    finalization_plan = _build_pre_cutover_plan(plan, stage_rows, defer_publish_validation)
    has_bound_session = (
        getattr(active_db, "_transaction_binding", lambda: None)() is not None
        or getattr(active_db, "_reader_binding", lambda: None)() is not None
    )
    if has_bound_session:
        if (floor := unified_override("free_space_floor", free_space_floor)("entity-address-unified")) is not None:
            await unified_override("_require_free_space", _require_free_space)(*floor)
        await pre_cutover.finalize_stage_before_cutover(unified_module(), finalization_plan)
    else:
        await unified_override("run_above_free_space_floor", run_above_free_space_floor)(
            "entity-address-unified",
            lambda: pre_cutover.finalize_stage_before_cutover(unified_module(), finalization_plan),
        )
    return _PreCutoverOutcome(defer_publish_validation=defer_publish_validation)


async def _verify_publish_preconditions(plan: _PublishGenerationPlan) -> None:
    has_table_fn = unified_override("_has_table", has_table)
    alias_gen_fn = unified_attr("_address_alias_generation")
    if plan.partial_support_patch and (
        not plan.affected_group_table or not await has_table_fn(plan.db_schema, plan.affected_group_table)
    ):
        raise RuntimeError(
            "entity-address-unified support patch publish requires "
            "the affected group table to remain available through shutdown."
        )
    from process.provider_directory_generic_source_artifacts import assert_address_source_current

    await assert_address_source_current(unified_module(), plan.db_schema, plan.context)
    current_alias_generation = await alias_gen_fn(plan.db_schema)
    if current_alias_generation != int(plan.context.get("address_alias_generation") or 0):
        raise RuntimeError("address alias generation changed during entity-address-unified build")
    if plan.context.get("canonical_v9_verified") is False:
        raise RuntimeError("entity-address-unified publication requires chunked V9 canonical verification")


async def _execute_publish_handoff(
    plan: _PublishGenerationPlan,
    stage_rows: int,
    native_publication: Any,
) -> tuple[bool, Any]:
    cand_prep = unified_override("candidate_preparation", candidate_preparation)
    publish_staged_fn = unified_override("_publish_staged_entity_address_tables", publish_staged_address_tables)
    drop_artifacts_fn = unified_override("_drop_stage_artifacts", drop_stage_artifacts)

    async with cand_prep.snapshot_publication_progress(plan.context, plan.run_id):
        if plan.prepare_only:
            scratch_cleanup.disarm_stage_and_support(plan.context, "prepare_only_handoff")
            prepared = await cand_prep.prepare_finalized_generation(
                plan.db_schema,
                plan.stage_cls,
                plan.support_stage_class_map,
                context=plan.context,
            )
            return True, prepared
        if plan.protected_publication:
            scratch_cleanup.disarm_stage_and_support(plan.context, "protected_publication_handoff")
            handed_off = await native_publication.handoff_entity_address_generation(
                plan.ctx,
                schema_name=plan.db_schema,
                import_date=plan.import_date,
                dependency_bindings=plan.geo_dependency_options.get("dependency_bindings"),
                row_count=stage_rows,
            )
            return True, handed_off
        await publish_staged_fn(
            plan.db_schema,
            plan.stage_cls,
            plan.support_stage_class_map,
            partial_support_patch=plan.partial_support_patch,
            affected_group_table=plan.affected_group_table,
            context=plan.context,
        )
    if plan.partial_support_patch:
        await drop_artifacts_fn(
            plan.db_schema,
            plan.stage_cls,
            plan.support_stage_class_map,
            extra_tables=[plan.affected_group_table, plan.affected_live_location_table],
        )
    return False, None


def _plan_post_publish_indexes(plan: _PublishGenerationPlan, published_rows: int) -> None:
    profile_fn = unified_override("_post_publish_index_profile", post_publish_index_profile)
    concurrently_fn = unified_override(
        "_should_build_post_publish_concurrently", should_build_post_publish_concurrently
    )
    plan_fn = unified_override("_post_publish_index_plan", post_publish_index_plan)
    context = plan.context
    started_at = context.get("start")
    if isinstance(started_at, datetime.datetime):
        now_utc = datetime.datetime.now(datetime.UTC)
        now_comparable = now_utc if started_at.tzinfo is not None else now_utc.replace(tzinfo=None)
        context["published_elapsed_seconds"] = round((now_comparable - started_at).total_seconds(), 3)
    post_publish_profile = "none" if plan.is_partial_pd_refresh else profile_fn()
    should_build_concurrently = concurrently_fn()
    context["post_publish_index_profile"] = post_publish_profile
    context["post_publish_index_concurrently"] = should_build_concurrently
    context["post_publish_index_completed"] = int(context.get("post_publish_index_completed") or 0)
    context["post_publish_index_total"] = int(context.get("post_publish_index_total") or 0)
    context["post_publish_skipped_indexes"] = list(context.get("post_publish_skipped_indexes") or [])
    if post_publish_profile != "none":
        planned_statements, skipped_indexes = plan_fn(
            plan.db_schema,
            post_publish_profile,
            build_concurrently=should_build_concurrently,
        )
        context["post_publish_index_total"] = len(planned_statements)
        context["post_publish_index_completed"] = 0
        context["post_publish_skipped_indexes"] = skipped_indexes
        context["post_publish_index_pending"] = bool(planned_statements)
    else:
        context["post_publish_index_pending"] = False
        context["post_publish_index_total"] = 0
        context["post_publish_index_completed"] = 0
    unified_logger().info("EntityAddressUnified publish complete: rows=%d", published_rows)


def _published_metrics(plan: _PublishGenerationPlan, published_rows: int) -> dict[str, Any]:
    """Return the stable control-run metrics emitted after stage publication."""
    context = plan.context
    recovery = unified_override("serving_recovery", serving_recovery)
    return {
        "rows": published_rows,
        **recovery.reported_metrics(context),
        "refresh_mode": context.get("refresh_mode") or ENTITY_ADDRESS_REFRESH_MODE_FULL,
        "partial_patched_rows": int(context.get("partial_patched_rows") or 0),
        "partial_provider_directory_affected_groups": int(
            context.get("partial_provider_directory_affected_groups") or 0
        ),
        "partial_provider_directory_patched_rows": int(context.get("partial_provider_directory_patched_rows") or 0),
        "partial_provider_directory_replacement_publish": bool(
            context.get("partial_provider_directory_replacement_publish")
        ),
        "partial_provider_directory_unaffected_live_rows_copied": int(
            context.get("partial_provider_directory_unaffected_live_rows_copied") or 0
        ),
        "partial_provider_directory_affected_stage_rows_copied": int(
            context.get("partial_provider_directory_affected_stage_rows_copied") or 0
        ),
        "partial_provider_directory_affected_live_locations": int(
            context.get("partial_provider_directory_affected_live_locations") or 0
        ),
        "partial_provider_directory_scope": context.get("partial_provider_directory_scope"),
        "partial_provider_directory_run_id": context.get("partial_provider_directory_run_id"),
        "partial_provider_directory_dataset_id": context.get("partial_provider_directory_dataset_id"),
        "partial_provider_directory_source_count": int(context.get("partial_provider_directory_source_count") or 0),
        "partial_provider_directory_publications": context.get("partial_provider_directory_publications") or [],
        "partial_provider_directory_scope_sources": context.get("partial_provider_directory_scope_sources") or [],
        "npi_rows": int(context.get("npi_rows") or 0),
        "inferred_rows": int(context.get("inferred_rows") or 0),
        "multi_source_rows": int(context.get("multi_source_rows") or 0),
        "support_counts": context.get("support_counts") or {},
        "serving_only_refresh": plan.serving_only_refresh,
        "support_stage_skipped": bool(context.get("support_stage_skipped")),
        **archive_fill.publish_metrics(context),
        "same_provider_address_backfill_rows": int(context.get("same_provider_address_backfill_rows") or 0),
        "invalid_coordinate_clear_rows": int(context.get("invalid_coordinate_clear_rows") or 0),
        "geo_assurance_projected_rows": int(context.get("geo_assurance_projected_rows") or 0),
        "geo_assurance_changed_rows": int(context.get("geo_assurance_changed_rows") or 0),
        "invalid_geo_assurance_rows": int(context.get("invalid_geo_assurance_rows") or 0),
        **unified_override("_runtime_config_metrics", runtime_config_metrics)(context),
        "publish_validation": context.get("publish_validation") or {},
        "phase_timings": context.get("phase_timings") or {},
        "skipped_stage_indexes": context.get("skipped_stage_indexes") or [],
    }


def _rows_complete_progress(published_rows: int, message: str, phase: str) -> dict[str, Any]:
    return {
        "unit": "rows",
        "done": published_rows,
        "total": published_rows,
        "pct": 100,
        "message": message,
        "phase": phase,
    }


async def _mark_deferred_validation_failed(
    plan: _PublishGenerationPlan,
    published_rows: int,
    exc: Exception,
) -> None:
    plan.context["publish_validation"] = {"deferred": True, "status": "failed", "error": str(exc)}
    await unified_override("mark_control_run", mark_control_run)(
        plan.run_id,
        status="failed",
        phase_detail="entity-address-unified post-publish validation failed",
        progress_message="post-publish validation failed",
        error={"code": "post_publish_validation_failed", "message": str(exc)},
        progress=_rows_complete_progress(
            published_rows,
            "post-publish validation failed",
            "entity-address-unified post-publish validation failed",
        ),
        metrics=_published_metrics(plan, published_rows),
    )


async def _run_deferred_publish_validation(plan: _PublishGenerationPlan, published_rows: int) -> None:
    """Run post-publish validation after serving-only cutover and emit control-run updates."""
    mark_run = unified_override("mark_control_run", mark_control_run)
    run_validation_fn = unified_override("_run_publish_validation", run_publish_validation)
    context = plan.context
    await mark_run(
        plan.run_id,
        status="running",
        phase_detail="entity-address-unified published; post-publish validation pending",
        progress_message="published; validating",
        progress={
            "unit": "operations",
            "done": 0,
            "total": 1,
            "basis": "phase",
            "phase_pct": 0,
            "message": "published; validating",
            "phase": "entity-address-unified post-publish validation",
        },
        metrics=_published_metrics(plan, published_rows),
    )
    try:
        validation_summary = await run_validation_fn(
            plan.db_schema,
            EntityAddressUnified.__main_table__,
            {},
            context,
            plan.run_id,
            phase="entity-address-unified post-publish validation",
        )
        validation_summary["deferred"] = True
        validation_summary["status"] = "complete"
        context["publish_validation"] = validation_summary
    except Exception as exc:
        await _mark_deferred_validation_failed(plan, published_rows, exc)
        raise
    await mark_run(
        plan.run_id,
        status="succeeded",
        phase_detail="entity-address-unified post-publish validation complete",
        progress_message="post-publish validation complete",
        progress=_rows_complete_progress(
            published_rows,
            "post-publish validation complete",
            "entity-address-unified post-publish validation complete",
        ),
        metrics=_published_metrics(plan, published_rows),
        committed_context=context,
    )
    context["preserve_control_run_finished_at"] = True


async def _record_publish_completion(
    plan: _PublishGenerationPlan,
    published_rows: int,
    *,
    defer_publish_validation: bool,
) -> None:
    if defer_publish_validation:
        await _run_deferred_publish_validation(plan, published_rows)
        return
    mark_run = unified_override("mark_control_run", mark_control_run)
    await mark_run(
        plan.run_id,
        status="succeeded",
        phase_detail="entity-address-unified published",
        progress_message="succeeded",
        progress=_rows_complete_progress(published_rows, "succeeded", "entity-address-unified published"),
        metrics=_published_metrics(plan, published_rows),
        committed_context=plan.context,
    )
    plan.context["preserve_control_run_finished_at"] = True


async def _run_post_publish_warmup(plan: _PublishGenerationPlan, published_rows: int) -> None:
    context = plan.context
    if context["post_publish_index_profile"] == "none":
        return
    create_indexes_fn = unified_override("_create_post_publish_indexes", create_post_publish_indexes)
    mark_run = unified_override("mark_control_run", mark_control_run)
    try:
        await create_indexes_fn(plan.db_schema, context=context)
        unified_logger().info(
            "EntityAddressUnified post-publish index warmup complete: profile=%s",
            context["post_publish_index_profile"],
        )
    except Exception as exc:  # pragma: no cover - defensive; publish already succeeded
        context["post_publish_index_error"] = str(exc)
        unified_logger().exception("EntityAddressUnified post-publish index warmup failed: %s", exc)
    warmup_failed = bool(context.get("post_publish_index_error"))
    warmup_phase = "entity-address-unified post-publish " + (
        "index warmup failed" if warmup_failed else "indexes warmed"
    )
    warmup_message = "published; post-publish index warmup failed" if warmup_failed else "post-publish indexes warmed"
    await mark_run(
        plan.run_id,
        status="succeeded",
        phase_detail=warmup_phase,
        progress_message=warmup_message,
        progress=_rows_complete_progress(published_rows, warmup_message, warmup_phase),
        metrics=_published_metrics(plan, published_rows),
        preserve_finished_at=True,
        committed_context=context if context.get("control_run_terminal_committed") else None,
    )


async def _complete_published_generation(
    plan: _PublishGenerationPlan,
    published_rows: int,
    *,
    defer_publish_validation: bool,
    defer_serving_refresh: bool,
) -> None:
    _plan_post_publish_indexes(plan, published_rows)
    await _record_publish_completion(plan, published_rows, defer_publish_validation=defer_publish_validation)
    await _run_post_publish_warmup(plan, published_rows)
    if not defer_serving_refresh:
        geo_search = unified_override("provider_geo_search", provider_geo_search)
        await geo_search.refresh_after_publication("address", test_mode=bool(plan.context.get("test_mode")))
        unified_override("print_time_info", print_time_info)(plan.context.get("start"))


@scratch_cleanup.publish_scope
async def publish_entity_address_unified_generation(
    ctx: dict[str, Any],
    *,
    prepare_only: bool = False,
    dependency_bindings: Any = None,
    _defer_serving_refresh: bool = False,
) -> Any:
    """Finalize, validate, and publish one entity-address-unified import."""
    if prepare_only and unified_override("candidate_preparation", candidate_preparation).current() is None:
        raise RuntimeError("entity-address preparation requires internal desired inputs")
    import_date = scratch_cleanup.effective_import_date(ctx)
    context = ctx.get("context") or {}
    run_id = str(context.get("control_run_id") or ctx.get("control_run_id") or "").strip()
    from process import entity_address_native_publication as native_publication

    protected_publication = not prepare_only and native_publication.controlled_publication_enabled(ctx)
    if not context.get("run"):
        unified_logger().info("No EntityAddressUnified jobs ran; skipping shutdown.")
        return None
    await unified_override("ensure_database", ensure_database)(bool(context.get("test_mode")))
    live_schema = os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"
    db_schema = _validate_schema_name(context.get("target_schema") or live_schema)
    handled, selected_output, geo_dependency_options = await _resolve_dependency_options(
        ctx,
        context,
        db_schema,
        dependency_bindings,
        prepare_only=prepare_only,
        protected_publication=protected_publication,
    )
    if handled:
        return selected_output
    plan = await _build_generation_plan(
        ctx,
        context,
        import_date=import_date,
        run_id=run_id,
        schemas=(live_schema, db_schema),
        geo_dependency_options=geo_dependency_options,
        flags=(prepare_only, protected_publication),
    )
    stage_rows, previous_rows = await _resolve_stage_and_live_counts(plan)
    if not bool(context.get("publish_requested", True)):
        await _handle_skipped_publish(plan, stage_rows)
        return None
    outcome = await _run_pre_cutover_finalization(plan, stage_rows, previous_rows)
    await _verify_publish_preconditions(plan)
    handed_off, handoff_output = await _execute_publish_handoff(plan, stage_rows, native_publication)
    if handed_off:
        return handoff_output
    await _complete_published_generation(
        plan,
        stage_rows,
        defer_publish_validation=outcome.defer_publish_validation,
        defer_serving_refresh=_defer_serving_refresh,
    )
    return None

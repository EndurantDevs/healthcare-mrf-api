# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Free-space-guarded pre-cutover coordinate, geo-assurance, compaction, and index phases."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class PreCutoverFinalizationPlan:
    """Inputs for free-space-guarded pre-cutover coordinate, geo, compaction, index, and validation work."""

    db_schema: str
    stage_cls: Any
    support_stage_class_map: dict[type, type]
    coordinate_scope_table: str
    geo_dependency_options_dict: dict[str, Any]
    stage_rows: int
    context: dict
    run_id: str
    prepare_only: bool
    protected_publication: bool
    has_named_preparation: bool
    defer_publish_validation: bool


async def _run_archive_coordinate_passes(
    native: Any,
    plan: PreCutoverFinalizationPlan,
    post_build_exec: Any,
) -> None:
    """Backfill direct and exact legacy archive coordinates before sibling backfill."""
    db_schema, stage_table = plan.db_schema, plan.stage_cls.__tablename__
    scope_table, context, run_id = plan.coordinate_scope_table, plan.context, plan.run_id
    if not await native._has_table(db_schema, "address_archive_v2"):
        context["archive_coordinate_backfill_rows"] = context["archive_coordinate_same_key_backfill_rows"] = 0
        context["archive_coordinate_inherited_rows"] = context["archive_coordinate_ambiguous_rows"] = 0
        return
    archive_rows = await native._run_sql_phase(
        native._backfill_archive_coordinates_sql(db_schema, stage_table, coordinate_scope_table=scope_table or None),
        context=context,
        run_id=run_id,
        phase="entity-address-unified backfilling archive coordinates",
        unit="rows",
        done=0,
        total=1,
        pct=96,
        message="backfilling missing coordinates from address archive",
        emit_start=True,
        emit_done=True,
        execute=post_build_exec.archive_backfill,
    )
    context["archive_coordinate_same_key_backfill_rows"] = int(archive_rows or 0)
    inheritance_started = time.monotonic()
    inheritance_metrics = await native._inherit_archive_coordinates(
        db_schema,
        stage_table,
        coordinate_scope_table=scope_table or None,
        execute=post_build_exec.inherit_archive,
    )
    native._record_phase_timing(
        context,
        "entity-address-unified inheriting exact legacy archive coordinates",
        time.monotonic() - inheritance_started,
        inheritance_metrics["inherited_rows"],
    )
    context["archive_coordinate_inherited_rows"] = inheritance_metrics["inherited_rows"]
    context["archive_coordinate_ambiguous_rows"] = inheritance_metrics["ambiguous_rows"]
    context["archive_coordinate_backfill_rows"] = (
        context["archive_coordinate_same_key_backfill_rows"] + context["archive_coordinate_inherited_rows"]
    )
    native.logger.info(
        "EntityAddressUnified exact legacy coordinate inheritance: inherited=%d ambiguous=%d",
        context["archive_coordinate_inherited_rows"],
        context["archive_coordinate_ambiguous_rows"],
    )


async def _backfill_cross_entity_providers(native: Any, plan: PreCutoverFinalizationPlan) -> None:
    """Backfill only cross-entity same-provider groups after Rust has already finalized NPI rows."""
    db_schema, stage_table = plan.db_schema, plan.stage_cls.__tablename__
    same_provider_rows = await native._run_sql_phase(
        native._backfill_same_provider_address_fields_sql(db_schema, stage_table, coordinate_scope_table=None),
        context=plan.context,
        run_id=plan.run_id,
        phase="entity-address-unified backfilling same-provider address fields",
        unit="rows",
        done=0,
        total=1,
        pct=96,
        message="backfilling cross-entity contact and coordinates across same-provider addresses",
        emit_start=True,
        emit_done=True,
        execute=lambda statement: native.post_stage_fast.run_same_provider_backfill_fast(
            native, db_schema, stage_table, statement, cross_entity_only=True
        ),
    )
    plan.context["same_provider_address_backfill_rows"] = int(
        plan.context.get("same_provider_address_backfill_rows") or 0
    ) + int(same_provider_rows or 0)


async def run_post_build_coordinate_passes(native: Any, plan: PreCutoverFinalizationPlan) -> None:
    """Backfill archive and sibling coordinates and clear invalid points before geo classification."""
    db_schema, stage_table = plan.db_schema, plan.stage_cls.__tablename__
    scope_table, context, run_id = plan.coordinate_scope_table, plan.context, plan.run_id
    is_rust_finalized = bool(context.get("rust_unified_coordinates_finalized")) and not scope_table
    if is_rust_finalized:
        if context.get("rust_unified_needs_cross_entity_same_provider"):
            await _backfill_cross_entity_providers(native, plan)
        return
    async with native.post_stage_fast.post_build_coordinate_scope(
        native,
        db_schema,
        stage_table,
        coordinate_scope_table=scope_table,
    ) as post_build_exec:
        await _run_archive_coordinate_passes(native, plan, post_build_exec)
        same_provider_rows = await native._run_sql_phase(
            native._backfill_same_provider_address_fields_sql(
                db_schema, stage_table, coordinate_scope_table=scope_table or None
            ),
            context=context,
            run_id=run_id,
            phase="entity-address-unified backfilling same-provider address fields",
            unit="rows",
            done=0,
            total=1,
            pct=96,
            message="backfilling missing contact and coordinates across same-provider addresses",
            emit_start=True,
            emit_done=True,
            execute=post_build_exec.same_provider_backfill,
        )
        context["same_provider_address_backfill_rows"] = int(same_provider_rows or 0)
        invalid_coord_rows = await native._run_sql_phase(
            native._clear_invalid_coordinates_sql(db_schema, stage_table, coordinate_scope_table=scope_table or None),
            context=context,
            run_id=run_id,
            phase="entity-address-unified clearing invalid coordinates",
            unit="rows",
            done=0,
            total=1,
            pct=97,
            message="clearing invalid staged coordinates",
            emit_start=True,
            emit_done=True,
            execute=post_build_exec.clear_invalid,
        )
        context["invalid_coordinate_clear_rows"] = int(invalid_coord_rows or 0)


async def run_geo_compaction_phase(native: Any, plan: PreCutoverFinalizationPlan) -> None:
    """Make finalized geo assurance durable without full-heap rewrites on direct-logged partial stages."""
    db_schema, stage_table = plan.db_schema, plan.stage_cls.__tablename__
    context, run_id, stage_rows = plan.context, plan.run_id, plan.stage_rows
    await native._emit_phase_progress(
        run_id,
        "entity-address-unified durability",
        unit="operations",
        done=0,
        total=1,
        message="making finalized geo assurance durable",
    )
    compaction_started = time.monotonic()
    # Rewriting the whole heap pays off only when the projection replaced a large part of it.
    if context.pop("geo_assurance_direct_logged", False):
        await native._ensure_promoted_stage_logged(db_schema, stage_table)
        context["geo_assurance_compaction"] = "direct_logged"
    elif context.get("partial_replacement_logged"):
        context["geo_assurance_compaction"] = await native._compact_geo_assurance_stage(
            db_schema,
            stage_table,
            mostly_unchanged=True,
            allow_vacuum_full=False,
            require_logged=True,
        )
    else:
        context["geo_assurance_compaction"] = await native._compact_geo_assurance_stage(
            db_schema,
            stage_table,
            mostly_unchanged=context.get("geo_assurance_changed_rows", stage_rows) * 10 < stage_rows,
        )
    native._record_phase_timing(
        context,
        "entity-address-unified compacting geo assurance",
        time.monotonic() - compaction_started,
        stage_rows,
    )
    await native._emit_phase_progress(
        run_id,
        "entity-address-unified durability",
        unit="operations",
        done=1,
        total=1,
        message=f"durability complete: {context['geo_assurance_compaction']}",
    )


async def finalize_stage_before_cutover(native: Any, plan: PreCutoverFinalizationPlan) -> None:
    """Run all storage-heavy pre-cutover passes under the free-space floor before cutover."""
    db_schema, stage_cls, context, run_id = plan.db_schema, plan.stage_cls, plan.context, plan.run_id
    await run_post_build_coordinate_passes(native, plan)
    context["geo_assurance_stage_index_drop_attempts"] = await native._drop_stage_secondary_indexes(
        stage_cls, db_schema
    )
    context["stage_indexes_prepared"] = False
    context["geo_assurance_projected_rows"] = await native._materialize_geo_assurance(
        db_schema,
        stage_cls.__tablename__,
        force=bool(context.get("stage_reused")),
        context=context,
        run_id=run_id,
        stage_rows=plan.stage_rows,
        **plan.geo_dependency_options_dict,
        **({"record_candidate": False} if plan.protected_publication or plan.has_named_preparation else {}),
    )
    await run_geo_compaction_phase(native, plan)
    await native._create_stage_indexes(stage_cls, db_schema, context=context)
    context["stage_indexes_prepared"] = True
    if plan.coordinate_scope_table:
        await native.preparation_admission.drop_stage(
            db_schema,
            plan.coordinate_scope_table,
            context=context,
            run_id=run_id,
            phase="entity-address-unified dropping Provider Directory post-build scope",
            unit="tables",
            done=1,
            total=1,
            pct=97,
            message="dropping Provider Directory post-build scope",
            emit_done=True,
        )
    context["publish_validation_deferred"] = plan.defer_publish_validation
    if plan.defer_publish_validation or plan.protected_publication:
        context["publish_validation"] = {
            "deferred": True,
            "status": "pending",
        }
    else:
        if plan.prepare_only:
            await native.candidate_preparation.freeze_ordinary_prepared_stages(
                db_schema, stage_cls, plan.support_stage_class_map
            )
        context["publish_validation"] = await native._run_publish_validation(
            db_schema,
            stage_cls.__tablename__,
            plan.support_stage_class_map,
            context,
            run_id,
        )

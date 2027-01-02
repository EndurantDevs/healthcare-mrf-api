# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source discovery, partial affected-group staging, support-stage prep, and chunked-load guards."""

from __future__ import annotations

from db.models import EntityAddressUnified
from db.models import db as default_db
from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_partial_projection as partial_projection
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_publish_validation as _publish_guard
from process import entity_address_source_sharding as source_sharding
from process import provider_directory_named_edition as named_source_editions
from process.addresses.compat import unified_logger, unified_module, unified_override
from process.addresses.constants import DEFAULT_BUILD_NETWORK_BRIDGE, DEFAULT_SOURCE_TABLE_SHARDS
from process.addresses.normalization.sql_exprs import is_address_canon_available
from process.addresses.pipeline.provider_directory_partial import (
    current_provider_directory_source_selects,
    index_partial_affected_groups_sql,
    partial_affected_group_table,
    partial_replacement_source_selects,
    prepare_partial_affected_groups_sql,
)
from process.addresses.pipeline.provider_directory_scope import source_selects
from process.addresses.pipeline.state import PipelineRunState
from process.addresses.publish.schema_ops import has_table
from process.addresses.runtime import SqlPhaseProgress, env_int, invoke_sql_phase, is_env_enabled
from process.addresses.staging.support_indexes import prepare_support_stage_tables, support_stage_classes
from process.ext import address_alias_sql
from process.live_progress import enqueue_live_progress as default_enqueue_live_progress


async def _run_source_prep_step(
    state: PipelineRunState,
    statement: str,
    phase: str,
    unit: str,
    message: str,
) -> None:
    await invoke_sql_phase(
        statement,
        context=state.context,
        phase=phase,
        progress=SqlPhaseProgress(
            run_id=state.run_id,
            unit=unit,
            done=0,
            total=1,
            message=message,
            emit_start=True,
            emit_done=True,
        ),
    )


async def _prepare_partial_affected_groups(
    state: PipelineRunState,
    base_source_selects: list[str],
) -> list[str]:
    if not await unified_override("_has_table", has_table)(state.db_schema, EntityAddressUnified.__main_table__):
        raise RuntimeError(
            "entity-address-unified provider-directory-partial refresh requested, but the live "
            "entity_address_unified table does not exist; run refresh_mode=full first."
        )
    native_mod = unified_module()
    current_selects_fn = unified_override(
        "_current_provider_directory_source_selects", current_provider_directory_source_selects
    )
    with named_source_editions.address_editions(state.editions):
        await address_batches.prepare_partial(
            native_mod,
            state.db_schema,
            state.stage_table,
            state.available_relation_map,
            source_ids=state.provider_directory_source_ids,
            run_id=state.provider_directory_run_id,
        )
        scoped_selects = current_selects_fn(
            state.db_schema,
            state.available_relation_map,
            base_source_selects,
            source_ids=state.provider_directory_source_ids,
            run_id=state.provider_directory_run_id,
            test_limit_per_source=state.test_limit_per_source,
            has_compatibility_data=state.has_compatibility_data,
            partial_refresh=True,
        )
    affected_group_table = partial_affected_group_table(state.stage_table)
    state.affected_group_table = affected_group_table
    state.context["partial_provider_directory_affected_group_table"] = affected_group_table
    state.context["partial_affected_group_table"] = affected_group_table
    await _build_affected_group_table(state, affected_group_table, scoped_selects)
    return await _build_partial_replacement_selects(state, base_source_selects, affected_group_table)


async def _build_partial_replacement_selects(
    state: PipelineRunState,
    base_source_selects: list[str],
    affected_group_table: str,
) -> list[str]:
    replacement_selects_fn = unified_override(
        "_provider_directory_partial_replacement_source_selects", partial_replacement_source_selects
    )
    with named_source_editions.address_editions(state.editions):
        await partial_projection.prepare_load(
            unified_module(), state.db_schema, state.available_relation_map, affected_group_table
        )
        replacement_selects = replacement_selects_fn(
            state.db_schema,
            state.available_relation_map,
            base_source_selects,
            affected_group_table=affected_group_table,
            test_limit_per_source=state.test_limit_per_source,
            has_compatibility_data=state.has_compatibility_data,
        )
    if not replacement_selects:
        raise RuntimeError(
            "entity-address-unified provider-directory-partial refresh requires "
            "available Provider Directory source tables."
        )
    state.context["partial_provider_directory_source_selects"] = len(replacement_selects)
    state.context["partial_provider_directory_replacement_publish"] = True
    state.context["partial_provider_directory_main_patch_publish"] = False
    state.context["partial_main_patch_publish"] = False
    return replacement_selects


async def _build_affected_group_table(
    state: PipelineRunState,
    affected_group_table: str,
    scoped_selects: list[str],
) -> None:
    prepare_groups_fn = unified_override("_prepare_partial_affected_groups_sql", prepare_partial_affected_groups_sql)
    index_groups_fn = unified_override("_index_partial_affected_groups_sql", index_partial_affected_groups_sql)
    with named_source_editions.address_editions(state.editions):
        affected_groups_sql = prepare_groups_fn(
            state.db_schema,
            affected_group_table,
            scoped_selects,
            source_ids=state.provider_directory_source_ids,
        )
    await preparation_admission.create_stage_sql(
        state.db_schema,
        affected_group_table,
        affected_groups_sql,
        context=state.context,
        run_id=state.run_id,
        phase="entity-address-unified preparing affected Provider Directory groups",
        unit="tables",
        done=0,
        total=1,
        message="preparing affected Provider Directory evidence groups",
        emit_start=True,
        emit_done=True,
    )
    await _run_source_prep_step(
        state,
        index_groups_fn(state.db_schema, affected_group_table),
        "entity-address-unified indexing affected Provider Directory groups",
        "indexes",
        "indexing affected Provider Directory evidence groups",
    )
    await _run_source_prep_step(
        state,
        f"ANALYZE {state.db_schema}.{affected_group_table};",
        "entity-address-unified analyzing affected Provider Directory groups",
        "tables",
        "analyzing affected Provider Directory evidence groups",
    )
    database = unified_override("db", default_db)
    affected_group_rows = int(
        await preparation_admission.read_scalar(
            database, f"SELECT COUNT(*) FROM {state.db_schema}.{affected_group_table};"
        )
        or 0
    )
    state.context["partial_provider_directory_affected_groups"] = affected_group_rows


def _warn_if_canon_unavailable(state: PipelineRunState) -> None:
    if state.is_address_canon_available:
        return
    message = (
        "canonical address SQL functions are not available; "
        "entity_address_unified will stage with NULL address_key values and block publication"
    )
    if state.run_id:
        unified_override("enqueue_live_progress", default_enqueue_live_progress)(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="warning",
            phase="entity-address-unified canonical unavailable",
            unit="address_key",
            done=0,
            total=1,
            pct=0,
            message=message,
        )
    unified_logger().warning(
        "Canonical address SQL functions are not available in schema %s; "
        "entity_address_unified will stage with NULL address_key values and block publication.",
        state.db_schema,
    )


async def _prepare_support_and_load_mode(state: PipelineRunState) -> None:
    if state.serving_only_refresh:
        state.support_stage_class_map = {}
        state.ctx["context"]["support_stage_prepared"] = False
        state.ctx["context"]["support_stage_indexes_prepared"] = True
    elif not state.ctx["context"].get("support_stage_prepared"):
        prepare_support_fn = unified_override("_prepare_support_stage_tables", prepare_support_stage_tables)
        state.support_stage_class_map = await prepare_support_fn(state.db_schema, state.import_date)
        state.ctx["context"]["support_stage_prepared"] = True
        state.ctx["context"]["support_stage_indexes_prepared"] = False
    else:
        support_classes_fn = unified_override("_support_stage_classes", support_stage_classes)
        state.support_stage_class_map = _publish_guard.support_stage_classes_for_schema(
            support_classes_fn, EntityAddressUnified, state.import_date, state.db_schema
        )
    is_env_enabled_fn = unified_override("_is_env_enabled", is_env_enabled)
    default_network_bridge = unified_override("DEFAULT_BUILD_NETWORK_BRIDGE", DEFAULT_BUILD_NETWORK_BRIDGE)
    state.should_build_network_bridge = is_env_enabled_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_NETWORK_BRIDGE",
        default_network_bridge,
    )
    state.context["build_network_bridge"] = state.should_build_network_bridge
    state.context.setdefault("partial_support_patch_publish", False)
    state.context.setdefault("partial_main_patch_publish", False)
    if state.run_id:
        unified_override("enqueue_live_progress", default_enqueue_live_progress)(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified sources discovered",
            unit="sources",
            done=0,
            total=len(state.source_selects),
            message=f"{len(state.source_selects)} sources discovered",
        )
    should_use_chunked_load = is_env_enabled_fn("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CHUNKED_LOAD", True)
    state.should_use_chunked_load = should_use_chunked_load
    state.context["canonical_v9_verified"] = bool(should_use_chunked_load and state.is_address_canon_available)
    if not should_use_chunked_load:
        database = unified_override("db", default_db)
        active_alias_count = int(
            await preparation_admission.read_scalar(
                database,
                f"""
                SELECT count(*)
                FROM {state.db_schema}.{address_alias_sql.ADDRESS_ALIAS_TABLE}
                WHERE revoked_at IS NULL;
                """,
            )
            or 0
        )
        if active_alias_count:
            raise RuntimeError("active address aliases require chunked entity-address-unified enrichment")
    if state.partial_source_refresh and not should_use_chunked_load:
        raise RuntimeError(
            f"entity-address-unified {state.refresh_mode} refresh requires "
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_CHUNKED_LOAD=true."
        )


async def prepare_pipeline_sources(state: PipelineRunState) -> None:
    """Resolve source SELECT queries, prepare support stages, and verify chunked-load guards."""
    state.is_address_canon_available = await unified_override(
        "_is_address_canon_available", is_address_canon_available
    )(state.db_schema)
    base_selects = unified_override("_source_selects", source_selects)(
        state.db_schema,
        state.available_relation_map,
        test_limit_per_source=state.test_limit_per_source,
        is_address_canon_available=state.is_address_canon_available,
    )
    selection_options = candidate_preparation.OverlaySourceSelectionOptions(
        editions=state.editions,
        directory=state.directory,
        test_limit_per_source=state.test_limit_per_source,
        has_compatibility_data=state.has_compatibility_data,
        is_partial=state.is_partial_provider_directory_refresh,
    )
    selected_queries = await candidate_preparation.select_and_fence_provider_directory_sources(
        state.db_schema, state.available_relation_map, base_selects, state.context, selection_options
    )
    if state.is_partial_provider_directory_refresh:
        selected_queries = await _prepare_partial_affected_groups(state, base_selects)
    env_int_fn = unified_override("_env_int", env_int)
    default_shards = unified_override("DEFAULT_SOURCE_TABLE_SHARDS", DEFAULT_SOURCE_TABLE_SHARDS)
    source_table_shards = env_int_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SOURCE_TABLE_SHARDS",
        default_shards,
        minimum=1,
    )
    state.context["source_table_shards"] = source_table_shards
    raw_overlay_scope = state.context.get("provider_directory_overlay_scope")
    active_scope = candidate_preparation._deserialize_overlay_scope(raw_overlay_scope) if raw_overlay_scope else None
    with candidate_preparation.bind_active_overlay_scope(active_scope):
        sharded_queries = await source_sharding.maybe_shard_source_selects(
            unified_module(),
            state.db_schema,
            selected_queries,
            state.available_relation_map,
            source_table_shards=source_table_shards,
            test_limit_per_source=state.test_limit_per_source,
            partial_source_refresh=state.partial_source_refresh,
            affected_group_table=state.affected_group_table,
        )
    state.source_selects = sharded_queries
    state.context["source_select_count"] = len(sharded_queries)
    _warn_if_canon_unavailable(state)
    if not sharded_queries:
        raise RuntimeError("No source tables are available for entity_address_unified materialization.")
    await _prepare_support_and_load_mode(state)

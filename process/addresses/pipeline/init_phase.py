# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Initialization, schema preparation, relation discovery, and Provider Directory scope phases."""

from __future__ import annotations

import importlib
import os
from typing import Any

from db.models import EntityAddressUnified
from db.models import db as default_db
from process import entity_address_aggregation_batch as aggregate_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_publish_validation as _publish_guard
from process import entity_address_scratch_cleanup as scratch_cleanup
from process import provider_directory_named_edition as named_source_editions
from process.addresses.compat import unified_module, unified_override
from process.addresses.constants import (
    ALIAS_BASE_ADDRESS_VERSION_PREFIX,
    DEFAULT_SERVING_ONLY_REFRESH,
    DEFAULT_TEST_LIMIT_PER_SOURCE,
    DEFAULT_UNLOGGED_STAGE,
    ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
)
from process.addresses.pipeline.alias_integrity import address_alias_generation
from process.addresses.pipeline.provider_directory_partial import preflight_partial_scope_index
from process.addresses.pipeline.provider_directory_scope import (
    assert_current_provider_directory_dataset,
    entity_address_refresh_mode,
    has_provider_directory_compatibility_data,
    latest_provider_directory_partial_scope,
    missing_provider_directory_fence_relations,
    provider_directory_dataset_id,
    provider_directory_partial_scope,
    provider_directory_run_id,
    provider_directory_source_ids,
    validate_provider_directory_fence,
)
from process.addresses.pipeline.state import PipelineRunState
from process.addresses.publish.schema_ops import (
    ensure_unified_live_columns,
    has_table,
    has_table_column,
    promote_approved_facility_candidates,
)
from process.addresses.runtime import (
    ensure_schema_exists,
    is_env_enabled,
    is_publish_requested,
    is_task_flag_enabled,
    provider_directory_source_batch_size,
    provider_directory_source_id_batches,
)
from process.addresses.staging.profiles import (
    disable_autovacuum_sql,
    should_aggregate_source_record_ids,
    should_keep_raw_stage,
)
from process.entity_address_dependency_bindings import (
    preflight_publication_dependencies,
    validate_schema_name,
)
from process.ext import address_alias_sql
from process.ext.utils import ensure_database as default_ensure_database
from process.ext.utils import make_class as default_make_class
from process.live_progress import enqueue_live_progress as default_enqueue_live_progress
from process.provider_directory_generic_source_artifacts import (
    address_batch_publications,
    assert_address_batch_current,
    validate_dataset_fence_scope,
)
from process.registry.factory import lazy_module_proxy

geo_projection = lazy_module_proxy("api.ptg2_geo_projection")

_BASE_REQUIRED_RELATIONS: tuple[str, ...] = (
    "npi",
    "npi_address",
    "npi_taxonomy",
    "nucc_taxonomy",
    "npi_other_identifier",
    "provider_enrollment_hospital",
    "provider_enrollment_fqhc",
    "provider_enrollment_ffs_additional_npi",
    "doctor_clinician_address",
    "cms_npd_address",
    "geo_zip_lookup",
    "provider_enrollment_ffs",
    "provider_enrollment_ffs_address",
    "facility_anchor",
    "facility_anchor_npi_override",
    "facility_anchor_npi_candidate",
    "mrf_address",
    "provider_directory_practitioner",
    "provider_directory_organization",
    "provider_directory_location",
    "provider_directory_practitioner_role",
    "provider_directory_insurance_plan",
    "provider_directory_network_catalog",
    "provider_directory_healthcare_service",
    "provider_directory_organization_affiliation",
    "provider_directory_source",
    "provider_directory_address_overlay",
    "provider_directory_endpoint_dataset",
    "provider_directory_dataset_resource",
    "provider_directory_cms_npd_resource_witness",
    "provider_directory_cms_candidate_coverage",
    "provider_directory_entity_source_binding",
    "address_archive_v2",
)


def _parse_provider_directory_options(
    task: dict[str, Any],
    context: dict[str, Any],
) -> tuple[str, bool, str | None, list[str], str | None, str | None, int]:
    refresh_mode = unified_override("_entity_address_refresh_mode", entity_address_refresh_mode)(task)
    is_partial_pd = refresh_mode == ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    partial_scope = provider_directory_partial_scope(task) if is_partial_pd else None
    pd_source_ids = provider_directory_source_ids(task) if is_partial_pd else []
    pd_run_id = provider_directory_run_id(task) if is_partial_pd else None
    pd_dataset_id = provider_directory_dataset_id(task) if is_partial_pd else None
    pd_batch_size = provider_directory_source_batch_size(task) if is_partial_pd else 0
    context["refresh_mode"] = refresh_mode
    context["partial_provider_directory_refresh"] = is_partial_pd
    context["partial_provider_directory_scope"] = partial_scope
    context["partial_provider_directory_dataset_id"] = pd_dataset_id
    unified_override("_validate_provider_directory_dataset_fence_scope", validate_dataset_fence_scope)(
        dataset_id=pd_dataset_id,
        source_ids=pd_source_ids,
        run_id=pd_run_id,
        partial_scope=partial_scope,
    )
    context["partial_provider_directory_publications"] = unified_override(
        "address_batch_publications", address_batch_publications
    )(task, pd_source_ids, pd_run_id, partial_scope)
    return refresh_mode, is_partial_pd, partial_scope, pd_source_ids, pd_run_id, pd_dataset_id, pd_batch_size


def _parse_pipeline_options(ctx: dict[str, Any], task: dict[str, Any]) -> PipelineRunState:
    context = ctx["context"]
    run_id = str(context.get("control_run_id") or ctx.get("control_run_id") or "").strip()
    if "test_mode" in task:
        context["test_mode"] = bool(task.get("test_mode"))
    test_mode = bool(context.get("test_mode", False))
    task_flag_fn = unified_override("_is_task_flag_enabled", is_task_flag_enabled)
    should_reuse_stage = task_flag_fn(task, "reuse_stage", False)
    should_reuse_raw_stage = task_flag_fn(task, "reuse_raw_stage", False)
    keep_raw_stage = unified_override("_should_keep_raw_stage", should_keep_raw_stage)(task, context)
    context.update(
        reuse_stage=should_reuse_stage,
        reuse_raw_stage=should_reuse_raw_stage,
        keep_raw_stage=keep_raw_stage,
    )
    context["publish_requested"] = unified_override("_is_publish_requested", is_publish_requested)(
        task, test_mode=test_mode
    )
    (
        refresh_mode,
        is_partial_pd,
        partial_scope,
        pd_source_ids,
        pd_run_id,
        pd_dataset_id,
        pd_batch_size,
    ) = _parse_provider_directory_options(task, context)
    aggregate_ids = unified_override("_should_aggregate_source_record_ids", should_aggregate_source_record_ids)()
    context["aggregate_source_record_ids"] = aggregate_ids
    default_serving_only = unified_override("DEFAULT_SERVING_ONLY_REFRESH", DEFAULT_SERVING_ONLY_REFRESH)
    serving_only = is_partial_pd or (
        not is_partial_pd and task_flag_fn(task, "serving_only_refresh", default_serving_only)
    )
    context["serving_only_refresh"] = serving_only
    context["support_stage_skipped"] = False
    return PipelineRunState(
        ctx=ctx,
        task=task,
        context=context,
        run_id=run_id,
        test_mode=test_mode,
        should_reuse_stage=should_reuse_stage,
        should_reuse_raw_stage=should_reuse_raw_stage,
        should_keep_raw_stage=keep_raw_stage,
        refresh_mode=refresh_mode,
        is_partial_provider_directory_refresh=is_partial_pd,
        partial_source_refresh=is_partial_pd,
        provider_directory_partial_scope=partial_scope,
        provider_directory_source_ids=pd_source_ids,
        provider_directory_run_id=pd_run_id,
        provider_directory_dataset_id=pd_dataset_id,
        provider_directory_source_batch_size=pd_batch_size,
        should_aggregate_source_record_ids=aggregate_ids,
        serving_only_refresh=serving_only,
    )


async def _prepare_stage_table(state: PipelineRunState) -> None:
    native_mod = unified_module()
    if candidate_preparation.current() is None:
        from process.entity_address_native_publication import bind_controlled_address_attempt

        bind_controlled_address_attempt(state.ctx)
        scratch_cleanup.bind_ordinary_attempt_import_date(native_mod, state.ctx, state.task)

    await unified_override("ensure_database", default_ensure_database)(state.test_mode)

    state.import_date = state.ctx["import_date"]
    live_schema = os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"
    validate_schema_fn = unified_override("_validate_schema_name", validate_schema_name)
    state.db_schema = validate_schema_fn(state.context.get("target_schema") or live_schema)
    make_class_fn = unified_override("make_class", default_make_class)
    state.stage_cls = _publish_guard.stage_model_class(
        make_class_fn, EntityAddressUnified, state.import_date, state.db_schema
    )
    state.stage_table = state.stage_cls.__tablename__
    if state.partial_source_refresh and state.should_reuse_stage:
        raise RuntimeError(f"entity-address-unified {state.refresh_mode} refresh cannot be combined with reuse_stage.")
    if state.should_reuse_stage:
        scratch_cleanup.require_reusable_stage_target(native_mod, state.db_schema, state.stage_table)

    database = unified_override("db", default_db)
    if state.context["publish_requested"] and not state.context.get("cutover_dependency_preflight"):
        await unified_override("preflight_publication_dependencies", preflight_publication_dependencies)(
            database, state.db_schema, state.ctx
        )
        state.context["cutover_dependency_preflight"] = True

    if not state.ctx["context"].get("stage_prepared"):
        await _initialize_stage_relation(state)


async def _initialize_stage_relation(state: PipelineRunState) -> None:
    await unified_override("_ensure_schema_exists", ensure_schema_exists)(state.db_schema)
    is_env_enabled_fn = unified_override("_is_env_enabled", is_env_enabled)
    default_unlogged = unified_override("DEFAULT_UNLOGGED_STAGE", DEFAULT_UNLOGGED_STAGE)
    should_use_unlogged_stage = not state.should_reuse_stage and is_env_enabled_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_STAGE",
        default_unlogged,
    )
    state.context["unlogged_stage"] = should_use_unlogged_stage
    if state.should_reuse_stage:
        has_table_fn = unified_override("_has_table", has_table)
        if not await has_table_fn(state.db_schema, state.stage_table):
            raise RuntimeError(
                f"entity-address-unified reuse_stage requested, but {state.db_schema}.{state.stage_table} does not exist"
            )
        await unified_override("_ensure_entity_address_unified_live_columns", ensure_unified_live_columns)(
            state.db_schema,
            state.stage_table,
        )
    else:
        await preparation_admission.create_stage_table(
            state.db_schema, state.stage_cls, unlogged=should_use_unlogged_stage
        )
        await preparation_admission.stage_status(disable_autovacuum_sql(state.db_schema, state.stage_table))
    state.ctx["context"]["stage_prepared"] = True
    state.ctx["context"]["stage_indexes_prepared"] = False
    state.ctx["context"]["support_stage_prepared"] = False
    state.ctx["context"]["support_stage_indexes_prepared"] = False
    state.ctx["context"]["support_stage_populated"] = False
    state.ctx["context"]["support_counts"] = {}
    state.ctx["context"]["hot_row_source_record_ids_compacted"] = False


async def _discover_available_relations(state: PipelineRunState) -> None:
    has_table_fn = unified_override("_has_table", has_table)
    required_checks = [
        *_BASE_REQUIRED_RELATIONS,
        address_alias_sql.ADDRESS_ALIAS_TABLE,
        address_alias_sql.ADDRESS_ALIAS_STATE_TABLE,
        geo_projection.GEO_ASSURANCE_STATE_TABLE,
    ]
    available_map = {table: await has_table_fn(state.db_schema, table) for table in required_checks}
    state.available_relation_map = available_map
    if not available_map.get(geo_projection.GEO_ASSURANCE_STATE_TABLE):
        raise RuntimeError("entity-address-unified requires migrated geo assurance schema")
    if not available_map.get(address_alias_sql.ADDRESS_ALIAS_TABLE) or not (
        available_map.get(address_alias_sql.ADDRESS_ALIAS_STATE_TABLE)
    ):
        raise RuntimeError("entity-address-unified requires migrated address alias schema")
    missing_geo_reference_relations = [
        f"{state.db_schema}.{table_name}"
        for table_name in (
            "npi_address",
            "mrf_address",
            "doctor_clinician_address",
            "geo_zip_lookup",
        )
        if not available_map.get(table_name)
    ]
    for relation_schema, table_name in (
        ("tiger", "zip_state"),
        ("tiger", "zcta5"),
    ):
        if not await has_table_fn(relation_schema, table_name):
            missing_geo_reference_relations.append(f"{relation_schema}.{table_name}")
    if missing_geo_reference_relations:
        raise RuntimeError(
            f"entity-address-unified requires geo assurance relations: {', '.join(missing_geo_reference_relations)}"
        )
    await _bind_alias_generation_and_columns(state)


async def _bind_alias_generation_and_columns(state: PipelineRunState) -> None:
    database = unified_override("db", default_db)
    has_table_fn = unified_override("_has_table", has_table)
    has_column_fn = unified_override("_has_table_column", has_table_column)
    alias_generation = await unified_override("_address_alias_generation", address_alias_generation)(state.db_schema)
    alias_base_address_version = f"{ALIAS_BASE_ADDRESS_VERSION_PREFIX}{alias_generation}"
    state.alias_base_address_version = alias_base_address_version
    state.context["address_alias_generation"] = alias_generation
    state.context["base_address_version"] = alias_base_address_version
    if state.should_reuse_stage:
        state.context["reused_stage_rows"] = await aggregate_batches.checked_reused_stage_rows(
            unified_module(), state.db_schema, state.stage_table, alias_base_address_version
        )
        state.context["stage_reused"] = True
        await _publish_guard.propagate_reused_bounded_stage(
            preparation_admission, database, state.db_schema, state.stage_table, state.context
        )
    if state.is_partial_provider_directory_refresh and await has_table_fn(
        state.db_schema, EntityAddressUnified.__tablename__
    ):
        version_table = EntityAddressUnified.__tablename__
        stale_versions = int(
            await preparation_admission.read_scalar(
                database,
                f"""
                SELECT count(*)
                FROM {state.db_schema}.{version_table}
                WHERE base_address_version IS DISTINCT FROM :base_address_version;
                """,
                base_address_version=alias_base_address_version,
            )
            or 0
        )
        if stale_versions:
            raise RuntimeError("address alias generation changed; a full entity-address-unified rebuild is required")
    await candidate_preparation.populate_optional_relation_columns(
        state.db_schema,
        state.available_relation_map,
        has_column_fn,
    )


async def _promote_reviewed_facility_candidates(state: PipelineRunState) -> None:
    if not (
        candidate_preparation.current() is None
        and state.available_relation_map.get("facility_anchor_npi_candidate")
        and state.available_relation_map.get("facility_anchor_npi_override")
    ):
        return
    promote_fn = unified_override(
        "_promote_approved_facility_anchor_npi_candidates", promote_approved_facility_candidates
    )
    approved_promotions = await promote_fn(state.db_schema)
    state.context["facility_anchor_npi_candidate_promotions"] = approved_promotions
    if state.run_id and approved_promotions:
        unified_override("enqueue_live_progress", default_enqueue_live_progress)(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified promoting reviewed NPI candidates",
            unit="rows",
            done=approved_promotions,
            total=approved_promotions,
            message=f"promoted {approved_promotions} approved facility-anchor NPI candidates",
        )


async def _resolve_provider_directory_scope(state: PipelineRunState) -> None:
    default_limit = unified_override("DEFAULT_TEST_LIMIT_PER_SOURCE", DEFAULT_TEST_LIMIT_PER_SOURCE)
    test_limit_per_source = _publish_guard.resolve_limit_per_source(state.task, state.test_mode, default_limit)
    state.test_limit_per_source = test_limit_per_source
    state.context["limit_per_source"] = test_limit_per_source
    state.is_bounded_run = _publish_guard.is_bounded_sample_run(state.test_mode, test_limit_per_source)
    if state.is_bounded_run and not state.should_reuse_stage:
        await _publish_guard.mark_stage_bounded(preparation_admission, state.db_schema, state.stage_table)
    missing_fence_relations = missing_provider_directory_fence_relations(state.available_relation_map)
    if missing_fence_relations:
        if state.is_partial_provider_directory_refresh:
            validate_provider_directory_fence(
                state.available_relation_map,
                has_compatibility_data=False,
                partial_refresh=True,
            )
        else:
            state.has_compatibility_data = await has_provider_directory_compatibility_data(
                state.db_schema,
                state.available_relation_map,
            )
    if state.is_partial_provider_directory_refresh:
        await unified_override("_preflight_provider_directory_partial_scope_index", preflight_partial_scope_index)(
            state.db_schema
        )
    if state.provider_directory_dataset_id is not None:
        if state.provider_directory_run_id is None:
            raise RuntimeError("provider_directory_dataset_id requires provider_directory_run_id")
        await unified_override("_assert_current_provider_directory_dataset", assert_current_provider_directory_dataset)(
            state.db_schema,
            source_id=state.provider_directory_source_ids[0],
            expected_dataset_id=state.provider_directory_dataset_id,
            expected_root_run_id=state.provider_directory_run_id,
        )
    await unified_override("assert_address_batch_current", assert_address_batch_current)(
        unified_module(), state.db_schema, state.context["partial_provider_directory_publications"]
    )
    await _select_editions_and_partial_scope(state)


async def _select_editions_and_partial_scope(state: PipelineRunState) -> None:
    directory = importlib.import_module("process.provider_directory_fhir")
    state.directory = directory
    # Literal edition names keep scope discovery and every source select on the editions current here.
    editions = () if candidate_preparation.current() else await named_source_editions.selected_editions(directory)
    state.editions = tuple(editions)
    if (
        state.is_partial_provider_directory_refresh
        and state.provider_directory_partial_scope == "latest-run"
        and not state.provider_directory_source_ids
        and not state.provider_directory_run_id
    ):
        latest_scope_fn = unified_override(
            "_latest_provider_directory_partial_scope", latest_provider_directory_partial_scope
        )
        with named_source_editions.address_editions(editions):
            scope = await latest_scope_fn(state.db_schema)
        state.provider_directory_run_id, state.provider_directory_source_ids, state.provider_directory_scope_sources = (
            scope
        )
    if state.is_partial_provider_directory_refresh and state.provider_directory_partial_scope == "latest-run":
        if not state.provider_directory_source_ids and not state.provider_directory_run_id:
            raise RuntimeError(
                "entity-address-unified provider-directory-partial refresh could not "
                "discover a completed Provider Directory FHIR source scope; pass "
                "provider_directory_source_ids/provider_directory_run_id explicitly or "
                "provider_directory_partial_scope=all to run an unscoped refresh."
            )
    state.context["partial_provider_directory_run_id"] = state.provider_directory_run_id
    state.context["partial_provider_directory_source_ids"] = state.provider_directory_source_ids
    state.context["partial_provider_directory_source_count"] = len(state.provider_directory_source_ids)
    state.context["partial_provider_directory_scope_sources"] = state.provider_directory_scope_sources
    source_batches = (
        provider_directory_source_id_batches(
            state.provider_directory_source_ids,
            state.provider_directory_source_batch_size,
        )
        if state.is_partial_provider_directory_refresh
        else [state.provider_directory_source_ids]
    )
    state.provider_directory_source_batches = source_batches
    state.context["partial_provider_directory_source_batch_size"] = state.provider_directory_source_batch_size
    state.context["partial_provider_directory_source_batches"] = len(source_batches)


async def initialize_pipeline_run(ctx: dict[str, Any], task: dict[str, Any]) -> PipelineRunState:
    """Parse task options, prepare the stage table, and resolve relations and Provider Directory scope."""
    state = _parse_pipeline_options(ctx, task)
    await _prepare_stage_table(state)
    await _discover_available_relations(state)
    await _promote_reviewed_facility_candidates(state)
    await _resolve_provider_directory_scope(state)
    return state

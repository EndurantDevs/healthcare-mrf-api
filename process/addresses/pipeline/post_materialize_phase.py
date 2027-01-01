# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Post-materialization inference, multi-source evidence, support, compaction, replacement, and summary phases."""

from __future__ import annotations

import asyncio
import os
from typing import Any

from db.models import EntityAddressEvidence, EntityAddressUnified
from db.models import db as default_db
from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_phone_consensus as phone_consensus
from process import entity_address_preparation_admission as preparation_admission
from process import provider_directory_named_edition as named_source_editions
from process.addresses.compat import unified_logger, unified_module, unified_override
from process.addresses.constants import (
    DEFAULT_COMPACT_SOURCE_RECORD_IDS,
    DEFAULT_ENABLE_INFERENCE,
    DEFAULT_ENABLE_NAME_FALLBACK_INFERENCE,
    DEFAULT_ENABLE_NPI_OTHER_IDENTIFIER_INFERENCE,
    DEFAULT_ENABLE_NPPES_BROAD_INFERENCE,
    DEFAULT_ENABLE_NPPES_NAME_INFERENCE,
    DEFAULT_EVIDENCE_CONCURRENCY,
    DEFAULT_EVIDENCE_SHARDS,
    _SupportStagePlan,
)
from process.addresses.pipeline import evidence_fast
from process.addresses.pipeline.enrichment_sql import inference_sql
from process.addresses.pipeline.evidence_sql import (
    apply_multi_source_evidence_sql,
    index_multi_source_evidence_table_sql,
    insert_multi_source_evidence_shard_sql,
    load_multi_source_evidence_base_sql,
    prepare_multi_source_evidence_table_sql,
    run_payer_corroboration_phase,
)
from process.addresses.pipeline.provider_directory_partial import (
    affected_live_location_table,
    index_affected_live_locations_sql,
    prepare_affected_live_locations_sql,
)
from process.addresses.pipeline.state import PipelineRunState, ReplacementStagePlan
from process.addresses.pipeline.support_stage import populate_support_stage_tables
from process.addresses.publish import (
    ensure_unified_live_columns,
    has_table,
    has_table_column,
    verify_logged_replacement_stage,
)
from process.addresses.runtime import (
    SqlPhaseProgress,
    env_int,
    fallback_summary_counts,
    invoke_sql_phase,
    is_env_enabled,
    is_task_flag_enabled,
    stage_summary_counts,
)
from process.addresses.staging.compaction import compact_hot_row_record_ids
from process.addresses.staging.profiles import (
    disable_autovacuum_sql,
    evidence_stage_table_name,
    replacement_stage_table_name,
    should_compute_final_summary_counts,
    should_require_inline_evidence,
)
from process.addresses.staging.stage_indexes import ensure_stage_primary_key, prepare_inference_stage_indexes
from process.addresses.staging.support_indexes import create_support_stage_indexes
from process.entity_address_replacement import (
    ReplacementComposeRequest,
    compose_replacement_stage_rows,
    create_replacement_stage_sql,
    read_live_generation_token,
    should_use_logged_replacement_stage,
)
from process.live_progress import enqueue_live_progress as default_enqueue_live_progress


async def _run_sql_step(
    state: PipelineRunState,
    statement: str,
    phase: str,
    unit: str,
    message: str,
    *,
    pct: float | None = None,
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
            pct=pct,
            message=message,
            emit_start=True,
            emit_done=True,
        ),
    )


async def _has_approved_facility_override(state: PipelineRunState) -> bool:
    if not state.available_relation_map.get("facility_anchor_npi_override", False):
        return False
    database = unified_override("db", default_db)
    return bool(
        await preparation_admission.read_scalar(
            database,
            f"""
                    SELECT EXISTS (
                        SELECT 1
                          FROM {state.db_schema}.facility_anchor_npi_override
                         WHERE npi IS NOT NULL
                           AND LOWER(COALESCE(status, '')) = 'approved'
                         LIMIT 1
                    );
                    """,
        )
    )


async def _run_facility_npi_inference(state: PipelineRunState) -> None:
    should_enable_inference = unified_override("DEFAULT_ENABLE_INFERENCE", DEFAULT_ENABLE_INFERENCE)
    if state.test_mode:
        should_enable_inference = unified_override("_is_task_flag_enabled", is_task_flag_enabled)(
            state.task, "test_enable_inference", False
        )
    available = state.available_relation_map
    if not (
        should_enable_inference
        and available.get("npi", False)
        and available.get("npi_address", False)
        and available.get("npi_taxonomy", False)
        and available.get("nucc_taxonomy", False)
    ):
        return
    include_facility_override = await _has_approved_facility_override(state)
    state.context["facility_anchor_npi_override_inference_enabled"] = include_facility_override
    enable_other_id = unified_override(
        "DEFAULT_ENABLE_NPI_OTHER_IDENTIFIER_INFERENCE", DEFAULT_ENABLE_NPI_OTHER_IDENTIFIER_INFERENCE
    )
    include_npi_other_identifier = available.get("npi_other_identifier", False) and enable_other_id
    state.context["facility_anchor_npi_other_identifier_inference_enabled"] = include_npi_other_identifier
    await unified_override("_prepare_inference_stage_indexes", prepare_inference_stage_indexes)(
        state.db_schema, state.stage_table, context=state.context
    )
    inference_options = {
        "include_hospital_enrollment": available.get("provider_enrollment_hospital", False),
        "include_fqhc_enrollment": available.get("provider_enrollment_fqhc", False),
        "include_facility_override": include_facility_override,
        "include_npi_other_identifier": include_npi_other_identifier,
        "include_name_fallback": unified_override(
            "DEFAULT_ENABLE_NAME_FALLBACK_INFERENCE", DEFAULT_ENABLE_NAME_FALLBACK_INFERENCE
        ),
        "include_nppes_name_inference": unified_override(
            "DEFAULT_ENABLE_NPPES_NAME_INFERENCE", DEFAULT_ENABLE_NPPES_NAME_INFERENCE
        ),
        "include_nppes_broad_inference": unified_override(
            "DEFAULT_ENABLE_NPPES_BROAD_INFERENCE", DEFAULT_ENABLE_NPPES_BROAD_INFERENCE
        ),
    }
    inference_sql_fn = unified_override("_inference_sql", inference_sql)
    await _run_sql_step(
        state,
        inference_sql_fn(state.db_schema, state.stage_table, inference_options_by_name=inference_options),
        "entity-address-unified inferring NPIs",
        "run",
        "inferring facility-anchor NPIs",
    )


def _emit_evidence_work_table_progress(state: PipelineRunState, evidence_shards: int) -> None:
    if not state.run_id:
        return
    unified_override("enqueue_live_progress", default_enqueue_live_progress)(
        run_id=state.run_id,
        importer="entity-address-unified",
        status="running",
        phase="entity-address-unified preparing source evidence",
        unit="tables",
        done=0,
        total=1,
        message=f"building {evidence_shards}-shard evidence work table",
    )


async def _prepare_evidence_work_table(
    state: PipelineRunState,
    evidence_table: str,
    evidence_shards: int,
    use_unlogged_evidence: bool,
) -> None:
    """Create, populate, index, and analyze the multi-source evidence work table."""
    _emit_evidence_work_table_progress(state, evidence_shards)
    await preparation_admission.create_stage_sql(
        state.db_schema,
        evidence_table,
        prepare_multi_source_evidence_table_sql(state.db_schema, evidence_table, unlogged=use_unlogged_evidence),
        context=state.context,
        run_id=state.run_id,
        phase="entity-address-unified preparing source evidence",
        unit="tables",
        done=0,
        total=1,
        message="creating source evidence work table",
        emit_start=True,
        emit_done=True,
    )
    await _run_sql_step(
        state,
        load_multi_source_evidence_base_sql(
            state.db_schema,
            state.stage_table,
            evidence_table,
            evidence_shards=evidence_shards,
            affected_group_table=state.affected_group_table,
            affected_scope="npi" if state.is_partial_provider_directory_refresh else "group",
            is_address_canon_available=state.is_address_canon_available,
        ),
        "entity-address-unified loading source evidence base",
        "rows",
        "normalizing source evidence once",
    )
    await _run_sql_step(
        state,
        index_multi_source_evidence_table_sql(state.db_schema, evidence_table),
        "entity-address-unified indexing source evidence base",
        "indexes",
        "indexing source evidence base",
    )
    await _run_sql_step(
        state,
        f"ANALYZE {state.db_schema}.{evidence_table};",
        "entity-address-unified analyzing source evidence base",
        "tables",
        "analyzing source evidence base",
    )


async def _build_evidence_shards(
    state: PipelineRunState,
    evidence_table: str,
    evidence_shards: int,
    evidence_concurrency: int,
) -> None:
    enqueue_progress = unified_override("enqueue_live_progress", default_enqueue_live_progress)
    build_progress_lock = asyncio.Lock()
    build_progress_map = {"evidence_build_done": 0}

    async def _build_evidence_shard(remainder: int) -> None:
        await invoke_sql_phase(
            insert_multi_source_evidence_shard_sql(
                state.db_schema,
                state.stage_table,
                evidence_table,
                evidence_shards=evidence_shards,
                evidence_shard=remainder,
            ),
            context=state.context,
            phase="entity-address-unified preparing source evidence",
            progress=SqlPhaseProgress(
                run_id=state.run_id,
                unit="shards",
                done=build_progress_map["evidence_build_done"],
                total=evidence_shards,
                message=f"preparing evidence shard {remainder + 1}/{evidence_shards}",
                emit_start=True,
            ),
        )
        if state.run_id:
            async with build_progress_lock:
                build_progress_map["evidence_build_done"] += 1
                enqueue_progress(
                    run_id=state.run_id,
                    importer="entity-address-unified",
                    status="running",
                    phase="entity-address-unified preparing source evidence",
                    unit="shards",
                    done=build_progress_map["evidence_build_done"],
                    total=evidence_shards,
                    message=f"prepared {build_progress_map['evidence_build_done']}/{evidence_shards} evidence shards",
                )

    if evidence_shards > 1:
        build_sem = asyncio.Semaphore(evidence_concurrency)

        async def _guarded_build(remainder: int) -> None:
            async with build_sem:
                await _build_evidence_shard(remainder)

        await address_batches.gather(*(_guarded_build(i) for i in range(evidence_shards)))
    else:
        await _build_evidence_shard(0)


async def _run_sharded_operations(
    shard_count: int,
    concurrency: int,
    runner: Any,
) -> None:
    if shard_count <= 1:
        await runner(0)
        return
    semaphore = asyncio.Semaphore(concurrency)

    async def _guarded(remainder: int) -> None:
        async with semaphore:
            await runner(remainder)

    await address_batches.gather(*(_guarded(shard_index) for shard_index in range(shard_count)))


async def _apply_evidence_shards(
    state: PipelineRunState,
    evidence_table: str,
    evidence_shards: int,
    evidence_concurrency: int,
) -> None:
    enqueue_progress = unified_override("enqueue_live_progress", default_enqueue_live_progress)
    if state.run_id:
        enqueue_progress(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified applying source evidence",
            unit="shards",
            done=0,
            total=evidence_shards,
            message=f"applying evidence across {evidence_shards} shards",
        )
    apply_progress_lock = asyncio.Lock()
    apply_progress_map = {"evidence_done": 0}

    async def _apply_evidence_shard(remainder: int) -> None:
        await invoke_sql_phase(
            apply_multi_source_evidence_sql(
                state.db_schema, state.stage_table, evidence_table, evidence_shard=remainder
            ),
            context=state.context,
            phase="entity-address-unified applying source evidence",
            progress=SqlPhaseProgress(
                run_id=state.run_id,
                unit="shards",
                done=apply_progress_map["evidence_done"],
                total=evidence_shards,
                message=f"applying evidence shard {remainder + 1}/{evidence_shards}",
                emit_start=True,
            ),
        )
        if state.run_id:
            async with apply_progress_lock:
                apply_progress_map["evidence_done"] += 1
                enqueue_progress(
                    run_id=state.run_id,
                    importer="entity-address-unified",
                    status="running",
                    phase="entity-address-unified applying source evidence",
                    unit="shards",
                    done=apply_progress_map["evidence_done"],
                    total=evidence_shards,
                    message=f"applied {apply_progress_map['evidence_done']}/{evidence_shards} evidence shards",
                )

    await _run_sharded_operations(evidence_shards, evidence_concurrency, _apply_evidence_shard)


async def _run_separate_source_evidence_phase(state: PipelineRunState) -> None:
    if state.include_inline_source_evidence:
        state.context["source_evidence_inlined"] = True
        return
    if unified_override("_should_require_inline_evidence", should_require_inline_evidence)():
        raise RuntimeError(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_INLINE_SOURCE_EVIDENCE requested, "
            "but the import reached the separate source-evidence work-table path."
        )
    env_int_fn = unified_override("_env_int", env_int)
    is_env_enabled_fn = unified_override("_is_env_enabled", is_env_enabled)
    evidence_shards = env_int_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS",
        unified_override("DEFAULT_EVIDENCE_SHARDS", DEFAULT_EVIDENCE_SHARDS),
        minimum=1,
    )
    evidence_concurrency = min(
        env_int_fn(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_CONCURRENCY",
            unified_override("DEFAULT_EVIDENCE_CONCURRENCY", DEFAULT_EVIDENCE_CONCURRENCY),
            minimum=1,
        ),
        evidence_shards,
    )
    use_unlogged = is_env_enabled_fn("HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_EVIDENCE_STAGE", True)
    evidence_table = evidence_stage_table_name(state.stage_table)
    await _prepare_evidence_work_table(state, evidence_table, evidence_shards, use_unlogged)
    await _build_evidence_shards(state, evidence_table, evidence_shards, evidence_concurrency)
    await invoke_sql_phase(
        index_multi_source_evidence_table_sql(state.db_schema, evidence_table),
        context=state.context,
        phase="entity-address-unified indexing source evidence",
        progress=SqlPhaseProgress(
            run_id=state.run_id,
            unit="indexes",
            done=0,
            total=1,
            message="indexing evidence work table",
            emit_start=True,
            emit_done=True,
        ),
    )
    await invoke_sql_phase(
        f"ANALYZE {state.db_schema}.{evidence_table};",
        context=state.context,
        phase="entity-address-unified analyzing source evidence",
        progress=SqlPhaseProgress(
            run_id=state.run_id,
            unit="tables",
            done=0,
            total=1,
            message="analyzing evidence work table",
            emit_start=True,
            emit_done=True,
        ),
    )
    await _apply_evidence_shards(state, evidence_table, evidence_shards, evidence_concurrency)
    await preparation_admission.drop_stage(state.db_schema, evidence_table)


async def _cleanup_post_support_stages(state: PipelineRunState) -> None:
    if state.raw_table and state.should_keep_raw_stage:
        state.context["raw_stage_kept"] = True
        state.context["raw_stage_table"] = state.raw_table
    elif state.raw_table:
        state.context["raw_stage_kept"] = False
        await preparation_admission.drop_stage(state.db_schema, state.raw_table)
    if (
        state.affected_group_table
        and not state.context.get("partial_support_patch_publish")
        and not state.context.get("partial_provider_directory_replacement_publish")
    ):
        await preparation_admission.drop_stage(state.db_schema, state.affected_group_table)


async def _finalize_overlapped_evidence_counts(
    state: PipelineRunState,
    overlapped_evidence: evidence_fast.OverlappedEvidenceHandle,
    support_counts: dict[str, int],
    *,
    populate_fn: Any,
    node_id: str | None,
) -> None:
    evidence_rows = await overlapped_evidence.task
    if evidence_rows is not None:
        support_counts[EntityAddressEvidence.__tablename__] = int(evidence_rows)
        state.context["evidence_stage_indexed"] = True
        return
    state.context.pop("evidence_stage_prepopulated", None)
    evidence_only_map = {EntityAddressEvidence: state.support_stage_class_map[EntityAddressEvidence]}
    fallback_counts = await populate_fn(
        state.db_schema,
        state.stage_table,
        evidence_only_map,
        plan=_SupportStagePlan(
            source_run_id=state.import_date,
            node_id=node_id,
            raw_table=state.raw_table,
            build_network_bridge=False,
            available=state.available_relation_map,
            affected_group_table=None,
            copy_unaffected_bridges=False,
        ),
        run_id=state.run_id,
        context=state.context,
    )
    support_counts.update(fallback_counts)


async def _populate_support_stages(
    state: PipelineRunState,
    overlapped_evidence: evidence_fast.OverlappedEvidenceHandle | None,
    *,
    node_id: str | None,
) -> dict[str, int]:
    cached_support_counts = state.context.get("support_counts")
    if state.serving_only_refresh:
        state.context["support_stage_populated"] = False
        state.context["support_stage_skipped"] = True
        state.context["support_counts"] = {}
        return {}
    if state.context.get("support_stage_populated") and isinstance(cached_support_counts, dict):
        return {str(key): int(cached_count) for key, cached_count in cached_support_counts.items()}
    populate_fn = unified_override("_populate_support_stage_tables", populate_support_stage_tables)
    support_counts = await populate_fn(
        state.db_schema,
        state.stage_table,
        state.support_stage_class_map,
        plan=_SupportStagePlan(
            source_run_id=state.import_date,
            node_id=node_id,
            raw_table=None if state.partial_source_refresh else state.raw_table,
            build_network_bridge=state.should_build_network_bridge,
            available=state.available_relation_map,
            affected_group_table=None,
            copy_unaffected_bridges=True,
        ),
        run_id=state.run_id,
        context=state.context,
    )
    if overlapped_evidence is not None:
        await _finalize_overlapped_evidence_counts(
            state, overlapped_evidence, support_counts, populate_fn=populate_fn, node_id=node_id
        )
    state.context["support_stage_populated"] = True
    state.context["support_counts"] = support_counts
    return support_counts


async def _populate_support_stages_and_cleanup(state: PipelineRunState) -> None:
    node_id = str(os.getenv("HLTHPRT_IMPORT_NODE_ID") or "").strip() or None
    cached_support_counts = state.context.get("support_counts")
    should_overlap_evidence = (
        not state.serving_only_refresh
        and not state.partial_source_refresh
        and not (state.context.get("support_stage_populated") and isinstance(cached_support_counts, dict))
        and bool(state.raw_table)
    )
    overlapped_evidence = (
        evidence_fast.start_overlapped_evidence_task(
            unified_module(),
            db_schema=state.db_schema,
            raw_table=state.raw_table,
            support_stage_class_map=state.support_stage_class_map,
            source_run_id=state.import_date,
            node_id=node_id,
            context=state.context,
        )
        if should_overlap_evidence
        else None
    )
    try:
        corroboration_fn = unified_override("_run_payer_corroboration_phase", run_payer_corroboration_phase)
        with named_source_editions.address_editions(state.editions):
            await corroboration_fn(
                state.db_schema,
                state.stage_table,
                available=state.available_relation_map,
                is_address_canon_available=state.is_address_canon_available,
                affected_group_table=(
                    state.affected_group_table if state.is_partial_provider_directory_refresh else None
                ),
                context=state.context,
                run_id=state.run_id,
            )
        await phone_consensus.reconcile_stage_cross_role_phones(
            unified_module(),
            state.db_schema,
            state.stage_table,
            raw_table=state.raw_table,
            context=state.context,
            run_id=state.run_id,
        )
        await evidence_fast.wait_for_raw_read_release(overlapped_evidence)
        if overlapped_evidence is not None:
            state.context["evidence_stage_prepopulated"] = True
        state.support_counts_by_kind = await _populate_support_stages(state, overlapped_evidence, node_id=node_id)
        await _cleanup_post_support_stages(state)
    except BaseException:
        await evidence_fast.cancel_overlapped_evidence(overlapped_evidence)
        raise
    finally:
        state.context.pop("evidence_stage_prepopulated", None)


async def _compact_hot_row_source_record_ids(state: PipelineRunState) -> None:
    is_env_enabled_fn = unified_override("_is_env_enabled", is_env_enabled)
    default_compact = unified_override("DEFAULT_COMPACT_SOURCE_RECORD_IDS", DEFAULT_COMPACT_SOURCE_RECORD_IDS)
    if not (
        is_env_enabled_fn("HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS", default_compact)
        and state.should_aggregate_source_record_ids
        and not state.context.get("hot_row_source_record_ids_compacted")
    ):
        return
    enqueue_progress = unified_override("enqueue_live_progress", default_enqueue_live_progress)
    if state.run_id:
        enqueue_progress(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified compacting hot rows",
            unit="run",
            done=0,
            total=1,
            pct=88,
            message="rewriting hot rows without source record id arrays",
        )
    compacted_rows = await unified_override("_compact_hot_row_source_record_ids", compact_hot_row_record_ids)(
        state.db_schema,
        state.stage_table,
        context=state.context,
    )
    state.context["hot_row_source_record_ids_compacted"] = True
    state.context["hot_row_source_record_ids_compacted_rows"] = compacted_rows
    if state.run_id:
        enqueue_progress(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified compacting hot rows",
            unit="rows",
            done=compacted_rows,
            total=compacted_rows,
            pct=89,
            message=f"compacted {compacted_rows:,} hot rows",
        )


async def run_post_materialize_phase(state: PipelineRunState) -> None:
    """Run facility NPI inference, evidence/corroboration, phone reconciliation, support stages, and compaction."""
    await _run_facility_npi_inference(state)
    await _run_separate_source_evidence_phase(state)
    await _populate_support_stages_and_cleanup(state)
    await _compact_hot_row_source_record_ids(state)


async def _create_replacement_heap(
    state: PipelineRunState,
    replacement_stage_table: str,
    use_logged_replacement: bool,
) -> Any:
    database = unified_override("db", default_db)
    create_replacement_fn = unified_override(
        "_create_provider_directory_replacement_stage_sql", create_replacement_stage_sql
    )
    read_token_fn = unified_override("_read_live_generation_token", read_live_generation_token)
    await preparation_admission.create_stage_sql(
        state.db_schema,
        replacement_stage_table,
        create_replacement_fn(
            state.db_schema,
            replacement_stage_table=replacement_stage_table,
            stage_table=state.stage_table,
            logged=use_logged_replacement,
        ),
        context=state.context,
        run_id=state.run_id,
        phase="entity-address-unified preparing Provider Directory replacement heap",
        unit="tables",
        done=1,
        total=1,
        pct=90,
        message="creating Provider Directory replacement heap",
        emit_done=True,
    )
    await preparation_admission.stage_status(disable_autovacuum_sql(state.db_schema, replacement_stage_table))
    return await read_token_fn(database, state.db_schema)


async def _prepare_replacement_locations(
    state: PipelineRunState,
    replacement_stage_table: str,
    use_logged_replacement: bool,
) -> tuple[str, int, Any]:
    database = unified_override("db", default_db)
    prepare_locations_fn = unified_override("_prepare_affected_live_locations_sql", prepare_affected_live_locations_sql)
    index_locations_fn = unified_override("_index_affected_live_locations_sql", index_affected_live_locations_sql)
    expected_live_generation = await _create_replacement_heap(state, replacement_stage_table, use_logged_replacement)
    affected_location_table = affected_live_location_table(state.stage_table)
    state.context["partial_provider_directory_affected_live_location_table"] = affected_location_table
    await preparation_admission.create_stage_sql(
        state.db_schema,
        affected_location_table,
        prepare_locations_fn(
            state.db_schema,
            live_table=EntityAddressUnified.__main_table__,
            affected_group_table=state.affected_group_table or "",
            replacement_lookup_table=state.stage_table,
            affected_location_table=affected_location_table,
        ),
        context=state.context,
        run_id=state.run_id,
        phase="entity-address-unified preparing Provider Directory affected locations",
        unit="tables",
        done=1,
        total=1,
        pct=90,
        message="materializing Provider Directory affected live locations",
        emit_start=True,
        emit_done=True,
    )
    await _run_sql_step(
        state,
        index_locations_fn(state.db_schema, affected_location_table),
        "entity-address-unified indexing Provider Directory affected locations",
        "indexes",
        "indexing Provider Directory affected live locations",
        pct=90,
    )
    await _run_sql_step(
        state,
        f"ANALYZE {state.db_schema}.{affected_location_table};",
        "entity-address-unified analyzing Provider Directory affected locations",
        "tables",
        "analyzing Provider Directory affected live locations",
        pct=90,
    )
    affected_live_locations = int(
        await preparation_admission.read_scalar(
            database, f"SELECT COUNT(*) FROM {state.db_schema}.{affected_location_table};"
        )
        or 0
    )
    state.context["partial_provider_directory_affected_live_locations"] = affected_live_locations
    state.context["partial_provider_directory_coordinate_scope_table"] = affected_location_table
    return affected_location_table, affected_live_locations, expected_live_generation


async def compose_replacement_stage(state: PipelineRunState) -> ReplacementStagePlan | None:
    """Compose the partial Provider Directory replacement heap before atomic stage promotion."""
    if not (
        state.is_partial_provider_directory_refresh
        and state.context.get("partial_provider_directory_replacement_publish")
    ):
        return None
    has_table_fn = unified_override("_has_table", has_table)
    has_column_fn = unified_override("_has_table_column", has_table_column)
    if not state.affected_group_table or not await has_table_fn(state.db_schema, state.affected_group_table):
        raise RuntimeError(
            "entity-address-unified provider-directory-partial replacement publish requires "
            "the affected group table while composing the replacement stage."
        )
    if not await has_table_fn(state.db_schema, EntityAddressUnified.__main_table__):
        raise RuntimeError(
            "entity-address-unified provider-directory-partial replacement publish requires "
            "the live entity_address_unified table to exist."
        )
    if candidate_preparation.current() is None:
        await unified_override("_ensure_entity_address_unified_live_columns", ensure_unified_live_columns)(
            state.db_schema
        )
    replacement_table = replacement_stage_table_name(state.stage_table)
    state.context["partial_provider_directory_replacement_stage_table"] = replacement_table
    native_mod = unified_module()
    use_logged_fn = unified_override("_should_use_logged_replacement_stage", should_use_logged_replacement_stage)
    compose_fn = unified_override("_compose_provider_directory_replacement_stage_rows", compose_replacement_stage_rows)
    use_logged = use_logged_fn(native_mod, state.context)
    state.context["partial_replacement_logged"] = use_logged
    affected_location_table, affected_live_locations, expected_live_generation = await _prepare_replacement_locations(
        state, replacement_table, use_logged
    )
    stage_has_logits = await has_column_fn(state.db_schema, state.stage_table, "payer_positive_logits")
    live_has_logits = await has_column_fn(state.db_schema, EntityAddressUnified.__main_table__, "payer_positive_logits")
    if live_has_logits and not stage_has_logits:
        await preparation_admission.stage_status(
            f"ALTER TABLE {state.db_schema}.{replacement_table} ADD COLUMN payer_positive_logits jsonb"
        )
    copied_rows, affected_stage_rows = await compose_fn(
        native_mod,
        ReplacementComposeRequest(
            db_schema=state.db_schema,
            live_table=EntityAddressUnified.__main_table__,
            stage_table=state.stage_table,
            replacement_stage_table=replacement_table,
            affected_location_table=affected_location_table,
            affected_live_locations=affected_live_locations,
            has_live_logits=live_has_logits,
            has_stage_logits=stage_has_logits,
            expected_live_generation=expected_live_generation,
        ),
        context=state.context,
        run_id=state.run_id,
    )
    state.context["partial_provider_directory_unaffected_live_rows_copied"] = int(copied_rows or 0)
    state.context["partial_provider_directory_affected_stage_rows_copied"] = int(affected_stage_rows or 0)
    state.context["partial_provider_directory_replacement_rows"] = int(copied_rows or 0) + int(affected_stage_rows or 0)
    return ReplacementStagePlan(replacement_stage_table=replacement_table, use_logged_replacement=use_logged)


async def finalize_replacement_stage(state: PipelineRunState, replacement_plan: ReplacementStagePlan) -> None:
    """Restore primary key, verify logged persistence, analyze stage, and drop affected groups."""
    await unified_override("_ensure_stage_primary_key", ensure_stage_primary_key)(
        state.stage_cls,
        state.db_schema,
        context=state.context,
        synchronous_commit=replacement_plan.use_logged_replacement,
    )
    if replacement_plan.use_logged_replacement:
        await unified_override("_verify_logged_replacement_stage", verify_logged_replacement_stage)(
            state.db_schema, state.stage_table, state.context
        )
    await invoke_sql_phase(
        f"ANALYZE {state.db_schema}.{state.stage_table};",
        context=state.context,
        phase="entity-address-unified analyzing Provider Directory replacement stage",
        progress=SqlPhaseProgress(
            run_id=state.run_id,
            unit="tables",
            done=0,
            total=1,
            pct=90,
            message="analyzing Provider Directory replacement stage",
            emit_start=True,
            emit_done=True,
        ),
    )
    if state.affected_group_table:
        await preparation_admission.drop_stage(
            state.db_schema,
            state.affected_group_table,
            context=state.context,
            run_id=state.run_id,
            phase="entity-address-unified dropping affected Provider Directory groups",
            unit="tables",
            done=1,
            total=1,
            pct=90,
            message="dropping affected Provider Directory groups",
            emit_done=True,
        )


async def _prepare_remaining_support_indexes(state: PipelineRunState) -> None:
    """Build support stage indexes for any tables not already indexed during overlapped evidence loading."""
    if (
        state.ctx["context"].get("support_stage_indexes_prepared")
        or state.context.get("partial_support_patch_publish")
        or state.serving_only_refresh
    ):
        return
    remaining_support_classes = (
        {
            model: stage_cls
            for model, stage_cls in state.support_stage_class_map.items()
            if model is not EntityAddressEvidence
        }
        if state.context.get("evidence_stage_indexed")
        else state.support_stage_class_map
    )
    await unified_override("_create_support_stage_indexes", create_support_stage_indexes)(
        remaining_support_classes,
        state.db_schema,
        context=state.context,
        run_id=state.run_id,
    )
    state.context["support_stage_indexes_prepared"] = True


async def finalize_pipeline_run(state: PipelineRunState) -> None:
    """Build support stage indexes, record summary counts, emit progress, and log completion."""
    await _prepare_remaining_support_indexes(state)

    should_compute_counts = unified_override(
        "_should_compute_final_summary_counts", should_compute_final_summary_counts
    )()
    state.context["final_summary_counts"] = should_compute_counts
    summary_counts = None
    if not should_compute_counts:
        summary_counts = fallback_summary_counts(state.context)
    if summary_counts is None:
        summary_counts = await unified_override("_stage_summary_counts", stage_summary_counts)(
            state.db_schema, state.stage_table
        )
    staged_rows = summary_counts["staged_rows"]
    npi_rows = summary_counts["npi_rows"]
    inferred_rows = summary_counts["inferred_rows"]
    multi_source_rows = summary_counts["multi_source_rows"]

    state.context["run"] = state.context.get("run", 0) + 1
    state.context["staged_rows"] = staged_rows
    state.context["npi_rows"] = npi_rows
    state.context["inferred_rows"] = inferred_rows
    state.context["multi_source_rows"] = multi_source_rows
    state.context["support_counts"] = state.support_counts_by_kind
    if state.run_id:
        unified_override("enqueue_live_progress", default_enqueue_live_progress)(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified staged",
            unit="rows",
            done=staged_rows,
            total=staged_rows,
            pct=95,
            message=f"staged {staged_rows} rows",
        )
    unified_logger().info(
        "EntityAddressUnified materialization done: rows=%d npi_rows=%d inferred_rows=%d multi_source_rows=%d",
        staged_rows,
        npi_rows,
        inferred_rows,
        multi_source_rows,
    )

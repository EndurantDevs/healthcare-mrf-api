# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Raw loading, archive enrichment, raw-stage reuse, and materialization phases."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass

from db.models import db as default_db
from process import entity_address_aggregation_batch as aggregate_batches
from process import entity_address_archive_fill as archive_fill
from process import entity_address_batch as address_batches
from process import entity_address_post_stage_fast as post_stage_fast
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_publish_validation as _publish_guard
from process.addresses.compat import unified_module, unified_override
from process.addresses.constants import (
    DEFAULT_AGGREGATE_CONCURRENCY,
    DEFAULT_AGGREGATE_SHARDS,
    DEFAULT_ENRICH_CONCURRENCY,
    DEFAULT_ENRICH_SHARDS,
    DEFAULT_INLINE_SOURCE_EVIDENCE,
    DEFAULT_SOURCE_CONCURRENCY,
    DEFAULT_SPLIT_ARRAY_AGGREGATES,
)
from process.addresses.pipeline.alias_integrity import (
    raw_alias_integrity_checksum_ranges,
    validate_raw_alias_integrity,
)
from process.addresses.pipeline.enrichment_sql import enrich_raw_stage_sql
from process.addresses.pipeline.raw_enrich_fast import has_enriched_raw_stage_append_only
from process.addresses.pipeline.rust_unified_pipeline import has_materialized_via_rust_streaming
from process.addresses.pipeline.state import PipelineRunState
from process.addresses.publish.schema_ops import has_table
from process.addresses.runtime import (
    SqlPhaseProgress,
    env_int,
    invoke_sql_phase,
    is_env_enabled,
    run_prepared_source_phase,
)
from process.addresses.staging.materialize_sql import materialize_sql
from process.addresses.staging.profiles import (
    disable_autovacuum_sql,
    raw_aggregate_group_index_sql,
    raw_group_index_profile,
    raw_stage_table_name,
    should_require_inline_evidence,
)
from process.addresses.staging.raw_sql import (
    insert_raw_from_source_sql,
    prepare_raw_stage_sql,
)
from process.addresses.staging.sharding import integer_ranges
from process.addresses.staging.stage_indexes import stage_index_name
from process.ext import address_alias_sql
from process.live_progress import enqueue_live_progress as default_enqueue_live_progress


@dataclass(frozen=True)
class _ChunkedLoadConfig:
    source_concurrency: int
    aggregate_shards: int
    aggregate_concurrency: int
    enrich_shards: int
    enrich_concurrency: int
    checksum_ranges: list[tuple[int, int]]


async def _run_sql_step(
    state: PipelineRunState,
    statement: str,
    phase: str,
    unit: str,
    message: str,
    *,
    done: int = 0,
    total: int = 1,
) -> None:
    await invoke_sql_phase(
        statement,
        context=state.context,
        phase=phase,
        progress=SqlPhaseProgress(
            run_id=state.run_id,
            unit=unit,
            done=done,
            total=total,
            message=message,
            emit_start=True,
            emit_done=True,
        ),
    )


async def _reuse_raw_stage(state: PipelineRunState, raw_table: str) -> None:
    has_table_fn = unified_override("_has_table", has_table)
    database = unified_override("db", default_db)
    if not await has_table_fn(state.db_schema, raw_table):
        raise RuntimeError(
            f"entity-address-unified raw-stage reuse requested, but {state.db_schema}.{raw_table} does not exist"
        )
    raw_rows = int(
        await preparation_admission.read_scalar(database, f"SELECT COUNT(*) FROM {state.db_schema}.{raw_table};") or 0
    )
    if raw_rows <= 0:
        raise RuntimeError(
            f"entity-address-unified raw-stage reuse requested, but {state.db_schema}.{raw_table} is empty"
        )
    state.context["raw_stage_reused"] = True
    state.context["raw_stage_reused_rows"] = raw_rows
    stale_raw_versions = int(
        await preparation_admission.read_scalar(
            database,
            f"""
                    SELECT count(*)
                    FROM {state.db_schema}.{raw_table}
                    WHERE base_address_version IS DISTINCT FROM :base_address_version;
                    """,
            base_address_version=state.alias_base_address_version,
        )
        or 0
    )
    if stale_raw_versions:
        raise RuntimeError(
            "reused entity-address-unified raw stage uses a stale address alias generation; reload the raw stage"
        )
    await _publish_guard.propagate_reused_bounded_stage(
        preparation_admission,
        database,
        state.db_schema,
        raw_table,
        state.context,
        mark_target_table=None if state.should_reuse_stage else state.stage_table,
    )
    if state.run_id:
        unified_override("enqueue_live_progress", default_enqueue_live_progress)(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified reusing raw stage",
            unit="rows",
            done=raw_rows,
            total=raw_rows,
            message=f"reusing {raw_rows:,} raw rows from {raw_table}",
        )


async def _create_raw_stage_table(state: PipelineRunState, raw_table: str) -> None:
    use_unlogged_raw = unified_override("_is_env_enabled", is_env_enabled)(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_RAW_STAGE", True
    )
    prepare_raw_fn = unified_override("_prepare_raw_stage_sql", prepare_raw_stage_sql)
    await preparation_admission.create_stage_sql(
        state.db_schema, raw_table, prepare_raw_fn(state.db_schema, raw_table, unlogged=use_unlogged_raw)
    )
    await preparation_admission.stage_status(disable_autovacuum_sql(state.db_schema, raw_table))
    if state.is_bounded_run:
        await _publish_guard.mark_stage_bounded(preparation_admission, state.db_schema, raw_table)


async def _load_raw_stage_sources(state: PipelineRunState, raw_table: str, source_concurrency: int) -> None:
    await _create_raw_stage_table(state, raw_table)
    insert_raw_fn = unified_override("_insert_raw_from_source_sql", insert_raw_from_source_sql)
    prepared_phase_fn = unified_override("_run_prepared_source_phase", run_prepared_source_phase)
    enqueue_progress = unified_override("enqueue_live_progress", default_enqueue_live_progress)
    sem = asyncio.Semaphore(source_concurrency)
    source_progress_lock = asyncio.Lock()
    source_progress_map = {"loaded_sources": 0}
    total_selects = len(state.source_selects)

    async def _load_source(select_sql: str) -> None:
        async with sem:
            await prepared_phase_fn(
                state.db_schema,
                select_sql,
                lambda prepared_select, **options: insert_raw_fn(
                    state.db_schema,
                    raw_table,
                    prepared_select,
                    is_address_canon_available=state.is_address_canon_available,
                    **options,
                ),
                dict(
                    context=state.context,
                    run_id=state.run_id,
                    phase="entity-address-unified loading sources",
                    unit="sources",
                    done=source_progress_map["loaded_sources"],
                    total=total_selects,
                    message="loading source shard",
                    emit_start=True,
                ),
            )
        if state.run_id:
            async with source_progress_lock:
                source_progress_map["loaded_sources"] += 1
                enqueue_progress(
                    run_id=state.run_id,
                    importer="entity-address-unified",
                    status="running",
                    phase="entity-address-unified loading sources",
                    unit="sources",
                    done=source_progress_map["loaded_sources"],
                    total=total_selects,
                    message=f"loaded {source_progress_map['loaded_sources']}/{total_selects} sources",
                )

    if source_concurrency > 1 and total_selects > 1:
        await address_batches.gather(*(_load_source(select_sql) for select_sql in state.source_selects))
    else:
        for select_sql in state.source_selects:
            await _load_source(select_sql)


async def _enrich_raw_stage(
    state: PipelineRunState,
    raw_table: str,
    *,
    enrich_shards: int,
    enrich_concurrency: int,
    checksum_ranges: list[tuple[int, int]],
    aggregate_shards: int,
) -> None:
    native_mod = unified_module()
    database = unified_override("db", default_db)
    enrich_sql_fn = unified_override("_enrich_raw_stage_sql", enrich_raw_stage_sql)
    await address_batches.prepare_raw(native_mod, state.db_schema, raw_table)
    await archive_fill.archive_missing_addresses(
        native_mod, state.db_schema, raw_table, context=state.context, run_id=state.run_id
    )
    has_evidence_alias_match = await address_alias_sql.has_evidence_alias_match_function(
        preparation_admission.read_scalar, database, state.db_schema
    )
    evidence_shards = aggregate_shards if state.include_inline_source_evidence and aggregate_shards > 1 else None
    if await has_enriched_raw_stage_append_only(
        state,
        raw_table,
        enrich_shards=enrich_shards,
        enrich_concurrency=enrich_concurrency,
        has_evidence_alias_match=has_evidence_alias_match,
        evidence_shards=evidence_shards,
    ):
        return
    if enrich_shards <= 1:
        await _run_sql_step(
            state,
            enrich_sql_fn(
                state.db_schema,
                raw_table,
                archive_available=state.available_relation_map.get("address_archive_v2", False),
                is_address_canon_available=state.is_address_canon_available,
                has_evidence_alias_match=has_evidence_alias_match,
                evidence_shards=evidence_shards,
            ),
            "entity-address-unified enriching raw",
            "run",
            "enriching raw stage from address archive",
        )
        return
    await _enrich_raw_stage_sharded(
        state,
        raw_table,
        enrich_shards=enrich_shards,
        enrich_concurrency=enrich_concurrency,
        checksum_ranges=checksum_ranges,
        has_evidence_alias_match=has_evidence_alias_match,
        evidence_shards=evidence_shards,
    )


async def _enrich_raw_stage_sharded(
    state: PipelineRunState,
    raw_table: str,
    *,
    enrich_shards: int,
    enrich_concurrency: int,
    checksum_ranges: list[tuple[int, int]],
    has_evidence_alias_match: bool,
    evidence_shards: int | None,
) -> None:
    enqueue_progress = unified_override("enqueue_live_progress", default_enqueue_live_progress)
    await _run_sql_step(
        state,
        f"CREATE INDEX IF NOT EXISTS {stage_index_name(raw_table, 'checksum')} "
        f"ON {state.db_schema}.{raw_table} (checksum);",
        "entity-address-unified indexing raw checksum",
        "indexes",
        "indexing raw checksum shards",
    )
    await _run_sql_step(
        state,
        f"ANALYZE {state.db_schema}.{raw_table};",
        "entity-address-unified analyzing raw",
        "tables",
        "analyzing raw stage",
    )
    if state.run_id:
        enqueue_progress(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified enriching raw",
            unit="shards",
            done=0,
            total=enrich_shards,
            message=f"enriching {enrich_shards} checksum shards",
        )
    await _run_enrich_shard_wave(
        state,
        raw_table,
        enrich_shards=enrich_shards,
        enrich_concurrency=enrich_concurrency,
        checksum_ranges=checksum_ranges,
        has_evidence_alias_match=has_evidence_alias_match,
        evidence_shards=evidence_shards,
    )


async def _run_enrich_shard_wave(
    state: PipelineRunState,
    raw_table: str,
    *,
    enrich_shards: int,
    enrich_concurrency: int,
    checksum_ranges: list[tuple[int, int]],
    has_evidence_alias_match: bool,
    evidence_shards: int | None,
) -> None:
    enqueue_progress = unified_override("enqueue_live_progress", default_enqueue_live_progress)
    enrich_sql_fn = unified_override("_enrich_raw_stage_sql", enrich_raw_stage_sql)
    enrich_sem = asyncio.Semaphore(enrich_concurrency)
    enrich_progress_lock = asyncio.Lock()
    enrich_progress_map = {"enriched_shards": 0}

    async def _enrich_shard(checksum_min: int, checksum_max: int) -> None:
        async with enrich_sem:
            await invoke_sql_phase(
                enrich_sql_fn(
                    state.db_schema,
                    raw_table,
                    archive_available=state.available_relation_map.get("address_archive_v2", False),
                    is_address_canon_available=state.is_address_canon_available,
                    has_evidence_alias_match=has_evidence_alias_match,
                    checksum_min=checksum_min,
                    checksum_max=checksum_max,
                    evidence_shards=evidence_shards,
                ),
                context=state.context,
                phase="entity-address-unified enriching raw",
                progress=SqlPhaseProgress(
                    run_id=state.run_id,
                    unit="shards",
                    done=enrich_progress_map["enriched_shards"],
                    total=enrich_shards,
                    message=f"enriching checksum range {checksum_min}..{checksum_max}",
                    emit_start=True,
                ),
            )
        if state.run_id:
            async with enrich_progress_lock:
                enrich_progress_map["enriched_shards"] += 1
                enqueue_progress(
                    run_id=state.run_id,
                    importer="entity-address-unified",
                    status="running",
                    phase="entity-address-unified enriching raw",
                    unit="shards",
                    done=enrich_progress_map["enriched_shards"],
                    total=enrich_shards,
                    message=f"enriched {enrich_progress_map['enriched_shards']}/{enrich_shards} raw shards",
                )

    await address_batches.gather(*(_enrich_shard(low, high) for low, high in checksum_ranges))


async def _has_built_raw_indexes_parallel(
    state: PipelineRunState,
    raw_table: str,
    group_index_sql: str,
) -> bool:
    """Build raw group and location_key indexes concurrently on ordinary live runs."""
    native_mod = unified_module()
    if state.serving_only_refresh or not post_stage_fast._can_use_fast_post_stage(native_mod):
        return False
    location_index_sql = (
        f"CREATE INDEX IF NOT EXISTS {stage_index_name(raw_table, 'location_key')} "
        f"ON {state.db_schema}.{raw_table} (location_key);"
    )
    index_settings = (("maintenance_work_mem", "4GB"), ("max_parallel_maintenance_workers", "4"))

    async def _run_raw_index(statement: str, phase: str, message: str, done: int) -> None:
        await invoke_sql_phase(
            statement,
            context=state.context,
            phase=phase,
            progress=SqlPhaseProgress(
                run_id=state.run_id,
                unit="indexes",
                done=done,
                total=2,
                message=message,
                emit_start=True,
                emit_done=True,
            ),
            execute=lambda stmt: preparation_admission.tuned_status(stmt, statement_settings=index_settings),
        )

    state.context["raw_location_key_index_skipped"] = False
    await address_batches.gather(
        _run_raw_index(
            group_index_sql,
            "entity-address-unified indexing raw groups",
            "indexing raw entity/location groups",
            0,
        ),
        _run_raw_index(
            location_index_sql,
            "entity-address-unified indexing raw location keys",
            "indexing raw location keys",
            1,
        ),
    )
    return True


async def _index_and_materialize_raw_stage(
    state: PipelineRunState,
    raw_table: str,
    *,
    aggregate_shards: int,
    aggregate_concurrency: int,
    checksum_ranges: list[tuple[int, int]],
    enrich_concurrency: int,
) -> None:
    native_mod = unified_module()
    if state.should_reuse_raw_stage:
        await address_batches.prepare_raw(native_mod, state.db_schema, raw_table)
    alias_ranges = await raw_alias_integrity_checksum_ranges(
        state.db_schema,
        raw_table,
        checksum_ranges,
        is_raw_stage_reused=(state.should_reuse_raw_stage or bool(state.context.get("raw_checksum_index_skipped"))),
    )
    await unified_override("_validate_raw_alias_integrity", validate_raw_alias_integrity)(
        state.db_schema,
        raw_table,
        is_address_canon_available=state.is_address_canon_available,
        checksum_ranges=alias_ranges or None,
        concurrency=enrich_concurrency,
        context=state.context,
        run_id=state.run_id,
    )
    for index_name in ("group_key", "aggregate_shard_group", "evidence_shard_group", "evidence_shard"):
        await invoke_sql_phase(
            f"DROP INDEX IF EXISTS {state.db_schema}.{stage_index_name(raw_table, index_name)};",
            context=state.context,
            phase="entity-address-unified preparing raw group index",
        )
    group_index_fn = unified_override("_raw_aggregate_group_index_sql", raw_aggregate_group_index_sql)
    group_index_sql = group_index_fn(
        state.db_schema,
        raw_table,
        aggregate_shards=aggregate_shards,
        is_address_canon_available=state.is_address_canon_available,
        inline_source_evidence=state.include_inline_source_evidence,
    )
    has_built_parallel = await _has_built_raw_indexes_parallel(state, raw_table, group_index_sql)
    if not has_built_parallel:
        await _run_sql_step(
            state,
            group_index_sql,
            "entity-address-unified indexing raw groups",
            "indexes",
            "indexing raw entity/location groups",
            done=0,
            total=2,
        )
    await _finish_raw_stage_aggregation(
        state,
        raw_table,
        aggregate_shards,
        aggregate_concurrency,
        has_location_key_index=has_built_parallel,
    )


async def _finish_raw_stage_aggregation(
    state: PipelineRunState,
    raw_table: str,
    aggregate_shards: int,
    aggregate_concurrency: int,
    *,
    has_location_key_index: bool = False,
) -> None:
    if state.serving_only_refresh:
        state.context["raw_location_key_index_skipped"] = True
    elif not has_location_key_index:
        state.context["raw_location_key_index_skipped"] = False
        await _run_sql_step(
            state,
            f"CREATE INDEX IF NOT EXISTS {stage_index_name(raw_table, 'location_key')} "
            f"ON {state.db_schema}.{raw_table} (location_key);",
            "entity-address-unified indexing raw location keys",
            "indexes",
            "indexing raw location keys",
            done=1,
            total=2,
        )
    await _run_sql_step(
        state,
        f"ANALYZE {state.db_schema}.{raw_table};",
        "entity-address-unified analyzing raw aggregate inputs",
        "tables",
        "analyzing raw aggregate inputs",
    )
    await preparation_admission.stage_status(f"TRUNCATE TABLE {state.db_schema}.{state.stage_table};")
    if state.run_id:
        unified_override("enqueue_live_progress", default_enqueue_live_progress)(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified aggregating",
            unit="shards",
            done=0,
            total=aggregate_shards,
            message=f"aggregating {aggregate_shards} shards",
        )
    await aggregate_batches.materialize(
        unified_module(),
        state.db_schema,
        state.stage_table,
        raw_table,
        dict(
            aggregate_shards=aggregate_shards,
            aggregate_concurrency=aggregate_concurrency,
            is_address_canon_available=state.is_address_canon_available,
            inline_source_evidence=state.include_inline_source_evidence,
        ),
        dict(context=state.context, run_id=state.run_id),
    )


def _resolve_enrich_shard_config(
    state: PipelineRunState,
    env_int_fn: Callable[..., int],
) -> tuple[int, int, list[tuple[int, int]]]:
    enrich_shards = env_int_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_ENRICH_SHARDS",
        unified_override("DEFAULT_ENRICH_SHARDS", DEFAULT_ENRICH_SHARDS),
        minimum=1,
    )
    state.context["enrich_shards"] = enrich_shards
    enrich_concurrency = min(
        env_int_fn(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_ENRICH_CONCURRENCY",
            unified_override("DEFAULT_ENRICH_CONCURRENCY", DEFAULT_ENRICH_CONCURRENCY),
            minimum=1,
        ),
        enrich_shards,
    )
    state.context["enrich_concurrency"] = enrich_concurrency
    checksum_ranges = integer_ranges(-(2**31), 2**31 - 1, enrich_shards) if enrich_shards > 1 else []
    return enrich_shards, enrich_concurrency, checksum_ranges


def _resolve_chunked_load_config(state: PipelineRunState) -> _ChunkedLoadConfig:
    env_int_fn = unified_override("_env_int", env_int)
    is_env_enabled_fn = unified_override("_is_env_enabled", is_env_enabled)
    source_concurrency = env_int_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SOURCE_CONCURRENCY",
        unified_override("DEFAULT_SOURCE_CONCURRENCY", DEFAULT_SOURCE_CONCURRENCY),
        minimum=1,
    )
    state.context["source_concurrency"] = source_concurrency
    aggregate_shards = env_int_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_SHARDS",
        unified_override("DEFAULT_AGGREGATE_SHARDS", DEFAULT_AGGREGATE_SHARDS),
        minimum=1,
    )
    state.context["aggregate_shards"] = aggregate_shards
    state.context["raw_group_index_profile"] = raw_group_index_profile()
    aggregate_concurrency = min(
        env_int_fn(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_CONCURRENCY",
            unified_override("DEFAULT_AGGREGATE_CONCURRENCY", DEFAULT_AGGREGATE_CONCURRENCY),
            minimum=1,
        ),
        aggregate_shards,
    )
    state.context["aggregate_concurrency"] = aggregate_concurrency
    include_inline = is_env_enabled_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_INLINE_SOURCE_EVIDENCE",
        unified_override("DEFAULT_INLINE_SOURCE_EVIDENCE", DEFAULT_INLINE_SOURCE_EVIDENCE),
    )
    state.include_inline_source_evidence = include_inline
    state.context["inline_source_evidence"] = include_inline
    if unified_override("_should_require_inline_evidence", should_require_inline_evidence)() and not include_inline:
        raise RuntimeError(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_INLINE_SOURCE_EVIDENCE requested, "
            "but inline source evidence is inactive "
            f"(partial_source_refresh={state.partial_source_refresh}, reuse_stage={state.should_reuse_stage}, "
            f"chunked_load={state.should_use_chunked_load})."
        )
    state.context["split_array_aggregates"] = is_env_enabled_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SPLIT_ARRAY_AGGREGATES",
        unified_override("DEFAULT_SPLIT_ARRAY_AGGREGATES", DEFAULT_SPLIT_ARRAY_AGGREGATES),
    )
    enrich_shards, enrich_concurrency, checksum_ranges = _resolve_enrich_shard_config(state, env_int_fn)
    return _ChunkedLoadConfig(
        source_concurrency=source_concurrency,
        aggregate_shards=aggregate_shards,
        aggregate_concurrency=aggregate_concurrency,
        enrich_shards=enrich_shards,
        enrich_concurrency=enrich_concurrency,
        checksum_ranges=checksum_ranges,
    )


async def _run_chunked_materialization(state: PipelineRunState) -> None:
    config = _resolve_chunked_load_config(state)
    if await has_materialized_via_rust_streaming(state):
        return
    raw_table = raw_stage_table_name(state.stage_table)
    state.raw_table = raw_table
    if state.should_reuse_raw_stage:
        await _reuse_raw_stage(state, raw_table)
    else:
        await _load_raw_stage_sources(state, raw_table, config.source_concurrency)
        await _enrich_raw_stage(
            state,
            raw_table,
            enrich_shards=config.enrich_shards,
            enrich_concurrency=config.enrich_concurrency,
            checksum_ranges=config.checksum_ranges,
            aggregate_shards=config.aggregate_shards,
        )
    await _index_and_materialize_raw_stage(
        state,
        raw_table,
        aggregate_shards=config.aggregate_shards,
        aggregate_concurrency=config.aggregate_concurrency,
        checksum_ranges=config.checksum_ranges,
        enrich_concurrency=config.enrich_concurrency,
    )


async def _run_reuse_materialized_stage(state: PipelineRunState) -> None:
    has_table_fn = unified_override("_has_table", has_table)
    raw_table: str | None = raw_stage_table_name(state.stage_table)
    if not await has_table_fn(state.db_schema, raw_table):
        raw_table = None
    state.raw_table = raw_table
    if state.run_id:
        stage_rows = state.context["reused_stage_rows"]
        unified_override("enqueue_live_progress", default_enqueue_live_progress)(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified reusing materialized stage",
            unit="rows",
            done=stage_rows,
            total=stage_rows,
            message=f"reusing {stage_rows:,} staged rows from {state.stage_table}",
        )


def _default_direct_materialize_clear_version_sql(db_schema: str, stage_table: str) -> str:
    return f"UPDATE {db_schema}.{stage_table} SET base_address_version = NULL::varchar;"


async def _run_direct_materialization(state: PipelineRunState) -> None:
    enqueue_progress = unified_override("enqueue_live_progress", default_enqueue_live_progress)
    prepared_phase_fn = unified_override("_run_prepared_source_phase", run_prepared_source_phase)
    materialize_sql_fn = unified_override("_materialize_sql", materialize_sql)
    clear_version_sql_fn = unified_override(
        "_direct_materialize_clear_version_sql", _default_direct_materialize_clear_version_sql
    )
    total_selects = len(state.source_selects)
    if state.run_id:
        enqueue_progress(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified materializing",
            unit="sources",
            done=0,
            total=total_selects,
            message="materializing sources",
        )
    await preparation_admission.stage_status(f"TRUNCATE TABLE {state.db_schema}.{state.stage_table};")
    await prepared_phase_fn(
        state.db_schema,
        "\nUNION ALL\n".join(select.strip() for select in state.source_selects),
        lambda prepared_select, **options: materialize_sql_fn(
            state.db_schema,
            state.stage_table,
            [prepared_select],
            is_address_canon_available=state.is_address_canon_available,
            **options,
        ),
        dict(
            context=state.context,
            run_id=state.run_id,
            phase="entity-address-unified materializing",
            unit="sources",
            done=0,
            total=total_selects,
            message="materializing sources",
            emit_start=True,
            emit_done=True,
        ),
        include_base_address_version=False,
        stage_table=state.stage_table,
    )
    await preparation_admission.stage_status(clear_version_sql_fn(state.db_schema, state.stage_table))
    if state.run_id:
        enqueue_progress(
            run_id=state.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified materialized",
            unit="sources",
            done=total_selects,
            total=total_selects,
            message="sources materialized",
        )


async def run_materialization_phase(state: PipelineRunState) -> None:
    """Execute chunked loading/aggregation, stage reuse, or direct materialization."""
    if state.should_use_chunked_load and not state.should_reuse_stage:
        await _run_chunked_materialization(state)
    elif state.should_use_chunked_load:
        await _run_reuse_materialized_stage(state)
    else:
        await _run_direct_materialization(state)

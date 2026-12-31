# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Partition-native zero-unnest rekeying and deferred indexing for LIST (source_id) overlays."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from types import SimpleNamespace
from typing import Any

from process import provider_directory_address_batch as overlay_batch
from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast
from process import provider_directory_address_overlay_archive as overlay_archive
from process import provider_directory_address_overlay_partitioning as overlay_partitioning
from process import provider_directory_address_overlay_rekey as overlay_rekey
from process import provider_directory_address_overlay_rekey_partitioned as overlay_rekey_part
from process import provider_directory_address_overlay_role_parallel as role_parallel
from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops
from process import provider_directory_address_overlay_verify as overlay_verify
from process import provider_directory_artifact_bundle_preparation as bundle_prep
from process import provider_directory_cms_preparation as cms_prep
from process.control_cancel import ImportCancelledError
from process.provider_directory_address_overlay_collapse import (
    OVERLAY_MEMBER_COLUMN,
    REKEY_CONTENT_KEY_COLUMNS,
    singleton_resource_guard_sql,
)

LOGGER = logging.getLogger(__name__)
_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f]+-[0-9A-Fa-f]+-[0-9]+$")
_DISABLE_COORDINATOR_TIMEOUTS_SQL = (
    "SELECT set_config('idle_in_transaction_session_timeout', '0', true), "
    "CASE WHEN current_setting('transaction_timeout', true) IS NOT NULL "
    "THEN set_config('transaction_timeout', '0', true) END"
)


@dataclass(frozen=True)
class _RekeyWorkerConfig:
    max_workers: int
    work_mem: str
    gather_workers: int
    index_concurrency: int
    index_workers: int


@dataclass
class _RekeyBuildState:
    schema: str
    stage_table: str
    stage_ref: str
    owner_run_id: str | None
    config: _RekeyWorkerConfig
    is_parent_created: bool = False
    is_cutover_started: bool = False
    created_leaves: list[str] = field(default_factory=list)
    attached_leaves: set[str] = field(default_factory=set)
    final_specs: list[overlay_partitioning.OverlayPartitionSpec] = field(default_factory=list)
    colliding_rows_total: int = 0
    total_rows_written: int = 0
    leaf_index_seconds: float = 0.0
    leaf_analyze_seconds: float = 0.0
    index_semaphore: asyncio.Semaphore | None = None


@dataclass(frozen=True)
class _RekeySqlOptions:
    batch_relation: str | None
    archive_refs: tuple[str, str] | None
    source_bound_values: tuple[str, ...] | None = None
    include_tableoid: bool = False
    published_at_fallback_sql: str = "now()"
    exclude_null_address_key: bool = False


@dataclass(frozen=True)
class _LeafCtasContext:
    target_ref: str
    baseline: overlay_verify.OverlayIntegrityBaseline
    batch_relation: str | None
    published_at_sql: str
    storage_clause: str
    can_split: bool
    snapshot_id: str | None
    cancel_check: Any


@dataclass(frozen=True)
class _Phase3Report:
    countries_normalized: int
    alias_metrics: dict[str, int]
    archive_missing: dict[str, Any]
    hydrate_metrics: dict[str, int]
    ctas_wall: float
    verify_seconds: float
    stage_storage: dict[str, int]
    orphan_cleanup: dict[str, int]
    materializer: str
    candidate: overlay_verify.OverlayIntegrityBaseline
    verification: dict[str, Any]
    sample_fingerprint: overlay_verify.OverlaySampleFingerprint | None = None


def configured_rekey_worker_settings(fhir: Any = None) -> _RekeyWorkerConfig:
    """Resolve bounded concurrency and planner settings for partitioned rekey builds."""
    base_cfg = overlay_rekey_part.configured_compact_worker_settings(fhir)
    return _RekeyWorkerConfig(
        max_workers=base_cfg.max_workers,
        work_mem=base_cfg.work_mem,
        gather_workers=base_cfg.gather_workers,
        index_concurrency=base_cfg.index_concurrency,
        index_workers=base_cfg.index_workers,
    )


def _format_published_at_literal(ts_value: Any) -> str:
    if not isinstance(ts_value, datetime):
        raise RuntimeError(f"address_overlay_rekey_invalid_published_at:{type(ts_value).__name__}")
    return f"TIMESTAMP '{ts_value.isoformat(sep=' ')}'"


def _overlay_filter_clause(bound_values: Sequence[str] | None, *, include_tableoid: bool) -> str:
    if not include_tableoid or not bound_values:
        return ""
    bound_sql = overlay_partitioning.format_list_bound_values_sql(bound_values)
    return f" WHERE overlay.source_id IN ({bound_sql})"


def _rekey_projected_source_sql(
    fhir: Any,
    schema: str,
    source_rel_ref: str,
    options: _RekeySqlOptions,
    *,
    include_members: bool,
    include_physical_ids: bool,
) -> str:
    state_input = "COALESCE(NULLIF(overlay.state_name, ''), overlay.state_code)"
    country_input = fhir._country_restore_default_us_sql("overlay.country_code")
    batch_exprs = overlay_rekey._rekey_batch_expressions(
        fhir, fhir._q(schema), state_input, country_input, options.batch_relation
    )
    physical_cols = "overlay.tableoid AS input_tableoid, overlay.ctid AS input_ctid, " if include_physical_ids else ""
    outer_physical_cols = "rekeyed.input_tableoid, rekeyed.input_ctid, " if include_physical_ids else ""
    member_col = f", overlay.{OVERLAY_MEMBER_COLUMN}" if include_members else ""
    outer_member_col = f", rekeyed.{OVERLAY_MEMBER_COLUMN}" if include_members else ""
    where_sql = _overlay_filter_clause(options.source_bound_values, include_tableoid=options.include_tableoid)
    inner_sql = (
        f"SELECT {physical_cols}"
        "overlay.source_record_id, overlay.source_id, overlay.last_seen_run_id, "
        "overlay.resource_type, overlay.resource_id, overlay.npi, "
        f"{batch_exprs.address_key_expr} AS address_key, "
        "overlay.first_line, overlay.second_line, overlay.city_name, overlay.state_name, "
        f"{batch_exprs.state_code_expr} AS state_code, overlay.postal_code, "
        f"{country_input}::varchar AS country_code, "
        "overlay.telephone_number, overlay.fax_number, overlay.phone_number, "
        "overlay.fax_number_digits, overlay.lat, overlay.long, "
        f"{batch_exprs.formatted_address_expr} AS formatted_address, "
        f"{overlay_rekey.ADDRESS_FORMAT_VERSION}::smallint AS formatted_address_version, "
        f"'{overlay_rekey.ADDRESS_FORMAT_SOURCE}'::varchar AS formatted_address_source, "
        f"overlay.address_precision, COALESCE(overlay.is_telehealth_only, false) AS is_telehealth_only, "
        f"overlay.source_updated_at, overlay.published_at{member_col} "
        f"FROM {source_rel_ref} AS overlay {batch_exprs.batch_join_sql}{where_sql}"
    )
    return (
        f"(SELECT {outer_physical_cols}"
        "rekeyed.source_record_id, rekeyed.source_id, rekeyed.last_seen_run_id, "
        "rekeyed.resource_type, rekeyed.resource_id, rekeyed.npi, rekeyed.address_key, "
        "rekeyed.first_line, rekeyed.second_line, rekeyed.city_name, rekeyed.state_name, "
        "rekeyed.state_code, rekeyed.postal_code, rekeyed.country_code, "
        "rekeyed.telephone_number, rekeyed.fax_number, rekeyed.phone_number, "
        "rekeyed.fax_number_digits, rekeyed.lat, rekeyed.long, rekeyed.formatted_address, "
        "rekeyed.formatted_address_version, rekeyed.formatted_address_source, rekeyed.address_precision, "
        "BOOL_AND(rekeyed.is_telehealth_only) OVER ("
        "PARTITION BY rekeyed.source_id, rekeyed.npi, rekeyed.address_key"
        ") AS is_telehealth_only, "
        f"rekeyed.source_updated_at, rekeyed.published_at{outer_member_col} "
        f"FROM ({inner_sql}) AS rekeyed) AS src"
    )


def _input_tid_match_sql(*, include_tableoid: bool) -> str:
    if include_tableoid:
        return "ct.src_tableoid = src.input_tableoid AND ct.src_tid = src.input_ctid"
    return "ct.src_tid = src.input_ctid"


def rekey_colliding_tids_create_sql(
    fhir: Any,
    schema: str,
    colliding_ref: str,
    source_rel_ref: str,
    options: _RekeySqlOptions,
) -> str:
    """Create an unlogged relation of projected physical TIDs belonging to colliding rekey groups."""
    projected = _rekey_projected_source_sql(
        fhir, schema, source_rel_ref, options, include_members=False, include_physical_ids=True
    )
    group_cols = ", ".join(f"src.{col}" for col in REKEY_CONTENT_KEY_COLUMNS)
    guard_sql = singleton_resource_guard_sql("src")
    tableoid_select = "src.input_tableoid AS src_tableoid, " if options.include_tableoid else ""
    tableoid_group = ", src.input_tableoid" if options.include_tableoid else ""
    return (
        f"CREATE UNLOGGED TABLE {colliding_ref} WITH (autovacuum_enabled = false) AS "
        f"SELECT {tableoid_select}unnest(ARRAY_AGG(src.input_ctid)) AS src_tid "
        f"FROM {projected} "
        "WHERE src.address_key IS NOT NULL "
        f"GROUP BY {group_cols}, {guard_sql}{tableoid_group} "
        "HAVING COUNT(*) > 1;"
    )


def _rekey_phase2_archive_expressions(archive_refs: tuple[str, str] | None) -> tuple[str, str, str, str]:
    """Pre-fill premise keys in Phase 2 while deferring archive coordinate fills to Phase 3."""
    archive_join_sql, _lat_expr, _long_expr, premise_expr = overlay_rekey._rekey_archive_expressions(archive_refs)
    return archive_join_sql, "stage_row.lat", "stage_row.long", premise_expr


def rekey_non_colliding_select_sql(
    fhir: Any,
    schema: str,
    source_rel_ref: str,
    options: _RekeySqlOptions,
    *,
    colliding_ref: str | None = None,
) -> str:
    """Build typed rekey SELECT emitting non-colliding rows raw and collapsing colliding TIDs."""
    src_cols = ", ".join(f"src.{col}" for col in REKEY_CONTENT_KEY_COLUMNS)
    outer_cols = ", ".join(f"grouped.{col}" for col in REKEY_CONTENT_KEY_COLUMNS)
    projected = _rekey_projected_source_sql(
        fhir, schema, source_rel_ref, options, include_members=True, include_physical_ids=colliding_ref is not None
    )
    null_guard = "WHERE src.address_key IS NOT NULL" if options.exclude_null_address_key else ""
    if colliding_ref is None:
        collapsed_sql = (
            f"SELECT src.source_record_id, {src_cols}, src.resource_id, "
            f"src.source_updated_at, src.published_at, src.{OVERLAY_MEMBER_COLUMN} "
            f"FROM {projected} {null_guard}"
        )
    else:
        ct_match = _input_tid_match_sql(include_tableoid=options.include_tableoid)
        direct_where = (
            f"WHERE src.address_key IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {colliding_ref} AS ct WHERE {ct_match})"
            if options.exclude_null_address_key
            else f"WHERE NOT EXISTS (SELECT 1 FROM {colliding_ref} AS ct WHERE {ct_match})"
        )
        direct_branch = (
            f"SELECT src.source_record_id, {src_cols}, src.resource_id, "
            f"src.source_updated_at, src.published_at, src.{OVERLAY_MEMBER_COLUMN} "
            f"FROM {projected} {direct_where}"
        )
        colliding_source = f"(SELECT src.* FROM {projected} JOIN {colliding_ref} AS ct ON {ct_match}) AS src"
        collapse_branch = overlay_rekey._collapsed_existing_members_sql(colliding_source, src_cols, outer_cols)
        collapsed_sql = f"({direct_branch}) UNION ALL ({collapse_branch})"
    archive_join_sql, lat_expr, long_expr, premise_expr = _rekey_phase2_archive_expressions(options.archive_refs)
    return overlay_rekey._typed_overlay_select_sql(
        collapsed_sql,
        archive_join_sql=archive_join_sql,
        premise_expr=premise_expr,
        lat_expr=lat_expr,
        long_expr=long_expr,
        exclude_null_address_key=options.exclude_null_address_key,
        published_at_fallback_sql=options.published_at_fallback_sql,
    )


def rekey_fallback_select_sql(
    fhir: Any,
    schema: str,
    source_rel_ref: str,
    options: _RekeySqlOptions,
    *,
    has_existing_members: bool = True,
) -> str:
    """Build typed rekey SELECT using full grouping for singleton or ineligible inputs."""
    projected = _rekey_projected_source_sql(
        fhir, schema, source_rel_ref, options, include_members=has_existing_members, include_physical_ids=False
    )
    collapsed_sql = overlay_rekey._collapsed_group_select_sql(
        projected,
        content_key_columns=REKEY_CONTENT_KEY_COLUMNS,
        has_existing_members=has_existing_members,
    )
    archive_join_sql, lat_expr, long_expr, premise_expr = _rekey_phase2_archive_expressions(options.archive_refs)
    return overlay_rekey._typed_overlay_select_sql(
        collapsed_sql,
        archive_join_sql=archive_join_sql,
        premise_expr=premise_expr,
        lat_expr=lat_expr,
        long_expr=long_expr,
        exclude_null_address_key=options.exclude_null_address_key,
        published_at_fallback_sql=options.published_at_fallback_sql,
    )


def resolve_phase2_snapshot_workers(
    fhir: Any,
    config: _RekeyWorkerConfig,
    leaf_count: int,
    *,
    is_sequential: bool,
) -> tuple[bool, int]:
    """Reserve lock, heartbeat, and exporter connections before enabling snapshot parallelism."""
    if is_sequential or leaf_count <= 1:
        return False, 1
    total_capacity = overlay_verify._raw_pool_total_capacity(fhir)
    if total_capacity is not None and total_capacity < 5:
        return False, 1
    if total_capacity is None:
        return True, max(1, config.max_workers)
    return True, max(1, min(config.max_workers, total_capacity - 3))


@asynccontextmanager
async def _exported_rekey_snapshot(fhir: Any, target_ref: str, *, enabled: bool) -> AsyncIterator[str | None]:
    if not enabled:
        yield None
        return
    async with fhir.db.acquire_driver() as coord_conn:
        async with coord_conn.transaction(isolation="repeatable_read", readonly=True):
            await coord_conn.execute(_DISABLE_COORDINATOR_TIMEOUTS_SQL)
            await coord_conn.fetchval(f"SELECT 1 FROM {target_ref} LIMIT 0;")
            snapshot_id = str(await coord_conn.fetchval("SELECT pg_export_snapshot();") or "")
            if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
                raise RuntimeError(f"address_overlay_rekey_invalid_snapshot_id:{snapshot_id!r}")
            yield snapshot_id


def _choose_disjoint_leaf_suffix(live_partitions: Sequence[Any]) -> str:
    live_suffixes = {part.leaf_name.rsplit("_", 1)[-1] for part in live_partitions if "_" in part.leaf_name}
    while True:
        candidate_suffix = os.urandom(4).hex()
        if candidate_suffix not in live_suffixes:
            return candidate_suffix


async def _assert_batch_no_null_keys(fhir: Any, schema: str, batch_relation: str | None) -> None:
    if batch_relation is None:
        return
    qschema = fhir._q(schema)
    null_count = int(
        await fhir.db.scalar(
            f"SELECT COUNT(*)::bigint FROM {batch_relation} AS bf "
            "WHERE (CASE WHEN bf.native_fields IS NOT NULL "
            "THEN bf.native_fields->>'address_key' "
            f"ELSE {qschema}.addr_key_v1("
            "bf.first_line, bf.second_line, bf.city_name, bf.state_name, bf.postal_code, bf.country_code"
            ")::text END) IS NULL;"
        )
        or 0
    )
    if null_count > 0:
        raise RuntimeError(f"address_overlay_rekey_null_computed_address_keys:{null_count}")


async def _apply_rekey_phase2_settings(fhir: Any, config: _RekeyWorkerConfig, snapshot_id: str | None) -> None:
    if snapshot_id is not None:
        if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
            raise RuntimeError(f"address_overlay_rekey_invalid_snapshot_id:{snapshot_id!r}")
        await fhir.db.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
        await fhir.db.status(f"SET TRANSACTION SNAPSHOT '{snapshot_id}';")
    if not role_parallel._is_admitted_overlay_build(fhir):
        await fhir.db.status("SET LOCAL enable_incremental_sort = off;")
        await fhir.db.status(f"SET LOCAL work_mem = '{config.work_mem}';")
        await fhir.db.status(f"SET LOCAL max_parallel_workers_per_gather = {config.gather_workers};")


async def _create_rekey_leaf_collision_split(
    fhir: Any,
    state: _RekeyBuildState,
    plan: overlay_rekey_part._LeafSourcePlan,
    options: _RekeySqlOptions,
    leaf_ctx: _LeafCtasContext,
    temp_leaf_name: str,
) -> tuple[int, int]:
    colliding_table = fhir._address_overlay_stage_table_name(state.owner_run_id)
    colliding_ref = fhir._unscoped_qt(state.schema, colliding_table)
    temp_leaf_ref = fhir._qt(state.schema, temp_leaf_name)
    constraints_sql = overlay_rekey_part._combined_leaf_constraints_sql(
        fhir, state.schema, temp_leaf_name, plan.spec.bound_values
    )
    async with fhir.db.transaction():
        if leaf_ctx.snapshot_id is None:
            await fhir.db.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
        await _apply_rekey_phase2_settings(fhir, state.config, leaf_ctx.snapshot_id)
        await fhir.db.status(
            rekey_colliding_tids_create_sql(fhir, state.schema, colliding_ref, plan.source_rel_ref, options)
        )
        colliding_rows = int(await fhir.db.scalar(f"SELECT COUNT(*)::bigint FROM {colliding_ref};") or 0)
        if colliding_rows > 0:
            await fhir.db.status(f"ANALYZE {colliding_ref};")
            active_colliding: str | None = colliding_ref
        else:
            await fhir.db.status(f"DROP TABLE IF EXISTS {colliding_ref};")
            active_colliding = None
        select_sql = rekey_non_colliding_select_sql(
            fhir, state.schema, plan.source_rel_ref, options, colliding_ref=active_colliding
        )
        create_sql = (
            f"CREATE {leaf_ctx.storage_clause}TABLE {temp_leaf_ref} WITH (autovacuum_enabled = false) AS {select_sql};"
        )
        rows_written = fhir._coerce_rowcount(await fhir.db.status(create_sql))
        await fhir.db.status(constraints_sql)
        if active_colliding is not None:
            await fhir.db.status(f"DROP TABLE IF EXISTS {colliding_ref};")
        return rows_written, colliding_rows


async def _create_rekey_leaf_fallback(
    fhir: Any,
    state: _RekeyBuildState,
    plan: overlay_rekey_part._LeafSourcePlan,
    options: _RekeySqlOptions,
    leaf_ctx: _LeafCtasContext,
    temp_leaf_name: str,
) -> int:
    temp_leaf_ref = fhir._qt(state.schema, temp_leaf_name)
    select_sql = rekey_fallback_select_sql(
        fhir,
        state.schema,
        plan.source_rel_ref,
        options,
        has_existing_members=leaf_ctx.baseline.has_existing_members,
    )
    create_sql = (
        f"CREATE {leaf_ctx.storage_clause}TABLE {temp_leaf_ref} WITH (autovacuum_enabled = false) AS {select_sql};"
    )
    constraints_sql = overlay_rekey_part._combined_leaf_constraints_sql(
        fhir, state.schema, temp_leaf_name, plan.spec.bound_values
    )
    async with cms_prep.active_nonprofile_sql_transaction(fhir), fhir.db.transaction():
        await _apply_rekey_phase2_settings(fhir, state.config, leaf_ctx.snapshot_id)
        rows_written = fhir._coerce_rowcount(await fhir.db.status(create_sql))
        await fhir.db.status(constraints_sql)
    return rows_written


async def _build_single_rekey_leaf(
    fhir: Any,
    state: _RekeyBuildState,
    plan: overlay_rekey_part._LeafSourcePlan,
    leaf_ctx: _LeafCtasContext,
) -> tuple[overlay_partitioning.OverlayPartitionSpec, str]:
    if leaf_ctx.cancel_check is not None:
        await leaf_ctx.cancel_check()
    temp_leaf_name = fhir._address_overlay_stage_table_name(state.owner_run_id)
    state.created_leaves.append(temp_leaf_name)
    options = _RekeySqlOptions(
        batch_relation=leaf_ctx.batch_relation,
        archive_refs=overlay_batch._ARCHIVE.get(),
        source_bound_values=plan.spec.bound_values,
        include_tableoid=plan.include_tableoid,
        published_at_fallback_sql=leaf_ctx.published_at_sql,
        exclude_null_address_key=False,
    )
    if leaf_ctx.can_split:
        rows_written, colliding_rows = await _create_rekey_leaf_collision_split(
            fhir, state, plan, options, leaf_ctx, temp_leaf_name
        )
    else:
        rows_written = await _create_rekey_leaf_fallback(fhir, state, plan, options, leaf_ctx, temp_leaf_name)
        colliding_rows = 0
    state.total_rows_written += rows_written
    state.colliding_rows_total += colliding_rows
    return plan.spec, temp_leaf_name


async def _run_rekey_leaf_ctas_phase(
    fhir: Any,
    state: _RekeyBuildState,
    plans: Sequence[overlay_rekey_part._LeafSourcePlan],
    leaf_ctx: _LeafCtasContext,
    *,
    is_sequential: bool,
) -> list[tuple[overlay_partitioning.OverlayPartitionSpec, str]]:
    if not plans:
        return []
    use_snapshot, phase2_workers = resolve_phase2_snapshot_workers(
        fhir, state.config, len(plans), is_sequential=is_sequential
    )
    async with _exported_rekey_snapshot(fhir, leaf_ctx.target_ref, enabled=use_snapshot) as snapshot_id:
        active_ctx = _LeafCtasContext(
            target_ref=leaf_ctx.target_ref,
            baseline=leaf_ctx.baseline,
            batch_relation=leaf_ctx.batch_relation,
            published_at_sql=leaf_ctx.published_at_sql,
            storage_clause=leaf_ctx.storage_clause,
            can_split=leaf_ctx.can_split,
            snapshot_id=snapshot_id,
            cancel_check=leaf_ctx.cancel_check,
        )
        if phase2_workers <= 1:
            return [await _build_single_rekey_leaf(fhir, state, plan, active_ctx) for plan in plans]
        return await _run_parallel_leaf_ctas(fhir, state, plans, active_ctx, phase2_workers)


async def _run_parallel_leaf_ctas(
    fhir: Any,
    state: _RekeyBuildState,
    plans: Sequence[overlay_rekey_part._LeafSourcePlan],
    leaf_ctx: _LeafCtasContext,
    phase2_workers: int,
) -> list[tuple[overlay_partitioning.OverlayPartitionSpec, str]]:
    leaf_semaphore = asyncio.Semaphore(phase2_workers)
    built_leaves: list[tuple[overlay_partitioning.OverlayPartitionSpec, str] | None] = [None] * len(plans)
    tasks: list[asyncio.Task[Any]] = []

    async def _run_one(idx: int, plan: overlay_rekey_part._LeafSourcePlan) -> None:
        async with leaf_semaphore:
            built_leaves[idx] = await _build_single_rekey_leaf(fhir, state, plan, leaf_ctx)

    try:
        async with asyncio.TaskGroup() as group:
            for idx, plan in enumerate(plans):
                tasks.append(group.create_task(_run_one(idx, plan)))
    except ExceptionGroup as exc_group:
        cancelled_exc = overlay_rekey_part._unwrap_import_cancelled(exc_group)
        if cancelled_exc is not None:
            raise cancelled_exc from exc_group
        raise
    if any(task.cancelled() for task in tasks) or any(entry is None for entry in built_leaves):
        raise asyncio.CancelledError("overlay_rekey_leaf_ctas_cancelled")
    return [entry for entry in built_leaves if entry is not None]


async def _attach_unindexed_leaves(
    fhir: Any,
    state: _RekeyBuildState,
    built_leaves: Sequence[tuple[overlay_partitioning.OverlayPartitionSpec, str]],
    cancel_check: Any,
) -> None:
    for spec, temp_leaf_name in built_leaves:
        if cancel_check is not None:
            await cancel_check()
        temp_leaf_ref = fhir._qt(state.schema, temp_leaf_name)
        bound_sql = overlay_partitioning.format_list_bound_values_sql(spec.bound_values)
        async with cms_prep.active_nonprofile_sql_transaction(fhir), fhir.db.transaction():
            await fhir.db.status(
                f"ALTER TABLE {state.stage_ref} ATTACH PARTITION {temp_leaf_ref} FOR VALUES IN ({bound_sql});"
            )
            index_count = int(
                await fhir.db.scalar(
                    "SELECT COUNT(*)::bigint FROM pg_catalog.pg_index WHERE indrelid = to_regclass(:rel);",
                    rel=temp_leaf_ref,
                )
                or 0
            )
            if index_count != 0:
                raise RuntimeError(f"address_overlay_rekey_unexpected_leaf_indexes:{temp_leaf_name}:{index_count}")
            if spec.leaf_name != temp_leaf_name:
                await fhir.db.status(f"ALTER TABLE {temp_leaf_ref} RENAME TO {fhir._q(spec.leaf_name)};")
        state.attached_leaves.add(temp_leaf_name)
        state.final_specs.append(spec)


async def _assert_pre_archive_boundaries(
    fhir: Any,
    ctx: Any,
    state: _RekeyBuildState,
    specs: Sequence[overlay_partitioning.OverlayPartitionSpec],
    baseline: overlay_verify.OverlayIntegrityBaseline,
) -> None:
    expected_bounds = sorted((spec.leaf_name, tuple(sorted(spec.bound_values))) for spec in specs)
    live_parts = await overlay_partitioning.read_live_overlay_partition_catalog(fhir, state.schema, state.stage_table)
    observed_bounds = sorted((part.leaf_name, tuple(sorted(part.bound_values))) for part in live_parts)
    if observed_bounds != expected_bounds:
        raise RuntimeError(f"address_overlay_rekey_stage_bounds_mismatch:{state.stage_table}")
    if baseline.null_address_key_count == 0:
        member_count = int(
            await fhir.db.scalar(
                f"SELECT COALESCE(SUM(COALESCE(cardinality({OVERLAY_MEMBER_COLUMN}), 1)), 0)::bigint "
                f"FROM {state.stage_ref};"
            )
            or 0
        )
        if member_count < baseline.expanded_member_count:
            raise RuntimeError(
                f"address_overlay_rekey_null_computed_address_keys_member_loss:{member_count}<{baseline.expanded_member_count}"
            )
    if ctx.cancel_check is not None:
        await ctx.cancel_check()
    fence_stage = SimpleNamespace(
        schema=ctx.schema,
        target_relation=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        build_fence=ctx.build_fence,
    )
    async with fhir.db.transaction():
        await bundle_prep.assert_artifact_build_fence(fhir, fence_stage)


async def _normalize_stage_countries(
    fhir: Any,
    state: _RekeyBuildState,
    *,
    is_sequential: bool,
    cancel_check: Any = None,
) -> int:
    if not state.final_specs:
        return 0
    if is_sequential or len(state.final_specs) == 1:
        total = 0
        for spec in state.final_specs:
            if cancel_check is not None:
                await cancel_check()
            async with cms_prep.active_nonprofile_sql_transaction(fhir):
                total += await fhir._normalize_address_overlay_stage_countries(fhir._qt(state.schema, spec.leaf_name))
        return total
    worker_limit = min(state.config.max_workers, len(state.final_specs))
    semaphore = asyncio.Semaphore(worker_limit)
    counts: list[int] = [0] * len(state.final_specs)
    tasks: list[asyncio.Task[Any]] = []

    async def _normalize_one(idx: int, leaf_name: str) -> None:
        async with semaphore:
            if cancel_check is not None:
                await cancel_check()
            counts[idx] = await fhir._normalize_address_overlay_stage_countries(fhir._qt(state.schema, leaf_name))

    try:
        async with asyncio.TaskGroup() as group:
            for idx, spec in enumerate(state.final_specs):
                tasks.append(group.create_task(_normalize_one(idx, spec.leaf_name)))
    except ExceptionGroup as exc_group:
        cancelled_exc = overlay_rekey_part._unwrap_import_cancelled(exc_group)
        if cancelled_exc is not None:
            raise cancelled_exc from exc_group
        raise
    if any(task.cancelled() for task in tasks):
        raise asyncio.CancelledError("overlay_rekey_normalize_cancelled")
    return sum(counts)


async def _execute_alias_violation_and_rewrite(
    fhir: Any, schema: str, stage_ref: str, aliases: str, archive: str
) -> tuple[int, int]:
    violation = await fhir._address_overlay_alias_violation(schema, stage_ref, aliases, archive)
    if violation:
        raise RuntimeError(
            "provider-directory address alias integrity violation: "
            f"kind={violation.violation_kind} source={violation.source_address_key} "
            f"target={violation.target_address_key}"
        )
    materialized, residual = await overlay_alias_fast.rewrite_address_overlay_alias_rows(
        fhir, stage_ref, aliases, archive, schema=schema, defer_archive_fields=True
    )
    if residual:
        raise RuntimeError("provider-directory address alias materialization left active source keys")
    return materialized, residual


async def _materialize_partitioned_rekey_aliases(
    fhir: Any,
    schema: str,
    stage_ref: str,
    *,
    expected_generation: int | None,
    is_sequential: bool,
) -> dict[str, int]:
    from process.ext import address_alias_sql

    aliases = fhir._qt(schema, address_alias_sql.ADDRESS_ALIAS_TABLE)
    archive = fhir._qt(schema, "address_archive_v2")
    generation = await fhir._address_alias_generation(schema)
    if expected_generation is not None and generation != expected_generation:
        raise RuntimeError(f"address_overlay_rekey_alias_generation_changed:{generation}!={expected_generation}")
    count_sql = (
        f"SELECT count(*) FROM {stage_ref} AS stage_row "
        f"JOIN {aliases} AS active ON active.source_address_key = stage_row.address_key AND active.revoked_at IS NULL;"
    )
    if not is_sequential:
        async with fhir.db.transaction():
            await fhir.db.status("SET LOCAL work_mem = '256MB';")
            await fhir.db.status("SET LOCAL max_parallel_workers_per_gather = 8;")
            alias_candidates = int(await fhir.db.scalar(count_sql) or 0)
        if alias_candidates == 0:
            return {
                "address_alias_generation": generation,
                "alias_candidates": 0,
                "aliases_materialized": 0,
                "alias_residual_source_keys": 0,
            }
        materialized, residual = await _execute_alias_violation_and_rewrite(fhir, schema, stage_ref, aliases, archive)
    else:
        async with cms_prep.active_nonprofile_sql_transaction(fhir):
            alias_candidates = int(await fhir.db.scalar(count_sql) or 0)
            materialized, residual = (
                (0, 0)
                if alias_candidates == 0
                else await _execute_alias_violation_and_rewrite(fhir, schema, stage_ref, aliases, archive)
            )
    return {
        "address_alias_generation": generation,
        "alias_candidates": alias_candidates,
        "aliases_materialized": materialized,
        "alias_residual_source_keys": residual,
    }


async def _run_hydrated_stage_parent(
    fhir: Any,
    schema: str,
    stage_ref: str,
    *,
    is_sequential: bool,
) -> dict[str, int]:
    if is_sequential:
        has_outer_tx = overlay_alias_fast._has_outer_transaction(fhir)
        admitted_tx = (
            cms_prep.active_nonprofile_sql_transaction(fhir)
            if has_outer_tx
            else cms_prep.active_nonprofile_sql_transaction(fhir, use_repeatable_read=True)
        )
        async with admitted_tx:
            if overlay_alias_fast._uses_real_database(fhir) and not overlay_alias_fast._has_outer_transaction(fhir):
                async with fhir.db.transaction():
                    await fhir.db.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
                    return await fhir._hydrate_address_overlay_stage_from_archive(schema, stage_ref, source_ids=None)
            return await fhir._hydrate_address_overlay_stage_from_archive(schema, stage_ref, source_ids=None)
    async with fhir.db.transaction():
        await fhir.db.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
        await fhir.db.status("SET LOCAL work_mem = '512MB';")
        await fhir.db.status("SET LOCAL max_parallel_workers_per_gather = 8;")
        return await fhir._hydrate_address_overlay_stage_from_archive(schema, stage_ref, source_ids=None)


async def _hydrate_stage_parent_once(
    fhir: Any,
    schema: str,
    stage_ref: str,
    *,
    is_sequential: bool,
) -> dict[str, int]:
    await fhir.overlay_keys.report_step("hydrating premise keys, labels and coordinates")
    owner_run_id, _reporter = fhir.overlay_keys._BUILD_SCOPE.get()
    with fhir.overlay_keys.build_scope(owner_run_id, None):
        return await _run_hydrated_stage_parent(fhir, schema, stage_ref, is_sequential=is_sequential)


async def _freeze_stage_and_clear_leaf_reads(fhir: Any, state: _RekeyBuildState) -> None:
    from process import provider_directory_address_overlay_schema as overlay_schema
    from process.native_publication_read_access import _clear_read_grants
    from process.provider_directory_projection_stage import _copy_driver

    if not overlay_schema._has_transactional_alter_support(fhir.db):
        return
    await bundle_prep.freeze_artifact_stage(fhir, state.schema, state.stage_table)
    async with fhir.db.transaction() as session:
        driver = await _copy_driver(session)
        for spec in state.final_specs:
            await _clear_read_grants(driver, fhir._qt(state.schema, spec.leaf_name))


async def _build_and_attach_deferred_indexes(
    fhir: Any,
    state: _RekeyBuildState,
    *,
    is_sequential: bool,
    cancel_check: Any = None,
) -> None:
    index_started = time.monotonic()
    state.index_semaphore = None if is_sequential else asyncio.Semaphore(state.config.index_concurrency)
    await _build_all_leaf_indexes(fhir, state, is_sequential=is_sequential, cancel_check=cancel_check)
    parent_by_role = overlay_partitioning.overlay_partition_index_statements_by_role(
        fhir, state.schema, state.stage_table, if_not_exists=False, only=True
    )
    for role, statement in parent_by_role.items():
        if cancel_check is not None:
            await cancel_check()
        async with cms_prep.active_nonprofile_sql_transaction(fhir):
            await fhir.db.status(statement)
            parent_idx_ref = fhir._qt(state.schema, fhir._address_overlay_index_name(state.stage_table, role))
            for spec in state.final_specs:
                if cancel_check is not None:
                    await cancel_check()
                leaf_idx_ref = fhir._qt(state.schema, fhir._address_overlay_index_name(spec.leaf_name, role))
                await fhir.db.status(f"ALTER INDEX {parent_idx_ref} ATTACH PARTITION {leaf_idx_ref};")
    state.leaf_index_seconds = round(time.monotonic() - index_started, 3)
    if not await overlay_partitioning.has_exact_partitioned_overlay_indexes(fhir, state.stage_ref):
        raise RuntimeError(f"address_overlay_rekey_indexes_invalid:{state.stage_ref}")
    await _assert_parent_index_attachment_topology(
        fhir, state.schema, state.stage_table, [spec.leaf_name for spec in state.final_specs]
    )
    analyze_started = time.monotonic()
    for spec in state.final_specs:
        if cancel_check is not None:
            await cancel_check()
        async with cms_prep.active_nonprofile_sql_transaction(fhir):
            await fhir.db.status(f"ANALYZE {fhir._qt(state.schema, spec.leaf_name)};")
    if cancel_check is not None:
        await cancel_check()
    async with cms_prep.active_nonprofile_sql_transaction(fhir):
        await fhir.db.status(f"ANALYZE ONLY {state.stage_ref};")
    state.leaf_analyze_seconds = round(time.monotonic() - analyze_started, 3)


async def _build_all_leaf_indexes(
    fhir: Any,
    state: _RekeyBuildState,
    *,
    is_sequential: bool,
    cancel_check: Any = None,
) -> None:
    if not state.final_specs:
        return
    if is_sequential:
        for spec in state.final_specs:
            if cancel_check is not None:
                await cancel_check()
            await overlay_rekey_part._create_leaf_indexes_bounded(fhir, state, spec.leaf_name)
        return
    leaf_semaphore = asyncio.Semaphore(state.config.max_workers)
    tasks: list[asyncio.Task[Any]] = []

    async def _index_leaf(leaf_name: str) -> None:
        async with leaf_semaphore:
            if cancel_check is not None:
                await cancel_check()
            await overlay_rekey_part._create_leaf_indexes_bounded(fhir, state, leaf_name)

    try:
        async with asyncio.TaskGroup() as group:
            for spec in state.final_specs:
                tasks.append(group.create_task(_index_leaf(spec.leaf_name)))
    except ExceptionGroup as exc_group:
        cancelled_exc = overlay_rekey_part._unwrap_import_cancelled(exc_group)
        if cancelled_exc is not None:
            raise cancelled_exc from exc_group
        raise
    if any(task.cancelled() for task in tasks):
        raise asyncio.CancelledError("overlay_rekey_index_cancelled")


async def _assert_parent_index_attachment_topology(
    fhir: Any,
    schema: str,
    stage_table: str,
    expected_leaf_names: Sequence[str],
) -> None:
    stage_ref = fhir._qt(schema, stage_table)
    expected_leaves = sorted(expected_leaf_names)
    topology_rows = await fhir.db.all(
        """
        SELECT pc.relname::text AS index_name,
               pc.relkind::text AS relkind,
               pi.indisvalid,
               pi.indisready,
               pi.indislive,
               COALESCE(
                   ARRAY_AGG(tc.relname::text ORDER BY tc.relname)
                       FILTER (WHERE tc.relname IS NOT NULL),
                   ARRAY[]::text[]
               ) AS child_tables,
               COALESCE(
                   BOOL_AND(ci.indisvalid AND ci.indisready AND ci.indislive)
                       FILTER (WHERE tc.relname IS NOT NULL),
                   TRUE
               ) AS children_valid
          FROM pg_catalog.pg_index AS pi
          JOIN pg_catalog.pg_class AS pc ON pc.oid = pi.indexrelid
          LEFT JOIN LATERAL pg_catalog.pg_partition_tree(pi.indexrelid) AS pt ON pt.level = 1
          LEFT JOIN pg_catalog.pg_index AS ci ON ci.indexrelid = pt.relid
          LEFT JOIN pg_catalog.pg_class AS tc ON tc.oid = ci.indrelid
         WHERE pi.indrelid = to_regclass(:stage_ref)
         GROUP BY pc.relname, pc.relkind, pi.indisvalid, pi.indisready, pi.indislive;
        """,
        stage_ref=stage_ref,
    )
    expected_index_names = {
        fhir._address_overlay_index_name(stage_table, role)
        for role in overlay_partitioning.OVERLAY_PARTITION_INDEX_SUFFIXES
    }
    observed_names = {str(entry[0]) for entry in topology_rows}
    if observed_names != expected_index_names:
        raise RuntimeError(f"address_overlay_rekey_parent_index_set_mismatch:{stage_table}")
    for entry in topology_rows:
        index_name, relkind, is_valid, is_ready, is_live, child_tables, children_valid = entry
        if (
            str(relkind) != "I"
            or not (is_valid and is_ready and is_live and children_valid)
            or list(child_tables) != expected_leaves
        ):
            raise RuntimeError(f"address_overlay_rekey_index_topology_invalid:{stage_table}:{index_name}")


async def _cleanup_failed_partitioned_rekey(fhir: Any, state: _RekeyBuildState) -> None:
    if state.is_parent_created:
        await fhir._drop_address_overlay_stage_best_effort(state.stage_ref)
    for leaf_name in state.created_leaves:
        if leaf_name in state.attached_leaves:
            continue
        await overlay_partitioning._drop_unattached_candidate_leaf(fhir, state.schema, leaf_name)


async def _run_phase3_mutations(
    fhir: Any,
    ctx: Any,
    state: _RekeyBuildState,
    specs: Sequence[overlay_partitioning.OverlayPartitionSpec],
    baseline: overlay_verify.OverlayIntegrityBaseline,
    *,
    is_sequential: bool,
) -> tuple[int, dict[str, int], dict[str, Any], dict[str, int]]:
    await _assert_pre_archive_boundaries(fhir, ctx, state, specs, baseline)
    countries_normalized = await _normalize_stage_countries(
        fhir, state, is_sequential=is_sequential, cancel_check=ctx.cancel_check
    )
    alias_metrics = await _materialize_partitioned_rekey_aliases(
        fhir,
        ctx.schema,
        state.stage_ref,
        expected_generation=ctx.build_fence.alias_generation,
        is_sequential=is_sequential,
    )
    await overlay_rekey.overlay_batch._normalize_stage_telehealth_modality(fhir, state.stage_ref)
    if ctx.cancel_check is not None:
        await ctx.cancel_check()
    archive_missing = await overlay_archive.archive_missing(fhir, ctx.schema, state.stage_ref)
    hydrate_metrics = await _hydrate_stage_parent_once(fhir, ctx.schema, state.stage_ref, is_sequential=is_sequential)
    return countries_normalized, alias_metrics, archive_missing, hydrate_metrics


async def _prepare_rekey_plan(
    fhir: Any,
    ctx: Any,
) -> tuple[
    overlay_verify.OverlayIntegrityBaseline,
    list[overlay_partitioning.OverlayPartitionSpec],
    list[overlay_rekey_part._LeafSourcePlan],
]:
    target_table = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    baseline = await overlay_verify.capture_overlay_integrity_baseline(fhir, ctx.target_ref)
    if baseline.null_address_key_count > 0:
        raise RuntimeError(f"address_overlay_partitioned_rekey_null_incumbent_keys:{baseline.null_address_key_count}")
    live_partitions = await overlay_partitioning.read_live_overlay_partition_catalog(fhir, ctx.schema, target_table)
    leaf_suffix = _choose_disjoint_leaf_suffix(live_partitions)
    counts_by_source = await overlay_partitioning._fetch_source_counts(fhir, ctx.target_ref)
    specs = list(overlay_partitioning.plan_initial_partition_assignments(counts_by_source, leaf_suffix=leaf_suffix))
    plans = await overlay_rekey_part._build_leaf_source_plans(fhir, ctx, specs, counts_by_source)
    return baseline, specs, plans


async def _finalize_verified_rekey_stage(
    fhir: Any,
    ctx: Any,
    state: _RekeyBuildState,
    baseline: overlay_verify.OverlayIntegrityBaseline,
    *,
    is_sequential: bool,
) -> tuple[
    overlay_verify.OverlayIntegrityBaseline,
    dict[str, Any],
    float,
    dict[str, int],
    overlay_verify.OverlaySampleFingerprint | None,
]:
    """Freeze stage writes, verify lossless invariants, build deferred indexes, and copy grants."""
    from process import provider_directory_address_overlay_schema as overlay_schema

    await _freeze_stage_and_clear_leaf_reads(fhir, state)
    verify_started = time.monotonic()
    candidate, verification = await overlay_verify.verify_overlay_stage_lossless(
        fhir, state.stage_ref, baseline, strict_content=False
    )
    await overlay_rekey_part._assert_global_source_record_uniqueness(
        fhir, state.stage_ref, candidate.non_canonical_source_id_rows
    )
    verify_seconds = round(time.monotonic() - verify_started, 3)
    await _build_and_attach_deferred_indexes(fhir, state, is_sequential=is_sequential, cancel_check=ctx.cancel_check)
    await overlay_verify.preserve_overlay_stage_grants(
        fhir, ctx.schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, state.stage_table
    )
    sample_fingerprint = (
        await overlay_verify.capture_overlay_sample_fingerprint(fhir, state.stage_ref)
        if overlay_schema._has_transactional_alter_support(fhir.db)
        else None
    )
    stage_storage = await overlay_verify.relation_storage_bytes(fhir, state.stage_ref)
    if ctx.cancel_check is not None:
        await ctx.cancel_check()
    return candidate, verification, verify_seconds, stage_storage, sample_fingerprint


def _build_leaf_ctas_context(
    fhir: Any,
    ctx: Any,
    baseline: overlay_verify.OverlayIntegrityBaseline,
    batch_rel: str | None,
    published_at_sql: str,
    *,
    is_sequential: bool,
) -> _LeafCtasContext:
    can_split = (
        baseline.has_existing_members
        and baseline.is_structurally_valid is True
        and baseline.null_address_key_count == 0
        and batch_rel is not None
        and not is_sequential
    )
    return _LeafCtasContext(
        target_ref=ctx.target_ref,
        baseline=baseline,
        batch_relation=batch_rel,
        published_at_sql=published_at_sql,
        storage_clause=cms_prep.stage_table_storage(fhir),
        can_split=can_split,
        snapshot_id=None,
        cancel_check=ctx.cancel_check,
    )


async def _build_and_verify_rekey_stage(
    fhir: Any,
    ctx: Any,
    state: _RekeyBuildState,
    specs: Sequence[overlay_partitioning.OverlayPartitionSpec],
    plans: Sequence[overlay_rekey_part._LeafSourcePlan],
    baseline: overlay_verify.OverlayIntegrityBaseline,
    orphan_cleanup: dict[str, int],
) -> _Phase3Report:
    """Populate candidate leaves, run phase-3 mutations, verify parity, and prepare indexes."""
    is_sequential = (
        not overlay_alias_fast._uses_real_database(fhir)
        or overlay_alias_fast._has_outer_transaction(fhir)
        or role_parallel._is_admitted_overlay_build(fhir)
    )
    phase2_started = time.monotonic()
    async with (
        overlay_batch.archive_scope(fhir, ctx.schema),
        overlay_rekey._rekey_batch_scope(fhir, ctx.schema, ctx.run_id, ctx.target_ref, ctx.cancel_check) as batch_rel,
    ):
        published_at_sql = _format_published_at_literal(await fhir.db.scalar("SELECT now()::timestamp;"))
        await _assert_batch_no_null_keys(fhir, ctx.schema, batch_rel)
        leaf_ctx = _build_leaf_ctas_context(
            fhir, ctx, baseline, batch_rel, published_at_sql, is_sequential=is_sequential
        )
        built_leaves = await _run_rekey_leaf_ctas_phase(fhir, state, plans, leaf_ctx, is_sequential=is_sequential)
        ctas_wall = round(time.monotonic() - phase2_started, 3)
        await _attach_unindexed_leaves(fhir, state, built_leaves, ctx.cancel_check)
        countries_norm, alias_metrics, archive_missing, hydrate_metrics = await _run_phase3_mutations(
            fhir, ctx, state, specs, baseline, is_sequential=is_sequential
        )
    candidate, verification, verify_seconds, stage_storage, sample_fingerprint = await _finalize_verified_rekey_stage(
        fhir, ctx, state, baseline, is_sequential=is_sequential
    )
    return _Phase3Report(
        countries_normalized=countries_norm,
        alias_metrics=alias_metrics,
        archive_missing=archive_missing,
        hydrate_metrics=hydrate_metrics,
        ctas_wall=ctas_wall,
        verify_seconds=verify_seconds,
        stage_storage=stage_storage,
        orphan_cleanup=orphan_cleanup,
        materializer="rust" if batch_rel is not None else "sql",
        candidate=candidate,
        verification=verification,
        sample_fingerprint=sample_fingerprint,
    )


async def run_partitioned_rekey_stage_and_swap(fhir: Any, ctx: Any) -> dict[str, Any]:
    """Rebuild a LIST-partitioned address overlay directly leaf-by-leaf, verify, and swap."""
    owner_run_id = fhir.overlay_keys._BUILD_SCOPE.get()[0] or ctx.run_id
    stage_table = fhir._address_overlay_stage_table_name(owner_run_id)
    stage_ref = fhir._qt(ctx.schema, stage_table)
    orphan_cleanup = await fhir._cleanup_orphan_address_overlay_stages(ctx.schema, current_stage_table=stage_table)
    baseline, specs, plans = await _prepare_rekey_plan(fhir, ctx)
    state = _RekeyBuildState(
        schema=ctx.schema,
        stage_table=stage_table,
        stage_ref=stage_ref,
        owner_run_id=owner_run_id,
        config=configured_rekey_worker_settings(fhir),
    )
    try:
        async with cms_prep.active_nonprofile_sql_transaction(fhir), fhir.db.transaction():
            await fhir.db.status(
                overlay_partitioning.create_partitioned_overlay_parent_sql(ctx.schema, stage_table, fhir)
            )
            state.is_parent_created = True
            if cms_prep._ACTIVE.get() is not None and fhir._PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION.get() is None:
                await cms_prep.capture_nonprofile_stage(fhir, ctx.schema, stage_table)
        report = await _build_and_verify_rekey_stage(fhir, ctx, state, specs, plans, baseline, orphan_cleanup)
        return await _swap_and_report_partitioned_rekey(fhir, ctx, state, baseline, report)
    except BaseException:
        if not state.is_cutover_started:
            await overlay_stage_ops.drain_overlay_cleanup_if_unbound(
                fhir, _cleanup_failed_partitioned_rekey(fhir, state)
            )
        raise


def _build_rekey_stage_metrics(state: _RekeyBuildState, report: _Phase3Report) -> dict[str, Any]:
    stage_metrics = overlay_rekey._rekey_stage_metrics_by_name(
        stage_counts=overlay_rekey._RekeyStageCounts(
            stage_rows=report.candidate.row_count,
            collapsed_groups=report.candidate.collapsed_groups,
            expanded_member_rows=report.candidate.expanded_member_count,
        ),
        rekeyed_rows=state.total_rows_written or report.candidate.row_count,
        rekey_seconds=report.ctas_wall,
        countries_normalized=report.countries_normalized,
        archive_missing=report.archive_missing,
        alias_metrics=report.alias_metrics,
        hydrate_metrics=report.hydrate_metrics,
        verification={**report.verification, "colliding_rows_recollapsed": state.colliding_rows_total},
    )
    stage_metrics["orphan_stage_cleanup"] = report.orphan_cleanup
    return stage_metrics


async def _swap_and_report_partitioned_rekey(
    fhir: Any,
    ctx: Any,
    state: _RekeyBuildState,
    baseline: overlay_verify.OverlayIntegrityBaseline,
    report: _Phase3Report,
) -> dict[str, Any]:
    """Atomically swap the verified partitioned rekey stage and assemble publish metrics."""
    from process import provider_directory_address_overlay_schema as overlay_schema

    expected_live_bounds = tuple(sorted((spec.leaf_name, spec.bound_values) for spec in state.final_specs))
    pre_verified = (
        overlay_verify.PreVerifiedPostSwapContext(
            verified_report=report.verification,
            sample_fingerprint=report.sample_fingerprint,
            expected_live_bounds=expected_live_bounds,
        )
        if overlay_schema._has_transactional_alter_support(fhir.db)
        else None
    )
    swap_ctx = overlay_rekey._OverlaySwapContext(
        ctx.schema,
        state.stage_table,
        state.stage_ref,
        ctx.target_ref,
        ctx.build_fence,
        baseline,
        False,
        ctx.run_id,
        expected_candidate=report.candidate,
        require_incumbent_alias_generation=True,
        pre_verified=pre_verified,
    )
    state.is_cutover_started = True
    post_swap_report, swap_seconds_by_phase = await overlay_rekey._swap_and_verify_overlay_stage(fhir, swap_ctx)
    phase_seconds_by_name = {
        "ctas_wall_seconds": report.ctas_wall,
        "verify_stage_seconds": report.verify_seconds,
        "index_seconds": state.leaf_index_seconds,
        "analyze_seconds": state.leaf_analyze_seconds,
        **swap_seconds_by_phase,
        "total_seconds": round(time.monotonic() - ctx.total_started, 3),
    }
    extra_by_name = {
        "partition_count": len(state.final_specs),
        "rekey_materializer": report.materializer,
        "archive_formatted_address_backfill_rows": report.hydrate_metrics.get(
            "archive_formatted_address_backfill_rows", 0
        ),
        "storage_bytes": report.stage_storage,
    }
    return overlay_rekey._assemble_overlay_publish_metrics(
        fhir,
        operation=overlay_rekey.OVERLAY_REKEY_TARGET,
        target_ref=ctx.target_ref,
        stage_metric_by_name=_build_rekey_stage_metrics(state, report),
        post_swap_report=post_swap_report,
        phase_second_by_name=phase_seconds_by_name,
        extra_by_name=extra_by_name,
    )


async def run_rekey_stage_and_swap(fhir: Any, ctx: Any) -> dict[str, Any]:
    """Dispatch rekeying to the direct partitioned builder or legacy heap path."""
    target_kind = await fhir._provider_directory_relation_attribute(
        ctx.schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, "relkind"
    )
    if target_kind == "p":
        return await run_partitioned_rekey_stage_and_swap(fhir, ctx)
    owner_run_id = fhir.overlay_keys._BUILD_SCOPE.get()[0] or ctx.run_id
    stage_table = fhir._address_overlay_stage_table_name(owner_run_id)
    stage_ref = fhir._qt(ctx.schema, stage_table)
    orphan_cleanup = await fhir._cleanup_orphan_address_overlay_stages(ctx.schema, current_stage_table=stage_table)
    baseline = await overlay_verify.capture_overlay_integrity_baseline(fhir, ctx.target_ref)
    is_stage_created = False
    try:
        stage_metric_by_name, materializer = await overlay_rekey._populate_rekey_stage(
            fhir,
            ctx.schema,
            stage_table,
            stage_ref,
            ctx.target_ref,
            baseline=baseline,
            run_id=ctx.run_id,
            cancel_check=ctx.cancel_check,
        )
        is_stage_created = True
        stage_table, stage_ref = await overlay_rekey._maybe_partition_heap_stage(
            fhir, ctx.schema, stage_table, stage_ref, owner_run_id=owner_run_id
        )
        stage_metric_by_name["orphan_stage_cleanup"] = orphan_cleanup
        swap_ctx = overlay_rekey._OverlaySwapContext(
            ctx.schema, stage_table, stage_ref, ctx.target_ref, ctx.build_fence, baseline, False, ctx.run_id
        )
        post_swap_report, swap_timing_by_phase = await overlay_rekey._promote_rekey_stage(fhir, swap_ctx)
        return overlay_rekey._assemble_overlay_publish_metrics(
            fhir,
            operation=overlay_rekey.OVERLAY_REKEY_TARGET,
            target_ref=ctx.target_ref,
            stage_metric_by_name=stage_metric_by_name,
            post_swap_report=post_swap_report,
            phase_second_by_name={
                **swap_timing_by_phase,
                "total_seconds": round(time.monotonic() - ctx.total_started, 3),
            },
            extra_by_name={"rekey_materializer": materializer},
        )
    except BaseException:
        if is_stage_created:
            await overlay_stage_ops.drain_overlay_cleanup_if_unbound(
                fhir, fhir._drop_address_overlay_stage_best_effort(stage_ref)
            )
        raise

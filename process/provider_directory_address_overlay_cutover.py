# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cutover orchestration, readback matching, and stage builders for address overlay partitioning."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from process import provider_directory_address_overlay_partitioning as overlay_partitioning
from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

LOGGER = logging.getLogger(__name__)

_PROMOTED_OVERLAY_REVISIONS: ContextVar[list[tuple[int, str]] | None] = ContextVar(
    "_PROMOTED_OVERLAY_REVISIONS", default=None
)


@contextmanager
def capture_overlay_promotion_revisions():
    """Capture the writer-observed overlay revision recorded inside the promotion transaction."""
    revisions: list[tuple[int, str]] = []
    reset_token = _PROMOTED_OVERLAY_REVISIONS.set(revisions)
    try:
        yield revisions
    finally:
        _PROMOTED_OVERLAY_REVISIONS.reset(reset_token)


def record_promoted_overlay_revision(fhir: Any, promotion_identities: Sequence[Any]) -> None:
    """Record the committed overlay revision while inside the atomic promotion transaction."""
    revisions = _PROMOTED_OVERLAY_REVISIONS.get()
    if revisions is None:
        return
    for identity in promotion_identities:
        if identity.stage.target_relation != fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE:
            continue
        raw_revision = getattr(identity, "publication_revision", None)
        if isinstance(raw_revision, tuple) and len(raw_revision) == 2:
            revisions.append((int(raw_revision[0]), str(raw_revision[1])))


@dataclass(frozen=True)
class OverlayStageBuildRequest:
    """Inputs for building a scoped partition-swap or full address overlay stage."""

    schema: str
    run_id: str | None
    source_ids: list[str]
    components: list[str] | tuple[str, ...] | str | None
    target_ref: str
    build_fence: Any
    defer_cutover: bool
    artifact_generation: int | None = None


@dataclass(frozen=True)
class _ScopedOverlayBuildRequest:
    schema: str
    owner_run_id: str | None
    run_id: str | None
    source_ids: list[str]
    components: list[str]
    target_ref: str
    build_fence: Any
    defer_cutover: bool
    orphan_stage_cleanup: dict[str, int]


def _stage_build_options(
    schema: str,
    run_id: str | None,
    source_ids: list[str],
    components: list[str] | tuple[str, ...] | str | None,
    target_ref: str,
    build_fence: Any,
    defer_cutover: bool,
    fhir: Any,
) -> _ScopedOverlayBuildRequest:
    owner_run_id = overlay_stage_ops.resolve_overlay_stage_owner_run_id(fhir, run_id)
    selected_components = fhir._clean_address_overlay_components(components)
    return _ScopedOverlayBuildRequest(
        schema=schema,
        owner_run_id=owner_run_id,
        run_id=run_id,
        source_ids=source_ids,
        components=selected_components,
        target_ref=target_ref,
        build_fence=build_fence,
        defer_cutover=defer_cutover,
        orphan_stage_cleanup={},
    )


async def _run_scoped_partition_swap_build(fhir: Any, request: _ScopedOverlayBuildRequest) -> Any:
    stage_metrics, swap_plan = await overlay_partitioning.build_scoped_partition_swap_stage(
        fhir,
        request.schema,
        owner_run_id=request.owner_run_id,
        run_id=request.run_id,
        source_ids=request.source_ids,
        query_params=fhir._address_overlay_query_params(request.run_id, request.source_ids),
        components=request.components,
    )
    stage_metrics["orphan_stage_cleanup"] = request.orphan_stage_cleanup
    publish_metrics = fhir._address_overlay_publish_result(
        stage_metrics, source_ids=request.source_ids, target_ref=request.target_ref
    )
    if request.defer_cutover:
        try:
            metrics_out, prepared_stage = await fhir._prepared_address_overlay_result(
                request.schema, swap_plan.candidate_parent, publish_metrics, request.build_fence
            )
            return metrics_out, overlay_partitioning.with_partition_swap_plan(prepared_stage, swap_plan)
        except BaseException:
            await cleanup_stage_candidates(fhir, request.schema, swap_plan)
            raise
    swap_started = time.monotonic()
    with overlay_partitioning.capture_partition_swap_timings() as swap_timings:
        await fhir._swap_address_overlay_stage(
            request.schema,
            swap_plan.candidate_parent,
            fhir._qt(request.schema, swap_plan.candidate_parent),
            request.target_ref,
            request.build_fence,
            partition_swap_plan=swap_plan,
        )
    overlay_partitioning.record_partition_swap_timings(publish_metrics, swap_timings, swap_started, time.monotonic())
    publish_metrics["partition_swap_cleanup"] = await overlay_partitioning.post_commit_partition_swap_cleanup(
        fhir, request.schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, swap_plan
    )
    return publish_metrics


async def _convert_heap_stage_if_partitioned(
    fhir: Any,
    schema: str,
    stage_table: str,
    stage_ref: str,
    owner_run_id: str | None,
    *,
    is_admitted: bool = False,
) -> tuple[str, str]:
    if not is_admitted:
        target_kind = await fhir._provider_directory_relation_attribute(
            schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, "relkind"
        )
        if target_kind != "p":
            return stage_table, stage_ref
    from process import provider_directory_cms_preparation as preparation
    from process.provider_directory_address_overlay_verify import preserve_overlay_stage_grants

    part_stage_table = fhir._address_overlay_stage_table_name(owner_run_id)
    part_stage_ref = fhir._qt(schema, part_stage_table)
    is_part_created = False
    try:
        build_opts = overlay_partitioning.FullPartitionStageOptions(
            max_workers=1 if is_admitted else 2,
            unlogged_load=True,
            owner_run_id=owner_run_id,
            defer_set_logged=is_admitted,
        )
        await overlay_partitioning.build_full_partitioned_overlay_stage(
            fhir, schema, stage_ref, stage_table=part_stage_table, options=build_opts
        )
        is_part_created = True
        await preserve_overlay_stage_grants(
            fhir, schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, part_stage_table
        )
        async with preparation.active_nonprofile_sql_transaction(fhir):
            await preparation.capture_nonprofile_stage(fhir, schema, part_stage_table)
        admission = preparation._ACTIVE.get() if is_admitted else None
        if admission is not None:
            await admission.assert_ready(fhir, schema)
        await overlay_stage_ops.drain_overlay_stage_drop_on_cancel(fhir, stage_ref)
        if admission is not None:
            await admission.retire_external_relation(fhir, schema, stage_table)
    except BaseException:
        if is_part_created:
            await overlay_stage_ops.drain_overlay_stage_drop_on_cancel(fhir, part_stage_ref)
        raise
    return part_stage_table, part_stage_ref


async def build_address_overlay_stage(fhir: Any, build_request: OverlayStageBuildRequest) -> Any:
    """Build a scoped partition-swap stage or full overlay stage and defer or promote it."""
    request = _stage_build_options(
        build_request.schema,
        build_request.run_id,
        build_request.source_ids,
        build_request.components,
        build_request.target_ref,
        build_request.build_fence,
        build_request.defer_cutover,
        fhir,
    )
    stage_table = fhir._address_overlay_stage_table_name(request.owner_run_id)
    stage_ref = fhir._qt(build_request.schema, stage_table)
    orphan_cleanup = await fhir._cleanup_orphan_address_overlay_stages(
        build_request.schema, current_stage_table=stage_table
    )
    request = _ScopedOverlayBuildRequest(**{**request.__dict__, "orphan_stage_cleanup": orphan_cleanup})
    alias_generation = getattr(build_request.build_fence, "alias_generation", None)
    artifact_generation = build_request.artifact_generation
    use_scoped_swap = (
        alias_generation is not None
        and artifact_generation is not None
        and await overlay_partitioning.should_use_scoped_partition_swap(
            fhir,
            build_request.schema,
            source_ids=build_request.source_ids,
            artifact_generation=artifact_generation,
            alias_generation=alias_generation,
        )
    )
    if use_scoped_swap:
        return await _run_scoped_partition_swap_build(fhir, request)
    return await _run_full_overlay_stage_build(fhir, request, stage_table, stage_ref)


async def resolve_corroboration_select_sql(
    fhir: Any,
    schema: str,
    effective_source_ids: Sequence[str],
    *,
    target_kind: str | None = "r",
) -> str:
    """Resolve the corroboration SELECT SQL matching the overlay schema and optional source scope."""
    from process import provider_directory_address_overlay_schema as overlay_schema

    has_member_ids = await overlay_schema.has_overlay_member_column(fhir, schema)
    select_options_by_name: dict[str, bool] = {"has_member_record_ids": has_member_ids}
    if effective_source_ids and target_kind is not None:
        select_options_by_name["scoped_sources"] = True
    return fhir.provider_directory_address_corroboration_select_sql(schema, **select_options_by_name)


async def _cleanup_failed_full_overlay_stage(
    fhir: Any,
    schema: str,
    stage_table: str,
    stage_ref: str,
    admission: Any,
    *,
    is_external_heap: bool,
) -> None:
    await overlay_stage_ops.drain_overlay_stage_drop_on_cancel(fhir, stage_ref)
    if is_external_heap and admission is not None:
        try:
            await admission.retire_external_relation(fhir, schema, stage_table)
        except Exception:
            LOGGER.warning("Failed to retire external heap %s.%s after abort", schema, stage_table, exc_info=True)


async def _create_full_overlay_heap_stage(
    fhir: Any,
    request: _ScopedOverlayBuildRequest,
    stage_table: str,
    stage_ref: str,
    admission: Any,
    *,
    is_admitted: bool,
) -> tuple[bool, bool]:
    from process import provider_directory_cms_preparation as preparation

    is_target_partitioned = False
    if is_admitted:
        target_kind = await fhir._provider_directory_relation_attribute(
            request.schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, "relkind"
        )
        is_target_partitioned = target_kind == "p"
    async with preparation.active_nonprofile_sql_transaction(fhir):
        storage = preparation.stage_table_storage(fhir)
        await fhir.db.status(f"CREATE {storage}TABLE {stage_ref} (LIKE {request.target_ref} INCLUDING DEFAULTS);")
        if is_target_partitioned and is_admitted:
            await admission.register_external_relation(fhir, request.schema, stage_table)
            return True, True
        await preparation.capture_nonprofile_stage(fhir, request.schema, stage_table)
    return is_target_partitioned, False


async def _run_full_overlay_stage_build(
    fhir: Any,
    request: _ScopedOverlayBuildRequest,
    stage_table: str,
    stage_ref: str,
) -> Any:
    """Create, populate, optionally partition, and promote or defer a full overlay stage."""
    from process import provider_directory_cms_preparation as preparation

    admission = preparation._ACTIVE.get()
    is_admitted = admission is not None and fhir._PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION.get() is None
    is_external_heap = False
    is_stage_created = False
    is_cutover_started = False
    try:
        is_target_partitioned, is_external_heap = await _create_full_overlay_heap_stage(
            fhir, request, stage_table, stage_ref, admission, is_admitted=is_admitted
        )
        is_stage_created = True
        stage_metrics = await fhir._populate_address_overlay_stage(
            request.schema,
            stage_table,
            stage_ref,
            request.run_id,
            request.source_ids,
            fhir._address_overlay_query_params(request.run_id, request.source_ids),
            components=request.components,
        )
        if not is_admitted or is_target_partitioned:
            stage_table, stage_ref = await _convert_heap_stage_if_partitioned(
                fhir, request.schema, stage_table, stage_ref, request.owner_run_id, is_admitted=is_admitted
            )
            is_external_heap = False
        stage_metrics["orphan_stage_cleanup"] = request.orphan_stage_cleanup
        publish_metrics = fhir._address_overlay_publish_result(
            stage_metrics, source_ids=request.source_ids, target_ref=request.target_ref
        )
        if request.defer_cutover:
            return await fhir._prepared_address_overlay_result(
                request.schema, stage_table, publish_metrics, request.build_fence
            )
        is_cutover_started = True
        await fhir._swap_address_overlay_stage(
            request.schema, stage_table, stage_ref, request.target_ref, request.build_fence
        )
        return publish_metrics
    except BaseException:
        if is_stage_created and not is_cutover_started:
            await _cleanup_failed_full_overlay_stage(
                fhir, request.schema, stage_table, stage_ref, admission, is_external_heap=is_external_heap
            )
        raise


async def _is_promotion_identity_matching(fhir: Any, identity: Any) -> bool:
    from process.provider_directory_artifact_bundle_preparation import artifact_publication

    stage = identity.stage
    swap_plan = getattr(stage, "partition_swap_plan", None)
    await fhir._lock_provider_directory_artifact_live_tables(stage.schema, (stage.target_relation,), read_only=True)
    publication = await artifact_publication(fhir, stage.schema, stage.target_relation)
    persistence = await fhir._provider_directory_relation_attribute(
        stage.schema, stage.target_relation, "relpersistence"
    )
    if publication != (True, identity.publication_revision) or persistence != "p":
        return False
    if swap_plan is not None:
        return await _is_partition_swap_readback_matching(fhir, stage, swap_plan)
    retired_name = getattr(stage.build_fence, "rollback_relation", None) or getattr(
        stage, "retired_overlay_relation", None
    )
    if retired_name:
        stages_absent = await fhir.db.scalar(
            "SELECT to_regclass(:stage) IS NULL", stage=fhir._qt(stage.schema, stage.stage_table)
        )
    else:
        stages_absent = await fhir.db.scalar(
            "SELECT to_regclass(:stage) IS NULL AND to_regclass(:old) IS NULL",
            stage=fhir._qt(stage.schema, stage.stage_table),
            old=fhir._qt(stage.schema, f"{stage.target_relation}_old"),
        )
    if not stages_absent:
        return False
    if (
        stage.target_relation == fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
        and await fhir._provider_directory_relation_attribute(stage.schema, stage.target_relation, "relkind") == "p"
    ):
        live_parts = await overlay_partitioning.read_live_overlay_partition_catalog(
            fhir, stage.schema, stage.target_relation
        )
        return all(part.relpersistence == "p" for part in live_parts)
    return True


async def _is_partition_swap_readback_matching(fhir: Any, stage: Any, swap_plan: Any) -> bool:
    cand_absent = await fhir.db.scalar(
        "SELECT to_regclass(:cand) IS NULL", cand=fhir._qt(stage.schema, swap_plan.candidate_parent)
    )
    if not cand_absent:
        return False
    live_parts = await overlay_partitioning.read_live_overlay_partition_catalog(
        fhir, stage.schema, stage.target_relation
    )
    observed_bounds = tuple(sorted((part.leaf_name, part.bound_values) for part in live_parts))
    return observed_bounds == swap_plan.expected_post_swap_bounds and all(
        part.relpersistence == "p" for part in live_parts
    )


async def is_artifact_promotion_matching(fhir: Any, identities: Sequence[Any], dataset_fence: Any) -> bool:
    """Confirm every promoted stage and optional partition swap bounds in a coherent snapshot."""
    if not identities or any(identity.publication_revision is None for identity in identities):
        return False
    for identity in identities:
        if not await _is_promotion_identity_matching(fhir, identity):
            return False
    return dataset_fence is None or await fhir._is_provider_directory_dataset_cutover_committed(dataset_fence)


async def lock_bundle_live_and_swap_relations(
    fhir: Any,
    ordered_stages: Sequence[Any],
    schema: str,
    live_names: set[str],
    publication: Any,
) -> None:
    """Lock non-swap live relations and NOWAIT partition-swap relation sets in order."""
    swap_stages = tuple(stage for stage in ordered_stages if getattr(stage, "partition_swap_plan", None) is not None)
    swap_targets = {stage.target_relation for stage in swap_stages}
    await fhir._lock_provider_directory_artifact_live_tables(
        schema, (live_names - swap_targets).union(publication.extra_live_relations), **publication.lock_options
    )
    for stage in swap_stages:
        await overlay_partitioning.lock_partition_swap_relations_nowait(
            fhir.db.status, fhir, schema, stage.target_relation, stage.partition_swap_plan
        )


async def resolve_locked_corroboration_plan(
    fhir: Any,
    schema: str,
    relation: str,
    effective_source_ids: Sequence[str],
) -> tuple[str | None, str]:
    """Observe target relkind once inside the build guard, validate scope, and build SELECT SQL."""
    target_kind = await fhir._provider_directory_relation_attribute(schema, relation, "relkind")
    ensure_corroboration_compatible_with_bundle(fhir, effective_source_ids, target_kind=target_kind)
    select_sql = await resolve_corroboration_select_sql(fhir, schema, effective_source_ids, target_kind=target_kind)
    return target_kind, select_sql


async def prepare_retired_stage_slot(
    fhir: Any,
    schema: str,
    old_relation: str,
    *,
    has_retired_name: bool,
) -> None:
    """Fail closed on generated retirement collisions; drop only legacy _old slots."""
    if has_retired_name:
        if await fhir.db.scalar("SELECT to_regclass(:rel) IS NOT NULL;", rel=fhir._qt(schema, old_relation)) is True:
            raise RuntimeError(f"overlay_retirement_destination_exists:{old_relation}")
        return
    await fhir.db.status(fhir._drop_address_corroboration_sql(schema, old_relation))


async def drop_retired_overlay_post_commit(fhir: Any, schema: str, retired_relation: str) -> None:
    """Drop a displaced overlay table/tree after cutover commit without failing the publish."""
    from process import provider_directory_address_overlay_schema as overlay_schema

    retired_ref = fhir._qt(schema, retired_relation)
    is_retryable_fn = getattr(fhir, "_is_provider_directory_artifact_cutover_retryable", None)
    for attempt_index in range(3):
        try:
            if overlay_schema._has_transactional_alter_support(fhir.db):
                async with fhir.db.transaction():
                    await fhir.db.status(
                        f"SET LOCAL lock_timeout = '{overlay_partitioning.OVERLAY_DETACH_DROP_LOCK_TIMEOUT}';"
                    )
                    await fhir.db.status(f"DROP TABLE IF EXISTS {retired_ref} RESTRICT;")
            else:
                await fhir.db.status(f"DROP TABLE IF EXISTS {retired_ref} RESTRICT;")
            return
        except Exception as exc:
            should_retry = attempt_index < 2 and callable(is_retryable_fn) and is_retryable_fn(exc)
            if not should_retry:
                LOGGER.warning("Left retired overlay relation %s for orphan cleanup", retired_ref, exc_info=True)
                return
            await asyncio.sleep(0.1)


async def _reset_promoted_overlay_autovacuum(fhir: Any, schema: str, target_relation: str) -> None:
    if target_relation != fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE:
        return
    try:
        if await fhir._provider_directory_relation_attribute(schema, target_relation, "relkind") != "p":
            return
        live_parts = await overlay_partitioning.read_live_overlay_partition_catalog(fhir, schema, target_relation)
        await overlay_partitioning.reset_partition_leaves_autovacuum(
            fhir, schema, [part.leaf_name for part in live_parts]
        )
    except Exception:
        LOGGER.warning("Skipped autovacuum reset for %s.%s", schema, target_relation, exc_info=True)


async def cleanup_bundle_swap_stages(fhir: Any, stages: Sequence[Any]) -> None:
    """Analyze, re-enable autovacuum, and drop detached or retired overlay relations post-commit."""
    for stage in stages:
        swap_plan = getattr(stage, "partition_swap_plan", None)
        if swap_plan is not None:
            await overlay_partitioning.post_commit_partition_swap_cleanup(
                fhir, stage.schema, stage.target_relation, swap_plan
            )
            continue
        retired_relation = getattr(stage, "retired_overlay_relation", None)
        if retired_relation:
            await drop_retired_overlay_post_commit(fhir, stage.schema, retired_relation)
        await _reset_promoted_overlay_autovacuum(fhir, stage.schema, stage.target_relation)


async def cleanup_stage_candidates(fhir: Any, schema: str, swap_plan: Any) -> None:
    """Drop candidate parent and any unattached leaves from an aborted partition swap."""

    async def _cleanup_all() -> None:
        for relation in swap_plan.candidate_relations:
            if relation == swap_plan.candidate_parent:
                await fhir._drop_address_overlay_stage_best_effort(fhir._qt(schema, relation))
                continue
            await overlay_partitioning._drop_unattached_candidate_leaf(fhir, schema, relation)

    await overlay_stage_ops.drain_overlay_cleanup_if_unbound(fhir, _cleanup_all())


async def rename_retired_target_indexes(
    fhir: Any,
    schema: str,
    target_relation: str,
    retired_relation: str,
) -> None:
    """Rotate incumbent indexes for a retired overlay or corroboration relation inside cutover."""
    if target_relation == fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE:
        from process.provider_directory_address_overlay_verify import rename_overlay_indexes

        await rename_overlay_indexes(fhir, schema, target_relation, retired_relation)
        return
    if target_relation == fhir.PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_VIEW:
        for target_index_name in fhir.PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_INDEXES:
            retired_index_name = fhir._address_corroboration_index_name(retired_relation, target_index_name)
            await fhir.db.status(
                f"ALTER INDEX IF EXISTS {fhir._qt(schema, target_index_name)} RENAME TO {fhir._q(retired_index_name)};"
            )


async def drop_removed_stage(fhir: Any, stage: Any) -> None:
    """Drop unpromoted candidate relations safely without dropping attached leaves."""
    await cleanup_stage_candidates(fhir, stage.schema, stage.partition_swap_plan)


async def set_stage_logged_for_kind(fhir: Any, schema: str, stage_table: str) -> None:
    """Convert plain heap or partitioned overlay leaf relations to LOGGED."""
    if fhir._is_address_overlay_stage_table_name(stage_table):
        stage_kind = await fhir._provider_directory_relation_attribute(schema, stage_table, "relkind")
        if stage_kind == "p":
            await overlay_partitioning.set_partitioned_leaves_logged(fhir, schema, stage_table)
            return
    await fhir.db.status(f"ALTER TABLE {fhir._qt(schema, stage_table)} SET LOGGED;")


def has_partition_swap_stage(stages: Sequence[Any]) -> bool:
    """Return True when any stage in the bundle promotes via a partition-swap plan."""
    return any(getattr(stage, "partition_swap_plan", None) is not None for stage in stages)


def bundle_statement_timeout(stages: Sequence[Any], default_timeout: str) -> str:
    """Select the statement timeout appropriate for ordinary or partition-swap bundles."""
    if has_partition_swap_stage(stages):
        return overlay_partitioning.OVERLAY_SWAP_CUTOVER_STATEMENT_TIMEOUT
    return default_timeout


def partition_swap_cutover_timeout_seconds(stages: Sequence[Any], base_timeout: float) -> float:
    """Scale cutover wall timeout by swapped leaf count while keeping non-swap bundles unchanged."""
    slot_count = sum(
        len(plan.slots) for stage in stages if (plan := getattr(stage, "partition_swap_plan", None)) is not None
    )
    if slot_count <= 0:
        return base_timeout
    scaled = base_timeout + overlay_partitioning.OVERLAY_SWAP_CUTOVER_PER_SLOT_SECONDS * slot_count
    return max(base_timeout, min(overlay_partitioning.OVERLAY_SWAP_CUTOVER_MAX_TIMEOUT_SECONDS, scaled))


def reschedule_cutover_timeout(cutover_timeout: asyncio.Timeout, stages: Sequence[Any], base_timeout: float) -> None:
    """Tighten an outer cutover timeout to the effective scaled budget."""
    effective_timeout = partition_swap_cutover_timeout_seconds(stages, base_timeout)
    current_deadline = cutover_timeout.when()
    live_deadline = asyncio.get_running_loop().time() + effective_timeout
    if current_deadline is None or live_deadline < current_deadline:
        cutover_timeout.reschedule(live_deadline)


async def retry_promotion_if_swap(
    fhir: Any,
    operation: Callable[[], Awaitable[Any]],
) -> Any:
    """Retry NOWAIT partition-swap cutover attempts with jittered backoff."""
    return await overlay_partitioning.retry_partition_swap_with_jitter(
        operation, is_retryable=fhir._is_provider_directory_artifact_cutover_retryable
    )


def ensure_corroboration_compatible_with_bundle(
    fhir: Any,
    effective_source_ids: Sequence[str],
    *,
    target_kind: str | None = "r",
) -> None:
    """Fail closed if corroboration scope mismatches an active scoped overlay swap."""
    active_bundle = fhir._PROVIDER_DIRECTORY_ARTIFACT_BUNDLE.get()
    if active_bundle is None:
        return
    swap_plans = [
        stage.partition_swap_plan
        for stage in active_bundle.stages
        if stage.target_relation == fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
        and getattr(stage, "partition_swap_plan", None) is not None
    ]
    if not swap_plans:
        return
    if not effective_source_ids:
        raise RuntimeError("unscoped_corroboration_incompatible_with_scoped_overlay_swap")
    if target_kind is None:
        raise RuntimeError("initial_corroboration_incompatible_with_scoped_overlay_swap")
    requested_sources = set(effective_source_ids)
    for swap_plan in swap_plans:
        plan_sources = set(getattr(swap_plan, "scoped_sources", ()))
        if not plan_sources or not requested_sources <= plan_sources:
            raise RuntimeError("corroboration_scope_exceeds_scoped_overlay_swap")


async def run_cutover_with_cleanup(
    fhir: Any,
    schema: str,
    stage_table: str,
    target_relation: str,
    rename_stage_indexes: Callable[[str, str], Awaitable[None]],
    build_fence: Any = None,
    *,
    partition_swap_plan: Any = None,
) -> None:
    """Prepare, promote, verify loggedness, and clean up unpromoted swap candidates on error."""
    stage_ref = fhir._qt(schema, stage_table)
    retired_overlay_relation: str | None = None
    if (
        target_relation == fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
        and partition_swap_plan is None
        and getattr(build_fence, "rollback_relation", None) is None
    ):
        retired_overlay_relation = overlay_stage_ops.sibling_overlay_stage_table_name(fhir, stage_table)
    is_promoted = False
    try:
        await fhir._prepare_provider_directory_artifact_stage(schema, stage_table)
        promotion_options_by_name: dict[str, Any] = {}
        if partition_swap_plan is not None:
            promotion_options_by_name["partition_swap_plan"] = partition_swap_plan
        if retired_overlay_relation is not None:
            promotion_options_by_name["retired_overlay_relation"] = retired_overlay_relation
        await fhir._retry_provider_directory_artifact_promotion(
            schema,
            stage_table,
            target_relation,
            rename_stage_indexes,
            build_fence,
            **promotion_options_by_name,
        )
        is_promoted = True
        await fhir._assert_provider_directory_logged_relation(schema, target_relation)
    except BaseException:
        if not is_promoted:
            if partition_swap_plan is not None:
                await cleanup_stage_candidates(fhir, schema, partition_swap_plan)
            else:
                await overlay_stage_ops.drain_overlay_stage_drop_on_cancel(fhir, stage_ref)
        raise
    if retired_overlay_relation is not None:
        await drop_retired_overlay_post_commit(fhir, schema, retired_overlay_relation)
    if partition_swap_plan is None:
        await _reset_promoted_overlay_autovacuum(fhir, schema, target_relation)

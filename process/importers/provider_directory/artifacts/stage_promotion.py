# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepared artifact stage installation, dataset cutover, and stage promotion transactions."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import Any

from db.models import ProviderDirectoryEndpointDataset, ProviderDirectorySource, db
from process import provider_directory_profile_artifact_custody as profile_artifact_custody
from process import provider_directory_serving_recovery as serving_recovery
from process.ext import address_alias_sql
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_publication_statement,
    _drop_address_corroboration_sql,
)
from process.importers.provider_directory.artifacts.artifact_locks import (
    _acquire_provider_directory_artifact_cutover_lock,
    _assert_provider_directory_artifact_build_fence,
    _assert_provider_directory_logged_relation,
    _lock_provider_directory_artifact_tables,
    _provider_directory_relation_attribute,
    _tighten_provider_directory_artifact_cutover_timeout,
)
from process.importers.provider_directory.artifacts.dataset_contracts import _unique_artifact_datasets
from process.importers.provider_directory.artifacts.dataset_resolution import (
    _resolve_provider_directory_artifact_datasets,
)
from process.importers.provider_directory.artifacts.fence_verification import (
    _artifact_fence_dataset_rows,
    _current_published_artifact_dataset_ids,
    _is_artifact_fence_dataset_row_exact,
    _lock_and_verify_artifact_dataset_fence,
    _lock_artifact_cutover_fence,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.orchestration import _record_address_alias_artifact_generation
from process.importers.provider_directory.publication import (
    ENDPOINT_DATASET_PUBLISHED,
    ProviderDirectoryArtifactBuildFence,
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDataset,
    ProviderDirectoryArtifactDatasetFence,
    ProviderDirectoryArtifactPromotionIdentity,
    ProviderDirectoryPreparedArtifactStage,
    _coerce_rowcount,
)
from process.provider_directory_profile_selection import assert_profile_selection_current_in_transaction

__all__ = (
    "_capture_provider_directory_artifact_promotion_identities",
    "_cutover_provider_directory_artifact_sources",
    "_fence_source_endpoint_tuples",
    "_finish_provider_directory_prepared_stage",
    "_install_provider_directory_prepared_stage",
    "_is_artifact_incumbent_superseded",
    "_is_artifact_source_endpoint_cutover_committed",
    "_is_provider_directory_artifact_promotion_committed",
    "_is_provider_directory_dataset_cutover_committed",
    "_match_provider_directory_artifact_promotion",
    "_observe_provider_directory_artifact_promotion_revisions",
    "_promote_provider_directory_artifact_datasets",
    "_promote_provider_directory_artifact_stage_transaction",
    "_provider_directory_artifact_promotion_readback",
    "_provider_directory_prepared_stage_relations",
    "_provider_directory_profile_selection_catalog",
    "_publish_validated_artifact_dataset",
    "_supersede_artifact_dataset_incumbent",
    "_verify_active_profile_selection_at_cutover",
    "ensure_provider_directory_published_source_alias",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


async def _capture_provider_directory_artifact_promotion_identities(
    stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
) -> tuple[ProviderDirectoryArtifactPromotionIdentity, ...]:
    """Allocate expectations; only the owning writer may bind a post-publication revision."""
    return tuple(_override(ProviderDirectoryArtifactPromotionIdentity)(stage) for stage in stages)


async def _observe_provider_directory_artifact_promotion_revisions(identities, *, before=False):
    """Observe revisions under the original writer's locks, never after acknowledgement loss."""
    from process.provider_directory_artifact_bundle_preparation import artifact_publication

    for identity in identities:
        if not before and identity.publication_before is None:
            continue
        try:
            publication = await artifact_publication(
                monolith_module(), identity.stage.schema, identity.stage.target_relation
            )
        except _override(ProviderDirectoryArtifactBuildStale):
            continue  # Unversioned targets cannot resolve an uncertain commit.
        if before:
            identity.publication_before = publication
            identity.publication_revision = None
        elif publication[0] and publication[1] is not None and publication[1] != identity.publication_before[1]:
            identity.publication_revision = publication[1]


@contextlib.asynccontextmanager
async def _provider_directory_artifact_promotion_readback():
    """Own a fresh bounded observation, never a caller's uncommitted or pinned snapshot."""
    if (
        monolith_override("db", db)._transaction_binding() is not None
        or monolith_override("db", db)._reader_binding() is not None
    ):
        yield False
        return
    async with monolith_override("asyncio", asyncio).timeout(10), monolith_override("db", db).transaction():
        await monolith_override("db", db).status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        await monolith_override("db", db).status("SET LOCAL statement_timeout='8s'")
        await monolith_override("db", db).status("SET LOCAL lock_timeout='100ms'")
        yield True


async def _is_provider_directory_artifact_promotion_committed(
    identities: tuple[ProviderDirectoryArtifactPromotionIdentity, ...],
    dataset_fence: ProviderDirectoryArtifactDatasetFence | None = None,
) -> bool:
    """Confirm writer-observed revisions and named pointers in a fresh committed snapshot."""
    if not identities or any(identity.publication_revision is None for identity in identities):
        return False
    async with _override(_provider_directory_artifact_promotion_readback)() as can_observe:
        return can_observe and await _override(_match_provider_directory_artifact_promotion)(identities, dataset_fence)


async def _match_provider_directory_artifact_promotion(identities, dataset_fence):
    """Match all components inside the caller-owned coherent readback scope."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    return await overlay_cutover.is_artifact_promotion_matching(monolith_module(), identities, dataset_fence)


async def _is_provider_directory_dataset_cutover_committed(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> bool:
    """Confirm that every selected pointer matches the committed cutover."""
    dataset_rows = await _override(_artifact_fence_dataset_rows)(
        fence,
        monolith_override("db", db),
        for_update=False,
    )
    dataset_rows_by_id = {
        dataset_id: dataset_row_map
        for dataset_row in dataset_rows
        if (dataset_row_map := monolith_attr("_pagination_checkpoint_row_mapping")(dataset_row))
        and (dataset_id := monolith_attr("_clean_text")(dataset_row_map.get("dataset_id")))
    }
    for dataset in _override(_unique_artifact_datasets)(fence):
        selected_row = dataset_rows_by_id.get(dataset.dataset_id)
        if selected_row is None:
            return False
        expected_published_dataset = (
            _override(replace)(
                dataset,
                status=monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED),
                is_current=True,
            )
            if dataset.promote_on_cutover
            else dataset
        )
        if not _override(_is_artifact_fence_dataset_row_exact)(
            expected_published_dataset,
            selected_row,
        ):
            return False
        current_dataset_ids = _override(_current_published_artifact_dataset_ids)(
            dataset_rows_by_id.values(),
            dataset.endpoint_id,
        )
        if current_dataset_ids != [dataset.dataset_id]:
            return False
        if not _override(_is_artifact_incumbent_superseded)(
            dataset,
            dataset_rows_by_id,
        ):
            return False
    return _override(_fence_source_endpoint_tuples)(dataset_rows) == fence.published_source_endpoint_tuples


def _fence_source_endpoint_tuples(
    dataset_rows: list[Any],
) -> tuple[tuple[str, str], ...]:
    """Read source aliases captured in the same dataset-fence snapshot."""

    if not dataset_rows:
        return ()
    row_map = monolith_attr("_pagination_checkpoint_row_mapping")(dataset_rows[0])
    raw_tuples = row_map.get("fence_source_endpoint_tuples")
    if not isinstance(raw_tuples, list):
        return ()
    source_endpoint_tuples: list[tuple[str, str]] = []
    for raw_tuple in raw_tuples:
        if (
            not isinstance(raw_tuple, list)
            or len(raw_tuple) != 2
            or type(raw_tuple[0]) is not str
            or type(raw_tuple[1]) is not str
        ):
            return ()
        source_endpoint_tuples.append((raw_tuple[0], raw_tuple[1]))
    return tuple(source_endpoint_tuples)


async def _is_artifact_source_endpoint_cutover_committed(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> bool:
    source_rows = await monolith_override("db", db).all(
        f"""
        SELECT source_id, endpoint_id
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), _override(ProviderDirectorySource).__tablename__)}
         WHERE source_id = ANY(CAST(:source_ids AS varchar[]))
         ORDER BY source_id;
        """,
        source_ids=fence.locked_source_ids,
    )
    actual_source_endpoint_tuples = tuple(
        (
            monolith_attr("_clean_text")(source_row_map.get("source_id")) or "",
            monolith_attr("_clean_text")(source_row_map.get("endpoint_id")) or "",
        )
        for source_row in source_rows
        if (source_row_map := monolith_attr("_pagination_checkpoint_row_mapping")(source_row))
    )
    return actual_source_endpoint_tuples == fence.published_source_endpoint_tuples


def _is_artifact_incumbent_superseded(
    dataset: ProviderDirectoryArtifactDataset,
    dataset_rows_by_id: dict[str, dict[str, Any]],
) -> bool:
    incumbent_dataset_id = dataset.expected_incumbent_dataset_id
    if not dataset.promote_on_cutover or not incumbent_dataset_id:
        return True
    incumbent_row = dataset_rows_by_id.get(incumbent_dataset_id)
    return bool(
        incumbent_row is not None
        and incumbent_row.get("is_current") is not True
        and monolith_attr("_clean_text")(incumbent_row.get("status")) == monolith_attr("ENDPOINT_DATASET_SUPERSEDED")
        and incumbent_row.get("superseded_at") is not None
    )


def _provider_directory_prepared_stage_relations(
    stage: ProviderDirectoryPreparedArtifactStage,
) -> tuple[str, ...]:
    plan = getattr(stage, "partition_swap_plan", None)
    if plan is not None:
        return (*plan.candidate_relations, stage.target_relation)
    retired_name = getattr(stage.build_fence, "rollback_relation", None) or getattr(
        stage, "retired_overlay_relation", None
    )
    return (stage.stage_table, stage.target_relation, retired_name or f"{stage.target_relation}_old")


async def _install_provider_directory_prepared_stage(
    stage: ProviderDirectoryPreparedArtifactStage,
) -> None:
    from process import provider_directory_address_overlay_partitioning as overlay_partitioning
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    if getattr(stage, "partition_swap_plan", None) is not None:
        await overlay_partitioning.install_partition_swap_stage(monolith_module(), stage)
        return
    schema, stage_ref, target_ref = (
        stage.schema,
        monolith_attr("_qt")(stage.schema, stage.stage_table),
        monolith_attr("_qt")(stage.schema, stage.target_relation),
    )
    incumbent_kind = await _override(_provider_directory_relation_attribute)(schema, stage.target_relation, "relkind")
    await overlay_stage_ops.assert_overlay_stage_kind_compatible(
        monolith_module(), schema, stage.target_relation, stage.stage_table, incumbent_kind
    )
    await monolith_override("serving_recovery", serving_recovery).retain_overlay(monolith_module(), stage)
    rollback_name = getattr(stage.build_fence, "rollback_relation", None)
    retired_name = rollback_name or getattr(stage, "retired_overlay_relation", None)
    old_relation = retired_name or f"{stage.target_relation}_old"
    target_kind = await _override(_provider_directory_relation_attribute)(schema, stage.target_relation, "relkind")
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    await overlay_cutover.prepare_retired_stage_slot(
        monolith_module(), schema, old_relation, has_retired_name=bool(retired_name)
    )
    if target_kind in {"r", "p"}:
        await monolith_override("db", db).status(
            f"ALTER TABLE {target_ref} RENAME TO {monolith_attr('_q')(old_relation)};"
        )
        if retired_name:
            await overlay_cutover.rename_retired_target_indexes(
                monolith_module(), schema, stage.target_relation, old_relation
            )
    elif target_kind in {"v", "m"}:
        await monolith_override("db", db).status(
            _override(_drop_address_corroboration_sql)(schema, stage.target_relation)
        )
    elif target_kind is not None:
        raise RuntimeError(f"Unsupported Provider Directory artifact target relation kind: {target_kind!r}")
    await monolith_override("db", db).status(
        f"ALTER TABLE {stage_ref} RENAME TO {monolith_attr('_q')(stage.target_relation)};"
    )


async def _finish_provider_directory_prepared_stage(
    stage: ProviderDirectoryPreparedArtifactStage,
) -> None:
    from process.provider_directory_published_source_replacement import require_retained_output

    await require_retained_output(monolith_module(), stage)
    if getattr(stage, "partition_swap_plan", None) is not None:
        await _override(_assert_provider_directory_logged_relation)(stage.schema, stage.target_relation)
        return
    if not getattr(stage.build_fence, "rollback_relation", None) and not getattr(
        stage, "retired_overlay_relation", None
    ):
        await monolith_override("db", db).status(
            _override(_drop_address_corroboration_sql)(stage.schema, f"{stage.target_relation}_old")
        )
    await stage.rename_stage_indexes(stage.schema, stage.stage_table)
    await _override(_assert_provider_directory_logged_relation)(stage.schema, stage.target_relation)


async def _promote_provider_directory_artifact_datasets(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> None:
    """Atomically move incumbents, aliases, and validated candidates in order."""
    for dataset in fence.promotion_datasets:
        await _override(_supersede_artifact_dataset_incumbent)(dataset)
    await _override(_cutover_provider_directory_artifact_sources)(fence)
    for dataset in fence.promotion_datasets:
        await _override(_publish_validated_artifact_dataset)(dataset)


def _provider_directory_profile_selection_catalog() -> dict[str, Any]:
    """Load the deployed reviewed catalog without coupling module import order."""

    from api.provider_directory_sources import provider_directory_source_catalog

    return provider_directory_source_catalog()


async def _verify_active_profile_selection_at_cutover() -> None:
    """Recompute a global Profile proof inside the atomic cutover fence."""

    execution = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get()
    if execution is None:
        return
    await _override(assert_profile_selection_current_in_transaction)(
        execution.attestation,
        _override(_provider_directory_profile_selection_catalog)(),
    )


async def _cutover_provider_directory_artifact_sources(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> None:
    from process.provider_directory_published_source_replacement import cutover_sources

    await cutover_sources(monolith_module(), fence)


async def _supersede_artifact_dataset_incumbent(
    dataset: ProviderDirectoryArtifactDataset,
) -> None:
    incumbent_dataset_id = dataset.expected_incumbent_dataset_id
    if not incumbent_dataset_id:
        return
    superseded_count = await monolith_override("db", db).status(
        f"""
        UPDATE {monolith_attr("_qt")(monolith_attr("_schema")(), _override(ProviderDirectoryEndpointDataset).__tablename__)}
           SET status = :superseded_status,
               is_current = false,
               superseded_at = now()
         WHERE dataset_id = :incumbent_dataset_id
           AND endpoint_id = :endpoint_id
           AND status = :published_status
           AND is_current = true
           AND superseded_at IS NULL;
        """,
        incumbent_dataset_id=incumbent_dataset_id,
        endpoint_id=dataset.endpoint_id,
        published_status=monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED),
        superseded_status=monolith_attr("ENDPOINT_DATASET_SUPERSEDED"),
    )
    if _override(_coerce_rowcount)(superseded_count) != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_current_changed")


async def _publish_validated_artifact_dataset(
    dataset: ProviderDirectoryArtifactDataset,
) -> None:
    """Publish one validated artifact dataset under its immutable identity."""
    publish_sql, parameters = _override(_artifact_dataset_publication_statement)(dataset)
    promoted_count = await monolith_override("db", db).status(publish_sql, **parameters)
    if _override(_coerce_rowcount)(promoted_count) != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_candidate_changed")


def _build_prepared_artifact_stage(
    schema: str,
    stage_table: str,
    target_relation: str,
    rename_stage_indexes: Callable[[str, str], Awaitable[None]],
    build_fence: ProviderDirectoryArtifactBuildFence | None,
    promotion_identities: tuple[ProviderDirectoryArtifactPromotionIdentity, ...],
    partition_swap_plan: Any,
) -> ProviderDirectoryPreparedArtifactStage:
    retired_overlay_relation = next(
        (
            getattr(identity.stage, "retired_overlay_relation", None)
            for identity in promotion_identities
            if getattr(identity.stage, "retired_overlay_relation", None)
        ),
        None,
    )
    return _override(ProviderDirectoryPreparedArtifactStage)(
        schema=schema,
        stage_table=stage_table,
        target_relation=target_relation,
        rename_stage_indexes=rename_stage_indexes,
        build_fence=build_fence,
        partition_swap_plan=partition_swap_plan,
        retired_overlay_relation=retired_overlay_relation,
    )


async def _finish_locked_artifact_stage_swap(
    schema: str,
    target_relation: str,
    prepared_stage: ProviderDirectoryPreparedArtifactStage,
    active_fence: Any,
    promotion_identities: tuple[ProviderDirectoryArtifactPromotionIdentity, ...],
    partition_swap_plan: Any,
) -> None:
    from process import provider_directory_address_overlay_cutover as overlay_cutover
    from process import provider_directory_address_overlay_partitioning as overlay_partitioning

    if partition_swap_plan is not None:
        await overlay_partitioning.lock_partition_swap_relations_nowait(
            monolith_override("db", db).status, monolith_module(), schema, target_relation, partition_swap_plan
        )
    else:
        await _override(_lock_provider_directory_artifact_tables)(
            schema, _override(_provider_directory_prepared_stage_relations)(prepared_stage)
        )
    await _override(_observe_provider_directory_artifact_promotion_revisions)(promotion_identities, before=True)
    await _override(_install_provider_directory_prepared_stage)(prepared_stage)
    await _override(_finish_provider_directory_prepared_stage)(prepared_stage)
    await _override(_record_address_alias_artifact_generation)(prepared_stage)
    if active_fence is not None:
        await _override(_promote_provider_directory_artifact_datasets)(active_fence)
    await _override(_observe_provider_directory_artifact_promotion_revisions)(promotion_identities)
    overlay_cutover.record_promoted_overlay_revision(monolith_module(), promotion_identities)


async def _promote_provider_directory_artifact_stage_transaction(
    schema: str,
    stage_table: str,
    target_relation: str,
    rename_stage_indexes: Callable[[str, str], Awaitable[None]],
    build_fence: ProviderDirectoryArtifactBuildFence | None,
    cutover_timeout: asyncio.Timeout | None = None,
    promotion_identities: tuple[ProviderDirectoryArtifactPromotionIdentity, ...] = (),
    partition_swap_plan: Any = None,
) -> None:
    """Run only the bounded metadata swap inside one database transaction."""
    prepared_stage = _build_prepared_artifact_stage(
        schema,
        stage_table,
        target_relation,
        rename_stage_indexes,
        build_fence,
        promotion_identities,
        partition_swap_plan,
    )
    async with monolith_override("profile_artifact_custody", profile_artifact_custody).cutover_transaction(
        monolith_module(), "stage", prepared_stage
    ):
        await monolith_override("db", db).status(
            f"SET LOCAL lock_timeout = '{monolith_attr('PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT')}';"
        )
        await monolith_override("db", db).status(
            f"SET LOCAL statement_timeout = '{monolith_attr('PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_STATEMENT_TIMEOUT')}';"
        )
        await _override(_acquire_provider_directory_artifact_cutover_lock)(prepared_stage)
        await monolith_override("db", db).scalar(
            monolith_override("address_alias_sql", address_alias_sql).alias_advisory_xact_lock_sql()
        )
        await _override(_verify_active_profile_selection_at_cutover)()
        active_fence = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE").get()
        if active_fence is not None:
            await _override(_lock_artifact_cutover_fence)(active_fence)
        _override(_tighten_provider_directory_artifact_cutover_timeout)(cutover_timeout, active_fence)
        await _override(_assert_provider_directory_artifact_build_fence)(prepared_stage)
        await _finish_locked_artifact_stage_swap(
            schema, target_relation, prepared_stage, active_fence, promotion_identities, partition_swap_plan
        )


async def ensure_provider_directory_published_source_alias(
    *,
    source_id: str,
    expected_dataset_id: str,
    expected_root_run_id: str,
) -> None:
    """Reconcile one proven published alias under its exact dataset fence."""

    fence = await _override(_resolve_provider_directory_artifact_datasets)(
        [source_id],
        should_select_validated_candidates=False,
    )
    if len(fence.datasets) != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_published_source_alias_fence_changed")
    dataset = fence.datasets[0]
    if (
        dataset.source_id != source_id
        or dataset.dataset_id != expected_dataset_id
        or dataset.evidence_run_id != expected_root_run_id
        or dataset.status != monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
        or dataset.is_current is not True
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_published_source_alias_fence_changed")
    if dataset.reconcile_source_alias_on_cutover:
        async with monolith_override("db", db).transaction():
            await _override(_lock_and_verify_artifact_dataset_fence)(fence)
            await _override(_cutover_provider_directory_artifact_sources)(fence)

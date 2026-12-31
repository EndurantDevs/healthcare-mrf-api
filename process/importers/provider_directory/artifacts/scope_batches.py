# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Artifact source and resource scope batch execution, materialization, and table cleanup."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterable, Mapping
from typing import Any

from db.models import ProviderDirectorySource, db
from process import provider_directory_profile_artifact_custody as profile_artifact_custody
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process.importers.provider_directory.artifact_sql import (
    _artifact_resource_batch_insert_sql,
    _artifact_resource_batch_projection_sql,
    _artifact_resource_batch_select_sql,
    _provider_directory_artifact_projection_values,
    _provider_directory_artifact_source_insert_sql,
    _provider_directory_artifact_source_projection_sql,
    _provider_directory_artifact_source_select_sql,
)
from process.importers.provider_directory.artifacts.scope_layout import (
    _project_artifact_batch_capacity,
    _provider_directory_artifact_scope_batch_size,
)
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDataset,
    ProviderDirectoryArtifactDatasetFence,
    _ArtifactResourceMaterializationContext,
    _ArtifactResourceMaterializationState,
    _coerce_rowcount,
    _ProviderDirectoryArtifactScopeBatchProjection,
    _ProviderDirectoryArtifactScopeTableProjection,
)

__all__ = (
    "_ArtifactScopeBatchProjectionPlan",
    "_analyze_artifact_scope_table",
    "_artifact_dataset_projection_batches",
    "_artifact_resource_materialization_context",
    "_artifact_scope_resource_datasets",
    "_artifact_source_scope_batches",
    "_assert_artifact_resource_batches",
    "_assert_artifact_source_batches",
    "_cleanup_failed_artifact_scope",
    "_drain_artifact_scope_cleanup",
    "_drop_artifact_scope_tables",
    "_execute_admitted_artifact_resource_batch",
    "_execute_artifact_resource_batch",
    "_execute_artifact_source_batch",
    "_insert_artifact_source_batch",
    "_insert_projected_artifact_resource_batch",
    "_is_artifact_cursor_continuing",
    "_is_artifact_resource_iteration_continuing",
    "_log_artifact_resource_batch",
    "_materialize_provider_directory_artifact_resource_dataset",
    "_materialize_provider_directory_artifact_resource_scope",
    "_materialize_provider_directory_artifact_source_scope",
    "_next_artifact_resource_id",
    "_validate_artifact_resource_batch_coordinate",
    "_validate_artifact_resource_inserted_rows",
    "_validate_artifact_source_batch",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _assert_artifact_source_batches(
    source_ids: list[str],
    projection: _ProviderDirectoryArtifactScopeTableProjection,
) -> None:
    """Refuse an incomplete or reordered signed source write plan."""

    expected_source_ids = sorted(set(source_ids))
    if projection.resource_type != "source" or len(projection.batches) != len(expected_source_ids):
        raise RuntimeError("provider_directory_artifact_scope_batch_projection_invalid")
    for batch_number, (source_id, batch) in enumerate(
        zip(
            expected_source_ids,
            projection.batches,
            strict=True,
        ),
        start=1,
    ):
        if (
            batch.batch_number != batch_number
            or batch.source_id != source_id
            or batch.dataset_id is not None
            or batch.evidence_run_id is not None
            or batch.resource_type != "source"
            or batch.after_resource_id is not None
            or batch.last_resource_id is not None
            or batch.projected_rows != 1
            or batch.projected_logical_bytes < 1
        ):
            raise RuntimeError("provider_directory_artifact_scope_batch_projection_invalid")


def _assert_artifact_resource_batches(
    dataset: ProviderDirectoryArtifactDataset,
    resource_type: str,
    projection_batches: tuple[
        _ProviderDirectoryArtifactScopeBatchProjection,
        ...,
    ],
    *,
    batch_size: int,
) -> None:
    """Require a complete ordered plan ending in one signed zero probe."""

    if not projection_batches:
        raise RuntimeError("provider_directory_artifact_scope_batch_projection_invalid")
    after_resource_id: str | None = None
    for batch_number, batch in enumerate(projection_batches, start=1):
        is_terminal = batch_number == len(projection_batches)
        if (
            batch.batch_number != batch_number
            or batch.source_id != dataset.source_id
            or batch.dataset_id != dataset.dataset_id
            or batch.evidence_run_id != dataset.evidence_run_id
            or batch.resource_type != resource_type
            or batch.after_resource_id != after_resource_id
        ):
            raise RuntimeError("provider_directory_artifact_scope_batch_projection_invalid")
        if is_terminal:
            if batch.projected_rows != 0 or batch.projected_logical_bytes != 0 or batch.last_resource_id is not None:
                raise RuntimeError("provider_directory_artifact_scope_terminal_projection_invalid")
            continue
        if (
            not 1 <= batch.projected_rows <= batch_size
            or batch.projected_logical_bytes < 1
            or batch.last_resource_id is None
            or batch.last_resource_id == after_resource_id
        ):
            raise RuntimeError("provider_directory_artifact_scope_batch_projection_invalid")
        after_resource_id = batch.last_resource_id


def _artifact_source_scope_batches(
    source_ids: Iterable[str],
    projection: _ProviderDirectoryArtifactScopeTableProjection | None,
) -> tuple[_ProviderDirectoryArtifactScopeBatchProjection, ...]:
    """Return frozen or synthetic source-scope batches."""
    if projection is not None:
        return projection.batches
    return tuple(
        _override(_ProviderDirectoryArtifactScopeBatchProjection)(
            batch_number=batch_number,
            source_id=source_id,
            dataset_id=None,
            evidence_run_id=None,
            resource_type="source",
            after_resource_id=None,
            last_resource_id=None,
            projected_rows=-1,
            projected_logical_bytes=0,
        )
        for batch_number, source_id in enumerate(
            sorted(set(source_ids)),
            start=1,
        )
    )


def _validate_artifact_source_batch(
    batch: _ProviderDirectoryArtifactScopeBatchProjection,
    expected_batch_number: int,
) -> None:
    """Require one source batch to retain its frozen coordinate."""
    if (
        batch.batch_number != expected_batch_number
        or batch.resource_type != "source"
        or batch.dataset_id is not None
        or batch.evidence_run_id is not None
        or batch.after_resource_id is not None
        or batch.last_resource_id is not None
    ):
        raise RuntimeError("provider_directory_artifact_scope_batch_projection_invalid")


async def _insert_artifact_source_batch(
    batch: _ProviderDirectoryArtifactScopeBatchProjection,
    projection: _ProviderDirectoryArtifactScopeTableProjection | None,
    projection_sql: str,
    insert_sql: str,
) -> int:
    """Validate and insert one source-scope batch under admission."""
    if projection is not None:
        projection_row = await monolith_override("db", db).first(
            projection_sql,
            source_ids=[batch.source_id],
        )
        observed_rows, observed_bytes, observed_cursor = _override(_provider_directory_artifact_projection_values)(
            projection_row
        )
        if (
            observed_rows != batch.projected_rows
            or observed_bytes != batch.projected_logical_bytes
            or observed_cursor is not None
        ):
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_source_projection_changed"
            )
    if monolith_override("profile_scope_copy", profile_scope_copy).is_enabled(monolith_module()):
        return await monolith_override("profile_scope_copy", profile_scope_copy).copy_batch(
            monolith_module(),
            _override(ProviderDirectorySource),
            batch,
            _override(_provider_directory_artifact_source_select_sql)(
                _override(ProviderDirectorySource), monolith_attr("_schema")()
            ),
            {"source_ids": [batch.source_id]},
        )
    return await monolith_override("profile_artifact_custody", profile_artifact_custody).execute_insert(
        monolith_module(), insert_sql, {"source_ids": [batch.source_id]}
    )


async def _execute_artifact_source_batch(
    batch: _ProviderDirectoryArtifactScopeBatchProjection,
    projection: _ProviderDirectoryArtifactScopeTableProjection | None,
    projection_sql: str,
    insert_sql: str,
    *,
    relation_ref: str | None = None,
) -> int:
    """Execute one source batch through its capacity-safe path."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if projection is None:
        if admission is not None and admission.geometry.bounded_admission:
            raise RuntimeError("provider_directory_profile_capacity_artifact_projection_required")
        return _override(_coerce_rowcount)(
            await monolith_attr("_provider_directory_profile_capacity_status")(
                insert_sql,
                source_ids=[batch.source_id],
            )
        )
    if admission is not None:
        async with monolith_attr("_profile_capacity_mutation_window")("artifact_scope", (relation_ref,)):
            if admission.geometry.bounded_admission:
                await _override(_project_artifact_batch_capacity)(admission, relation_ref, batch)
            await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
                admission,
                control_operation_counts={"artifact_scope_payload": 1},
            )
            async with monolith_override("profile_scope_copy", profile_scope_copy).payload_transaction(
                monolith_module(),
                "source",
                relation_ref,
                batch,
                projection,
                insert_sql,
                {"source_ids": [batch.source_id]},
            ):
                inserted = await _override(_insert_artifact_source_batch)(batch, projection, projection_sql, insert_sql)
                if inserted != batch.projected_rows:
                    raise _override(ProviderDirectoryArtifactBuildStale)(
                        "provider_directory_artifact_source_projection_changed"
                    )
            return inserted
    from process.provider_directory_cms_preparation import (
        active_nonprofile_sql_transaction,
    )

    async with active_nonprofile_sql_transaction(monolith_module()):
        return await _override(_insert_artifact_source_batch)(batch, projection, projection_sql, insert_sql)


async def _analyze_artifact_scope_table(
    schema: str,
    table_name: str,
) -> None:
    """Analyze one artifact-scope table under its signed WAL budget."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None:
        await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
            admission,
            control_operation_counts={"artifact_scope_analyze": 1},
        )
    await monolith_override("profile_artifact_custody", profile_artifact_custody).status(
        monolith_module(),
        "artifact_scope_analyze",
        monolith_attr("_unscoped_qt")(schema, table_name),
        f"ANALYZE {monolith_attr('_qt')(schema, table_name)};",
    )


async def _materialize_provider_directory_artifact_source_scope(
    schema: str,
    table_name: str,
    source_ids: list[str],
    *,
    projection: (_ProviderDirectoryArtifactScopeTableProjection | None) = None,
) -> int:
    """Materialize the exact bounded source rows for an artifact scope."""

    model = _override(ProviderDirectorySource)
    insert_sql = _override(_provider_directory_artifact_source_insert_sql)(
        model,
        schema,
        table_name,
    )
    projection_sql = _override(_provider_directory_artifact_source_projection_sql)(
        model,
        schema,
    )
    if projection is not None:
        monolith_attr("_assert_provider_directory_artifact_source_projection_batches")(
            source_ids,
            projection,
        )
    batches = _override(_artifact_source_scope_batches)(source_ids, projection)
    total_rows = 0
    for expected_batch_number, batch in enumerate(batches, start=1):
        if projection is not None:
            _override(_validate_artifact_source_batch)(batch, expected_batch_number)
        inserted_rows = await _override(_execute_artifact_source_batch)(
            batch,
            projection,
            projection_sql,
            insert_sql,
            relation_ref=monolith_attr("_unscoped_qt")(schema, table_name),
        )
        if inserted_rows < 0 or (projection is not None and inserted_rows != batch.projected_rows):
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_source_projection_changed"
            )
        total_rows += inserted_rows
    if projection is not None and total_rows != projection.projected_rows:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_source_projection_changed")
    if not monolith_override("profile_scope_copy", profile_scope_copy).is_enabled(monolith_module()):
        await _override(_analyze_artifact_scope_table)(schema, table_name)
    return total_rows


_ArtifactScopeBatchProjectionPlan = tuple[
    _ProviderDirectoryArtifactScopeBatchProjection,
    ...,
]


def _validate_artifact_resource_batch_coordinate(
    expected_batch: _ProviderDirectoryArtifactScopeBatchProjection | None,
    state: _ArtifactResourceMaterializationState,
    dataset: ProviderDirectoryArtifactDataset,
    resource_type: str,
) -> None:
    """Require one projected batch to retain its immutable coordinate."""
    if expected_batch is not None and (
        expected_batch.batch_number != state.expected_batch_number
        or expected_batch.source_id != dataset.source_id
        or expected_batch.dataset_id != dataset.dataset_id
        or expected_batch.evidence_run_id != dataset.evidence_run_id
        or expected_batch.storage_schema != dataset.storage_schema
        or expected_batch.resource_type != resource_type
        or expected_batch.after_resource_id != state.after_resource_id
    ):
        raise RuntimeError("provider_directory_artifact_scope_batch_projection_invalid")


async def _insert_projected_artifact_resource_batch(
    model: Any,
    schema: str,
    insert_sql: str,
    insert_params_by_name: Mapping[str, Any],
    expected_batch: _ProviderDirectoryArtifactScopeBatchProjection,
) -> int:
    """Insert one projected resource batch after exact preflight."""
    projection_row = await monolith_override("db", db).first(
        _override(_artifact_resource_batch_projection_sql)(model, schema, expected_batch),
        **insert_params_by_name,
    )
    observed_rows, observed_bytes, observed_cursor = _override(_provider_directory_artifact_projection_values)(
        projection_row
    )
    if (
        observed_rows != expected_batch.projected_rows
        or observed_bytes != expected_batch.projected_logical_bytes
        or observed_cursor != expected_batch.last_resource_id
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_resource_projection_changed")
    if observed_rows == 0:
        return 0
    if monolith_override("profile_scope_copy", profile_scope_copy).is_enabled(monolith_module()):
        return await monolith_override("profile_scope_copy", profile_scope_copy).copy_batch(
            monolith_module(),
            model,
            expected_batch,
            _override(_artifact_resource_batch_select_sql)(model, schema, expected_batch),
            insert_params_by_name,
        )
    return await monolith_override("profile_artifact_custody", profile_artifact_custody).execute_insert(
        monolith_module(), insert_sql, insert_params_by_name
    )


async def _execute_artifact_resource_batch(
    model: Any,
    schema: str,
    insert_sql: str,
    insert_params_by_name: Mapping[str, Any],
    expected_batch: (_ProviderDirectoryArtifactScopeBatchProjection | None),
    *,
    relation_ref: str | None = None,
) -> int:
    """Execute one resource batch through projected or legacy admission."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if expected_batch is None and admission is not None and admission.geometry.bounded_admission:
        raise RuntimeError("provider_directory_profile_capacity_artifact_projection_required")
    if expected_batch is not None and admission is not None:
        return await _override(_execute_admitted_artifact_resource_batch)(
            model, schema, insert_sql, insert_params_by_name, expected_batch, relation_ref, admission
        )
    if expected_batch is not None:
        from process.provider_directory_cms_preparation import (
            active_nonprofile_sql_transaction,
        )

        async with active_nonprofile_sql_transaction(monolith_module()):
            return await _override(_insert_projected_artifact_resource_batch)(
                model,
                schema,
                insert_sql,
                insert_params_by_name,
                expected_batch,
            )
    return _override(_coerce_rowcount)(
        await monolith_attr("_provider_directory_profile_capacity_status")(
            insert_sql,
            **insert_params_by_name,
        )
    )


async def _execute_admitted_artifact_resource_batch(
    model, schema, insert_sql, insert_params_by_name, expected_batch, relation_ref, admission
):
    """Keep the original zero probe, projection, reservation and exact insert sequence."""
    if expected_batch.projected_rows == 0:
        async with monolith_override("profile_scope_copy", profile_scope_copy).payload_transaction(
            monolith_module(),
            "resource",
            relation_ref,
            expected_batch,
            None,
            insert_sql,
            insert_params_by_name,
            mutating=expected_batch.projected_rows != 0,
        ):
            return await _override(_insert_projected_artifact_resource_batch)(
                model, schema, insert_sql, insert_params_by_name, expected_batch
            )
    async with monolith_attr("_profile_capacity_mutation_window")("artifact_scope", (relation_ref,)):
        if admission.geometry.bounded_admission:
            await _override(_project_artifact_batch_capacity)(admission, relation_ref, expected_batch)
        await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
            admission,
            control_operation_counts={"artifact_scope_payload": 1},
        )
        async with monolith_override("profile_scope_copy", profile_scope_copy).payload_transaction(
            monolith_module(),
            "resource",
            relation_ref,
            expected_batch,
            None,
            insert_sql,
            insert_params_by_name,
            mutating=expected_batch.projected_rows != 0,
        ):
            inserted = await _override(_insert_projected_artifact_resource_batch)(
                model, schema, insert_sql, insert_params_by_name, expected_batch
            )
            if inserted != expected_batch.projected_rows:
                raise _override(ProviderDirectoryArtifactBuildStale)(
                    "provider_directory_artifact_resource_projection_changed"
                )
        return inserted


async def _next_artifact_resource_id(
    schema: str,
    table_name: str,
    dataset: ProviderDirectoryArtifactDataset,
    previous_resource_id: str | None,
) -> str:
    """Return the next strict keyset cursor for a legacy batch."""
    next_resource_id = monolith_attr("_clean_text")(
        await monolith_override("db", db).scalar(
            f"SELECT MAX(resource_id) FROM {monolith_attr('_qt')(schema, table_name)} WHERE source_id = :source_id;",
            source_id=dataset.source_id,
        )
    )
    if next_resource_id is None or next_resource_id == previous_resource_id:
        raise RuntimeError("provider_directory_artifact_scope_batch_cursor_invalid")
    return next_resource_id


def _log_artifact_resource_batch(
    context: _ArtifactResourceMaterializationContext,
    state: _ArtifactResourceMaterializationState,
    inserted_rows: int,
    batch_started_at: float,
) -> None:
    """Log one completed artifact resource batch."""
    monolith_logger().info(
        "Materialized Provider Directory artifact scope batch "
        "table=%s source_id=%s dataset_id=%s resource_type=%s "
        "batch=%d rows=%d total_rows=%d elapsed_seconds=%.3f",
        context.table_name,
        context.dataset.source_id,
        context.dataset.dataset_id,
        context.resource_type,
        state.batch_number,
        inserted_rows,
        state.total_rows,
        monolith_override("time", time).monotonic() - batch_started_at,
    )


async def _is_artifact_cursor_continuing(context, state, expected_batch, inserted_rows):
    """Choose the next cursor from the frozen batch or the live keyset."""
    if expected_batch is not None:
        if expected_batch.last_resource_id is None:
            raise RuntimeError("provider_directory_artifact_scope_batch_projection_invalid")
        state.after_resource_id = expected_batch.last_resource_id
        return True
    if inserted_rows < context.batch_size:
        return False
    state.after_resource_id = await _override(_next_artifact_resource_id)(
        context.schema,
        context.table_name,
        context.dataset,
        state.after_resource_id,
    )
    return True


async def _is_artifact_resource_iteration_continuing(
    context: _ArtifactResourceMaterializationContext,
    state: _ArtifactResourceMaterializationState,
    expected_batch: _ProviderDirectoryArtifactScopeBatchProjection | None,
) -> bool:
    """Execute one resource batch and advance its bounded cursor."""
    _override(_validate_artifact_resource_batch_coordinate)(
        expected_batch,
        state,
        context.dataset,
        context.resource_type,
    )
    batch_started_at = monolith_override("time", time).monotonic()
    insert_params_by_name = {
        "source_id": context.dataset.source_id,
        "dataset_id": context.dataset.dataset_id,
        "evidence_run_id": context.dataset.evidence_run_id,
        "resource_type": context.resource_type,
        "after_resource_id": state.after_resource_id,
        "scope_batch_size": context.batch_size,
    }
    inserted_rows = await _override(_execute_artifact_resource_batch)(
        context.model,
        context.schema,
        context.insert_sql,
        insert_params_by_name,
        expected_batch,
        relation_ref=monolith_attr("_unscoped_qt")(context.schema, context.table_name),
    )
    _override(_validate_artifact_resource_inserted_rows)(
        inserted_rows,
        context.batch_size,
        expected_batch,
    )
    if inserted_rows == 0:
        state.is_terminal_projection_observed = expected_batch is not None
        return False
    state.total_rows += inserted_rows
    state.batch_number += 1
    _override(_log_artifact_resource_batch)(
        context,
        state,
        inserted_rows,
        batch_started_at,
    )
    return await _override(_is_artifact_cursor_continuing)(context, state, expected_batch, inserted_rows)


def _validate_artifact_resource_inserted_rows(
    inserted_rows: int,
    batch_size: int,
    expected_batch: (_ProviderDirectoryArtifactScopeBatchProjection | None),
) -> None:
    """Require observed rows to fit both batch and signed projection."""
    if inserted_rows < 0 or inserted_rows > batch_size:
        raise RuntimeError("provider_directory_artifact_scope_batch_row_count_invalid")
    if expected_batch is not None and (inserted_rows != expected_batch.projected_rows):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_resource_projection_changed")


def _artifact_resource_materialization_context(
    schema: str,
    table_name: str,
    model: Any,
    dataset: ProviderDirectoryArtifactDataset,
    resource_type: str,
    batch_size: int,
) -> _ArtifactResourceMaterializationContext:
    """Return immutable inputs shared by every resource batch."""
    return _override(_ArtifactResourceMaterializationContext)(
        schema=schema,
        table_name=table_name,
        model=model,
        dataset=dataset,
        resource_type=resource_type,
        insert_sql=_override(_artifact_resource_batch_insert_sql)(
            model,
            schema,
            table_name,
            dataset,
        ),
        batch_size=batch_size,
    )


async def _materialize_provider_directory_artifact_resource_dataset(
    schema: str,
    table_name: str,
    model: Any,
    dataset: ProviderDirectoryArtifactDataset,
    resource_type: str,
    *,
    batch_size: int,
    projection_batches: _ArtifactScopeBatchProjectionPlan | None = None,
) -> int:
    """Project one immutable source/dataset pair in bounded keyset batches."""
    context = _override(_artifact_resource_materialization_context)(
        schema,
        table_name,
        model,
        dataset,
        resource_type,
        batch_size,
    )
    if projection_batches is not None:
        monolith_attr("_assert_provider_directory_artifact_resource_projection_batches")(
            dataset,
            resource_type,
            projection_batches,
            batch_size=batch_size,
        )
    expected_batches = iter(projection_batches or ())
    state = _override(_ArtifactResourceMaterializationState)()
    while True:
        expected_batch = next(expected_batches, None) if projection_batches is not None else None
        if projection_batches is not None and expected_batch is None:
            if not state.is_terminal_projection_observed:
                raise _override(ProviderDirectoryArtifactBuildStale)(
                    "provider_directory_artifact_resource_projection_changed"
                )
            break
        state.expected_batch_number += 1
        should_continue = await _override(_is_artifact_resource_iteration_continuing)(
            context,
            state,
            expected_batch,
        )
        if not should_continue:
            break
    if projection_batches is not None and (
        not state.is_terminal_projection_observed or next(expected_batches, None) is not None
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_resource_projection_changed")
    return state.total_rows


def _artifact_scope_resource_datasets(
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    resource_type: str,
) -> list[ProviderDirectoryArtifactDataset]:
    """Return selected datasets that contribute one resource relation."""
    return sorted(
        (
            dataset
            for dataset in fence.datasets
            if resource_type in resource_types and resource_type in dataset.artifact_resources
        ),
        key=lambda dataset: (dataset.source_id, dataset.dataset_id),
    )


def _artifact_dataset_projection_batches(
    projection: _ProviderDirectoryArtifactScopeTableProjection | None,
    dataset: ProviderDirectoryArtifactDataset,
) -> tuple[_ProviderDirectoryArtifactScopeBatchProjection, ...] | None:
    """Return the frozen projection batches for one selected dataset."""
    if projection is None:
        return None
    return tuple(
        batch
        for batch in projection.batches
        if batch.source_id == dataset.source_id
        and batch.dataset_id == dataset.dataset_id
        and batch.evidence_run_id == dataset.evidence_run_id
    )


async def _materialize_provider_directory_artifact_resource_scope(
    schema: str,
    table_name: str,
    model: Any,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    *,
    batch_size: int | None = None,
    projection: (_ProviderDirectoryArtifactScopeTableProjection | None) = None,
) -> int:
    """Materialize one bounded resource relation from the fenced datasets."""
    resource_type = monolith_attr("RESOURCE_TYPES_BY_MODEL")[model]
    resolved_batch_size = batch_size or _override(_provider_directory_artifact_scope_batch_size)()
    total_rows = 0
    for dataset in _override(_artifact_scope_resource_datasets)(fence, resource_types, resource_type):
        total_rows += await _override(_materialize_provider_directory_artifact_resource_dataset)(
            schema,
            table_name,
            model,
            dataset,
            resource_type,
            batch_size=resolved_batch_size,
            projection_batches=_override(_artifact_dataset_projection_batches)(
                projection,
                dataset,
            ),
        )
    if projection is not None and total_rows != projection.projected_rows:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_resource_projection_changed")
    if not monolith_override("profile_scope_copy", profile_scope_copy).is_enabled(monolith_module()):
        await _override(_analyze_artifact_scope_table)(schema, table_name)
    return total_rows


async def _cleanup_failed_artifact_scope(
    schema: str,
    created_tables: list[str],
    materialization_error: BaseException,
) -> None:
    """Drain partial scratch tables or combine materialization failures."""
    try:
        await _override(_drain_artifact_scope_cleanup)(schema, created_tables)
    except BaseException as cleanup_error:
        if not (
            isinstance(materialization_error, monolith_override("asyncio", asyncio).CancelledError)
            and isinstance(cleanup_error, monolith_override("asyncio", asyncio).CancelledError)
        ):
            raise BaseExceptionGroup(
                "provider_directory_artifact_materialization_and_cleanup_failed",
                [materialization_error, cleanup_error],
            ) from materialization_error


async def _drain_artifact_scope_cleanup(
    schema: str,
    table_names: list[str],
) -> None:
    """Finish exact scope cleanup before propagating repeated cancellation."""

    cleanup_task = monolith_override("asyncio", asyncio).create_task(
        _override(_drop_artifact_scope_tables)(schema, table_names)
    )
    cancellation_error: asyncio.CancelledError | None = None
    while not cleanup_task.done():
        try:
            await monolith_override("asyncio", asyncio).shield(cleanup_task)
        except monolith_override("asyncio", asyncio).CancelledError as exc:
            cancellation_error = exc
            continue
    cleanup_task.result()
    if cancellation_error is not None:
        raise cancellation_error


async def _drop_artifact_scope_tables(
    schema: str,
    table_names: list[str],
) -> None:
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    for table_name in reversed(table_names):
        try:
            if capacity_admission is not None:
                await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
                    capacity_admission,
                    control_operation_counts={"artifact_scope_drop": 1},
                )
            await monolith_override("profile_artifact_custody", profile_artifact_custody).status(
                monolith_module(),
                "artifact_scope_drop",
                monolith_attr("_unscoped_qt")(schema, table_name),
                f"DROP TABLE IF EXISTS {monolith_attr('_qt')(schema, table_name)};",
            )
        except Exception:
            monolith_logger().warning(
                "Failed to clean Provider Directory artifact scope %s",
                table_name,
                exc_info=True,
            )
            if capacity_admission is not None:
                raise

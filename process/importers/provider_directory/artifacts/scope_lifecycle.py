# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Artifact scope transactions, recovery coordinates, and wave materialization."""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import AsyncGenerator, Generator, Iterable, Mapping
from functools import partial
from typing import Any

from db.models import ProviderDirectorySource, db
from process import provider_directory_profile_artifact_custody as profile_artifact_custody
from process import provider_directory_profile_artifact_layout as profile_artifact_layout
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process.importers.provider_directory.artifacts.artifact_locks import (
    _discover_provider_directory_artifact_scope_tables,
    _provider_directory_artifact_scope_guard,
    _reap_provider_directory_artifact_scope_tables,
)
from process.importers.provider_directory.artifacts.dataset_resolution import (
    _resolve_provider_directory_artifact_datasets,
)
from process.importers.provider_directory.artifacts.fence_verification import _lock_and_verify_artifact_dataset_fence
from process.importers.provider_directory.artifacts.scope_batches import (
    _analyze_artifact_scope_table,
    _cleanup_failed_artifact_scope,
    _drain_artifact_scope_cleanup,
    _materialize_provider_directory_artifact_resource_scope,
    _materialize_provider_directory_artifact_source_scope,
)
from process.importers.provider_directory.artifacts.scope_layout import (
    _artifact_scope_consumption_owners,
    _artifact_scope_owner_relation_names,
    _artifact_scope_scratch_projection,
    _assert_provider_directory_artifact_scope_capacity,
    _create_provider_directory_artifact_scope_layout,
    _finish_artifact_scope_indexes,
    _provider_directory_artifact_scope_exact_projection,
    _provider_directory_artifact_scope_projection,
    _provider_directory_artifact_scope_table_name,
    _provider_directory_artifact_scope_table_prefix,
    _provider_directory_artifact_scope_workers,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDatasetFence,
    _ArtifactScopeConsumptionOwner,
    _ArtifactScopeMaterializationPlan,
    _ArtifactScopeRecoveryCoordinate,
    _ProviderDirectoryArtifactScopeExactProjection,
    _ProviderDirectoryArtifactScopeTableProjection,
    _ProviderDirectoryProfileCapacityAdmission,
)

__all__ = (
    "_admit_artifact_scope_totals",
    "_artifact_scope_materialization_plan",
    "_artifact_scope_prior_coordinates",
    "_artifact_scope_prior_owner",
    "_artifact_scope_projection_plan",
    "_artifact_scope_recovery_coordinates",
    "_artifact_scope_relation_identities",
    "_artifact_scope_tokens",
    "_assert_artifact_scope_prior_owner",
    "_assert_artifact_scope_recovery_identity",
    "_assert_artifact_scope_recovery_layouts",
    "_assert_artifact_scope_recovery_unreferenced",
    "_assert_artifact_scope_usage",
    "_assert_artifact_scope_usage_in_transaction",
    "_create_artifact_scope_layouts",
    "_create_artifact_scope_layouts_rows",
    "_create_recovery_artifact_scope_layouts",
    "_is_artifact_scope_recovery_referenced",
    "_materialize_artifact_resource_waves",
    "_materialize_artifact_scope_payload",
    "_materialize_artifact_scope_plan",
    "_materialize_artifact_scope_tables",
    "_preflight_provider_directory_artifact_scope_capacity",
    "_provider_directory_active_artifact_dataset_transaction",
    "_provider_directory_artifact_dataset_scope",
    "_record_artifact_scope_metrics",
    "_recover_provider_directory_artifact_scope",
    "_recover_provider_directory_artifact_scope_rows",
    "_replace_terminal_artifact_scope",
    "_reserve_artifact_scope_layout_wal",
    "_resolved_artifact_scope_resource_types",
    "_yield_artifact_dataset_scope",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _observe_profile_capacity_wave(*args: Any, **kwargs: Any) -> Any:
    return monolith_attr("_observe_profile_capacity_wave")(*args, **kwargs)


@contextlib.asynccontextmanager
async def _provider_directory_active_artifact_dataset_transaction() -> AsyncGenerator[None]:
    """Keep endpoint dataset identity stable during additive archive mutation."""
    from process import provider_directory_generic_source_artifacts as generic_artifacts

    fence = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE").get()
    if fence is None:
        yield
        return
    directory = monolith_module()
    database = monolith_override("db", db)
    if generic_artifacts.current(directory) is not None:
        async with database.transaction(), generic_artifacts.active_dataset_fence(directory, fence, database):
            yield
        return
    async with database.transaction():
        await _override(_lock_and_verify_artifact_dataset_fence)(fence, database)
        yield


async def _artifact_scope_projection_plan(
    schema: str,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    admission: _ProviderDirectoryProfileCapacityAdmission | None,
) -> tuple[
    dict[str, Any] | _ProviderDirectoryArtifactScopeExactProjection,
    _ProviderDirectoryArtifactScopeExactProjection | None,
    list[str],
]:
    """Resolve and validate either legacy or exact artifact-scope projection."""
    if admission is None:
        projection = await _override(_provider_directory_artifact_scope_projection)(
            resource_fence,
            resource_types,
        )
        _override(_assert_provider_directory_artifact_scope_capacity)(projection)
        reaped_tables = await _override(_reap_provider_directory_artifact_scope_tables)(schema)
        return projection, None, reaped_tables
    async with monolith_override("profile_scope_copy", profile_scope_copy).input_transaction(monolith_module()):
        exact_projection = await _override(_provider_directory_artifact_scope_exact_projection)(
            schema,
            resource_fence,
            resource_types,
            source_fence=fence,
            batch_size=admission.geometry.artifact_scope_batch_size,
        )
    monolith_attr("_assert_provider_directory_artifact_scope_exact_capacity")(exact_projection)
    return exact_projection, exact_projection, []


async def _materialize_artifact_scope_plan(
    schema: str,
    run_id: str | None,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    projection: _ProviderDirectoryArtifactScopeExactProjection | None,
    admission: _ProviderDirectoryProfileCapacityAdmission | None,
) -> tuple[dict[str, str], list[str]]:
    """Materialize one projection under its signed worker geometry."""
    return await _override(_materialize_artifact_scope_tables)(
        schema,
        run_id,
        fence,
        resource_types,
        resource_fence=resource_fence,
        projection=projection,
        batch_size=(admission.geometry.artifact_scope_batch_size if admission is not None else None),
        worker_count=(admission.geometry.artifact_scope_worker_count if admission is not None else None),
    )


@contextlib.contextmanager
def _artifact_scope_tokens(
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_fence: ProviderDirectoryArtifactDatasetFence,
    relation_overrides: Mapping[str, str],
) -> Generator[None]:
    """Install and restore artifact-scope context variables together."""
    relation_token = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").set(dict(relation_overrides))
    fence_token = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE").set(fence)
    resource_scope_token = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RESOURCE_SCOPE_SOURCE_IDS").set(
        tuple(resource_fence.source_ids)
    )
    try:
        yield
    finally:
        monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RESOURCE_SCOPE_SOURCE_IDS").reset(resource_scope_token)
        monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE").reset(fence_token)
        monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").reset(relation_token)


@contextlib.asynccontextmanager
async def _yield_artifact_dataset_scope(
    schema: str,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_fence: ProviderDirectoryArtifactDatasetFence,
    relation_overrides: Mapping[str, str],
    created_tables: list[str],
    *,
    projection: _ProviderDirectoryArtifactScopeExactProjection | None = None,
) -> AsyncGenerator[ProviderDirectoryArtifactDatasetFence]:
    """Yield one scoped artifact fence and always drain its scratch tables."""
    try:
        identities = await _override(_artifact_scope_relation_identities)(
            schema,
            relation_overrides.values(),
        )
        if set(identities) != set(relation_overrides.values()):
            raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_identity_missing")
        with _override(_artifact_scope_tokens)(
            fence,
            resource_fence,
            relation_overrides,
        ):
            from process.provider_directory_profile_scope_reads import prepared_scope

            read_scope = (
                prepared_scope(
                    monolith_module(),
                    projection,
                    relation_overrides,
                    fence,
                    resource_fence,
                )
                if monolith_override("profile_scope_copy", profile_scope_copy).is_enabled(monolith_module())
                else monolith_override("contextlib", contextlib).nullcontext()
            )
            async with read_scope:
                yield fence
    except BaseException as scope_error:
        try:
            await _override(_drain_artifact_scope_cleanup)(schema, created_tables)
        except BaseException as cleanup_error:
            if not (
                isinstance(scope_error, monolith_override("asyncio", asyncio).CancelledError)
                and isinstance(cleanup_error, monolith_override("asyncio", asyncio).CancelledError)
            ):
                raise BaseExceptionGroup(
                    "provider_directory_artifact_scope_and_cleanup_failed",
                    [scope_error, cleanup_error],
                ) from scope_error
        raise
    else:
        await _override(_drain_artifact_scope_cleanup)(schema, created_tables)


def _resolved_artifact_scope_resource_types(
    resource_types: frozenset[str] | None,
) -> frozenset[str]:
    """Keep an explicit empty resource selection distinct from the default."""
    if resource_types is not None:
        return resource_types
    return monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_RESOURCE_TYPES")


@contextlib.asynccontextmanager
async def _provider_directory_artifact_dataset_scope(
    *,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...] | None,
    fence: ProviderDirectoryArtifactDatasetFence | None = None,
    resource_fence: ProviderDirectoryArtifactDatasetFence | None = None,
    metrics: dict[str, Any] | None = None,
    resource_types: frozenset[str] | None = None,
) -> AsyncGenerator[ProviderDirectoryArtifactDatasetFence]:
    """Materialize and clean one bounded alias-aware artifact source scope."""
    from process.provider_directory_generic_source_artifacts import current, reuse_artifact_scope
    from process.provider_directory_generic_source_policy import is_source_storage_required

    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    is_source_profile = is_source_storage_required() and capacity_admission is not None
    if current(monolith_module()) is not None or (is_source_storage_required() and not is_source_profile):
        yield await reuse_artifact_scope(monolith_module(), fence, resource_fence, metrics, resource_types)
        return
    schema = monolith_attr("_schema")()
    fence = fence or await _override(_resolve_provider_directory_artifact_datasets)(source_ids)
    materialized_resource_fence = resource_fence or fence
    scope_guard = (
        monolith_override("contextlib", contextlib).nullcontext()
        if is_source_profile
        else _override(_provider_directory_artifact_scope_guard)(schema)
    )
    async with scope_guard:
        scoped_resource_types = _override(_resolved_artifact_scope_resource_types)(resource_types)
        projection, exact_projection, reaped_tables = await _override(_artifact_scope_projection_plan)(
            schema,
            fence,
            materialized_resource_fence,
            scoped_resource_types,
            capacity_admission,
        )
        _override(_record_artifact_scope_metrics)(metrics, projection, reaped_tables)
        relation_overrides, created_tables = await _override(_materialize_artifact_scope_plan)(
            schema,
            run_id,
            fence,
            materialized_resource_fence,
            scoped_resource_types,
            exact_projection,
            capacity_admission,
        )
        if capacity_admission is not None:
            await monolith_override("profile_scope_copy", profile_scope_copy).completed_capacity(
                monolith_module(), schema, relation_overrides, exact_projection, created_tables
            )
        async with _override(_yield_artifact_dataset_scope)(
            schema,
            fence,
            materialized_resource_fence,
            relation_overrides,
            created_tables,
            projection=exact_projection,
        ) as scoped_fence:
            yield scoped_fence


def _record_artifact_scope_metrics(
    metrics: dict[str, Any] | None,
    projection: (dict[str, Any] | _ProviderDirectoryArtifactScopeExactProjection),
    reaped_tables: list[str],
) -> None:
    if metrics is None:
        return
    if isinstance(
        projection,
        _override(_ProviderDirectoryArtifactScopeExactProjection),
    ):
        metrics["artifact_scope_projected_rows"] = projection.projected_rows
        metrics["artifact_scope_projected_logical_bytes"] = projection.projected_logical_bytes
        metrics["artifact_scope_projection_hash"] = projection.projection_hash
        metrics["artifact_scope_projected_rows_by_resource"] = {
            table.resource_type: table.projected_rows for table in projection.tables
        }
        metrics["artifact_scope_projected_bytes_by_resource"] = {
            table.resource_type: table.projected_logical_bytes for table in projection.tables
        }
        metrics["artifact_scope_reaped_table_count"] = len(reaped_tables)
        return
    metrics["artifact_scope_dataset_count"] = projection["dataset_count"]
    metrics["artifact_scope_alias_count"] = projection["alias_count"]
    metrics["artifact_scope_dataset_rows"] = projection["dataset_rows"]
    metrics["artifact_scope_projected_rows"] = projection["projected_rows"]
    metrics["artifact_scope_resource_types"] = projection["resource_types"]
    metrics["artifact_scope_alias_amplification"] = projection["alias_amplification"]
    metrics["artifact_scope_projected_rows_by_resource"] = projection["projected_rows_by_resource"]
    metrics["artifact_scope_aliases_by_dataset"] = projection["aliases_by_dataset"]
    metrics["artifact_scope_reaped_table_count"] = len(reaped_tables)


async def _admit_artifact_scope_totals(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    projected_relations: list[
        tuple[
            str,
            profile_capacity.ProviderDirectoryProfileScratchProjection,
        ]
    ],
) -> None:
    """Admit aggregate artifact-scope data and WAL across all relations."""
    relation_refs = [relation_ref for relation_ref, _projection in projected_relations]
    scratch_projections = [scratch_projection for _relation_ref, scratch_projection in projected_relations]
    relation_cap = monolith_attr("_provider_directory_profile_capacity_relation_cap")(
        admission,
        "artifact_scope",
    )
    base_bytes = await monolith_attr("_provider_directory_profile_capacity_relation_bytes")(relation_refs)
    if admission.geometry.bounded_admission:
        admission.wal_tracker.relation_refs_by_class["artifact_scope"] = set(relation_refs)
        if base_bytes > relation_cap.max_scratch_bytes:
            raise RuntimeError("provider_directory_profile_capacity_artifact_bytes_exceeded")
        await monolith_attr("_assert_provider_directory_profile_wal_budget")(admission)
        return
    projected_growth_bytes = sum(scratch_projection.growth_bytes for scratch_projection in scratch_projections)
    projected_wal_bytes = sum(scratch_projection.wal_bytes for scratch_projection in scratch_projections)
    if (
        projected_growth_bytes > relation_cap.max_scratch_bytes
        or base_bytes + projected_growth_bytes > relation_cap.max_scratch_bytes
    ):
        raise RuntimeError("provider_directory_profile_capacity_artifact_growth_projected")
    if projected_wal_bytes > relation_cap.max_wal_bytes:
        raise RuntimeError("provider_directory_profile_capacity_artifact_wal_projected")
    await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
        admission,
        relation_wal_bytes={"artifact_scope": projected_wal_bytes},
    )


async def _preflight_provider_directory_artifact_scope_capacity(
    schema: str,
    relation_by_table: Mapping[str, str],
    projection: _ProviderDirectoryArtifactScopeExactProjection,
) -> None:
    """Admit the complete nine-table scratch scope before payload DML."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is None:
        return
    projections_by_table = {table_projection.table_name: table_projection for table_projection in projection.tables}
    if set(projections_by_table) != set(relation_by_table):
        raise RuntimeError("provider_directory_artifact_scope_projection_tables_invalid")
    projected_relations = [
        await _override(_artifact_scope_scratch_projection)(
            schema,
            scope_table_name,
            projections_by_table[base_table_name],
            admission,
        )
        for base_table_name, scope_table_name in sorted(relation_by_table.items())
    ]
    await _override(_admit_artifact_scope_totals)(admission, projected_relations)


async def _assert_artifact_scope_usage(
    schema: str,
    relation_by_table: Mapping[str, str],
    projection: _ProviderDirectoryArtifactScopeExactProjection,
    *,
    check_rows: bool = True,
) -> None:
    """Authenticate storage observations before touching closed SOURCE heaps."""
    async with monolith_override("profile_scope_copy", profile_scope_copy).source_read_transaction(monolith_module()):
        await _override(_assert_artifact_scope_usage_in_transaction)(
            schema, relation_by_table, projection, check_rows=check_rows
        )


async def _assert_artifact_scope_usage_in_transaction(
    schema: str,
    relation_by_table: Mapping[str, str],
    projection: _ProviderDirectoryArtifactScopeExactProjection,
    *,
    check_rows: bool = True,
) -> None:
    """Observe preventive storage/WAL limits and the final aggregate row count."""

    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is None:
        return
    relation_refs = [
        monolith_attr("_unscoped_qt")(schema, scope_table_name) for scope_table_name in relation_by_table.values()
    ]
    if check_rows:
        actual_rows = 0
        for relation_ref in relation_refs:
            actual_rows += int(await monolith_override("db", db).scalar(f"SELECT count(*) FROM {relation_ref};") or 0)
        if actual_rows > projection.projected_rows:
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_scope_observed_rows_exceeded"
            )
    relation_cap = monolith_attr("_provider_directory_profile_capacity_relation_cap")(
        admission,
        "artifact_scope",
    )
    actual_bytes = await monolith_attr("_provider_directory_profile_capacity_relation_bytes")(relation_refs)
    if actual_bytes > relation_cap.max_scratch_bytes:
        raise RuntimeError("provider_directory_profile_capacity_artifact_bytes_exceeded")
    await monolith_attr("_assert_provider_directory_profile_wal_budget")(admission)


def _artifact_scope_materialization_plan(
    run_id: str | None,
) -> _ArtifactScopeMaterializationPlan:
    """Return all deterministic scratch relation coordinates."""
    source_table = _override(_provider_directory_artifact_scope_table_name)(
        _override(ProviderDirectorySource).__tablename__,
        run_id,
    )
    created_tables: list[str] = []
    relation_by_table = {_override(ProviderDirectorySource).__tablename__: source_table}
    resource_scope_jobs: list[tuple[Any, str]] = []
    for model in monolith_attr("RESOURCE_MODELS"):
        scope_table = _override(_provider_directory_artifact_scope_table_name)(
            model.__tablename__,
            run_id,
        )
        relation_by_table[model.__tablename__] = scope_table
        resource_scope_jobs.append((model, scope_table))
    return _override(_ArtifactScopeMaterializationPlan)(
        source_table=source_table,
        created_tables=created_tables,
        relation_by_table=relation_by_table,
        resource_scope_jobs=tuple(resource_scope_jobs),
        model_by_table_name={
            model.__tablename__: model
            for model in (_override(ProviderDirectorySource), *monolith_attr("RESOURCE_MODELS"))
        },
    )


async def _create_artifact_scope_layouts(schema: str, plan: _ArtifactScopeMaterializationPlan) -> None:
    """Complete the bounded control group before releasing its exposure."""
    async with monolith_attr("_profile_capacity_mutation_window")(None):
        return await _override(_create_artifact_scope_layouts_rows)(schema, plan)


async def _create_artifact_scope_layouts_rows(
    schema: str,
    plan: _ArtifactScopeMaterializationPlan,
) -> None:
    """Create every admitted artifact-scope scratch layout."""
    await _override(_reserve_artifact_scope_layout_wal)()
    for base_table_name, scope_table_name in sorted(plan.relation_by_table.items()):
        plan.created_tables.append(scope_table_name)
        await _override(_create_provider_directory_artifact_scope_layout)(
            plan.model_by_table_name[base_table_name],
            schema,
            scope_table_name,
        )


async def _reserve_artifact_scope_layout_wal(*, statement_count: int | None = None) -> None:
    """Reserve only the DDL phase about to execute, retaining the signed total."""
    return await monolith_override(
        "profile_artifact_layout", profile_artifact_layout
    )._reserve_artifact_scope_layout_wal(monolith_module(), statement_count=statement_count)


def _artifact_scope_prior_owner(
    relation_name: str,
) -> tuple[str, str]:
    """Parse one exact base relation and run owner from a scratch name."""
    matches: list[tuple[str, str]] = []
    for model in (_override(ProviderDirectorySource), *monolith_attr("RESOURCE_MODELS")):
        base_name = model.__tablename__
        prefix = _override(_provider_directory_artifact_scope_table_prefix)(base_name) + "_"
        if not relation_name.startswith(prefix):
            continue
        owner_suffix = relation_name.removeprefix(prefix)
        if monolith_override("re", re).fullmatch(r"[0-9a-f]{32}", owner_suffix):
            matches.append((base_name, "run_" + owner_suffix))
    if len(matches) != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_artifact_stale_scope_present")
    return matches[0]


def _artifact_scope_prior_coordinates(
    relation_names: Iterable[str],
) -> dict[str, tuple[str, str]]:
    """Return one complete, unambiguous prior scratch family."""
    coordinates_by_base: dict[str, tuple[str, str]] = {}
    for relation_name in relation_names:
        base_name, owner_run_id = _override(_artifact_scope_prior_owner)(relation_name)
        if base_name in coordinates_by_base:
            raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_owner_collision")
        coordinates_by_base[base_name] = (
            relation_name,
            owner_run_id,
        )
    expected_bases = {
        model.__tablename__ for model in (_override(ProviderDirectorySource), *monolith_attr("RESOURCE_MODELS"))
    }
    if set(coordinates_by_base) != expected_bases:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_artifact_stale_scope_present")
    return coordinates_by_base


def _assert_artifact_scope_prior_owner(
    prior_by_base: Mapping[str, tuple[str, str]],
    owners: tuple[_ArtifactScopeConsumptionOwner, ...],
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> str:
    """Return the sole terminal prior run and refuse current-run replay."""
    prior_run_ids = {owner_run_id for _relation_name, owner_run_id in prior_by_base.values()}
    if prior_run_ids == {admission.run_id}:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_current_owner_present")
    if len(prior_run_ids) != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_owner_ambiguous")
    prior_run_id = next(iter(prior_run_ids))
    prior_owner = next(owner for owner in owners if owner.run_id == prior_run_id)
    if {base_name: relation_name for base_name, (relation_name, _run_id) in prior_by_base.items()} != _override(
        _artifact_scope_owner_relation_names
    )(prior_owner):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_owner_invalid")
    return prior_run_id


async def _artifact_scope_recovery_coordinates(
    schema: str,
    plan: _ArtifactScopeMaterializationPlan,
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> tuple[_ArtifactScopeRecoveryCoordinate, ...]:
    """Resolve only prior terminal-owner names from the immutable ledger."""
    discovered_names = await _override(_discover_provider_directory_artifact_scope_tables)(schema)
    if not discovered_names:
        return ()
    prior_by_base = _override(_artifact_scope_prior_coordinates)(discovered_names)
    prior_run_ids = {owner_run_id for _relation_name, owner_run_id in prior_by_base.values()}
    owners = await _override(_artifact_scope_consumption_owners)(
        schema,
        admission,
        prior_run_ids,
    )
    _override(_assert_artifact_scope_prior_owner)(
        prior_by_base,
        owners,
        admission,
    )
    return tuple(
        _override(_ArtifactScopeRecoveryCoordinate)(
            base_table_name=base_name,
            prior_table_name=prior_by_base[base_name][0],
            current_table_name=plan.relation_by_table[base_name],
        )
        for base_name in sorted(prior_by_base)
    )


async def _artifact_scope_relation_identities(
    schema: str,
    relation_names: Iterable[str],
) -> dict[str, tuple[str, str, str]]:
    """Return declared names, native kind and persistence for scratch relations."""

    names = sorted(set(relation_names))
    if not names:
        return {}
    identity_rows = await monolith_override("db", db).all(
        """
        SELECT relation.relname::text AS relation_name,
               relation.relkind::text AS relkind,
               relation.relpersistence::text AS relpersistence
          FROM pg_class AS relation
          JOIN pg_namespace AS namespace
            ON namespace.oid = relation.relnamespace
         WHERE namespace.nspname = :schema_name
           AND relation.relname = ANY(CAST(:relation_names AS text[]))
         ORDER BY relation.relname;
        """,
        schema_name=schema,
        relation_names=names,
    )
    return {
        str(row_map["relation_name"]): (
            str(row_map["relation_name"]),
            str(row_map["relkind"]),
            str(row_map["relpersistence"]),
        )
        for row_map in (
            monolith_attr("_pagination_checkpoint_row_mapping")(identity_row) for identity_row in identity_rows
        )
    }


async def _assert_artifact_scope_recovery_unreferenced(
    schema: str,
    relation_names: list[str],
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> None:
    """Refuse current targets and any scratch retained by logical control records."""

    geometry = admission.geometry
    protected_names = {(coordinate["schema"], coordinate["name"]) for coordinate in geometry.relations.values()}
    if protected_names.intersection((schema, name) for name in relation_names):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_protected_relation")
    if await _override(_is_artifact_scope_recovery_referenced)(
        schema,
        relation_names,
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_referenced")


async def _is_artifact_scope_recovery_referenced(schema: str, relation_names: list[str]) -> bool:
    """Return whether serving or checkpoint state retains a scratch QName."""
    return await monolith_override(
        "profile_artifact_layout", profile_artifact_layout
    )._is_artifact_scope_recovery_referenced(monolith_module(), schema, relation_names)


def _assert_artifact_scope_recovery_identity(
    expected_names: Iterable[str],
    observed: Mapping[str, tuple[str, str, str]],
) -> None:
    """Require every recovery relation to remain one unlogged heap."""

    names = set(expected_names)
    if set(observed) != names or any(identity[1:] != ("r", "u") for identity in observed.values()):
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_scope_recovery_identity_changed"
        )


async def _create_recovery_artifact_scope_layouts(
    schema: str,
    plan: _ArtifactScopeMaterializationPlan,
) -> None:
    """Create current-run layouts inside the atomic ownership takeover."""

    for base_name, current_name in sorted(plan.relation_by_table.items()):
        plan.created_tables.append(current_name)
        await _override(_create_provider_directory_artifact_scope_layout)(
            plan.model_by_table_name[base_name],
            schema,
            current_name,
            status_executor=_override(partial)(
                monolith_override("profile_artifact_custody", profile_artifact_custody).recovery_status,
                monolith_module(),
            ),
        )


async def _assert_artifact_scope_recovery_layouts(
    schema: str,
    coordinates: tuple[_ArtifactScopeRecoveryCoordinate, ...],
    prior_identities: Mapping[str, tuple[str, str, str]],
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> None:
    """Authenticate exact old index phases before comparing fresh heap layouts."""
    return await monolith_override(
        "profile_artifact_layout", profile_artifact_layout
    )._assert_artifact_scope_recovery_layouts(monolith_module(), schema, coordinates, prior_identities, admission)


async def _recover_provider_directory_artifact_scope(
    schema: str,
    plan: _ArtifactScopeMaterializationPlan,
) -> tuple[str, ...]:
    """Complete the bounded control group before releasing its exposure."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is None:
        return ()
    coordinates = await _override(_artifact_scope_recovery_coordinates)(schema, plan, admission)
    if not coordinates:
        return ()
    async with monolith_attr("_profile_capacity_mutation_window")(None):
        return await _override(_recover_provider_directory_artifact_scope_rows)(schema, plan, coordinates)


async def _recover_provider_directory_artifact_scope_rows(
    schema: str, plan: _ArtifactScopeMaterializationPlan, coordinates: tuple[_ArtifactScopeRecoveryCoordinate, ...]
) -> tuple[str, ...]:
    """Atomically replace exact hard-crash residue with current-run layouts."""
    return await monolith_override(
        "profile_artifact_layout", profile_artifact_layout
    )._recover_provider_directory_artifact_scope_rows(monolith_module(), schema, plan, coordinates)


async def _replace_terminal_artifact_scope(
    schema: str,
    plan: _ArtifactScopeMaterializationPlan,
    coordinates: tuple[_ArtifactScopeRecoveryCoordinate, ...],
    prior_names: tuple[str, ...],
    initial_identities: Mapping[str, tuple[str, str, str]],
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> None:
    """Replace locked prior scratch with current layouts in one transaction."""
    return await monolith_override("profile_artifact_layout", profile_artifact_layout)._replace_terminal_artifact_scope(
        monolith_module(), schema, plan, coordinates, prior_names, initial_identities, admission
    )


async def _materialize_artifact_resource_waves(
    schema: str,
    plan: _ArtifactScopeMaterializationPlan,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    projection: _ProviderDirectoryArtifactScopeExactProjection | None,
    projection_by_table: Mapping[str, _ProviderDirectoryArtifactScopeTableProjection],
    batch_size: int | None,
    worker_count: int | None,
) -> None:
    """Materialize resource relations in bounded worker waves."""
    resolved_worker_count = min(
        worker_count or _override(_provider_directory_artifact_scope_workers)(),
        len(plan.resource_scope_jobs),
    )
    wave_width = max(resolved_worker_count, 1)
    for wave_start in range(0, len(plan.resource_scope_jobs), wave_width):
        wave_jobs = plan.resource_scope_jobs[wave_start : wave_start + wave_width]
        async with _observe_profile_capacity_wave(
            "artifact",
            {
                table_name: monolith_attr("_qt")(schema, relation_name)
                for table_name, relation_name in sorted(plan.relation_by_table.items())
            },
            coordinate_by_field={
                "wave": (wave_start // wave_width) + 1,
                "job_start": wave_start,
                "job_end": wave_start + len(wave_jobs),
            },
        ):
            await monolith_override("profile_scope_copy", profile_scope_copy).gather_materialization_tasks(
                monolith_module(),
                [
                    (
                        _override(_materialize_provider_directory_artifact_resource_scope)(
                            schema,
                            scope_table,
                            model,
                            fence,
                            resource_types,
                            batch_size=batch_size,
                            projection=projection_by_table.get(model.__tablename__),
                        ),
                        dict(
                            model=model,
                            relation=scope_table,
                            table_projection=projection_by_table.get(model.__tablename__),
                        ),
                    )
                    for model, scope_table in wave_jobs
                ],
            )
        if projection is not None:
            await monolith_override("profile_scope_copy", profile_scope_copy).loading_capacity(
                monolith_module(),
                schema,
                plan.relation_by_table,
                projection,
            )


async def _materialize_artifact_scope_payload(
    schema: str,
    plan: _ArtifactScopeMaterializationPlan,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    projection: _ProviderDirectoryArtifactScopeExactProjection | None,
    batch_size: int | None,
    worker_count: int | None,
) -> None:
    """Materialize source and resource payloads under one exact projection."""
    if not plan.created_tables:
        await _override(_create_artifact_scope_layouts)(schema, plan)
    if projection is not None:
        await _override(_preflight_provider_directory_artifact_scope_capacity)(
            schema,
            plan.relation_by_table,
            projection,
        )
    projection_by_table = (
        {table_projection.table_name: table_projection for table_projection in projection.tables}
        if projection is not None
        else {}
    )
    async with _observe_profile_capacity_wave(
        "artifact",
        {_override(ProviderDirectorySource).__tablename__: monolith_attr("_qt")(schema, plan.source_table)},
        coordinate_by_field={"wave": 0},
    ):
        await _override(_materialize_provider_directory_artifact_source_scope)(
            schema,
            plan.source_table,
            [dataset.source_id for dataset in fence.datasets],
            projection=projection_by_table.get(_override(ProviderDirectorySource).__tablename__),
        )
    if projection is not None:
        await monolith_override("profile_scope_copy", profile_scope_copy).loading_capacity(
            monolith_module(),
            schema,
            plan.relation_by_table,
            projection,
        )
    await _override(_materialize_artifact_resource_waves)(
        schema,
        plan,
        resource_fence,
        resource_types,
        projection,
        projection_by_table,
        batch_size,
        worker_count,
    )


async def _materialize_artifact_scope_tables(
    schema: str,
    run_id: str | None,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    *,
    resource_fence: ProviderDirectoryArtifactDatasetFence | None = None,
    projection: (_ProviderDirectoryArtifactScopeExactProjection | None) = None,
    batch_size: int | None = None,
    worker_count: int | None = None,
) -> tuple[dict[str, str], list[str]]:
    """Materialize all fenced artifact-scope tables for one build."""
    plan = _override(_artifact_scope_materialization_plan)(run_id)
    with monolith_override("profile_scope_copy", profile_scope_copy).materialization_scope(
        monolith_module(), projection
    ):
        try:
            await _override(_recover_provider_directory_artifact_scope)(schema, plan)
            await _override(_materialize_artifact_scope_payload)(
                schema, plan, fence, resource_fence or fence, resource_types, projection, batch_size, worker_count
            )
            await _override(_finish_artifact_scope_indexes)(schema, plan.relation_by_table, plan.model_by_table_name)
            if monolith_override("profile_scope_copy", profile_scope_copy).is_enabled(monolith_module()):
                for table_name in sorted(plan.relation_by_table.values()):
                    await _override(_analyze_artifact_scope_table)(schema, table_name)
            await monolith_override("profile_scope_copy", profile_scope_copy).validate_snapshot(
                monolith_module(), schema, plan, fence, resource_fence or fence, resource_types
            )
            # Every writer is drained and the completed snapshot is verified.
            await monolith_attr("_complete_profile_capacity_relation_class")("artifact_scope")
        except BaseException as materialization_error:
            await _override(_cleanup_failed_artifact_scope)(schema, plan.created_tables, materialization_error)
            raise
    return plan.relation_by_table, plan.created_tables

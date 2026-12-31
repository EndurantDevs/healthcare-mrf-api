# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Artifact scope capacity configuration, ownership discovery, layout SQL, and exact projection."""

from __future__ import annotations

import hashlib
import os
import re
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from typing import Any

from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateColumn

from db.models import (
    ImportRun,
    ProviderDirectoryDatasetResource,
    ProviderDirectoryProfileCapacityLeaseConsumption,
    ProviderDirectorySource,
    db,
)
from process import provider_directory_profile_artifact_layout as profile_artifact_layout
from process import provider_directory_profile_capacity as profile_capacity
from process.importers.provider_directory.artifact_sql import (
    _artifact_resource_batch_projection_sql,
    _provider_directory_artifact_projection_values,
    _provider_directory_artifact_source_projection_sql,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDataset,
    ProviderDirectoryArtifactDatasetFence,
    _ArtifactScopeConsumptionOwner,
    _ProviderDirectoryArtifactScopeBatchProjection,
    _ProviderDirectoryArtifactScopeExactProjection,
    _ProviderDirectoryArtifactScopeTableProjection,
    _ProviderDirectoryProfileCapacityAdmission,
)

__all__ = (
    "_artifact_resource_dataset_exact_projection",
    "_artifact_resource_projection_batch",
    "_artifact_scope_alias_counts",
    "_artifact_scope_consumption_owners",
    "_artifact_scope_owner_from_row",
    "_artifact_scope_owner_relation_names",
    "_artifact_scope_owner_rows",
    "_artifact_scope_pk_names",
    "_artifact_scope_pk_sql",
    "_artifact_scope_projection_summary",
    "_artifact_scope_recovery_heap_fingerprint",
    "_artifact_scope_recovery_index_phase",
    "_artifact_scope_recovery_pk_shape",
    "_artifact_scope_resource_pairs",
    "_artifact_scope_resource_rows",
    "_artifact_scope_scratch_projection",
    "_assert_artifact_scope_native_not_null",
    "_assert_artifact_scope_projection",
    "_assert_prior_artifact_scope_owners_terminal",
    "_assert_provider_directory_artifact_scope_capacity",
    "_build_artifact_scope_pk",
    "_create_provider_directory_artifact_scope_layout",
    "_current_artifact_scope_owner",
    "_finish_artifact_scope_indexes",
    "_owned_artifact_scope_name",
    "_project_artifact_batch_capacity",
    "_provider_directory_artifact_resource_exact_projection",
    "_provider_directory_artifact_scope_batch_size",
    "_provider_directory_artifact_scope_exact_projection",
    "_provider_directory_artifact_scope_projection",
    "_provider_directory_artifact_scope_row_limit",
    "_provider_directory_artifact_scope_table_name",
    "_provider_directory_artifact_scope_table_prefix",
    "_provider_directory_artifact_scope_table_sql",
    "_provider_directory_artifact_scope_workers",
    "_provider_directory_artifact_source_exact_projection",
    "_provider_directory_database_pool_capacity",
    "_provider_directory_positive_config",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _provider_directory_artifact_scope_row_limit() -> int:
    configured = monolith_attr("_positive_int")(
        monolith_override("os", os).getenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_MAX_PROJECTED_ROWS")
    )
    return configured or monolith_attr("DEFAULT_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_MAX_PROJECTED_ROWS")


def _provider_directory_artifact_scope_batch_size() -> int:
    return max(1, monolith_attr("DEFAULT_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_BATCH_SIZE"))


def _provider_directory_positive_config(
    env_name: str,
    default_value: int,
) -> tuple[int, bool]:
    raw_value = monolith_override("os", os).getenv(env_name)
    if raw_value is None or raw_value == "":
        return default_value, False
    configured_value = monolith_attr("_positive_int")(raw_value)
    if configured_value is None:
        raise RuntimeError("provider_directory_positive_config_invalid:" + env_name)
    return configured_value, True


def _provider_directory_database_pool_capacity() -> int:
    capacity, _ = _override(_provider_directory_positive_config)(
        "HLTHPRT_DB_POOL_MAX_SIZE",
        5,
    )
    return capacity


def _provider_directory_artifact_scope_workers() -> int:
    capacity_admission = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").get()
    if capacity_admission is not None:
        return int(capacity_admission.geometry.artifact_scope_worker_count)
    is_explicitly_configured = monolith_attr("ARTIFACT_SCOPE_WORKERS_OVERRIDE") is not None
    requested_workers = (
        monolith_attr("DEFAULT_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_WORKERS")
        if monolith_attr("ARTIFACT_SCOPE_WORKERS_OVERRIDE") is None
        else monolith_attr("ARTIFACT_SCOPE_WORKERS_OVERRIDE")
    )
    admitted_workers = min(
        monolith_attr("MAX_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_WORKERS"),
        _override(_provider_directory_database_pool_capacity)() - 2,
    )
    if admitted_workers < 1 or (is_explicitly_configured and requested_workers > admitted_workers):
        raise RuntimeError("provider_directory_artifact_scope_worker_capacity_exceeded")
    return min(requested_workers, admitted_workers)


def _artifact_scope_alias_counts(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> dict[str, int]:
    """Count source aliases represented by each immutable dataset."""
    alias_count_by_dataset_id: dict[str, int] = {}
    for dataset in fence.datasets:
        alias_count_by_dataset_id[dataset.dataset_id] = alias_count_by_dataset_id.get(dataset.dataset_id, 0) + 1
    return alias_count_by_dataset_id


def _artifact_scope_resource_pairs(
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
) -> list[tuple[str, str]]:
    """Return validated dataset and resource pairs needed by this publish."""
    return sorted(
        {
            (dataset.dataset_id, resource_type)
            for dataset in fence.datasets
            for resource_type in dataset.artifact_resources
            if resource_type in resource_types
        }
    )


async def _artifact_scope_resource_rows(
    dataset_resource_pairs: list[tuple[str, str]],
) -> list[Any]:
    """Count immutable rows for the exact validated dataset profile."""
    if not dataset_resource_pairs:
        return []
    return await monolith_override("db", db).all(
        f"""
        WITH selected(dataset_id, resource_type) AS (SELECT * FROM unnest(CAST(:dataset_ids AS varchar[]), CAST(:resource_types AS varchar[])))
        SELECT resource.dataset_id, resource.resource_type, COUNT(*)::bigint AS resource_rows
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), _override(ProviderDirectoryDatasetResource).__tablename__)} AS resource
          JOIN selected ON selected.dataset_id = resource.dataset_id AND selected.resource_type = resource.resource_type
         WHERE resource.dataset_id = ANY(CAST(:dataset_ids AS varchar[]))
         GROUP BY resource.dataset_id, resource.resource_type
         ORDER BY resource.dataset_id, resource.resource_type;
        """,
        dataset_ids=[pair[0] for pair in dataset_resource_pairs],
        resource_types=[pair[1] for pair in dataset_resource_pairs],
    )


def _artifact_scope_projection_summary(
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    alias_count_by_dataset_id: dict[str, int],
    resource_rows: list[Any],
) -> dict[str, Any]:
    """Summarize row and alias amplification before materialization."""
    dataset_rows = 0
    projected_rows = 0
    projected_rows_by_resource: dict[str, int] = {}
    for resource_row in resource_rows:
        resource_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(resource_row)
        dataset_id = monolith_attr("_clean_text")(resource_row_map.get("dataset_id"))
        resource_type = monolith_attr("_clean_text")(resource_row_map.get("resource_type"))
        resource_count = int(resource_row_map.get("resource_rows") or 0)
        if not dataset_id or not resource_type:
            continue
        dataset_rows += resource_count
        projected_count = resource_count * alias_count_by_dataset_id.get(dataset_id, 0)
        projected_rows += projected_count
        projected_rows_by_resource[resource_type] = projected_rows_by_resource.get(resource_type, 0) + projected_count
    return {
        "dataset_count": len(alias_count_by_dataset_id),
        "alias_count": len(fence.datasets),
        "dataset_rows": dataset_rows,
        "projected_rows": projected_rows,
        "resource_types": sorted(resource_types),
        "alias_amplification": (projected_rows / dataset_rows if dataset_rows else 0.0),
        "aliases_by_dataset": dict(sorted(alias_count_by_dataset_id.items())),
        "projected_rows_by_resource": dict(sorted(projected_rows_by_resource.items())),
    }


async def _provider_directory_artifact_scope_projection(
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str] | None = None,
) -> dict[str, Any]:
    """Project bounded immutable scope size for selected artifact targets."""
    scoped_resource_types = (
        resource_types if resource_types is not None else monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_RESOURCE_TYPES")
    )
    alias_count_by_dataset_id = _override(_artifact_scope_alias_counts)(fence)
    resource_rows = await _override(_artifact_scope_resource_rows)(
        _override(_artifact_scope_resource_pairs)(fence, scoped_resource_types)
    )
    return _override(_artifact_scope_projection_summary)(
        fence,
        scoped_resource_types,
        alias_count_by_dataset_id,
        resource_rows,
    )


def _assert_provider_directory_artifact_scope_capacity(
    projection: dict[str, Any],
) -> None:
    projected_rows = int(projection["projected_rows"])
    capacity_admission = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").get()
    capacity = (
        int(capacity_admission.geometry.max_artifact_scope_rows)
        if capacity_admission is not None
        else _override(_provider_directory_artifact_scope_row_limit)()
    )
    if capacity_admission is not None and projected_rows != capacity:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            f"provider_directory_profile_artifact_projection_changed:projected={projected_rows}:admitted={capacity}"
        )
    if projected_rows > capacity:
        raise RuntimeError(
            f"provider_directory_artifact_scope_projected_rows_exceeded:projected={projected_rows}:capacity={capacity}"
        )


def _assert_artifact_scope_projection(
    projection: _ProviderDirectoryArtifactScopeExactProjection,
) -> None:
    """Bind the exact typed scope projection to the signed admission."""

    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is None:
        if projection.projected_rows > _override(_provider_directory_artifact_scope_row_limit)():
            raise RuntimeError("provider_directory_artifact_scope_projected_rows_exceeded")
        return
    geometry = admission.geometry
    if (
        projection.projected_rows != geometry.max_artifact_scope_rows
        or projection.projected_logical_bytes != geometry.artifact_scope_projected_logical_bytes
        or projection.projection_hash != geometry.artifact_scope_projection_hash
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_artifact_projection_changed")


def _provider_directory_artifact_scope_table_name(
    table_name: str,
    run_id: str | None,
) -> str:
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None:
        if run_id != admission.run_id:
            raise RuntimeError("provider_directory_artifact_scope_owner_run_changed")
        return _override(_owned_artifact_scope_name)(
            table_name,
            run_id=admission.run_id,
        )
    identity = f"{table_name}:{run_id or 'artifact'}:{monolith_override('os', os).getpid()}:{monolith_override('time', time).time_ns()}:{monolith_override('os', os).urandom(8).hex()}"
    digest = monolith_override("hashlib", hashlib).sha1(identity.encode("utf-8")).hexdigest()[:16]
    return _override(_provider_directory_artifact_scope_table_prefix)(table_name) + "_" + digest


def _provider_directory_artifact_scope_table_prefix(
    table_name: str,
) -> str:
    """Return one stable, discoverable prefix with room for owner identity."""

    raw_prefix = f"{table_name}_artifact_scope"
    maximum_prefix_length = monolith_attr("POSTGRES_IDENTIFIER_MAX_LENGTH") - 33
    if len(raw_prefix) <= maximum_prefix_length:
        return raw_prefix
    digest = monolith_override("hashlib", hashlib).sha1(table_name.encode("utf-8")).hexdigest()[:8]
    readable_length = maximum_prefix_length - len(digest) - 1
    return f"{raw_prefix[:readable_length]}_{digest}"


def _owned_artifact_scope_name(
    table_name: str,
    *,
    run_id: str,
) -> str:
    """Bind one scratch name to its exact immutable control-run owner."""

    owner_match = monolith_override("re", re).fullmatch(r"run_([0-9a-f]{32})", run_id)
    if owner_match is None:
        raise RuntimeError("provider_directory_artifact_scope_owner_identity_invalid")
    return _override(_provider_directory_artifact_scope_table_prefix)(table_name) + "_" + owner_match.group(1)


def _artifact_scope_owner_from_row(
    owner_row: Any,
) -> _ArtifactScopeConsumptionOwner:
    """Validate one immutable scratch-owner ledger row."""

    owner_map = dict(monolith_attr("_pagination_checkpoint_row_mapping")(owner_row))
    run_id = monolith_attr("_clean_text")(owner_map.get("run_id"))
    build_id = monolith_attr("_clean_text")(owner_map.get("build_id"))
    geometry_hash = monolith_attr("_clean_text")(owner_map.get("capacity_geometry_hash"))
    status = monolith_attr("_clean_text")(owner_map.get("status"))
    if (
        run_id is None
        or build_id is None
        or geometry_hash is None
        or status is None
        or monolith_attr("_clean_text")(owner_map.get("importer")) != "provider-directory-fhir"
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_owner_invalid")
    return _override(_ArtifactScopeConsumptionOwner)(
        run_id=run_id,
        build_id=build_id,
        capacity_geometry_hash=geometry_hash,
        status=status,
        finished_at=owner_map.get("finished_at"),
        consumption=owner_map,
    )


def _artifact_scope_owner_relation_names(
    owner: _ArtifactScopeConsumptionOwner,
) -> dict[str, str]:
    """Return every exact relation name owned by one consumed lease."""

    return {
        model.__tablename__: _override(_owned_artifact_scope_name)(
            model.__tablename__,
            run_id=owner.run_id,
        )
        for model in (_override(ProviderDirectorySource), *monolith_attr("RESOURCE_MODELS"))
    }


async def _artifact_scope_owner_rows(
    schema: str,
    owner_run_ids: tuple[str, ...],
) -> tuple[_ArtifactScopeConsumptionOwner, ...]:
    """Load a bounded exact set of scratch owners from immutable capacity use."""
    consumption_ref = monolith_attr("_unscoped_qt")(
        schema,
        _override(ProviderDirectoryProfileCapacityLeaseConsumption).__tablename__,
    )
    import_run_ref = monolith_attr("_unscoped_qt")(schema, _override(ImportRun).__tablename__)
    owner_rows = await monolith_override("db", db).all(
        f"""
        SELECT consumption.attestation_id,
               consumption.lease_digest,
               consumption.capacity_geometry_hash,
               consumption.executable_plan_hash,
               consumption.selection_proof_id,
               consumption.source_vector_hash,
               consumption.source_context_vector_hash,
               consumption.run_id,
               consumption.build_id,
               consumption.profile_as_of,
               control.importer,
               control.status,
               control.finished_at
          FROM {consumption_ref} AS consumption
          LEFT JOIN {import_run_ref} AS control
            ON control.run_id = consumption.run_id
         WHERE consumption.run_id = ANY(CAST(:owner_run_ids AS varchar[]))
           AND consumption.admission_purpose = 'profile'
         ORDER BY consumption.run_id;
        """,
        owner_run_ids=list(owner_run_ids),
    )
    return tuple(_override(_artifact_scope_owner_from_row)(owner_row) for owner_row in owner_rows)


def _current_artifact_scope_owner(
    owners: tuple[_ArtifactScopeConsumptionOwner, ...],
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> _ArtifactScopeConsumptionOwner:
    """Return the one exact current run owner or refuse ledger drift."""
    current_owners = tuple(owner for owner in owners if owner.run_id == admission.run_id)
    expected_consumption = monolith_attr("_expected_profile_capacity_consumption")(admission)
    if (
        len(current_owners) != 1
        or {field_name: current_owners[0].consumption.get(field_name) for field_name in expected_consumption}
        != expected_consumption
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_current_owner_invalid")
    if current_owners[0].status != "running":
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_current_owner_inactive")
    return current_owners[0]


def _assert_prior_artifact_scope_owners_terminal(
    owners: tuple[_ArtifactScopeConsumptionOwner, ...],
    current_run_id: str,
) -> None:
    terminal_statuses = {
        "succeeded",
        "failed",
        "canceled",
        "cancelled",
        "dead_letter",
    }
    if any(
        owner.status not in terminal_statuses or owner.finished_at is None
        for owner in owners
        if owner.run_id != current_run_id
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_capacity_competing_owner")


async def _artifact_scope_consumption_owners(
    schema: str,
    admission: _ProviderDirectoryProfileCapacityAdmission,
    prior_run_ids: Iterable[str],
) -> tuple[_ArtifactScopeConsumptionOwner, ...]:
    """Validate current and exact prior owners of one bounded scratch set."""
    owner_run_ids = tuple(sorted({admission.run_id, *prior_run_ids}))
    if len(owner_run_ids) > 2:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_owner_ambiguous")
    owners = await _override(_artifact_scope_owner_rows)(schema, owner_run_ids)
    if {owner.run_id for owner in owners} != set(owner_run_ids):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_scope_owner_invalid")
    _override(_current_artifact_scope_owner)(owners, admission)
    _override(_assert_prior_artifact_scope_owners_terminal)(
        owners,
        admission.run_id,
    )
    return owners


def _provider_directory_artifact_scope_table_sql(
    model: Any,
    schema: str,
    table_name: str,
) -> str:
    dialect = monolith_override("postgresql", postgresql).dialect()
    column_definitions = [
        str(_override(CreateColumn)(column).compile(dialect=dialect)).strip() for column in model.__table__.columns
    ]
    return (
        f"CREATE UNLOGGED TABLE {monolith_attr('_qt')(schema, table_name)} (\n    "
        + ",\n    ".join(column_definitions)
        + "\n);"
    )


def _artifact_scope_pk_names(table_name: str) -> tuple[str, str]:
    return monolith_override("profile_artifact_layout", profile_artifact_layout)._artifact_scope_pk_names(
        monolith_module(), table_name
    )


def _artifact_scope_pk_sql(model: Any, schema: str, table_name: str) -> tuple[str, ...]:
    return monolith_override("profile_artifact_layout", profile_artifact_layout)._artifact_scope_pk_sql(
        monolith_module(), model, schema, table_name
    )


async def _build_artifact_scope_pk(
    model: Any, schema: str, table_name: str, *, status_executor: Callable[..., Awaitable[Any]] | None = None
) -> None:
    return await monolith_override("profile_artifact_layout", profile_artifact_layout)._build_artifact_scope_pk(
        monolith_module(), model, schema, table_name, status_executor=status_executor
    )


async def _artifact_scope_recovery_heap_fingerprint(schema, relation_name, model):
    """Remove only independently verified index phases from native heap comparison."""
    return await monolith_override(
        "profile_artifact_layout", profile_artifact_layout
    )._artifact_scope_recovery_heap_fingerprint(monolith_module(), schema, relation_name, model)


async def _artifact_scope_recovery_index_phase(schema, relation_name, model, indexes, constraints):
    """Allow only the exact heap, PK-build, is_attached-PK and optional bucket prefix."""
    return await monolith_override(
        "profile_artifact_layout", profile_artifact_layout
    )._artifact_scope_recovery_index_phase(monolith_module(), schema, relation_name, model, indexes, constraints)


def _assert_artifact_scope_native_not_null(model, constraints):
    """Retain native NOT NULL enforcement while comparing permitted index phases."""
    return monolith_override("profile_artifact_layout", profile_artifact_layout)._assert_artifact_scope_native_not_null(
        monolith_module(), model, constraints
    )


def _artifact_scope_recovery_pk_shape(index_map, model, is_attached):
    """Require the exact ordinary model-key btree, including native key definitions."""
    return monolith_override("profile_artifact_layout", profile_artifact_layout)._artifact_scope_recovery_pk_shape(
        monolith_module(), index_map, model, is_attached
    )


async def _finish_artifact_scope_indexes(
    schema: str, relation_by_table: Mapping[str, str], model_by_table_name: Mapping[str, Any]
) -> None:
    """Execute the legacy index DDL only after the caller completes all payloads."""
    return await monolith_override("profile_artifact_layout", profile_artifact_layout)._finish_artifact_scope_indexes(
        monolith_module(), schema, relation_by_table, model_by_table_name
    )


async def _create_provider_directory_artifact_scope_layout(
    model: Any, schema: str, table_name: str, *, status_executor: Callable[..., Awaitable[Any]] | None = None
) -> None:
    """Create only the unlogged heap; completed payload precedes its indexes."""
    return await monolith_override(
        "profile_artifact_layout", profile_artifact_layout
    )._create_provider_directory_artifact_scope_layout(
        monolith_module(), model, schema, table_name, status_executor=status_executor
    )


async def _provider_directory_artifact_source_exact_projection(
    schema: str,
    source_ids: list[str],
) -> _ProviderDirectoryArtifactScopeTableProjection:
    """Project the exact ProviderDirectorySource rows and logical bytes."""

    model = _override(ProviderDirectorySource)
    projection_sql = _override(_provider_directory_artifact_source_projection_sql)(
        model,
        schema,
    )
    batches: list[_ProviderDirectoryArtifactScopeBatchProjection] = []
    for batch_number, source_id in enumerate(
        sorted(set(source_ids)),
        start=1,
    ):
        projection_row = await monolith_override("db", db).first(
            projection_sql,
            source_ids=[source_id],
        )
        batch_rows, batch_logical_bytes, _ = _override(_provider_directory_artifact_projection_values)(projection_row)
        if batch_rows != 1:
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_source_projection_changed"
            )
        batches.append(
            _override(_ProviderDirectoryArtifactScopeBatchProjection)(
                batch_number=batch_number,
                source_id=source_id,
                dataset_id=None,
                evidence_run_id=None,
                resource_type="source",
                after_resource_id=None,
                last_resource_id=None,
                projected_rows=batch_rows,
                projected_logical_bytes=batch_logical_bytes,
            )
        )
    return _override(_ProviderDirectoryArtifactScopeTableProjection)(
        table_name=model.__tablename__,
        resource_type="source",
        projected_rows=sum(batch.projected_rows for batch in batches),
        projected_logical_bytes=sum(batch.projected_logical_bytes for batch in batches),
        batches=tuple(batches),
    )


async def _artifact_resource_projection_batch(
    schema: str,
    model: Any,
    dataset: ProviderDirectoryArtifactDataset,
    resource_type: str,
    *,
    batch_size: int,
    after_resource_id: str | None,
    batch_number: int,
) -> _ProviderDirectoryArtifactScopeBatchProjection:
    """Project and validate one typed resource keyset batch."""

    projection_row = await monolith_override("db", db).first(
        _override(_artifact_resource_batch_projection_sql)(model, schema, dataset),
        source_id=dataset.source_id,
        dataset_id=dataset.dataset_id,
        evidence_run_id=dataset.evidence_run_id,
        resource_type=resource_type,
        after_resource_id=after_resource_id,
        scope_batch_size=batch_size,
    )
    batch_rows, batch_logical_bytes, next_resource_id = _override(_provider_directory_artifact_projection_values)(
        projection_row
    )
    if batch_rows > batch_size:
        raise RuntimeError("provider_directory_artifact_scope_batch_row_count_invalid")
    if batch_rows == 0 and (batch_logical_bytes != 0 or next_resource_id is not None):
        raise RuntimeError("provider_directory_artifact_scope_terminal_projection_invalid")
    if batch_rows > 0 and (next_resource_id is None or next_resource_id == after_resource_id):
        raise RuntimeError("provider_directory_artifact_scope_batch_cursor_invalid")
    return _override(_ProviderDirectoryArtifactScopeBatchProjection)(
        batch_number=batch_number,
        source_id=dataset.source_id,
        dataset_id=dataset.dataset_id,
        evidence_run_id=dataset.evidence_run_id,
        resource_type=resource_type,
        after_resource_id=after_resource_id,
        last_resource_id=next_resource_id,
        projected_rows=batch_rows,
        projected_logical_bytes=batch_logical_bytes,
        storage_schema=dataset.storage_schema,
    )


async def _artifact_resource_dataset_exact_projection(
    schema: str,
    model: Any,
    dataset: ProviderDirectoryArtifactDataset,
    resource_type: str,
    *,
    batch_size: int,
) -> tuple[
    int,
    int,
    tuple[_ProviderDirectoryArtifactScopeBatchProjection, ...],
]:
    """Project one alias-aware resource dataset in exact keyset batches."""

    batches: list[_ProviderDirectoryArtifactScopeBatchProjection] = []
    after_resource_id: str | None = None
    while True:
        batch = await _override(_artifact_resource_projection_batch)(
            schema,
            model,
            dataset,
            resource_type,
            batch_size=batch_size,
            after_resource_id=after_resource_id,
            batch_number=len(batches) + 1,
        )
        batches.append(batch)
        if batch.projected_rows == 0:
            break
        after_resource_id = batch.last_resource_id
    return (
        sum(batch.projected_rows for batch in batches),
        sum(batch.projected_logical_bytes for batch in batches),
        tuple(batches),
    )


async def _provider_directory_artifact_resource_exact_projection(
    schema: str,
    model: Any,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    *,
    batch_size: int,
) -> _ProviderDirectoryArtifactScopeTableProjection:
    """Project one resource scope table across all selected aliases."""

    resource_type = monolith_attr("RESOURCE_TYPES_BY_MODEL")[model]
    projected_rows = 0
    projected_logical_bytes = 0
    batches: list[_ProviderDirectoryArtifactScopeBatchProjection] = []
    selected_datasets = sorted(
        (
            dataset
            for dataset in fence.datasets
            if resource_type in resource_types and resource_type in dataset.artifact_resources
        ),
        key=lambda item: (item.source_id, item.dataset_id),
    )
    for dataset in selected_datasets:
        dataset_rows, dataset_logical_bytes, dataset_batches = await _override(
            _artifact_resource_dataset_exact_projection
        )(
            schema,
            model,
            dataset,
            resource_type,
            batch_size=batch_size,
        )
        projected_rows += dataset_rows
        projected_logical_bytes += dataset_logical_bytes
        batches.extend(dataset_batches)
    return _override(_ProviderDirectoryArtifactScopeTableProjection)(
        table_name=model.__tablename__,
        resource_type=resource_type,
        projected_rows=projected_rows,
        projected_logical_bytes=projected_logical_bytes,
        batches=tuple(batches),
    )


async def _provider_directory_artifact_scope_exact_projection(
    schema: str,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: frozenset[str],
    *,
    source_fence: ProviderDirectoryArtifactDatasetFence | None = None,
    batch_size: int | None = None,
) -> _ProviderDirectoryArtifactScopeExactProjection:
    """Return a canonical exact projection for source and resource tables."""

    resolved_batch_size = batch_size or _override(_provider_directory_artifact_scope_batch_size)()
    resolved_source_fence = source_fence or fence
    source_projection = await _override(_provider_directory_artifact_source_exact_projection)(
        schema,
        [dataset.source_id for dataset in resolved_source_fence.datasets],
    )
    resource_projections: list[_ProviderDirectoryArtifactScopeTableProjection] = []
    for model in monolith_attr("RESOURCE_MODELS"):
        resource_projections.append(
            await _override(_provider_directory_artifact_resource_exact_projection)(
                schema,
                model,
                fence,
                resource_types,
                batch_size=resolved_batch_size,
            )
        )
    return _override(_ProviderDirectoryArtifactScopeExactProjection)(
        tables=(source_projection, *tuple(resource_projections))
    )


async def _artifact_scope_scratch_projection(
    schema: str,
    scope_table_name: str,
    table_projection: _ProviderDirectoryArtifactScopeTableProjection,
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> tuple[
    str,
    profile_capacity.ProviderDirectoryProfileScratchProjection,
]:
    """Project one exact unlogged artifact-scope relation."""
    relation_ref = monolith_attr("_unscoped_qt")(schema, scope_table_name)
    relation_oid = int(
        await monolith_override("db", db).scalar(
            "SELECT to_regclass(:relation_ref)::oid::bigint;",
            relation_ref=relation_ref,
        )
        or 0
    )
    if relation_oid <= 0:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_capacity_scratch_oid_changed")
    layout = await monolith_attr("_provider_directory_profile_capacity_relation_layout")(
        relation_oid,
        expected_persistence="u",
    )
    scratch_projection = monolith_override("profile_capacity", profile_capacity).project_profile_scratch_capacity(
        admission.geometry,
        monolith_override("profile_capacity", profile_capacity).ProviderDirectoryProfileScratchInput(
            relation_name="artifact_scope",
            inserted_rows=table_projection.projected_rows,
            inserted_logical_bytes=table_projection.projected_logical_bytes,
            toastable_column_count=len(layout.toastable_columns),
            main_index_pages=layout.main_index_pages,
            toast_index_pages=layout.toast_index_pages,
        ),
        enforce_caps=not admission.geometry.bounded_admission,
    )
    return relation_ref, scratch_projection


async def _project_artifact_batch_capacity(admission, relation_ref, batch):
    """Reuse the typed, frozen artifact batch with aggregate class accounting."""
    if not relation_ref:
        raise RuntimeError("provider_directory_profile_capacity_scratch_relation_missing")
    relation_oid = int(
        await monolith_override("db", db).scalar(
            "SELECT to_regclass(:relation_ref)::oid::bigint;", relation_ref=relation_ref
        )
        or 0
    )
    if relation_oid < 1:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_capacity_scratch_oid_changed")
    await monolith_attr("_project_provider_directory_profile_scratch_window")(
        "artifact_scope",
        relation_ref,
        relation_oid,
        inserted_rows=batch.projected_rows,
        inserted_logical_bytes=batch.projected_logical_bytes,
        expected_persistence="u",
    )

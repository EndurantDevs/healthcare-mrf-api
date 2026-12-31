# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile capacity admission inputs, workload geometry, and lease consumption."""

from __future__ import annotations

import copy
import datetime
import math
import re
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from db.models import ImportRun, ProviderDirectoryProfileCapacityLeaseConsumption, db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_capacity_runtime as profile_capacity_runtime
from process import provider_directory_profile_control_custody as profile_control_custody
from process import provider_directory_profile_desired_snapshot as profile_snapshot
from process import provider_directory_profile_initial as profile_initial
from process import provider_directory_profile_initial_contract as profile_initial_contract
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process.importers.provider_directory.capacity.build_resolution import _profile_build_identity_inputs
from process.importers.provider_directory.capacity.catalog import (
    _provider_directory_profile_capacity_database_identity,
    _provider_directory_profile_capacity_relation_layout,
)
from process.importers.provider_directory.capacity.control_wal import (
    _assert_profile_capacity_layout_bounds,
    _consume_provider_directory_profile_capacity_lease,
    _provider_directory_profile_capacity_acceptance_time,
)
from process.importers.provider_directory.capacity.geometry import (
    _provider_directory_profile_capacity_artifact_workers,
    _provider_directory_profile_max_wave_width,
    _provider_directory_profile_sql_contract_digest,
)
from process.importers.provider_directory.capacity.preflight_receipts import _consume_profile_capacity_preflight_receipt
from process.importers.provider_directory.capacity.preflight_state import (
    _lock_profile_capacity_preflight_state,
    _profile_capacity_preflight_serving,
)
from process.importers.provider_directory.capacity.serving_adoption import (
    _adopt_provider_directory_profile_serving_generation,
)
from process.importers.provider_directory.capacity.serving_state import _provider_directory_profile_serving_state
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDatasetFence,
    _ProfileAdmissionGeometry,
    _ProfileAdmissionWorkload,
    _ProviderDirectoryProfileBatchPlan,
    _ProviderDirectoryProfileCapacityAdmission,
    _ProviderDirectoryProfileDatabaseCapacityIdentity,
    _ProviderDirectoryProfileIdentityInputs,
    _ProviderDirectoryProfileServingState,
    _ProviderDirectoryProfileWalTracker,
)
from process.provider_directory_profile_capacity_attestation import (
    CapacityLeaseConsumptionBinding,
    VerifiedDatabaseCapacityLease,
    assert_database_capacity_lease_reservation,
    capacity_lease_consumption_values,
    verify_database_capacity_lease,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    canonical_capacity_limits_payload,
    capacity_limits_sha256,
)
from process.provider_directory_profile_runtime_observation import (
    assert_capacity_lease_matches_runtime_observation,
    assert_runtime_observation_matches_geometry,
    observe_profile_runtime,
)
from process.provider_directory_profile_selection import (
    ProviderDirectoryProfileExecution,
    assert_profile_selection_current_in_transaction,
)

__all__ = (
    "_admission_database_guard",
    "_admit_provider_directory_profile_capacity",
    "_assert_admission_lock_projection",
    "_assert_admission_run_toast",
    "_assert_profile_capacity_build_unconsumed",
    "_assert_profile_capacity_run_unconsumed",
    "_consume_admission_transaction",
    "_consume_admission_transaction_rows",
    "_consume_admission_values",
    "_geometry_execution_values",
    "_geometry_postgres_values",
    "_geometry_relation_values",
    "_geometry_selection_values",
    "_locked_profile_admission_serving_state",
    "_profile_admission_binding",
    "_profile_admission_geometry",
    "_profile_admission_identity",
    "_profile_admission_inputs",
    "_profile_admission_result",
    "_profile_admission_runtime_state",
    "_profile_admission_workload",
    "_validated_admission_run_id",
    "_verified_admission_lease",
)


def _validated_admission_run_id(
    run_id: str | None,
    control_run_id: str | None,
    execution: ProviderDirectoryProfileExecution,
) -> str:
    """Validate exact control ownership and strategy identity."""
    if (
        run_id is None
        or control_run_id is None
        or run_id != control_run_id
        or monolith_override("re", re).fullmatch(r"run_[0-9a-f]{32}", run_id) is None
    ):
        raise RuntimeError("provider_directory_profile_capacity_run_id_invalid")
    if (
        execution.attestation.profile_schema_version
        != monolith_override("profile_artifact", profile_artifact).PROFILE_SCHEMA_VERSION
        or execution.attestation.profile_strategy_version
        != monolith_override("profile_artifact", profile_artifact).PROFILE_BUILD_STRATEGY_VERSION
    ):
        raise RuntimeError("provider_directory_profile_capacity_strategy_mismatch")
    return run_id


async def _profile_admission_identity(
    fence: ProviderDirectoryArtifactDatasetFence,
    *,
    serving_state: _ProviderDirectoryProfileServingState | None = None,
) -> _ProviderDirectoryProfileIdentityInputs:
    """Resolve and validate the exact source-delta build identity."""
    if isinstance(
        serving_state, monolith_override("profile_initial_contract", profile_initial_contract).InitialTargets
    ):
        return await monolith_override("profile_initial", profile_initial).admission_identity(
            monolith_module(), fence, serving_state
        )
    identity = await monolith_override("_profile_build_identity_inputs", _profile_build_identity_inputs)(
        monolith_attr("_schema")(),
        fence,
        has_existing_artifacts=True,
        allow_serving_generation_adoption=False,
        serving_state_override=serving_state,
    )
    if (
        identity.materialization_mode != "source_delta"
        or identity.serving_state is None
        or identity.current_source_vector_hash is None
        or identity.desired_source_vector_hash is None
        or identity.current_source_context_vector_hash is None
        or identity.desired_source_context_vector_hash is None
    ):
        raise RuntimeError("provider_directory_profile_capacity_delta_required")
    return identity


async def _assert_profile_capacity_run_unconsumed(
    run_id: str,
) -> None:
    """Keep worker repair fail-closed until WAL state is durably replayable."""
    consumption_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(),
        ProviderDirectoryProfileCapacityLeaseConsumption.__tablename__,
    )
    if bool(
        await monolith_override("db", db).scalar(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM {consumption_ref}
                 WHERE run_id = :run_id
                   AND admission_purpose = 'profile'
            );
            """,
            run_id=run_id,
        )
    ):
        raise RuntimeError("provider_directory_profile_same_run_capacity_replay_unsupported")


async def _assert_profile_capacity_build_unconsumed(build_id: str) -> None:
    """A new lease cannot reconstruct a lost bounded window ledger."""
    consumption_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(), ProviderDirectoryProfileCapacityLeaseConsumption.__tablename__
    )
    if await monolith_override("db", db).scalar(
        f"SELECT EXISTS (SELECT 1 FROM {consumption_ref} "
        "WHERE build_id = :build_id AND admission_purpose = 'profile');",
        build_id=build_id,
    ):
        raise RuntimeError("provider_directory_profile_prior_capacity_charge_reconstruction_unsupported")


async def _profile_admission_workload(
    identity: _ProviderDirectoryProfileIdentityInputs,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_fence: ProviderDirectoryArtifactDatasetFence,
    artifact_resource_types: frozenset[str],
    *,
    limits: (profile_capacity_runtime.ProviderDirectoryProfileCapacityLimits | None) = None,
) -> _ProfileAdmissionWorkload:
    """Resolve exact artifact, worker, database, and control-WAL inputs."""
    if tuple(sorted({dataset.source_id for dataset in resource_fence.datasets})) != tuple(identity.source_ids):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_resource_scope_changed")
    limits = (
        limits or monolith_override("profile_capacity_runtime", profile_capacity_runtime).configured_capacity_limits()
    )
    limits_payload = monolith_override("canonical_capacity_limits_payload", canonical_capacity_limits_payload)(limits)
    schema_name = monolith_attr("_schema")()
    artifact_projection = await monolith_attr("_provider_directory_artifact_scope_exact_projection")(
        schema_name,
        resource_fence,
        artifact_resource_types,
        source_fence=fence,
        batch_size=limits.artifact_scope_batch_size,
    )
    database_pool_size = monolith_attr("_provider_directory_database_pool_capacity")()
    artifact_worker_count = monolith_override(
        "_provider_directory_profile_capacity_artifact_workers", _provider_directory_profile_capacity_artifact_workers
    )(database_pool_size=database_pool_size, pool_reserve_connections=limits.pool_reserve_connections)
    initial_mod = monolith_override("profile_initial", profile_initial)
    database_identity = await monolith_override(
        "_provider_directory_profile_capacity_database_identity", _provider_directory_profile_capacity_database_identity
    )(schema_name, initial_mod.targets(identity))
    batch_plan = identity.batch_plan
    control_wal_plan_input = await monolith_attr("_provider_directory_profile_control_wal_plan_input")(
        database_identity, artifact_projection, batch_plan, identity, fence
    )
    initial_receipt_layout = (
        await initial_mod.receipt_layout(monolith_module(), schema_name)
        if identity.initial_targets is not None
        else None
    )
    return _ProfileAdmissionWorkload(
        limits=limits,
        limits_payload=limits_payload,
        limits_sha256=monolith_override("capacity_limits_sha256", capacity_limits_sha256)(limits_payload),
        artifact_projection=artifact_projection,
        database_pool_size=database_pool_size,
        artifact_worker_count=artifact_worker_count,
        database_identity=database_identity,
        batch_plan=batch_plan,
        control_wal_plan_input=control_wal_plan_input,
        initial_receipt_layout=initial_receipt_layout,
    )


def _geometry_selection_values(
    execution: ProviderDirectoryProfileExecution,
    identity: _ProviderDirectoryProfileIdentityInputs,
    batch_plan: _ProviderDirectoryProfileBatchPlan,
    control_wal_plan_input: profile_capacity.ProfileControlWalPlanInput,
) -> dict[str, Any]:
    """Return selection and source-lineage geometry fields."""
    return {
        "selection_proof_id": execution.attestation.proof_id,
        "profile_input_digest": execution.attestation.profile_input_digest,
        "profile_schema_version": (execution.attestation.profile_schema_version),
        "profile_strategy_version": (execution.attestation.profile_strategy_version),
        "executable_plan_hash": batch_plan.fingerprint,
        "profile_as_of": monolith_override("profile_snapshot", profile_snapshot).profile_as_of(
            execution, identity.serving_state
        ),
        "current_source_vector_hash": identity.current_source_vector_hash,
        "desired_source_vector_hash": identity.desired_source_vector_hash,
        "current_context_vector_hash": (identity.current_source_context_vector_hash),
        "desired_context_vector_hash": (identity.desired_source_context_vector_hash),
        "sql_contract_digest": (
            monolith_override(
                "_provider_directory_profile_sql_contract_digest", _provider_directory_profile_sql_contract_digest
            )()
        ),
        "control_wal_plan_input_hash": (
            monolith_override("profile_capacity", profile_capacity).profile_control_wal_plan_input_hash(
                control_wal_plan_input
            )
        ),
    }


def _geometry_postgres_values(
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
) -> dict[str, Any]:
    """Return the PostgreSQL numeric assumptions used by the projections."""
    return {
        field.name: getattr(database_identity, field.name)
        for field in type(database_identity).__dataclass_fields__.values()
        if field.name.startswith("postgres_")
    }


def _geometry_relation_values(
    identity: _ProviderDirectoryProfileIdentityInputs,
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
) -> dict[str, Any]:
    """Return the named target/control relations with numeric layout bounds."""
    return {"relations": monolith_override("copy", copy).deepcopy(database_identity.relations)}


def _geometry_execution_values(
    workload: _ProfileAdmissionWorkload,
) -> dict[str, Any]:
    """Return bounded wave, worker, pool, and artifact projection fields."""
    return {
        "control_wal_upper_bound_bytes": 1,
        "control_metadata_data_upper_bound_bytes": 1,
        "artifact_scope_wave_count": (
            1
            + monolith_override("math", math).ceil(
                len(monolith_attr("RESOURCE_MODELS")) / workload.artifact_worker_count
            )
        ),
        "evidence_wave_count": len(workload.batch_plan.evidence_waves),
        "compact_wave_count": len(workload.batch_plan.compact_waves),
        "artifact_scope_worker_count": workload.artifact_worker_count,
        "evidence_worker_count": (
            monolith_override("_provider_directory_profile_max_wave_width", _provider_directory_profile_max_wave_width)(
                workload.batch_plan.evidence_waves
            )
        ),
        "compact_worker_count": (
            monolith_override("_provider_directory_profile_max_wave_width", _provider_directory_profile_max_wave_width)(
                workload.batch_plan.compact_waves
            )
        ),
        "database_pool_size": workload.database_pool_size,
        "artifact_scope_projected_rows": int(workload.artifact_projection.projected_rows),
        "artifact_scope_projected_logical_bytes": int(workload.artifact_projection.projected_logical_bytes),
        "artifact_scope_projection_hash": (workload.artifact_projection.projection_hash),
    }


def _profile_admission_inputs(
    execution: ProviderDirectoryProfileExecution,
    identity: _ProviderDirectoryProfileIdentityInputs,
    workload: _ProfileAdmissionWorkload,
) -> profile_capacity_runtime.ProviderDirectoryProfileCapacityGeometryInputs:
    """Assemble the exact immutable capacity-geometry input."""
    values_by_name = {
        **monolith_override("_geometry_selection_values", _geometry_selection_values)(
            execution,
            identity,
            workload.batch_plan,
            workload.control_wal_plan_input,
        ),
        **monolith_override("_geometry_postgres_values", _geometry_postgres_values)(workload.database_identity),
        **monolith_override("_geometry_relation_values", _geometry_relation_values)(
            identity, workload.database_identity
        ),
        **monolith_override("_geometry_execution_values", _geometry_execution_values)(workload),
    }
    inputs = monolith_override(
        "profile_capacity_runtime", profile_capacity_runtime
    ).ProviderDirectoryProfileCapacityGeometryInputs(**values_by_name)
    return (
        monolith_override("profile_initial", profile_initial).geometry_inputs(
            monolith_module(), identity, inputs, workload.initial_receipt_layout
        )
        if identity.initial_targets is not None
        else inputs
    )


def _profile_admission_geometry(
    workload: _ProfileAdmissionWorkload,
    geometry_inputs: (profile_capacity_runtime.ProviderDirectoryProfileCapacityGeometryInputs),
) -> _ProfileAdmissionGeometry:
    """Build and revalidate geometry against its exact control-WAL plan."""
    seed_geometry = monolith_override("profile_capacity_runtime", profile_capacity_runtime).build_capacity_geometry(
        workload.limits,
        geometry_inputs,
    )
    seed_projection = monolith_override("profile_capacity", profile_capacity).project_profile_control_wal_capacity(
        seed_geometry,
        workload.control_wal_plan_input,
    )
    from process.provider_directory_profile_capacity_control_budget import control_relation_index_page_bounds

    relations_by_role = monolith_override("copy", copy).deepcopy(geometry_inputs.relations)
    for role, bounds in control_relation_index_page_bounds(seed_geometry, workload.control_wal_plan_input).items():
        relations_by_role[role].update(bounds)
    geometry = monolith_override("profile_capacity_runtime", profile_capacity_runtime).build_capacity_geometry(
        workload.limits,
        monolith_override("replace", replace)(
            geometry_inputs,
            relations=relations_by_role,
            control_wal_upper_bound_bytes=(seed_projection.total_control_wal_bytes),
            control_metadata_data_upper_bound_bytes=(seed_projection.total_control_metadata_data_bytes),
        ),
    )
    control_wal_projection = monolith_override(
        "profile_capacity", profile_capacity
    ).revalidate_profile_control_wal_projection(
        geometry,
        monolith_override("profile_capacity", profile_capacity).project_profile_control_wal_capacity(
            geometry,
            workload.control_wal_plan_input,
        ),
    )
    return _ProfileAdmissionGeometry(
        geometry=geometry,
        control_wal_projection=control_wal_projection,
    )


def _assert_admission_lock_projection(
    control_wal_projection: (profile_capacity.ProviderDirectoryProfileControlWalProjection),
) -> None:
    """Verify the control plan retains the single admission row lock."""
    admission_lock_operations = [
        operation for operation in control_wal_projection.operations if operation.operation_name == "admission_row_lock"
    ]
    if len(admission_lock_operations) != 1 or admission_lock_operations[0].operation_count != monolith_attr(
        "PROVIDER_DIRECTORY_PROFILE_ADMISSION_ROW_LOCK_COUNT"
    ):
        raise RuntimeError("provider_directory_profile_admission_row_lock_projection_invalid")


def _verified_admission_lease(
    execution: ProviderDirectoryProfileExecution,
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
) -> VerifiedDatabaseCapacityLease:
    """Verify current source/key authority and the complete numeric reservation."""
    lease = monolith_override("verify_database_capacity_lease", verify_database_capacity_lease)(
        execution.capacity_attestation,
        trust=monolith_override("profile_capacity_runtime", profile_capacity_runtime).configured_capacity_lease_trust(),
        now=monolith_override("datetime", datetime).datetime.now(monolith_override("datetime", datetime).UTC),
        expected_capacity_geometry_hash=monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(
            geometry
        ),
    )
    monolith_override("assert_database_capacity_lease_reservation", assert_database_capacity_lease_reservation)(
        lease,
        required_bytes_by_storage_class=geometry.reservation_bytes_by_storage_class,
        minimum_remaining_bytes=geometry.minimum_remaining_bytes,
        required_build_seconds=geometry.max_build_seconds,
    )
    return lease


def _profile_admission_binding(
    run_id: str,
    identity: _ProviderDirectoryProfileIdentityInputs,
    execution: ProviderDirectoryProfileExecution,
) -> tuple[str, CapacityLeaseConsumptionBinding]:
    """Bind one run to the admitted source and executable-plan identity."""
    build_id = "pdpb_" + identity.resume_lineage_hash[:32]
    source_vector_hash: Any = identity.desired_source_vector_hash
    source_context_vector_hash: Any = identity.desired_source_context_vector_hash
    return build_id, CapacityLeaseConsumptionBinding(
        run_id=run_id,
        build_id=build_id,
        executable_plan_hash=identity.batch_plan.fingerprint,
        selection_proof_id=execution.attestation.proof_id,
        source_vector_hash=source_vector_hash,
        source_context_vector_hash=source_context_vector_hash,
        profile_as_of=monolith_override("profile_snapshot", profile_snapshot).profile_as_of(
            execution, identity.serving_state
        ),
    )


async def _admission_database_guard(
    identity: _ProviderDirectoryProfileIdentityInputs,
    expected_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
) -> _ProviderDirectoryProfileDatabaseCapacityIdentity:
    """Recheck named scope and numeric assumptions inside the admission fence."""
    observed = await monolith_override(
        "_provider_directory_profile_capacity_database_identity", _provider_directory_profile_capacity_database_identity
    )(monolith_attr("_schema")(), monolith_override("profile_initial", profile_initial).targets(identity))
    expected_by_role = {role: (entry["schema"], entry["name"]) for role, entry in expected_identity.relations.items()}
    observed_by_role = {role: (entry["schema"], entry["name"]) for role, entry in observed.relations.items()}
    if expected_by_role != observed_by_role or monolith_override(
        "_geometry_postgres_values", _geometry_postgres_values
    )(expected_identity) != monolith_override("_geometry_postgres_values", _geometry_postgres_values)(observed):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_scope_or_settings_changed")
    return observed


async def _assert_admission_run_toast(
    run_id: str,
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    control_wal_plan_input: profile_capacity.ProfileControlWalPlanInput,
) -> None:
    """Verify the locked import-run update remains within its toast bound."""
    import_run_layout = await monolith_override(
        "_provider_directory_profile_capacity_relation_layout", _provider_directory_profile_capacity_relation_layout
    )(
        await monolith_attr("_provider_directory_relation_oid")(
            database_identity.relations["import_run"]["schema"], database_identity.relations["import_run"]["name"]
        ),
        expected_persistence="p",
    )
    toast_columns_sql = ", ".join(monolith_attr("_q")(name) for name in import_run_layout.toastable_columns)
    deleted_toast_chunks = await monolith_attr("_provider_directory_profile_toast_chunk_count")(
        source_sql=(
            f"SELECT {toast_columns_sql} FROM {monolith_attr('_unscoped_qt')(monolith_attr('_schema')(), ImportRun.__tablename__)} WHERE run_id = :run_id"
        ),
        relation_oid=import_run_layout.relation_oid,
        toast_oid=import_run_layout.toast_oid,
        toastable_columns=import_run_layout.toastable_columns,
        expected_compression=(geometry.postgres_default_toast_compression),
        params={"run_id": run_id},
    )
    if deleted_toast_chunks > control_wal_plan_input.import_run_update.deleted_toast_chunks:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_import_run_toast_changed")


async def _consume_admission_values(
    lease: VerifiedDatabaseCapacityLease,
    binding: CapacityLeaseConsumptionBinding,
) -> None:
    """Persist one immutable lease consumption after deadline validation."""
    accepted_at = await monolith_override(
        "_provider_directory_profile_capacity_acceptance_time", _provider_directory_profile_capacity_acceptance_time
    )(lease)
    consumption_values = monolith_override("capacity_lease_consumption_values", capacity_lease_consumption_values)(
        lease,
        binding,
        accepted_at=accepted_at,
    )
    monolith_attr("_checked_serialized_metadata_payload_bytes")(
        consumption_values,
        fixed_row_overhead=4_096,
    )
    await monolith_override(
        "_consume_provider_directory_profile_capacity_lease", _consume_provider_directory_profile_capacity_lease
    )(
        schema=monolith_attr("_schema")(),
        values_by_name=consumption_values,
    )


async def _locked_profile_admission_serving_state(
    lease: VerifiedDatabaseCapacityLease,
) -> _ProviderDirectoryProfileServingState:
    observed_state = await monolith_override(
        "_provider_directory_profile_serving_state", _provider_directory_profile_serving_state
    )(monolith_attr("_schema")(), for_update=True)
    if observed_state is not None:
        return observed_state
    signed_serving_by_field = lease.signing_preflight_guard["healthcare_receipt"]["serving_generation_preflight"]
    if signed_serving_by_field.get("resolution") != "legacy_adoption":
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_serving_adoption_not_signed")
    return await monolith_override(
        "_adopt_provider_directory_profile_serving_generation", _adopt_provider_directory_profile_serving_generation
    )(monolith_attr("_schema")())


async def _profile_admission_runtime_state(
    identity: _ProviderDirectoryProfileIdentityInputs,
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    lease: VerifiedDatabaseCapacityLease,
) -> tuple[
    _ProviderDirectoryProfileDatabaseCapacityIdentity,
    Mapping[str, Any],
]:
    await monolith_override("db", db).status(
        f"LOCK TABLE "
        f"{monolith_attr('_unscoped_qt')(monolith_attr('_schema')(), ProviderDirectoryProfileCapacityLeaseConsumption.__tablename__)} "
        "IN ACCESS SHARE MODE;"
    )
    observed_database_identity = await monolith_override("_admission_database_guard", _admission_database_guard)(
        identity, database_identity
    )
    runtime_observation = await monolith_override("observe_profile_runtime", observe_profile_runtime)(
        monolith_override("db", db)
    )
    monolith_override("assert_runtime_observation_matches_geometry", assert_runtime_observation_matches_geometry)(
        runtime_observation, geometry
    )
    monolith_override(
        "assert_capacity_lease_matches_runtime_observation", assert_capacity_lease_matches_runtime_observation
    )(lease, runtime_observation)
    return observed_database_identity, runtime_observation


async def _consume_admission_transaction(
    run_id: str,
    execution: ProviderDirectoryProfileExecution,
    identity: _ProviderDirectoryProfileIdentityInputs,
    lease: VerifiedDatabaseCapacityLease,
    binding: CapacityLeaseConsumptionBinding,
    workload: _ProfileAdmissionWorkload,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    *,
    control_groups: list[dict[str, Any]] | None = None,
) -> _ProviderDirectoryProfileDatabaseCapacityIdentity:
    """Consume the lease under the exact serialized admission fence."""
    catalog = monolith_attr("_provider_directory_profile_selection_catalog")()
    async with monolith_override("profile_control_custody", profile_control_custody).transaction(
        monolith_module(),
        monolith_override("db", db).transaction(),
        identity=("capacity_admission", binding, lease, identity),
        enabled=geometry.bounded_admission,
        groups=control_groups if control_groups is not None else [],
    ):
        observed_database_identity = await monolith_override(
            "_consume_admission_transaction_rows", _consume_admission_transaction_rows
        )(
            run_id,
            execution,
            identity,
            lease,
            binding,
            workload,
            geometry,
            catalog,
        )
    return observed_database_identity


async def _assert_admission_transaction_targets(
    identity: _ProviderDirectoryProfileIdentityInputs,
    lease: VerifiedDatabaseCapacityLease,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    schema_name: str,
) -> None:
    if identity.initial_targets is not None:
        initial_mod = monolith_override("profile_initial", profile_initial)
        observed_targets = await initial_mod.capture_targets(monolith_module(), schema_name)
        receipt_layout = await initial_mod.receipt_layout(monolith_module(), schema_name)
        if observed_targets != identity.initial_targets:
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_initial_target_changed")
        monolith_override("_assert_profile_capacity_layout_bounds", _assert_profile_capacity_layout_bounds)(
            receipt_layout, geometry, "initial_receipt"
        )
    else:
        observed_serving_state = await monolith_override(
            "_locked_profile_admission_serving_state", _locked_profile_admission_serving_state
        )(lease)
        monolith_attr("_assert_provider_directory_profile_capacity_serving_state")(
            identity.serving_state, observed_serving_state
        )


async def _consume_admission_transaction_rows(run_id, execution, identity, lease, binding, workload, geometry, catalog):
    """Execute the unchanged serialized admission statements under their real owner."""
    from process.provider_directory_generic_source_policy import is_source_storage_required

    database = monolith_override("db", db)
    if is_source_storage_required():
        if await database.scalar("SHOW transaction_isolation") != "serializable":
            raise RuntimeError("provider_directory_profile_capacity_serializable_owner_required")
    else:
        await database.status("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;")
    schema_name = monolith_attr("_schema")()
    await monolith_override("_lock_profile_capacity_preflight_state", _lock_profile_capacity_preflight_state)(
        schema_name
    )
    await monolith_attr("_lock_provider_directory_profile_capacity_control_run")(schema=schema_name, run_id=run_id)
    if geometry.bounded_admission:
        await monolith_override("_assert_profile_capacity_build_unconsumed", _assert_profile_capacity_build_unconsumed)(
            binding.build_id
        )
    await monolith_override(
        "assert_profile_selection_current_in_transaction", assert_profile_selection_current_in_transaction
    )(execution.attestation, catalog)
    await _assert_admission_transaction_targets(identity, lease, geometry, schema_name)
    observed_database_identity, runtime_observation = await monolith_override(
        "_profile_admission_runtime_state", _profile_admission_runtime_state
    )(identity, workload.database_identity, geometry, lease)
    await monolith_override("_consume_profile_capacity_preflight_receipt", _consume_profile_capacity_preflight_receipt)(
        schema=schema_name,
        run_id=run_id,
        execution=execution,
        identity=identity,
        workload=workload,
        geometry=geometry,
        lease=lease,
        runtime_observation=runtime_observation,
    )
    await monolith_override("_assert_admission_run_toast", _assert_admission_run_toast)(
        run_id, observed_database_identity, geometry, workload.control_wal_plan_input
    )
    await monolith_override("_consume_admission_values", _consume_admission_values)(lease, binding)
    return observed_database_identity


def _profile_admission_result(
    run_id: str,
    build_id: str,
    identity: _ProviderDirectoryProfileIdentityInputs,
    geometry_state: _ProfileAdmissionGeometry,
    lease: VerifiedDatabaseCapacityLease,
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
    initial_wal_lsn: str,
    control_groups: list[dict[str, Any]] | None = None,
) -> _ProviderDirectoryProfileCapacityAdmission:
    """Return the admitted lease, geometry, identity, and WAL tracker."""
    return _ProviderDirectoryProfileCapacityAdmission(
        geometry=geometry_state.geometry,
        control_wal_projection=geometry_state.control_wal_projection,
        lease=lease,
        database_identity=database_identity,
        build_id=build_id,
        run_id=run_id,
        initial_wal_lsn=initial_wal_lsn,
        wal_tracker=_ProviderDirectoryProfileWalTracker(
            owned_control_transaction_groups=control_groups or [],
            owned_control_admission_group=(control_groups[0] if control_groups and len(control_groups) == 1 else None),
            accounted_control_operation_counts={
                "admission_row_lock": (monolith_attr("PROVIDER_DIRECTORY_PROFILE_ADMISSION_ROW_LOCK_COUNT")),
                "capacity_consumption_insert": 3,
            },
        ),
        admitted_identity=identity,
    )


async def _admit_provider_directory_profile_capacity(
    *,
    run_id: str | None,
    control_run_id: str | None,
    execution: ProviderDirectoryProfileExecution,
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_fence: ProviderDirectoryArtifactDatasetFence,
    artifact_resource_types: frozenset[str],
) -> _ProviderDirectoryProfileCapacityAdmission:
    """Consume one exact signed lease before any Profile scratch mutation."""
    run_id = monolith_override("_validated_admission_run_id", _validated_admission_run_id)(
        run_id, control_run_id, execution
    )
    async with monolith_override("profile_scope_copy", profile_scope_copy).input_transaction(monolith_module()):
        await monolith_override("_assert_profile_capacity_run_unconsumed", _assert_profile_capacity_run_unconsumed)(
            run_id
        )
        serving = await monolith_override("_profile_capacity_preflight_serving", _profile_capacity_preflight_serving)(
            monolith_attr("_schema")()
        )
        identity = await monolith_override("_profile_admission_identity", _profile_admission_identity)(
            fence, serving_state=serving.state
        )
        workload = await monolith_override("_profile_admission_workload", _profile_admission_workload)(
            identity, fence, resource_fence, artifact_resource_types
        )
    geometry_state = monolith_override("_profile_admission_geometry", _profile_admission_geometry)(
        workload,
        monolith_override("_profile_admission_inputs", _profile_admission_inputs)(execution, identity, workload),
    )
    lease = monolith_override("_verified_admission_lease", _verified_admission_lease)(
        execution, workload.database_identity, geometry_state.geometry
    )
    monolith_override("_assert_admission_lock_projection", _assert_admission_lock_projection)(
        geometry_state.control_wal_projection
    )
    build_id, binding = monolith_override("_profile_admission_binding", _profile_admission_binding)(
        run_id, identity, execution
    )
    control_groups: list[dict[str, Any]] = []
    database_identity = await monolith_override("_consume_admission_transaction", _consume_admission_transaction)(
        run_id, execution, identity, lease, binding, workload, geometry_state.geometry, control_groups=control_groups
    )
    return monolith_override("_profile_admission_result", _profile_admission_result)(
        run_id,
        build_id,
        identity,
        geometry_state,
        lease,
        database_identity,
        workload.database_identity.wal_lsn,
        control_groups,
    )

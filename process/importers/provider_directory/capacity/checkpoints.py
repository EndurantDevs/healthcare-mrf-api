# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile build checkpoint reuse, claiming, advancement, and stage validation."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity_control_operations as profile_capacity_operations
from process.importers.provider_directory.capacity.batch_plan import (
    _provider_directory_profile_build_id,
    _provider_directory_profile_build_plan,
)
from process.importers.provider_directory.capacity.catalog import (
    _provider_directory_profile_stage_layout,
    _provider_directory_profile_stage_relation_identity,
)
from process.importers.provider_directory.capacity.control_wal import _profile_capacity_named_layout
from process.importers.provider_directory.capacity.geometry import (
    _profile_build_target_coordinates,
    _provider_directory_profile_capacity_admission,
)
from process.importers.provider_directory.capacity.observation import _provider_directory_profile_capacity_status
from process.importers.provider_directory.capacity.serving_state import (
    _is_checkpoint_source_lineage_matching,
    _is_profile_build_checkpoint_lineage_matching,
    _is_profile_build_stage_set_matching,
    _is_profile_checkpoint_geometry_matching,
    _provider_directory_profile_checkpoint_ref,
)
from process.importers.provider_directory.capacity.wal_budget import (
    _profile_capacity_mutation_window,
    _reserve_provider_directory_profile_wal_budget,
)
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence,
    ProviderDirectoryArtifactBuildStale,
    _coerce_rowcount,
    _ProviderDirectoryProfileBatchPlan,
    _ProviderDirectoryProfileBuild,
    _ProviderDirectoryProfileBuildCheckpointState,
    _ProviderDirectoryProfileCapacityAdmission,
    _stable_identity_json,
)

__all__ = (
    "_advance_provider_directory_profile_build_checkpoint",
    "_assert_profile_stage_storage",
    "_assert_provider_directory_profile_checkpoint_ready",
    "_claim_profile_checkpoint_rows",
    "_claim_provider_directory_profile_build_checkpoint",
    "_claim_provider_directory_profile_build_checkpoint_rows",
    "_delete_provider_directory_profile_build_checkpoint",
    "_drop_profile_stages_for_reinitialize",
    "_is_profile_build_checkpoint_reusable",
    "_is_profile_checkpoint_reuse_identity_matching",
    "_is_profile_checkpoint_state_progress_valid",
    "_is_reinit_stage_locked",
    "_mark_profile_build_checkpoint_failed",
    "_mark_profile_build_checkpoint_state",
    "_profile_checkpoint_relation_params",
    "_profile_reinitialize_stage_fields",
    "_provider_directory_profile_checkpoint_state",
    "_validate_profile_checkpoint_layout",
    "_validated_profile_checkpoint_stage_names",
)


def _provider_directory_profile_checkpoint_state(
    checkpoint_map: dict[str, Any],
) -> _ProviderDirectoryProfileBuildCheckpointState:
    return monolith_override(
        "_ProviderDirectoryProfileBuildCheckpointState",
        _ProviderDirectoryProfileBuildCheckpointState,
    )(
        evidence_next_batch=int(checkpoint_map.get("evidence_next_batch") or 0),
        evidence_total_batches=int(checkpoint_map.get("evidence_total_batches") or 0),
        profile_next_batch=int(checkpoint_map.get("profile_next_batch") or 0),
        profile_total_batches=int(checkpoint_map.get("profile_total_batches") or 0),
        state=monolith_attr("_clean_text")(checkpoint_map.get("state")) or "",
    )


async def _assert_provider_directory_profile_checkpoint_ready(
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
) -> None:
    checkpoint_row = await monolith_override("db", db).first(
        f"SELECT * FROM {monolith_override('_provider_directory_profile_checkpoint_ref', _provider_directory_profile_checkpoint_ref)(build.schema)} WHERE build_id = :build_id;",
        build_id=monolith_override("_provider_directory_profile_build_id", _provider_directory_profile_build_id)(build),
    )
    if checkpoint_row is None:
        raise RuntimeError("provider_directory_profile_ready_checkpoint_missing")
    checkpoint_map = monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row)
    checkpoint_state = monolith_override(
        "_provider_directory_profile_checkpoint_state", _provider_directory_profile_checkpoint_state
    )(checkpoint_map)
    is_ready = (
        monolith_attr("_clean_text")(checkpoint_map.get("resume_lineage_hash")) == build.resume_lineage_hash
        and monolith_attr("_clean_text")(checkpoint_map.get("evidence_stage")) == build.evidence_stage
        and monolith_attr("_clean_text")(checkpoint_map.get("profile_stage")) == build.profile_stage
        and monolith_attr("_json_object")(checkpoint_map.get("targets_json"))
        == monolith_override("_profile_build_target_coordinates", _profile_build_target_coordinates)(build)
        and monolith_override("_is_checkpoint_source_lineage_matching", _is_checkpoint_source_lineage_matching)(
            checkpoint_map, build
        )
        and checkpoint_state.state == "ready"
        and checkpoint_state.evidence_next_batch == checkpoint_state.evidence_total_batches
        and checkpoint_state.profile_next_batch == checkpoint_state.profile_total_batches
        and monolith_override("_is_profile_checkpoint_geometry_matching", _is_profile_checkpoint_geometry_matching)(
            checkpoint_map,
            build=build,
        )
    )
    if not is_ready or not (
        await monolith_override("_is_profile_build_stage_set_matching", _is_profile_build_stage_set_matching)(
            build, checkpoint_map
        )
    ):
        raise RuntimeError("provider_directory_profile_ready_checkpoint_stale")


def _is_profile_checkpoint_state_progress_valid(
    checkpoint_state: _ProviderDirectoryProfileBuildCheckpointState,
) -> bool:
    """Return whether logged Profile build phases advance in a safe order."""
    is_phase_order_valid = (
        checkpoint_state.profile_next_batch == 0
        or checkpoint_state.evidence_next_batch == checkpoint_state.evidence_total_batches
    )
    is_state_progress_valid = (
        checkpoint_state.state
        in {
            "building_evidence",
            "evidence_complete",
            "building_profile",
            "ready",
            "failed",
        }
        and (checkpoint_state.state != "building_evidence" or checkpoint_state.profile_next_batch == 0)
        and (
            checkpoint_state.state != "evidence_complete"
            or (
                checkpoint_state.evidence_next_batch == checkpoint_state.evidence_total_batches
                and checkpoint_state.profile_next_batch == 0
            )
        )
        and (
            checkpoint_state.state != "building_profile"
            or checkpoint_state.evidence_next_batch == checkpoint_state.evidence_total_batches
        )
        and (
            checkpoint_state.state != "ready"
            or (
                checkpoint_state.evidence_next_batch == checkpoint_state.evidence_total_batches
                and checkpoint_state.profile_next_batch == checkpoint_state.profile_total_batches
            )
        )
    )
    return is_phase_order_valid and is_state_progress_valid


def _is_profile_checkpoint_reuse_identity_matching(
    checkpoint_map: dict[str, Any],
    checkpoint_state: _ProviderDirectoryProfileBuildCheckpointState,
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
    *,
    has_existing_artifacts: bool,
    evidence_total_batches: int,
    profile_total_batches: int,
) -> bool:
    """Return whether a checkpoint can resume the requested Profile build."""
    return (
        monolith_override(
            "_is_profile_build_checkpoint_lineage_matching", _is_profile_build_checkpoint_lineage_matching
        )(
            checkpoint_map,
            build,
            evidence_build_fence,
            profile_build_fence,
        )
        and monolith_attr("_clean_text")(checkpoint_map.get("build_id"))
        == monolith_override("_provider_directory_profile_build_id", _provider_directory_profile_build_id)(build)
        and monolith_attr("_clean_text")(checkpoint_map.get("profile_as_of")) == build.profile_as_of
        and bool(checkpoint_map.get("has_existing_artifacts")) is has_existing_artifacts
        and checkpoint_state.evidence_total_batches == evidence_total_batches
        and checkpoint_state.profile_total_batches == profile_total_batches
        and 0 <= checkpoint_state.evidence_next_batch <= evidence_total_batches
        and 0 <= checkpoint_state.profile_next_batch <= profile_total_batches
        and monolith_override(
            "_is_profile_checkpoint_state_progress_valid", _is_profile_checkpoint_state_progress_valid
        )(checkpoint_state)
    )


async def _is_profile_build_checkpoint_reusable(
    build: _ProviderDirectoryProfileBuild,
    checkpoint_map: dict[str, Any],
    *,
    has_existing_artifacts: bool,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
    evidence_total_batches: int,
    profile_total_batches: int,
) -> bool:
    """Accept only a lineage-fenced, phase-consistent logged build."""
    checkpoint_state = monolith_override(
        "_provider_directory_profile_checkpoint_state", _provider_directory_profile_checkpoint_state
    )(checkpoint_map)
    if not monolith_override(
        "_is_profile_checkpoint_reuse_identity_matching", _is_profile_checkpoint_reuse_identity_matching
    )(
        checkpoint_map,
        checkpoint_state,
        build,
        evidence_build_fence,
        profile_build_fence,
        has_existing_artifacts=has_existing_artifacts,
        evidence_total_batches=evidence_total_batches,
        profile_total_batches=profile_total_batches,
    ):
        return False
    return await monolith_override("_is_profile_build_stage_set_matching", _is_profile_build_stage_set_matching)(
        build,
        checkpoint_map,
    )


async def _validate_profile_checkpoint_layout(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    checkpoint_ref: str,
    build_id: str,
) -> None:
    """Require checkpoint layout and replaceable TOAST to match admission."""
    checkpoint_layout = await monolith_override("_profile_capacity_named_layout", _profile_capacity_named_layout)(
        admission.geometry, "build_checkpoint"
    )
    deleted_toast_chunks = await monolith_attr("_provider_directory_profile_toast_chunk_count")(
        source_sql=(f"SELECT * FROM {checkpoint_ref} WHERE build_id = :build_id"),
        relation_oid=checkpoint_layout.relation_oid,
        toast_oid=checkpoint_layout.toast_oid,
        toastable_columns=checkpoint_layout.toastable_columns,
        expected_compression=(admission.geometry.postgres_default_toast_compression),
        params={"build_id": build_id},
    )
    if deleted_toast_chunks > (
        admission.control_wal_projection.plan_input.build_checkpoint_update.deleted_toast_chunks
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_checkpoint_toast_changed")


async def _claim_provider_directory_profile_build_checkpoint(
    build: _ProviderDirectoryProfileBuild,
    *,
    has_existing_artifacts: bool,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
    batch_plan: _ProviderDirectoryProfileBatchPlan | None = None,
) -> _ProviderDirectoryProfileBuildCheckpointState:
    """Complete the bounded control group before releasing its exposure."""
    async with monolith_override("_profile_capacity_mutation_window", _profile_capacity_mutation_window)(None):
        return await monolith_override(
            "_claim_provider_directory_profile_build_checkpoint_rows",
            _claim_provider_directory_profile_build_checkpoint_rows,
        )(
            build,
            has_existing_artifacts=has_existing_artifacts,
            evidence_build_fence=evidence_build_fence,
            profile_build_fence=profile_build_fence,
            batch_plan=batch_plan,
        )


async def _claim_profile_checkpoint_rows(
    build: _ProviderDirectoryProfileBuild,
    *,
    has_existing_artifacts: bool,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
    batch_plan: _ProviderDirectoryProfileBatchPlan | None = None,
) -> _ProviderDirectoryProfileBuildCheckpointState:
    """Claim through the capacity module while preserving importer helper seams."""
    return await monolith_override("profile_capacity_operations", profile_capacity_operations).claim_checkpoint_rows(
        monolith_module(),
        build,
        has_existing_artifacts=has_existing_artifacts,
        evidence_build_fence=evidence_build_fence,
        profile_build_fence=profile_build_fence,
        batch_plan=batch_plan,
    )


_claim_provider_directory_profile_build_checkpoint_rows = _claim_profile_checkpoint_rows


def _profile_checkpoint_relation_params(
    build: _ProviderDirectoryProfileBuild,
) -> dict[str, Any]:
    """Return immutable build lineage and named targets for checkpoint CAS."""
    if build.batch_plan is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_checkpoint_plan_missing")
    return {
        "build_id": monolith_override("_provider_directory_profile_build_id", _provider_directory_profile_build_id)(
            build
        ),
        "owner_run_id": build.owner_run_id,
        "capacity_geometry_status": build.capacity_geometry_status,
        "capacity_geometry_hash": build.capacity_geometry_hash,
        "capacity_geometry_json": build.capacity_geometry_json,
        "resume_lineage_hash": build.resume_lineage_hash,
        "executable_plan_hash": build.batch_plan.fingerprint,
        "evidence_stage": build.evidence_stage,
        "profile_stage": build.profile_stage,
        "affected_npi_stage": build.affected_npi_stage,
        "targets_json": monolith_override("_stable_identity_json", _stable_identity_json)(
            monolith_override("_profile_build_target_coordinates", _profile_build_target_coordinates)(build)
        ),
    }


async def _advance_provider_directory_profile_build_checkpoint(
    build: _ProviderDirectoryProfileBuild,
    *,
    phase: str,
    expected_batch: int,
    total_batches: int,
) -> None:
    """Advance one exact durable phase cursor under its expected value."""

    if phase not in {"evidence", "profile"}:
        raise ValueError(f"unsupported profile checkpoint phase: {phase}")
    capacity_admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    if capacity_admission is not None:
        await monolith_override(
            "_reserve_provider_directory_profile_wal_budget", _reserve_provider_directory_profile_wal_budget
        )(
            capacity_admission,
            control_operation_counts={
                f"{phase}_checkpoint_advance": 1,
            },
        )
    next_column = f"{phase}_next_batch"
    total_column = f"{phase}_total_batches"
    state = "building_evidence" if phase == "evidence" else "building_profile"
    updated_count = await monolith_override(
        "_provider_directory_profile_capacity_status", _provider_directory_profile_capacity_status
    )(
        f"""
        UPDATE {monolith_override("_provider_directory_profile_checkpoint_ref", _provider_directory_profile_checkpoint_ref)(build.schema)}
           SET {next_column} = :next_batch,
               state = :state,
               last_error = NULL,
               updated_at = now()
         WHERE build_id = :build_id
           AND owner_run_id IS NOT DISTINCT FROM :owner_run_id
           AND capacity_geometry_status = :capacity_geometry_status
           AND capacity_geometry_hash IS NOT DISTINCT FROM
               :capacity_geometry_hash
           AND capacity_geometry_json::jsonb IS NOT DISTINCT FROM
               CAST(:capacity_geometry_json AS jsonb)
           AND {next_column} = :expected_batch
           AND {total_column} = :total_batches
           AND resume_lineage_hash = :resume_lineage_hash
           AND executable_plan_hash = :executable_plan_hash
           AND evidence_stage = :evidence_stage
           AND profile_stage = :profile_stage
           AND affected_npi_stage IS NOT DISTINCT FROM :affected_npi_stage
           AND targets_json::jsonb = CAST(:targets_json AS jsonb);
        """,
        next_batch=expected_batch + 1,
        state=state,
        expected_batch=expected_batch,
        total_batches=total_batches,
        **monolith_override("_profile_checkpoint_relation_params", _profile_checkpoint_relation_params)(build),
    )
    if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) != 1:
        raise RuntimeError("provider_directory_profile_build_checkpoint_ownership_lost")


async def _mark_profile_build_checkpoint_state(
    build: _ProviderDirectoryProfileBuild,
    state: str,
) -> None:
    """Transition a build checkpoint to one explicitly supported state."""

    capacity_operation_by_state = {
        "evidence_complete": "evidence_checkpoint_complete",
        "ready": "profile_checkpoint_ready",
    }
    capacity_admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    if capacity_admission is not None:
        operation_name = capacity_operation_by_state.get(state)
        if operation_name is None:
            raise RuntimeError("provider_directory_profile_capacity_checkpoint_state_unplanned:" + state)
        await monolith_override(
            "_reserve_provider_directory_profile_wal_budget", _reserve_provider_directory_profile_wal_budget
        )(
            capacity_admission,
            control_operation_counts={operation_name: 1},
        )
    updated_count = await monolith_override(
        "_provider_directory_profile_capacity_status", _provider_directory_profile_capacity_status
    )(
        f"""
        UPDATE {monolith_override("_provider_directory_profile_checkpoint_ref", _provider_directory_profile_checkpoint_ref)(build.schema)}
           SET state = CAST(:state AS varchar),
               completed_at = CASE
                   WHEN CAST(:state AS varchar) = 'ready' THEN now()
                   ELSE NULL
               END,
               updated_at = now()
         WHERE build_id = :build_id
           AND owner_run_id IS NOT DISTINCT FROM :owner_run_id
           AND capacity_geometry_status = :capacity_geometry_status
           AND capacity_geometry_hash IS NOT DISTINCT FROM
               :capacity_geometry_hash
           AND capacity_geometry_json::jsonb IS NOT DISTINCT FROM
               CAST(:capacity_geometry_json AS jsonb)
           AND resume_lineage_hash = :resume_lineage_hash
           AND executable_plan_hash = :executable_plan_hash
           AND evidence_stage = :evidence_stage
           AND profile_stage = :profile_stage
           AND affected_npi_stage IS NOT DISTINCT FROM :affected_npi_stage
           AND targets_json::jsonb = CAST(:targets_json AS jsonb);
        """,
        state=state,
        **monolith_override("_profile_checkpoint_relation_params", _profile_checkpoint_relation_params)(build),
    )
    if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) != 1:
        raise RuntimeError("provider_directory_profile_build_checkpoint_ownership_lost")


async def _mark_profile_build_checkpoint_failed(
    build: _ProviderDirectoryProfileBuild,
    exc: BaseException,
) -> None:
    capacity_admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    try:
        if capacity_admission is not None:
            await monolith_override(
                "_reserve_provider_directory_profile_wal_budget", _reserve_provider_directory_profile_wal_budget
            )(
                capacity_admission,
                control_operation_counts={
                    "profile_checkpoint_failure_reserve": 1,
                },
            )
        updated_count = await monolith_override(
            "_provider_directory_profile_capacity_status", _provider_directory_profile_capacity_status
        )(
            f"""
            UPDATE {monolith_override("_provider_directory_profile_checkpoint_ref", _provider_directory_profile_checkpoint_ref)(build.schema)}
               SET state = 'failed',
                   last_error = :last_error
                       || ' [checkpoint_state=' || state || ']',
                   updated_at = now()
             WHERE build_id = :build_id
               AND owner_run_id IS NOT DISTINCT FROM :owner_run_id
               AND capacity_geometry_status = :capacity_geometry_status
               AND capacity_geometry_hash IS NOT DISTINCT FROM
                   :capacity_geometry_hash
               AND capacity_geometry_json::jsonb IS NOT DISTINCT FROM
                   CAST(:capacity_geometry_json AS jsonb);
            """,
            last_error=f"{type(exc).__name__}: {exc}"[:2000],
            build_id=monolith_override("_provider_directory_profile_build_id", _provider_directory_profile_build_id)(
                build
            ),
            owner_run_id=build.owner_run_id,
            capacity_geometry_status=build.capacity_geometry_status,
            capacity_geometry_hash=build.capacity_geometry_hash,
            capacity_geometry_json=build.capacity_geometry_json,
        )
        if (
            capacity_admission is not None
            and monolith_override("_coerce_rowcount", _coerce_rowcount)(updated_count) != 1
        ):
            raise RuntimeError("provider_directory_profile_failure_checkpoint_ownership_lost")
    except Exception:
        if capacity_admission is not None:
            raise
        monolith_logger().warning(
            "Failed to mark Provider Directory Profile checkpoint failed",
            exc_info=True,
        )


async def _delete_provider_directory_profile_build_checkpoint(
    schema: str,
    build_id: str,
) -> None:
    capacity_admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    try:
        if capacity_admission is not None:
            await monolith_override(
                "_reserve_provider_directory_profile_wal_budget", _reserve_provider_directory_profile_wal_budget
            )(
                capacity_admission,
                control_operation_counts={
                    "profile_checkpoint_retire": 1,
                },
            )
        deleted_count = await monolith_override(
            "_provider_directory_profile_capacity_status", _provider_directory_profile_capacity_status
        )(
            f"DELETE FROM {monolith_override('_provider_directory_profile_checkpoint_ref', _provider_directory_profile_checkpoint_ref)(schema)} WHERE build_id = :build_id;",
            build_id=build_id,
        )
        if (
            capacity_admission is not None
            and monolith_override("_coerce_rowcount", _coerce_rowcount)(deleted_count) != 1
        ):
            raise RuntimeError("provider_directory_profile_checkpoint_retire_ownership_lost")
    except Exception:
        if capacity_admission is not None:
            raise
        monolith_logger().warning(
            "Failed to delete completed Provider Directory Profile checkpoint",
            exc_info=True,
        )


async def _assert_profile_stage_storage(
    build: _ProviderDirectoryProfileBuild,
    *,
    stage_table: str,
    stage_field: str,
) -> None:
    """Keep payload writes inside the named stage and immutable checkpoint."""
    expected_by_field = dict(
        monolith_override("_profile_reinitialize_stage_fields", _profile_reinitialize_stage_fields)(build)
    )
    if expected_by_field.get(stage_table) != stage_field:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_stage_storage_scope_invalid")
    checkpoint_row = await monolith_override("db", db).first(
        f"SELECT * FROM {monolith_override('_provider_directory_profile_checkpoint_ref', _provider_directory_profile_checkpoint_ref)(build.schema)} "
        "WHERE build_id = :build_id AND owner_run_id IS NOT DISTINCT FROM :owner_run_id FOR SHARE;",
        build_id=monolith_override("_provider_directory_profile_build_id", _provider_directory_profile_build_id)(build),
        owner_run_id=build.owner_run_id,
    )
    if checkpoint_row is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_stage_storage_checkpoint_missing")
    checkpoint = monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row)
    if type(checkpoint.get("has_existing_artifacts")) is not bool:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_stage_storage_checkpoint_invalid")
    plan = monolith_override("_provider_directory_profile_build_plan", _provider_directory_profile_build_plan)(
        build, has_existing_artifacts=checkpoint["has_existing_artifacts"]
    )
    if (
        monolith_attr("_clean_text")(checkpoint.get(stage_field)) != stage_table
        or monolith_attr("_clean_text")(checkpoint.get("resume_lineage_hash")) != build.resume_lineage_hash
        or monolith_attr("_clean_text")(checkpoint.get("executable_plan_hash")) != plan.fingerprint
        or not monolith_override("_is_checkpoint_source_lineage_matching", _is_checkpoint_source_lineage_matching)(
            checkpoint, build
        )
        or not monolith_override("_is_profile_checkpoint_geometry_matching", _is_profile_checkpoint_geometry_matching)(
            checkpoint, build=build
        )
        or monolith_attr("_json_object")(checkpoint.get("targets_json"))
        != monolith_override("_profile_build_target_coordinates", _profile_build_target_coordinates)(build)
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_stage_storage_checkpoint_invalid")
    await monolith_override("_provider_directory_profile_stage_layout", _provider_directory_profile_stage_layout)(
        build.schema, stage_table, lock_relation=True
    )


def _profile_reinitialize_stage_fields(
    build: _ProviderDirectoryProfileBuild,
) -> list[tuple[str, str]]:
    """Return the deterministic stage names owned by one checkpoint."""
    stage_fields = [
        (build.profile_stage, "profile_stage"),
        (build.evidence_stage, "evidence_stage"),
    ]
    if build.affected_npi_stage is not None:
        stage_fields.append((build.affected_npi_stage, "affected_npi_stage"))
    return stage_fields


async def _is_reinit_stage_locked(
    build: _ProviderDirectoryProfileBuild,
    checkpoint_map: Mapping[str, Any],
    stage_table: str,
    stage_field: str,
) -> bool:
    """Lock only a logged stage named by the checkpoint being replaced."""
    identity = await monolith_override(
        "_provider_directory_profile_stage_relation_identity", _provider_directory_profile_stage_relation_identity
    )(build.schema, stage_table)
    if identity is None:
        return False
    if not checkpoint_map:
        raise RuntimeError("provider_directory_profile_unowned_stage_exists:" + stage_table)
    if monolith_attr("_clean_text")(checkpoint_map.get(stage_field)) != stage_table or identity[1:] != ("r", "p"):
        raise RuntimeError("provider_directory_profile_reinitialize_stage_scope_mismatch:" + stage_table)
    await monolith_override("db", db).status(
        f"LOCK TABLE {monolith_attr('_unscoped_qt')(build.schema, stage_table)} IN ACCESS EXCLUSIVE MODE;"
    )
    await monolith_override("_provider_directory_profile_stage_layout", _provider_directory_profile_stage_layout)(
        build.schema, stage_table, lock_relation=False
    )
    return True


async def _drop_profile_stages_for_reinitialize(
    build: _ProviderDirectoryProfileBuild,
    checkpoint_map: dict[str, Any],
) -> None:
    """Drop only deterministic stages owned by the checkpoint being reinitialized."""
    if checkpoint_map and (
        monolith_attr("_clean_text")(checkpoint_map.get("evidence_stage")) != build.evidence_stage
        or monolith_attr("_clean_text")(checkpoint_map.get("profile_stage")) != build.profile_stage
        or monolith_attr("_clean_text")(checkpoint_map.get("affected_npi_stage")) != build.affected_npi_stage
    ):
        raise RuntimeError("provider_directory_profile_reinitialize_stage_name_mismatch")
    locked_stages = [
        stage_table
        for stage_table, stage_field in monolith_override(
            "_profile_reinitialize_stage_fields", _profile_reinitialize_stage_fields
        )(build)
        if await monolith_override("_is_reinit_stage_locked", _is_reinit_stage_locked)(
            build,
            checkpoint_map,
            stage_table,
            stage_field,
        )
    ]
    for stage_table in locked_stages:
        await monolith_override("db", db).status(
            f"DROP TABLE {monolith_attr('_unscoped_qt')(build.schema, stage_table)} RESTRICT;"
        )


def _validated_profile_checkpoint_stage_names(
    checkpoint_map: dict[str, Any],
) -> tuple[str, str, str | None]:
    build_id = monolith_attr("_clean_text")(checkpoint_map.get("build_id"))
    if not build_id or monolith_override("re", re).fullmatch(r"pdpb_[0-9a-f]{32}", build_id) is None:
        raise RuntimeError("provider_directory_profile_stale_checkpoint_identity_invalid")
    evidence_stage = monolith_attr("_clean_text")(checkpoint_map.get("evidence_stage"))
    profile_stage = monolith_attr("_clean_text")(checkpoint_map.get("profile_stage"))
    affected_npi_stage = monolith_attr("_clean_text")(checkpoint_map.get("affected_npi_stage"))
    expected_evidence_stage = monolith_override("profile_artifact", profile_artifact).profile_evidence_stage_table_name(
        build_id
    )
    expected_profile_stage = monolith_override("profile_artifact", profile_artifact).profile_stage_table_name(build_id)
    expected_affected_npi_stage = monolith_attr("_bounded_identifier")(
        f"provider_directory_profile_affected_{build_id}"
    )
    materialization_mode = monolith_attr("_clean_text")(checkpoint_map.get("materialization_mode")) or "full_swap"
    if (
        evidence_stage != expected_evidence_stage
        or profile_stage != expected_profile_stage
        or not evidence_stage.startswith(
            f"{monolith_override('profile_artifact', profile_artifact).PROFILE_EVIDENCE_STAGE_PREFIX}_"
        )
        or not profile_stage.startswith(
            f"{monolith_override('profile_artifact', profile_artifact).PROFILE_STAGE_PREFIX}_"
        )
        or (materialization_mode == "source_delta" and affected_npi_stage != expected_affected_npi_stage)
        or (materialization_mode != "source_delta" and affected_npi_stage is not None)
    ):
        raise RuntimeError("provider_directory_profile_stale_checkpoint_stage_invalid")
    return evidence_stage, profile_stage, affected_npi_stage

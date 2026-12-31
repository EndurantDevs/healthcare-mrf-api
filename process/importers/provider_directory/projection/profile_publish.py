# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile delta preparation, stage finalization, and publication."""

from __future__ import annotations

import asyncio
import contextlib
import copy
from collections.abc import AsyncGenerator, Mapping
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_compact_inventory as profile_compact_inventory
from process import provider_directory_profile_initial as profile_initial
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence as ProviderDirectoryArtifactBuildFence,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryPreparedArtifactStage as ProviderDirectoryPreparedArtifactStage,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryPreparedProfileDelta as ProviderDirectoryPreparedProfileDelta,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBatchPlan as _ProviderDirectoryProfileBatchPlan,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuild as _ProviderDirectoryProfileBuild,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuildCheckpointState as _ProviderDirectoryProfileBuildCheckpointState,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileServingState as _ProviderDirectoryProfileServingState,
)
from process.provider_directory_profile_selection import ProviderDirectoryProfileExecution

__all__ = (
    "_ProviderDirectoryProfilePublishResult",
    "_assert_profile_build_capacity_admitted",
    "_attach_profile_capacity_metrics",
    "_attach_profile_delta_metrics",
    "_build_provider_directory_profile_stages",
    "_finalize_provider_directory_profile_stages",
    "_has_provider_directory_profile_artifacts",
    "_mark_profile_build_failure_drained",
    "_populate_claimed_provider_directory_profile_stages",
    "_prepare_profile_delta_stage",
    "_prepare_profile_full_swap_stages",
    "_prepare_provider_directory_profile_stages",
    "_prepared_profile_delta_relation_values",
    "_prepared_profile_delta_selection_values",
    "_prepared_profile_delta_source_values",
    "_profile_delta_metric_refs",
    "_profile_delta_preparation_context",
    "_provider_directory_profile_build_guards",
    "_provider_directory_profile_metrics",
    "_publish_provider_directory_profile_target",
    "publish_provider_directory_profile",
)


async def _profile_delta_preparation_context(
    build: _ProviderDirectoryProfileBuild,
) -> tuple[
    Mapping[str, Any],
    _ProviderDirectoryProfileServingState,
    ProviderDirectoryProfileExecution,
]:
    """Return exact checkpoint, serving, and selection identities."""
    if build.affected_npi_stage is None:
        raise RuntimeError("provider_directory_profile_affected_stage_missing")
    await monolith_attr("_assert_provider_directory_logged_relation")(
        build.schema,
        build.affected_npi_stage,
    )
    checkpoint_row = await monolith_override("db", db).first(
        f"SELECT * FROM {monolith_attr('_provider_directory_profile_checkpoint_ref')(build.schema)} WHERE build_id = :build_id;",
        build_id=monolith_attr("_provider_directory_profile_build_id")(build),
    )
    if checkpoint_row is None:
        raise RuntimeError("provider_directory_profile_ready_checkpoint_missing")
    serving_state = build.serving_state
    execution = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get()
    if (
        serving_state is None
        or execution is None
        or build.selection_proof_id != execution.attestation.proof_id
        or build.authority_revision != execution.attestation.authority_revision
        or build.current_source_vector_hash is None
        or build.desired_source_vector_hash is None
        or build.capacity_geometry_status != "verified"
        or build.capacity_geometry_hash is None
        or build.capacity_geometry_json is None
    ):
        raise RuntimeError("provider_directory_profile_delta_identity_missing")
    return (
        monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row),
        serving_state,
        execution,
    )


def _prepared_profile_delta_relation_values(
    build: _ProviderDirectoryProfileBuild,
    checkpoint: Mapping[str, Any],
    serving: _ProviderDirectoryProfileServingState,
) -> dict[str, Any]:
    """Return scratch names and serving target coordinates for a delta."""
    return {
        "schema": build.schema,
        "build_id": monolith_attr("_provider_directory_profile_build_id")(build),
        "resume_lineage_hash": build.resume_lineage_hash,
        "owner_run_id": build.owner_run_id,
        "evidence_stage": build.evidence_stage,
        "profile_stage": build.profile_stage,
        "affected_npi_stage": build.affected_npi_stage,
        "targets": monolith_override("copy", copy).deepcopy(serving.targets),
    }


def _prepared_profile_delta_selection_values(
    build: _ProviderDirectoryProfileBuild,
    serving: _ProviderDirectoryProfileServingState,
    execution: ProviderDirectoryProfileExecution,
) -> dict[str, Any]:
    """Return selection, generation, and executable-plan identities."""
    return {
        "from_generation_id": serving.generation_id,
        "generation_id": build.generation_id,
        "operation": execution.attestation.operation,
        "selection_proof_id": build.selection_proof_id,
        "control_generation": execution.generation,
        "authority_revision": build.authority_revision,
        "profile_schema_version": monolith_override("profile_artifact", profile_artifact).PROFILE_SCHEMA_VERSION,
        "profile_strategy_version": (
            monolith_override("profile_artifact", profile_artifact).PROFILE_BUILD_STRATEGY_VERSION
        ),
        "executable_plan_hash": (build.batch_plan.fingerprint if build.batch_plan is not None else ""),
    }


def _prepared_profile_delta_source_values(
    build: _ProviderDirectoryProfileBuild,
    serving: _ProviderDirectoryProfileServingState,
) -> dict[str, Any]:
    """Return source vectors, counts, geometry, and resume coordinates."""
    return {
        "from_source_vector_hash": build.current_source_vector_hash,
        "to_source_vector_hash": build.desired_source_vector_hash,
        "to_source_vector": build.desired_source_vector,
        "from_source_context_vector_hash": (build.current_source_context_vector_hash),
        "to_source_context_vector_hash": (build.desired_source_context_vector_hash),
        "to_source_context_vector": build.desired_source_context_vector,
        "refresh_source_ids": build.source_ids,
        "removed_source_ids": build.removed_source_ids,
        "expected_evidence_rows": serving.evidence_rows,
        "expected_profile_rows": serving.profile_rows,
        "profile_as_of": build.profile_as_of,
        "from_profile_as_of": serving.profile_as_of,
        "from_capacity_geometry_status": serving.capacity_geometry_status,
        "from_capacity_geometry_hash": serving.capacity_geometry_hash,
        "from_capacity_geometry_json": serving.capacity_geometry_json,
        "capacity_geometry_status": build.capacity_geometry_status,
        "capacity_geometry_hash": build.capacity_geometry_hash,
        "capacity_geometry_json": build.capacity_geometry_json,
        "resume_checkpoint": (
            build.schema,
            monolith_attr("_provider_directory_profile_build_id")(build),
        ),
    }


async def _prepare_profile_delta_stage(
    build: _ProviderDirectoryProfileBuild,
) -> ProviderDirectoryPreparedProfileDelta:
    """Prepare one exact source-delta descriptor."""
    checkpoint, serving, execution = await monolith_override(
        "_profile_delta_preparation_context", _profile_delta_preparation_context
    )(build)
    return monolith_override("ProviderDirectoryPreparedProfileDelta", ProviderDirectoryPreparedProfileDelta)(
        **monolith_override("_prepared_profile_delta_relation_values", _prepared_profile_delta_relation_values)(
            build,
            checkpoint,
            serving,
        ),
        **monolith_override("_prepared_profile_delta_selection_values", _prepared_profile_delta_selection_values)(
            build,
            serving,
            execution,
        ),
        **monolith_override("_prepared_profile_delta_source_values", _prepared_profile_delta_source_values)(
            build, serving
        ),
    )


def _prepare_profile_full_swap_stages(
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
) -> tuple[
    ProviderDirectoryPreparedArtifactStage,
    ProviderDirectoryPreparedArtifactStage,
]:
    """Prepare evidence and profile stages for one full relation swap."""
    return (
        monolith_override("ProviderDirectoryPreparedArtifactStage", ProviderDirectoryPreparedArtifactStage)(
            schema=build.schema,
            stage_table=build.evidence_stage,
            target_relation=monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
            rename_stage_indexes=(monolith_attr("_rename_provider_directory_profile_evidence_indexes")),
            build_fence=evidence_build_fence,
            retain_on_failed_bundle=True,
            profile_initial_build=build
            if monolith_override("profile_initial", profile_initial).requested(monolith_module())
            else None,
            resume_checkpoint=(
                build.schema,
                monolith_attr("_provider_directory_profile_build_id")(build),
            ),
        ),
        monolith_override("ProviderDirectoryPreparedArtifactStage", ProviderDirectoryPreparedArtifactStage)(
            schema=build.schema,
            stage_table=build.profile_stage,
            target_relation=monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
            rename_stage_indexes=(monolith_attr("_rename_provider_directory_profile_table_indexes")),
            build_fence=profile_build_fence,
            retain_on_failed_bundle=True,
            profile_initial_build=build
            if monolith_override("profile_initial", profile_initial).requested(monolith_module())
            else None,
            resume_checkpoint=(
                build.schema,
                monolith_attr("_provider_directory_profile_build_id")(build),
            ),
        ),
    )


async def _prepare_provider_directory_profile_stages(
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
) -> (
    tuple[
        ProviderDirectoryPreparedArtifactStage,
        ProviderDirectoryPreparedArtifactStage,
    ]
    | ProviderDirectoryPreparedProfileDelta
):
    """Prepare either a full-swap pair or an exact source delta."""
    await monolith_attr("_assert_provider_directory_profile_checkpoint_ready")(
        build,
        evidence_build_fence,
        profile_build_fence,
    )
    await monolith_attr("_assert_provider_directory_logged_relation")(
        build.schema,
        build.evidence_stage,
    )
    await monolith_attr("_assert_provider_directory_logged_relation")(
        build.schema,
        build.profile_stage,
    )
    if build.materialization_mode == "source_delta":
        return await monolith_override("_prepare_profile_delta_stage", _prepare_profile_delta_stage)(build)
    return monolith_override("_prepare_profile_full_swap_stages", _prepare_profile_full_swap_stages)(
        build,
        evidence_build_fence,
        profile_build_fence,
    )


def _profile_delta_metric_refs(
    build: _ProviderDirectoryProfileBuild,
) -> tuple[str, str, str]:
    """Return serving evidence, profile, and affected-NPI relations."""
    if build.affected_npi_stage is None:
        raise RuntimeError("provider_directory_profile_delta_identity_missing")
    return (
        monolith_attr("_provider_directory_profile_build_ref")(
            build,
            monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
        ),
        monolith_attr("_provider_directory_profile_build_ref")(
            build,
            monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
        ),
        monolith_attr("_provider_directory_profile_build_ref")(
            build,
            build.affected_npi_stage,
        ),
    )


async def _attach_profile_delta_metrics(
    build: _ProviderDirectoryProfileBuild,
    metrics: dict[str, Any],
) -> None:
    """Replace staged counts with the exact projected source-delta totals."""
    serving_state = build.serving_state
    if serving_state is None or build.affected_npi_stage is None:
        raise RuntimeError("provider_directory_profile_delta_identity_missing")
    changed_source_ids = sorted(set(build.source_ids) | set(build.removed_source_ids))
    evidence_target_ref, profile_target_ref, affected_ref = monolith_override(
        "_profile_delta_metric_refs", _profile_delta_metric_refs
    )(build)
    evidence_deleted = int(
        await monolith_override("db", db).scalar(
            f"SELECT count(*) FROM {evidence_target_ref} "
            "WHERE source_id = ANY(CAST(:changed_source_ids AS varchar[]));",
            changed_source_ids=changed_source_ids,
        )
        or 0
    )
    profile_deleted = int(
        await monolith_override("db", db).scalar(
            f"SELECT count(*) FROM {profile_target_ref} AS profile "
            f"JOIN {affected_ref} AS affected ON affected.npi = profile.npi;"
        )
        or 0
    )
    evidence_inserted = int(metrics["evidence_rows"])
    profile_inserted = int(metrics["profile_rows"])
    metrics.update(
        {
            "evidence_inserted": evidence_inserted,
            "evidence_deleted": evidence_deleted,
            "profile_inserted": profile_inserted,
            "profile_deleted": profile_deleted,
            "affected_npi_rows": int(
                await monolith_override("db", db).scalar(f"SELECT count(*) FROM {affected_ref};") or 0
            ),
            "evidence_rows": (serving_state.evidence_rows - evidence_deleted + evidence_inserted),
            "profile_rows": (serving_state.profile_rows - profile_deleted + profile_inserted),
        }
    )
    metrics["selected_evidence_rows"] = metrics["evidence_rows"]


def _attach_profile_capacity_metrics(
    build: _ProviderDirectoryProfileBuild,
    metrics: dict[str, Any],
) -> None:
    """Attach only capacity geometry bound to this exact build."""
    if build.capacity_geometry_status == "verified":
        admission = monolith_attr("_provider_directory_profile_capacity_admission")()
        if admission is None or build.capacity_geometry_hash != monolith_override(
            "profile_capacity", profile_capacity
        ).capacity_geometry_hash(admission.geometry):
            raise RuntimeError("provider_directory_profile_capacity_metrics_unbound")
        geometry = monolith_override("profile_capacity", profile_capacity).revalidate_capacity_geometry(
            admission.geometry
        )
        metrics["capacity"] = monolith_attr("_provider_directory_profile_capacity_metric_map")(
            geometry,
            admission.lease,
        )


async def _provider_directory_profile_metrics(
    build: _ProviderDirectoryProfileBuild,
    *,
    should_rebuild_all_profiles: bool,
) -> dict[str, Any]:
    """Return publication metrics bound to the completed profile stages."""
    metrics = await monolith_attr("_provider_directory_profile_stage_metrics")(
        build.schema,
        build.evidence_stage,
        build.profile_stage,
        list(build.source_ids),
    )
    if build.materialization_mode == "source_delta":
        await monolith_override("_attach_profile_delta_metrics", _attach_profile_delta_metrics)(build, metrics)
    metrics.update(
        {
            "generation_id": build.generation_id,
            "profile_as_of": build.profile_as_of,
            "dataset_ids": sorted(set(build.dataset_ids)),
            "incremental": not should_rebuild_all_profiles,
        }
    )
    monolith_override("_attach_profile_capacity_metrics", _attach_profile_capacity_metrics)(build, metrics)
    return metrics


async def _finalize_provider_directory_profile_stages(
    metrics: dict[str, Any],
    stages: (
        tuple[
            ProviderDirectoryPreparedArtifactStage,
            ProviderDirectoryPreparedArtifactStage,
        ]
        | ProviderDirectoryPreparedProfileDelta
    ),
    *,
    defer_cutover: bool,
) -> (
    dict[str, Any]
    | tuple[
        dict[str, Any],
        tuple[
            ProviderDirectoryPreparedArtifactStage,
            ProviderDirectoryPreparedArtifactStage,
        ]
        | ProviderDirectoryPreparedProfileDelta,
    ]
):
    if defer_cutover:
        return metrics, stages
    is_delta = isinstance(
        stages,
        monolith_override("ProviderDirectoryPreparedProfileDelta", ProviderDirectoryPreparedProfileDelta),
    )
    if is_delta:
        await monolith_attr("_retry_provider_directory_artifact_bundle_promotion")(
            (),
            profile_delta=stages,
        )
        await monolith_attr("_refresh_provider_directory_profile_delta_metrics")(
            metrics,
            stages,
        )
        return metrics
    await monolith_attr("_retry_provider_directory_artifact_bundle_promotion")(stages)
    if monolith_override("profile_initial", profile_initial).build_from_stages(monolith_module(), stages) is not None:
        return metrics
    try:
        checkpoints = {stage.resume_checkpoint for stage in stages if stage.resume_checkpoint is not None}
        for schema, build_id in sorted(checkpoints):
            await monolith_attr("_delete_provider_directory_profile_build_checkpoint")(
                schema,
                build_id,
            )
    finally:
        for stage in reversed(stages):
            await monolith_attr("_remove_provider_directory_artifact_stage")(stage)
    # Promotion failures leave stages intact for retry. After promotion,
    # cleanup still runs when checkpoint retirement raises.
    # Returned metrics therefore describe a completed cutover.
    return metrics


async def _has_provider_directory_profile_artifacts(schema: str) -> bool:
    has_evidence_target = await monolith_attr("_is_table_present")(
        schema,
        monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
    )
    has_profile_target = await monolith_attr("_is_table_present")(
        schema,
        monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
    )
    if has_evidence_target != has_profile_target:
        raise RuntimeError("provider_directory_profile_artifact_pair_incomplete")
    if not has_evidence_target:
        return False
    has_evidence_rows = bool(
        await monolith_override("db", db).scalar(
            f"SELECT EXISTS (SELECT 1 FROM {monolith_attr('_unscoped_qt')(schema, monolith_override('profile_artifact', profile_artifact).PROFILE_EVIDENCE_TABLE)} LIMIT 1);"
        )
    )
    has_profile_rows = bool(
        await monolith_override("db", db).scalar(
            f"SELECT EXISTS (SELECT 1 FROM {monolith_attr('_unscoped_qt')(schema, monolith_override('profile_artifact', profile_artifact).PROFILE_TABLE)} LIMIT 1);"
        )
    )
    if not has_evidence_rows and not has_profile_rows:
        serving_state = await monolith_attr("_provider_directory_profile_serving_state")(schema)
        if serving_state is None:
            return False
        if (
            (serving_state.status, serving_state.operation) in {("published", "publish"), ("purged", "purge")}
            and serving_state.evidence_rows == 0
            and serving_state.profile_rows == 0
            and serving_state.targets == monolith_attr("_provider_directory_profile_target_coordinates")(schema)
        ):
            return True
        raise RuntimeError("provider_directory_profile_empty_serving_generation_invalid")
    if has_evidence_rows != has_profile_rows:
        raise RuntimeError("provider_directory_profile_artifact_pair_empty_incomplete")
    return has_evidence_rows


async def _populate_claimed_provider_directory_profile_stages(
    build: _ProviderDirectoryProfileBuild,
    checkpoint_state: _ProviderDirectoryProfileBuildCheckpointState,
    has_existing_artifacts: bool,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
    batch_plan: _ProviderDirectoryProfileBatchPlan,
) -> tuple[dict[str, Any], tuple[ProviderDirectoryPreparedArtifactStage, ProviderDirectoryPreparedArtifactStage]]:
    """Populate and prepare both stages from one claimed checkpoint."""
    complete_class = monolith_attr("_complete_profile_capacity_relation_class")
    if (
        checkpoint_state.evidence_next_batch < checkpoint_state.evidence_total_batches
        or checkpoint_state.state == "building_evidence"
    ):
        await monolith_attr("_populate_provider_directory_profile_evidence_stage")(
            build,
            has_evidence_target=has_existing_artifacts,
            bounded=True,
            start_batch=checkpoint_state.evidence_next_batch,
            checkpointed=True,
            batch_plan=batch_plan,
        )
    await complete_class("evidence_stage")
    if build.materialization_mode == "source_delta":
        if build.affected_npi_stage is None:
            raise RuntimeError("provider_directory_profile_affected_stage_missing")
        await monolith_attr("_populate_provider_directory_profile_affected_npi_stage")(build)
    await complete_class("affected_npi_stage")
    await monolith_override("profile_compact_inventory", profile_compact_inventory).require_complete_inventory(
        monolith_module(), build, batch_plan
    )
    await monolith_attr("_populate_provider_directory_profile_compact_stage")(
        build,
        has_existing_artifacts=has_existing_artifacts,
        npi_batch_size=monolith_override("profile_artifact", profile_artifact).PROFILE_NPI_BATCH_SIZE,
        start_batch=checkpoint_state.profile_next_batch,
        checkpointed=True,
        batch_plan=batch_plan,
    )
    await complete_class("profile_stage")
    metrics = await monolith_override("_provider_directory_profile_metrics", _provider_directory_profile_metrics)(
        build, should_rebuild_all_profiles=not has_existing_artifacts
    )
    prepare_stages = monolith_override(
        "_prepare_provider_directory_profile_stages", _prepare_provider_directory_profile_stages
    )
    stages = await prepare_stages(build, evidence_build_fence, profile_build_fence)
    if build.materialization_mode != "source_delta":
        # Full publication swaps prepared heaps; it schedules no target row DML.
        await complete_class("evidence_target")
        await complete_class("profile_target")
    return metrics, stages


async def _mark_profile_build_failure_drained(
    build: _ProviderDirectoryProfileBuild,
    failure: BaseException,
) -> BaseException | None:
    """Drain the failure marker despite repeated task cancellation."""
    asyncio_mod = monolith_override("asyncio", asyncio)
    marker_task = asyncio_mod.create_task(monolith_attr("_mark_profile_build_checkpoint_failed")(build, failure))
    try:
        while not marker_task.done():
            try:
                await asyncio_mod.shield(marker_task)
            except asyncio_mod.CancelledError:
                continue
        marker_task.result()
    except BaseException as marker_error:
        return marker_error
    return None


async def _build_provider_directory_profile_stages(
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
    *,
    has_existing_artifacts: bool | None = None,
) -> tuple[
    dict[str, Any],
    tuple[
        ProviderDirectoryPreparedArtifactStage,
        ProviderDirectoryPreparedArtifactStage,
    ],
]:
    """Build the bounded profile evidence and compact stages."""
    if has_existing_artifacts is None:
        has_existing_artifacts = await monolith_override(
            "_has_provider_directory_profile_artifacts", _has_provider_directory_profile_artifacts
        )(build.schema)
    batch_plan = monolith_attr("_provider_directory_profile_build_plan")(
        build,
        has_existing_artifacts=has_existing_artifacts,
    )
    checkpoint_state = await monolith_attr("_claim_provider_directory_profile_build_checkpoint")(
        build,
        has_existing_artifacts=has_existing_artifacts,
        evidence_build_fence=evidence_build_fence,
        profile_build_fence=profile_build_fence,
        batch_plan=batch_plan,
    )
    try:
        return await monolith_override(
            "_populate_claimed_provider_directory_profile_stages", _populate_claimed_provider_directory_profile_stages
        )(
            build,
            checkpoint_state,
            has_existing_artifacts,
            evidence_build_fence,
            profile_build_fence,
            batch_plan,
        )
    except BaseException as exc:
        marker_error = await monolith_override(
            "_mark_profile_build_failure_drained", _mark_profile_build_failure_drained
        )(build, exc)
        if marker_error is not None and monolith_attr("_provider_directory_profile_capacity_admission")() is not None:
            raise BaseExceptionGroup(
                "provider_directory_profile_build_and_failure_marker_failed",
                [exc, marker_error],
            ) from exc
        raise


@contextlib.asynccontextmanager
async def _provider_directory_profile_build_guards(
    schema: str,
) -> AsyncGenerator[
    tuple[
        ProviderDirectoryArtifactBuildFence,
        ProviderDirectoryArtifactBuildFence,
    ]
]:
    """Hold the evidence and compact target guards as one scope."""
    async with monolith_override("contextlib", contextlib).AsyncExitStack() as build_guards:
        evidence_fence = await build_guards.enter_async_context(
            monolith_attr("_provider_directory_artifact_build_guard")(
                schema,
                monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
            )
        )
        profile_fence = await build_guards.enter_async_context(
            monolith_attr("_provider_directory_artifact_build_guard")(
                schema,
                monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
            )
        )
        yield evidence_fence, profile_fence


def _assert_profile_build_capacity_admitted(
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
) -> None:
    """Require and bind capacity admission before any scratch materialization."""
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if capacity_admission is None:
        raise RuntimeError("provider_directory_profile_capacity_admission_required")
    monolith_attr("_assert_provider_directory_profile_capacity_build")(
        capacity_admission,
        build,
        evidence_build_fence,
        profile_build_fence,
    )


_ProviderDirectoryProfilePublishResult = (
    dict[str, Any]
    | tuple[
        dict[str, Any],
        tuple[
            ProviderDirectoryPreparedArtifactStage,
            ProviderDirectoryPreparedArtifactStage,
        ],
    ]
)


async def publish_provider_directory_profile(
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    defer_cutover: bool = False,
) -> _ProviderDirectoryProfilePublishResult:
    """Build source evidence and compact NPI profiles behind one atomic cutover."""
    schema = db_schema or monolith_attr("_schema")()
    dataset_fence = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE").get()
    if dataset_fence is None:
        return {"skipped": True, "reason": "immutable_dataset_scope_required"}
    async with monolith_override("_provider_directory_profile_build_guards", _provider_directory_profile_build_guards)(
        schema
    ) as (
        evidence_build_fence,
        profile_build_fence,
    ):
        has_existing_artifacts = await monolith_override(
            "_has_provider_directory_profile_artifacts", _has_provider_directory_profile_artifacts
        )(schema)
        if has_existing_artifacts and monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get() is None:
            raise RuntimeError("provider_directory_profile_delta_attestation_required")
        build = await monolith_attr("_resolve_provider_directory_profile_build")(
            schema,
            run_id,
            dataset_fence,
            evidence_build_fence,
            profile_build_fence,
            has_existing_artifacts=has_existing_artifacts,
        )
        monolith_override("_assert_profile_build_capacity_admitted", _assert_profile_build_capacity_admitted)(
            build,
            evidence_build_fence,
            profile_build_fence,
        )
        await monolith_attr("_reap_stale_provider_directory_profile_builds")(
            schema,
            current_build_id=monolith_attr("_provider_directory_profile_build_id")(build),
        )
        metrics, stages = await monolith_override(
            "_build_provider_directory_profile_stages", _build_provider_directory_profile_stages
        )(
            build,
            evidence_build_fence,
            profile_build_fence,
            has_existing_artifacts=has_existing_artifacts
            and not monolith_override("profile_initial", profile_initial).requested(monolith_module()),
        )
        return await monolith_override(
            "_finalize_provider_directory_profile_stages", _finalize_provider_directory_profile_stages
        )(
            metrics,
            stages,
            defer_cutover=defer_cutover,
        )


async def _publish_provider_directory_profile_target(
    *,
    run_id: str | None,
    publish_artifacts_targets: set[str] | None,
    artifact_bundle: Any | None,
) -> tuple[dict[str, Any], str]:
    if not monolith_attr("is_provider_directory_publish_target_enabled")(
        publish_artifacts_targets,
        "profile",
    ):
        return (
            monolith_attr("_provider_directory_publish_target_skipped")(),
            "skipped Provider Directory doctor profile publish",
        )
    profile_options_by_name: dict[str, Any] = {"run_id": run_id}
    if artifact_bundle is not None:
        profile_options_by_name["defer_cutover"] = True
    profile_publish_result = await monolith_override(
        "publish_provider_directory_profile", publish_provider_directory_profile
    )(
        **profile_options_by_name,
    )
    profile_metrics = monolith_attr("_collect_provider_directory_artifact_stage")(
        profile_publish_result,
        artifact_bundle,
    )
    return (
        profile_metrics,
        f"published Provider Directory doctor profiles; rows={profile_metrics.get('profile_rows', 0)}",
    )

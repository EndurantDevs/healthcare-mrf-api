# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile compact stage context and stage population."""

from __future__ import annotations

import time
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process.importers.provider_directory.compat import monolith_attr, monolith_logger, monolith_override
from process.importers.provider_directory.projection.compact_batch import (
    _preflight_profile_compact_window_capacity,
    _run_profile_compact_window,
)
from process.importers.provider_directory.projection.evidence_batch import (
    _provider_directory_profile_frozen_wave_end,
    _provider_directory_profile_window_end,
)
from process.importers.provider_directory.publication import _ProfileCompactStageContext as _ProfileCompactStageContext
from process.importers.provider_directory.publication import _ProfileCompactStageRefs as _ProfileCompactStageRefs
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBatchPlan as _ProviderDirectoryProfileBatchPlan,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuild as _ProviderDirectoryProfileBuild,
)

__all__ = (
    "_populate_provider_directory_profile_compact_stage",
    "_profile_compact_sql_args",
    "_profile_compact_stage_context",
    "_profile_compact_stage_refs",
)


def _profile_compact_stage_refs(
    build: _ProviderDirectoryProfileBuild,
) -> _ProfileCompactStageRefs:
    """Resolve exact target, scratch, and affected-NPI references."""
    evidence_stage_ref = monolith_attr("_provider_directory_profile_build_ref")(build, build.evidence_stage)
    profile_stage_ref = monolith_attr("_provider_directory_profile_build_ref")(
        build,
        build.profile_stage,
    )
    evidence_target_ref = monolith_attr("_provider_directory_profile_build_ref")(
        build,
        monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
    )
    is_source_delta = build.materialization_mode == "source_delta"
    if is_source_delta and build.affected_npi_stage is None:
        raise RuntimeError("provider_directory_profile_affected_stage_missing")
    affected_npi_ref = (
        monolith_attr("_provider_directory_profile_build_ref")(
            build,
            build.affected_npi_stage,
        )
        if build.affected_npi_stage is not None
        else None
    )
    return monolith_override("_ProfileCompactStageRefs", _ProfileCompactStageRefs)(
        evidence_stage_ref=evidence_stage_ref,
        profile_stage_ref=profile_stage_ref,
        evidence_target_ref=evidence_target_ref,
        affected_npi_ref=affected_npi_ref,
        is_source_delta=is_source_delta,
    )


def _profile_compact_sql_args(
    refs: _ProfileCompactStageRefs,
    *,
    has_existing_artifacts: bool,
    should_rebuild_all_profiles: bool,
) -> dict[str, Any]:
    """Return exact delta or full-swap compact SQL references."""
    if refs.is_source_delta:
        return {
            "current_evidence_ref": refs.evidence_target_ref,
            "delta_evidence_ref": refs.evidence_stage_ref,
            "affected_npi_ref": refs.affected_npi_ref,
            "target_ref": refs.profile_stage_ref,
        }
    return {
        "evidence_ref": refs.evidence_stage_ref,
        "target_ref": refs.profile_stage_ref,
        "old_evidence_ref": (refs.evidence_target_ref if has_existing_artifacts else None),
        "rebuild_all": should_rebuild_all_profiles,
    }


def _profile_compact_stage_context(
    build: _ProviderDirectoryProfileBuild,
    *,
    has_existing_artifacts: bool,
) -> _ProfileCompactStageContext:
    """Resolve immutable SQL references and parameters for compacting."""
    refs = monolith_override("_profile_compact_stage_refs", _profile_compact_stage_refs)(build)
    should_rebuild_all_profiles = not has_existing_artifacts and not refs.is_source_delta
    should_copy_unaffected_profiles = not refs.is_source_delta and monolith_attr("_is_profile_copy_batch_required")(
        source_ids=build.source_ids,
        retained_source_ids=build.retained_source_ids,
        has_existing_artifacts=has_existing_artifacts,
    )
    return monolith_override("_ProfileCompactStageContext", _ProfileCompactStageContext)(
        evidence_stage_ref=refs.evidence_stage_ref,
        profile_stage_ref=refs.profile_stage_ref,
        evidence_target_ref=refs.evidence_target_ref,
        affected_npi_ref=refs.affected_npi_ref,
        is_source_delta=refs.is_source_delta,
        should_copy_unaffected_profiles=should_copy_unaffected_profiles,
        copy_profiles_sql=monolith_override("profile_artifact", profile_artifact).copy_unaffected_profiles_sql(
            profile_source_ref=monolith_attr("_provider_directory_profile_build_ref")(
                build,
                monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
            ),
            evidence_source_ref=refs.evidence_target_ref,
            evidence_stage_ref=refs.evidence_stage_ref,
            profile_stage_ref=refs.profile_stage_ref,
        ),
        profile_sql_args_by_name=monolith_override("_profile_compact_sql_args", _profile_compact_sql_args)(
            refs,
            has_existing_artifacts=has_existing_artifacts,
            should_rebuild_all_profiles=should_rebuild_all_profiles,
        ),
        profile_insert_sql=(
            monolith_override("profile_artifact", profile_artifact).profile_delta_insert_sql
            if refs.is_source_delta
            else monolith_override("profile_artifact", profile_artifact).profile_insert_sql
        ),
        profile_count_sql=(
            monolith_override("profile_artifact", profile_artifact).profile_delta_count_sql
            if refs.is_source_delta
            else monolith_override("profile_artifact", profile_artifact).profile_count_sql
        ),
        profile_params_by_name={
            "source_ids": list(build.source_ids),
            "retained_source_ids": list(build.retained_source_ids),
            "refresh_and_removed_source_ids": sorted(set(build.source_ids) | set(build.removed_source_ids)),
            "profile_as_of": build.profile_as_of,
            "generation_id": build.generation_id,
        },
    )


async def _populate_unbounded_compact_stage(
    build: _ProviderDirectoryProfileBuild,
    context: _ProfileCompactStageContext,
) -> None:
    if monolith_attr("_provider_directory_profile_capacity_admission")() is not None:
        raise RuntimeError("provider_directory_profile_capacity_unbounded_compact")
    active_db = monolith_override("db", db)
    if context.should_copy_unaffected_profiles:
        await active_db.status(
            context.copy_profiles_sql,
            source_ids=list(build.source_ids),
            retained_source_ids=list(build.retained_source_ids),
            profile_as_of=build.profile_as_of,
        )
    await active_db.status(
        context.profile_insert_sql(**context.profile_sql_args_by_name),
        **context.profile_params_by_name,
    )


async def _initialize_bounded_compact_plan(
    build: _ProviderDirectoryProfileBuild,
    *,
    has_existing_artifacts: bool,
    npi_batch_size: int,
    start_batch: int,
    checkpointed: bool,
    batch_plan: _ProviderDirectoryProfileBatchPlan | None,
) -> tuple[tuple[Any, ...], tuple[Any, ...], int]:
    batches = (
        batch_plan.compact_batches
        if batch_plan is not None
        else monolith_attr("_provider_directory_profile_compact_batches")(
            source_ids=build.source_ids,
            retained_source_ids=build.retained_source_ids,
            dataset_ids=build.dataset_ids,
            has_existing_artifacts=has_existing_artifacts,
            npi_batch_size=npi_batch_size,
        )
    )
    if start_batch < 0 or start_batch > len(batches):
        raise RuntimeError("provider_directory_profile_compact_checkpoint_invalid")
    if checkpointed:
        await monolith_attr("_mark_provider_directory_profile_batch_progress")(
            build,
            phase="profile",
            completed_batches=start_batch,
            total_batches=len(batches),
            resumed_from_batch=start_batch,
        )
    frozen_waves = batch_plan.compact_waves if batch_plan is not None else ()
    fallback_window_size = 1 if frozen_waves else monolith_attr("_provider_directory_profile_compact_window_size")()
    return batches, frozen_waves, fallback_window_size


def _start_compact_batch_window(
    batches: tuple[Any, ...],
    frozen_waves: tuple[Any, ...],
    fallback_window_size: int,
    batch_number: int,
) -> tuple[int, list[tuple[int, Any]], dict[int, float]]:
    window_end = (
        monolith_override("_provider_directory_profile_frozen_wave_end", _provider_directory_profile_frozen_wave_end)(
            frozen_waves, start_batch=batch_number, total_batches=len(batches)
        )
        if frozen_waves
        else monolith_override("_provider_directory_profile_window_end", _provider_directory_profile_window_end)(
            batches, batch_number, fallback_window_size
        )
    )
    window_coordinates = list(enumerate(batches[batch_number:window_end], batch_number))
    clock = monolith_override("time", time)
    started_at_by_batch = {window_batch_number: clock.monotonic() for window_batch_number, _batch in window_coordinates}
    logger = monolith_logger()
    for window_batch_number, batch in window_coordinates:
        logger.info(
            "Starting Provider Directory Profile compact batch %d/%d kind=%s npi_start=%s npi_end=%s",
            window_batch_number + 1,
            len(batches),
            batch.kind,
            (batch.npi_start if batch.npi_start is not None else "-"),
            (batch.npi_end if batch.npi_end is not None else "-"),
        )
    return window_end, window_coordinates, started_at_by_batch


async def _finish_compact_batch_window(
    build: _ProviderDirectoryProfileBuild,
    context: _ProfileCompactStageContext,
    batches: tuple[Any, ...],
    window_coordinates: list[tuple[int, Any]],
    affected_rows_by_batch: list[int],
    started_at_by_batch: dict[int, float],
    checkpointed: bool,
    start_batch: int,
) -> None:
    clock = monolith_override("time", time)
    logger = monolith_logger()
    for (window_batch_number, batch), affected_rows in zip(window_coordinates, affected_rows_by_batch, strict=True):
        if checkpointed:
            await monolith_attr("_advance_provider_directory_profile_build_checkpoint")(
                build,
                phase="profile",
                expected_batch=window_batch_number,
                total_batches=len(batches),
            )
            await monolith_attr("_mark_provider_directory_profile_batch_progress")(
                build,
                phase="profile",
                completed_batches=window_batch_number + 1,
                total_batches=len(batches),
                resumed_from_batch=start_batch,
                batch=batch,
            )
        logger.info(
            "Completed Provider Directory Profile compact batch %d/%d rows=%d elapsed_seconds=%.3f",
            window_batch_number + 1,
            len(batches),
            affected_rows,
            clock.monotonic() - started_at_by_batch[window_batch_number],
        )
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if capacity_admission is not None:
        profile_rows = int(
            await monolith_override("db", db).scalar(f"SELECT count(*) FROM {context.profile_stage_ref};") or 0
        )
        await monolith_attr("_assert_provider_directory_profile_capacity_scratch")(
            "profile_stage",
            (context.profile_stage_ref,),
            observed_rows=profile_rows,
            maximum_rows=capacity_admission.geometry.max_profile_rows,
        )


async def _finalize_compact_stage_capacity(
    build: _ProviderDirectoryProfileBuild,
    profile_stage_ref: str,
    *,
    checkpointed: bool,
) -> None:
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if capacity_admission is not None:
        await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
            capacity_admission,
            control_operation_counts={"profile_stage_analyze": 1},
        )
    await monolith_attr("_provider_directory_profile_capacity_status")(f"ANALYZE {profile_stage_ref};")
    if capacity_admission is not None:
        profile_rows = int(await monolith_override("db", db).scalar(f"SELECT count(*) FROM {profile_stage_ref};") or 0)
        await monolith_attr("_assert_provider_directory_profile_capacity_scratch")(
            "profile_stage",
            (profile_stage_ref,),
            observed_rows=profile_rows,
            maximum_rows=capacity_admission.geometry.max_profile_rows,
        )
    if checkpointed:
        await monolith_attr("_mark_profile_build_checkpoint_state")(build, "ready")


async def _preflight_profile_compact_window(
    build: _ProviderDirectoryProfileBuild,
    context: _ProfileCompactStageContext,
    window_coordinates: list[tuple[int, Any]],
) -> Any:
    preflight_fn = monolith_override(
        "_preflight_profile_compact_window_capacity", _preflight_profile_compact_window_capacity
    )
    return await preflight_fn(
        build,
        window_coordinates,
        profile_count_sql=context.profile_count_sql,
        profile_sql_args_by_name=context.profile_sql_args_by_name,
        profile_params_by_name=context.profile_params_by_name,
    )


async def _populate_provider_directory_profile_compact_stage(
    build: _ProviderDirectoryProfileBuild,
    *,
    has_existing_artifacts: bool,
    npi_batch_size: int | None = None,
    start_batch: int = 0,
    checkpointed: bool = False,
    batch_plan: _ProviderDirectoryProfileBatchPlan | None = None,
) -> None:
    """Populate compact profiles while preserving unaffected NPIs."""
    if npi_batch_size is not None and npi_batch_size < 1:
        raise ValueError("profile NPI batch size must be positive")
    context = monolith_override("_profile_compact_stage_context", _profile_compact_stage_context)(
        build, has_existing_artifacts=has_existing_artifacts
    )
    if npi_batch_size is None:
        await _populate_unbounded_compact_stage(build, context)
    else:
        batches, frozen_waves, fallback_window_size = await _initialize_bounded_compact_plan(
            build,
            has_existing_artifacts=has_existing_artifacts,
            npi_batch_size=npi_batch_size,
            start_batch=start_batch,
            checkpointed=checkpointed,
            batch_plan=batch_plan,
        )
        mutation_window = monolith_attr("_profile_capacity_mutation_window")
        _observe_profile_capacity_wave = monolith_attr("_observe_profile_capacity_wave")
        run_window = monolith_override("_run_profile_compact_window", _run_profile_compact_window)
        batch_number = start_batch
        while batch_number < len(batches):
            window_end, window_coordinates, started_at_by_batch = _start_compact_batch_window(
                batches, frozen_waves, fallback_window_size, batch_number
            )
            async with mutation_window("profile_stage", (context.profile_stage_ref,)):
                projection_by_batch = await _preflight_profile_compact_window(build, context, window_coordinates)
                wave_coords = {"batch_start": batch_number, "batch_end": window_end}
                async with _observe_profile_capacity_wave(
                    "compact", {"profile_stage": context.profile_stage_ref}, coordinate_by_field=wave_coords
                ):
                    affected_rows_by_batch = await run_window(build, window_coordinates, context, projection_by_batch)
            await _finish_compact_batch_window(
                build,
                context,
                batches,
                window_coordinates,
                affected_rows_by_batch,
                started_at_by_batch,
                checkpointed,
                start_batch,
            )
            batch_number = window_end
    await _finalize_compact_stage_capacity(build, context.profile_stage_ref, checkpointed=checkpointed)

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ProviderDirectoryArtifactBundle, cutover orchestration, retry handling, and bundle swaps."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_artifact_custody as profile_artifact_custody
from process import provider_directory_profile_initial as profile_initial
from process import provider_directory_serving_recovery as serving_recovery
from process.importers.provider_directory.artifacts.artifact_locks import (
    _acquire_provider_directory_artifact_cutover_lock,
    _acquire_provider_directory_artifact_target_lock,
    _assert_provider_directory_artifact_build_fence,
    _is_provider_directory_artifact_cutover_retryable,
    _provider_directory_artifact_transaction_timeout_seconds,
    _provider_directory_relation_attribute,
    _tighten_provider_directory_artifact_cutover_timeout,
)
from process.importers.provider_directory.artifacts.fence_verification import _lock_artifact_cutover_fence
from process.importers.provider_directory.artifacts.profile_delta_commit import (
    _apply_provider_directory_profile_delta_rows,
    _finalize_provider_directory_profile_delta_scratch,
    _finish_provider_directory_profile_delta,
    _validate_profile_delta_total_wal,
)
from process.importers.provider_directory.artifacts.profile_delta_receipt import (
    _assert_provider_directory_profile_delta_identity,
    _is_provider_directory_profile_delta_committed,
    _resolve_provider_directory_profile_delta_replay,
)
from process.importers.provider_directory.artifacts.stage_promotion import (
    _capture_provider_directory_artifact_promotion_identities,
    _finish_provider_directory_prepared_stage,
    _install_provider_directory_prepared_stage,
    _is_provider_directory_artifact_promotion_committed,
    _is_provider_directory_dataset_cutover_committed,
    _match_provider_directory_artifact_promotion,
    _observe_provider_directory_artifact_promotion_revisions,
    _promote_provider_directory_artifact_datasets,
    _promote_provider_directory_artifact_stage_transaction,
    _provider_directory_artifact_promotion_readback,
    _provider_directory_prepared_stage_relations,
    _verify_active_profile_selection_at_cutover,
)
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.orchestration import _record_address_alias_artifact_generation
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
    ProviderDirectoryArtifactBuildFence,
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDatasetFence,
    ProviderDirectoryArtifactPromotionIdentity,
    ProviderDirectoryPreparedArtifactStage,
    ProviderDirectoryPreparedProfileDelta,
    _ProviderDirectoryProfileCapacityAdmission,
    _ProviderDirectoryProfileCutoverCapacityForecast,
)

__all__ = (
    "ProviderDirectoryArtifactBundle",
    "_apply_locked_provider_directory_artifact_bundle",
    "_apply_prepared_artifact_bundle_in_transaction",
    "_configure_provider_directory_artifact_promotion",
    "_cutover_provider_directory_artifact_stage",
    "_finish_provider_directory_artifact_delta_cutover",
    "_is_artifact_bundle_promotion_committed",
    "_is_initial_cutover_resolved",
    "_lock_provider_directory_artifact_bundle_targets",
    "_lock_provider_directory_artifact_live_tables",
    "_ordered_provider_directory_artifact_bundle",
    "_promote_provider_directory_artifact_bundle",
    "_promote_provider_directory_artifact_bundle_transaction",
    "_promote_provider_directory_artifact_stage",
    "_provider_directory_artifact_bundle_context",
    "_provider_directory_artifact_bundle_scope",
    "_remove_provider_directory_artifact_stage",
    "_reserve_provider_directory_artifact_cutover_budget",
    "_resolve_initial_cutover_cancellation",
    "_retry_provider_directory_artifact_bundle_promotion",
    "_retry_provider_directory_artifact_promotion",
    "_swap_profile_artifact_bundle",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


@dataclass
class ProviderDirectoryArtifactBundle:
    """Collect serving stages and promote or clean them as one unit."""

    stages: list[ProviderDirectoryPreparedArtifactStage] = field(default_factory=list)
    profile_delta: ProviderDirectoryPreparedProfileDelta | None = None
    archive_delta: Any = None
    promoted: bool = False

    def add(
        self,
        stage: ProviderDirectoryPreparedArtifactStage | None,
    ) -> None:
        """Register a prepared stage when its target is available."""
        if stage is not None:
            self.stages.append(stage)

    def add_profile_delta(
        self,
        profile_delta: ProviderDirectoryPreparedProfileDelta,
    ) -> None:
        """Register the single global Profile delta in this bundle."""
        if self.profile_delta is not None:
            raise RuntimeError("provider_directory_profile_delta_duplicate")
        self.profile_delta = profile_delta

    @property
    def relation_overrides(self) -> dict[str, str]:
        """Map serving relations to their prepared dependency stages."""
        overrides_by_target = {stage.target_relation: stage.stage_table for stage in self.stages}
        if self.archive_delta is not None:
            overrides_by_target.update(self.archive_delta.relation_overrides)
        return overrides_by_target

    @property
    def target_relations(self) -> set[str]:
        """Return logical serving relations completed by this bundle."""
        targets = {stage.target_relation for stage in self.stages}
        if self.profile_delta is not None:
            targets.update(
                {
                    monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
                    monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
                }
            )
        return targets

    async def promote(self) -> int:
        """Atomically promote every registered serving stage."""
        if self.archive_delta is not None:
            raise RuntimeError("cms_archive_common_publication_required")
        if self.stages or self.profile_delta is not None:
            if self.profile_delta is None:
                await _override(_retry_provider_directory_artifact_bundle_promotion)(tuple(self.stages))
            else:
                await _override(_retry_provider_directory_artifact_bundle_promotion)(
                    tuple(self.stages),
                    profile_delta=self.profile_delta,
                )
        return await self.mark_promoted()

    async def mark_promoted(self) -> int:
        """Consume preparation only after the owning publication has committed."""
        if monolith_override("db", db)._transaction_binding() is not None:
            raise RuntimeError("provider_directory_artifact_bundle_commit_pending")
        if self.archive_delta is not None and not self.archive_delta.committed:
            raise RuntimeError("cms_archive_commit_result_missing")
        self.promoted = True
        for schema, build_id in sorted(
            {
                checkpoint
                for stage in self.stages
                if (checkpoint := getattr(stage, "resume_checkpoint", None)) is not None
                and stage.profile_initial_build is None
            }
        ):
            await monolith_attr("_delete_provider_directory_profile_build_checkpoint")(
                schema,
                build_id,
            )
        overlay_stages = [
            stage
            for stage in self.stages
            if getattr(stage, "partition_swap_plan", None) is not None
            or getattr(stage, "retired_overlay_relation", None) is not None
            or stage.target_relation
            == monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
        ]
        if overlay_stages:
            from process import provider_directory_address_overlay_cutover as overlay_cutover

            await overlay_cutover.cleanup_bundle_swap_stages(monolith_module(), overlay_stages)
        return len(self.stages) + int(self.profile_delta is not None)

    async def cleanup(self) -> None:
        """Remove every stage name that was not consumed by promotion."""
        for stage in reversed(self.stages):
            if self.promoted and stage.profile_initial_build is not None:
                continue
            if self.promoted and getattr(stage, "partition_swap_plan", None) is not None:
                continue
            if stage.retain_on_failed_bundle and not self.promoted:
                continue
            await _override(_remove_provider_directory_artifact_stage)(stage)
        if self.archive_delta is not None:
            await self.archive_delta.cleanup(monolith_module())


@contextlib.asynccontextmanager
async def _provider_directory_artifact_bundle_scope() -> AsyncGenerator[ProviderDirectoryArtifactBundle]:
    """Clean every prepared stage after bundle promotion or failure."""
    bundle = _override(ProviderDirectoryArtifactBundle)()
    bundle_token = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_BUNDLE").set(bundle)
    try:
        yield bundle
    finally:
        try:
            await bundle.cleanup()
        finally:
            monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_BUNDLE").reset(bundle_token)


def _ordered_provider_directory_artifact_bundle(
    stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
) -> tuple[ProviderDirectoryPreparedArtifactStage, ...]:
    """Validate and deterministically order one serving artifact bundle."""
    ordered_stages = tuple(sorted(stages, key=lambda stage: stage.target_relation))
    schemas = {stage.schema for stage in ordered_stages}
    targets = [stage.target_relation for stage in ordered_stages]
    if len(schemas) > 1:
        raise ValueError("provider_directory_artifact_bundle_schema_mismatch")
    if len(targets) != len(set(targets)):
        raise ValueError("provider_directory_artifact_bundle_target_duplicate")
    return ordered_stages


def _provider_directory_artifact_bundle_context(
    ordered_stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
    profile_delta: ProviderDirectoryPreparedProfileDelta | None,
) -> tuple[str, tuple[str, ...], str, str]:
    """Validate a bundle and resolve its exact transaction coordinates."""
    schemas = {stage.schema for stage in ordered_stages}
    if profile_delta is not None:
        schemas.add(profile_delta.schema)
        ordinary_targets = {stage.target_relation for stage in ordered_stages}
        profile_targets = {
            monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
            monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
        }
        if ordinary_targets.intersection(profile_targets):
            raise ValueError("provider_directory_profile_delta_target_duplicate")
    if len(schemas) != 1:
        raise ValueError("provider_directory_artifact_bundle_schema_mismatch")
    if (
        profile_delta is not None
        and monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get() is not None
        and monolith_attr("_provider_directory_profile_capacity_admission")() is None
    ):
        raise RuntimeError("provider_directory_profile_capacity_admission_required")
    relation_names = tuple(
        sorted(
            {
                relation_name
                for stage in ordered_stages
                for relation_name in _override(_provider_directory_prepared_stage_relations)(stage)
            }
        )
    )
    if profile_delta is not None:
        return (
            next(iter(schemas)),
            relation_names,
            monolith_attr("PROVIDER_DIRECTORY_PROFILE_DELTA_PROMOTION_LOCK_TIMEOUT"),
            monolith_attr("PROVIDER_DIRECTORY_PROFILE_DELTA_PROMOTION_STATEMENT_TIMEOUT"),
        )
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    stmt_timeout = overlay_cutover.bundle_statement_timeout(
        ordered_stages, monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_STATEMENT_TIMEOUT")
    )
    return (
        next(iter(schemas)),
        relation_names,
        monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT"),
        stmt_timeout,
    )


async def _configure_provider_directory_artifact_promotion(
    lock_timeout: str,
    statement_timeout: str,
) -> _ProviderDirectoryProfileCapacityAdmission | None:
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if capacity_admission is None:
        await monolith_override("db", db).status(f"SET LOCAL lock_timeout = '{lock_timeout}';")
        await monolith_override("db", db).status(f"SET LOCAL statement_timeout = '{statement_timeout}';")
    else:
        await monolith_attr("_apply_provider_directory_profile_capacity_settings")(capacity_admission)
    return capacity_admission


async def _lock_provider_directory_artifact_bundle_targets(
    ordered_stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
    schema: str,
    profile_delta: ProviderDirectoryPreparedProfileDelta | None,
) -> None:
    if profile_delta is None:
        for stage in ordered_stages:
            await _override(_acquire_provider_directory_artifact_cutover_lock)(stage)
        return
    target_relations = {stage.target_relation for stage in ordered_stages}
    target_relations.update(
        {
            monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
            monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
        }
    )
    for target_relation in sorted(target_relations):
        await _override(_acquire_provider_directory_artifact_target_lock)(
            schema,
            target_relation,
        )


async def _reserve_provider_directory_artifact_cutover_budget(
    profile_delta: ProviderDirectoryPreparedProfileDelta | None,
    capacity_admission: _ProviderDirectoryProfileCapacityAdmission | None,
) -> ProviderDirectoryArtifactDatasetFence | None:
    active_fence = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE").get()
    if capacity_admission is None or (
        profile_delta is None and not monolith_override("profile_initial", profile_initial).requested(monolith_module())
    ):
        return active_fence
    if active_fence is None:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_cutover_fence_missing")
    cutover_row_lock_count = monolith_attr("_provider_directory_profile_cutover_row_lock_count")(active_fence)
    if cutover_row_lock_count * monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS") != (
        monolith_attr("_provider_directory_profile_control_operation_count")(
            capacity_admission,
            "cutover_row_lock",
        )
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_cutover_row_lock_count_changed"
        )
    await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
        capacity_admission,
        control_operation_counts={
            "cutover_row_lock": cutover_row_lock_count,
        },
    )
    return active_fence


async def _swap_profile_artifact_bundle(ordered_stages, initial_cutover):
    """Finish initial swaps under their window before ordinary stage swaps."""
    await monolith_override("profile_initial", profile_initial).begin_cutover(
        monolith_module(), initial_cutover, ordered_stages
    )
    async with monolith_override("profile_initial", profile_initial).swap_window(monolith_module(), initial_cutover):
        for stage in ordered_stages:
            if stage.profile_initial_build is not None:
                await _override(_install_provider_directory_prepared_stage)(stage)
        for stage in ordered_stages:
            if stage.profile_initial_build is not None:
                await _override(_finish_provider_directory_prepared_stage)(stage)
    for stage in ordered_stages:
        if stage.profile_initial_build is None:
            await _override(_install_provider_directory_prepared_stage)(stage)
    for stage in ordered_stages:
        if stage.profile_initial_build is None:
            await _override(_finish_provider_directory_prepared_stage)(stage)
            await _override(_record_address_alias_artifact_generation)(stage)
    return initial_cutover


async def _prepare_locked_bundle_cutover(
    ordered_stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
    schema: str,
    relation_names: tuple[str, ...],
    profile_delta: ProviderDirectoryPreparedProfileDelta | None,
    active_fence: ProviderDirectoryArtifactDatasetFence | None,
    cutover_timeout: asyncio.Timeout | None,
    publication: Any,
) -> tuple[Any, Any]:
    if active_fence is not None:
        async with monolith_attr("_profile_capacity_mutation_window")(None):
            await _override(_lock_artifact_cutover_fence)(active_fence, profile_delta=profile_delta)
    if (
        profile_delta is None
        and monolith_override("profile_initial", profile_initial).build_from_stages(monolith_module(), ordered_stages)
        is None
    ):
        _override(_tighten_provider_directory_artifact_cutover_timeout)(
            cutover_timeout, active_fence, stages=ordered_stages
        )
    await monolith_override("serving_recovery", serving_recovery).before_overlay(monolith_module())
    for stage in ordered_stages:
        await _override(_assert_provider_directory_artifact_build_fence)(stage)
    if profile_delta is not None:
        await _override(_assert_provider_directory_profile_delta_identity)(profile_delta)
    live_names = {stage.target_relation for stage in ordered_stages}
    await publication.lock_candidates(monolith_module(), schema, relation_names, live_names)
    applied_rows = None
    if profile_delta is not None:
        applied_rows = await _override(_apply_provider_directory_profile_delta_rows)(
            profile_delta,
            pending_commit_items=len(relation_names) + (len(active_fence.datasets) if active_fence else 0),
        )
        await _override(_finalize_provider_directory_profile_delta_scratch)(profile_delta)
    return live_names, applied_rows


async def _apply_locked_provider_directory_artifact_bundle(
    ordered_stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
    schema: str,
    relation_names: tuple[str, ...],
    profile_delta: ProviderDirectoryPreparedProfileDelta | None,
    active_fence: ProviderDirectoryArtifactDatasetFence | None,
    cutover_timeout: asyncio.Timeout | None = None,
    publication=None,
):
    """Apply only the already locked and validated atomic publication bundle."""
    from process.provider_directory_artifact_bundle_preparation import ArtifactBundlePublication

    publication = publication or ArtifactBundlePublication()
    await _override(_verify_active_profile_selection_at_cutover)()
    if (
        profile_delta is not None
        and not ordered_stages
        and await monolith_override(
            "_resolve_provider_directory_profile_delta_replay", _resolve_provider_directory_profile_delta_replay
        )(profile_delta, active_fence)
    ):
        return
    live_names, applied_rows = await _prepare_locked_bundle_cutover(
        ordered_stages, schema, relation_names, profile_delta, active_fence, cutover_timeout, publication
    )
    initial_cutover = await monolith_override("profile_initial", profile_initial).prepare_cutover(
        monolith_module(), ordered_stages, active_fence
    )
    await monolith_override("profile_initial", profile_initial).arm_cutover(
        monolith_module(), initial_cutover, cutover_timeout, active_fence
    )
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    await overlay_cutover.lock_bundle_live_and_swap_relations(
        monolith_module(), ordered_stages, schema, live_names, publication
    )
    await _override(_observe_provider_directory_artifact_promotion_revisions)(
        publication.promotion_identities, before=True
    )
    if publication.before_swaps is not None:
        await publication.before_swaps()
    initial_cutover = await _override(_swap_profile_artifact_bundle)(ordered_stages, initial_cutover)
    if active_fence is not None:
        await _override(_promote_provider_directory_artifact_datasets)(active_fence)
    if initial_cutover is not None:
        await monolith_override("profile_initial", profile_initial).finish_cutover(
            monolith_module(), initial_cutover, active_fence
        )
    if profile_delta is None:
        return
    return await _override(_finish_provider_directory_artifact_delta_cutover)(profile_delta, applied_rows)


async def _finish_provider_directory_artifact_delta_cutover(profile_delta, applied_rows):
    """Complete delta accounting before binding publication's committed-state expectation."""
    capacity_forecast = await _override(_finish_provider_directory_profile_delta)(profile_delta, applied_rows)
    if capacity_forecast is not None:
        await _override(_validate_profile_delta_total_wal)(
            monolith_attr("_provider_directory_profile_capacity_admission")(), capacity_forecast
        )
    return capacity_forecast


async def _lock_provider_directory_artifact_live_tables(schema, relation_names, *, read_only=False):
    from process.entity_address_cutover_contract import lock_live_serving_relations
    from process.provider_directory_projection_stage import _copy_driver

    installed_names = [
        name
        for name in sorted(relation_names)
        if await _override(_provider_directory_relation_attribute)(schema, name, "relkind") in {"r", "p"}
    ]
    execute = monolith_override("db", db).status
    binding = monolith_override("db", db)._transaction_binding()
    if binding is not None and binding.borrowed:
        # Cancel the raw wait without discarding the caller's SQLAlchemy connection.
        execute = (await _copy_driver(binding.session)).execute
    await lock_live_serving_relations(execute, schema, installed_names, **({"read_only": True} if read_only else {}))


async def _apply_prepared_artifact_bundle_in_transaction(
    stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
    *,
    profile_delta: ProviderDirectoryPreparedProfileDelta | None = None,
    cutover_timeout: asyncio.Timeout | None = None,
    promotion_identities: tuple[ProviderDirectoryArtifactPromotionIdentity, ...] = (),
) -> _ProviderDirectoryProfileCutoverCapacityForecast | None:
    """Apply prepared relations without committing the owner's publication."""
    from process.provider_directory_artifact_bundle_preparation import ArtifactBundlePublication

    return await ArtifactBundlePublication(promotion_identities=promotion_identities).apply(
        monolith_module(), stages, profile_delta=profile_delta, cutover_timeout=cutover_timeout
    )


async def _promote_provider_directory_artifact_bundle_transaction(
    stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
    *,
    profile_delta: ProviderDirectoryPreparedProfileDelta | None = None,
    cutover_timeout: asyncio.Timeout | None = None,
    promotion_identities: tuple[ProviderDirectoryArtifactPromotionIdentity, ...] = (),
) -> None:
    """Publish relation swaps and an optional source delta atomically."""
    from process.provider_directory_profile_serving_receipt import ordinary_profile_receipt_continuity

    if not stages and profile_delta is None:
        return
    schema, _relations, lock_timeout, statement_timeout = _override(_provider_directory_artifact_bundle_context)(
        _override(_ordered_provider_directory_artifact_bundle)(stages), profile_delta
    )
    async with monolith_override("profile_artifact_custody", profile_artifact_custody).cutover_transaction(
        monolith_module(), "bundle", (stages, profile_delta)
    ):
        await _override(_configure_provider_directory_artifact_promotion)(lock_timeout, statement_timeout)
        await monolith_override("profile_initial", profile_initial).lock_metadata(
            monolith_module(), stages, profile_delta
        )
        async with ordinary_profile_receipt_continuity(
            monolith_module(), schema, profile_delta, lock_timeout, statement_timeout
        ):
            capacity_forecast = await _override(_apply_prepared_artifact_bundle_in_transaction)(
                stages,
                profile_delta=profile_delta,
                cutover_timeout=cutover_timeout,
                **({"promotion_identities": promotion_identities} if promotion_identities else {}),
            )
        if (
            monolith_override("profile_initial", profile_initial).build_from_stages(monolith_module(), stages)
            is not None
        ):
            await monolith_override("db", db).status("SET CONSTRAINTS ALL IMMEDIATE")
            await monolith_attr("_profile_capacity_remaining_ms")(
                monolith_attr("_provider_directory_profile_capacity_admission")()
            )
        if capacity_forecast is not None:
            await _override(_validate_profile_delta_total_wal)(
                monolith_attr("_provider_directory_profile_capacity_admission")(), capacity_forecast
            )
        await _override(_observe_provider_directory_artifact_promotion_revisions)(promotion_identities)
        from process import provider_directory_address_overlay_cutover as overlay_cutover

        overlay_cutover.record_promoted_overlay_revision(monolith_module(), promotion_identities)


async def _is_artifact_bundle_promotion_committed(
    stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
    promotion_identities: tuple[Any, ...],
    dataset_fence: ProviderDirectoryArtifactDatasetFence | None,
    profile_delta: ProviderDirectoryPreparedProfileDelta | None,
) -> bool:
    """Verify all atomic cutover components after acknowledgement loss."""
    try:
        async with _override(_provider_directory_artifact_promotion_readback)() as can_observe:
            if not can_observe:
                return False
            relation_swap_committed = not stages or await _override(_match_provider_directory_artifact_promotion)(
                promotion_identities,
                dataset_fence,
            )
            delta_committed = profile_delta is None or await _override(_is_provider_directory_profile_delta_committed)(
                profile_delta
            )
            dataset_committed = dataset_fence is None or await _override(
                _is_provider_directory_dataset_cutover_committed
            )(dataset_fence)
            initial_committed = await monolith_override("profile_initial", profile_initial).is_committed(
                monolith_module(), stages
            )
            return relation_swap_committed and delta_committed and dataset_committed and initial_committed
    except Exception:
        monolith_logger().warning(
            "Provider Directory artifact cutover acknowledgement was lost and committed-state verification also failed",
            exc_info=True,
        )
        return False


async def _resolve_initial_cutover_cancellation(stages, dataset_fence, promotion_identities):
    """Finish or drain the initial acknowledgement verifier before cancellation."""
    if monolith_override("profile_initial", profile_initial).build_from_stages(monolith_module(), stages) is None:
        return
    verifier = monolith_override("asyncio", asyncio).create_task(
        monolith_override("profile_initial", profile_initial).resolve_completion(
            monolith_module(),
            stages,
            dataset_fence,
            promotion_identities,
        )
    )
    try:
        await monolith_override("asyncio", asyncio).shield(verifier)
    except BaseException:
        if not verifier.done():
            verifier.cancel()
        await monolith_override("asyncio", asyncio).gather(verifier, return_exceptions=True)


async def _is_initial_cutover_resolved(stages, dataset_fence, promotion_identities):
    """Resolve a lost initial acknowledgement without swallowing cancellation."""
    try:
        return await monolith_override("profile_initial", profile_initial).resolve_completion(
            monolith_module(),
            stages,
            dataset_fence,
            promotion_identities,
        )
    except Exception:
        monolith_logger().debug("Initial cutover completion resolution failed; treating as unresolved", exc_info=True)
        return False


async def _promote_provider_directory_artifact_bundle(
    stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
    *,
    profile_delta: ProviderDirectoryPreparedProfileDelta | None = None,
) -> None:
    """Apply a hard wall-clock limit to one atomic artifact bundle cutover."""

    promotion_identities = await _override(_capture_provider_directory_artifact_promotion_identities)(stages)
    dataset_fence = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE").get()
    try:
        transaction_timeout_seconds = await monolith_override(
            "profile_initial", profile_initial
        ).preparation_timeout_seconds(
            monolith_module(),
            stages,
            _override(_provider_directory_artifact_transaction_timeout_seconds)(
                dataset_fence, profile_delta=profile_delta, stages=stages
            ),
        )
        async with monolith_override("asyncio", asyncio).timeout(transaction_timeout_seconds) as cutover_timeout:
            await _override(_promote_provider_directory_artifact_bundle_transaction)(
                stages,
                profile_delta=profile_delta,
                cutover_timeout=None if profile_delta is not None else cutover_timeout,
                promotion_identities=promotion_identities,
            )
    except monolith_override("asyncio", asyncio).CancelledError:
        await _override(_resolve_initial_cutover_cancellation)(stages, dataset_fence, promotion_identities)
        raise
    except Exception as promotion_error:
        if (
            monolith_override("profile_initial", profile_initial).build_from_stages(monolith_module(), stages)
            is not None
        ):
            if await _override(_is_initial_cutover_resolved)(stages, dataset_fence, promotion_identities):
                return
            raise
        if await _override(_is_artifact_bundle_promotion_committed)(
            stages,
            promotion_identities,
            dataset_fence,
            profile_delta,
        ):
            monolith_logger().warning(
                "Provider Directory artifact cutover acknowledgement "
                "was lost after commit (%s); verified promoted targets "
                "by exact logical revision: %s",
                type(promotion_error).__name__,
                ",".join(stage.target_relation for stage in stages),
            )
            return
        raise


async def _retry_provider_directory_artifact_bundle_promotion(
    stages: tuple[ProviderDirectoryPreparedArtifactStage, ...],
    *,
    profile_delta: ProviderDirectoryPreparedProfileDelta | None = None,
) -> None:
    """Retry transient lock conflicts without rebuilding immutable stages."""
    if monolith_attr("_provider_directory_profile_capacity_admission")() is None and any(
        getattr(stage, "partition_swap_plan", None) is not None for stage in stages
    ):
        from process import provider_directory_address_overlay_cutover as overlay_cutover

        delta_args_by_name = {} if profile_delta is None else {"profile_delta": profile_delta}
        await overlay_cutover.retry_promotion_if_swap(
            monolith_module(),
            lambda: _override(_promote_provider_directory_artifact_bundle)(stages, **delta_args_by_name),
        )
        return
    for attempt_index in range(monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS")):
        try:
            if profile_delta is None:
                await _override(_promote_provider_directory_artifact_bundle)(stages)
            else:
                await _override(_promote_provider_directory_artifact_bundle)(
                    stages,
                    profile_delta=profile_delta,
                )
            return
        except Exception as exc:
            if not _override(_is_provider_directory_artifact_cutover_retryable)(exc):
                raise
            admission = monolith_attr("_provider_directory_profile_capacity_admission")()
            if (
                profile_delta is not None
                and admission is not None
                and admission.geometry.bounded_admission
                and admission.wal_tracker.completed_relation_classes & {"evidence_target", "profile_target"}
            ):
                # A rolled-back target attempt needs fresh admission before writing again.
                raise
            if attempt_index + 1 >= monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS"):
                raise
            await monolith_override("asyncio", asyncio).sleep(
                monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_BACKOFF_SECONDS") * (attempt_index + 1)
            )


async def _remove_provider_directory_artifact_stage(
    stage: ProviderDirectoryPreparedArtifactStage,
) -> None:
    """Drop an unpromoted stage without masking the publication result."""
    from process.provider_directory_cms_preparation import is_stage_cleanup_handled

    if await is_stage_cleanup_handled(monolith_module(), stage):
        return
    if getattr(stage, "partition_swap_plan", None) is not None:
        from process import provider_directory_address_overlay_cutover as overlay_cutover

        await overlay_cutover.drop_removed_stage(monolith_module(), stage)
        return
    stage_ref = monolith_attr("_qt")(stage.schema, stage.stage_table)
    try:
        await monolith_attr("_provider_directory_profile_capacity_status")(f"DROP TABLE IF EXISTS {stage_ref};")
    except Exception:
        monolith_logger().warning(
            "Failed to clean Provider Directory artifact stage %s",
            stage_ref,
            exc_info=True,
        )


async def _promote_provider_directory_artifact_stage(
    schema: str,
    stage_table: str,
    target_relation: str,
    rename_stage_indexes: Callable[[str, str], Awaitable[None]],
    build_fence: ProviderDirectoryArtifactBuildFence | None = None,
    *,
    partition_swap_plan: Any = None,
    retired_overlay_relation: str | None = None,
) -> None:
    """Apply a hard wall-clock deadline to the live artifact cutover."""

    stage = _override(ProviderDirectoryPreparedArtifactStage)(
        schema=schema,
        stage_table=stage_table,
        target_relation=target_relation,
        rename_stage_indexes=rename_stage_indexes,
        build_fence=build_fence,
        partition_swap_plan=partition_swap_plan,
        retired_overlay_relation=retired_overlay_relation,
    )
    promotion_identities = await _override(_capture_provider_directory_artifact_promotion_identities)((stage,))
    dataset_fence = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE").get()
    try:
        async with monolith_override("asyncio", asyncio).timeout(
            _override(_provider_directory_artifact_transaction_timeout_seconds)(
                dataset_fence,
            )
        ) as cutover_timeout:
            tx_options_by_name: dict[str, Any] = {"promotion_identities": promotion_identities}
            if partition_swap_plan is not None:
                tx_options_by_name["partition_swap_plan"] = partition_swap_plan
            await _override(_promote_provider_directory_artifact_stage_transaction)(
                schema,
                stage_table,
                target_relation,
                rename_stage_indexes,
                build_fence,
                cutover_timeout,
                **tx_options_by_name,
            )
    except Exception as promotion_error:
        if not isinstance(promotion_error, TimeoutError) and partition_swap_plan is None:
            raise
        if await _override(_is_provider_directory_artifact_promotion_committed)(
            promotion_identities,
            dataset_fence,
        ):
            monolith_logger().warning(
                "Provider Directory artifact cutover acknowledgement was lost after commit (%s); "
                "verified promoted target by exact logical revision: %s",
                type(promotion_error).__name__,
                target_relation,
            )
            return
        raise


async def _retry_provider_directory_artifact_promotion(
    schema: str,
    stage_table: str,
    target_relation: str,
    rename_stage_indexes: Callable[[str, str], Awaitable[None]],
    build_fence: ProviderDirectoryArtifactBuildFence | None,
    *,
    partition_swap_plan: Any = None,
    retired_overlay_relation: str | None = None,
) -> None:
    promo_options_by_name: dict[str, Any] = {}
    if partition_swap_plan is not None:
        promo_options_by_name["partition_swap_plan"] = partition_swap_plan
    if retired_overlay_relation is not None:
        promo_options_by_name["retired_overlay_relation"] = retired_overlay_relation
    if partition_swap_plan is not None:
        from process import provider_directory_address_overlay_cutover as overlay_cutover

        await overlay_cutover.retry_promotion_if_swap(
            monolith_module(),
            lambda: _override(_promote_provider_directory_artifact_stage)(
                schema,
                stage_table,
                target_relation,
                rename_stage_indexes,
                build_fence,
                **promo_options_by_name,
            ),
        )
        return
    for attempt_index in range(monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS")):
        try:
            await _override(_promote_provider_directory_artifact_stage)(
                schema,
                stage_table,
                target_relation,
                rename_stage_indexes,
                build_fence,
                **promo_options_by_name,
            )
            return
        except Exception as exc:
            if not _override(_is_provider_directory_artifact_cutover_retryable)(exc):
                raise
            if attempt_index + 1 >= monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS"):
                raise
            await monolith_override("asyncio", asyncio).sleep(
                monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_BACKOFF_SECONDS") * (attempt_index + 1)
            )


async def _cutover_provider_directory_artifact_stage(
    *,
    schema: str,
    stage_table: str,
    target_relation: str,
    rename_stage_indexes: Callable[[str, str], Awaitable[None]],
    build_fence: ProviderDirectoryArtifactBuildFence | None = None,
    partition_swap_plan: Any = None,
) -> None:
    """Promote a prepared stage without ever changing a live table's persistence."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    await overlay_cutover.run_cutover_with_cleanup(
        monolith_module(),
        schema,
        stage_table,
        target_relation,
        rename_stage_indexes,
        build_fence,
        partition_swap_plan=partition_swap_plan,
    )

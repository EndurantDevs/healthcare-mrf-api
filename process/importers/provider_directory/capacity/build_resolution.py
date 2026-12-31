# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile build identity resolution, lineage matching, and delta planning."""

from __future__ import annotations

import datetime
import hashlib
from collections.abc import Iterable
from dataclasses import asdict, replace
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_compact_inventory as profile_compact_inventory
from process import provider_directory_profile_desired_snapshot as profile_snapshot
from process import provider_directory_profile_initial as profile_initial
from process.importers.provider_directory.capacity.batch_plan import (
    _PROVIDER_DIRECTORY_PROFILE_DELTA_COMPATIBLE_STRATEGIES,
    _provider_directory_profile_batch_plan,
)
from process.importers.provider_directory.capacity.geometry import (
    _provider_directory_profile_admitted_capacity_geometry,
    _provider_directory_profile_capacity_admission,
)
from process.importers.provider_directory.capacity.serving_adoption import (
    _adopt_provider_directory_profile_serving_generation,
)
from process.importers.provider_directory.capacity.serving_state import (
    _is_profile_build_checkpoint_lineage_matching,
    _is_profile_build_stage_set_matching,
    _profile_build_checkpoint_map,
    _provider_directory_profile_serving_state,
    _provider_directory_profile_source_context_vector,
    _provider_directory_profile_source_vector,
    _provider_directory_profile_source_vector_hash,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence,
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDataset,
    ProviderDirectoryArtifactDatasetFence,
    _identity_hash,
    _ProviderDirectoryProfileBatchPlan,
    _ProviderDirectoryProfileBuild,
    _ProviderDirectoryProfileBuildCoordinates,
    _ProviderDirectoryProfileDesiredIdentity,
    _ProviderDirectoryProfileIdentityInputs,
    _ProviderDirectoryProfileMaterializationIdentity,
    _ProviderDirectoryProfileServingState,
    _ProviderDirectoryProfileSourceContext,
    _stable_identity_json,
)
from process.provider_directory_profile_selection import ProviderDirectoryProfileExecution
from process.uhc_retained_summary_contract import UHC_RETAINED_SOURCE_ID

__all__ = (
    "_bind_initial_capacity_identity",
    "_bootstrap_provider_directory_profile_serving_generation",
    "_canonical_profile_datasets",
    "_profile_build_candidate",
    "_profile_build_coordinates",
    "_profile_build_core_values",
    "_profile_build_delta_values",
    "_profile_build_identity_inputs",
    "_profile_build_resume_as_of",
    "_profile_build_with_as_of",
    "_profile_desired_identity",
    "_profile_identity_batch_plan",
    "_profile_identity_input_result",
    "_profile_materialization_identity",
    "_profile_selection_lineage",
    "_provider_directory_profile_build_ref",
    "_provider_directory_profile_checkpoint_oid",
    "_provider_directory_profile_delta_serving_state",
    "_provider_directory_profile_delta_sources",
    "_provider_directory_profile_resume_lineage_hash",
    "_resolve_provider_directory_profile_build",
    "_validate_profile_build_admission",
    "_validate_profile_materialized_resource_scope",
)


def _provider_directory_profile_build_ref(
    build: _ProviderDirectoryProfileBuild,
    table_name: str,
) -> str:
    return monolith_attr("_unscoped_qt")(build.schema, table_name)


def _canonical_profile_datasets(
    datasets: Iterable[ProviderDirectoryArtifactDataset],
) -> list[dict[str, Any]]:
    """Return full dataset records in deterministic identity order."""
    return sorted(
        (
            {
                key: value
                for key, value in monolith_override("asdict", asdict)(dataset).items()
                if key != "storage_schema" or value is not None
            }
            for dataset in datasets
        ),
        key=monolith_override("_stable_identity_json", _stable_identity_json),
    )


def _profile_selection_lineage(
    selection_execution: ProviderDirectoryProfileExecution | None,
) -> dict[str, Any] | None:
    """Return the selection coordinates bound into resume lineage."""
    if selection_execution is None:
        return None
    return {
        "proof_id": selection_execution.attestation.proof_id,
        "authority_revision": (selection_execution.attestation.authority_revision),
        "operation": selection_execution.attestation.operation,
        "control_generation": selection_execution.generation,
    }


def _provider_directory_profile_resume_lineage_hash(
    dataset_fence: ProviderDirectoryArtifactDatasetFence,
    source_ids: list[str],
    retained_source_ids: list[str],
    dataset_ids: list[str],
    source_contexts: tuple[_ProviderDirectoryProfileSourceContext, ...],
    *,
    has_existing_artifacts: bool = False,
    batch_plan: _ProviderDirectoryProfileBatchPlan | None = None,
    selection_execution: ProviderDirectoryProfileExecution | None = None,
) -> str:
    """Hash every immutable input that can affect a resumed Profile build."""
    if tuple(context.source_id for context in source_contexts) != tuple(source_ids):
        raise RuntimeError("provider_directory_profile_source_context_scope_changed")
    resolved_batch_plan = batch_plan or (
        monolith_override("_provider_directory_profile_batch_plan", _provider_directory_profile_batch_plan)(
            source_ids,
            retained_source_ids,
            dataset_ids,
            has_existing_artifacts=has_existing_artifacts,
        )
    )
    return monolith_override("_identity_hash", _identity_hash)(
        {
            "contract": "provider-directory-profile-resume-lineage-v3",
            "dataset_fence": {
                "datasets": monolith_override("_canonical_profile_datasets", _canonical_profile_datasets)(
                    dataset_fence.datasets
                ),
                "promotion_aliases": monolith_override("_canonical_profile_datasets", _canonical_profile_datasets)(
                    dataset_fence.promotion_aliases
                ),
                "should_select_validated_candidates": (dataset_fence.should_select_validated_candidates),
            },
            "dataset_ids": dataset_ids,
            "emitted_source_contexts": [
                monolith_override("asdict", asdict)(source_context) for source_context in source_contexts
            ],
            "executable_plan_hash": resolved_batch_plan.fingerprint,
            "profile_schema_version": monolith_override("profile_artifact", profile_artifact).PROFILE_SCHEMA_VERSION,
            "retained_source_ids": retained_source_ids,
            "source_ids": source_ids,
            "strategy_version": (
                monolith_override("profile_artifact", profile_artifact).PROFILE_BUILD_STRATEGY_VERSION
            ),
            "selection_execution": monolith_override("_profile_selection_lineage", _profile_selection_lineage)(
                selection_execution
            ),
        }
    )


def _provider_directory_profile_checkpoint_oid(raw_value: Any) -> int | None:
    if isinstance(raw_value, bool) or not isinstance(raw_value, int):
        return None
    return raw_value if raw_value > 0 else None


async def _profile_build_resume_as_of(
    checkpoint_map: dict[str, Any],
    *,
    is_checkpoint_lineage_matching: bool,
    build: _ProviderDirectoryProfileBuild,
) -> str:
    """Return the original as-of date only for a valid logged stage pair."""
    checkpoint_as_of = monolith_attr("_clean_text")(checkpoint_map.get("profile_as_of"))
    if not is_checkpoint_lineage_matching or not checkpoint_as_of:
        return build.profile_as_of
    try:
        checkpoint_date = monolith_override("datetime", datetime).date.fromisoformat(checkpoint_as_of)
    except ValueError:
        return build.profile_as_of
    is_stage_pair_logged = await monolith_override(
        "_is_profile_build_stage_set_matching", _is_profile_build_stage_set_matching
    )(
        build,
        checkpoint_map,
    )
    return checkpoint_date.isoformat() if is_stage_pair_logged else build.profile_as_of


def _profile_build_with_as_of(
    build: _ProviderDirectoryProfileBuild,
    profile_as_of: str,
) -> _ProviderDirectoryProfileBuild:
    """Attach the generation identifier derived from the selected as-of date."""
    generation_identity = f"{build.build_id}:{profile_as_of}"
    generation_id = (
        "pdprofile_"
        + monolith_override("hashlib", hashlib).sha256(generation_identity.encode("utf-8")).hexdigest()[:32]
    )
    return monolith_override("replace", replace)(
        build,
        generation_id=generation_id,
        profile_as_of=profile_as_of,
    )


async def _provider_directory_profile_delta_serving_state(
    schema: str,
    *,
    allow_adoption: bool = True,
) -> _ProviderDirectoryProfileServingState:
    if not allow_adoption:
        serving_state = await monolith_override(
            "_provider_directory_profile_serving_state", _provider_directory_profile_serving_state
        )(
            schema,
            for_update=False,
        )
        if serving_state is None:
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_serving_generation_missing")
        return serving_state
    async with monolith_override("db", db).transaction():
        serving_state = await monolith_override(
            "_provider_directory_profile_serving_state", _provider_directory_profile_serving_state
        )(
            schema,
            for_update=True,
        )
        if serving_state is None:
            serving_state = await monolith_override(
                "_adopt_provider_directory_profile_serving_generation",
                _adopt_provider_directory_profile_serving_generation,
            )(schema)
        return serving_state


async def _bootstrap_provider_directory_profile_serving_generation(
    schema: str,
) -> _ProviderDirectoryProfileServingState:
    """Adopt only a missing singleton before replay or capacity admission."""

    serving_state = await monolith_override(
        "_provider_directory_profile_serving_state", _provider_directory_profile_serving_state
    )(
        schema,
        for_update=False,
    )
    if serving_state is not None:
        return serving_state
    return await monolith_override(
        "_provider_directory_profile_delta_serving_state", _provider_directory_profile_delta_serving_state
    )(
        schema,
        allow_adoption=True,
    )


def _provider_directory_profile_delta_sources(
    serving_state: _ProviderDirectoryProfileServingState,
    desired_source_vector: tuple[tuple[str, str], ...],
    desired_source_context_vector: tuple[tuple[str, str], ...],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return changed desired sources and sources removed from the vector."""

    if serving_state.profile_schema_version != monolith_override(
        "profile_artifact", profile_artifact
    ).PROFILE_SCHEMA_VERSION or serving_state.profile_strategy_version not in monolith_override(
        "_PROVIDER_DIRECTORY_PROFILE_DELTA_COMPATIBLE_STRATEGIES",
        _PROVIDER_DIRECTORY_PROFILE_DELTA_COMPATIBLE_STRATEGIES,
    ):
        raise RuntimeError("provider_directory_profile_delta_strategy_incompatible")
    current_dataset_by_source = dict(serving_state.source_vector)
    desired_dataset_by_source = dict(desired_source_vector)
    current_context_by_source = dict(serving_state.source_context_vector)
    desired_context_by_source = dict(desired_source_context_vector)
    if set(desired_context_by_source) != set(desired_dataset_by_source):
        raise RuntimeError("provider_directory_profile_source_context_vector_invalid")
    refresh_source_ids = {
        source_id
        for source_id, dataset_id in desired_source_vector
        if (
            current_dataset_by_source.get(source_id) != dataset_id
            or current_context_by_source.get(source_id) != desired_context_by_source[source_id]
        )
    }
    refresh_source_ids.update(
        monolith_override("profile_snapshot", profile_snapshot).date_refresh_sources(
            monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get(), serving_state, desired_source_vector
        )
    )
    removed_source_ids = set(current_dataset_by_source) - set(desired_dataset_by_source)
    if (
        serving_state.profile_strategy_version
        != monolith_override("profile_artifact", profile_artifact).PROFILE_BUILD_STRATEGY_VERSION
    ):
        refresh_source_ids.update(
            set(desired_dataset_by_source).intersection(
                {
                    monolith_override("UHC_RETAINED_SOURCE_ID", UHC_RETAINED_SOURCE_ID),
                    *monolith_override(
                        "profile_artifact", profile_artifact
                    ).configured_dataset_scoped_profile_source_ids(),
                }
            )
        )
    return (
        tuple(sorted(refresh_source_ids)),
        tuple(sorted(removed_source_ids)),
    )


def _profile_desired_identity(
    dataset_fence: ProviderDirectoryArtifactDatasetFence,
    selected_source_ids: list[str],
    source_contexts: tuple[_ProviderDirectoryProfileSourceContext, ...],
) -> _ProviderDirectoryProfileDesiredIdentity:
    """Return the desired source, dataset, and context-vector identity."""
    desired_source_ids, desired_dataset_ids = monolith_override(
        "profile_artifact", profile_artifact
    ).profile_source_dataset_pairs(
        dataset_fence.datasets,
        selected_source_ids,
    )
    desired_source_vector = monolith_override(
        "_provider_directory_profile_source_vector", _provider_directory_profile_source_vector
    )(zip(desired_source_ids, desired_dataset_ids, strict=True))
    desired_source_vector_hash = monolith_override(
        "_provider_directory_profile_source_vector_hash", _provider_directory_profile_source_vector_hash
    )(desired_source_vector)
    desired_source_context_vector = monolith_override(
        "_provider_directory_profile_source_context_vector", _provider_directory_profile_source_context_vector
    )(source_contexts)
    return _ProviderDirectoryProfileDesiredIdentity(
        source_ids=desired_source_ids,
        dataset_ids=desired_dataset_ids,
        source_vector=desired_source_vector,
        source_vector_hash=desired_source_vector_hash,
        source_context_vector=desired_source_context_vector,
        source_context_vector_hash=(
            monolith_attr("_provider_directory_profile_source_context_vector_hash")(desired_source_context_vector)
        ),
    )


async def _profile_materialization_identity(
    schema: str,
    desired: _ProviderDirectoryProfileDesiredIdentity,
    *,
    has_existing_artifacts: bool,
    allow_serving_generation_adoption: bool,
    serving_state_override: _ProviderDirectoryProfileServingState | None = None,
) -> _ProviderDirectoryProfileMaterializationIdentity:
    """Resolve full-swap or exact source-delta materialization coordinates."""
    serving_state: _ProviderDirectoryProfileServingState | None = None
    current_source_vector: tuple[tuple[str, str], ...] = ()
    current_source_vector_hash: str | None = None
    current_source_context_vector: tuple[tuple[str, str], ...] = ()
    current_source_context_vector_hash: str | None = None
    removed_source_ids: tuple[str, ...] = ()
    source_ids = desired.source_ids
    dataset_ids = desired.dataset_ids
    execution = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get()
    is_delta = has_existing_artifacts and execution is not None
    if is_delta:
        serving_state = serving_state_override
        if serving_state is None:
            serving_state = await monolith_override(
                "_provider_directory_profile_delta_serving_state", _provider_directory_profile_delta_serving_state
            )(
                schema,
                allow_adoption=allow_serving_generation_adoption,
            )
        current_source_vector = serving_state.source_vector
        current_source_vector_hash = serving_state.source_vector_hash
        current_source_context_vector = serving_state.source_context_vector
        current_source_context_vector_hash = serving_state.source_context_vector_hash
        refresh_source_ids, removed_source_ids = monolith_override(
            "_provider_directory_profile_delta_sources", _provider_directory_profile_delta_sources
        )(
            serving_state,
            desired.source_vector,
            desired.source_context_vector,
        )
        desired_dataset_by_source = dict(desired.source_vector)
        source_ids = list(refresh_source_ids)
        dataset_ids = [desired_dataset_by_source[source_id] for source_id in source_ids]
    return _ProviderDirectoryProfileMaterializationIdentity(
        materialization_mode="source_delta" if is_delta else "full_swap",
        serving_state=serving_state,
        current_source_vector=current_source_vector,
        current_source_vector_hash=current_source_vector_hash,
        current_source_context_vector=current_source_context_vector,
        current_source_context_vector_hash=current_source_context_vector_hash,
        removed_source_ids=removed_source_ids,
        source_ids=source_ids,
        dataset_ids=dataset_ids,
        retained_source_ids=desired.source_ids,
    )


def _validate_profile_materialized_resource_scope(
    materialization: _ProviderDirectoryProfileMaterializationIdentity,
) -> None:
    """Refuse a source-delta scope that differs from materialized resources."""
    materialized_resource_source_ids = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RESOURCE_SCOPE_SOURCE_IDS").get()
    if (
        materialization.materialization_mode == "source_delta"
        and materialized_resource_source_ids is not None
        and tuple(materialization.source_ids) != materialized_resource_source_ids
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_resource_scope_changed")


def _profile_identity_batch_plan(
    materialization: _ProviderDirectoryProfileMaterializationIdentity,
    desired: _ProviderDirectoryProfileDesiredIdentity,
    *,
    has_existing_artifacts: bool,
    compact_ranges: tuple[tuple[int, int], ...] | None = None,
) -> _ProviderDirectoryProfileBatchPlan:
    """Build the exact plan for one resolved materialization identity."""
    is_delta = materialization.materialization_mode == "source_delta"
    has_vectors = is_delta or monolith_override("profile_initial", profile_initial).requested(monolith_module())
    return monolith_override("_provider_directory_profile_batch_plan", _provider_directory_profile_batch_plan)(
        materialization.source_ids,
        materialization.retained_source_ids,
        materialization.dataset_ids,
        has_existing_artifacts=has_existing_artifacts,
        materialization_mode=materialization.materialization_mode,
        compact_ranges=compact_ranges,
        current_source_vector_hash=(materialization.current_source_vector_hash),
        desired_source_vector_hash=(desired.source_vector_hash if has_vectors else None),
        current_source_context_vector_hash=(materialization.current_source_context_vector_hash),
        desired_source_context_vector_hash=(desired.source_context_vector_hash if has_vectors else None),
        removed_source_ids=materialization.removed_source_ids,
    )


def _profile_identity_input_result(
    materialization: _ProviderDirectoryProfileMaterializationIdentity,
    desired: _ProviderDirectoryProfileDesiredIdentity,
    batch_plan: _ProviderDirectoryProfileBatchPlan,
    resume_lineage_hash: str,
) -> _ProviderDirectoryProfileIdentityInputs:
    """Return the immutable identity inputs consumed by build admission."""
    is_delta = materialization.materialization_mode == "source_delta"
    has_vectors = is_delta or monolith_override("profile_initial", profile_initial).requested(monolith_module())
    return _ProviderDirectoryProfileIdentityInputs(
        source_ids=materialization.source_ids,
        retained_source_ids=materialization.retained_source_ids,
        dataset_ids=materialization.dataset_ids,
        resume_lineage_hash=resume_lineage_hash,
        batch_plan=batch_plan,
        materialization_mode=materialization.materialization_mode,
        current_source_vector=materialization.current_source_vector,
        desired_source_vector=desired.source_vector,
        current_source_vector_hash=(materialization.current_source_vector_hash),
        desired_source_vector_hash=(desired.source_vector_hash if has_vectors else None),
        current_source_context_vector=(materialization.current_source_context_vector),
        desired_source_context_vector=desired.source_context_vector,
        current_source_context_vector_hash=(materialization.current_source_context_vector_hash),
        desired_source_context_vector_hash=(desired.source_context_vector_hash if has_vectors else None),
        removed_source_ids=materialization.removed_source_ids,
        serving_state=materialization.serving_state,
    )


def _bind_initial_capacity_identity(identity):
    """Attach the already admitted initial targets to the resolved identity."""
    admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    if monolith_override("profile_initial", profile_initial).requested(monolith_module()) and admission is not None:
        admitted = admission.admitted_identity
        if admitted is None or admitted.initial_targets is None:
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_initial_admission_missing")
        return monolith_override("profile_initial", profile_initial).bind_identity(
            monolith_module(), identity, admitted.initial_targets
        )
    return identity


async def _profile_build_identity_inputs(
    schema: str,
    dataset_fence: ProviderDirectoryArtifactDatasetFence,
    *,
    has_existing_artifacts: bool = False,
    allow_serving_generation_adoption: bool = True,
    serving_state_override: _ProviderDirectoryProfileServingState | None = None,
) -> _ProviderDirectoryProfileIdentityInputs:
    """Resolve the stable source and dataset identity for one Profile build."""
    if monolith_override("profile_initial", profile_initial).requested(monolith_module()):
        has_existing_artifacts = False
    selected_source_ids, _retained_source_ids, source_contexts = await monolith_attr(
        "_provider_directory_profile_scope_source_ids"
    )(schema, {dataset.source_id for dataset in dataset_fence.datasets})
    desired = monolith_override("_profile_desired_identity", _profile_desired_identity)(
        dataset_fence, selected_source_ids, source_contexts
    )
    materialization = await monolith_override("_profile_materialization_identity", _profile_materialization_identity)(
        schema,
        desired,
        has_existing_artifacts=has_existing_artifacts,
        allow_serving_generation_adoption=allow_serving_generation_adoption,
        serving_state_override=serving_state_override,
    )
    monolith_override("_validate_profile_materialized_resource_scope", _validate_profile_materialized_resource_scope)(
        materialization
    )
    source_context_by_id = {source_context.source_id: source_context for source_context in source_contexts}
    selected_source_contexts = tuple(source_context_by_id[source_id] for source_id in materialization.source_ids)
    compact_ranges = await monolith_override("profile_compact_inventory", profile_compact_inventory).compact_ranges(
        monolith_module(), schema, dataset_fence, materialization, has_existing_artifacts=has_existing_artifacts
    )
    batch_plan = monolith_override("_profile_identity_batch_plan", _profile_identity_batch_plan)(
        materialization, desired, has_existing_artifacts=has_existing_artifacts, compact_ranges=compact_ranges
    )
    execution = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get()
    resume_lineage_hash = monolith_override(
        "_provider_directory_profile_resume_lineage_hash", _provider_directory_profile_resume_lineage_hash
    )(
        dataset_fence,
        materialization.source_ids,
        materialization.retained_source_ids,
        materialization.dataset_ids,
        selected_source_contexts,
        has_existing_artifacts=has_existing_artifacts,
        batch_plan=batch_plan,
        selection_execution=execution,
    )
    identity = monolith_override("_profile_identity_input_result", _profile_identity_input_result)(
        materialization, desired, batch_plan, resume_lineage_hash
    )
    return monolith_override("_bind_initial_capacity_identity", _bind_initial_capacity_identity)(identity)


def _validate_profile_build_admission(
    identity: _ProviderDirectoryProfileIdentityInputs,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
    *,
    schema: str,
) -> None:
    """Require the resolved build identity to match admission and named targets."""
    capacity_admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    if capacity_admission is not None and (
        capacity_admission.admitted_identity is None or identity != capacity_admission.admitted_identity
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_admitted_identity_changed")
    if identity.materialization_mode == "source_delta" and (
        identity.serving_state is None
        or identity.serving_state.targets != monolith_attr("_provider_directory_profile_target_coordinates")(schema)
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_serving_target_changed")


def _profile_build_coordinates(
    identity: _ProviderDirectoryProfileIdentityInputs,
) -> _ProviderDirectoryProfileBuildCoordinates:
    """Derive deterministic scratch names, as-of date, and geometry."""
    build_id = "pdpb_" + identity.resume_lineage_hash[:32]
    capacity_admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    (
        capacity_geometry_status,
        capacity_geometry_hash,
        capacity_geometry_json,
    ) = monolith_override(
        "_provider_directory_profile_admitted_capacity_geometry", _provider_directory_profile_admitted_capacity_geometry
    )()
    if identity.materialization_mode == "source_delta" and (
        capacity_admission is None
        or capacity_admission.build_id != build_id
        or capacity_geometry_status != "verified"
        or capacity_geometry_hash is None
        or capacity_geometry_json is None
    ):
        raise RuntimeError("provider_directory_profile_capacity_geometry_missing")
    return _ProviderDirectoryProfileBuildCoordinates(
        build_id=build_id,
        evidence_stage=(
            monolith_override("profile_artifact", profile_artifact).profile_evidence_stage_table_name(build_id)
        ),
        profile_stage=monolith_override("profile_artifact", profile_artifact).profile_stage_table_name(build_id),
        affected_npi_stage=(
            monolith_attr("_bounded_identifier")(f"provider_directory_profile_affected_{build_id}")
            if identity.materialization_mode == "source_delta"
            else None
        ),
        profile_as_of=monolith_override("profile_snapshot", profile_snapshot).profile_as_of(
            monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get(),
            identity.serving_state if identity.materialization_mode == "source_delta" else None,
            today=monolith_attr("_now")().date().isoformat(),
        ),
        capacity_geometry_status=capacity_geometry_status,
        capacity_geometry_hash=capacity_geometry_hash,
        capacity_geometry_json=capacity_geometry_json,
    )


def _profile_build_core_values(
    schema: str,
    run_id: str | None,
    identity: _ProviderDirectoryProfileIdentityInputs,
    coordinates: _ProviderDirectoryProfileBuildCoordinates,
) -> dict[str, Any]:
    """Return common immutable build fields."""
    execution = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get()
    return {
        "schema": schema,
        "generation_id": "",
        "source_ids": tuple(identity.source_ids),
        "retained_source_ids": tuple(identity.retained_source_ids),
        "dataset_ids": tuple(identity.dataset_ids),
        "profile_as_of": coordinates.profile_as_of,
        "evidence_stage": coordinates.evidence_stage,
        "profile_stage": coordinates.profile_stage,
        "resume_lineage_hash": identity.resume_lineage_hash,
        "build_id": coordinates.build_id,
        "owner_run_id": monolith_attr("_clean_text")(run_id),
        "batch_plan": identity.batch_plan,
        "materialization_mode": identity.materialization_mode,
        "selection_proof_id": (execution.attestation.proof_id if execution is not None else None),
        "authority_revision": (execution.attestation.authority_revision if execution is not None else None),
        "serving_state": identity.serving_state,
    }


def _profile_build_delta_values(
    identity: _ProviderDirectoryProfileIdentityInputs,
    coordinates: _ProviderDirectoryProfileBuildCoordinates,
) -> dict[str, Any]:
    """Return vectors, affected scope, and capacity geometry fields."""
    return {
        "current_source_vector": identity.current_source_vector,
        "desired_source_vector": identity.desired_source_vector,
        "current_source_vector_hash": identity.current_source_vector_hash,
        "desired_source_vector_hash": identity.desired_source_vector_hash,
        "current_source_context_vector": (identity.current_source_context_vector),
        "desired_source_context_vector": (identity.desired_source_context_vector),
        "current_source_context_vector_hash": (identity.current_source_context_vector_hash),
        "desired_source_context_vector_hash": (identity.desired_source_context_vector_hash),
        "removed_source_ids": identity.removed_source_ids,
        "affected_npi_stage": coordinates.affected_npi_stage,
        "capacity_geometry_status": coordinates.capacity_geometry_status,
        "capacity_geometry_hash": coordinates.capacity_geometry_hash,
        "capacity_geometry_json": coordinates.capacity_geometry_json,
    }


def _profile_build_candidate(
    schema: str,
    run_id: str | None,
    identity: _ProviderDirectoryProfileIdentityInputs,
    coordinates: _ProviderDirectoryProfileBuildCoordinates,
) -> _ProviderDirectoryProfileBuild:
    """Return the deterministic candidate build before resume resolution."""
    return _ProviderDirectoryProfileBuild(
        **monolith_override("_profile_build_core_values", _profile_build_core_values)(
            schema,
            run_id,
            identity,
            coordinates,
        ),
        **monolith_override("_profile_build_delta_values", _profile_build_delta_values)(identity, coordinates),
    )


async def _resolve_provider_directory_profile_build(
    schema: str,
    run_id: str | None,
    dataset_fence: ProviderDirectoryArtifactDatasetFence,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
    *,
    has_existing_artifacts: bool = False,
) -> _ProviderDirectoryProfileBuild:
    """Resolve a deterministic build and preserve a valid retry as-of date."""
    identity = await monolith_override("_profile_build_identity_inputs", _profile_build_identity_inputs)(
        schema,
        dataset_fence,
        has_existing_artifacts=has_existing_artifacts,
        allow_serving_generation_adoption=(
            monolith_override(
                "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
            )()
            is None
        ),
    )
    monolith_override("_validate_profile_build_admission", _validate_profile_build_admission)(
        identity,
        evidence_build_fence,
        profile_build_fence,
        schema=schema,
    )
    coordinates = monolith_override("_profile_build_coordinates", _profile_build_coordinates)(identity)
    checkpoint_map = await monolith_override("_profile_build_checkpoint_map", _profile_build_checkpoint_map)(
        schema,
        coordinates.build_id,
    )
    candidate_build = monolith_override("_profile_build_candidate", _profile_build_candidate)(
        schema,
        run_id,
        identity,
        coordinates,
    )
    candidate_build = monolith_override("replace", replace)(
        candidate_build,
        named_datasets=tuple(dataset for dataset in dataset_fence.datasets if dataset.storage_schema is not None),
    )
    is_checkpoint_lineage_matching = monolith_override(
        "_is_profile_build_checkpoint_lineage_matching", _is_profile_build_checkpoint_lineage_matching
    )(
        checkpoint_map,
        candidate_build,
        evidence_build_fence,
        profile_build_fence,
    )
    profile_as_of = await monolith_override("_profile_build_resume_as_of", _profile_build_resume_as_of)(
        checkpoint_map,
        is_checkpoint_lineage_matching=is_checkpoint_lineage_matching,
        build=candidate_build,
    )
    return monolith_override("_profile_build_with_as_of", _profile_build_with_as_of)(candidate_build, profile_as_of)

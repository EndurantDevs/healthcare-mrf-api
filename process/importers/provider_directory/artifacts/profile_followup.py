# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Attested profile publication builds, source-local followups, and selected artifact publish."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from process import provider_directory_named_edition as named_source_editions
from process import provider_directory_profile as profile_artifact
from process.control_lifecycle import suppress_control_run_heartbeat_persistence
from process.importers.provider_directory.artifacts.bundle_orchestration import (
    _prepare_artifact_publication_fence,
    _provider_directory_profile_resource_scope_fence,
    _publish_artifact_bundle_from_fence,
    _record_artifact_promotion_metrics,
)
from process.importers.provider_directory.artifacts.dataset_resolution import (
    _provider_directory_artifact_resource_types,
    _resolve_provider_directory_artifact_datasets,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.options import _clean_source_id_list
from process.importers.provider_directory.orchestration import _publish_provider_directory_artifacts
from process.importers.provider_directory.publication import (
    ENDPOINT_DATASET_PUBLISHED,
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDatasetFence,
    ProviderDirectoryArtifactPublishRequest,
)
from process.provider_directory_profile_selection import (
    PROFILE_SELECTION_RESULT_METRIC,
    ProviderDirectoryProfileExecution,
    profile_selection_result,
)
from process.provider_directory_validated_publication_contract import ValidatedPublicationCandidate

__all__ = (
    "_assert_profile_selection_matches_artifact_fence",
    "_attach_profile_selection_result",
    "_attested_profile_publication_fence",
    "_current_profile_dataset_map",
    "_has_dataset_publication_followup_trigger",
    "_is_expected_profile_followup_dataset",
    "_provider_directory_dataset_followup",
    "_provider_directory_global_profile_followup",
    "_provider_directory_profile_replay_publish_metrics",
    "_publish_attested_provider_directory_profile",
    "_publish_attested_provider_directory_profile_build",
    "_publish_current_attested_provider_directory_profile",
    "_publish_provider_directory_dataset_artifacts",
    "_publish_selected_provider_directory_artifacts",
    "_source_local_dataset_followup_if_current",
    "_source_local_profile_followup_if_current",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


async def _publish_provider_directory_dataset_artifacts(
    *,
    run_id: str | None,
    metrics: dict[str, Any],
    source_ids: list[str] | tuple[str, ...] | None,
    publish_corroboration: bool,
    publish_artifacts_targets: set[str] | None,
    require_complete_global_profile_fence: bool = False,
    full_address_artifact_rebuild: bool = False,
    validated_publication_candidate: ValidatedPublicationCandidate | None = None,
) -> dict[str, Any]:
    """Build one selected dataset bundle and atomically publish its pointers."""
    source_ids = None if require_complete_global_profile_fence and source_ids == [] else source_ids
    if require_complete_global_profile_fence and not (
        monolith_attr("is_provider_directory_publish_target_enabled")(
            publish_artifacts_targets,
            "profile",
        )
    ):
        raise RuntimeError("provider_directory_profile_global_target_required")
    if require_complete_global_profile_fence and _override(_clean_source_id_list)(source_ids):
        raise RuntimeError("provider_directory_profile_global_fence_required")
    from process.provider_directory_published_replacement_followup import publish_dataset_artifacts

    return await publish_dataset_artifacts(
        monolith_module(),
        _override(ProviderDirectoryArtifactPublishRequest)(
            run_id=run_id,
            metrics=metrics,
            source_ids=source_ids,
            publish_corroboration=publish_corroboration,
            publish_artifacts_targets=publish_artifacts_targets,
            full_address_artifact_rebuild=full_address_artifact_rebuild,
        ),
        validated_publication_candidate=validated_publication_candidate,
    )


def _assert_profile_selection_matches_artifact_fence(
    execution: ProviderDirectoryProfileExecution,
    fence: ProviderDirectoryArtifactDatasetFence,
) -> None:
    """Bind the artifact scope to every authoritative proof pair exactly."""

    expected_pairs = [
        (
            pair["source_id"],
            pair["endpoint_id"],
            pair["dataset_id"],
            pair["dataset_hash"],
            pair["acquisition_root_run_id"],
            pair["publication_status"],
            pair["is_current"],
        )
        for pair in execution.attestation.pairs
    ]
    actual_pairs = sorted(
        (
            dataset.source_id,
            dataset.endpoint_id,
            dataset.dataset_id,
            dataset.dataset_hash,
            dataset.evidence_run_id,
            dataset.status,
            dataset.is_current,
        )
        for dataset in fence.datasets
    )
    if expected_pairs != actual_pairs:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_selection_fence_changed")


def _provider_directory_global_profile_followup(
    *,
    source_id: str,
    dataset_id: str,
    parent_run_id: str,
) -> dict[str, Any]:
    """Return the source-local descriptor consumed by global orchestration."""

    from process.provider_directory_global_profile_followup_contract import (
        build_provider_directory_global_profile_followup,
    )

    return build_provider_directory_global_profile_followup(
        source_id=source_id,
        dataset_id=dataset_id,
        parent_run_id=parent_run_id,
    )


def _provider_directory_dataset_followup(
    *,
    source_id: str,
    endpoint_id: str,
    dataset_id: str,
    dataset_hash: str,
    parent_run_id: str,
) -> dict[str, Any]:
    """Describe the source-local serving work required after publication."""

    return {
        "version": 1,
        "status": "required",
        "kind": "provider_directory_dataset_publication",
        "intent": "ensure_address_overlay_then_unified_address",
        "importer": "provider-directory-fhir",
        "source_id": source_id,
        "endpoint_id": endpoint_id,
        "dataset_id": dataset_id,
        "dataset_hash": dataset_hash,
        "parent_run_id": parent_run_id,
        "idempotency_key": "provider-directory-dataset-followup:" + dataset_id,
        "triggered_by": "pd_dataset_followup",
    }


async def _current_profile_dataset_map(source_id: str) -> dict[str, Any]:
    """Read the current logical dataset within one repeatable selection snapshot."""
    return await monolith_override("named_source_editions", named_source_editions).current_profile_dataset_map(
        monolith_module(), source_id
    )


async def _source_local_dataset_followup_if_current(
    *,
    source_ids: list[str],
    expected_acquisition_root_run_id: str | None,
) -> dict[str, Any] | None:
    """Return a follow-up only for one exact current published dataset."""

    if len(source_ids) != 1:
        return None
    source_id = source_ids[0]
    dataset_fence = await _override(_resolve_provider_directory_artifact_datasets)(
        [source_id],
        should_select_validated_candidates=False,
    )
    if len(dataset_fence.datasets) != 1:
        return None
    dataset = dataset_fence.datasets[0]
    acquisition_root_run_id = monolith_attr("_clean_text")(dataset.evidence_run_id)
    expected_root_run_id = expected_acquisition_root_run_id or acquisition_root_run_id
    if (
        expected_root_run_id is None
        or acquisition_root_run_id != expected_root_run_id
        or dataset.source_id != source_id
        or dataset.status != monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
        or dataset.is_current is not True
    ):
        return None
    endpoint_id = monolith_attr("_clean_text")(dataset.endpoint_id)
    dataset_id = monolith_attr("_clean_text")(dataset.dataset_id)
    dataset_hash = monolith_attr("_clean_text")(dataset.dataset_hash)
    if endpoint_id is None or dataset_id is None or dataset_hash is None:
        return None
    followup = _override(_provider_directory_dataset_followup)(
        source_id=source_id,
        endpoint_id=endpoint_id,
        dataset_id=dataset_id,
        dataset_hash=dataset_hash,
        parent_run_id=expected_root_run_id,
    )
    from process import provider_directory_network_snapshot_scope as network_scope

    return await network_scope.followup_scope_metadata(monolith_module(), dataset, followup)


def _has_dataset_publication_followup_trigger(
    metrics: Mapping[str, Any],
    source_ids: list[str],
    importable_sources: list[dict[str, Any]],
) -> bool:
    """Recognize only a completed atomic source-dataset publication path."""

    if len(source_ids) != 1 or len(importable_sources) != 1:
        return False
    if metrics.get("publish_source_dataset_only") is True:
        return True
    resource_fetch_stats = metrics.get("resource_fetch_stats")
    if isinstance(resource_fetch_stats, _override(Mapping)) and any(
        isinstance(resource_stats, _override(Mapping))
        and type(resource_stats.get("official_provider_file_sources")) is int
        and resource_stats["official_provider_file_sources"] == 1
        and type(resource_stats.get("collection_complete_sources")) is int
        and resource_stats["collection_complete_sources"] == 1
        for resource_stats in resource_fetch_stats.values()
    ):
        return True
    dataset_ids = metrics.get("artifact_dataset_ids")
    evidence_run_ids = metrics.get("artifact_dataset_evidence_run_ids")
    return bool(
        isinstance(dataset_ids, list)
        and len(dataset_ids) == 1
        and monolith_attr("_clean_text")(dataset_ids[0]) is not None
        and isinstance(evidence_run_ids, list)
        and len(evidence_run_ids) == 1
        and monolith_attr("_clean_text")(evidence_run_ids[0]) is not None
    )


def _is_expected_profile_followup_dataset(
    dataset_state_map: Mapping[str, Any],
    *,
    source_id: str,
    expected_acquisition_root_run_id: str,
) -> bool:
    acquisition_root_run_id = monolith_attr("_clean_text")(dataset_state_map.get("acquisition_root_run_id"))
    publication_metadata = monolith_attr("_json_object")(dataset_state_map.get("publication_metadata_json"))
    publication_source_ids = _override(_clean_source_id_list)(publication_metadata.get("source_ids"))
    return not (
        monolith_attr("_clean_text")(dataset_state_map.get("dataset_id")) is None
        or acquisition_root_run_id != expected_acquisition_root_run_id
        or monolith_attr("_clean_text")(dataset_state_map.get("dataset_hash")) is None
        or source_id not in publication_source_ids
        or monolith_attr("_clean_text")(dataset_state_map.get("status"))
        != monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
        or dataset_state_map.get("is_current") is not True
        or dataset_state_map.get("superseded_at") is not None
    )


async def _source_local_profile_followup_if_current(
    *,
    source_ids: list[str],
    expected_acquisition_root_run_id: str | None,
) -> dict[str, Any] | None:
    """Describe only an exact source-local dataset that is now current."""

    if (
        len(source_ids) != 1
        or expected_acquisition_root_run_id is None
        or source_ids[0]
        not in set(monolith_override("profile_artifact", profile_artifact).configured_profile_source_ids())
    ):
        return None
    source_id = source_ids[0]
    dataset_state_map = await _override(_current_profile_dataset_map)(source_id)
    if not _override(_is_expected_profile_followup_dataset)(
        dataset_state_map,
        source_id=source_id,
        expected_acquisition_root_run_id=expected_acquisition_root_run_id,
    ):
        return None
    return _override(_provider_directory_global_profile_followup)(
        source_id=source_id,
        dataset_id=str(dataset_state_map["dataset_id"]),
        parent_run_id=expected_acquisition_root_run_id,
    )


async def _attested_profile_publication_fence(
    *,
    run_id: str | None,
    metrics: dict[str, Any],
    execution: ProviderDirectoryProfileExecution,
    source_ids: list[str],
) -> ProviderDirectoryArtifactDatasetFence:
    if execution.attestation.operation == "purge":
        return _override(ProviderDirectoryArtifactDatasetFence)(())
    return await _override(_prepare_artifact_publication_fence)(
        source_ids,
        run_id=run_id,
        metrics=metrics,
        publish_artifacts_targets={"profile"},
        publish_corroboration=False,
        should_select_validated_candidates=False,
    )


def _attach_profile_selection_result(
    execution: ProviderDirectoryProfileExecution,
    published_metrics_by_name: dict[str, Any],
) -> None:
    profile_metrics = published_metrics_by_name.get("profile")
    if not isinstance(profile_metrics, dict):
        raise RuntimeError("provider_directory_profile_selection_result_missing")
    profile_generation_id = monolith_attr("_clean_text")(profile_metrics.get("generation_id"))
    profile_as_of = monolith_attr("_clean_text")(profile_metrics.get("profile_as_of"))
    if profile_generation_id is None:
        raise RuntimeError("provider_directory_profile_selection_generation_missing")
    if profile_as_of is None:
        raise RuntimeError("provider_directory_profile_selection_as_of_missing")
    profile_rows = int(profile_metrics.get("profile_rows") or 0)
    evidence_rows = int(profile_metrics.get("evidence_rows") or 0)
    selected_evidence_rows = int(profile_metrics.get("selected_evidence_rows") or 0)
    if evidence_rows != selected_evidence_rows:
        raise RuntimeError("provider_directory_profile_selection_evidence_scope_incomplete")
    published_metrics_by_name[monolith_override("PROFILE_SELECTION_RESULT_METRIC", PROFILE_SELECTION_RESULT_METRIC)] = (
        _override(profile_selection_result)(
            execution,
            profile_generation_id=profile_generation_id,
            profile_as_of=profile_as_of,
            profile_rows=profile_rows,
            profile_source_evidence_rows=evidence_rows,
        )
    )


async def _provider_directory_profile_replay_publish_metrics(
    metrics: dict[str, Any],
    fence: ProviderDirectoryArtifactDatasetFence,
    profile_metrics: dict[str, Any],
) -> dict[str, Any]:
    published_metrics_by_name = dict(metrics)
    published_metrics_by_name["profile"] = profile_metrics
    published_metrics_by_name["artifact_dataset_ids"] = sorted({dataset.dataset_id for dataset in fence.datasets})
    published_metrics_by_name["artifact_dataset_evidence_run_ids"] = sorted(
        {dataset.evidence_run_id for dataset in fence.datasets}
    )
    return await _override(_record_artifact_promotion_metrics)(
        fence,
        published_metrics_by_name,
        0,
    )


async def _publish_attested_provider_directory_profile_build(
    *,
    run_id: str | None,
    control_run_id: str | None,
    metrics: dict[str, Any],
    execution: ProviderDirectoryProfileExecution,
    fence: ProviderDirectoryArtifactDatasetFence,
    source_ids: list[str],
) -> dict[str, Any]:
    """Publish a profile build only while its attestation remains current."""
    if run_id is None:
        raise RuntimeError("provider_directory_profile_capacity_run_id_invalid")
    async with _override(suppress_control_run_heartbeat_persistence)(run_id):
        publish_targets = {"profile"}
        artifact_resource_types = _override(_provider_directory_artifact_resource_types)(
            publish_targets,
            publish_corroboration=False,
        )
        resource_fence = await _override(_provider_directory_profile_resource_scope_fence)(
            fence,
            publish_targets,
        )
        if execution.attestation.operation == "publish":
            await monolith_attr("_assert_no_provider_directory_resource_id_npi_backfill_candidates")(
                monolith_attr("_schema")(),
                source_ids,
            )
        capacity_admission = await monolith_attr("_admit_provider_directory_profile_capacity")(
            run_id=run_id,
            control_run_id=control_run_id,
            execution=execution,
            fence=fence,
            resource_fence=resource_fence,
            artifact_resource_types=artifact_resource_types,
        )
        capacity_token = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").set(capacity_admission)
        try:
            return await _override(_publish_artifact_bundle_from_fence)(
                fence,
                _override(ProviderDirectoryArtifactPublishRequest)(
                    run_id=run_id,
                    metrics=metrics,
                    source_ids=source_ids,
                    publish_corroboration=False,
                    publish_artifacts_targets=publish_targets,
                ),
                artifact_resource_types=artifact_resource_types,
                resource_fence=resource_fence,
            )
        finally:
            monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").reset(capacity_token)


async def _publish_attested_provider_directory_profile(
    *,
    run_id: str | None,
    control_run_id: str | None,
    metrics: dict[str, Any],
    execution: ProviderDirectoryProfileExecution,
    registry_source_invocation=None,
) -> dict[str, Any]:
    """Stage and atomically publish or purge one proof-bound global Profile."""
    from process.provider_directory_cms_replay import replay_committed_cms_profile

    historical = await replay_committed_cms_profile(
        monolith_module(),
        run_id=run_id,
        control_run_id=control_run_id,
        execution=execution,
        metrics=metrics,
    )
    if historical is not None:
        return historical
    return await _override(_publish_current_attested_provider_directory_profile)(
        run_id=run_id,
        control_run_id=control_run_id,
        metrics=metrics,
        execution=execution,
        registry_source_invocation=registry_source_invocation,
    )


async def _publish_current_attested_provider_directory_profile(
    *,
    run_id: str | None,
    control_run_id: str | None,
    metrics: dict[str, Any],
    execution: ProviderDirectoryProfileExecution,
    registry_source_invocation=None,
) -> dict[str, Any]:
    """Validate the current selection before replaying or preparing its publication."""
    from process.provider_directory_cms_serving import publish_current_attested_profile

    return await publish_current_attested_profile(
        monolith_module(),
        run_id=run_id,
        control_run_id=control_run_id,
        metrics=metrics,
        execution=execution,
        registry_source_invocation=registry_source_invocation,
    )


async def _publish_selected_provider_directory_artifacts(
    *,
    run_id: str | None,
    metrics: dict[str, Any],
    source_ids: list[str],
    seen_table: str | None,
    publish_after_acquisition: bool,
    publish_corroboration: bool,
    publish_artifacts_targets: set[str] | None,
) -> dict[str, Any]:
    if publish_after_acquisition:
        return await _override(_publish_provider_directory_dataset_artifacts)(
            run_id=run_id,
            metrics=metrics,
            source_ids=source_ids,
            publish_corroboration=publish_corroboration,
            publish_artifacts_targets=publish_artifacts_targets,
        )
    return await _override(_publish_provider_directory_artifacts)(
        _override(ProviderDirectoryArtifactPublishRequest)(
            run_id=run_id,
            metrics=metrics,
            seen_table=seen_table,
            address_key_run_id=run_id,
            publish_scope_run_id=run_id,
            source_ids=source_ids,
            publish_corroboration=publish_corroboration,
            publish_artifacts_targets=publish_artifacts_targets,
        )
    )

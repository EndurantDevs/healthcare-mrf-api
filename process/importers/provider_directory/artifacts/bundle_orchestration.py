# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publication fence preparation, candidate completeness assertions, and retry cleanup."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import Any

from db.models import ProviderDirectoryEndpointDataset, db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_initial as profile_initial
from process.importers.provider_directory.artifacts.bundle_cutover import ProviderDirectoryArtifactBundle
from process.importers.provider_directory.artifacts.dataset_resolution import (
    _assert_provider_directory_artifact_target_dependencies,
    _provider_directory_dataset_artifact_targets,
    _resolve_provider_directory_artifact_datasets,
)
from process.importers.provider_directory.artifacts.dataset_serving_rebuild import (
    _publish_current_dataset_relation_artifacts,
)
from process.importers.provider_directory.artifacts.fence_verification import (
    _verify_provider_directory_artifact_dataset_fence,
)
from process.importers.provider_directory.artifacts.profile_delta_receipt import (
    _refresh_provider_directory_profile_delta_metrics,
)
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.ingestion import _pagination_checkpoint_table_ref
from process.importers.provider_directory.projection import _has_provider_directory_profile_artifacts
from process.importers.provider_directory.publication import (
    ENDPOINT_DATASET_PUBLISHED,
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDatasetFence,
    ProviderDirectoryArtifactPublishRequest,
    ProviderDirectoryPreparedArtifactStage,
    ProviderDirectoryPreparedProfileDelta,
)
from process.provider_directory_validated_publication_contract import ValidatedPublicationCandidate

__all__ = (
    "_CANDIDATE_ARTIFACT_METRIC_BY_TARGET",
    "_artifact_fence_selection_identity",
    "_assert_artifact_fence_selection_unchanged",
    "_assert_candidate_artifact_bundle_complete",
    "_assert_candidate_artifact_metrics_complete",
    "_assert_candidate_artifact_stage_relations_complete",
    "_assert_cms_npd_dedicated_candidate_promotion",
    "_attach_artifact_fence_metrics",
    "_bind_validated_publication_candidate",
    "_candidate_artifact_deferred_relations",
    "_candidate_artifact_skip_reason",
    "_clear_promoted_endpoint_dataset_retry_state",
    "_collect_provider_directory_artifact_stage",
    "_delete_endpoint_dataset_retry_state",
    "_locked_finalized_retry_cleanup_dataset_ids",
    "_normalize_provider_directory_artifact_stages",
    "_prepare_artifact_bundle_from_fence",
    "_prepare_artifact_publication_fence",
    "_provider_directory_profile_resource_scope_fence",
    "_publish_artifact_bundle_from_fence",
    "_record_artifact_promotion_metrics",
    "_refresh_bundle_profile_delta_metrics",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _artifact_fence_selection_identity(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> tuple[Any, ...]:
    """Return immutable selection fields that relation-proof refresh may not alter."""
    return (
        fence.should_select_validated_candidates,
        fence.validated_publication_candidate,
        tuple(
            sorted(
                (
                    dataset.source_id,
                    dataset.endpoint_id,
                    dataset.dataset_id,
                    dataset.evidence_run_id,
                    dataset.selected_resources,
                    dataset.artifact_resources,
                    dataset.expected_resources,
                    dataset.recorded_expected_resources,
                    dataset.status,
                    dataset.is_current,
                    dataset.previous_dataset_id,
                    dataset.expected_incumbent_dataset_id,
                    dataset.promote_on_cutover,
                    dataset.dataset_hash,
                    dataset.resource_count,
                    dataset.validated_at,
                    dataset.published_at,
                )
                for dataset in fence.datasets
            )
        ),
    )


def _assert_artifact_fence_selection_unchanged(
    expected_fence: ProviderDirectoryArtifactDatasetFence,
    refreshed_fence: ProviderDirectoryArtifactDatasetFence,
) -> None:
    if _override(_artifact_fence_selection_identity)(expected_fence) != _override(_artifact_fence_selection_identity)(
        refreshed_fence
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_dataset_selection_changed")


async def _bind_validated_publication_candidate(
    fence: ProviderDirectoryArtifactDatasetFence,
    candidate: ValidatedPublicationCandidate | None,
) -> ProviderDirectoryArtifactDatasetFence:
    if candidate is None:
        return fence
    bound_fence = _override(replace)(
        fence,
        validated_publication_candidate=candidate,
    )
    await _override(_verify_provider_directory_artifact_dataset_fence)(bound_fence)
    return bound_fence


async def _prepare_artifact_publication_fence(
    source_ids: list[str] | tuple[str, ...] | None,
    *,
    run_id: str | None,
    metrics: dict[str, Any],
    publish_artifacts_targets: set[str] | None,
    publish_corroboration: bool,
    should_select_validated_candidates: bool,
    validated_publication_candidate: ValidatedPublicationCandidate | None = None,
) -> ProviderDirectoryArtifactDatasetFence:
    from process.provider_directory_generic_source_artifacts import require_overlay_followup_fence

    fence = await _override(_resolve_provider_directory_artifact_datasets)(
        source_ids,
        should_select_validated_candidates=should_select_validated_candidates,
    )
    require_overlay_followup_fence(monolith_module(), fence, metrics)
    _override(_assert_cms_npd_dedicated_candidate_promotion)(fence)
    if any(dataset.source_id == "cms-npd" for dataset in fence.datasets) and monolith_attr(
        "is_provider_directory_publish_target_enabled"
    )(publish_artifacts_targets, "location_archive"):
        raise RuntimeError("cms_archive_admitted_publication_required")
    fence = await _override(_bind_validated_publication_candidate)(
        fence,
        validated_publication_candidate,
    )
    _override(_assert_provider_directory_artifact_target_dependencies)(
        fence,
        publish_artifacts_targets=publish_artifacts_targets,
        publish_corroboration=publish_corroboration,
    )
    await _override(_publish_current_dataset_relation_artifacts)(
        fence,
        run_id=run_id,
        metrics=metrics,
        publish_artifacts_targets=publish_artifacts_targets,
    )
    refreshed_fence = await _override(_resolve_provider_directory_artifact_datasets)(
        source_ids,
        should_select_validated_candidates=should_select_validated_candidates,
    )
    _override(_assert_cms_npd_dedicated_candidate_promotion)(refreshed_fence)
    refreshed_fence = await _override(_bind_validated_publication_candidate)(
        refreshed_fence,
        validated_publication_candidate,
    )
    _override(_assert_artifact_fence_selection_unchanged)(fence, refreshed_fence)
    return refreshed_fence


def _assert_cms_npd_dedicated_candidate_promotion(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> None:
    """Reserve CMS candidate cutover for the retained-release verifier."""

    if any(dataset.source_id == "cms-npd" for dataset in fence.promotion_datasets):
        raise RuntimeError("cms_npd_verified_publication_required")


_CANDIDATE_ARTIFACT_METRIC_BY_TARGET = {
    "dataset_network_plan": "dataset_network_plan",
    "dataset_affiliation_organization": ("dataset_affiliation_organization"),
    "location_contacts": "location_contacts_backfilled",
    "location_coordinates": "location_coordinates_backfilled",
    "resource_id_npis": "resource_id_npis_backfilled",
    "location_address_keys": "location_address_keys_stamped",
    "location_archive": "location_archive",
    "address_overlay": "address_overlay",
    "profile": "profile",
    "network_catalog": "network_catalog",
}


def _candidate_artifact_skip_reason(value: Any) -> str | None:
    if not isinstance(value, dict) or value.get("skipped") is not True:
        return None
    return monolith_attr("_clean_text")(value.get("reason")) or "unspecified"


def _candidate_artifact_deferred_relations(
    enabled_targets: set[str],
    publish_metrics_by_name: dict[str, Any],
) -> set[str]:
    relations: set[str] = set()
    if "address_overlay" in enabled_targets:
        relations.add(
            monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
        )
    if (
        "profile" in enabled_targets
        and _override(_candidate_artifact_skip_reason)(publish_metrics_by_name.get("profile")) is None
    ):
        relations.update(
            {
                monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
                monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
            }
        )
    if "network_catalog" in enabled_targets:
        relations.add(monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE"))
    if "corroboration" in enabled_targets:
        relations.add(monolith_attr("PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_VIEW"))
    return relations


def _assert_candidate_artifact_metrics_complete(
    enabled_targets: set[str],
    publish_metrics_by_name: dict[str, Any],
    *,
    allow_no_profile_sources: bool = True,
) -> None:
    for artifact_target_name in sorted(enabled_targets - {"corroboration"}):
        metric_name = monolith_override(
            "_CANDIDATE_ARTIFACT_METRIC_BY_TARGET", _CANDIDATE_ARTIFACT_METRIC_BY_TARGET
        ).get(artifact_target_name)
        if metric_name is None or metric_name not in publish_metrics_by_name:
            raise RuntimeError("provider_directory_candidate_artifact_metric_missing:" + artifact_target_name)
        skip_reason = _override(_candidate_artifact_skip_reason)(publish_metrics_by_name[metric_name])
        if skip_reason is None:
            continue
        if (
            artifact_target_name == "profile"
            and skip_reason == "no_profile_enabled_sources_in_scope"
            and allow_no_profile_sources
        ):
            continue
        raise RuntimeError(f"provider_directory_candidate_artifact_skipped:{artifact_target_name}:{skip_reason}")
    if (
        "corroboration" in enabled_targets
        and publish_metrics_by_name.get("ptg_corroboration_view_published") is not True
    ):
        raise RuntimeError("provider_directory_candidate_artifact_skipped:corroboration")


def _assert_candidate_artifact_stage_relations_complete(
    enabled_targets: set[str],
    publish_metrics_by_name: dict[str, Any],
    artifact_bundle: ProviderDirectoryArtifactBundle,
) -> None:
    expected_relations = _override(_candidate_artifact_deferred_relations)(
        enabled_targets,
        publish_metrics_by_name,
    )
    actual_relations = artifact_bundle.target_relations
    if actual_relations != expected_relations:
        missing_relations = sorted(expected_relations - actual_relations)
        unexpected_relations = sorted(actual_relations - expected_relations)
        raise RuntimeError(
            "provider_directory_candidate_artifact_bundle_incomplete:"
            f"missing={','.join(missing_relations) or '-'}:"
            f"unexpected={','.join(unexpected_relations) or '-'}"
        )


def _assert_candidate_artifact_bundle_complete(
    fence: ProviderDirectoryArtifactDatasetFence,
    publish_metrics_by_name: dict[str, Any],
    artifact_bundle: ProviderDirectoryArtifactBundle,
    *,
    publish_corroboration: bool,
    publish_artifacts_targets: set[str] | None,
) -> None:
    """Fail closed before a validated dataset can outpace its serving bundle."""
    has_cms = any(dataset.source_id == "cms-npd" for dataset in fence.datasets)
    if not fence.promotion_datasets and not has_cms:
        return
    enabled_targets = set(
        _override(_provider_directory_dataset_artifact_targets)(
            publish_artifacts_targets,
            publish_corroboration=publish_corroboration,
        )
    )
    _override(_assert_candidate_artifact_metrics_complete)(
        enabled_targets,
        publish_metrics_by_name,
        allow_no_profile_sources=not has_cms,
    )
    if has_cms and "location_archive" in enabled_targets:
        from process.provider_directory_cms_archive import PreparedArchiveDelta

        if not isinstance(artifact_bundle.archive_delta, PreparedArchiveDelta):
            raise RuntimeError("provider_directory_candidate_archive_preparation_missing")
    _override(_assert_candidate_artifact_stage_relations_complete)(
        enabled_targets,
        publish_metrics_by_name,
        artifact_bundle,
    )


async def _record_artifact_promotion_metrics(
    fence: ProviderDirectoryArtifactDatasetFence,
    publish_metrics_by_name: dict[str, Any],
    promoted_stage_count: int,
) -> dict[str, Any]:
    """Record pointer promotion and best-effort retry-state cleanup."""
    promoted_dataset_ids = (
        sorted({dataset.dataset_id for dataset in fence.promotion_datasets}) if promoted_stage_count > 0 else []
    )
    publish_metrics_by_name["artifact_promoted_dataset_ids"] = promoted_dataset_ids
    retry_cleanup_expected_ids = promoted_dataset_ids if fence.should_select_validated_candidates else []
    retry_cleanup_cleared_ids = (
        await _override(_clear_promoted_endpoint_dataset_retry_state)(retry_cleanup_expected_ids)
        if retry_cleanup_expected_ids
        else []
    )
    publish_metrics_by_name["artifact_retry_state_cleared_dataset_ids"] = retry_cleanup_cleared_ids
    publish_metrics_by_name["artifact_retry_state_pending_dataset_ids"] = sorted(
        set(retry_cleanup_expected_ids) - set(retry_cleanup_cleared_ids)
    )
    return publish_metrics_by_name


async def _provider_directory_profile_resource_scope_fence(
    fence: ProviderDirectoryArtifactDatasetFence,
    publish_artifacts_targets: set[str] | None,
) -> ProviderDirectoryArtifactDatasetFence:
    """Narrow typed-resource scratch to changed Profile sources only."""

    execution = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get()
    if monolith_override("profile_initial", profile_initial).requested(monolith_module()):
        return fence
    if (
        execution is None
        or publish_artifacts_targets != {"profile"}
        or not await _override(_has_provider_directory_profile_artifacts)(monolith_attr("_schema")())
    ):
        return fence
    desired_source_vector = monolith_attr("_provider_directory_profile_source_vector")(
        (
            str(pair["source_id"]),
            str(pair["dataset_id"]),
        )
        for pair in execution.attestation.pairs
    )
    (
        _selected_source_ids,
        _retained_source_ids,
        desired_source_contexts,
    ) = await monolith_attr("_provider_directory_profile_scope_source_ids")(
        monolith_attr("_schema")(),
        {source_id for source_id, _dataset_id in desired_source_vector},
    )
    desired_source_context_vector = monolith_attr("_provider_directory_profile_source_context_vector")(
        desired_source_contexts
    )
    serving_state = await monolith_attr("_provider_directory_profile_delta_serving_state")(
        monolith_attr("_schema")(),
        allow_adoption=False,
    )
    refresh_source_ids, _removed_source_ids = monolith_attr("_provider_directory_profile_delta_sources")(
        serving_state,
        desired_source_vector,
        desired_source_context_vector,
    )
    refresh_source_id_set = set(refresh_source_ids)
    return _override(ProviderDirectoryArtifactDatasetFence)(
        datasets=tuple(dataset for dataset in fence.datasets if dataset.source_id in refresh_source_id_set),
        should_select_validated_candidates=(fence.should_select_validated_candidates),
    )


def _attach_artifact_fence_metrics(
    metrics: dict[str, Any],
    fence: ProviderDirectoryArtifactDatasetFence,
) -> None:
    """Attach immutable dataset lineage to one publication metric set."""
    metrics["artifact_dataset_ids"] = sorted({dataset.dataset_id for dataset in fence.datasets})
    metrics["artifact_dataset_evidence_run_ids"] = sorted({dataset.evidence_run_id for dataset in fence.datasets})


async def _refresh_bundle_profile_delta_metrics(
    artifact_bundle: ProviderDirectoryArtifactBundle,
    publish_metrics: Mapping[str, Any],
) -> None:
    """Replace staged profile estimates after a committed source delta."""
    if artifact_bundle.profile_delta is None:
        return
    profile_metrics = publish_metrics.get("profile")
    if not isinstance(profile_metrics, dict):
        raise RuntimeError("provider_directory_profile_metrics_missing")
    await _override(_refresh_provider_directory_profile_delta_metrics)(
        profile_metrics,
        artifact_bundle.profile_delta,
    )


@contextlib.asynccontextmanager
async def _prepare_artifact_bundle_from_fence(
    fence: ProviderDirectoryArtifactDatasetFence,
    request: ProviderDirectoryArtifactPublishRequest,
    *,
    artifact_resource_types: frozenset[str],
    resource_fence: ProviderDirectoryArtifactDatasetFence | None = None,
) -> Any:
    """Keep an immutable serving bundle staged until its owner publishes it."""
    from process.provider_directory_artifact_bundle_preparation import prepare_artifact_bundle
    from process.provider_directory_profile_control_maintenance import release_before_cutover

    async with prepare_artifact_bundle(
        monolith_module(),
        fence,
        request,
        artifact_resource_types=artifact_resource_types,
        resource_fence=resource_fence,
    ) as prepared:
        await release_before_cutover(monolith_module())
        yield prepared


async def _publish_artifact_bundle_from_fence(
    fence: ProviderDirectoryArtifactDatasetFence,
    request: ProviderDirectoryArtifactPublishRequest,
    *,
    artifact_resource_types: frozenset[str],
    resource_fence: ProviderDirectoryArtifactDatasetFence | None = None,
) -> dict[str, Any]:
    """Build one immutable serving bundle and publish it behind its fence."""
    from process.provider_directory_generic_source_artifacts import publish_bundle

    return await publish_bundle(
        monolith_module(),
        fence,
        request,
        artifact_resource_types=artifact_resource_types,
        resource_fence=resource_fence,
    )


def _normalize_provider_directory_artifact_stages(
    raw_stages: Any,
) -> tuple[ProviderDirectoryPreparedArtifactStage, ...] | None:
    stages = (raw_stages,) if isinstance(raw_stages, _override(ProviderDirectoryPreparedArtifactStage)) else raw_stages
    if (
        isinstance(stages, (list, tuple))
        and stages
        and all(isinstance(stage, _override(ProviderDirectoryPreparedArtifactStage)) for stage in stages)
    ):
        return tuple(stages)
    return None


def _collect_provider_directory_artifact_stage(
    publish_result: Any,
    artifact_bundle: ProviderDirectoryArtifactBundle | None,
) -> dict[str, Any]:
    """Register a deferred stage and return its serializable metrics."""
    if isinstance(publish_result, dict):
        return publish_result
    if artifact_bundle is not None and isinstance(publish_result, tuple) and len(publish_result) == 2:
        metrics, raw_stages = publish_result
        if isinstance(metrics, dict) and isinstance(
            raw_stages,
            _override(ProviderDirectoryPreparedProfileDelta),
        ):
            artifact_bundle.add_profile_delta(raw_stages)
            return metrics
        stages = _override(_normalize_provider_directory_artifact_stages)(raw_stages)
        if isinstance(metrics, dict) and stages is not None:
            for stage in stages:
                artifact_bundle.add(stage)
            return metrics
    raise RuntimeError("provider_directory_artifact_stage_result_invalid")


async def _locked_finalized_retry_cleanup_dataset_ids(
    selected_dataset_ids: list[str],
) -> list[str]:
    finalized_rows = await monolith_override("db", db).all(
        f"""
        SELECT dataset_id
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), _override(ProviderDirectoryEndpointDataset).__tablename__)}
         WHERE dataset_id = ANY(CAST(:dataset_ids AS varchar[]))
           AND status = ANY(CAST(:finalized_statuses AS varchar[]))
         ORDER BY dataset_id
         FOR UPDATE;
        """,
        dataset_ids=selected_dataset_ids,
        finalized_statuses=[
            monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED),
            monolith_attr("ENDPOINT_DATASET_SUPERSEDED"),
        ],
    )
    return sorted(
        dataset_id
        for finalized_row in finalized_rows
        if (
            dataset_id := monolith_attr("_clean_text")(
                monolith_attr("_pagination_checkpoint_row_mapping")(finalized_row).get("dataset_id")
            )
        )
    )


async def _delete_endpoint_dataset_retry_state(selected_dataset_ids: list[str]) -> None:
    """Inputs were dropped atomically on attach; only low-volume cursors remain."""
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(monolith_override("db", db)):
        from process.provider_directory_generic_source_adapters import require_source_transaction

        require_source_transaction()
        await monolith_override("db", db).status(
            f"DELETE FROM {_override(_pagination_checkpoint_table_ref)()} WHERE dataset_id = ANY(CAST(:dataset_ids AS varchar[]));",
            dataset_ids=selected_dataset_ids,
        )


async def _clear_promoted_endpoint_dataset_retry_state(
    dataset_ids: Iterable[str],
) -> list[str]:
    """Atomically clear exact finalized datasets, including transaction-exit failures."""
    from process.provider_directory_generic_source_policy import source_transaction

    selected_dataset_ids = sorted(
        {
            cleaned_dataset_id
            for dataset_id in dataset_ids
            if (cleaned_dataset_id := monolith_attr("_clean_text")(dataset_id))
        }
    )
    if not selected_dataset_ids:
        return []
    try:
        async with source_transaction(monolith_override("db", db)):
            async with monolith_override("asyncio", asyncio).timeout(
                monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_TRANSACTION_TIMEOUT_SECONDS")
            ):
                await monolith_override("db", db).status(
                    f"SET LOCAL lock_timeout = '{monolith_attr('PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT')}';"
                )
                await monolith_override("db", db).status(
                    f"SET LOCAL statement_timeout = '{monolith_attr('PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_STATEMENT_TIMEOUT')}';"
                )
                finalized_dataset_ids = await _override(_locked_finalized_retry_cleanup_dataset_ids)(
                    selected_dataset_ids
                )
                if finalized_dataset_ids != selected_dataset_ids:
                    return []
                await _override(_delete_endpoint_dataset_retry_state)(selected_dataset_ids)
    except Exception:
        monolith_logger().warning(
            "Provider Directory retry-state cleanup remains pending for %s",
            ",".join(selected_dataset_ids),
            exc_info=True,
        )
        return []
    return selected_dataset_ids

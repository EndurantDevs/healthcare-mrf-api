# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Early-return orchestration modes and seed catalog resolution."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from process import provider_directory_serving_recovery as serving_recovery
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import monolith_attr, monolith_logger, monolith_override
from process.importers.provider_directory.orchestration.dataset_rehydrate import (
    _run_provider_directory_dataset_rehydrate,
)
from process.importers.provider_directory.orchestration.run_models import _OrchestrationRunConfig

__all__ = (
    "_ResolvedSeedCatalog",
    "_cleanup_seed_tempdirs",
    "_dispatch_post_seen_early_mode",
    "_dispatch_pre_seen_early_mode",
    "_resolve_seed_catalog_rows",
)


@dataclass
class _ResolvedSeedCatalog:
    """Resolved seed rows, supplemental catalog metrics, and temporary directories."""

    directory_adapter: Any
    seed_rows: list[dict[str, Any]]
    tmpdir: Any
    retest_tmpdir: Any
    retest_path: Any
    supplemental_retest_seed_rows: list[dict[str, Any]]
    supplemental_catalog_seed_rows: list[dict[str, Any]]
    supplemental_catalog_metric_by_name: dict[str, Any]


def _cleanup_seed_tempdirs(
    tmpdir: Any,
    retest_tmpdir: Any,
    *,
    preserve_active_error: bool,
) -> None:
    """Clean up temporary seed directories independently without masking an active error."""
    first_error: BaseException | None = None
    for candidate_dir in (tmpdir, retest_tmpdir):
        if candidate_dir is None:
            continue
        try:
            candidate_dir.cleanup()
        except BaseException as cleanup_error:
            if preserve_active_error:
                monolith_logger().warning("Failed to clean Provider Directory seed tempdir", exc_info=True)
            elif first_error is None:
                first_error = cleanup_error
            else:
                monolith_logger().warning("Failed to clean secondary Provider Directory seed tempdir", exc_info=True)
    if first_error is not None:
        raise first_error


async def _run_dataset_followup_only(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
) -> dict[str, Any]:
    incompatible_mode_by_name = {
        "canonical_backfill_only": config.canonical_backfill_only,
        "contact_backfill_only": config.contact_backfill_only,
        "dataset_rehydrate_only": bool(config.task.get("dataset_rehydrate_only")),
        "import_resources": config.import_resources,
        "publish_after_acquisition": config.publish_after_acquisition,
        "publish_artifacts": config.should_publish_artifacts,
        "publish_artifacts_only": config.publish_artifacts_only,
        "seed_only": config.seed_only,
    }
    if len(config.requested_source_ids) != 1 or any(incompatible_mode_by_name.values()):
        raise ValueError("provider_directory_dataset_followup_replay_scope_invalid")
    dataset_followup = await monolith_attr("_source_local_dataset_followup_if_current")(
        source_ids=config.requested_source_ids,
        expected_acquisition_root_run_id=None,
    )
    if dataset_followup is None:
        raise RuntimeError("provider_directory_dataset_followup_current_dataset_missing")
    metrics_by_key = {
        "dataset_followup_only": True,
        "source_ids": config.requested_source_ids,
        "dataset_followup": dataset_followup,
    }
    ctx["context"]["audit"] = metrics_by_key
    ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
    return metrics_by_key


async def _run_publish_artifacts_only(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
) -> dict[str, Any]:
    recovery_mod = monolith_override("serving_recovery", serving_recovery)
    publication_source_ids = config.requested_source_ids if config.has_explicit_source_scope else None
    publish_metric_by_name: dict[str, Any] = {
        "publish_artifacts": True,
        "publish_artifacts_only": True,
        "source_ids": config.requested_source_ids,
        **(config.overlay_followup or {}),
        **(
            {recovery_mod.GENERATION_PARAM: config.task[recovery_mod.GENERATION_PARAM]}
            if config.task.get(recovery_mod.GENERATION_PARAM) is not None
            else {}
        ),
    }
    if config.profile_execution is None:
        publish_metric_by_name = await monolith_attr("_publish_provider_directory_dataset_artifacts")(
            run_id=config.run_id,
            metrics=publish_metric_by_name,
            source_ids=publication_source_ids,
            publish_corroboration=config.should_publish_corroboration,
            publish_artifacts_targets=config.publish_artifacts_targets,
            full_address_artifact_rebuild=config.full_address_artifact_rebuild,
            require_complete_global_profile_fence=bool(config.task.get("require_complete_global_profile_fence")),
            validated_publication_candidate=config.validated_publication_candidate,
        )
    else:
        publish_metric_by_name = await monolith_attr("_publish_attested_provider_directory_profile")(
            run_id=config.run_id,
            control_run_id=config.control_run_id,
            metrics=publish_metric_by_name,
            execution=config.profile_execution,
            **(
                {"registry_source_invocation": config.registry_source_invocation}
                if config.registry_source_invocation
                else {}
            ),
        )
    if (
        config.profile_execution is None
        and monolith_attr("_should_select_validated_artifacts")(config.publish_artifacts_targets)
        and len(config.requested_source_ids) == 1
    ):
        dataset_followup = await monolith_attr("_source_local_dataset_followup_if_current")(
            source_ids=config.requested_source_ids,
            expected_acquisition_root_run_id=None,
        )
        if dataset_followup is None:
            raise RuntimeError("provider_directory_dataset_followup_current_dataset_missing")
        publish_metric_by_name["dataset_followup"] = dataset_followup
    ctx["context"]["audit"] = publish_metric_by_name
    ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
    monolith_override("print", print)(
        "PROVIDER_DIRECTORY_ARTIFACT_PUBLISH_DONE\t"
        + monolith_override("json", json).dumps(publish_metric_by_name, sort_keys=True, default=str)
    )
    return publish_metric_by_name


async def _dispatch_pre_seen_early_mode(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
) -> tuple[bool, Any]:
    """Run early-return modes evaluated before seen-stage table resolution (cms-npd, rehydrate)."""
    if (
        "cms-npd" in config.requested_source_ids
        and not config.dataset_rehydrate_only
        and not config.dataset_followup_only
        and not config.publish_artifacts_only
    ):
        if config.requested_source_ids != ["cms-npd"]:
            raise ValueError("cms_npd_requires_exclusive_source_scope")
        from process.provider_directory_cms_npd import run as run_cms_npd

        return True, await run_cms_npd(ctx, config.task, config.run_id)
    if config.dataset_rehydrate_only:
        rehydrate_fn = monolith_override(
            "_run_provider_directory_dataset_rehydrate", _run_provider_directory_dataset_rehydrate
        )
        return True, await rehydrate_fn(ctx, config.task, config.run_id, config.requested_source_ids)
    return False, None


async def _dispatch_post_seen_early_mode(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
) -> tuple[bool, Any]:
    """Run early-return modes evaluated after seen-stage resolution (followup, backfills, publish-only)."""
    if config.dataset_followup_only:
        return True, await _run_dataset_followup_only(ctx, config)
    if config.canonical_backfill_only:
        metrics_by_key = await monolith_attr("backfill_provider_directory_canonical_resources")(
            resources=config.task.get("resources")
        )
        ctx["context"]["audit"] = metrics_by_key
        ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
        return True, metrics_by_key
    if config.contact_backfill_only:
        metrics_by_key = await monolith_attr("backfill_provider_directory_location_contacts")(run_id=config.run_id)
        ctx["context"]["audit"] = metrics_by_key
        ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
        return True, metrics_by_key
    if config.publish_artifacts_only:
        return True, await _run_publish_artifacts_only(ctx, config)
    return False, None


def _resolve_primary_seed_rows(
    config: _OrchestrationRunConfig,
    directory_adapter: Any,
) -> tuple[list[dict[str, Any]], Any]:
    task = config.task
    if directory_adapter is not None:
        monolith_override("source_selection", source_selection).require_directory_task(
            directory_adapter, task, test_mode=config.test_mode
        )
        return [], None
    if config.census_request is not None:
        return list(config.reviewed_census_seed_rows), None
    if config.test_mode and not task.get("seed_db_path") and not task.get("seed_db_url"):
        return [
            {
                "id": "test-cigna",
                "org_name": "Cigna",
                "plan_name": "test open fhir",
                "api_base": "https://fhir.cigna.com/ProviderDirectory/v1",
                "auth_type": "open",
                "last_validated_status": "valid",
                "data_quality_flag": "VERIFIED_REAL",
                "source": "test_fixture",
            }
        ][: config.limit or 1], None
    seed_path, tmpdir = monolith_attr("_resolve_seed_db")(
        config.seed_db_path, monolith_attr("_clean_text")(task.get("seed_db_url"))
    )
    if seed_path is None:
        _cleanup_seed_tempdirs(tmpdir, None, preserve_active_error=True)
        raise RuntimeError("Provider Directory seed database could not be resolved.")
    try:
        seed_rows = monolith_attr("_seed_rows_from_sqlite")(
            seed_path,
            limit=None if (task.get("retest_results_path") or task.get("retest_results_url")) else config.limit,
            source_query=config.source_query,
        )
    except BaseException:
        _cleanup_seed_tempdirs(tmpdir, None, preserve_active_error=True)
        raise
    return seed_rows, tmpdir


def _resolve_supplemental_seed_rows(
    config: _OrchestrationRunConfig,
) -> tuple[Any, Any, list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    clean_text = monolith_attr("_clean_text")
    task = config.task
    retest_seed_rows: list[dict[str, Any]] = []
    catalog_seed_rows: list[dict[str, Any]] = []
    catalog_metrics: dict[str, Any] = {"enabled": config.include_supplemental_catalogs, "rows": 0, "catalogs": {}}
    retest_path, retest_tmpdir = monolith_attr("_resolve_retest_results")(
        config.retest_results_path, clean_text(task.get("retest_results_url"))
    )
    try:
        if retest_path is not None:
            retest_seed_rows = monolith_attr("_seed_rows_from_retest_results")(
                retest_path, source_query=config.source_query
            )
        if config.include_supplemental_catalogs:
            catalog_seed_rows, catalog_metrics = monolith_attr("_seed_rows_from_supplemental_catalogs")(
                source_query=config.source_query,
                timeout=config.timeout,
                amerihealth_caritas_catalog_path=clean_text(task.get("amerihealth_caritas_catalog_path")),
                amerihealth_caritas_catalog_url=clean_text(task.get("amerihealth_caritas_catalog_url")),
                contra_costa_catalog_path=clean_text(task.get("contra_costa_catalog_path")),
                contra_costa_catalog_url=clean_text(task.get("contra_costa_catalog_url")),
                cms_sma_endpoint_directory_path=clean_text(task.get("cms_sma_endpoint_directory_path")),
                cms_sma_endpoint_directory_url=clean_text(task.get("cms_sma_endpoint_directory_url")),
            )
            catalog_metrics["enabled"] = True
    except BaseException:
        _cleanup_seed_tempdirs(None, retest_tmpdir, preserve_active_error=True)
        raise
    return retest_path, retest_tmpdir, retest_seed_rows, catalog_seed_rows, catalog_metrics


async def _resolve_seed_catalog_rows(config: _OrchestrationRunConfig) -> _ResolvedSeedCatalog:
    """Resolve primary seed rows, retest results, and optional supplemental catalogs."""
    await monolith_attr("_mark_provider_directory_progress")(
        config.run_id,
        phase="provider-directory resolving source catalog",
        details=monolith_attr("_provider_directory_progress_details")(
            stage_ordinal=monolith_attr("PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG")
        ),
        done=0,
        total=1,
        message="resolving Provider Directory source catalog",
    )
    selection_mod = monolith_override("source_selection", source_selection)
    directory_adapter = selection_mod.requested_directory_adapter(
        config.requested_source_ids, config.source_query, config.census_request
    )
    seed_rows, tmpdir = _resolve_primary_seed_rows(config, directory_adapter)
    retest_path: Any = None
    retest_tmpdir: Any = None
    retest_seed_rows: list[dict[str, Any]] = []
    catalog_seed_rows: list[dict[str, Any]] = []
    catalog_metrics: dict[str, Any] = {"enabled": config.include_supplemental_catalogs, "rows": 0, "catalogs": {}}
    if config.census_request is None and directory_adapter is None:
        try:
            (
                retest_path,
                retest_tmpdir,
                retest_seed_rows,
                catalog_seed_rows,
                catalog_metrics,
            ) = _resolve_supplemental_seed_rows(config)
        except BaseException:
            _cleanup_seed_tempdirs(tmpdir, None, preserve_active_error=True)
            raise
        seed_rows.extend(retest_seed_rows)
        seed_rows.extend(catalog_seed_rows)
    return _ResolvedSeedCatalog(
        directory_adapter=directory_adapter,
        seed_rows=seed_rows,
        tmpdir=tmpdir,
        retest_tmpdir=retest_tmpdir,
        retest_path=retest_path,
        supplemental_retest_seed_rows=retest_seed_rows,
        supplemental_catalog_seed_rows=catalog_seed_rows,
        supplemental_catalog_metric_by_name=catalog_metrics,
    )

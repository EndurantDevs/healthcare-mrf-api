# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Top-level orchestration coordinator decomposed from process_provider_directory_fhir_data."""

from __future__ import annotations

import json
from typing import Any

from process import provider_directory_serving_recovery as serving_recovery
from process import provider_directory_source_proxy as source_proxy
from process.ext.utils import ensure_database
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion.source_group_prep import _raise_if_resource_import_cancelled
from process.importers.provider_directory.orchestration.run_import_stage import (
    _prepare_and_seed_run_sources,
    _run_probe_and_import_stages,
)
from process.importers.provider_directory.orchestration.run_models import (
    _OrchestrationRunConfig,
    _parse_orchestration_run_config,
)
from process.importers.provider_directory.orchestration.run_modes import (
    _cleanup_seed_tempdirs,
    _dispatch_post_seen_early_mode,
    _dispatch_pre_seen_early_mode,
    _resolve_seed_catalog_rows,
)
from process.importers.provider_directory.orchestration.table_bootstrap import (
    _drop_import_seen_stage_table,
    _prepare_provider_directory_job_tables,
)
from process.provider_directory_fhir_census_contract import current_version_census_request
from process.provider_directory_validated_publication_contract import validated_publication_candidate_from_params

__all__ = ("run_provider_directory_fhir_data",)


async def _execute_full_catalog_and_import_run(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
    seen_stage_table_for_publish: str | None,
) -> dict[str, Any]:
    await monolith_attr("_clear_resource_rows_seen")(config.run_id)
    catalog = await _resolve_seed_catalog_rows(config)
    has_active_error = False
    try:
        proxy_mod = monolith_override("source_proxy", source_proxy)
        proxy_token, proxy_run = proxy_mod.enter_run(monolith_module())
        try:
            source_rows, census_contract, metrics_by_key = await _prepare_and_seed_run_sources(
                ctx, config, catalog, proxy_run
            )
            metrics_by_key = await _run_probe_and_import_stages(
                ctx, config, source_rows, census_contract, proxy_run, metrics_by_key, seen_stage_table_for_publish
            )
            ctx["context"]["audit"] = metrics_by_key
            ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
            print_fn = monolith_override("print", print)
            print_fn(
                "Provider Directory FHIR import done: "
                f"sources_seeded={metrics_by_key['sources_seeded']} "
                f"sources_probed={metrics_by_key['sources_probed']} "
                f"valid_capability_sources={metrics_by_key['valid_capability_sources']} "
                f"resource_rows={metrics_by_key['resource_rows']}"
            )
            print_fn(
                "PROVIDER_DIRECTORY_FHIR_IMPORT_DONE\t"
                + monolith_override("json", json).dumps(metrics_by_key, sort_keys=True, default=str)
            )
            return metrics_by_key
        finally:
            if proxy_run.bindings:
                proxy_run.attach_audit(ctx["context"].setdefault("audit", {}))
            proxy_mod.exit_run(proxy_token)
            if seen_stage_table_for_publish:
                await monolith_override("_drop_import_seen_stage_table", _drop_import_seen_stage_table)(
                    seen_stage_table_for_publish
                )
            await monolith_attr("_clear_resource_rows_seen")(config.run_id)
    except BaseException:
        has_active_error = True
        raise
    finally:
        _cleanup_seed_tempdirs(catalog.tmpdir, catalog.retest_tmpdir, preserve_active_error=has_active_error)


async def run_provider_directory_fhir_data(
    ctx: dict[str, Any],
    task: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run provider-directory discovery, import, and publication after specialized task routing."""
    from process.provider_directory_cms_source_runtime import CMSRegistrySourceInvocation

    registry_source_invocation = CMSRegistrySourceInvocation.from_context(ctx, task or {})
    task = monolith_attr("_apply_provider_directory_refresh_preset")(task or {})
    validated_candidate = monolith_override(
        "validated_publication_candidate_from_params", validated_publication_candidate_from_params
    )(task)
    census_request = monolith_override("current_version_census_request", current_version_census_request)(
        task, allowed_resources=monolith_attr("DEFAULT_RESOURCES")
    )
    ctx.setdefault("context", {})
    test_mode = bool(task.get("test") or task.get("test_mode") or ctx["context"].get("test_mode"))
    ctx["context"]["test_mode"] = test_mode
    clean_text = monolith_attr("_clean_text")
    task_run_id = clean_text(task.get("run_id"))
    control_run_id = clean_text(ctx.get("control_run_id"))
    if task_run_id is not None and control_run_id is not None and task_run_id != control_run_id:
        raise ValueError("provider_directory_task_control_run_id_mismatch")
    run_id = control_run_id or task_run_id
    recovered = await monolith_override("serving_recovery", serving_recovery).maybe_recover(
        monolith_module(), ctx, task
    )
    if recovered is not None:
        return recovered
    config = _parse_orchestration_run_config(
        task,
        registry_source_invocation=registry_source_invocation,
        validated_publication_candidate=validated_candidate,
        census_request=census_request,
        test_mode=test_mode,
        control_run_id=control_run_id,
        run_id=run_id,
    )
    await monolith_override("_raise_if_resource_import_cancelled", _raise_if_resource_import_cancelled)(ctx, task)
    await monolith_override("ensure_database", ensure_database)(test_mode)
    await monolith_override("_prepare_provider_directory_job_tables", _prepare_provider_directory_job_tables)(
        ctx, config.profile_execution, overlay_followup=config.overlay_followup
    )
    dispatched, early_outcome = await _dispatch_pre_seen_early_mode(ctx, config)
    if dispatched:
        return early_outcome
    seen_stage_table_for_publish = (
        monolith_attr("_import_seen_stage_table_name")(run_id)
        if config.should_publish_artifacts
        and config.should_cleanup_stale_rows
        and run_id
        and monolith_attr("_is_seen_stage_enabled")()
        else None
    )
    dispatched, early_outcome = await _dispatch_post_seen_early_mode(ctx, config)
    if dispatched:
        return early_outcome
    return await _execute_full_catalog_and_import_run(ctx, config, seen_stage_table_for_publish)

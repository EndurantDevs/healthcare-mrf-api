# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory worker startup, shutdown, CLI command runner, and source scoping."""

from __future__ import annotations

from dataclasses import asdict
from typing import Any

from process import provider_directory_anthem as anthem
from process.ext.utils import ensure_database
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.options import (
    ProviderDirectoryFhirCommandOptions as ProviderDirectoryFhirCommandOptions,
)
from process.importers.provider_directory.options import (
    _provider_directory_artifact_publication_source_scope as _provider_directory_artifact_publication_source_scope,
)
from process.importers.provider_directory.options import (
    _ProviderDirectoryFhirCommandOptions as _ProviderDirectoryFhirCommandOptions,
)
from process.importers.provider_directory.options import bind_command_signature as bind_command_signature
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES as DEFAULT_RESOURCES
from process.provider_directory_fhir_census_contract import current_version_census_request
from process.provider_directory_fhir_root_policy import ReviewedRootPolicy
from process.provider_directory_refresh_preset import (
    apply_provider_directory_refresh_preset as _apply_provider_directory_refresh_preset,
)

__all__ = (
    "_scope_source_rows",
    "run_provider_directory_fhir_command",
    "shutdown",
    "startup",
)


async def startup(ctx: dict[str, Any]) -> None:
    """Initialize provider-directory process dependencies."""
    ctx.setdefault("context", {})
    ctx["context"].setdefault("run", 0)
    ctx["context"].setdefault("start", monolith_attr("_now")())
    ctx["import_date"] = monolith_attr("_normalize_import_id")(ctx.get("import_date"))
    await monolith_override("ensure_database", ensure_database)(bool(ctx["context"].get("test_mode", False)))


async def shutdown(ctx: dict[str, Any]) -> None:
    """Release provider-directory process dependencies."""
    ctx.setdefault("context", {})["finished_at"] = monolith_attr("_now")().isoformat()


async def run_provider_directory_fhir_command(
    **command_fields: Any,
) -> dict[str, Any]:
    """Run the provider-directory import command."""
    options = monolith_override("_ProviderDirectoryFhirCommandOptions", _ProviderDirectoryFhirCommandOptions)(
        **command_fields
    )
    runtime_context_by_key: dict[str, Any] = {"context": {"test_mode": options.test_mode}}
    command_options = monolith_override("asdict", asdict)(options)
    task_by_field = monolith_override(
        "_apply_provider_directory_refresh_preset", _apply_provider_directory_refresh_preset
    )(command_options)
    if options.provider_directory_acquisition_strategy == "server-issued-traversal-subset":
        task_by_field["provider_directory_reviewed_root_policy"] = monolith_override(
            "ReviewedRootPolicy", ReviewedRootPolicy
        )(1).document()
    census_request = monolith_override("current_version_census_request", current_version_census_request)(
        task_by_field,
        allowed_resources=monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES),
    )
    monolith_override(
        "_provider_directory_artifact_publication_source_scope", _provider_directory_artifact_publication_source_scope
    )(
        task_by_field,
        census_request,
    )
    if census_request is None:
        await monolith_override("startup", startup)(runtime_context_by_key)
    try:
        return await monolith_attr("process_data")(runtime_context_by_key, task_by_field)
    finally:
        await monolith_override("shutdown", shutdown)(runtime_context_by_key)


bind_command_signature(run_provider_directory_fhir_command, ProviderDirectoryFhirCommandOptions)


def _scope_source_rows(
    source_rows: list[dict[str, Any]],
    requested_source_ids: list[str],
) -> list[dict[str, Any]]:
    if not requested_source_ids:
        # This registered endpoint is human-start only until a scheduled import is explicitly enabled.
        return [
            row
            for row in source_rows
            if monolith_attr("_canonical_base")(row.get("canonical_api_base") or row.get("api_base"))
            != monolith_override("anthem", anthem).API_BASE
        ]
    rows_by_source_id = {
        source_id: row for row in source_rows if (source_id := monolith_attr("_clean_text")(row.get("source_id")))
    }
    missing_source_ids = [source_id for source_id in requested_source_ids if source_id not in rows_by_source_id]
    if missing_source_ids:
        raise ValueError(
            "Provider Directory source_id not found in resolved source catalog: " + ", ".join(missing_source_ids)
        )
    return [rows_by_source_id[source_id] for source_id in requested_source_ids]

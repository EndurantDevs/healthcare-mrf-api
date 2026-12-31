# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source HTTP session import wrapper and dataset rehydration orchestration helpers."""

from __future__ import annotations

import json
from typing import Any

from db.models import db
from process.control_lifecycle import mark_control_run
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.ingestion.source_group_prep import _raise_if_resource_import_cancelled
from process.provider_directory_dataset_rehydrate import DEFAULT_BATCH_SIZE as DEFAULT_DATASET_REHYDRATE_BATCH_SIZE
from process.provider_directory_dataset_rehydrate import RehydrationRequest, RehydrationRuntime
from process.uhc_retained_summary_contract import publication_identity as uhc_publication_identity

__all__ = (
    "_dataset_rehydrate_resource_types",
    "_dataset_rehydration_request",
    "_dataset_rehydration_runtime",
    "_expected_uhc_publication_identity",
    "_import_resources_with_source_http_session",
    "_is_rehydration_output_replay_valid",
    "_rehydrate_prepared_dataset",
    "_rehydration_completed_generation",
    "_rehydration_output_summaries",
    "_reject_rehydration_upsert",
    "_run_provider_directory_dataset_rehydrate",
    "_validate_rehydration_input",
    "_verify_pinned_rehydration_digest",
)


async def _import_resources_with_source_http_session(
    source_records: list[dict[str, Any]],
    *,
    rest_page_prefetch: bool | None = None,
    publish_source_dataset_only: bool = False,
    **import_options: Any,
) -> dict[str, int]:
    """Run one resource import inside its optional bounded HTTP session."""
    from process.provider_directory_generic_source_artifacts import import_resources_with_source_session

    return await import_resources_with_source_session(
        monolith_module(), source_records, rest_page_prefetch, publish_source_dataset_only, import_options
    )


def _dataset_rehydrate_resource_types(raw: Any) -> tuple[str, ...]:
    if raw in (None, "", (), []):
        return ()
    values = raw.split(",") if isinstance(raw, str) else raw
    if isinstance(values, (bytes, bytearray, dict)) or not hasattr(values, "__iter__"):
        raise ValueError("provider_directory_dataset_rehydrate_resources_invalid")
    resource_types = tuple(monolith_attr("_clean_text")(value) for value in values)
    if not all(resource_types) or len(resource_types) != len(set(resource_types)):
        raise ValueError("provider_directory_dataset_rehydrate_resources_invalid")
    return resource_types


async def _run_provider_directory_dataset_rehydrate(
    ctx: dict[str, Any], task: dict[str, Any], run_id: str | None, source_ids: list[str]
) -> dict[str, Any]:
    """Run the retained-dataset path without source discovery or network access."""
    request = monolith_override("_dataset_rehydration_request", _dataset_rehydration_request)(task, run_id, source_ids)
    runtime = monolith_override("_dataset_rehydration_runtime", _dataset_rehydration_runtime)(ctx, task, request)
    metrics = await monolith_override("_rehydrate_prepared_dataset", _rehydrate_prepared_dataset)(runtime, request)
    ctx["context"]["audit"] = metrics
    ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
    monolith_override("print", print)(
        "PROVIDER_DIRECTORY_DATASET_REHYDRATE_DONE\t"
        + monolith_override("json", json).dumps(metrics, sort_keys=True, default=str)
    )
    return metrics


def _dataset_rehydration_request(
    task: dict[str, Any],
    run_id: str | None,
    source_ids: list[str],
) -> RehydrationRequest:
    """Validate task exclusivity and build an exact dataset request."""
    if len(source_ids) != 1:
        raise ValueError("provider_directory_dataset_rehydrate_requires_exactly_one_source_id")
    if not run_id:
        raise ValueError("provider_directory_dataset_rehydrate_run_id_required")
    dataset_id = monolith_attr("_clean_text")(task.get("rehydrate_dataset_id"))
    root_run_id = monolith_attr("_clean_text")(task.get("rehydrate_acquisition_root_run_id"))
    if not dataset_id or not root_run_id:
        raise ValueError("provider_directory_dataset_rehydrate_dataset_and_root_required")
    incompatible_fields = (
        "canonical_backfill_only",
        "contact_backfill_only",
        "publish_artifacts_only",
        "publish_artifacts",
        "publish_after_acquisition",
        "import_resources",
        "full_refresh",
        "stale_cleanup",
        "bulk_export",
        "seed_only",
        "refresh_preset",
        "resources",
        "resource_limit",
        "page_limit",
        "stream_batch_size",
    )
    if any(task.get(field_name) for field_name in incompatible_fields):
        raise ValueError("provider_directory_dataset_rehydrate_incompatible_parameters")
    return monolith_override("RehydrationRequest", RehydrationRequest)(
        source_id=source_ids[0],
        dataset_id=dataset_id,
        acquisition_root_run_id=root_run_id,
        owner_run_id=run_id,
        retry_of_run_id=monolith_attr("_clean_text")(task.get("retry_of_run_id")) or None,
        resource_types=monolith_override("_dataset_rehydrate_resource_types", _dataset_rehydrate_resource_types)(
            task.get("rehydrate_resources") or task.get("rehydrate_resource")
        ),
        batch_size=monolith_attr("_int_or_default")(
            task.get("rehydrate_batch_size"),
            monolith_override("DEFAULT_DATASET_REHYDRATE_BATCH_SIZE", DEFAULT_DATASET_REHYDRATE_BATCH_SIZE),
        ),
    )


async def _reject_rehydration_upsert(model, rows, scope):
    """Retained published SOURCE is input, never a loading destination."""
    raise RuntimeError("provider_directory_dataset_rehydrate_prepared_outputs_required")


async def _verify_pinned_rehydration_digest(runtime, pinned):
    from process.provider_directory_dataset_rehydrate import _verify_pinned_rehydration_digest

    return await _verify_pinned_rehydration_digest(monolith_module(), runtime, pinned)


async def _validate_rehydration_input(runtime, request, pinned, resources):
    from process.provider_directory_dataset_rehydrate import _validate_rehydration_input

    return await _validate_rehydration_input(monolith_module(), runtime, request, pinned, resources)


async def _rehydration_completed_generation(journal, pinned):
    from process.provider_directory_dataset_rehydrate import _rehydration_completed_generation

    return await _rehydration_completed_generation(monolith_module(), journal, pinned)


async def _is_rehydration_output_replay_valid(journal, pinned, operation):
    from process.provider_directory_dataset_rehydrate import _is_rehydration_output_replay_valid

    return await _is_rehydration_output_replay_valid(monolith_module(), journal, pinned, operation)


async def _rehydrate_prepared_dataset(runtime, request):
    from process.provider_directory_dataset_rehydrate import _rehydrate_prepared_dataset

    return await _rehydrate_prepared_dataset(monolith_module(), runtime, request)


async def _rehydration_output_summaries(journal, pinned, reused):
    from process.provider_directory_dataset_rehydrate import _rehydration_output_summaries

    return await _rehydration_output_summaries(monolith_module(), journal, pinned, reused)


def _dataset_rehydration_runtime(
    ctx: dict[str, Any],
    task: dict[str, Any],
    request: RehydrationRequest,
) -> RehydrationRuntime:
    """Bind cancellation/progress callbacks without admitting direct retained writes."""

    async def cancelled() -> None:
        """Raise when the owning control run is cancelled."""
        await monolith_override("_raise_if_resource_import_cancelled", _raise_if_resource_import_cancelled)(ctx, task)

    async def report(progress: dict[str, Any]) -> None:
        """Publish bounded row progress without failing the import."""
        try:
            await monolith_override("mark_control_run", mark_control_run)(
                request.owner_run_id,
                status="running",
                phase_detail=str(progress["phase"]),
                progress=progress,
                metrics={
                    "dataset_rehydrate": {
                        "source_id": request.source_id,
                        "dataset_id": request.dataset_id,
                    }
                },
            )
        except Exception as error:
            monolith_logger().warning("Provider Directory rehydration progress update failed: %s", error)

    return monolith_override("RehydrationRuntime", RehydrationRuntime)(
        database=monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        models_by_type=monolith_attr("RESOURCE_MODELS_BY_TYPE"),
        upsert_batch=monolith_override("_reject_rehydration_upsert", _reject_rehydration_upsert),
        cancel_check=cancelled,
        progress_callback=report,
        directory=monolith_module(),
    )


def _expected_uhc_publication_identity(
    summary_input: dict[str, Any],
    *,
    dataset_id: str,
    acquisition_root_run_id: str,
) -> dict[str, Any]:
    return monolith_override("uhc_publication_identity", uhc_publication_identity)(
        summary_input,
        dataset_id=dataset_id,
        acquisition_root_run_id=acquisition_root_run_id,
    )

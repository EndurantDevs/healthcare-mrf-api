# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Allowed-amounts snapshot file processing, persistence, and publication helpers."""

from __future__ import annotations

import datetime
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from typing import Any

from db.models import PTG2Snapshot
from process.ptg_parts.allowed_amounts import _process_allowed_amounts_file
from process.ptg_parts.domain import (
    PTG2_DOMAIN_ALLOWED_AMOUNT,
    PTG2_STATUS_PUBLISHED,
    PTG2DownloadedJob,
    PTG2FileProcessResult,
)
from process.ptg_parts.input_artifact_retention import release_current_artifact_lease
from process.ptg_parts.live_progress import write_live_progress
from process.ptg_parts.progress import _utcnow
from process.ptg_parts.screen import _emit_screen_line
from process.ptg_parts.source_download import PTG2ArtifactStageObserver, _iter_downloaded_ptg_jobs
from process.ptg_parts.source_jobs import _dedupe_preserve
from process.ptg_pipeline.compat import ptg_attr, ptg_logger, ptg_override
from process.ptg_pipeline.strict_v3_parse import _StageTimer


@dataclass(frozen=True)
class _AllowedFileProcessingContext:
    classes: dict[str, type]
    test_mode: bool
    reuse_raw_artifacts: bool
    max_bytes: int | None
    max_items: int | None
    import_run_id: str
    snapshot_id: str
    keep_partial_artifacts: bool | None


@dataclass(frozen=True)
class _AllowedSnapshotPublishContext:
    snapshot_id: str
    import_run_id: str
    source_key: str
    previous_snapshot_id: str | None
    import_month: datetime.date
    started_at: datetime.datetime
    options_by_name: Mapping[str, Any]
    import_started_monotonic: float
    data_started_monotonic: float


@dataclass(frozen=True)
class _AllowedSnapshotPublishPreparation:
    allowed_metrics_by_name: dict[str, int | bool]
    report_by_field: dict[str, Any]
    timing_by_metric: dict[str, Any]
    published_at: datetime.datetime
    publish_started_monotonic: float


async def _load_allowed_file_result(
    downloaded: PTG2DownloadedJob,
    context: _AllowedFileProcessingContext,
) -> PTG2FileProcessResult:
    file_result_cls = ptg_override("PTG2FileProcessResult", PTG2FileProcessResult)
    job_by_field = downloaded.job
    source_url = str(job_by_field.get("url") or "")
    if downloaded.error:
        return file_result_cls(
            "allowed_amounts",
            source_url,
            False,
            error=downloaded.error,
        )
    if downloaded.raw_artifact is None or downloaded.logical_artifact is None:
        return file_result_cls(
            "allowed_amounts",
            source_url,
            False,
            error="download did not produce both raw and logical artifacts",
        )
    try:
        return await ptg_override("_process_allowed_amounts_file", _process_allowed_amounts_file)(
            job_by_field,
            context.classes,
            context.test_mode,
            reuse_raw_artifacts=context.reuse_raw_artifacts,
            max_bytes=context.max_bytes,
            max_items=context.max_items,
            import_run_id=context.import_run_id,
            snapshot_id=context.snapshot_id,
            keep_partial_artifacts=context.keep_partial_artifacts,
            raw_artifact=downloaded.raw_artifact,
            logical_artifact=downloaded.logical_artifact,
        )
    except Exception as exc:
        return file_result_cls(
            "allowed_amounts",
            source_url,
            False,
            error=str(exc),
        )


def _write_allowed_file_progress(
    successful_file_count: int,
    attempted_file_count: int,
    *,
    progress_start_pct: float = 20.0,
    progress_end_pct: float = 90.0,
) -> None:
    ptg_override("write_live_progress", write_live_progress)(
        phase="processing allowed amounts",
        unit="files",
        done=successful_file_count,
        total=attempted_file_count,
        pct=min(
            progress_end_pct,
            progress_start_pct
            + (successful_file_count / max(attempted_file_count, 1)) * (progress_end_pct - progress_start_pct),
        ),
        message=(f"processed {successful_file_count} of {attempted_file_count} allowed-amount file(s)"),
    )


def _validate_allowed_file_results(
    successful_files: list[dict[str, Any]],
    failed_files: list[dict[str, Any]],
    attempted_file_count: int,
) -> None:
    if failed_files:
        raise RuntimeError(
            f"PTG2 allowed-amount import failed {len(failed_files)} of "
            f"{attempted_file_count} attempted file(s); strict V3 never "
            "publishes partial source coverage"
        )
    if not successful_files:
        raise RuntimeError("PTG2 allowed-amount import processed zero files successfully")


def _start_allowed_file_progress(
    attempted_file_count: int,
    progress_start_pct: float,
) -> None:
    ptg_override("write_live_progress", write_live_progress)(
        phase="processing allowed amounts",
        unit="files",
        done=0,
        total=attempted_file_count,
        pct=progress_start_pct,
        message=(f"processing {attempted_file_count} allowed-amount file(s)"),
    )


async def _process_allowed_snapshot_files(
    selected_jobs: Sequence[dict[str, Any]],
    context: _AllowedFileProcessingContext,
    failure_report_by_field: dict[str, Any],
    artifact_stage_observer: PTG2ArtifactStageObserver | None = None,
    progress_start_pct: float = 20.0,
    progress_end_pct: float = 90.0,
) -> list[dict[str, Any]]:
    """Download and parse the full allowed-only strict-V3 file set."""

    await ptg_attr("_delete_allowed_snapshot_rows")(context.snapshot_id)
    attempted_file_count = len(selected_jobs)
    successful_files: list[dict[str, Any]] = []
    failed_files: list[dict[str, Any]] = []
    ptg_override("_start_allowed_file_progress", _start_allowed_file_progress)(
        attempted_file_count,
        progress_start_pct,
    )
    async for downloaded in ptg_override("_iter_downloaded_ptg_jobs", _iter_downloaded_ptg_jobs)(
        list(selected_jobs),
        reuse_raw_artifacts=context.reuse_raw_artifacts,
        max_bytes=context.max_bytes,
        keep_partial_artifacts=context.keep_partial_artifacts,
        progress_start_pct=5.0,
        progress_end_pct=progress_start_pct,
        **({"artifact_stage_observer": artifact_stage_observer} if artifact_stage_observer is not None else {}),
    ):
        file_result = await ptg_override("_load_allowed_file_result", _load_allowed_file_result)(downloaded, context)
        file_by_field = asdict(file_result)
        if file_result.success:
            successful_files.append(file_by_field)
            ptg_override("_write_allowed_file_progress", _write_allowed_file_progress)(
                len(successful_files),
                attempted_file_count,
                progress_start_pct=progress_start_pct,
                progress_end_pct=progress_end_pct,
            )
        else:
            failed_files.append(file_by_field)
    failure_report_by_field.update(
        {
            "files_attempted": attempted_file_count,
            "files_processed": len(successful_files),
            "files_failed": len(failed_files),
            "files_skipped": 0,
            "successful_files": successful_files,
            "failed_files": failed_files,
        }
    )
    ptg_override("_validate_allowed_file_results", _validate_allowed_file_results)(
        successful_files,
        failed_files,
        attempted_file_count,
    )
    return successful_files


def _allowed_snapshot_report(
    successful_files: list[dict[str, Any]],
    context: _AllowedSnapshotPublishContext,
    allowed_metrics_by_name: Mapping[str, Any],
    source_file_versions: list[dict[str, Any]],
    timing_by_metric: dict[str, Any],
) -> dict[str, Any]:
    report_by_field = {
        "snapshot_id": context.snapshot_id,
        "source_key": context.source_key,
        "import_month": context.import_month.isoformat(),
        "files_attempted": len(successful_files),
        "files_processed": len(successful_files),
        "files_failed": 0,
        "files_skipped": 0,
        "successful_files": successful_files,
        "serving_rates": 0,
        "rate_count": 0,
        "arch_version": "postgres_binary_v3",
        "snapshot_status": PTG2_STATUS_PUBLISHED,
        "activation_status": "not_applicable",
        "data_domains": [PTG2_DOMAIN_ALLOWED_AMOUNT],
        "allowed_amount_index": ptg_attr("_allowed_amount_index_manifest")(
            allowed_metrics_by_name,
            source_key=context.source_key,
            previous_snapshot_id=context.previous_snapshot_id,
        ),
        "source_file_versions": source_file_versions,
        "address_refresh": {
            "status": "skipped",
            "reason": ("allowed-amount evidence has no provider-price serving rows"),
        },
        **allowed_metrics_by_name,
        "timings": timing_by_metric,
    }
    frozen_set_digest = context.options_by_name.get("frozen_rate_file_set_sha256")
    if frozen_set_digest:
        frozen_proof = ptg_attr("_frozen_rate_file_proof")(
            context.options_by_name,
            successful_files,
        )
        report_by_field.update(
            ptg_attr("_frozen_publication_fields")(
                context.options_by_name,
                frozen_proof,
            )
        )
    return report_by_field


async def _persist_allowed_snapshot(
    context: _AllowedSnapshotPublishContext,
    report_by_field: dict[str, Any],
    published_at: datetime.datetime,
) -> None:
    snapshot_state = await ptg_attr("_push_ptg2_objects")(
        [
            {
                "snapshot_id": context.snapshot_id,
                "import_run_id": context.import_run_id,
                "import_month": context.import_month,
                "status": PTG2_STATUS_PUBLISHED,
                "created_at": context.started_at,
                "validated_at": published_at,
                "published_at": published_at,
                "previous_snapshot_id": context.previous_snapshot_id,
                "manifest": dict(report_by_field),
            }
        ],
        ptg_override("PTG2Snapshot", PTG2Snapshot),
        rewrite=True,
    )
    if str((snapshot_state or {}).get("status") or "") != PTG2_STATUS_PUBLISHED:
        raise RuntimeError("PTG2 allowed-amount snapshot publication did not persist published state")


async def _complete_allowed_import(
    context: _AllowedSnapshotPublishContext,
    report_by_field: dict[str, Any],
    timing_by_metric: dict[str, Any],
) -> None:
    ptg_override("release_current_artifact_lease", release_current_artifact_lease)()
    post_publish_started_monotonic = ptg_attr("_ptg2_monotonic")()
    post_publish_stage_timer = ptg_override("_StageTimer", _StageTimer)(
        {},
        post_publish_started_monotonic,
    )
    post_publish_stage_timer.mark("artifact_lease_release")
    await ptg_attr("_persist_completed_ptg2_import_run")(
        ptg_attr("_CompletedImportPersistence")(
            import_run_id=context.import_run_id,
            import_month=context.import_month,
            started_at=context.started_at,
            options=context.options_by_name,
            report_payload=report_by_field,
            timing_payload=timing_by_metric,
            import_started_monotonic=context.import_started_monotonic,
            post_publish_started_monotonic=post_publish_started_monotonic,
            post_publish_stage_timer=post_publish_stage_timer,
        )
    )


def _emit_allowed_completion(
    context: _AllowedSnapshotPublishContext,
    successful_file_count: int,
    allowed_payment_count: int,
    total_seconds: float,
) -> None:
    done_line = (
        "PTG2_IMPORT_DONE"
        f"\timport_run_id={context.import_run_id}"
        f"\tsnapshot_id={context.snapshot_id}"
        "\tstatus=published"
        "\tactivation_status=not_applicable"
        f"\tfiles_processed={successful_file_count}"
        "\tfiles_failed=0"
        "\tserving_rates=0"
        f"\tallowed_amount_payments={allowed_payment_count}"
        f"\ttotal_seconds={total_seconds:.2f}"
    )
    ptg_override("_emit_screen_line", _emit_screen_line)(done_line)
    ptg_logger().info(done_line)


def _allowed_snapshot_result(
    context: _AllowedSnapshotPublishContext,
    report_by_field: Mapping[str, Any],
    timing_by_metric: Mapping[str, Any],
    full_rebuild_metrics: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "status": "succeeded",
        "publish_status": "published_allowed_amounts",
        "arch_version": "postgres_binary_v3",
        "activation_status": "not_applicable",
        "snapshot_status": PTG2_STATUS_PUBLISHED,
        "import_run_id": context.import_run_id,
        "snapshot_id": context.snapshot_id,
        "source_key": context.source_key,
        "import_month": context.import_month.isoformat(),
        "files_attempted": report_by_field["files_attempted"],
        "files_processed": report_by_field["files_processed"],
        "files_failed": 0,
        "files_skipped": 0,
        "serving_rates": 0,
        "rate_count": 0,
        "source_file_versions": report_by_field["source_file_versions"],
        **ptg_attr("_frozen_manifest_result_fields")(report_by_field),
        "address_refresh": report_by_field["address_refresh"],
        **{
            metric_name: report_by_field[metric_name]
            for metric_name in (*ptg_attr("_ALLOWED_AMOUNT_METRIC_KEYS"), "allowed_amount_evidence")
        },
        **dict(full_rebuild_metrics or {}),
        "timings": timing_by_metric,
    }


def _prepare_allowed_snapshot_publish(
    successful_files: list[dict[str, Any]],
    context: _AllowedSnapshotPublishContext,
    full_rebuild_metrics: Mapping[str, Any] | None = None,
) -> _AllowedSnapshotPublishPreparation:
    allowed_metrics_by_name = ptg_attr("_allowed_amount_metrics_from_results")(successful_files)
    if not bool(allowed_metrics_by_name.get("allowed_amount_evidence")):
        raise RuntimeError("PTG2 allowed-amount import produced no payment evidence")
    source_file_versions = ptg_attr("_source_file_versions_from_results")(successful_files)
    published_at = ptg_override("_utcnow", _utcnow)()
    publish_started_monotonic = ptg_attr("_ptg2_monotonic")()
    timing_by_metric = {
        "setup_seconds": (context.data_started_monotonic - context.import_started_monotonic),
        "data_seconds": (publish_started_monotonic - context.data_started_monotonic),
        "publish_seconds": 0.0,
    }
    report_by_field = ptg_override("_allowed_snapshot_report", _allowed_snapshot_report)(
        successful_files,
        context,
        allowed_metrics_by_name,
        source_file_versions,
        timing_by_metric,
    )
    if full_rebuild_metrics:
        report_by_field.update(full_rebuild_metrics)
    return ptg_override("_AllowedSnapshotPublishPreparation", _AllowedSnapshotPublishPreparation)(
        allowed_metrics_by_name=allowed_metrics_by_name,
        report_by_field=report_by_field,
        timing_by_metric=timing_by_metric,
        published_at=published_at,
        publish_started_monotonic=publish_started_monotonic,
    )


async def _publish_allowed_snapshot(
    successful_files: list[dict[str, Any]],
    context: _AllowedSnapshotPublishContext,
    allowed_snapshot_state_by_name: dict[str, bool],
    full_rebuild_metrics: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Publish durable allowed evidence without creating serving pointers."""

    preparation = ptg_override("_prepare_allowed_snapshot_publish", _prepare_allowed_snapshot_publish)(
        successful_files,
        context,
        full_rebuild_metrics,
    )
    ptg_override("write_live_progress", write_live_progress)(
        phase="publishing",
        pct=92,
        message="publishing allowed-amount snapshot",
    )
    await ptg_override("_persist_allowed_snapshot", _persist_allowed_snapshot)(
        context,
        preparation.report_by_field,
        preparation.published_at,
    )
    allowed_snapshot_state_by_name["published"] = True
    await ptg_override("_finish_allowed_snapshot_publish", _finish_allowed_snapshot_publish)(
        successful_files,
        context,
        preparation,
    )
    return ptg_override("_allowed_snapshot_result", _allowed_snapshot_result)(
        context,
        preparation.report_by_field,
        preparation.timing_by_metric,
        full_rebuild_metrics,
    )


async def _finish_allowed_snapshot_publish(
    successful_files: list[dict[str, Any]],
    context: _AllowedSnapshotPublishContext,
    preparation: _AllowedSnapshotPublishPreparation,
) -> None:
    """Finish pointer publication, completion state, and progress reporting."""

    pointer_result = await ptg_attr("_publish_allowed_current_pointer")(
        source_key=context.source_key,
        snapshot_id=context.snapshot_id,
        previous_snapshot_id=context.previous_snapshot_id,
        import_month=context.import_month,
        updated_at=preparation.published_at,
    )
    preparation.report_by_field["allowed_amount_pointer"] = pointer_result
    preparation.timing_by_metric["publish_seconds"] = (
        ptg_attr("_ptg2_monotonic")() - preparation.publish_started_monotonic
    )
    await ptg_override("_complete_allowed_import", _complete_allowed_import)(
        context,
        preparation.report_by_field,
        preparation.timing_by_metric,
    )
    ptg_override("_emit_allowed_completion", _emit_allowed_completion)(
        context,
        len(successful_files),
        int(preparation.allowed_metrics_by_name["allowed_amount_payments"]),
        float(preparation.timing_by_metric["total_seconds"]),
    )
    ptg_override("write_live_progress", write_live_progress)(
        status="succeeded",
        phase="succeeded",
        unit="files",
        done=len(successful_files),
        total=len(successful_files),
        pct=100,
        eta_seconds=0,
        message="PTG allowed-amount import succeeded",
    )


def _direct_dispatch_plan_info(
    plan_ids: Sequence[str] | None,
    plan_market_types: Sequence[str] | None,
) -> list[dict[str, Any]]:
    normalized_plan_ids = ptg_override("_dedupe_preserve", _dedupe_preserve)(
        [str(plan_id or "").strip() for plan_id in (plan_ids or ()) if str(plan_id or "").strip()]
    )
    normalized_market_types = ptg_override("_dedupe_preserve", _dedupe_preserve)(
        [
            str(market_type or "").strip().lower()
            for market_type in (plan_market_types or ())
            if str(market_type or "").strip()
        ]
    )
    shared_market_type = normalized_market_types[0] if len(normalized_market_types) == 1 else None
    return [
        {
            "plan_id": plan_id,
            "plan_market_type": shared_market_type,
        }
        for plan_id in normalized_plan_ids
    ]

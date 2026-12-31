# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""In-network download validation, shared layout reuse, and bounded scanning execution."""

from __future__ import annotations

import asyncio
from dataclasses import asdict
from typing import Any

from db.connection import db
from process.ptg_parts import ptg2_layout_self_heal as layout_self_heal
from process.ptg_parts.config import PTG2_FILE_PROCESS_CONCURRENCY_ENV, _env_int
from process.ptg_parts.domain import PTG2DownloadedJob, PTG2FileProcessResult
from process.ptg_parts.progress import PTGFileProgressCoordinator
from process.ptg_parts.ptg2_manifest_publish import _create_serving_stage_table, _ptg2_manifest_stage_table_name
from process.ptg_parts.ptg2_shared_blocks import reserve_shared_layout
from process.ptg_parts.ptg2_shared_reuse import (
    is_same_downloaded_physical_input,
    shared_logical_artifact_metadata,
    shared_physical_artifact_identity,
    shared_physical_input_identity,
)
from process.ptg_parts.ptg2_v4_preflight import check_v4_preflight_stage
from process.ptg_parts.ptg2_v4_snapshot_maps import reserve_v4_shared_layout
from process.ptg_parts.screen import _emit_screen_line
from process.ptg_parts.snapshot_tables import _ptg2_snapshot_table_token
from process.ptg_parts.source_download import _iter_downloaded_ptg_jobs, _progress_job_index
from process.ptg_pipeline.compat import ptg_attr, ptg_logger, ptg_override
from process.ptg_pipeline.lease_models import LeaseRunState


async def prepare_in_network_stage_and_download(state: LeaseRunState) -> dict[str, Any] | None:
    """Create serving stage tables, download in-network files, and handle shared layout reuse."""
    ptg_override("check_v4_preflight_stage", check_v4_preflight_stage)(
        is_v4_enabled=state.is_provider_graph_v4,
        is_upfront=False,
        import_inputs=state.preflight_inputs(),
        scanner_binary=ptg_attr("_ptg2_rust_scanner_binary")(),
        compiler_binary=ptg_attr("_resolve_v4_graph_compiler_binary")(),
    )
    stage_token = state.stage_token or ptg_override("_ptg2_snapshot_table_token", _ptg2_snapshot_table_token)(
        state.source_key_val, state.snapshot_id
    )
    state.stage_token = stage_token
    state.ptg2_manifest_stage_table = ptg_override("_ptg2_manifest_stage_table_name", _ptg2_manifest_stage_table_name)(
        stage_token
    )
    await ptg_override("_create_serving_stage_table", _create_serving_stage_table)(
        stage_token,
        snapshot_id=state.snapshot_id,
        internal_run_id=state.import_run_id,
        storage_generation=state.shared_storage_generation,
    )
    state.setup_stage_timer.mark("manifest_stage_table")
    state.attempted_files = len(state.selected_jobs)
    state.download_start_pct = 20.0 if state.allowed_jobs else 5.0
    state.scan_start_pct = 30.0 if state.allowed_jobs else 20.0
    for progress_index, job in enumerate(state.selected_jobs):
        job["_ptg_progress_index"] = progress_index
        job["_ptg_progress_total"] = max(state.attempted_files, 1)
    file_process_concurrency = 1
    if not state.request.test_mode:
        file_process_concurrency = max(ptg_override("_env_int", _env_int)(PTG2_FILE_PROCESS_CONCURRENCY_ENV, 1), 1)
    state.file_process_concurrency = file_process_concurrency
    if file_process_concurrency > 1:
        ptg_override("_emit_screen_line", _emit_screen_line)(
            f"PTG2_FILE_PROCESS_CONCURRENCY\tvalue={file_process_concurrency}\tfiles={state.attempted_files}"
        )
    ptg_attr("write_live_progress")(
        phase="download",
        unit="files",
        done=0,
        total=state.attempted_files,
        pct=state.download_start_pct if state.attempted_files else state.scan_start_pct,
        message=f"downloading {state.attempted_files} PTG file(s)",
    )
    await _download_and_validate_batch(state)
    return await _reserve_or_reuse_shared_layout(state)


def _collect_download_failures(buffered_downloads: list[PTG2DownloadedJob]) -> list[PTG2FileProcessResult]:
    """Return file-level failure records for any errored or incomplete downloads."""
    file_result_cls = ptg_override("PTG2FileProcessResult", PTG2FileProcessResult)
    download_failures: list[PTG2FileProcessResult] = []
    for downloaded in buffered_downloads:
        if downloaded.error:
            download_failures.append(
                file_result_cls(
                    str(downloaded.job.get("type") or "unknown"),
                    str(downloaded.job.get("url") or ""),
                    False,
                    error=downloaded.error,
                )
            )
        if not downloaded.error and (downloaded.raw_artifact is None or downloaded.logical_artifact is None):
            download_failures.append(
                file_result_cls(
                    str(downloaded.job.get("type") or "unknown"),
                    str(downloaded.job.get("url") or ""),
                    False,
                    error="download did not produce both raw and logical artifacts",
                )
            )
    return download_failures


async def _download_and_validate_batch(state: LeaseRunState) -> None:
    """Download all selected in-network jobs and fail fast on any incomplete download."""
    observer_kwargs = (
        {"artifact_stage_observer": state.full_rebuild_stage_tracker.observe}
        if state.rebuild_scope_digest is not None
        else {}
    )
    iter_downloads = ptg_override("_iter_downloaded_ptg_jobs", _iter_downloaded_ptg_jobs)
    async for downloaded in iter_downloads(
        state.selected_jobs,
        reuse_raw_artifacts=state.should_reuse_raw_artifacts,
        max_bytes=state.max_bytes,
        keep_partial_artifacts=state.should_keep_partial_artifacts,
        progress_start_pct=state.download_start_pct,
        progress_end_pct=state.scan_start_pct,
        **observer_kwargs,
    ):
        state.buffered_downloads.append(downloaded)
    download_metrics = ptg_attr("_full_rebuild_proof_metrics")(
        state.full_rebuild_stage_tracker.snapshot(),
        full_rebuild_scope_digest=state.rebuild_scope_digest,
        shared_layout_reused=False,
        shared_layout_reused_at_seal=False,
    )
    ptg_attr("_assert_full_rebuild_is_fresh")(download_metrics)
    download_failures = _collect_download_failures(state.buffered_downloads)
    if download_failures:
        state.failed_files.extend(asdict(failed_download) for failed_download in download_failures)
        state.failure_report_by_field.update(
            {
                "files_attempted": state.attempted_files,
                "files_processed": 0,
                "files_failed": len(download_failures),
                "failed_files": list(state.failed_files),
            }
        )
        raise RuntimeError(
            f"PTG2 import failed {len(download_failures)} of {state.attempted_files} "
            "download(s); strict V3 never publishes partial source coverage"
        )
    if not ptg_attr("_shared_v3_preflight_eligible")(state.buffered_downloads):
        raise RuntimeError("strict V3 requires successful in-network downloads with logical plan scope metadata")


async def _reserve_or_reuse_shared_layout(state: LeaseRunState) -> dict[str, Any] | None:
    ptg_attr("write_live_progress")(
        phase="planning",
        unit="files",
        done=len(state.buffered_downloads),
        total=len(state.buffered_downloads),
        pct=state.scan_start_pct,
        message="checking for an identical shared PostgreSQL layout",
    )
    state.shared_input_identity = ptg_override("shared_physical_input_identity", shared_physical_input_identity)(
        state.buffered_downloads,
        options=state.options_by_name,
        scanner_canon_version=ptg_attr("_shared_v3_scanner_identity")(),
    )
    await ptg_attr("_publish_shared_v3_plan_rows")(
        shared_input_identity=state.shared_input_identity,
        snapshot_id=state.snapshot_id,
        import_month=state.import_month_value,
    )
    active_db: Any = ptg_override("db", db)
    active_self_heal = ptg_override("layout_self_heal", layout_self_heal)
    reserve_layout = (
        ptg_override("reserve_v4_shared_layout", reserve_v4_shared_layout)
        if state.is_provider_graph_v4
        else ptg_override("reserve_shared_layout", reserve_shared_layout)
    )
    state.shared_layout_reservation = await active_self_heal.reserve_shared_layout_with_retry(
        active_db,
        reserve_layout,
        semantic_fingerprint=state.shared_input_identity.semantic_fingerprint,
        build_token=state.shared_layout_build_token,
    )
    active_self_heal.record_reserved_layout_metadata(
        state.buffered_downloads,
        shared_input_identity=state.shared_input_identity,
        reservation=state.shared_layout_reservation,
        failure_report_by_field=state.failure_report_by_field,
    )
    if not state.shared_layout_reservation.reused:
        return None
    return await _attempt_reused_layout_publication(state, active_db, active_self_heal, reserve_layout)


def _reused_publish_kwargs(state: LeaseRunState) -> dict[str, Any]:
    """Build keyword arguments for reused shared-layout snapshot publication."""
    allowed_ctx = (
        ptg_attr("_ReusedSharedV3AllowedContext")(
            successful_files=state.successful_allowed_files,
            lane_report_by_field=state.allowed_lane_report_by_field,
            previous_snapshot_id=state.previous_allowed_snapshot_id,
            snapshot_state_by_name=state.allowed_snapshot_state_by_name,
        )
        if state.successful_allowed_files
        else None
    )
    reservation = state.shared_layout_reservation
    identity = state.shared_input_identity
    return {
        "downloaded_jobs": state.buffered_downloads,
        "shared_input_identity": identity,
        "classes": state.classes,
        "layout_manifest": reservation.layout_manifest,
        "shared_snapshot_key": reservation.snapshot_key,
        "semantic_fingerprint": identity.semantic_fingerprint,
        "coverage_scope_id": identity.coverage_scope_id,
        "coverage_plan_scopes": identity.logical_plans,
        "snapshot_id": state.snapshot_id,
        "import_run_id": state.import_run_id,
        "source_key": state.source_key_val,
        "import_month": state.import_month_value,
        "previous_snapshot_id": state.previous_snapshot_id,
        "started_at": state.now,
        "options": state.options_by_name,
        "allowed_context": allowed_ctx,
        "manifest_stage_table": state.ptg2_manifest_stage_table,
        "test_mode": state.request.test_mode,
        "import_started_monotonic": state.import_started_monotonic,
        "candidate_stage_flags_by_name": state.candidate_stage_flags_by_name,
        "expected_generation": state.shared_storage_generation,
    }


async def _attempt_reused_layout_publication(
    state: LeaseRunState,
    active_db: Any,
    active_self_heal: Any,
    reserve_layout: Any,
) -> dict[str, Any] | None:
    """Publish a reused shared layout or retire and re-reserve a fresh one on corruption."""
    if state.rebuild_scope_digest is not None:
        ptg_attr("_assert_full_rebuild_is_fresh")(
            ptg_attr("_full_rebuild_proof_metrics")(
                state.full_rebuild_stage_tracker.snapshot(),
                full_rebuild_scope_digest=state.rebuild_scope_digest,
                shared_layout_reused=True,
                shared_layout_reused_at_seal=False,
            )
        )
    reservation = state.shared_layout_reservation
    identity = state.shared_input_identity
    publish_kwargs = _reused_publish_kwargs(state)
    reused_result, fresh_reservation = await active_self_heal.publish_reused_or_rereserve_fresh(
        lambda: ptg_attr("_publish_reused_shared_v3_snapshot")(**publish_kwargs),
        rereserve_fresh=lambda: active_self_heal.retire_and_rereserve_corrupt_layout(
            active_db,
            active_self_heal.CorruptLayoutRereserveRequest(
                reserve_layout,
                identity,
                state.shared_layout_build_token,
                int(reservation.snapshot_key),
                state.snapshot_id,
            ),
        ),
        corrupt_snapshot_key=int(reservation.snapshot_key),
        candidate_stage_flags_by_name=state.candidate_stage_flags_by_name,
        failure_report_by_field=state.failure_report_by_field,
    )
    if reused_result is not None:
        return reused_result
    state.shared_layout_reservation = fresh_reservation
    return None


def _build_file_progress_coordinator(state: LeaseRunState) -> Any:
    progress_weights: list[int] = [0] * state.attempted_files
    progress_labels: list[str] = ["PTG file"] * state.attempted_files
    unique_by_hash: dict[str, list[PTG2DownloadedJob]] = {}
    same_input = ptg_override("is_same_downloaded_physical_input", is_same_downloaded_physical_input)
    job_index_fn = ptg_override("_progress_job_index", _progress_job_index)
    for downloaded in state.buffered_downloads:
        assert downloaded.raw_artifact is not None
        assert downloaded.logical_artifact is not None
        logical_hash = downloaded.logical_artifact.logical_sha256
        is_duplicate = any(same_input(prev, downloaded) for prev in unique_by_hash.get(logical_hash, ()))
        idx = job_index_fn(downloaded.job)
        byte_count = getattr(
            downloaded.raw_artifact, "byte_count", getattr(downloaded.logical_artifact, "byte_count", 1)
        )
        progress_weights[idx] = 0 if is_duplicate else max(int(byte_count), 1)
        progress_labels[idx] = str(downloaded.job.get("_ptg_progress_label") or downloaded.job.get("url") or "PTG file")
        if not is_duplicate:
            unique_by_hash.setdefault(logical_hash, []).append(downloaded)
    coordinator_cls = ptg_override("PTGFileProgressCoordinator", PTGFileProgressCoordinator)
    return coordinator_cls(
        progress_weights,
        progress_labels,
        stage_start_pct=state.scan_start_pct,
        stage_end_pct=90.0,
    )


def _record_file_result(
    state: LeaseRunState,
    downloaded: PTG2DownloadedJob,
    file_result: PTG2FileProcessResult | None,
) -> None:
    if file_result is None:
        return
    if file_result.success:
        if state.file_progress_coordinator is not None:
            job_idx = ptg_override("_progress_job_index", _progress_job_index)(downloaded.job)
            state.file_progress_coordinator.complete(
                job_idx,
                message=f"processed {state.processed_file_count_map['done'] + 1} of {state.attempted_files} PTG file(s)",
            )
        if file_result.skipped:
            state.skipped_files.append(asdict(file_result))
        else:
            state.processed_file_count_map["done"] += 1
            state.successful_files.append(asdict(file_result))
    else:
        state.failed_files.append(asdict(file_result))


async def _drain_processing_tasks(
    state: LeaseRunState,
    processing_tasks: set[asyncio.Task[tuple[PTG2DownloadedJob, PTG2FileProcessResult | None]]],
    file_process_concurrency: int,
    *,
    force: bool = False,
) -> None:
    if not processing_tasks:
        return
    if force:
        done, pending = await asyncio.wait(processing_tasks, return_when=asyncio.ALL_COMPLETED)
    elif len(processing_tasks) < file_process_concurrency:
        return
    else:
        done, pending = await asyncio.wait(processing_tasks, return_when=asyncio.FIRST_COMPLETED)
    processing_tasks.clear()
    processing_tasks.update(pending)
    for task in done:
        downloaded, file_result = task.result()
        _record_file_result(state, downloaded, file_result)


async def _process_one_downloaded_job(
    state: LeaseRunState,
    downloaded: PTG2DownloadedJob,
) -> tuple[PTG2DownloadedJob, PTG2FileProcessResult | None]:
    job = downloaded.job
    job_idx = ptg_override("_progress_job_index", _progress_job_index)(job)
    context_kwargs = {
        **ptg_attr("current_live_progress_context")(),
        "file_index": job_idx + 1,
        "file_count": state.attempted_files,
        "file_name": str(job.get("_ptg_progress_label") or job.get("url") or ""),
        "private_source": bool(job.get("_ptg_progress_private")),
    }
    token = ptg_attr("set_live_progress_context")(**context_kwargs)
    try:
        if job.get("type") != "in_network":
            return downloaded, None
        if state.shared_input_identity is None:
            raise RuntimeError("strict V3 physical input identity was not established")
        ctx_cls = ptg_attr("_InNetworkFileContext")
        observer = (
            state.file_progress_coordinator.observer(job_idx) if state.file_progress_coordinator is not None else None
        )
        file_result = await ptg_attr("_process_in_network_file")(
            ctx_cls(
                job=job,
                classes=state.classes,
                test_mode=state.request.test_mode,
                reuse_raw_artifacts=state.should_reuse_raw_artifacts,
                max_bytes=state.max_bytes,
                max_items=state.request.max_items,
                import_run_id=state.import_run_id,
                keep_partial_artifacts=state.should_keep_partial_artifacts,
                snapshot_id=state.snapshot_id,
                coverage_scope_id=state.shared_input_identity.coverage_scope_hex,
                import_month=state.import_month_value,
                ptg2_manifest_stage_table=state.ptg2_manifest_stage_table,
                source_network_names=job.get("source_network_names"),
                raw_artifact=downloaded.raw_artifact,
                logical_artifact=downloaded.logical_artifact,
                invalid_price_exclusion=ptg_attr("_source_invalid_price_exclusion_expectation")(
                    state.options_by_name, downloaded
                ),
                progress_observer=observer,
            )
        )
        file_result = ptg_attr("_claim_strict_v3_file_result")(
            state.pending_strict_v3,
            file_result,
            ptg_override("shared_physical_artifact_identity", shared_physical_artifact_identity)(downloaded),
            ptg_override("shared_logical_artifact_metadata", shared_logical_artifact_metadata)(downloaded),
        )
        return downloaded, file_result
    finally:
        ptg_attr("reset_live_progress_context")(token)


async def _build_duplicate_download_result(
    state: LeaseRunState,
    downloaded: PTG2DownloadedJob,
) -> PTG2FileProcessResult:
    """Record provenance and build the skipped result for a duplicate physical artifact."""
    job = downloaded.job
    assert downloaded.raw_artifact is not None
    assert downloaded.logical_artifact is not None
    state.duplicate_raw_files_skipped += 1
    provenance = await ptg_attr("_record_in_network_file_provenance")(
        job,
        state.classes,
        raw_artifact=downloaded.raw_artifact,
        logical_artifact=downloaded.logical_artifact,
        import_run_id=state.import_run_id,
    )
    ptg_override("_emit_screen_line", _emit_screen_line)(ptg_attr("_raw_job_dedupe_screen_line")(job, downloaded))
    file_result_cls = ptg_override("PTG2FileProcessResult", PTG2FileProcessResult)
    skipped_result = file_result_cls(
        str(job.get("type") or "unknown"),
        str(job.get("url") or ""),
        True,
        file_id=int(provenance["file_row"]["file_id"]),
        summary={
            **ptg_attr("_source_version_summary")(provenance["source_version"]),
            "raw_storage_uri": downloaded.raw_artifact.raw_storage_uri,
            "reason": "duplicate_logical_artifact",
            "manifest": {
                "source_trace_hash": provenance["source_trace_hash"],
                "source_trace_set_hash": provenance["source_trace_set_hash"],
                "network_names": provenance["network_names"],
            },
        },
        skipped=True,
    )
    return ptg_attr("_annotate_v3_file_result_source_identity")(
        skipped_result,
        ptg_override("shared_physical_artifact_identity", shared_physical_artifact_identity)(downloaded),
        ptg_override("shared_logical_artifact_metadata", shared_logical_artifact_metadata)(downloaded),
    )


async def _evaluate_short_circuit_download(
    state: LeaseRunState,
    downloaded: PTG2DownloadedJob,
    downloads_by_hash: dict[str, list[PTG2DownloadedJob]],
) -> PTG2FileProcessResult | None:
    """Short-circuit errored, incomplete, or duplicate physical downloads before scanning."""
    job = downloaded.job
    file_result_cls = ptg_override("PTG2FileProcessResult", PTG2FileProcessResult)
    if downloaded.error:
        ptg_logger().warning(
            "Failed to download %s file %s: %s",
            job.get("type"),
            ptg_attr("_ptg_job_display_label")(job),
            downloaded.error,
        )
        return file_result_cls(
            str(job.get("type") or "unknown"), str(job.get("url") or ""), False, error=downloaded.error
        )
    if downloaded.raw_artifact is None or downloaded.logical_artifact is None:
        return file_result_cls(
            str(job.get("type") or "unknown"),
            str(job.get("url") or ""),
            False,
            error="download did not produce an artifact",
        )
    logical_hash = downloaded.logical_artifact.logical_sha256
    same_input = ptg_override("is_same_downloaded_physical_input", is_same_downloaded_physical_input)
    if any(same_input(prev, downloaded) for prev in downloads_by_hash.get(logical_hash, ())):
        return await _build_duplicate_download_result(state, downloaded)
    if logical_hash:
        downloads_by_hash.setdefault(logical_hash, []).append(downloaded)
    return None


async def execute_bounded_in_network_scans(state: LeaseRunState) -> None:
    """Scan all unique downloaded in-network files with bounded concurrency."""
    file_process_concurrency = max(state.file_process_concurrency, 1)
    state.file_progress_coordinator = _build_file_progress_coordinator(state)
    downloads_by_hash: dict[str, list[PTG2DownloadedJob]] = {}
    processing_tasks: set[asyncio.Task[tuple[PTG2DownloadedJob, PTG2FileProcessResult | None]]] = set()
    try:
        for downloaded in state.buffered_downloads:
            short_circuit = await _evaluate_short_circuit_download(state, downloaded, downloads_by_hash)
            if short_circuit is not None:
                _record_file_result(state, downloaded, short_circuit)
                continue
            processing_tasks.add(asyncio.create_task(_process_one_downloaded_job(state, downloaded)))
            await _drain_processing_tasks(state, processing_tasks, file_process_concurrency)
        await _drain_processing_tasks(state, processing_tasks, file_process_concurrency, force=True)
    finally:
        await ptg_attr("_cancel_and_wait_tasks")(processing_tasks)

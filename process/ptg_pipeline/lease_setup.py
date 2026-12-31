# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Preflight, snapshot claim/resume, failure persistence, and job discovery phases."""

from __future__ import annotations

from typing import Any

from db.models import PTG2Snapshot
from process.ext.utils import ensure_database
from process.ptg_parts.config import TEST_TOC_FILES
from process.ptg_parts.domain import (
    PTG2_STATUS_BUILDING,
    PTG2_STATUS_PUBLISHED,
    PTG2_STATUS_RUNNING,
    PTG2_STATUS_VALIDATED,
)
from process.ptg_parts.frozen_rate_files import build_frozen_rate_jobs
from process.ptg_parts.progress import _utcnow
from process.ptg_parts.ptg2_v4_preflight import check_v4_preflight_stage
from process.ptg_parts.screen import _emit_screen_line
from process.ptg_parts.source_download import PTG2ArtifactStageFreshnessError
from process.ptg_parts.source_jobs import (
    _dedupe_preserve,
    _dedupe_ptg_jobs,
    _filter_jobs_by_url_contains,
    _ptg_job_identity,
)
from process.ptg_parts.table_setup import PTG_CONTROL_TABLE_CLASS_NAMES
from process.ptg_pipeline.compat import ptg_attr, ptg_override
from process.ptg_pipeline.lease_models import LeaseRunState


async def initialize_and_claim_snapshot(state: LeaseRunState) -> dict[str, Any] | None:
    """Run upfront V4 preflight, acquire the source lock, and claim or resume the snapshot."""
    reset_progress = ptg_attr("reset_live_progress_context")
    ptg_override("check_v4_preflight_stage", check_v4_preflight_stage)(
        is_v4_enabled=state.is_provider_graph_v4,
        is_upfront=True,
        import_inputs=state.preflight_inputs(),
        scanner_binary=ptg_attr("_ptg2_rust_scanner_binary")(),
        compiler_binary=ptg_attr("_resolve_v4_graph_compiler_binary")(),
        on_error=lambda: reset_progress(state.live_token),
    )
    ptg_attr("write_live_progress")(phase="initializing", pct=1, message="initializing PTG import")
    await ptg_override("ensure_database", ensure_database)(state.request.test_mode)
    state.setup_stage_timer.mark("ensure_database")
    await ptg_attr("require_ptg2_runtime_schema_ready")()
    state.setup_stage_timer.mark("ptg2_schema_readiness")
    await _acquire_lock_and_lookup_snapshots(state)
    snapshot_state, initial_import_run = await _push_initial_snapshot_claim(state)
    resumed = await _handle_existing_snapshot_claim(state, snapshot_state, initial_import_run)
    if resumed is not None:
        return resumed
    state.shared_layout_build_token = ptg_attr("uuid").uuid4().hex
    state.previous_snapshot_id = str(state.observed_source_snapshot_id) if state.observed_source_snapshot_id else None
    state.previous_allowed_snapshot_id = (
        str(state.observed_allowed_snapshot_id) if state.observed_allowed_snapshot_id else None
    )
    state.failure_report_by_field = {
        "snapshot_id": state.snapshot_id,
        "legacy_table_suffix": state.import_id_val,
        **(
            {
                "frozen_rate_file_set_sha256": state.normalized_frozen_set_digest,
                "frozen_rate_file_count": len(state.normalized_frozen_rate_files),
            }
            if state.normalized_frozen_set_digest is not None
            else {}
        ),
    }
    return None


async def _acquire_lock_and_lookup_snapshots(state: LeaseRunState) -> None:
    state.source_import_lock = ptg_attr("_ptg2_source_import_lock")(state.source_key_val)
    has_lock = False
    try:
        await state.source_import_lock.__aenter__()
        has_lock = True
        state.setup_stage_timer.mark("source_import_lock")
        if state.normalized_direct_frozen_params_by_name:
            await ptg_attr("insert_or_compare_frozen_binding_transaction")(
                state.normalized_direct_frozen_params_by_name
            )
            state.setup_stage_timer.mark("frozen_source_file_binding")
        state.observed_source_snapshot_id = await ptg_attr("_current_source_snapshot_id")(state.source_key_val)
        state.observed_allowed_snapshot_id = await ptg_attr("_current_allowed_snapshot_id")(state.source_key_val)
        state.setup_stage_timer.mark("source_snapshot_lookup")
    except BaseException:
        if has_lock:
            await state.source_import_lock.__aexit__(None, None, None)
        ptg_attr("reset_live_progress_context")(state.live_token)
        raise


async def _push_initial_snapshot_claim(state: LeaseRunState) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    state.now = ptg_override("_utcnow", _utcnow)()
    initial_import_run = {
        "import_run_id": state.import_run_id,
        "import_month": state.import_month_value,
        "status": PTG2_STATUS_RUNNING,
        "started_at": state.now,
        "finished_at": None,
        "heartbeat_at": state.now,
        "options": state.options_by_name,
        "report": {},
        "error": None,
    }
    try:
        snapshot_state = await ptg_attr("_push_ptg2_objects")(
            [
                {
                    "snapshot_id": state.snapshot_id,
                    "import_run_id": state.import_run_id,
                    "import_month": state.import_month_value,
                    "status": PTG2_STATUS_BUILDING,
                    "created_at": state.now,
                    "validated_at": None,
                    "published_at": None,
                    "previous_snapshot_id": None,
                    "manifest": {},
                }
            ],
            ptg_override("PTG2Snapshot", PTG2Snapshot),
            rewrite=True,
            initial_import_run_by_field=initial_import_run,
        )
    except BaseException:
        await state.source_import_lock.__aexit__(None, None, None)
        ptg_attr("reset_live_progress_context")(state.live_token)
        raise
    return snapshot_state, initial_import_run


async def _handle_existing_snapshot_claim(
    state: LeaseRunState,
    snapshot_state: dict[str, Any] | None,
    initial_import_run: dict[str, Any],
) -> dict[str, Any] | None:
    if snapshot_state and snapshot_state.get("status") == PTG2_STATUS_PUBLISHED:
        return await _resume_published_snapshot(state, snapshot_state)
    if snapshot_state and snapshot_state.get("status") == PTG2_STATUS_VALIDATED:
        return await _resume_validated_snapshot(state, snapshot_state)
    is_exact_retry = bool(
        snapshot_state and ptg_attr("_is_exact_building_attempt_retry")(snapshot_state, initial_import_run)
    )
    if snapshot_state and snapshot_state.get("snapshot_claim_status") == "existing" and not is_exact_retry:
        await state.source_import_lock.__aexit__(None, None, None)
        ptg_attr("reset_live_progress_context")(state.live_token)
        existing_status = snapshot_state.get("status") or "<unknown>"
        if existing_status == PTG2_STATUS_BUILDING:
            conflict_cls = ptg_attr("PTG2SnapshotInProgressConflict")
            raise conflict_cls(
                f"PTG snapshot {state.snapshot_id} is already being built by "
                f"{snapshot_state.get('import_run_id') or 'another delivery'}"
            )
        raise RuntimeError(f"Refusing PTG snapshot claim for {state.snapshot_id}: existing status is {existing_status}")
    return None


async def _resume_published_snapshot(state: LeaseRunState, snapshot_state: dict[str, Any]) -> dict[str, Any]:
    try:
        if state.rebuild_scope_digest is not None:
            freshness_err = ptg_attr("PTG2FullRebuildFreshnessError")
            raise freshness_err(
                "controlled full rebuild scope already completed; create a new attempt",
                {
                    **ptg_attr("_full_rebuild_proof_metrics")(
                        state.full_rebuild_stage_tracker.snapshot(),
                        full_rebuild_scope_digest=state.rebuild_scope_digest,
                        shared_layout_reused=False,
                        shared_layout_reused_at_seal=False,
                    ),
                    "existing_snapshot_reused": True,
                },
            )
        reconciliation = await ptg_attr("_reconcile_already_published_snapshot")(
            snapshot_attributes=snapshot_state,
            snapshot_id=state.snapshot_id,
            source_key=state.source_key_val,
            import_month=state.import_month_value,
        )
        published_result = ptg_attr("_already_published_result")(
            snapshot_attributes=snapshot_state,
            snapshot_id=state.snapshot_id,
            import_run_id=state.import_run_id,
            source_key=state.source_key_val,
            import_month=state.import_month_value,
            pointer_reconciliation=reconciliation,
        )
        await ptg_attr("_finalize_resumed_terminal_attempt")(snapshot_state, internal_run_id=state.import_run_id)
        ptg_attr("write_live_progress")(
            status="succeeded", phase="succeeded", pct=100, eta_seconds=0, message=str(published_result["message"])
        )
        return published_result
    finally:
        await state.source_import_lock.__aexit__(None, None, None)
        ptg_attr("reset_live_progress_context")(state.live_token)


async def _resume_validated_snapshot(state: LeaseRunState, snapshot_state: dict[str, Any]) -> dict[str, Any]:
    try:
        if state.rebuild_scope_digest is not None:
            freshness_err = ptg_attr("PTG2FullRebuildFreshnessError")
            raise freshness_err(
                "controlled full rebuild scope already completed; create a new attempt",
                {
                    **ptg_attr("_full_rebuild_proof_metrics")(
                        state.full_rebuild_stage_tracker.snapshot(),
                        full_rebuild_scope_digest=state.rebuild_scope_digest,
                        shared_layout_reused=False,
                        shared_layout_reused_at_seal=False,
                    ),
                    "existing_snapshot_reused": True,
                },
            )
        candidate_result = await ptg_attr("_resume_validated_candidate")(
            snapshot_attributes=snapshot_state,
            snapshot_id=state.snapshot_id,
            source_key=state.source_key_val,
            import_month=state.import_month_value,
            auto_activate=state.should_auto_activate_candidates,
        )
        if state.should_auto_activate_candidates:
            candidate_result["address_refresh"] = await ptg_attr("_enqueue_address_refresh_after_import")(
                source_key=state.source_key_val,
                snapshot_id=state.snapshot_id,
                import_run_id=state.import_run_id,
                has_serving_files=True,
                source_scoped_compact=True,
                test_mode=state.request.test_mode,
            )
        await ptg_attr("_finalize_resumed_terminal_attempt")(snapshot_state, internal_run_id=state.import_run_id)
        if state.should_auto_activate_candidates:
            await ptg_attr("_has_cleaned_old_source_state")(
                source_key=state.source_key_val, snapshot_id=state.snapshot_id
            )
        ptg_attr("write_live_progress")(
            status="succeeded",
            phase="succeeded",
            pct=100,
            eta_seconds=0,
            message=(
                "PTG candidate activated"
                if state.should_auto_activate_candidates
                else "PTG candidate already validated; live pointers unchanged"
            ),
        )
        return candidate_result
    finally:
        await state.source_import_lock.__aexit__(None, None, None)
        ptg_attr("reset_live_progress_context")(state.live_token)


def build_failure_cleanup_context(state: LeaseRunState, serving_index_value: Any) -> Any:
    """Capture the current failure-cleanup state for rollback decisions."""
    ctx_cls = ptg_attr("_FailedImportCleanupContext")
    return ctx_cls(
        serving_index=(serving_index_value if isinstance(serving_index_value, dict) else None),
        snapshot_id=state.snapshot_id,
        import_run_id=state.import_run_id,
        source_key=state.source_key_val,
        is_known_published=(state.is_current_pointer_published or state.allowed_snapshot_state_by_name["published"]),
        candidate_staged=state.candidate_stage_flags_by_name["staged"],
        shared_layout_reservation=state.shared_layout_reservation,
        shared_layout_build_token=state.shared_layout_build_token,
        shared_storage_generation=state.shared_storage_generation,
        failure_report_by_field=state.failure_report_by_field,
        pending_strict_v3=state.pending_strict_v3,
    )


def failure_rebuild_metrics(state: LeaseRunState) -> dict[str, Any]:
    """Return controlled-rebuild evidence available at failure time."""
    return ptg_attr("_full_rebuild_proof_metrics")(
        state.full_rebuild_stage_tracker.snapshot(),
        full_rebuild_scope_digest=state.rebuild_scope_digest,
        shared_layout_reused=bool(state.failure_report_by_field.get("shared_layout_reused")),
        shared_layout_reused_at_seal=bool(state.failure_report_by_field.get("shared_layout_reused_at_seal")),
    )


async def mark_lease_import_failed(
    state: LeaseRunState,
    error: BaseException | str,
    *,
    progress_message: str | None = None,
) -> None:
    """Persist import failure state and drop unpublished source-scoped staging tables."""
    failure_handling_started = ptg_attr("_ptg2_monotonic")()
    error_text = str(error) or "worker task was cancelled"
    state.failure_report_by_field.update(failure_rebuild_metrics(state))
    write_progress = ptg_attr("write_live_progress")
    write_progress(phase="failing", pct=99, message="persisting PTG import failure state")
    serving_index = state.failure_report_by_field.get("serving_index")
    should_preserve = await ptg_attr("_should_preserve_after_failed_import_cleanup")(
        build_failure_cleanup_context(state, serving_index)
    )
    persistence_cls = ptg_attr("_FailedImportPersistence")
    persisted = await ptg_attr("_mark_ptg2_import_failed")(
        persistence_cls(
            import_run_id=state.import_run_id,
            snapshot_id=state.snapshot_id,
            import_month=state.import_month_value,
            started_at=state.now,
            error=error_text,
            report=state.failure_report_by_field,
            options=state.options_by_name,
            manifest_stage_table=state.ptg2_manifest_stage_table,
            should_preserve_published_snapshot=should_preserve,
            import_started_monotonic=state.import_started_monotonic,
            failure_handling_started_monotonic=failure_handling_started,
        )
    )
    if persisted is None:
        write_progress(
            status="failed",
            phase="failure_persistence_incomplete",
            eta_seconds=0,
            message="PTG import failed before terminal state committed; the exact attempt can be retried",
        )
        return
    write_progress(
        status="failed",
        phase="failed",
        eta_seconds=0,
        message=progress_message or "PTG import failed; inspect worker logs",
    )


async def discover_and_select_jobs(state: LeaseRunState) -> None:
    """Prepare control tables, load TOC/direct jobs, deduplicate, and select supported files."""
    ptg_attr("write_live_progress")(phase="planning", pct=3, message="planning PTG files")
    state.stage_token = ptg_attr("_ptg2_snapshot_table_token")(state.source_key_val, state.snapshot_id)
    state.classes = await ptg_attr("_prepare_ptg_tables")(
        state.import_id_val,
        state.request.test_mode,
        initial_table_class_names=set(PTG_CONTROL_TABLE_CLASS_NAMES),
    )
    state.setup_stage_timer.mark("control_tables")
    direct_plans = ptg_attr("_direct_dispatch_plan_info")(state.request.plan_ids, state.request.plan_market_types)
    jobs: list[dict[str, Any]] = (
        ptg_override("build_frozen_rate_jobs", build_frozen_rate_jobs)(
            state.normalized_frozen_rate_files,
            plan_info=direct_plans,
            source_network_names=state.source_network_name_values,
        )
        if state.normalized_frozen_rate_files
        else []
    )
    state.data_started_monotonic = ptg_attr("_ptg2_monotonic")()
    toc_candidates = await _collect_toc_jobs(state, jobs)
    _append_direct_jobs(state, jobs)
    _filter_dedupe_and_select_jobs(state, jobs, toc_candidates)


async def _collect_toc_jobs(state: LeaseRunState, jobs: list[dict[str, Any]]) -> list[str]:
    toc_candidates: list[str] = []
    if state.request.toc_urls:
        toc_candidates.extend([url for url in state.request.toc_urls if url])
    if state.request.toc_list:
        toc_candidates.extend(ptg_attr("_load_toc_urls_from_file")(state.request.toc_list))
    toc_candidates = ptg_override("_dedupe_preserve", _dedupe_preserve)(
        [url.strip() for url in toc_candidates if url.strip()]
    )
    test_toc_limit = ptg_override("TEST_TOC_FILES", TEST_TOC_FILES)
    stage_freshness_cls = ptg_override("PTG2ArtifactStageFreshnessError", PTG2ArtifactStageFreshnessError)
    freshness_err_cls = ptg_attr("PTG2FullRebuildFreshnessError")
    for idx, toc_url in enumerate(toc_candidates):
        if state.request.test_mode and idx >= test_toc_limit:
            break
        extra_kwargs: dict[str, Any] = {}
        if state.cigna_toc_collection_proof is not None:
            extra_kwargs["cigna_toc_collection_proof"] = state.cigna_toc_collection_proof
        if state.rebuild_scope_digest is not None:
            extra_kwargs["artifact_stage_observer"] = state.full_rebuild_stage_tracker.observe
        try:
            toc_jobs = await ptg_attr("_process_table_of_contents")(
                toc_url,
                state.classes,
                state.request.test_mode,
                plan_ids=state.request.plan_ids,
                plan_name_contains=state.request.plan_name_contains,
                plan_market_types=state.request.plan_market_types,
                file_url_contains=state.request.file_url_contains,
                max_files=state.request.max_files,
                import_run_id=state.import_run_id,
                reuse_raw_artifacts=state.should_reuse_raw_artifacts,
                max_bytes=state.max_bytes,
                keep_partial_artifacts=state.should_keep_partial_artifacts,
                raise_on_error=True,
                **extra_kwargs,
            )
        except stage_freshness_cls, freshness_err_cls:
            raise
        except Exception as exc:
            state.toc_failures.append({"url": toc_url, "error": str(exc)})
            continue
        jobs.extend(toc_jobs)
    return toc_candidates


def _append_direct_jobs(state: LeaseRunState, jobs: list[dict[str, Any]]) -> None:
    req = state.request
    direct_plans_fn = ptg_attr("_direct_dispatch_plan_info")
    direct_in_urls = state.in_network_urls or ([req.in_network_url] if req.in_network_url else [])
    for direct_in_url in direct_in_urls:
        jobs.append(
            ptg_attr("_direct_in_network_job")(
                direct_in_url,
                plan_info=direct_plans_fn(req.plan_ids, req.plan_market_types),
                source_network_names=state.source_network_name_values,
                private_intent_sha256=req.direct_rate_file_intent_sha256,
            )
        )
    if req.allowed_url:
        jobs.append(
            ptg_attr("_direct_allowed_amounts_job")(
                req.allowed_url,
                plan_info=direct_plans_fn(req.plan_ids, req.plan_market_types),
                private_intent_sha256=req.direct_rate_file_intent_sha256,
            )
        )


def _filter_dedupe_and_select_jobs(
    state: LeaseRunState,
    raw_jobs: list[dict[str, Any]],
    toc_candidates: list[str],
) -> None:
    jobs = ptg_override("_filter_jobs_by_url_contains", _filter_jobs_by_url_contains)(
        raw_jobs, state.request.file_url_contains
    )
    if state.source_network_name_values:
        normalize_net = ptg_attr("_normalize_source_network_names")
        for job in jobs:
            if job.get("type") == "in_network" and not normalize_net(job.get("source_network_names")):
                job["source_network_names"] = state.source_network_name_values
    state.jobs_discovered_before_dedupe = len(jobs)
    jobs, duplicate_skipped = ptg_override("_dedupe_ptg_jobs", _dedupe_ptg_jobs)(jobs)
    state.jobs = jobs
    state.duplicate_jobs_skipped = duplicate_skipped
    if duplicate_skipped:
        ptg_override("_emit_screen_line", _emit_screen_line)(
            f"PTG2_JOB_DEDUPE\traw_jobs={state.jobs_discovered_before_dedupe}"
            f"\tunique_jobs={len(jobs)}\tduplicates_skipped={duplicate_skipped}"
        )
    _assert_toc_discovery_succeeded(state, toc_candidates)
    _select_supported_jobs(state)


def _assert_toc_discovery_succeeded(state: LeaseRunState, toc_candidates: list[str]) -> None:
    if state.toc_failures:
        state.failure_report_by_field = {
            "toc_urls": toc_candidates,
            "toc_failures": state.toc_failures,
            "jobs_discovered": state.jobs_discovered_before_dedupe,
            "jobs_unique": len(state.jobs),
            "duplicate_jobs_skipped": state.duplicate_jobs_skipped,
            "files_attempted": 0,
            "files_processed": 0,
            "files_failed": 0,
            "snapshot_id": state.snapshot_id,
            "legacy_table_suffix": state.import_id_val,
        }
        raise RuntimeError(
            f"PTG2 import failed {len(state.toc_failures)} table-of-contents file(s); "
            "strict V3 never publishes partial source coverage"
        )
    if toc_candidates and not state.jobs and not state.request.in_network_url and not state.request.allowed_url:
        state.failure_report_by_field = {
            "toc_urls": toc_candidates,
            "toc_failures": state.toc_failures,
            "jobs_discovered": 0,
            "files_attempted": 0,
            "files_processed": 0,
            "files_failed": 0,
            "snapshot_id": state.snapshot_id,
            "legacy_table_suffix": state.import_id_val,
        }
        raise RuntimeError("PTG2 import processed table-of-contents input but discovered zero rate files")


def _select_supported_jobs(state: LeaseRunState) -> None:
    """Filter discovered jobs to bounded unique in-network and allowed-amount items."""
    job_identity = ptg_override("_ptg_job_identity", _ptg_job_identity)
    seen_jobs: set[tuple[str, str]] = set()
    selected_supported_jobs: list[dict[str, Any]] = []
    for job in state.jobs:
        job_key = job_identity(job)
        if job_key in seen_jobs:
            continue
        seen_jobs.add(job_key)
        if state.request.max_files is not None and len(selected_supported_jobs) >= state.request.max_files:
            break
        if job.get("type") in {"in_network", "allowed_amounts"}:
            selected_supported_jobs.append(job)
    if not selected_supported_jobs:
        raise RuntimeError("strict V3 import discovered no supported PTG files")
    state.selected_jobs = [job for job in selected_supported_jobs if job.get("type") == "in_network"]
    state.allowed_jobs = [job for job in selected_supported_jobs if job.get("type") == "allowed_amounts"]
    state.failure_report_by_field.update(
        {
            "jobs_discovered": state.jobs_discovered_before_dedupe,
            "jobs_unique": len(state.jobs),
            "duplicate_jobs_skipped": state.duplicate_jobs_skipped,
            "toc_failures": state.toc_failures,
        }
    )


async def _run_allowed_amount_lane(state: LeaseRunState) -> None:
    """Process allowed-amount jobs and validate payment evidence and frozen proof."""
    state.failure_report_by_field["allowed_amount_lane"] = state.allowed_lane_report_by_field
    processing_context = ptg_attr("_AllowedFileProcessingContext")(
        classes=state.classes,
        test_mode=state.request.test_mode,
        reuse_raw_artifacts=state.should_reuse_raw_artifacts,
        max_bytes=state.max_bytes,
        max_items=state.request.max_items,
        import_run_id=state.import_run_id,
        snapshot_id=state.snapshot_id,
        keep_partial_artifacts=state.should_keep_partial_artifacts,
    )
    observer_kwargs = (
        {"artifact_stage_observer": state.full_rebuild_stage_tracker.observe}
        if state.rebuild_scope_digest is not None
        else {}
    )
    state.successful_allowed_files = await ptg_attr("_process_allowed_snapshot_files")(
        state.allowed_jobs,
        processing_context,
        state.allowed_lane_report_by_field,
        progress_start_pct=5.0 if state.selected_jobs else 20.0,
        progress_end_pct=20.0 if state.selected_jobs else 90.0,
        **observer_kwargs,
    )
    state.allowed_metrics_by_name = ptg_attr("_allowed_amount_metrics_from_results")(state.successful_allowed_files)
    if not bool(state.allowed_metrics_by_name.get("allowed_amount_evidence")):
        raise RuntimeError("PTG2 allowed-amount import produced no payment evidence")
    if state.normalized_frozen_rate_files:
        proof = ptg_attr("_frozen_rate_file_proof")(state.options_by_name, state.successful_allowed_files)
        state.failure_report_by_field.update(ptg_attr("_frozen_publication_fields")(state.options_by_name, proof))


async def process_allowed_lane_or_return_early(state: LeaseRunState) -> dict[str, Any] | None:
    """Process allowed-amount files and return early when there are no in-network jobs."""
    if state.allowed_jobs:
        await _run_allowed_amount_lane(state)
    pre_rate_metrics = ptg_attr("_full_rebuild_proof_metrics")(
        state.full_rebuild_stage_tracker.snapshot(),
        full_rebuild_scope_digest=state.rebuild_scope_digest,
        shared_layout_reused=False,
        shared_layout_reused_at_seal=False,
    )
    ptg_attr("_assert_full_rebuild_is_fresh")(pre_rate_metrics)
    if state.selected_jobs:
        return None
    publish_context = ptg_attr("_AllowedSnapshotPublishContext")(
        snapshot_id=state.snapshot_id,
        import_run_id=state.import_run_id,
        source_key=state.source_key_val,
        previous_snapshot_id=state.previous_allowed_snapshot_id,
        import_month=state.import_month_value,
        started_at=state.now,
        options_by_name=state.options_by_name,
        import_started_monotonic=state.import_started_monotonic,
        data_started_monotonic=state.data_started_monotonic,
    )
    return await ptg_attr("_publish_allowed_snapshot")(
        state.successful_allowed_files,
        publish_context,
        state.allowed_snapshot_state_by_name,
        full_rebuild_metrics=pre_rate_metrics,
    )

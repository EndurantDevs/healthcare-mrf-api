# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared layout publication, candidate cutover, completion persistence, and lease orchestration."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from process.ptg_parts.artifacts import ptg2_temp_parent
from process.ptg_parts.domain import (
    PTG2_DOMAIN_ALLOWED_AMOUNT,
    PTG2_DOMAIN_IN_NETWORK,
    PTG2_STATUS_PUBLISHED,
    PTG2_STATUS_VALIDATED,
)
from process.ptg_parts.frozen_rate_binding import INVALID_PRICE_EXCLUSION_POLICY_FIELD
from process.ptg_parts.progress import _utcnow
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_shared_snapshot_publish import publish_strict_shared_v3_layout
from process.ptg_parts.ptg2_v4_preflight import v4_compressed_acquisition_entries
from process.ptg_parts.screen import _emit_screen_line
from process.ptg_parts.source_download import PTG2ArtifactStageFreshnessError
from process.ptg_parts.source_pointers import activated_snapshot_attributes
from process.ptg_pipeline.compat import ptg_attr, ptg_logger, ptg_override
from process.ptg_pipeline.lease_execution import (
    execute_bounded_in_network_scans,
    prepare_in_network_stage_and_download,
)
from process.ptg_pipeline.lease_models import LeaseRunRequest, LeaseRunState, build_initial_lease_state
from process.ptg_pipeline.lease_setup import (
    discover_and_select_jobs,
    initialize_and_claim_snapshot,
    mark_lease_import_failed,
    process_allowed_lane_or_return_early,
)
from process.ptg_pipeline.strict_v3_parse import _StageTimer

_PUBLISH_PROGRESS_TOTAL = 8


def _update_post_scan_failure_report(state: LeaseRunState) -> None:
    state.failure_report_by_field = {
        "jobs_discovered": state.jobs_discovered_before_dedupe,
        "jobs_unique": len(state.jobs),
        "duplicate_jobs_skipped": state.duplicate_jobs_skipped,
        "duplicate_raw_files_skipped": state.duplicate_raw_files_skipped,
        "files_attempted": state.attempted_files,
        "files_processed": state.processed_file_count_map["done"],
        "files_failed": len(state.failed_files),
        "files_skipped": len(state.skipped_files),
        "successful_files": state.successful_files,
        "skipped_files": state.skipped_files,
        "failed_files": state.failed_files,
        "toc_failures": state.toc_failures,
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
    if state.allowed_jobs:
        state.failure_report_by_field["allowed_amount_lane"] = state.allowed_lane_report_by_field
    if state.shared_layout_reservation is not None:
        identity = state.shared_input_identity
        state.failure_report_by_field.update(
            {
                "shared_snapshot_key": state.shared_layout_reservation.snapshot_key,
                "shared_semantic_fingerprint": identity.semantic_fingerprint.hex() if identity is not None else None,
                "coverage_scope_id": identity.coverage_scope_hex if identity is not None else None,
                "shared_layout_reused": state.shared_layout_reservation.reused,
            }
        )
    state.pending_strict_v3.copy_entries_by_kind = ptg_attr("_pending_strict_v3_copy_entries")(state.successful_files)


def _validate_post_scan_completeness(state: LeaseRunState) -> None:
    if state.failed_files:
        raise RuntimeError(
            f"PTG2 import failed {len(state.failed_files)} of {state.attempted_files} attempted "
            "file(s); strict V3 never publishes partial source coverage"
        )
    if state.jobs and state.processed_file_count_map["done"] == 0:
        raise RuntimeError(f"PTG2 import discovered {len(state.jobs)} job(s) but processed zero files successfully")
    if state.normalized_frozen_rate_files:
        proof = ptg_attr("_frozen_rate_file_proof")(state.options_by_name, state.successful_files + state.skipped_files)
        state.failure_report_by_field.update(ptg_attr("_frozen_publication_fields")(state.options_by_name, proof))
    if state.shared_input_identity is None:
        raise RuntimeError("strict V3 source publication is missing physical input identity")


def _retained_serving_paths(
    state: LeaseRunState,
    strict_v3_copy_entries: dict[str, list[dict[str, Any]]],
    manifest_artifacts: dict[str, Any],
    tax_identity_source_artifacts: Any,
) -> list[Any]:
    return (
        [
            entry["path"]
            for kind, entries in strict_v3_copy_entries.items()
            if kind != "serving_run"
            for entry in entries
            if entry.get("path")
        ]
        + [
            entry["path"]
            for entry in (*(manifest_artifacts.get("sidecars") or ()), *(tax_identity_source_artifacts or ()))
            if entry.get("path")
        ]
        + [
            path
            for downloaded in state.buffered_downloads
            if downloaded.raw_artifact is not None and downloaded.logical_artifact is not None
            for path in (downloaded.raw_artifact.raw_path, downloaded.logical_artifact.logical_path)
        ]
    )


async def _merge_manifest_copy_files(
    state: LeaseRunState,
    precompile_progress_options: dict[str, Any],
) -> None:
    emit_progress = ptg_attr("_emit_ptg2_publish_progress")
    emit_progress(
        "pre-copy merge",
        completed_steps=0,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="merging manifest copy files before publish",
        **precompile_progress_options,
    )
    started = ptg_attr("_ptg2_monotonic")()
    state.manifest_merge_metrics_by_name = await ptg_attr("_merge_ptg2_manifest_files")(
        successful_files=state.successful_files,
        manifest_stage_table=state.ptg2_manifest_stage_table,
    )
    state.manifest_precopy_merge_seconds = ptg_attr("_ptg2_monotonic")() - started
    state.manifest_merge_metrics_by_name["elapsed_seconds"] = state.manifest_precopy_merge_seconds
    emit_progress(
        "pre-copy merge complete",
        completed_steps=4,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="manifest copy files loaded into staging tables",
        serving_rows=state.manifest_merge_metrics_by_name.get("serving_rows"),
        streamed_to_copy=state.manifest_merge_metrics_by_name.get("streamed_to_copy"),
        **precompile_progress_options,
    )
    for file_summary in state.successful_files:
        summary_payload = file_summary.get("summary") if isinstance(file_summary, dict) else None
        manifest_payload = summary_payload.get("manifest") if isinstance(summary_payload, dict) else None
        if isinstance(manifest_payload, dict):
            manifest_payload.pop("copy_files", None)


@dataclass(frozen=True)
class _SharedLayoutPublishEvidence:
    """Validated post-scan evidence required to seal a shared V3/V4 layout."""

    source_identity_traces: list[dict[str, Any]]
    source_set: dict[str, Any]
    provider_identifier_quarantine: dict[str, Any]
    empty_npi_tin_only_count: int | None
    invalid_price_exclusion_evidence: dict[str, Any] | None
    manifest_artifacts: dict[str, Any]
    tax_identity_source_artifacts: Any
    precompile_progress_options: dict[str, Any]


def _build_layout_publish_kwargs(
    state: LeaseRunState,
    evidence: _SharedLayoutPublishEvidence,
    strict_entries: Mapping[str, list[dict[str, Any]]],
    run_entries: Any,
) -> dict[str, Any]:
    """Assemble keyword arguments for ``publish_strict_shared_v3_layout``."""
    v4_progress = ptg_attr("_PTG2V4PublicationProgress")()

    def report_progress(stage_name: str, counters_by_name: Mapping[str, int]) -> None:
        v4_progress.observe(stage_name, counters_by_name)

    extra_kwargs: dict[str, Any] = {}
    if state.is_provider_graph_v4:
        extra_kwargs["progress_callback"] = report_progress
        extra_kwargs["empty_npi_tin_only_normalization_count"] = evidence.empty_npi_tin_only_count
    if state.rebuild_scope_digest is not None:
        extra_kwargs["full_rebuild_scope_digest"] = state.rebuild_scope_digest
    return {
        "schema_name": ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)(),
        "manifest_stage_table": state.ptg2_manifest_stage_table,
        "reserved_snapshot_key": state.shared_layout_reservation.snapshot_key,
        "build_token": state.shared_layout_build_token,
        "expected_coverage_scope_id": state.shared_input_identity.coverage_scope_id,
        "logical_snapshot_id": state.snapshot_id,
        "expected_source_identities": state.shared_input_identity.source_identities,
        "serving_run_entries": run_entries,
        "consume_serving_inputs": True,
        "code_dictionary_entries": strict_entries.get("serving_code_dictionary") or [],
        "provider_set_metadata_entries": strict_entries.get("provider_set_metadata") or [],
        "source_audit_witness_entries": strict_entries.get("source_audit_witness") or [],
        "price_set_summary_source_count": int(
            (state.manifest_merge_metrics_by_name.get("source_files_by_kind") or {}).get("price_set_summary") or 0
        ),
        "expected_raw_source_sha256": tuple(
            str(pair.get("raw_container_sha256") or "") for pair in evidence.source_identity_traces
        ),
        "graph_artifact_entries": list(evidence.manifest_artifacts.get("sidecars") or []),
        "tax_identity_source_artifacts": evidence.tax_identity_source_artifacts,
        "provider_identifier_quarantine": evidence.provider_identifier_quarantine,
        "invalid_price_exclusion": evidence.invalid_price_exclusion_evidence,
        "compressed_acquisition_entries": ptg_override(
            "v4_compressed_acquisition_entries", v4_compressed_acquisition_entries
        )(state.buffered_downloads, is_provider_graph_v4=state.is_provider_graph_v4),
        "scratch_parent": ptg_override("ptg2_temp_parent", ptg2_temp_parent)(),
        "provider_graph_v4": state.is_provider_graph_v4,
        **extra_kwargs,
    }


async def _publish_shared_layout_tables(
    state: LeaseRunState,
    evidence: _SharedLayoutPublishEvidence,
) -> None:
    """Publish serving, dictionary, graph, and witness tables for the reserved shared layout."""
    if not state.ptg2_manifest_stage_table:
        raise RuntimeError("PTG import did not create a manifest-backed serving stage table")
    ptg_attr("_emit_ptg2_publish_progress")(
        "publishing snapshot tables",
        completed_steps=5,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="publishing PTG manifest snapshot tables",
        **evidence.precompile_progress_options,
    )
    if state.shared_layout_reservation is None or state.shared_input_identity is None:
        raise RuntimeError("strict V3 publish is missing its physical input reservation")
    strict_entries = state.pending_strict_v3.copy_entries_by_kind
    run_entries = ptg_attr("validate_owned_serving_inputs")(
        strict_entries.get("serving_run") or [],
        retained_paths=_retained_serving_paths(
            state, strict_entries, evidence.manifest_artifacts, evidence.tax_identity_source_artifacts
        ),
    )
    try:
        publish_kwargs = _build_layout_publish_kwargs(state, evidence, strict_entries, run_entries)
        publish_layout = ptg_override("publish_strict_shared_v3_layout", publish_strict_shared_v3_layout)
        shared_pub = await publish_layout(**publish_kwargs)
    finally:
        ptg_attr("_cleanup_manifest_copy_entries")(strict_entries)
        ptg_attr("_cleanup_strict_v3_graph_artifacts")(evidence.manifest_artifacts)
        state.pending_strict_v3.copy_entries_by_kind = {}
        state.pending_strict_v3.graph_artifacts_map = {}
    _record_published_layout_outcome(
        state,
        shared_pub,
        source_set=evidence.source_set,
        provider_identifier_quarantine=evidence.provider_identifier_quarantine,
        manifest_artifacts=evidence.manifest_artifacts,
    )


def _record_published_layout_outcome(
    state: LeaseRunState,
    shared_pub: Any,
    *,
    source_set: dict[str, Any],
    provider_identifier_quarantine: dict[str, Any],
    manifest_artifacts: dict[str, Any],
) -> None:
    if state.rebuild_scope_digest is not None and shared_pub.layout_reused_at_seal:
        state.failure_report_by_field["shared_layout_reused_at_seal"] = True
        ptg_attr("_assert_full_rebuild_is_fresh")(
            ptg_attr("_full_rebuild_proof_metrics")(
                state.full_rebuild_stage_tracker.snapshot(),
                full_rebuild_scope_digest=state.rebuild_scope_digest,
                shared_layout_reused=False,
                shared_layout_reused_at_seal=True,
                finalizer_block_copy=shared_pub.serving_index.get("finalizer_block_copy"),
            )
        )
    state.serving_index = {
        **dict(shared_pub.serving_index),
        "source_key": state.source_key_val,
        "coverage_scope_id": state.shared_input_identity.coverage_scope_hex,
        "source_set": source_set,
        "provider_identifier_quarantine": provider_identifier_quarantine,
        "source_trace_set_hash": manifest_artifacts.get("source_trace_set_hash"),
        "network_names": list(manifest_artifacts.get("network_names") or []),
    }
    state.manifest_merge_metrics_by_name["serving_rows"] = state.serving_index.get("serving_rates")
    state.failure_report_by_field.update(
        {
            "shared_snapshot_key": shared_pub.snapshot_key,
            "shared_layout_reused_at_seal": shared_pub.layout_reused_at_seal,
            "shared_stored_byte_count": shared_pub.stored_byte_count,
        }
    )
    state.full_rebuild_metrics = ptg_attr("_full_rebuild_proof_metrics")(
        state.full_rebuild_stage_tracker.snapshot(),
        full_rebuild_scope_digest=state.rebuild_scope_digest,
        shared_layout_reused=state.shared_layout_reservation.reused,
        shared_layout_reused_at_seal=shared_pub.layout_reused_at_seal,
        finalizer_block_copy=state.serving_index.get("finalizer_block_copy"),
    )
    state.failure_report_by_field.update(state.full_rebuild_metrics)
    state.failure_report_by_field["serving_index"] = state.serving_index
    ptg_attr("_emit_ptg2_publish_progress")(
        "snapshot tables published",
        completed_steps=6,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="PTG manifest snapshot tables published",
        serving_rates=state.serving_index.get("serving_rates"),
        rate_count=state.serving_index.get("rate_count"),
        **({"stage_id": "ptg2_v4_publication", "stage_ordinal": 6} if state.is_provider_graph_v4 else {}),
    )


async def _collect_pre_publish_evidence(
    state: LeaseRunState,
    all_results: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any], dict[str, Any], int | None, dict[str, Any] | None, Any]:
    """Validate source identity traces and publish the shared source dictionary."""
    source_identity_traces = ptg_attr("_shared_v3_identity_trace_pairs_from_results")(all_results)
    source_set = ptg_attr("_shared_v3_source_set_metadata")(
        source_identity_traces, expected_source_count=state.shared_input_identity.source_count
    )
    quarantine = ptg_attr("_shared_v3_provider_identifier_quarantine")(state.successful_files)
    tin_only_count = ptg_attr("_sum_v4_tin_only_audits")(state.successful_files) if state.is_provider_graph_v4 else None
    invalid_price_evidence = ptg_attr("_invalid_price_exclusion_publication_evidence")(
        state.options_by_name.get(INVALID_PRICE_EXCLUSION_POLICY_FIELD), state.successful_files
    )
    source_assignments = await ptg_attr("_publish_shared_v3_source_dictionary")(
        shared_input_identity=state.shared_input_identity,
        identity_trace_pairs=source_identity_traces,
        snapshot_id=state.snapshot_id,
        expected_source_set=source_set,
    )
    await ptg_attr("flush_error_log")(state.classes["ImportLog"])
    return (
        source_identity_traces,
        source_set,
        quarantine,
        tin_only_count,
        invalid_price_evidence,
        source_assignments,
    )


async def publish_scanned_shared_layout(state: LeaseRunState) -> None:
    """Validate scans, publish shared dictionary, merge copy files, and seal shared layout."""
    _update_post_scan_failure_report(state)
    _validate_post_scan_completeness(state)
    all_results = state.successful_files + state.skipped_files
    (
        source_identity_traces,
        source_set,
        quarantine,
        tin_only_count,
        invalid_price_evidence,
        source_assignments,
    ) = await _collect_pre_publish_evidence(state, all_results)
    monotonic = ptg_attr("_ptg2_monotonic")
    state.data_seconds = monotonic() - state.data_started_monotonic
    publish_started = monotonic()
    ptg_attr("write_live_progress")(
        phase="publishing", pct=90 if state.is_provider_graph_v4 else 92, message="publishing PTG snapshot"
    )
    precompile_options = (
        {"stage_start_pct": 90.0, "stage_end_pct": 92.0, "stage_id": "ptg2_v4_precompile", "stage_ordinal": 4}
        if state.is_provider_graph_v4
        else {}
    )
    ptg_attr("_emit_ptg2_publish_progress")(
        "starting",
        completed_steps=0,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="starting PTG snapshot publish",
        **precompile_options,
    )
    has_serving = any(
        file_result.get("source_type") == "in_network" and not file_result.get("skipped")
        for file_result in state.successful_files
    )
    if not has_serving:
        raise RuntimeError("strict V3 import produced no publishable in-network source files")
    await _merge_manifest_copy_files(state, precompile_options)
    manifest_artifacts = ptg_attr("_collect_manifest_artifacts")(all_results)
    tax_artifacts = (
        ptg_attr("_bound_tax_identity_source_artifacts")(all_results, source_assignments)
        if state.is_provider_graph_v4
        else None
    )
    state.pending_strict_v3.graph_artifacts_map = manifest_artifacts
    await _publish_shared_layout_tables(
        state,
        _SharedLayoutPublishEvidence(
            source_identity_traces=source_identity_traces,
            source_set=source_set,
            provider_identifier_quarantine=quarantine,
            empty_npi_tin_only_count=tin_only_count,
            invalid_price_exclusion_evidence=invalid_price_evidence,
            manifest_artifacts=manifest_artifacts,
            tax_identity_source_artifacts=tax_artifacts,
            precompile_progress_options=precompile_options,
        ),
    )
    state.publish_seconds = monotonic() - publish_started


def _build_publish_timings_and_report(state: LeaseRunState) -> tuple[dict[str, float], dict[str, Any]]:
    serving_timings = state.serving_index.get("timings", {}) if isinstance(state.serving_index, dict) else {}
    timing_by_metric: dict[str, float] = {
        "setup_seconds": state.data_started_monotonic - state.import_started_monotonic,
        "data_seconds": state.data_seconds,
        "publish_seconds": state.publish_seconds,
        "manifest_precopy_merge_seconds": state.manifest_precopy_merge_seconds,
    }
    for key, stage_seconds in state.setup_seconds_by_stage.items():
        timing_by_metric[f"setup_{key}_seconds"] = stage_seconds
    if isinstance(serving_timings, dict):
        for key, stage_seconds in serving_timings.items():
            try:
                timing_key = f"serving_{key}" if key in timing_by_metric else key
                timing_by_metric[timing_key] = float(stage_seconds)
            except TypeError, ValueError:
                continue
    report_by_field: dict[str, Any] = {
        **state.failure_report_by_field,
        "serving_index": state.serving_index,
        "timings": timing_by_metric,
        "manifest_precopy_merge": state.manifest_merge_metrics_by_name,
        "data_domains": [
            PTG2_DOMAIN_IN_NETWORK,
            *([PTG2_DOMAIN_ALLOWED_AMOUNT] if state.successful_allowed_files else []),
        ],
    }
    if state.successful_allowed_files:
        report_by_field.update(
            {
                "allowed_amount_index": ptg_attr("_allowed_amount_index_manifest")(
                    state.allowed_metrics_by_name,
                    source_key=state.source_key_val,
                    previous_snapshot_id=state.previous_allowed_snapshot_id,
                ),
                **state.allowed_metrics_by_name,
            }
        )
    if isinstance(state.serving_index, dict):
        authoritative = state.serving_index.get("serving_rates", state.serving_index.get("rate_count"))
        if authoritative is not None:
            report_by_field["serving_rates"] = int(authoritative)
            report_by_field["rate_count"] = int(authoritative)
    return timing_by_metric, report_by_field


async def stage_activate_and_complete(state: LeaseRunState) -> dict[str, Any]:
    """Stage validated candidate, optionally activate pointers, refresh addresses, and persist completion."""
    post_publish_started = ptg_attr("_ptg2_monotonic")()
    post_publish_seconds_by_stage: dict[str, float] = {}
    post_publish_timer = ptg_override("_StageTimer", _StageTimer)(post_publish_seconds_by_stage, post_publish_started)
    validated_at = ptg_override("_utcnow", _utcnow)()
    timing_by_metric, report_by_field = _build_publish_timings_and_report(state)
    activation_status, snapshot_status = await _stage_and_optionally_activate(
        state, validated_at, timing_by_metric, report_by_field
    )
    ptg_attr("release_current_artifact_lease")()
    post_publish_timer.mark("logical_candidate_and_optional_pointer_cutover")
    address_refresh_result = await _run_post_cutover_maintenance(
        state,
        report_by_field=report_by_field,
        timing_by_metric=timing_by_metric,
        activation_status=activation_status,
        post_publish_started=post_publish_started,
        post_publish_timer=post_publish_timer,
    )
    return _emit_completion_and_build_result(
        state,
        report_by_field=report_by_field,
        timing_by_metric=timing_by_metric,
        activation_status=activation_status,
        snapshot_status=snapshot_status,
        address_refresh_result=address_refresh_result,
    )


async def _activate_staged_candidate(
    state: LeaseRunState,
    candidate_attributes: dict[str, Any],
    report_by_field: dict[str, Any],
) -> tuple[str, str]:
    """Activate live source pointers for a newly staged candidate snapshot."""
    activated_at = ptg_override("_utcnow", _utcnow)()
    activate_attrs = ptg_override("activated_snapshot_attributes", activated_snapshot_attributes)
    await ptg_attr("_publish_ptg2_source_pointers")(
        source_key=state.source_key_val,
        snapshot_id=state.snapshot_id,
        previous_snapshot_id=state.previous_snapshot_id,
        import_month=state.import_month_value,
        updated_at=activated_at,
        snapshot_attributes=activate_attrs(
            candidate_attributes, activated_at=activated_at, activation_mode="automatic"
        ),
    )
    state.is_current_pointer_published = True
    if state.successful_allowed_files:
        report_by_field["allowed_amount_pointer"] = await ptg_attr("_publish_allowed_current_pointer")(
            source_key=state.source_key_val,
            snapshot_id=state.snapshot_id,
            previous_snapshot_id=state.previous_allowed_snapshot_id,
            import_month=state.import_month_value,
            updated_at=activated_at,
        )
        state.allowed_snapshot_state_by_name["published"] = True
    return "activated", PTG2_STATUS_PUBLISHED


async def _stage_and_optionally_activate(
    state: LeaseRunState,
    validated_at: Any,
    timing_by_metric: dict[str, float],
    report_by_field: dict[str, Any],
) -> tuple[str, str]:
    """Stage the validated candidate snapshot and optionally cut over live pointers."""
    snapshot_publish_by_field = {
        "snapshot_id": state.snapshot_id,
        "import_run_id": state.import_run_id,
        "import_month": state.import_month_value,
        "status": PTG2_STATUS_VALIDATED,
        "created_at": state.now,
        "validated_at": validated_at,
        "published_at": None,
        "previous_snapshot_id": state.previous_snapshot_id,
        "manifest": {**report_by_field, "timings": dict(timing_by_metric)},
    }
    if not isinstance(state.serving_index, dict) or state.serving_index.get("shared_snapshot_key") is None:
        raise RuntimeError("strict V3 publish did not return a shared snapshot key")
    shared_snapshot_key = int(state.serving_index["shared_snapshot_key"])
    ptg_attr("_emit_ptg2_publish_progress")(
        "staging validated candidate",
        completed_steps=6,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="binding validated PTG candidate without changing live pointers",
    )
    candidate_result = await ptg_attr("_stage_ptg2_source_candidate")(
        source_key=state.source_key_val,
        snapshot_id=state.snapshot_id,
        import_month=state.import_month_value,
        updated_at=validated_at,
        snapshot_attributes=snapshot_publish_by_field,
        shared_snapshot_key=shared_snapshot_key,
        coverage_scope_id=state.shared_input_identity.coverage_scope_id,
        coverage_plan_scopes=state.shared_input_identity.logical_plans,
    )
    state.candidate_stage_flags_by_name["staged"] = True
    candidate_attributes = dict(candidate_result["candidate_attributes"])
    if not state.should_auto_activate_candidates:
        return "deferred", PTG2_STATUS_VALIDATED
    return await _activate_staged_candidate(state, candidate_attributes, report_by_field)


async def _enqueue_address_refresh_and_cleanup_scratch(
    state: LeaseRunState,
    post_publish_timer: _StageTimer,
) -> dict[str, Any]:
    """Enqueue optional address refresh and clean file-local scratch outputs."""
    emit_progress = ptg_attr("_emit_ptg2_publish_progress")
    emit_progress(
        "cleaning old source tables",
        completed_steps=7,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="cleaning old PTG source tables",
    )
    emit_progress(
        "address refresh",
        completed_steps=7,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="checking PTG address-refresh follow-up",
    )
    address_refresh_result = (
        await ptg_attr("_enqueue_address_refresh_after_import")(
            source_key=state.source_key_val,
            snapshot_id=state.snapshot_id,
            import_run_id=state.import_run_id,
            has_serving_files=True,
            source_scoped_compact=True,
            test_mode=state.request.test_mode,
        )
        if state.should_auto_activate_candidates
        else {"status": "skipped", "reason": "candidate-activation-deferred"}
    )
    post_publish_timer.mark("address_refresh")
    ptg_attr("_cleanup_manifest_copy_entries")(state.pending_strict_v3.copy_entries_by_kind)
    ptg_attr("_cleanup_strict_v3_graph_artifacts")(state.pending_strict_v3.graph_artifacts_map)
    state.pending_strict_v3.copy_entries_by_kind = {}
    state.pending_strict_v3.graph_artifacts_map = {}
    post_publish_timer.mark("scratch_cleanup")
    return address_refresh_result


async def _run_post_cutover_maintenance(
    state: LeaseRunState,
    *,
    report_by_field: dict[str, Any],
    timing_by_metric: dict[str, float],
    activation_status: str,
    post_publish_started: float,
    post_publish_timer: _StageTimer,
) -> dict[str, Any]:
    """Persist final completion metadata and clean terminal stage and legacy tables."""
    address_refresh_result = await _enqueue_address_refresh_and_cleanup_scratch(state, post_publish_timer)
    refresh_status = address_refresh_result.get("status") if isinstance(address_refresh_result, dict) else None
    emit_progress = ptg_attr("_emit_ptg2_publish_progress")
    emit_progress(
        "persisting completion",
        completed_steps=7,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="persisting final PTG import state",
        address_refresh_status=refresh_status,
    )
    report_by_field["address_refresh"] = address_refresh_result
    report_by_field["activation_status"] = activation_status
    completed_cls = ptg_attr("_CompletedImportPersistence")
    await ptg_attr("_persist_completed_ptg2_import_run")(
        completed_cls(
            import_run_id=state.import_run_id,
            snapshot_id=state.snapshot_id,
            manifest_stage_table=state.ptg2_manifest_stage_table,
            import_month=state.import_month_value,
            started_at=state.now,
            options=state.options_by_name,
            report_payload=report_by_field,
            timing_payload=timing_by_metric,
            import_started_monotonic=state.import_started_monotonic,
            post_publish_started_monotonic=post_publish_started,
            post_publish_stage_timer=post_publish_timer,
        )
    )
    stage_table_names = ptg_attr("_ptg2_manifest_stage_table_names")(state.ptg2_manifest_stage_table)
    state.ptg2_manifest_stage_table = None
    await ptg_attr("_has_cleaned_terminal_stages")(
        stage_table_names=stage_table_names, snapshot_id=state.snapshot_id, internal_run_id=state.import_run_id
    )
    if state.should_auto_activate_candidates:
        await ptg_attr("_has_cleaned_old_source_state")(source_key=state.source_key_val, snapshot_id=state.snapshot_id)
    emit_progress(
        "validated",
        completed_steps=8,
        total_steps=_PUBLISH_PROGRESS_TOTAL,
        message_text="PTG publish validation complete",
        address_refresh_status=refresh_status,
    )
    return address_refresh_result


def _emit_import_done_telemetry(
    state: LeaseRunState,
    *,
    report_by_field: dict[str, Any],
    timing_by_metric: dict[str, float],
    activation_status: str,
    snapshot_status: str,
) -> None:
    """Emit structured completion log line and terminal live-progress update."""
    done_line = (
        "PTG2_IMPORT_DONE"
        f"\timport_run_id={state.import_run_id}"
        f"\tsnapshot_id={state.snapshot_id}"
        f"\tstatus={snapshot_status}"
        f"\tactivation_status={activation_status}"
        f"\tfiles_processed={state.processed_file_count_map['done']}"
        f"\tfiles_failed={len(state.failed_files)}"
        f"\tserving_rates={report_by_field.get('serving_rates', 'unknown')}"
        f"\ttotal_seconds={timing_by_metric['total_seconds']:.2f}"
        f"\tsetup_seconds={timing_by_metric['setup_seconds']:.2f}"
        f"\tdata_seconds={timing_by_metric['data_seconds']:.2f}"
        f"\tpublish_seconds={timing_by_metric['publish_seconds']:.2f}"
        f"\tpost_publish_seconds={timing_by_metric['post_publish_seconds']:.2f}"
        f"\tindex_seconds={float(timing_by_metric.get('index_seconds', 0.0)):.2f}"
        f"\tanalyze_seconds={float(timing_by_metric.get('analyze_seconds', 0.0)):.2f}"
    )
    ptg_override("_emit_screen_line", _emit_screen_line)(done_line)
    ptg_logger().info(done_line)
    ptg_attr("write_live_progress")(
        status="succeeded",
        phase="succeeded",
        unit="files",
        done=state.processed_file_count_map["done"],
        total=state.attempted_files,
        pct=100,
        eta_seconds=0,
        message=(
            "PTG import succeeded"
            if state.should_auto_activate_candidates
            else "PTG candidate validated; live pointers unchanged"
        ),
    )


def _emit_completion_and_build_result(
    state: LeaseRunState,
    *,
    report_by_field: dict[str, Any],
    timing_by_metric: dict[str, float],
    activation_status: str,
    snapshot_status: str,
    address_refresh_result: dict[str, Any],
) -> dict[str, Any]:
    """Emit completion telemetry and construct the public PTG2 import result dict."""
    _emit_import_done_telemetry(
        state,
        report_by_field=report_by_field,
        timing_by_metric=timing_by_metric,
        activation_status=activation_status,
        snapshot_status=snapshot_status,
    )
    return {
        "status": "succeeded",
        "arch_version": "postgres_binary_v3",
        "storage_generation": state.shared_storage_generation,
        "activation_status": activation_status,
        "snapshot_status": snapshot_status,
        "import_run_id": state.import_run_id,
        "snapshot_id": state.snapshot_id,
        "source_key": state.source_key_val,
        "import_month": state.import_month_value.isoformat(),
        "jobs_discovered": state.jobs_discovered_before_dedupe,
        "jobs_unique": len(state.jobs),
        "duplicate_jobs_skipped": state.duplicate_jobs_skipped,
        "duplicate_raw_files_skipped": state.duplicate_raw_files_skipped,
        "files_attempted": state.attempted_files,
        "files_processed": state.processed_file_count_map["done"],
        "files_failed": len(state.failed_files),
        "files_skipped": len(state.skipped_files),
        "serving_rates": report_by_field.get("serving_rates"),
        "rate_count": report_by_field.get("rate_count"),
        "source_file_versions": ptg_attr("_source_file_versions_from_results")(
            state.successful_files + state.skipped_files
        ),
        **ptg_attr("_frozen_manifest_result_fields")(report_by_field),
        "address_refresh": address_refresh_result,
        **state.allowed_metrics_by_name,
        **state.full_rebuild_metrics,
        "timings": timing_by_metric,
    }


async def _cleanup_lease_resources(state: LeaseRunState) -> None:
    try:
        await ptg_attr("_stop_ptg2_import_heartbeat")(state.ptg2_import_heartbeat_task)
    finally:
        try:
            ptg_attr("_cleanup_manifest_copy_entries")(state.pending_strict_v3.copy_entries_by_kind)
            ptg_attr("_cleanup_strict_v3_graph_artifacts")(state.pending_strict_v3.graph_artifacts_map)
        finally:
            try:
                await state.source_import_lock.__aexit__(None, None, None)
            except Exception:
                ptg_logger().warning("Failed to release PTG2 source import lock", exc_info=True)
            finally:
                ptg_attr("reset_live_progress_context")(state.live_token)


async def run_main_with_artifact_lease(request: LeaseRunRequest) -> dict[str, Any]:
    """Orchestrate one PTG2 import lifecycle under an already-active artifact lease."""
    state = ptg_override("build_initial_lease_state", build_initial_lease_state)(request)
    stale_fence_cls = ptg_attr("StaleMetadataFenceError")
    stage_freshness_cls = ptg_override("PTG2ArtifactStageFreshnessError", PTG2ArtifactStageFreshnessError)
    freshness_err_cls = ptg_attr("PTG2FullRebuildFreshnessError")
    early_result = await initialize_and_claim_snapshot(state)
    if early_result is not None:
        return early_result
    try:
        state.ptg2_import_heartbeat_task = asyncio.create_task(
            ptg_attr("_heartbeat_ptg2_import_run")(state.import_run_id),
            name=f"ptg2-import-heartbeat:{state.import_run_id}",
        )
        state.setup_stage_timer.mark("initial_status_rows")
        await discover_and_select_jobs(state)
        allowed_only_result = await process_allowed_lane_or_return_early(state)
        if allowed_only_result is not None:
            return allowed_only_result
        reused_result = await prepare_in_network_stage_and_download(state)
        if reused_result is not None:
            return reused_result
        await execute_bounded_in_network_scans(state)
        await publish_scanned_shared_layout(state)
        return await stage_activate_and_complete(state)
    except stale_fence_cls:
        ptg_attr("write_live_progress")(
            status="failed", phase="fenced", eta_seconds=0, message="PTG import stopped: attempt was reconciled"
        )
        raise
    except asyncio.CancelledError as exc:
        await mark_lease_import_failed(
            state, "worker task was cancelled", progress_message="PTG import interrupted: worker task was cancelled"
        )
        ptg_attr("_attach_full_rebuild_failure_metrics")(exc, state.failure_report_by_field)
        raise
    except stage_freshness_cls as exc:
        freshness_error = freshness_err_cls(
            "controlled full rebuild repeated an artifact stage; create a new attempt after correcting the dataflow",
            ptg_attr("_full_rebuild_proof_metrics")(
                state.full_rebuild_stage_tracker.snapshot(),
                full_rebuild_scope_digest=state.rebuild_scope_digest,
                shared_layout_reused=bool(state.failure_report_by_field.get("shared_layout_reused")),
                shared_layout_reused_at_seal=bool(state.failure_report_by_field.get("shared_layout_reused_at_seal")),
            ),
        )
        await mark_lease_import_failed(state, freshness_error)
        ptg_attr("_attach_full_rebuild_failure_metrics")(freshness_error, state.failure_report_by_field)
        raise freshness_error from exc
    except Exception as exc:
        if ptg_attr("is_stale_metadata_fence_error")(exc):
            ptg_attr("write_live_progress")(
                status="failed", phase="fenced", eta_seconds=0, message="PTG import stopped: attempt was reconciled"
            )
            ptg_attr("raise_stale_metadata_fence")(exc)
        await mark_lease_import_failed(state, exc)
        ptg_attr("_attach_full_rebuild_failure_metrics")(exc, state.failure_report_by_field)
        raise
    finally:
        await _cleanup_lease_resources(state)

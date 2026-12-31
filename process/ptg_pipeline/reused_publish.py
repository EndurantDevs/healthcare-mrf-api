# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reused shared V3/V4 layout evidence validation and candidate publication."""

from __future__ import annotations

import datetime
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from process.ptg_parts.domain import (
    PTG2_DOMAIN_ALLOWED_AMOUNT,
    PTG2_DOMAIN_IN_NETWORK,
    PTG2_STATUS_PUBLISHED,
    PTG2_STATUS_VALIDATED,
    PTG2DownloadedJob,
)
from process.ptg_parts.frozen_rate_binding import INVALID_PRICE_EXCLUSION_POLICY_FIELD
from process.ptg_parts.input_artifact_retention import release_current_artifact_lease
from process.ptg_parts.live_progress import write_live_progress
from process.ptg_parts.progress import _utcnow
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_shared_blocks import PTG2_V3_SHARED_GENERATION
from process.ptg_parts.ptg2_shared_reuse import shared_logical_artifact_metadata, shared_physical_artifact_identity
from process.ptg_parts.ptg2_shared_snapshot_publish import validate_reused_snapshot_sources
from process.ptg_parts.ptg2_tax_identity_source_binding import build_tax_source_bindings
from process.ptg_parts.ptg2_tax_identity_source_validation import validate_reused_tax_identity_source_projection
from process.ptg_parts.ptg2_v4_preflight import configured_tin_token_policy_id
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_SHARED_GENERATION
from process.ptg_parts.source_pointers import (
    _publish_ptg2_source_pointers,
    _stage_ptg2_source_candidate,
    activated_snapshot_attributes,
)
from process.ptg_parts.values import build_source_trace_set
from process.ptg_pipeline.compat import ptg_attr, ptg_override
from process.ptg_pipeline.strict_v3_parse import _StageTimer
from process.ptg_pipeline.toc_processing import _record_in_network_file_provenance


@dataclass(frozen=True)
class _ReusedSharedV3AllowedContext:
    successful_files: Sequence[Mapping[str, Any]]
    lane_report_by_field: Mapping[str, Any]
    previous_snapshot_id: str | None
    snapshot_state_by_name: dict[str, bool]


@dataclass(frozen=True)
class _ReusedSharedV3PublicationInputs:
    downloaded_jobs: Sequence[PTG2DownloadedJob]
    shared_input_identity: Any
    classes: Mapping[str, type]
    layout_manifest: Mapping[str, Any] | None
    shared_snapshot_key: int
    semantic_fingerprint: bytes
    coverage_scope_id: bytes
    coverage_plan_scopes: Sequence[Any]
    snapshot_id: str
    import_run_id: str
    source_key: str
    import_month: datetime.date
    previous_snapshot_id: str | None
    started_at: datetime.datetime
    options: Mapping[str, Any]
    allowed_context: _ReusedSharedV3AllowedContext | None
    manifest_stage_table: str | None
    test_mode: bool
    import_started_monotonic: float
    candidate_stage_flags_by_name: dict[str, bool] | None = None
    expected_generation: str = PTG2_V3_SHARED_GENERATION


@dataclass(frozen=True)
class _ReusedSharedV3Evidence:
    allowed_metrics_by_name: dict[str, int | bool]
    source_file_versions: list[dict[str, Any]]
    source_trace_hashes: set[str]
    network_names: set[str]
    source_provenance_entries: list[dict[str, Any]]
    frozen_rate_file_proof: Mapping[str, Any] | None


@dataclass(frozen=True)
class _ReusedSharedV3PublicationState:
    serving_index: dict[str, Any]
    rate_count: int
    auto_activate: bool
    validated_at: datetime.datetime
    timings_by_phase: dict[str, float]
    publish_report_map: dict[str, Any]
    post_publish_started_monotonic: float
    post_publish_stage_timer: _StageTimer


def _validated_allowed_reuse_evidence(
    publication: _ReusedSharedV3PublicationInputs,
) -> tuple[dict[str, int | bool], list[dict[str, Any]]]:
    allowed_context = publication.allowed_context
    if allowed_context is None:
        return {}, []
    allowed_files = [dict(file_result) for file_result in allowed_context.successful_files]
    if not allowed_files:
        raise RuntimeError("reused strict V3 mixed publication is missing allowed results")
    allowed_metrics_by_name = ptg_attr("_allowed_amount_metrics_from_results")(allowed_files)
    if not bool(allowed_metrics_by_name.get("allowed_amount_evidence")):
        raise RuntimeError("reused strict V3 mixed publication has no allowed payment evidence")
    return (
        allowed_metrics_by_name,
        ptg_attr("_source_file_versions_from_results")(allowed_files),
    )


async def _collect_reused_source_evidence(
    publication: _ReusedSharedV3PublicationInputs,
) -> tuple[
    list[dict[str, Any]],
    set[str],
    set[str],
    list[dict[str, Any]],
]:
    source_file_versions: list[dict[str, Any]] = []
    source_trace_hashes: set[str] = set()
    network_names: set[str] = set()
    source_provenance_entries: list[dict[str, Any]] = []
    for downloaded in publication.downloaded_jobs:
        if downloaded.error or downloaded.raw_artifact is None or downloaded.logical_artifact is None:
            raise RuntimeError("reusable strict V3 input contains an incomplete download")
        job = downloaded.job
        if str(job.get("type") or "").strip().lower() != "in_network":
            raise RuntimeError("strict V3 fast reuse currently requires in-network-only inputs")
        provenance = await ptg_override("_record_in_network_file_provenance", _record_in_network_file_provenance)(
            job,
            publication.classes,
            raw_artifact=downloaded.raw_artifact,
            logical_artifact=downloaded.logical_artifact,
            import_run_id=publication.import_run_id,
        )
        source_trace_hash = str(provenance["source_trace_hash"])
        source_trace_hashes.add(source_trace_hash)
        source_provenance_entries.append(
            {
                **ptg_override("shared_physical_artifact_identity", shared_physical_artifact_identity)(
                    downloaded
                ).as_dict(),
                **ptg_override("shared_logical_artifact_metadata", shared_logical_artifact_metadata)(downloaded),
                "source_trace_hash": source_trace_hash,
            }
        )
        network_names.update(provenance["network_names"])
        source_file_versions.append(
            {
                "source_type": "in_network",
                "url": str(job.get("url") or ""),
                "file_id": provenance["file_row"].get("file_id"),
                **ptg_attr("_source_version_summary")(provenance["source_version"]),
            }
        )
    return (
        source_file_versions,
        source_trace_hashes,
        network_names,
        source_provenance_entries,
    )


async def _reused_shared_v3_evidence(
    publication: _ReusedSharedV3PublicationInputs,
) -> _ReusedSharedV3Evidence:
    allowed_metrics_by_name, allowed_source_file_versions = ptg_override(
        "_validated_allowed_reuse_evidence", _validated_allowed_reuse_evidence
    )(publication)
    (
        source_file_versions,
        source_trace_hashes,
        network_names,
        source_provenance_entries,
    ) = await ptg_override("_collect_reused_source_evidence", _collect_reused_source_evidence)(publication)
    source_file_versions.extend(allowed_source_file_versions)
    frozen_rate_file_proof = ptg_attr("_frozen_rate_file_proof")(
        publication.options,
        [
            {
                "source_type": source_version.get("source_type"),
                "url": source_version.get("url"),
                "success": True,
                "summary": source_version,
            }
            for source_version in source_file_versions
        ],
    )
    return ptg_override("_ReusedSharedV3Evidence", _ReusedSharedV3Evidence)(
        allowed_metrics_by_name=allowed_metrics_by_name,
        source_file_versions=source_file_versions,
        source_trace_hashes=source_trace_hashes,
        network_names=network_names,
        source_provenance_entries=source_provenance_entries,
        frozen_rate_file_proof=frozen_rate_file_proof,
    )


async def _validate_reused_tax_identity_source_metadata(
    publication: _ReusedSharedV3PublicationInputs,
    serving_index: Mapping[str, Any],
    source_assignments: Iterable[Any],
) -> None:
    """Require sealed source-local evidence for a reused V4 layout."""

    if publication.expected_generation != PTG2_V4_SHARED_GENERATION:
        return
    provider_graph = serving_index.get("provider_graph")
    source_metadata = (
        provider_graph.get("provider_tax_identity_source") if isinstance(provider_graph, Mapping) else None
    )
    aggregate_metadata = provider_graph.get("provider_tax_identity") if isinstance(provider_graph, Mapping) else None
    if not isinstance(source_metadata, Mapping) or not isinstance(
        aggregate_metadata,
        Mapping,
    ):
        raise RuntimeError("reusable PTG V4 layout lacks complete tax identity evidence")
    binding_index = ptg_override("build_tax_source_bindings", build_tax_source_bindings)(source_assignments)
    expected_bindings = tuple(
        sorted(
            (binding.as_dict() for binding in binding_index.values()),
            key=lambda binding: int(str(binding["source_key"])),
        )
    )
    physical_options = publication.shared_input_identity.payload.get("physical_options")
    expected_token_policy_id = (
        physical_options.get("tin_token_policy_id") if isinstance(physical_options, Mapping) else None
    )
    if expected_token_policy_id is None:
        expected_token_policy_id = ptg_override("configured_tin_token_policy_id", configured_tin_token_policy_id)()
    await ptg_override(
        "validate_reused_tax_identity_source_projection", validate_reused_tax_identity_source_projection
    )(
        schema_name=ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)(),
        snapshot_key=int(publication.shared_snapshot_key),
        expected_bindings=expected_bindings,
        sealed_metadata=source_metadata,
        aggregate_metadata=aggregate_metadata,
        expected_token_policy_id=expected_token_policy_id,
    )


async def _publish_reused_serving_metadata(
    publication: _ReusedSharedV3PublicationInputs,
    evidence: _ReusedSharedV3Evidence,
) -> dict[str, Any]:
    physical_options_by_name = dict(publication.shared_input_identity.payload.get("physical_options") or {})
    serving_index = ptg_attr("_reused_shared_v3_serving_index")(
        publication.layout_manifest,
        source_key=publication.source_key,
        shared_snapshot_key=publication.shared_snapshot_key,
        expected_generation=publication.expected_generation,
        expected_invalid_price_exclusion_sha256=physical_options_by_name.get(INVALID_PRICE_EXCLUSION_POLICY_FIELD),
    )
    serving_index["coverage_scope_id"] = bytes(publication.coverage_scope_id).hex()
    serving_index["source_trace_set_hash"] = ptg_override("build_source_trace_set", build_source_trace_set)(
        sorted(evidence.source_trace_hashes)
    )["source_trace_set_hash"]
    serving_index["network_names"] = sorted(
        evidence.network_names,
        key=str.casefold,
    )
    expected_source_count = publication.shared_input_identity.source_count
    if int(serving_index["source_count"]) != int(expected_source_count):
        raise RuntimeError("reusable strict V3 layout source_count does not match the complete physical input")
    source_set = ptg_attr("_shared_v3_source_set_metadata")(
        evidence.source_provenance_entries,
        expected_source_count=expected_source_count,
    )
    source_assignments = await ptg_attr("_publish_shared_v3_source_dictionary")(
        shared_input_identity=publication.shared_input_identity,
        identity_trace_pairs=evidence.source_provenance_entries,
        snapshot_id=publication.snapshot_id,
        expected_source_set=source_set,
    )
    serving_index["source_set"] = source_set
    await ptg_override("_validate_reused_tax_identity_source_metadata", _validate_reused_tax_identity_source_metadata)(
        publication,
        serving_index,
        source_assignments,
    )
    await ptg_override("validate_reused_snapshot_sources", validate_reused_snapshot_sources)(
        schema_name=ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)(),
        snapshot_key=int(publication.shared_snapshot_key),
        logical_snapshot_id=publication.snapshot_id,
        expected_generation=publication.expected_generation,
    )
    return serving_index


def _reused_shared_v3_publish_report(
    publication: _ReusedSharedV3PublicationInputs,
    evidence: _ReusedSharedV3Evidence,
    serving_index: dict[str, Any],
    timings_by_phase: dict[str, float],
    *,
    auto_activate: bool,
) -> tuple[dict[str, Any], int]:
    """Build the logical snapshot report for a physically reused layout."""

    rate_count = int(serving_index.get("serving_rates", serving_index.get("rate_count")) or 0)
    report_by_field = {
        "snapshot_id": publication.snapshot_id,
        "source_key": publication.source_key,
        "import_month": publication.import_month.isoformat(),
        "serving_index": serving_index,
        "serving_rates": rate_count,
        "rate_count": rate_count,
        "source_file_versions": evidence.source_file_versions,
        **ptg_attr("_frozen_publication_fields")(
            publication.options,
            evidence.frozen_rate_file_proof,
        ),
        "shared_layout_reused": True,
        "shared_snapshot_key": int(publication.shared_snapshot_key),
        "shared_semantic_fingerprint": bytes(publication.semantic_fingerprint).hex(),
        "coverage_scope_id": bytes(publication.coverage_scope_id).hex(),
        "activation_status": "activated" if auto_activate else "deferred",
        "data_domains": [
            PTG2_DOMAIN_IN_NETWORK,
            *([PTG2_DOMAIN_ALLOWED_AMOUNT] if publication.allowed_context is not None else []),
        ],
        "timings": timings_by_phase,
    }
    if publication.allowed_context is not None:
        report_by_field.update(
            {
                "allowed_amount_lane": dict(publication.allowed_context.lane_report_by_field),
                "allowed_amount_index": ptg_attr("_allowed_amount_index_manifest")(
                    evidence.allowed_metrics_by_name,
                    source_key=publication.source_key,
                    previous_snapshot_id=(publication.allowed_context.previous_snapshot_id),
                ),
                **evidence.allowed_metrics_by_name,
            }
        )
    return report_by_field, rate_count


def _new_reused_publication_state(
    publication: _ReusedSharedV3PublicationInputs,
    evidence: _ReusedSharedV3Evidence,
    serving_index: dict[str, Any],
) -> _ReusedSharedV3PublicationState:
    post_publish_started_monotonic = ptg_attr("_ptg2_monotonic")()
    post_publish_seconds_by_stage: dict[str, float] = {}
    stage_timer = ptg_override("_StageTimer", _StageTimer)(
        post_publish_seconds_by_stage,
        post_publish_started_monotonic,
    )
    timings_by_phase = {
        "data_seconds": 0.0,
        "publish_seconds": 0.0,
        "shared_layout_reuse_seconds": (post_publish_started_monotonic - publication.import_started_monotonic),
    }
    auto_activate = bool(publication.options.get("auto_activate_candidates", False))
    publish_report_map, rate_count = ptg_override("_reused_shared_v3_publish_report", _reused_shared_v3_publish_report)(
        publication,
        evidence,
        serving_index,
        timings_by_phase,
        auto_activate=auto_activate,
    )
    return ptg_override("_ReusedSharedV3PublicationState", _ReusedSharedV3PublicationState)(
        serving_index=serving_index,
        rate_count=rate_count,
        auto_activate=auto_activate,
        validated_at=ptg_override("_utcnow", _utcnow)(),
        timings_by_phase=timings_by_phase,
        publish_report_map=publish_report_map,
        post_publish_started_monotonic=post_publish_started_monotonic,
        post_publish_stage_timer=stage_timer,
    )


async def _stage_reused_shared_v3_candidate(
    publication: _ReusedSharedV3PublicationInputs,
    state: _ReusedSharedV3PublicationState,
) -> dict[str, Any]:
    snapshot_values_by_field = {
        "snapshot_id": publication.snapshot_id,
        "import_run_id": publication.import_run_id,
        "import_month": publication.import_month,
        "status": PTG2_STATUS_VALIDATED,
        "created_at": publication.started_at,
        "validated_at": state.validated_at,
        "published_at": None,
        "previous_snapshot_id": publication.previous_snapshot_id,
        "manifest": {
            **state.publish_report_map,
            "timings": dict(state.timings_by_phase),
        },
    }
    candidate_result = await ptg_override("_stage_ptg2_source_candidate", _stage_ptg2_source_candidate)(
        source_key=publication.source_key,
        snapshot_id=publication.snapshot_id,
        import_month=publication.import_month,
        updated_at=state.validated_at,
        snapshot_attributes=snapshot_values_by_field,
        shared_snapshot_key=int(publication.shared_snapshot_key),
        coverage_scope_id=bytes(publication.coverage_scope_id),
        coverage_plan_scopes=publication.coverage_plan_scopes,
    )
    if publication.candidate_stage_flags_by_name is not None:
        publication.candidate_stage_flags_by_name["staged"] = True
    return dict(candidate_result["candidate_attributes"])


async def _activate_reused_shared_v3_candidate(
    publication: _ReusedSharedV3PublicationInputs,
    state: _ReusedSharedV3PublicationState,
    candidate_attributes_by_field: dict[str, Any],
) -> str:
    if not state.auto_activate:
        return "deferred"
    activated_at = ptg_override("_utcnow", _utcnow)()
    if publication.allowed_context is not None:
        _, state.publish_report_map["allowed_amount_pointer"] = await ptg_attr(
            "_publish_mixed_candidate_current_pointers"
        )(
            source_key=publication.source_key,
            snapshot_id=publication.snapshot_id,
            previous_snapshot_id=publication.previous_snapshot_id,
            previous_allowed_snapshot_id=(publication.allowed_context.previous_snapshot_id),
            import_month=publication.import_month,
            updated_at=activated_at,
        )
        publication.allowed_context.snapshot_state_by_name["published"] = True
    else:
        await ptg_override("_publish_ptg2_source_pointers", _publish_ptg2_source_pointers)(
            source_key=publication.source_key,
            snapshot_id=publication.snapshot_id,
            previous_snapshot_id=publication.previous_snapshot_id,
            import_month=publication.import_month,
            updated_at=activated_at,
            snapshot_attributes=ptg_override("activated_snapshot_attributes", activated_snapshot_attributes)(
                candidate_attributes_by_field,
                activated_at=activated_at,
                activation_mode="automatic",
            ),
        )
    return "activated"


async def _complete_reused_shared_v3_publication(
    publication: _ReusedSharedV3PublicationInputs,
    state: _ReusedSharedV3PublicationState,
    *,
    activation_status: str,
) -> Mapping[str, Any]:
    ptg_override("release_current_artifact_lease", release_current_artifact_lease)()
    state.post_publish_stage_timer.mark("logical_candidate_and_optional_pointer_cutover")
    state.post_publish_stage_timer.mark("scratch_cleanup")
    address_refresh = (
        await ptg_attr("_enqueue_address_refresh_after_import")(
            source_key=publication.source_key,
            snapshot_id=publication.snapshot_id,
            import_run_id=publication.import_run_id,
            has_serving_files=True,
            source_scoped_compact=True,
            test_mode=publication.test_mode,
        )
        if state.auto_activate
        else {"status": "skipped", "reason": "candidate-activation-deferred"}
    )
    state.post_publish_stage_timer.mark("address_refresh")
    state.publish_report_map["address_refresh"] = address_refresh
    state.publish_report_map["activation_status"] = activation_status
    await ptg_attr("_persist_completed_ptg2_import_run")(
        ptg_attr("_CompletedImportPersistence")(
            import_run_id=publication.import_run_id,
            snapshot_id=publication.snapshot_id,
            manifest_stage_table=publication.manifest_stage_table,
            import_month=publication.import_month,
            started_at=publication.started_at,
            options=publication.options,
            report_payload=state.publish_report_map,
            timing_payload=state.timings_by_phase,
            import_started_monotonic=publication.import_started_monotonic,
            post_publish_started_monotonic=(state.post_publish_started_monotonic),
            post_publish_stage_timer=state.post_publish_stage_timer,
        )
    )
    if state.auto_activate:
        await ptg_attr("_has_cleaned_old_source_state")(
            source_key=publication.source_key,
            snapshot_id=publication.snapshot_id,
        )
    state.post_publish_stage_timer.mark("old_state_cleanup")
    return address_refresh


def _reused_shared_v3_result(
    publication: _ReusedSharedV3PublicationInputs,
    evidence: _ReusedSharedV3Evidence,
    state: _ReusedSharedV3PublicationState,
    address_refresh: Mapping[str, Any],
    *,
    activation_status: str,
) -> dict[str, Any]:
    allowed_result_fields = (
        {
            "allowed_amount_lane": dict(publication.allowed_context.lane_report_by_field),
            **evidence.allowed_metrics_by_name,
        }
        if publication.allowed_context is not None
        else {}
    )
    return {
        "status": "succeeded",
        "publish_status": "shared_layout_reused",
        "already_published": False,
        "shared_layout_reused": True,
        "storage_generation": str(publication.expected_generation),
        "activation_status": activation_status,
        "snapshot_status": (PTG2_STATUS_PUBLISHED if state.auto_activate else PTG2_STATUS_VALIDATED),
        "shared_snapshot_key": int(publication.shared_snapshot_key),
        "import_run_id": publication.import_run_id,
        "snapshot_id": publication.snapshot_id,
        "source_key": publication.source_key,
        "import_month": publication.import_month.isoformat(),
        "files_attempted": len(publication.downloaded_jobs),
        "files_processed": 0,
        "files_reused": len(publication.downloaded_jobs),
        "files_failed": 0,
        "serving_rates": state.rate_count,
        "rate_count": state.rate_count,
        "source_file_versions": evidence.source_file_versions,
        **allowed_result_fields,
        "address_refresh": address_refresh,
        "timings": state.timings_by_phase,
    }


async def _publish_reused_shared_v3_snapshot(
    **publication_options_by_name: Any,
) -> dict[str, Any]:
    """Publish a logical snapshot binding without rescanning identical content."""

    publication = ptg_override("_ReusedSharedV3PublicationInputs", _ReusedSharedV3PublicationInputs)(
        **publication_options_by_name
    )
    evidence = await ptg_override("_reused_shared_v3_evidence", _reused_shared_v3_evidence)(publication)
    serving_index = await ptg_override("_publish_reused_serving_metadata", _publish_reused_serving_metadata)(
        publication,
        evidence,
    )
    state = ptg_override("_new_reused_publication_state", _new_reused_publication_state)(
        publication,
        evidence,
        serving_index,
    )
    candidate_attributes_by_field = await ptg_override(
        "_stage_reused_shared_v3_candidate", _stage_reused_shared_v3_candidate
    )(publication, state)
    activation_status = await ptg_override(
        "_activate_reused_shared_v3_candidate", _activate_reused_shared_v3_candidate
    )(
        publication,
        state,
        candidate_attributes_by_field,
    )
    address_refresh = await ptg_override(
        "_complete_reused_shared_v3_publication", _complete_reused_shared_v3_publication
    )(
        publication,
        state,
        activation_status=activation_status,
    )
    ptg_override("write_live_progress", write_live_progress)(
        status="succeeded",
        phase="succeeded",
        unit="files",
        done=len(publication.downloaded_jobs),
        total=len(publication.downloaded_jobs),
        pct=100,
        eta_seconds=0,
        message="PTG import reused an identical PostgreSQL layout",
    )
    return ptg_override("_reused_shared_v3_result", _reused_shared_v3_result)(
        publication,
        evidence,
        state,
        address_refresh,
        activation_status=activation_status,
    )

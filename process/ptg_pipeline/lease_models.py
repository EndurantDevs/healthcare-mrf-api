# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Typed request, state, and option normalization models for PTG lease orchestration."""

from __future__ import annotations

import asyncio
import datetime
from collections.abc import Mapping
from dataclasses import dataclass, field, fields
from typing import Any

from process.ptg_parts.canonical import (
    canonical_json_dumps,
    default_ptg2_import_id,
    normalize_import_month,
    sha256_bytes,
)
from process.ptg_parts.cigna_toc_collection import validate_collection_proof
from process.ptg_parts.config import (
    PTG2_DEFAULT_KEEP_PARTIAL_ARTIFACTS,
    PTG2_DEFAULT_MANIFEST_DIRECT_COPY_TASKS,
    PTG2_DEFAULT_RUST_EVENT_QUEUE,
    PTG2_DEFAULT_RUST_WORKERS,
    PTG2_FILE_PROCESS_CONCURRENCY_ENV,
    PTG2_MANIFEST_DIRECT_COPY_TASKS_ENV,
    PTG2_RUST_EVENT_QUEUE_ENV,
    PTG2_RUST_WORKERS_ENV,
    _env_int,
    _ptg2_snapshot_arch_from_env,
    is_provider_graph_v4_enabled,
)
from process.ptg_parts.domain import PTG2DownloadedJob
from process.ptg_parts.frozen_rate_binding import (
    INVALID_PRICE_EXCLUSION_POLICY_FIELD,
    binding_option,
    frozen_internal_run_id,
    frozen_rate_binding_from_params,
    protected_frozen_tuple_presence,
)
from process.ptg_parts.frozen_rate_files import (
    FROZEN_RATE_FILE_SET_CONTRACT,
    assert_frozen_input_compatibility,
    bind_frozen_rate_set_to_scope,
)
from process.ptg_parts.import_rows import _normalize_import_id
from process.ptg_parts.ptg2_shared_blocks import PTG2_V3_SHARED_GENERATION
from process.ptg_parts.ptg2_shared_reuse import normalized_full_rebuild_scope_digest
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_SHARED_GENERATION
from process.ptg_parts.snapshot_tables import _normalize_source_key
from process.ptg_parts.source_download import PTG2FreshArtifactStageTracker
from process.ptg_parts.source_jobs import validated_in_network_urls
from process.ptg_pipeline.compat import ptg_attr, ptg_override
from process.ptg_pipeline.strict_v3_parse import _PendingStrictV3State, _StageTimer


@dataclass(frozen=True)
class LeaseRunRequest:
    """Immutable caller inputs forwarded from ``_main_with_artifact_lease``."""

    raw_inputs: Mapping[str, Any] = field(default_factory=dict)
    test_mode: bool = False
    toc_urls: list[str] | None = None
    toc_list: str | None = None
    in_network_url: str | None = None
    in_network_urls: list[str] | None = None
    allowed_url: str | None = None
    source_file_import_id: str | None = None
    frozen_rate_file_set_contract: str | None = None
    frozen_rate_files: list[dict[str, Any]] | None = None
    frozen_rate_file_set_sha256: str | None = None
    frozen_rate_file_count: int | None = None
    direct_rate_file_intent_sha256: str | None = None
    cigna_toc_collection_proof: dict[str, Any] | None = None
    invalid_price_exclusion_policy: Mapping[str, Any] | None = None
    provider_ref_url: str | None = None
    import_id: str | None = None
    source_key: str | None = None
    import_month: str | datetime.date | None = None
    max_files: int | None = None
    max_items: int | None = None
    plan_ids: list[str] | None = None
    plan_name_contains: list[str] | None = None
    plan_market_types: list[str] | None = None
    file_url_contains: list[str] | None = None
    source_network_names: list[str] | str | None = None
    reuse_raw_artifacts: bool = True
    keep_partial_artifacts: bool | None = None
    control_run_id: str | None = None
    control_attempt_id: str | None = None
    control_attempt_started_at: str | None = None
    full_rebuild_scope_digest: str | None = None

    def validation_inputs(self) -> dict[str, Any]:
        """Return an authoritative mapping for ``validated_in_network_urls``."""
        merged = dict(self.raw_inputs)
        for dataclass_field in fields(self):
            if dataclass_field.name != "raw_inputs":
                merged[dataclass_field.name] = getattr(self, dataclass_field.name)
        return merged


@dataclass
class LeaseRunState:
    """Mutable orchestration state threaded through PTG lease import phases."""

    request: LeaseRunRequest
    in_network_urls: list[str] | None
    import_started_monotonic: float
    import_month_value: datetime.date
    source_key_val: str
    snapshot_arch_version: str
    is_provider_graph_v4: bool
    shared_storage_generation: str
    normalized_direct_frozen_params_by_name: dict[str, Any]
    normalized_frozen_rate_files: list[dict[str, Any]]
    normalized_frozen_set_digest: str | None
    frozen_binding_by_name: dict[str, Any] | None
    rebuild_scope_digest: str | None
    should_reuse_raw_artifacts: bool
    should_keep_partial_artifacts: bool | None
    import_id_val: str
    import_run_id: str
    source_network_name_values: list[str]
    should_auto_activate_candidates: bool
    cigna_toc_collection_proof: dict[str, Any] | None
    options_by_name: dict[str, Any]
    snapshot_id: str
    live_token: Any
    max_bytes: int
    setup_seconds_by_stage: dict[str, float] = field(default_factory=dict)
    setup_stage_timer: _StageTimer = field(init=False)
    pending_strict_v3: _PendingStrictV3State = field(default_factory=lambda: _PendingStrictV3State({}, {}))
    full_rebuild_stage_tracker: Any = field(init=False)
    source_import_lock: Any = None
    now: datetime.datetime = field(default_factory=lambda: datetime.datetime.now(datetime.UTC).replace(tzinfo=None))
    observed_source_snapshot_id: str | None = None
    observed_allowed_snapshot_id: str | None = None
    previous_snapshot_id: str | None = None
    previous_allowed_snapshot_id: str | None = None
    failure_report_by_field: dict[str, Any] = field(default_factory=dict)
    stage_token: str = ""
    ptg2_manifest_stage_table: str | None = None
    ptg2_import_heartbeat_task: asyncio.Task[Any] | None = None
    shared_layout_reservation: Any = None
    shared_input_identity: Any = None
    shared_layout_build_token: str = ""
    file_process_concurrency: int = 1
    is_current_pointer_published: bool = False
    candidate_stage_flags_by_name: dict[str, bool] = field(default_factory=lambda: {"staged": False})
    allowed_snapshot_state_by_name: dict[str, bool] = field(default_factory=lambda: {"published": False})
    classes: dict[str, type] = field(default_factory=dict)
    data_started_monotonic: float = 0.0
    jobs: list[dict[str, Any]] = field(default_factory=list)
    jobs_discovered_before_dedupe: int = 0
    duplicate_jobs_skipped: int = 0
    toc_failures: list[dict[str, Any]] = field(default_factory=list)
    selected_jobs: list[dict[str, Any]] = field(default_factory=list)
    allowed_jobs: list[dict[str, Any]] = field(default_factory=list)
    successful_allowed_files: list[dict[str, Any]] = field(default_factory=list)
    allowed_metrics_by_name: dict[str, int | bool] = field(default_factory=dict)
    allowed_lane_report_by_field: dict[str, Any] = field(default_factory=dict)
    attempted_files: int = 0
    download_start_pct: float = 5.0
    scan_start_pct: float = 20.0
    processed_file_count_map: dict[str, int] = field(default_factory=lambda: {"done": 0})
    failed_files: list[dict[str, Any]] = field(default_factory=list)
    skipped_files: list[dict[str, Any]] = field(default_factory=list)
    successful_files: list[dict[str, Any]] = field(default_factory=list)
    buffered_downloads: list[PTG2DownloadedJob] = field(default_factory=list)
    duplicate_raw_files_skipped: int = 0
    file_progress_coordinator: Any = None
    serving_index: dict[str, Any] = field(default_factory=dict)
    full_rebuild_metrics: dict[str, Any] = field(default_factory=dict)
    manifest_merge_metrics_by_name: dict[str, Any] = field(default_factory=lambda: {"enabled": False})
    manifest_precopy_merge_seconds: float = 0.0
    data_seconds: float = 0.0
    publish_seconds: float = 0.0

    def __post_init__(self) -> None:
        stage_timer_cls = ptg_override("_StageTimer", _StageTimer)
        tracker_cls = ptg_override("PTG2FreshArtifactStageTracker", PTG2FreshArtifactStageTracker)
        self.setup_stage_timer = stage_timer_cls(self.setup_seconds_by_stage, self.import_started_monotonic)
        self.full_rebuild_stage_tracker = tracker_cls()

    def preflight_inputs(self) -> dict[str, Any]:
        """Return the input mapping inspected by ``check_v4_preflight_stage``."""
        return {
            "toc_urls": self.request.toc_urls,
            "toc_list": self.request.toc_list,
            "in_network_url": self.request.in_network_url,
            "in_network_urls": self.in_network_urls,
            "allowed_url": self.request.allowed_url,
            "cigna_toc_collection_proof": self.cigna_toc_collection_proof,
            "normalized_frozen_rate_files": self.normalized_frozen_rate_files,
        }


def _resolve_frozen_inputs(
    request: LeaseRunRequest,
    *,
    source_key_val: str | None,
    import_month_value: datetime.date,
) -> tuple[dict[str, Any], list[dict[str, Any]], str | None, dict[str, Any] | None]:
    normalized_params = ptg_attr("_normalized_direct_frozen_params")(
        {
            "source_file_import_id": request.source_file_import_id,
            "import_id": request.import_id,
            "source_key": source_key_val,
            "import_month": import_month_value,
            "plan_ids": request.plan_ids or [],
            "plan_market_types": request.plan_market_types or [],
            "frozen_rate_file_set_contract": request.frozen_rate_file_set_contract,
            "frozen_rate_files": request.frozen_rate_files,
            "frozen_rate_file_set_sha256": request.frozen_rate_file_set_sha256,
            "frozen_rate_file_count": request.frozen_rate_file_count,
            "direct_rate_file_intent_sha256": request.direct_rate_file_intent_sha256,
            INVALID_PRICE_EXCLUSION_POLICY_FIELD: request.invalid_price_exclusion_policy,
        }
    )
    has_frozen = ptg_override("protected_frozen_tuple_presence", protected_frozen_tuple_presence)(normalized_params)
    frozen_binding = (
        ptg_override("frozen_rate_binding_from_params", frozen_rate_binding_from_params)(normalized_params)
        if has_frozen
        else None
    )
    if not has_frozen:
        return normalized_params, [], None, None
    normalized_files = normalized_params["frozen_rate_files"]
    normalized_digest = normalized_params["frozen_rate_file_set_sha256"]
    ptg_override("assert_frozen_input_compatibility", assert_frozen_input_compatibility)(
        normalized_files,
        in_network_url=request.in_network_url,
        allowed_url=request.allowed_url,
        toc_urls=request.toc_urls,
        toc_list=request.toc_list,
        file_url_contains=request.file_url_contains,
        max_files=request.max_files,
    )
    return normalized_params, normalized_files, normalized_digest, frozen_binding


@dataclass(frozen=True)
class _LeaseNormalizedInputs:
    """Normalized request/environment inputs shared across option and state builders."""

    in_network_urls: list[str] | None
    import_started_monotonic: float
    import_month_value: datetime.date
    source_key_val: str | None
    snapshot_arch_version: str
    is_provider_graph_v4: bool
    shared_storage_generation: str
    normalized_params: dict[str, Any]
    normalized_files: list[dict[str, Any]]
    normalized_digest: str | None
    frozen_binding: dict[str, Any] | None
    rebuild_scope_digest: str | None
    should_reuse_raw_artifacts: bool
    should_keep_partial_artifacts: bool | None


def _resolve_import_identifiers(
    request: LeaseRunRequest,
    normalized: _LeaseNormalizedInputs,
) -> tuple[str, str, str]:
    """Resolve import_id, internal import_run_id, and required source_key."""
    if request.provider_ref_url:
        raise ValueError(
            "provider_ref_url is not supported by strict V3; provider references must come from each in-network source"
        )
    frozen_binding = normalized.frozen_binding
    explicit_id = str(frozen_binding["source_file_import_id"]) if frozen_binding is not None else request.import_id
    if not explicit_id:
        if normalized.normalized_digest is not None:
            explicit_id = ptg_attr("_frozen_ptg2_import_id")(
                normalized.import_month_value,
                normalized.source_key_val,
                frozen_rate_file_set_sha256=normalized.normalized_digest,
                frozen_rate_file_count=len(normalized.normalized_files),
                arch_variant=normalized.shared_storage_generation,
            )
        else:
            explicit_id = ptg_override("default_ptg2_import_id", default_ptg2_import_id)(
                normalized.import_month_value,
                normalized.source_key_val,
                {
                    "toc_urls": request.toc_urls,
                    "toc_list": request.toc_list,
                    "in_network_url": request.in_network_url,
                    "in_network_urls": normalized.in_network_urls,
                    "allowed_url": request.allowed_url,
                    "provider_ref_url": request.provider_ref_url,
                    "arch_variant": normalized.shared_storage_generation,
                },
            )
    import_id_val = ptg_override("_normalize_import_id", _normalize_import_id)(explicit_id)
    import_run_id = (
        ptg_override("frozen_internal_run_id", frozen_internal_run_id)(str(frozen_binding["source_file_import_id"]))
        if frozen_binding is not None
        else ptg_attr("_ptg2_import_run_id")(import_id_val, full_rebuild_scope_digest=normalized.rebuild_scope_digest)
    )
    resolved_source_key = normalized.source_key_val
    if resolved_source_key is None:
        if request.test_mode:
            resolved_source_key = ptg_override("_normalize_source_key", _normalize_source_key)(import_id_val)
        else:
            raise ValueError("PTG imports require --source-key")
    assert resolved_source_key is not None
    return import_id_val, import_run_id, resolved_source_key


def _runtime_tuning_options() -> dict[str, int]:
    """Read bounded worker, queue, and copy-task concurrency settings."""
    env_int = ptg_override("_env_int", _env_int)
    default_rust_workers = ptg_override("PTG2_DEFAULT_RUST_WORKERS", PTG2_DEFAULT_RUST_WORKERS)
    default_rust_queue = ptg_override("PTG2_DEFAULT_RUST_EVENT_QUEUE", PTG2_DEFAULT_RUST_EVENT_QUEUE)
    default_copy_tasks = ptg_override(
        "PTG2_DEFAULT_MANIFEST_DIRECT_COPY_TASKS", PTG2_DEFAULT_MANIFEST_DIRECT_COPY_TASKS
    )
    return {
        "scanner_workers": max(env_int(PTG2_RUST_WORKERS_ENV, default_rust_workers), 1),
        "scanner_event_queue": max(env_int(PTG2_RUST_EVENT_QUEUE_ENV, default_rust_queue), 1),
        "file_process_concurrency": max(env_int(PTG2_FILE_PROCESS_CONCURRENCY_ENV, 1), 1),
        "price_copy_tasks": max(env_int(PTG2_MANIFEST_DIRECT_COPY_TASKS_ENV, default_copy_tasks), 1),
    }


def _attach_proof_and_scope_options(
    request: LeaseRunRequest,
    normalized: _LeaseNormalizedInputs,
    options_by_name: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Attach validated Cigna collection proof and full-rebuild scope options."""
    validated_proof = request.cigna_toc_collection_proof
    if validated_proof is not None:
        validated_proof = ptg_override("validate_collection_proof", validate_collection_proof)(validated_proof)
        options_by_name["cigna_toc_collection_proof_sha256"] = ptg_override("sha256_bytes", sha256_bytes)(
            ptg_override("canonical_json_dumps", canonical_json_dumps)(validated_proof).encode("utf-8")
        )
    if normalized.rebuild_scope_digest is not None:
        options_by_name["full_rebuild_scope_digest"] = normalized.rebuild_scope_digest
    snapshot_options_by_name = (
        {**options_by_name, "toc_urls": [validated_proof["physical_index_url"]]}
        if validated_proof is not None
        else options_by_name
    )
    return snapshot_options_by_name, validated_proof


def _build_lease_options(
    request: LeaseRunRequest,
    normalized: _LeaseNormalizedInputs,
    *,
    source_key_val: str,
    source_network_name_values: list[str],
    should_auto_activate_candidates: bool,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None]:
    """Assemble snapshot options, deterministic snapshot-id options, and validated proof."""
    frozen_binding = normalized.frozen_binding
    options_by_name: dict[str, Any] = {
        "toc_urls": request.toc_urls or [],
        "toc_list": request.toc_list,
        "in_network_url": request.in_network_url,
        **({"in_network_urls": normalized.in_network_urls} if normalized.in_network_urls else {}),
        "allowed_url": request.allowed_url,
        "source_file_import_id": (
            frozen_binding.get("source_file_import_id") if frozen_binding is not None else request.source_file_import_id
        ),
        "frozen_rate_file_set_contract": (
            ptg_override("FROZEN_RATE_FILE_SET_CONTRACT", FROZEN_RATE_FILE_SET_CONTRACT)
            if frozen_binding is not None
            else None
        ),
        "frozen_rate_files": normalized.normalized_files,
        "frozen_rate_file_set_sha256": normalized.normalized_digest,
        "frozen_rate_file_count": len(normalized.normalized_files),
        "direct_rate_file_intent_sha256": request.direct_rate_file_intent_sha256,
        INVALID_PRICE_EXCLUSION_POLICY_FIELD: normalized.normalized_params.get(INVALID_PRICE_EXCLUSION_POLICY_FIELD),
        "source_key": source_key_val,
        "plan_ids": request.plan_ids or [],
        "plan_name_contains": request.plan_name_contains or [],
        "plan_market_types": request.plan_market_types or [],
        "file_url_contains": request.file_url_contains or [],
        "source_network_names": source_network_name_values,
        "max_files": request.max_files,
        "reuse_raw_artifacts": normalized.should_reuse_raw_artifacts,
        "keep_partial_artifacts": (
            ptg_override("PTG2_DEFAULT_KEEP_PARTIAL_ARTIFACTS", PTG2_DEFAULT_KEEP_PARTIAL_ARTIFACTS)
            if normalized.should_keep_partial_artifacts is None
            else normalized.should_keep_partial_artifacts
        ),
        "snapshot_arch": normalized.snapshot_arch_version,
        "storage_generation": normalized.shared_storage_generation,
        "test_mode": request.test_mode,
        **_runtime_tuning_options(),
        "auto_activate_candidates": should_auto_activate_candidates,
        **ptg_override("binding_option", binding_option)(frozen_binding),
    }
    snapshot_options_by_name, validated_proof = _attach_proof_and_scope_options(request, normalized, options_by_name)
    return options_by_name, snapshot_options_by_name, validated_proof


def _normalize_lease_inputs(request: LeaseRunRequest) -> _LeaseNormalizedInputs:
    """Validate and normalize request arguments and environment flags."""
    in_network_urls = ptg_override("validated_in_network_urls", validated_in_network_urls)(request.validation_inputs())
    import_started_monotonic = ptg_attr("_ptg2_monotonic")()
    import_month_value = ptg_override("normalize_import_month", normalize_import_month)(request.import_month)
    source_key_val = ptg_override("_normalize_source_key", _normalize_source_key)(request.source_key)
    snapshot_arch_version = ptg_override("_ptg2_snapshot_arch_from_env", _ptg2_snapshot_arch_from_env)()
    is_provider_graph_v4 = ptg_override("is_provider_graph_v4_enabled", is_provider_graph_v4_enabled)()
    shared_storage_generation = (
        ptg_override("PTG2_V4_SHARED_GENERATION", PTG2_V4_SHARED_GENERATION)
        if is_provider_graph_v4
        else ptg_override("PTG2_V3_SHARED_GENERATION", PTG2_V3_SHARED_GENERATION)
    )
    normalized_params, normalized_files, normalized_digest, frozen_binding = _resolve_frozen_inputs(
        request, source_key_val=source_key_val, import_month_value=import_month_value
    )
    rebuild_scope_digest = ptg_override("normalized_full_rebuild_scope_digest", normalized_full_rebuild_scope_digest)(
        request.full_rebuild_scope_digest
    )
    if normalized_digest is not None:
        rebuild_scope_digest = ptg_override("bind_frozen_rate_set_to_scope", bind_frozen_rate_set_to_scope)(
            rebuild_scope_digest, normalized_digest, len(normalized_files)
        )
    return _LeaseNormalizedInputs(
        in_network_urls=in_network_urls,
        import_started_monotonic=import_started_monotonic,
        import_month_value=import_month_value,
        source_key_val=source_key_val,
        snapshot_arch_version=snapshot_arch_version,
        is_provider_graph_v4=is_provider_graph_v4,
        shared_storage_generation=shared_storage_generation,
        normalized_params=normalized_params,
        normalized_files=normalized_files,
        normalized_digest=normalized_digest,
        frozen_binding=frozen_binding,
        rebuild_scope_digest=rebuild_scope_digest,
        should_reuse_raw_artifacts=request.reuse_raw_artifacts if rebuild_scope_digest is None else False,
        should_keep_partial_artifacts=request.keep_partial_artifacts if rebuild_scope_digest is None else False,
    )


def _open_live_progress_and_check_cap(
    request: LeaseRunRequest,
    normalized: _LeaseNormalizedInputs,
    *,
    source_key: str,
    snapshot_id: str,
    import_run_id: str,
) -> tuple[Any, int]:
    """Register live progress context and enforce the streaming byte cap on frozen files."""
    live_token = ptg_attr("set_live_progress_context")(
        run_id=str(request.control_run_id or "").strip(),
        attempt_id=request.control_attempt_id,
        attempt_started_at=request.control_attempt_started_at,
        started_at=request.control_attempt_started_at,
        source_key=source_key,
        snapshot_id=snapshot_id,
        import_run_id=import_run_id,
    )
    max_bytes = ptg_attr("fetch_max_bytes")(ptg_attr("PTG2_DEFAULT_MAX_BYTES"))
    oversized_ordinals = [
        frozen_file["ordinal"]
        for frozen_file in normalized.normalized_files
        if frozen_file["content_length"] > max_bytes
    ]
    if oversized_ordinals:
        raise ValueError(
            f"frozen rate file content_length exceeds the configured streaming cap at ordinal(s) {oversized_ordinals}"
        )
    return live_token, max_bytes


def build_initial_lease_state(request: LeaseRunRequest) -> LeaseRunState:
    """Validate and normalize inputs into the initial mutable lease run state."""
    normalized = _normalize_lease_inputs(request)
    import_id_val, import_run_id, resolved_source_key = _resolve_import_identifiers(request, normalized)
    source_network_name_values = sorted(
        ptg_attr("_normalize_source_network_names")(request.source_network_names),
        key=str.casefold,
    )
    should_auto_activate = ptg_attr("_should_auto_activate_ptg2_candidates")()
    options_by_name, snapshot_options, validated_proof = _build_lease_options(
        request,
        normalized,
        source_key_val=resolved_source_key,
        source_network_name_values=source_network_name_values,
        should_auto_activate_candidates=should_auto_activate,
    )
    snapshot_id = ptg_attr("_ptg2_deterministic_snapshot_id")(
        import_month=normalized.import_month_value, import_id=import_id_val, option_by_name=snapshot_options
    )
    live_token, max_bytes = _open_live_progress_and_check_cap(
        request,
        normalized,
        source_key=resolved_source_key,
        snapshot_id=snapshot_id,
        import_run_id=import_run_id,
    )
    return LeaseRunState(
        request=request,
        in_network_urls=normalized.in_network_urls,
        import_started_monotonic=normalized.import_started_monotonic,
        import_month_value=normalized.import_month_value,
        source_key_val=resolved_source_key,
        snapshot_arch_version=normalized.snapshot_arch_version,
        is_provider_graph_v4=normalized.is_provider_graph_v4,
        shared_storage_generation=normalized.shared_storage_generation,
        normalized_direct_frozen_params_by_name=normalized.normalized_params,
        normalized_frozen_rate_files=normalized.normalized_files,
        normalized_frozen_set_digest=normalized.normalized_digest,
        frozen_binding_by_name=normalized.frozen_binding,
        rebuild_scope_digest=normalized.rebuild_scope_digest,
        should_reuse_raw_artifacts=normalized.should_reuse_raw_artifacts,
        should_keep_partial_artifacts=normalized.should_keep_partial_artifacts,
        import_id_val=import_id_val,
        import_run_id=import_run_id,
        source_network_name_values=source_network_name_values,
        should_auto_activate_candidates=should_auto_activate,
        cigna_toc_collection_proof=validated_proof,
        options_by_name=options_by_name,
        snapshot_id=snapshot_id,
        live_token=live_token,
        max_bytes=max_bytes,
    )

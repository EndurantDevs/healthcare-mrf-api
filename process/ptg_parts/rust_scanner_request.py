# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Typed request-file builder and child env allowlist for the PTG2 Rust scanner."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.ptg_parts.config import (
    PTG2_DEFAULT_RUST_EVENT_QUEUE,
    PTG2_DEFAULT_RUST_SPLIT_NEGOTIATED_RATES,
    PTG2_DEFAULT_RUST_WORK_QUEUE,
    PTG2_DEFAULT_RUST_WORKERS,
    PTG2_RUST_EVENT_QUEUE_ENV,
    PTG2_RUST_SPLIT_NEGOTIATED_RATES_ENV,
    PTG2_RUST_WORK_QUEUE_ENV,
    PTG2_RUST_WORKERS_ENV,
    ptg_env_get,
)

logger = logging.getLogger(__name__)

COMPACT_SCANNER_REQUEST_CONTRACT_VERSION = 1
COMPACT_SCANNER_REQUEST_FILENAME = "compact-scanner-request.json"
SCANNER_CHILD_ENV_ALLOWLIST = (
    "PATH",
    "TMPDIR",
    "TEMP",
    "TMP",
    "HOME",
    "RUST_BACKTRACE",
    "RUST_LOG",
    "RAYON_NUM_THREADS",
)

_BOOL_SETTING_ENV_SPECS: tuple[tuple[str, str], ...] = (
    ("rust_parse_in_workers", "HLTHPRT_PTG2_RUST_PARSE_IN_WORKERS"),
    ("rust_top_level_byte_scan", "HLTHPRT_PTG2_RUST_TOP_LEVEL_BYTE_SCAN"),
    ("rust_provider_refs_in_workers", "HLTHPRT_PTG2_RUST_PROVIDER_REFS_IN_WORKERS"),
    ("rust_rapidgzip_enabled", "HLTHPRT_PTG2_RUST_RAPIDGZIP_ENABLED"),
    ("rust_dedupe_high_cardinality_entries", "HLTHPRT_PTG2_RUST_DEDUPE_HIGH_CARDINALITY_ENTRIES"),
    ("rust_group_negotiated_rate_chunks", "HLTHPRT_PTG2_RUST_GROUP_NEGOTIATED_RATE_CHUNKS"),
    ("rate_schedule_observe", "HLTHPRT_PTG2_RATE_SCHEDULE_OBSERVE"),
    ("manifest_sidecar_spill", "HLTHPRT_PTG2_MANIFEST_SIDECAR_SPILL"),
)
_OPTIONAL_INT_SETTING_ENV_SPECS: tuple[tuple[str, str], ...] = (
    ("rust_provider_ref_workers", "HLTHPRT_PTG2_RUST_PROVIDER_REF_WORKERS"),
    ("rust_provider_ref_queue", "HLTHPRT_PTG2_RUST_PROVIDER_REF_QUEUE"),
    ("rust_provider_ref_chunk_items", "HLTHPRT_PTG2_RUST_PROVIDER_REF_CHUNK_ITEMS"),
    ("rust_raw_chunk_bytes", "HLTHPRT_PTG2_RUST_RAW_CHUNK_BYTES"),
    ("rust_provider_ref_raw_chunk_bytes", "HLTHPRT_PTG2_RUST_PROVIDER_REF_RAW_CHUNK_BYTES"),
    ("rust_rapidgzip_threads", "HLTHPRT_PTG2_RUST_RAPIDGZIP_THREADS"),
    ("rust_rapidgzip_index_threads", "HLTHPRT_PTG2_RUST_RAPIDGZIP_INDEX_THREADS"),
    ("rust_local_dedupe_entries", "HLTHPRT_PTG2_RUST_LOCAL_DEDUPE_ENTRIES"),
    ("scanner_progress_bytes", "HLTHPRT_PTG2_SCANNER_PROGRESS_BYTES"),
    ("scanner_progress_objects", "HLTHPRT_PTG2_SCANNER_PROGRESS_OBJECTS"),
    ("compact_serving_copy_rotate_bytes", "HLTHPRT_PTG2_COMPACT_SERVING_COPY_ROTATE_BYTES"),
    ("manifest_sidecar_sort_chunk_bytes", "HLTHPRT_PTG2_MANIFEST_SIDECAR_SORT_CHUNK_BYTES"),
    ("manifest_sidecar_write_workers", "HLTHPRT_PTG2_MANIFEST_SIDECAR_WRITE_WORKERS"),
    ("v3_serving_run_partitions", "HLTHPRT_PTG2_V3_SERVING_RUN_PARTITIONS"),
    ("v3_serving_run_partition_buffer_bytes", "HLTHPRT_PTG2_V3_SERVING_RUN_PARTITION_BUFFER_BYTES"),
    ("source_witness_spool_max_bytes", "HLTHPRT_PTG2_SOURCE_WITNESS_SPOOL_MAX_BYTES"),
)
_STRICT_U64_SETTING_ENV_SPECS: tuple[tuple[str, str, bool], ...] = (
    ("v4_inline_transform_cache_max_bytes", "HLTHPRT_PTG2_V4_INLINE_TRANSFORM_CACHE_MAX_BYTES", True),
    ("v4_factor_cache_max_bytes", "HLTHPRT_PTG2_V4_FACTOR_CACHE_MAX_BYTES", False),
)
_MAX_U64 = (1 << 64) - 1
_OPTIONAL_TEXT_SETTING_ENV_SPECS: tuple[tuple[str, str], ...] = (
    ("rust_rapidgzip_bin", "HLTHPRT_PTG2_RUST_RAPIDGZIP_BIN"),
    ("rust_indexed_range_producers", "HLTHPRT_PTG2_RUST_INDEXED_RANGE_PRODUCERS"),
)
_TAX_IDENTITY_V2_SIDECAR_ENV = "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH"
_TIN_TOKEN_POLICY_ID_ENV = "HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID"
_TIN_TOKEN_SECRET_FILE_ENV = "HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE"


@dataclass(frozen=True)
class CompactScannerRequestSpec:
    """Typed parameters for one compact-serving Rust scanner invocation."""

    input_path: str | Path
    raw_source_sha256: str
    snapshot_id: str
    plan_id: str
    coverage_scope_id: str
    plan_month_id: str
    source_trace_set_hash: str
    confidence_code: str
    serving_run_path: Path
    source_witness_scratch_path: Path
    is_factor_mode_expected: bool
    manifest_only: bool | None
    invalid_price_exclusion: Mapping[str, Any] | None
    outputs_by_name: Mapping[str, str | Path | None]


def build_scanner_child_env(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return a minimal explicit allowlist environment for scanner subprocesses."""
    base_env_by_name = os.environ if environ is None else environ
    child_env_by_name: dict[str, str] = {}
    for name in SCANNER_CHILD_ENV_ALLOWLIST:
        env_text = base_env_by_name.get(name)
        if env_text is not None:
            child_env_by_name[name] = env_text
    return child_env_by_name


def _parsed_positive_int_setting(name: str, default: int) -> int:
    raw = ptg_env_get(name)
    if raw is None:
        return default
    try:
        parsed = int(str(raw).strip())
    except ValueError:
        return default
    return parsed if parsed > 0 else default


def _parsed_optional_bool_setting(name: str) -> bool | None:
    raw = ptg_env_get(name)
    if raw is None:
        return None
    normalized = str(raw).strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    return None


def _parsed_optional_non_negative_int_setting(name: str) -> int | None:
    raw = ptg_env_get(name)
    if raw is None:
        return None
    try:
        parsed = int(str(raw).strip())
    except ValueError:
        return None
    return parsed if parsed >= 0 else None


def _parsed_strict_u64_setting(name: str, *, allow_zero: bool) -> int | None:
    raw = ptg_env_get(name)
    if raw is None:
        return None
    requirement = "non-negative" if allow_zero else "positive"
    try:
        parsed = int(str(raw).strip())
    except ValueError as error:
        raise ValueError(f"{name} must be a {requirement} integer byte count") from error
    minimum = 0 if allow_zero else 1
    if parsed < minimum or parsed > _MAX_U64:
        raise ValueError(f"{name} must be a {requirement} integer byte count")
    return parsed


def _resolved_scanner_settings() -> dict[str, Any]:
    """Collect effective scanner settings from task-local overrides and process env."""
    settings_by_name: dict[str, Any] = {
        "rust_workers": _parsed_positive_int_setting(PTG2_RUST_WORKERS_ENV, PTG2_DEFAULT_RUST_WORKERS),
        "rust_work_queue": _parsed_positive_int_setting(PTG2_RUST_WORK_QUEUE_ENV, PTG2_DEFAULT_RUST_WORK_QUEUE),
        "rust_event_queue": _parsed_positive_int_setting(PTG2_RUST_EVENT_QUEUE_ENV, PTG2_DEFAULT_RUST_EVENT_QUEUE),
        "rust_split_negotiated_rates": _parsed_positive_int_setting(
            PTG2_RUST_SPLIT_NEGOTIATED_RATES_ENV,
            PTG2_DEFAULT_RUST_SPLIT_NEGOTIATED_RATES,
        ),
    }
    for field_name, env_name in _BOOL_SETTING_ENV_SPECS:
        bool_setting = _parsed_optional_bool_setting(env_name)
        if bool_setting is not None:
            settings_by_name[field_name] = bool_setting
    for field_name, env_name in _OPTIONAL_INT_SETTING_ENV_SPECS:
        int_setting = _parsed_optional_non_negative_int_setting(env_name)
        if int_setting is not None:
            settings_by_name[field_name] = int_setting
    for field_name, env_name, is_zero_allowed in _STRICT_U64_SETTING_ENV_SPECS:
        strict_setting = _parsed_strict_u64_setting(env_name, allow_zero=is_zero_allowed)
        if strict_setting is not None:
            settings_by_name[field_name] = strict_setting
    for field_name, env_name in _OPTIONAL_TEXT_SETTING_ENV_SPECS:
        raw_text = ptg_env_get(env_name)
        if raw_text is not None and str(raw_text).strip():
            settings_by_name[field_name] = str(raw_text).strip()
    return settings_by_name


def _resolved_output_paths(outputs_by_name: Mapping[str, str | Path | None]) -> dict[str, str]:
    resolved_by_name = {
        field_name: str(output_path) for field_name, output_path in outputs_by_name.items() if output_path is not None
    }
    tax_v2_path = ptg_env_get(_TAX_IDENTITY_V2_SIDECAR_ENV)
    if tax_v2_path is not None and str(tax_v2_path).strip():
        resolved_by_name.setdefault(
            "manifest_provider_group_tax_identity_v2_sidecar_path",
            str(tax_v2_path).strip(),
        )
    return resolved_by_name


def build_compact_scanner_request(spec: CompactScannerRequestSpec) -> dict[str, Any]:
    """Assemble the serde-validated JSON request document for ptg2_scanner."""
    request_by_field: dict[str, Any] = {
        "contract_version": COMPACT_SCANNER_REQUEST_CONTRACT_VERSION,
        "input_path": str(spec.input_path),
        "snapshot_arch": "postgres_binary_v3",
        "raw_source_sha256": spec.raw_source_sha256,
        "snapshot_id": spec.snapshot_id,
        "plan_id": spec.plan_id,
        "coverage_scope_id": spec.coverage_scope_id,
        "plan_month_id": spec.plan_month_id,
        "source_trace_set_hash": spec.source_trace_set_hash,
        "confidence_code": spec.confidence_code,
        "v3_serving_run_dir": str(spec.serving_run_path),
        "manifest_spill_dir": str(spec.serving_run_path),
        "source_witness_scratch_dir": str(spec.source_witness_scratch_path),
        "outputs": _resolved_output_paths(spec.outputs_by_name),
        "settings": _resolved_scanner_settings(),
    }
    if spec.manifest_only is not None:
        request_by_field["manifest_only"] = bool(spec.manifest_only)
    if spec.is_factor_mode_expected:
        request_by_field["provider_graph_v4"] = True
        request_by_field["provider_graph_v4_factors"] = True
    if spec.invalid_price_exclusion is not None:
        request_by_field["invalid_price_exclusion"] = dict(spec.invalid_price_exclusion)
    tin_policy_id = ptg_env_get(_TIN_TOKEN_POLICY_ID_ENV)
    if tin_policy_id is not None and str(tin_policy_id).strip():
        request_by_field["tin_token_policy_id"] = str(tin_policy_id).strip()
    tin_secret_file = ptg_env_get(_TIN_TOKEN_SECRET_FILE_ENV)
    if tin_secret_file is not None and str(tin_secret_file).strip():
        request_by_field["tin_token_secret_file"] = str(tin_secret_file).strip()
    return request_by_field


def write_private_scanner_request_file(
    scratch_directory: Path,
    request_by_field: Mapping[str, Any],
) -> Path:
    """Write a private 0600 JSON request file exclusively inside the scratch directory."""
    request_path = scratch_directory / COMPACT_SCANNER_REQUEST_FILENAME
    encoded_bytes = json.dumps(
        request_by_field,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    open_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        open_flags |= os.O_NOFOLLOW
    file_descriptor = os.open(request_path, open_flags, 0o600)
    try:
        if hasattr(os, "fchmod"):
            os.fchmod(file_descriptor, 0o600)
        with os.fdopen(file_descriptor, "wb") as handle:
            file_descriptor = -1
            handle.write(encoded_bytes)
            handle.flush()
            os.fsync(handle.fileno())
    except BaseException:
        if file_descriptor >= 0:
            os.close(file_descriptor)
        remove_scanner_request_file(request_path)
        raise
    return request_path


def remove_scanner_request_file(request_path: Path | None) -> None:
    """Unlink one temporary scanner request file if it still exists."""
    if request_path is None:
        return
    try:
        request_path.unlink()
    except FileNotFoundError:
        return
    except OSError:
        logger.warning("Unable to remove PTG2 compact scanner request file")

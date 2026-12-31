# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Strict V3 file scanning, scratch ownership, and pending-artifact tracking."""

from __future__ import annotations

import datetime
import hashlib
import os
import shutil
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from db.models import PTG2PlanMonth
from process.ext.utils import flush_error_log
from process.ptg_parts.artifacts import ptg2_temp_parent, resolve_ptg2_artifact_dir
from process.ptg_parts.config import (
    _is_postgres_binary_v3_arch,
    _ptg2_snapshot_arch_from_env,
    is_provider_graph_v4_enabled,
)
from process.ptg_parts.domain import PTG2FileProcessResult, PTG2SourceVersion
from process.ptg_parts.import_rows import _ptg2_plan_rows, _ptg2_source_trace_rows
from process.ptg_parts.ptg2_shared_reuse import SharedPhysicalArtifactIdentity
from process.ptg_parts.ptg2_v4_preflight import build_manifest_sidecar_paths
from process.ptg_parts.rust_scanner import _aiter_compact_serving_records_rust
from process.ptg_parts.screen import _emit_screen_line
from process.ptg_parts.snapshot_tables import _ptg2_snapshot_table_token
from process.ptg_parts.source_files import _derive_plan_fields
from process.ptg_pipeline.compat import ptg_attr, ptg_logger, ptg_override

_READY_MANIFEST_KINDS = frozenset(
    {
        "price_atom",
        "price_set_atom",
        "price_set_summary",
        "provider_group_member",
        "provider_set_metadata",
    }
)
_COPY_FILE_RECORD_KINDS = {
    "manifest_price_atom_copy_file": "price_atom",
    "manifest_price_set_atom_copy_file": "price_set_atom",
    "manifest_price_set_summary_copy_file": "price_set_summary",
    "manifest_provider_group_member_copy_file": "provider_group_member",
    "manifest_provider_set_dictionary_copy_file": "provider_set_metadata",
}


@dataclass(frozen=True)
class StrictV3ParseRequest:
    """Typed parameters for scanning one file into strict V3 COPY artifacts."""

    file_path: str
    file_id: int
    meta: dict[str, Any]
    plan_info: list[dict[str, Any]] | None
    test_mode: bool
    import_log_cls: Any
    source_url: str
    source_version: PTG2SourceVersion | None
    snapshot_id: str
    coverage_scope_id: str
    import_month: datetime.date
    max_items: int | None = None
    ptg2_manifest_stage_table: str | None = None
    source_network_names: list[str] | str | None = None
    progress_observer: Callable[[dict[str, Any]], None] | None = None
    invalid_price_exclusion: Mapping[str, Any] | None = None


@dataclass
class _StrictV3ScanScratch:
    """Owned temporary COPY files, run directory, and sidecar paths for one file scan."""

    copy_tmp_dir: Path
    price_atom_path: Path
    price_set_atom_path: Path
    price_set_summary_path: Path
    provider_group_member_path: Path
    provider_set_metadata_path: Path
    v3_serving_run_directory: Path
    manifest_artifact_dir: Path
    is_provider_graph_v4: bool
    sidecar_paths_by_kind: dict[str, Path | None]

    def manifest_copy_specs(self) -> tuple[tuple[Path, str], ...]:
        """Return the five scanner COPY paths paired with their deferred kind keys."""
        return (
            (self.price_atom_path, "price_atom"),
            (self.price_set_atom_path, "price_set_atom"),
            (self.price_set_summary_path, "price_set_summary"),
            (self.provider_group_member_path, "provider_group_member"),
            (self.provider_set_metadata_path, "provider_set_metadata"),
        )


@dataclass
class _StrictV3ScanState:
    """Mutable scanner counters and deferred COPY records for one file."""

    scratch: _StrictV3ScanScratch
    plan_fields: dict[str, Any]
    source_network_name_values: list[str]
    plan_month_row: dict[str, Any]
    source_trace_hash: str
    source_trace_set_hash: str
    raw_source_sha256: str
    serving_row_counter: dict[str, int] = field(default_factory=lambda: {"serving": 0})
    rust_records: int = 0
    dedupe_summary_by_field: dict[str, Any] = field(default_factory=dict)
    scanner_config_by_name: dict[str, Any] = field(default_factory=dict)
    scanner_summary_by_name: dict[str, Any] = field(default_factory=dict)
    tax_identity_artifact_by_field: dict[str, Any] | None = None
    procedure_hashes: set[str] = field(default_factory=set)
    deferred_entries_by_kind: dict[str, list[dict[str, Any]]] = field(
        default_factory=lambda: {
            "serving_run": [],
            "serving_code_dictionary": [],
            "source_audit_witness": [],
            "price_atom": [],
            "price_set_atom": [],
            "price_set_summary": [],
            "provider_group_member": [],
            "provider_set_metadata": [],
        }
    )
    deferred_paths_by_kind: dict[str, set[str]] = field(
        default_factory=lambda: {
            "serving_run": set(),
            "serving_code_dictionary": set(),
            "source_audit_witness": set(),
            "price_atom": set(),
            "price_set_atom": set(),
            "price_set_summary": set(),
            "provider_group_member": set(),
            "provider_set_metadata": set(),
        }
    )
    copy_accounting_by_name: dict[str, int] = field(
        default_factory=lambda: {
            "scanner_reported_files": 0,
            "scanner_duplicate_files": 0,
            "recovery_candidates": 0,
            "recovery_already_reported_files": 0,
            "recovered_unreported_files": 0,
            "fallback_row_count_files": 0,
            "fallback_row_count_bytes": 0,
        }
    )


def _record_v3_scanner_summary(
    scanner_summary_by_name: Mapping[str, Any],
    deferred_copy_entries_by_kind: dict[str, list[dict[str, Any]]],
    row_counts_by_name: dict[str, int],
) -> None:
    """Record strict V3 serving run and code dictionary artifacts from scanner summary."""
    copy_file_field_by_kind = {
        "serving_run": "serving_run_partition_files",
        "serving_code_dictionary": "serving_run_code_dictionary_files",
    }
    for copy_kind, field_name in copy_file_field_by_kind.items():
        candidate_entries = scanner_summary_by_name.get(field_name)
        if not isinstance(candidate_entries, list):
            continue
        deferred_copy_entries_by_kind[copy_kind].extend(
            dict(copy_entry) for copy_entry in candidate_entries if isinstance(copy_entry, dict)
        )
    row_counts_by_name["serving"] = int(scanner_summary_by_name.get("serving_run_rows") or 0)


def _new_copy_path(copy_tmp_dir: Path, prefix: str) -> Path:
    fd, name = tempfile.mkstemp(prefix=prefix, suffix=".copy", dir=copy_tmp_dir)
    os.close(fd)
    return Path(name)


def _copy_file_key(copy_file: Path) -> str:
    try:
        return str(copy_file.resolve())
    except OSError, RuntimeError:
        ptg_logger().debug("Falling back to unresolved PTG2 copy path %s", copy_file, exc_info=True)
        return str(copy_file)


def _manifest_copy_candidates(copy_path: Path) -> list[Path]:
    candidate_paths: list[Path] = []
    seen_paths: set[str] = set()
    if copy_path.exists():
        candidate_paths.append(copy_path)
        seen_paths.add(_copy_file_key(copy_path))
    for worker_copy_path in sorted(copy_path.parent.glob(f"{copy_path.name}*")):
        if not worker_copy_path.is_file():
            continue
        path_key = _copy_file_key(worker_copy_path)
        if path_key in seen_paths:
            continue
        seen_paths.add(path_key)
        candidate_paths.append(worker_copy_path)
    return candidate_paths


def _build_provider_set_metadata_fields(copy_file: Path, metadata: Mapping[str, Any] | None) -> dict[str, Any]:
    file_size = copy_file.stat().st_size
    expected_size = int((metadata or {}).get("bytes") or 0)
    if expected_size > 0 and expected_size != file_size:
        raise RuntimeError("strict V3 provider-set metadata size changed after scanner close")
    digest = hashlib.sha256()
    with copy_file.open("rb") as source_stream:
        while chunk := source_stream.read(1024 * 1024):
            digest.update(chunk)
    return {
        "bytes": file_size,
        "sha256": digest.hexdigest(),
        "format": "ptg2_v3_provider_set_metadata_copy",
        "version": 1,
        "final": bool((metadata or {}).get("final", True)),
    }


def _record_deferred_copy_file_once(
    state: _StrictV3ScanState,
    kind: str,
    copy_file: Path,
    row_count: int,
    metadata: Mapping[str, Any] | None = None,
) -> int:
    path_key = _copy_file_key(copy_file)
    seen_paths = state.deferred_paths_by_kind.setdefault(kind, set())
    if path_key in seen_paths:
        return 0
    seen_paths.add(path_key)
    copy_entry_by_field: dict[str, Any] = {"path": str(copy_file), "row_count": row_count}
    if kind == "provider_set_metadata":
        copy_entry_by_field.update(_build_provider_set_metadata_fields(copy_file, metadata))
    state.deferred_entries_by_kind[kind].append(copy_entry_by_field)
    return row_count


def _record_ready_manifest_file(
    state: _StrictV3ScanState,
    kind: str,
    copy_row: dict[str, Any],
    *,
    from_recovery: bool = False,
) -> None:
    """Record one nonempty deferred COPY file exactly once for publication."""
    if kind not in _READY_MANIFEST_KINDS:
        return
    raw_copy_path = str(copy_row.get("path") or "").strip()
    if not raw_copy_path:
        return
    copy_file = Path(raw_copy_path)
    path_key = _copy_file_key(copy_file)
    seen_paths = state.deferred_paths_by_kind.setdefault(kind, set())
    if from_recovery:
        state.copy_accounting_by_name["recovery_candidates"] += 1
    if path_key in seen_paths:
        counter = "recovery_already_reported_files" if from_recovery else "scanner_duplicate_files"
        state.copy_accounting_by_name[counter] += 1
        return
    if from_recovery and (not copy_file.exists() or copy_file.stat().st_size <= 0):
        return
    copied_rows = int(copy_row.get("row_count") or 0)
    if copied_rows <= 0:
        file_size = copy_file.stat().st_size if copy_file.exists() else 0
        state.copy_accounting_by_name["fallback_row_count_files"] += 1
        state.copy_accounting_by_name["fallback_row_count_bytes"] += file_size
        copied_rows = ptg_attr("_ptg2_copy_file_row_count")(copy_file)
    _record_deferred_copy_file_once(state, kind, copy_file, copied_rows, metadata=copy_row)
    recorded_counter = "recovered_unreported_files" if from_recovery else "scanner_reported_files"
    state.copy_accounting_by_name[recorded_counter] += 1


def _allocate_strict_v3_scratch(request: StrictV3ParseRequest, plan_fields: Mapping[str, Any]) -> _StrictV3ScanScratch:
    """Allocate temporary COPY files, serving run dir, and sidecar artifact paths safely."""
    copy_tmp_dir = ptg_override("ptg2_temp_parent", ptg2_temp_parent)()
    created_files: list[Path] = []
    created_dirs: list[Path] = []
    try:
        price_atom_path = _new_copy_path(copy_tmp_dir, "ptg2_manifest_price_atom_")
        created_files.append(price_atom_path)
        price_set_atom_path = _new_copy_path(copy_tmp_dir, "ptg2_manifest_price_set_atom_")
        created_files.append(price_set_atom_path)
        price_set_summary_path = _new_copy_path(copy_tmp_dir, "ptg2_manifest_price_set_summary_")
        created_files.append(price_set_summary_path)
        provider_group_member_path = _new_copy_path(copy_tmp_dir, "ptg2_manifest_provider_group_member_")
        created_files.append(provider_group_member_path)
        provider_set_metadata_path = _new_copy_path(copy_tmp_dir, "ptg2_v3_provider_set_metadata_")
        created_files.append(provider_set_metadata_path)
        v3_serving_run_directory = Path(tempfile.mkdtemp(prefix="ptg2-v3-runs-", dir=copy_tmp_dir))
        created_dirs.append(v3_serving_run_directory)
        manifest_file_token = hashlib.sha256(str(Path(request.file_path).resolve()).encode("utf-8")).hexdigest()[:16]
        manifest_artifact_parent = ptg_override("resolve_ptg2_artifact_dir", resolve_ptg2_artifact_dir)() / "serving"
        manifest_artifact_parent.mkdir(parents=True, exist_ok=True)
        token_fn = ptg_override("_ptg2_snapshot_table_token", _ptg2_snapshot_table_token)
        manifest_artifact_dir = Path(
            tempfile.mkdtemp(
                prefix=f"{token_fn(str(plan_fields.get('plan_id') or 'plan'), request.snapshot_id)}-{manifest_file_token}-",
                dir=manifest_artifact_parent,
            )
        )
        created_dirs.append(manifest_artifact_dir)
        is_provider_graph_v4 = ptg_override("is_provider_graph_v4_enabled", is_provider_graph_v4_enabled)()
        sidecar_builder = ptg_override("build_manifest_sidecar_paths", build_manifest_sidecar_paths)
        sidecar_paths_by_kind = sidecar_builder(
            manifest_artifact_dir,
            manifest_file_token,
            is_provider_graph_v4=is_provider_graph_v4,
        )
        return _StrictV3ScanScratch(
            copy_tmp_dir=copy_tmp_dir,
            price_atom_path=price_atom_path,
            price_set_atom_path=price_set_atom_path,
            price_set_summary_path=price_set_summary_path,
            provider_group_member_path=provider_group_member_path,
            provider_set_metadata_path=provider_set_metadata_path,
            v3_serving_run_directory=v3_serving_run_directory,
            manifest_artifact_dir=manifest_artifact_dir,
            is_provider_graph_v4=is_provider_graph_v4,
            sidecar_paths_by_kind=sidecar_paths_by_kind,
        )
    except BaseException:
        for created_file in created_files:
            created_file.unlink(missing_ok=True)
        for created_dir in created_dirs:
            shutil.rmtree(created_dir, ignore_errors=True)
        raise


def _discard_file_scratch(state: _StrictV3ScanState) -> None:
    """Remove all file-local COPY, run, and sidecar scratch artifacts."""
    ptg_attr("_cleanup_manifest_copy_entries")(state.deferred_entries_by_kind)
    cleanup_family = ptg_attr("_cleanup_manifest_copy_family")
    for copy_path, _ in state.scratch.manifest_copy_specs():
        cleanup_family(copy_path)
    shutil.rmtree(state.scratch.v3_serving_run_directory, ignore_errors=True)
    shutil.rmtree(state.scratch.manifest_artifact_dir, ignore_errors=True)


def _validated_raw_source_sha256(source_version: PTG2SourceVersion | None) -> str:
    raw_source_sha256 = str(source_version.raw_sha256 if source_version is not None else "").strip().lower()
    if len(raw_source_sha256) != 64 or any(character not in "0123456789abcdef" for character in raw_source_sha256):
        raise RuntimeError("strict V3 scanner requires the verified raw source SHA-256")
    return raw_source_sha256


def _handle_scanner_record(state: _StrictV3ScanState, record_kind: str, record_row: Any) -> None:
    if record_kind == "dedupe_summary":
        state.dedupe_summary_by_field = dict(record_row or {})
        return
    if record_kind == "scanner_config":
        state.scanner_config_by_name = dict(record_row or {})
        return
    if record_kind == "scanner_summary":
        state.scanner_summary_by_name = dict(record_row or {})
        ptg_override("_record_v3_scanner_summary", _record_v3_scanner_summary)(
            state.scanner_summary_by_name,
            state.deferred_entries_by_kind,
            state.serving_row_counter,
        )
        return
    if record_kind == "source_audit_witness_file":
        witness_entry_by_field = dict(record_row or {})
        if witness_entry_by_field.get("raw_source_sha256") != state.raw_source_sha256:
            raise RuntimeError("strict V3 source witness digest does not match its input")
        if not Path(str(witness_entry_by_field.get("path") or "")).is_file():
            raise RuntimeError("strict V3 source witness file is missing")
        state.deferred_entries_by_kind["source_audit_witness"].append(witness_entry_by_field)
        return
    if record_kind == "manifest_provider_group_tax_identity_sidecar_file":
        if not state.scratch.is_provider_graph_v4:
            raise RuntimeError("strict V3 scanner emitted an unexpected provider-group tax identity artifact")
        if state.tax_identity_artifact_by_field is not None:
            raise RuntimeError("PTG V4 scanner emitted duplicate provider-group tax identity evidence")
        state.tax_identity_artifact_by_field = dict(record_row or {})
        return
    state.rust_records += 1
    mapped_kind = _COPY_FILE_RECORD_KINDS.get(record_kind)
    if mapped_kind is not None:
        _record_ready_manifest_file(state, mapped_kind, record_row)
    if record_kind in {"procedure", "serving_rate_compact"} and record_row.get("procedure_hash"):
        state.procedure_hashes.add(str(record_row.get("procedure_hash")))


def _cleanup_empty_scan_copies(state: _StrictV3ScanState, *, is_scan_complete: bool) -> None:
    cleanup_siblings = ptg_attr("_cleanup_empty_manifest_copy_siblings")
    cleanup_family = ptg_attr("_cleanup_manifest_copy_family")
    manifest_copy_paths = tuple(path for path, _ in state.scratch.manifest_copy_specs())
    for copy_path in manifest_copy_paths:
        try:
            if copy_path.exists() and copy_path.stat().st_size == 0:
                copy_path.unlink(missing_ok=True)
        except Exception:
            ptg_logger().debug("Failed to remove empty PTG2 manifest copy file %s", copy_path, exc_info=True)
        cleanup_siblings(copy_path)
    if not is_scan_complete:
        for copy_path in manifest_copy_paths:
            cleanup_family(copy_path)
        _discard_file_scratch(state)


async def _run_rust_manifest_scan(request: StrictV3ParseRequest, state: _StrictV3ScanState) -> None:
    is_scan_complete = False
    sidecars = state.scratch.sidecar_paths_by_kind
    scanner_iter = ptg_override("_aiter_compact_serving_records_rust", _aiter_compact_serving_records_rust)
    try:
        async for record_kind, record_row in scanner_iter(
            request.file_path,
            raw_source_sha256=state.raw_source_sha256,
            snapshot_id=request.snapshot_id,
            plan_id=str(state.plan_fields.get("plan_id") or ""),
            coverage_scope_id=request.coverage_scope_id,
            plan_month_id=str(state.plan_month_row["plan_month_id"]),
            source_trace_set_hash=state.source_trace_set_hash,
            manifest_serving_copy_path=None,
            manifest_lean_serving_copy_path=None,
            v3_serving_run_directory=state.scratch.v3_serving_run_directory,
            manifest_provider_forward_sidecar_path=sidecars["provider_forward"],
            manifest_provider_inverted_sidecar_path=sidecars["provider_inverted"],
            manifest_provider_set_component_sidecar_path=sidecars["provider_set_component"],
            manifest_provider_component_group_sidecar_path=sidecars["provider_component_group"],
            manifest_provider_group_tax_identity_sidecar_path=sidecars["provider_group_tax_identity"],
            manifest_provider_npi_sidecar_path=None,
            manifest_price_forward_sidecar_path=None,
            manifest_price_atom_copy_path=state.scratch.price_atom_path,
            manifest_price_set_atom_copy_path=state.scratch.price_set_atom_path,
            manifest_price_set_summary_copy_path=state.scratch.price_set_summary_path,
            manifest_provider_group_member_copy_path=state.scratch.provider_group_member_path,
            manifest_code_count_copy_path=None,
            manifest_provider_set_dictionary_copy_path=state.scratch.provider_set_metadata_path,
            source_network_names=state.source_network_name_values,
            manifest_only=True,
            progress_observer=request.progress_observer,
            invalid_price_exclusion=request.invalid_price_exclusion,
        ):
            _handle_scanner_record(state, record_kind, record_row)
        for copy_path, kind in state.scratch.manifest_copy_specs():
            for candidate_copy_path in _manifest_copy_candidates(copy_path):
                _record_ready_manifest_file(
                    state, kind, {"path": str(candidate_copy_path), "row_count": 0}, from_recovery=True
                )
        if state.scratch.is_provider_graph_v4 and state.tax_identity_artifact_by_field is None:
            raise RuntimeError("PTG V4 scanner omitted provider-group tax identity evidence")
        is_scan_complete = True
    finally:
        _cleanup_empty_scan_copies(state, is_scan_complete=is_scan_complete)


async def _finalize_membership_sidecars(
    request: StrictV3ParseRequest,
    state: _StrictV3ScanState,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    provider_npi_scope_copy_path: Path | None = None
    sidecars = state.scratch.sidecar_paths_by_kind
    try:
        provider_npi_scope_copy_path = (
            sidecars["provider_npi_scope"]
            if state.scratch.is_provider_graph_v4
            else _new_copy_path(state.scratch.copy_tmp_dir, "ptg2_manifest_provider_npi_scope_")
        )
        if provider_npi_scope_copy_path is None:
            raise RuntimeError("PTG2 provider NPI scope path is unavailable")
        provider_npi_scope_copy_path.unlink(missing_ok=True)
        member_paths = [
            Path(copy_metadata["path"])
            for copy_metadata in state.deferred_entries_by_kind["provider_group_member"]
            if copy_metadata.get("path")
        ]
        membership_metrics = await ptg_attr("_build_ptg2_provider_membership_sidecars")(
            provider_group_npi_path=sidecars["provider_group_npi"],
            provider_npi_group_path=sidecars["provider_npi_group"],
            provider_npi_scope_copy_path=provider_npi_scope_copy_path,
            input_paths=member_paths,
        )
        if not state.scratch.is_provider_graph_v4:
            provider_npi_scope_copy_path.unlink(missing_ok=True)
        ptg_attr("_cleanup_manifest_copy_entries")(
            {"provider_group_member": state.deferred_entries_by_kind["provider_group_member"]}
        )
        state.deferred_entries_by_kind["provider_group_member"] = []
        await ptg_override("flush_error_log", flush_error_log)(request.import_log_cls)
        manifest_artifacts = ptg_attr("_collect_ptg2_manifest_sidecar_artifacts")(
            sidecars,
            provider_group_tax_identity_artifact=state.tax_identity_artifact_by_field,
            membership_graph_metrics=membership_metrics,
        )
        return membership_metrics, manifest_artifacts
    except BaseException:
        if provider_npi_scope_copy_path is not None:
            provider_npi_scope_copy_path.unlink(missing_ok=True)
        _discard_file_scratch(state)
        raise


def _build_strict_v3_import_summary(
    state: _StrictV3ScanState,
    membership_metrics: dict[str, Any],
    manifest_artifacts: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    import_summary_by_field: dict[str, Any] = {
        "provider_refs": 0,
        "in_network_items": len(state.procedure_hashes),
        "serving_rates": state.serving_row_counter["serving"],
        "serving_only": True,
        "serving_workers": 0,
        "worker_chunk_items": 0,
        "rust_manifest_serving": True,
        "rust_records": state.rust_records,
        "manifest": {
            "serving_rows": state.serving_row_counter["serving"],
            "source_trace_hash": state.source_trace_hash,
            "source_trace_set_hash": state.source_trace_set_hash,
            "network_names": state.source_network_name_values,
            "sidecars": manifest_artifacts,
            "sidecar_paths": {
                name: str(path) for name, path in state.scratch.sidecar_paths_by_kind.items() if path is not None
            },
            "copy_files": state.deferred_entries_by_kind,
            "copy_file_accounting": state.copy_accounting_by_name,
            "precopy_merge_deferred": True,
            "membership_graph": membership_metrics,
        },
    }
    if state.dedupe_summary_by_field:
        import_summary_by_field["dedupe"] = state.dedupe_summary_by_field
    if state.scanner_config_by_name or state.scanner_summary_by_name:
        import_summary_by_field["scanner"] = {
            "config": state.scanner_config_by_name,
            "summary": state.scanner_summary_by_name,
        }
    return import_summary_by_field


async def parse_strict_v3_file(request: StrictV3ParseRequest) -> dict[str, Any]:
    """Scan one file into strict V3 COPY artifacts and clean incomplete scratch state."""
    if not request.ptg2_manifest_stage_table:
        raise RuntimeError("PTG imports require manifest serving stage tables")
    if request.max_items is not None:
        ptg_logger().info("Ignoring max_items=%s for manifest-backed Rust PTG import", request.max_items)
    plan_fields = ptg_override("_derive_plan_fields", _derive_plan_fields)(request.meta, request.plan_info)
    source_network_name_values = ptg_attr("_normalize_source_network_names")(request.source_network_names)
    arch_version = ptg_override("_ptg2_snapshot_arch_from_env", _ptg2_snapshot_arch_from_env)()
    if not ptg_override("_is_postgres_binary_v3_arch", _is_postgres_binary_v3_arch)(arch_version):
        raise RuntimeError("only postgres_binary_v3 PTG imports are supported")
    _plan_row, _alias_rows, plan_month_row = ptg_override("_ptg2_plan_rows", _ptg2_plan_rows)(
        plan_fields, request.snapshot_id, request.import_month
    )
    source_trace_row, source_trace_set_row = ptg_override("_ptg2_source_trace_rows", _ptg2_source_trace_rows)(
        request.source_version, request.source_url
    )
    source_trace_hash = source_trace_row["source_trace_hash"]
    source_trace_set_hash = source_trace_set_row["source_trace_set_hash"]
    await ptg_attr("_push_ptg2_objects")([plan_month_row], ptg_override("PTG2PlanMonth", PTG2PlanMonth), rewrite=True)
    scratch = _allocate_strict_v3_scratch(request, plan_fields)
    state = _StrictV3ScanState(
        scratch=scratch,
        plan_fields=plan_fields,
        source_network_name_values=source_network_name_values,
        plan_month_row=plan_month_row,
        source_trace_hash=source_trace_hash,
        source_trace_set_hash=source_trace_set_hash,
        raw_source_sha256="",
    )
    try:
        state.raw_source_sha256 = _validated_raw_source_sha256(request.source_version)
    except BaseException:
        _cleanup_empty_scan_copies(state, is_scan_complete=False)
        raise
    await _run_rust_manifest_scan(request, state)
    membership_metrics, manifest_artifacts = await _finalize_membership_sidecars(request, state)
    summary = _build_strict_v3_import_summary(state, membership_metrics, manifest_artifacts)
    ptg_override("_emit_screen_line", _emit_screen_line)(f"PTG2 serving-only import summary: {summary}")
    ptg_logger().info("PTG2 serving-only import summary: %s", summary)
    return summary


@dataclass
class _StageTimer:
    durations_by_stage: dict[str, float]
    started_monotonic: float

    def mark(self, stage_name: str) -> None:
        """Record elapsed time and advance the stage boundary."""
        now_monotonic = ptg_attr("_ptg2_monotonic")()
        self.durations_by_stage[stage_name] = now_monotonic - self.started_monotonic
        self.started_monotonic = now_monotonic


@dataclass
class _PendingStrictV3State:
    copy_entries_by_kind: dict[str, list[dict[str, Any]]]
    graph_artifacts_map: dict[str, Any]


def _pending_sidecar_entries(file_summary: Mapping[str, Any]) -> list[dict[str, Any]] | None:
    summary_payload = file_summary.get("summary")
    manifest_payload = summary_payload.get("manifest") if isinstance(summary_payload, Mapping) else None
    if not isinstance(manifest_payload, Mapping):
        return None
    raw_sidecars = manifest_payload.get("sidecars") or ()
    if isinstance(raw_sidecars, Mapping):
        sidecar_entries = [
            dict(sidecar_entry) for sidecar_entry in raw_sidecars.values() if isinstance(sidecar_entry, Mapping)
        ]
    elif isinstance(raw_sidecars, Sequence) and not isinstance(raw_sidecars, (str, bytes, bytearray)):
        sidecar_entries = [dict(sidecar_entry) for sidecar_entry in raw_sidecars if isinstance(sidecar_entry, Mapping)]
    else:
        sidecar_entries = []
    raw_sidecar_paths = manifest_payload.get("sidecar_paths")
    if not sidecar_entries and isinstance(raw_sidecar_paths, Mapping):
        return [
            {"name": str(name), "path": str(path)}
            for name, path in raw_sidecar_paths.items()
            if str(path or "").strip()
        ]
    return sidecar_entries


def _merge_pending_sidecars(
    pending_state: _PendingStrictV3State,
    sidecar_entries: Sequence[Mapping[str, Any]],
) -> None:
    pending_sidecars = pending_state.graph_artifacts_map.setdefault("sidecars", [])
    if not isinstance(pending_sidecars, list):
        pending_sidecars = []
        pending_state.graph_artifacts_map["sidecars"] = pending_sidecars
    seen_sidecar_paths = {
        str(sidecar_entry.get("path") or "").strip()
        for sidecar_entry in pending_sidecars
        if isinstance(sidecar_entry, Mapping)
    }
    for sidecar_entry in sidecar_entries:
        sidecar_path = str(sidecar_entry.get("path") or "").strip()
        if not sidecar_path or sidecar_path in seen_sidecar_paths:
            continue
        seen_sidecar_paths.add(sidecar_path)
        pending_sidecars.append(dict(sidecar_entry))


def _register_strict_v3_pending_file(
    pending_state: _PendingStrictV3State,
    file_summary: Mapping[str, Any],
) -> None:
    """Transfer one completed file's scratch ownership to import cleanup."""
    incoming_entries = ptg_attr("_pending_strict_v3_copy_entries")([dict(file_summary)])
    for kind, entries in incoming_entries.items():
        pending_entries = pending_state.copy_entries_by_kind.setdefault(kind, [])
        seen_paths = {str(entry.get("path") or "").strip() for entry in pending_entries if isinstance(entry, Mapping)}
        for entry in entries:
            path = str(entry.get("path") or "").strip()
            if not path or path in seen_paths:
                continue
            seen_paths.add(path)
            pending_entries.append(dict(entry))
    sidecar_entries = ptg_override("_pending_sidecar_entries", _pending_sidecar_entries)(file_summary)
    if sidecar_entries is None:
        return
    ptg_override("_merge_pending_sidecars", _merge_pending_sidecars)(pending_state, sidecar_entries)


def _claim_strict_v3_file_scratch(
    pending_state: _PendingStrictV3State,
    file_result: PTG2FileProcessResult | None,
) -> None:
    """Claim completed-file scratch before its task result can be discarded."""
    if file_result is None or not file_result.success or file_result.skipped:
        return
    ptg_override("_register_strict_v3_pending_file", _register_strict_v3_pending_file)(
        pending_state, asdict(file_result)
    )


def _claim_strict_v3_file_result(
    pending_state: _PendingStrictV3State,
    file_result: PTG2FileProcessResult,
    physical_identity: SharedPhysicalArtifactIdentity,
    logical_artifact_metadata: Mapping[str, Any],
) -> PTG2FileProcessResult:
    """Keep completed scratch owned even when source-contract annotation fails."""
    claimed_result = file_result
    try:
        claimed_result = ptg_attr("_annotate_v3_file_result_source_identity")(
            file_result,
            physical_identity,
            logical_artifact_metadata,
        )
        return claimed_result
    finally:
        ptg_override("_claim_strict_v3_file_scratch", _claim_strict_v3_file_scratch)(pending_state, claimed_result)

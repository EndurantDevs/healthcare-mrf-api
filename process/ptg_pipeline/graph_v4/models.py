# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Constants, data models, policy defaults, and filesystem primitives for V4 graph compilation."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import struct
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any

from process.ptg_graph_resource_admission import graph_admission_environment_name
from process.ptg_parts.ptg2_shared_finalize import _finite_process_memory_limit_bytes
from process.ptg_pipeline.graph_v4.compat import compiler_override

PTG2_V4_GRAPH_COMPILER_BIN_ENV = "HLTHPRT_PTG2_PROVIDER_GRAPH_V4_BIN"
PTG2_V4_GRAPH_SUMMARY_FORMAT = "ptg2_provider_graph_v4_factor_adaptive_v1"
# Dense-owner metadata is bounded separately from the multi-gigabyte graph model.
PTG2_V4_GRAPH_SUMMARY_MAX_BYTES = 256 * 1024 * 1024
PTG2_V4_GRAPH_ERROR_TAIL_BYTES = 8 * 1024
PTG2_V4_SHARED_FORMAT_VERSION = 2
PTG2_V4_GRAPH_CHECKPOINT_FORMAT = "ptg2_provider_graph_v4_checkpoint_v2"
PTG2_V4_GRAPH_CHECKPOINT_NAME = "v4-complete.json"
PTG2_V4_GRAPH_SCRATCH_OWNER_NAME = ".ptg2-v4-compiler-owned-v1"
PTG2_V4_GRAPH_SCRATCH_OWNER_BYTES = b"ptg2-v4-python-compiler-scratch-v1\n"
PTG2_V4_GRAPH_CHECKPOINT_MAX_BYTES = 512 * 1024
PTG2_V4_GRAPH_HEARTBEAT_SECONDS = 4.0
PTG2_V4_ADAPTIVE_LAYOUT_DECISION_CONTRACT = "ptg2_provider_graph_v4_adaptive_layout_decision_v1"
PTG2_V4_ADAPTIVE_LAYOUT_COST_CONTRACT = "encoded_persistent_projection_v1"
PTG2_V4_ADAPTIVE_LAYOUT_SELECTION_POLICY = "lowest_eligible_encoded_persistent_projection_bytes_direct_exact_tie_v1"
PTG2_V4_PROGRESS_PREFIX = b"PTG2_V4_PROGRESS\t"
PTG2_V4_PROGRESS_VERSION = 1
PTG2_V4_PROGRESS_MAX_LINE_BYTES = 16 * 1024
PTG2_V4_GRAPH_MAX_MODEL_BYTES_ENV = "HLTHPRT_PTG2_V4_GRAPH_MAX_ESTIMATED_MODEL_BYTES"
PTG2_V4_GRAPH_MAX_FACTOR_EDGES_ENV = "HLTHPRT_PTG2_V4_GRAPH_MAX_FACTOR_EDGES"
PTG2_V4_GRAPH_DEFAULT_MAX_MODEL_BYTES = 16 * 1024 * 1024 * 1024
PTG2_V4_GRAPH_DEFAULT_MAX_FACTOR_EDGES = 2_000_000_000
PTG2_V4_GRAPH_DEFAULT_MAX_INFERRED_TAXONOMY_CANDIDATES = 37_000
PTG2_V4_GRAPH_DEFAULT_MAX_CANDIDATE_PATTERN_MEMBERS = 131_072
PTG2_V4_NPI_SCOPE_FORMAT = "ptg2_provider_graph_v4_npi_scope_v1"
PTG2_V4_NPI_SCOPE_ARTIFACT_FORMAT = "ptg2_provider_npi_scope_pg_binary_int8_v1"
PTG2_V4_NPI_SCOPE_BINDING_CONTRACT = "provider_npi_scope_to_provider_npi_group_v1"
PTG2_V4_NPI_SCOPE_BINDING_HASH_DOMAIN = b"ptg2:v4:provider-npi-scope-binding:v1\x00"
PTG2_V4_NPI_SCOPE_SHARD_BINDING_CONTRACT = "provider_npi_scope_shard_binding_v1"
PTG2_V4_NPI_SCOPE_SHARD_BINDING_HASH_DOMAIN = b"ptg2:v4:provider-npi-scope-shard-binding:v1\x00"
PTG2_V4_NPI_SCOPE_RETENTION_CONTRACT = "shared_v4_publication_scratch_v1"
PTG2_V4_DENSE_MEMBERSHIP_FORMAT = (
    "magic8:uint32_le_version:uint64_le_entry_count:"
    "uint64_le_member_global_count:"
    "index(owner16:uint64_le_offset:uint32_le_count):"
    "member_globals16:members_uint32_le"
)
PTG2_V4_INFERRED_TAXONOMY_INPUT_CONTRACT = "ptg2_v4_inferred_taxonomy_compiler_input_v1"
PTG2_V4_INFERRED_TAXONOMY_CATALOG_CONTRACT = "snapshot_npi_live_catalog_individual_v1"
PTG2_V4_INFERRED_TAXONOMY_VECTOR_FORMAT = "sorted_u32le_v1"
PTG2_V4_GRAPH_ENCODING_OPTION_NAMES = (
    "member_page_bytes",
    "locator_page_bytes",
    "heavy_owner_member_threshold",
    "heavy_bitmap_minimum_savings_bytes",
    "max_set_patterns_per_set",
    "max_set_components_per_fallback_set",
    "max_online_group_keys_per_set",
    "max_online_source_owners_per_set",
    "max_online_source_members_per_set",
    "max_online_source_pages_per_set",
    "max_online_source_bytes_per_set",
    "online_group_npi_batch_size",
    "max_online_group_npi_members_per_set",
    "max_online_group_npi_locator_pages_per_set",
    "max_online_group_npi_member_pages_per_set",
    "max_online_group_npi_bytes_per_set",
    "max_online_group_npi_batches_per_set",
    "provider_expansion_rate_page_rows",
    "max_online_provider_expansion_rate_rows",
    "max_online_provider_expansion_provider_sets",
    "max_online_provider_expansion_graph_batches",
    "npi_prefix_target",
    "max_npi_prefix_override_owners",
    "max_npi_prefix_override_bytes",
    "max_online_inferred_taxonomy_candidates",
    "max_online_candidate_pattern_projection_members",
)

_PG_COPY_HEADER = b"PGCOPY\n\xff\r\n\0" + struct.pack(">II", 0, 0)
_PG_COPY_TRAILER = struct.pack(">h", -1)
_ARTIFACT_FIELD_BY_NAME = {
    "provider_set_component": "provider_set_component",
    "provider_component_group": "provider_component_group",
    "provider_group_npi": "provider_group_npi",
    "provider_npi_group": "provider_npi_group",
    "provider_npi_scope": "provider_npi_scope",
    "provider_group_tax_identity": "provider_group_tax_identity",
}
_REQUIRED_MEMBERSHIP_SHARD_FIELDS = frozenset(
    {
        "provider_set_component",
        "provider_component_group",
        "provider_group_npi",
        "provider_npi_group",
    }
)
_REQUIRED_SHARD_FIELDS = frozenset(_ARTIFACT_FIELD_BY_NAME.values())
_NPI_SCOPE_FIELD = "provider_npi_scope"
_TAX_IDENTITY_FIELD = "provider_group_tax_identity"
_TAX_IDENTITY_FORMAT = "ptg2_provider_group_tax_identity_v1"
_TAX_IDENTITY_VERSION = 1
_TAX_IDENTITY_RECORD_BYTES = 65
_TAX_IDENTITY_NORMALIZATION_CONTRACT = "ein_ascii_digits_or_2_7_hyphen_v1"
_TAX_IDENTITY_HMAC_CONTRACT = "hmac_sha256_ptg_tin_v1"
_TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT = "tin_id_128=first_16_bytes(tin_hmac_sha256)"
_TAX_IDENTITY_AUTHORITY_CONTRACT = "tin_hmac_sha256_full_32_bytes_authoritative"
_TAX_IDENTITY_PROJECTION_CONTRACT = "ptg2_provider_tax_identity_projection_v1"
_TAX_SOURCE_ORDINAL_CONTRACT = "snapshot_shard_id_sorted_lsb0_bitmap_v1"
_TAX_SOURCE_ORDINAL_FIXED_UPPER_BOUND_BYTES = 256
_TAX_SOURCE_IDENTITY_COPY_UPPER_BOUND = 2
_TAX_IDENTITY_GROUP_ENTRY_UPPER_BOUND_BYTES = 256
_TAX_IDENTITY_DICTIONARY_ENTRY_UPPER_BOUND_BYTES = 128
_TAX_POLICY_DESCRIPTOR_HASH_DOMAIN = b"PTG2V4TINPOLICY\x01"
_TAX_SOURCE_ORDINAL_HASH_DOMAIN = b"PTG2V4TAXORD\x01"
_TAX_POLICY_ID = re.compile(r"ptg-tin-hmac-sha256-v1:[a-z0-9](?:[a-z0-9._-]{0,31})\Z")
_TAX_STATE_CODE_BY_NAME = {
    "matched_ein": 1,
    "missing": 2,
    "malformed": 3,
    "unsupported_type": 4,
}
_OUTPUT_FILE_BY_NAME = {
    "graph_blocks": ("v4-graph-blocks.copy", 10),
    "graph_references": ("v4-graph-references.jsonl", None),
    "provider_groups": ("v4-provider-groups.copy", 2),
    "provider_components": ("v4-provider-components.copy", 2),
    "npi_scope": ("v4-npi-scope.copy", 2),
    "provider_set_audit_npi": ("v4-provider-set-audit-npi.copy", 3),
    "provider_set_npi_prefix_overrides": (
        "v4-provider-set-npi-prefix-overrides.copy",
        3,
    ),
    "provider_tax_identities": ("v4-provider-tax-identities.copy", 3),
    "provider_group_tax_identities": (
        "v4-provider-group-tax-identities.copy",
        4,
    ),
    "inferred_taxonomy_candidates": (
        "v4-inferred-taxonomy-candidates.copy",
        15,
    ),
    "patterns": ("v4-patterns.copy", 3),
}
_PROGRESS_PHASES = (
    "resource_admission",
    "load_factors",
    "build_model",
    "derive_patterns",
    "derive_npi_patterns",
    "select_layout",
    "emit_relations",
    "emit_bitmaps",
    "emit_dictionaries",
    "complete",
)
_PROGRESS_PHASE_BOUNDS = {
    "resource_admission": (0.0, 2.0),
    "load_factors": (2.0, 20.0),
    "build_model": (20.0, 34.0),
    "derive_patterns": (34.0, 60.0),
    "derive_npi_patterns": (60.0, 72.0),
    "select_layout": (72.0, 74.0),
    "emit_relations": (74.0, 90.0),
    "emit_bitmaps": (90.0, 94.0),
    "emit_dictionaries": (94.0, 99.0),
    "complete": (100.0, 100.0),
}

PTG2_V4_GRAPH_ENCODING_POLICY: Mapping[str, int] = MappingProxyType(
    {
        "member_page_bytes": 16 * 1024,
        "locator_page_bytes": 16 * 1024,
        "heavy_owner_member_threshold": 4096,
        "heavy_bitmap_minimum_savings_bytes": 512,
        "max_set_patterns_per_set": 1024,
        "max_set_components_per_fallback_set": 4096,
        "max_online_group_keys_per_set": 4096,
        "max_online_source_owners_per_set": 4096,
        "max_online_source_members_per_set": 16_384,
        "max_online_source_pages_per_set": 64,
        "max_online_source_bytes_per_set": 1024 * 1024,
        "online_group_npi_batch_size": 32,
        "max_online_group_npi_members_per_set": 32_768,
        "max_online_group_npi_locator_pages_per_set": 16,
        "max_online_group_npi_member_pages_per_set": 128,
        "max_online_group_npi_bytes_per_set": 4 * 1024 * 1024,
        "max_online_group_npi_batches_per_set": 4,
        "provider_expansion_rate_page_rows": 64,
        "max_online_provider_expansion_rate_rows": 256,
        "max_online_provider_expansion_provider_sets": 64,
        "max_online_provider_expansion_graph_batches": 64,
        "npi_prefix_target": 201,
        "max_npi_prefix_override_owners": 2_000_000,
        "max_npi_prefix_override_bytes": 2 * 1024 * 1024 * 1024,
        "max_online_inferred_taxonomy_candidates": (PTG2_V4_GRAPH_DEFAULT_MAX_INFERRED_TAXONOMY_CANDIDATES),
        "max_online_candidate_pattern_projection_members": (PTG2_V4_GRAPH_DEFAULT_MAX_CANDIDATE_PATTERN_MEMBERS),
    }
)
_V4_GRAPH_MODEL_MEMORY_RESERVE_BYTES = 1024 * 1024 * 1024


@dataclass(frozen=True)
class V4GraphOutputArtifact:
    """One authenticated compiler output consumed by publication."""

    name: str
    path: Path
    byte_count: int
    sha256: str
    row_count: int


@dataclass(frozen=True)
class V4GraphNpiScopePreparation:
    """Authenticated exact snapshot NPI universe emitted before catalog lookup."""

    copy_path: Path
    manifest: Mapping[str, Any]
    graph_artifact_entries: tuple[Mapping[str, Any], ...]
    source_scope_directory: Path

    def cleanup(self) -> None:
        """Remove only compiler-owned scope scratch."""

        self.copy_path.unlink(missing_ok=True)
        shutil.rmtree(self.source_scope_directory, ignore_errors=True)


@dataclass(frozen=True)
class V4GraphCompilationResult:
    """Validated adaptive graph artifacts with recoverable scratch ownership."""

    scratch_directory: Path
    summary_path: Path
    block_copy_path: Path
    reference_manifest_path: Path
    group_copy_path: Path
    component_copy_path: Path
    npi_copy_path: Path
    provider_set_audit_npi_copy_path: Path
    provider_set_npi_prefix_override_copy_path: Path
    provider_tax_identity_copy_path: Path
    provider_group_tax_identity_copy_path: Path
    pattern_copy_path: Path | None
    inferred_taxonomy_copy_path: Path
    selected_layout: str
    direct_complete_encoded_bytes: int
    pattern_complete_encoded_bytes: int
    selected_encoded_bytes: int
    block_count: int
    relation_summaries: tuple[Mapping[str, Any], ...]
    heavy_bitmaps: tuple[Mapping[str, Any], ...]
    observe: Mapping[str, Any]
    output_artifacts: tuple[V4GraphOutputArtifact, ...]
    resource_admission: Mapping[str, Any]
    checkpoint_reused: bool
    summary: Mapping[str, Any]

    def cleanup(self) -> None:
        """Remove compiler scratch after publication or rollback."""

        shutil.rmtree(self.scratch_directory, ignore_errors=True)


@dataclass(frozen=True)
class _CompilerSummaryExpectation:
    """Inputs and limits that authenticate one native compiler summary."""

    input_bytes: int
    factor_edges: int
    factor_owners: int
    options: Mapping[str, int]
    tax_identity: Mapping[str, Any] | None
    taxonomy_rule_count: int | None


@dataclass
class _CompilerProgressState:
    seq: int = 0
    phase_index: int = -1
    phase: str = "starting"
    done: int = 0
    total: int = 1
    unit: str = "stage"
    elapsed_ms: int = 0
    terminal: bool = False
    phase_pct: float = 0.0

    def is_accepted(self, raw: Any) -> bool:
        """Validate and retain one strictly monotonic compiler progress event."""

        if not isinstance(raw, dict):
            return False
        try:
            version = _strict_nonnegative_int(raw.get("version"), label="progress version")
            seq = _strict_nonnegative_int(raw.get("seq"), label="progress seq")
            done = _strict_nonnegative_int(raw.get("done"), label="progress done")
            total = _strict_nonnegative_int(raw.get("total"), label="progress total")
            elapsed_ms = _strict_nonnegative_int(raw.get("elapsed_ms"), label="progress elapsed_ms")
        except RuntimeError:
            return False
        phase = raw.get("phase")
        unit = raw.get("unit")
        terminal = raw.get("terminal")
        if (
            version != PTG2_V4_PROGRESS_VERSION
            or seq != self.seq + 1
            or isinstance(terminal, bool) is False
            or not isinstance(phase, str)
            or phase not in _PROGRESS_PHASE_BOUNDS
            or not isinstance(unit, str)
            or not unit
            or done > total
            or elapsed_ms < self.elapsed_ms
        ):
            return False
        phase_index = _PROGRESS_PHASES.index(phase)
        if phase_index < self.phase_index:
            return False
        if phase_index == self.phase_index and (done < self.done or total != self.total or unit != self.unit):
            return False
        if terminal and not (phase == "complete" and done == total and total > 0):
            return False
        if self.terminal:
            return False
        lower, upper = _PROGRESS_PHASE_BOUNDS[phase]
        fraction = (done / total) if total else 1.0
        phase_pct = lower + (upper - lower) * fraction
        if phase_pct < self.phase_pct:
            return False
        self.seq = seq
        self.phase_index = phase_index
        self.phase = phase
        self.done = done
        self.total = total
        self.unit = unit
        self.elapsed_ms = elapsed_ms
        self.terminal = terminal
        self.phase_pct = phase_pct
        return True


def _strict_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    object_by_field: dict[str, Any] = {}
    for key, value in pairs:
        if key in object_by_field:
            raise RuntimeError(f"V4 graph compiler JSON repeats field {key!r}")
        object_by_field[key] = value
    return object_by_field


def _load_json_bytes(payload: bytes, *, label: str) -> Any:
    try:
        return json.loads(payload, object_pairs_hook=_strict_json_object)
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"V4 graph compiler {label} is invalid JSON") from exc


def _strict_nonnegative_int(value: Any, *, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise RuntimeError(f"V4 graph compiler has invalid {label}")
    if value > 2**63 - 1:
        raise RuntimeError(f"V4 graph compiler has out-of-range {label}")
    return value


def _positive_env_int(name: str, default: int) -> int:
    os_module = compiler_override("os", os)
    raw = os_module.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"V4 graph compiler environment {name} is not an integer") from exc
    if value <= 0 or value > 2**63 - 1:
        raise RuntimeError(f"V4 graph compiler environment {name} is out of range")
    return value


def _default_max_estimated_model_bytes() -> int:
    """Resolve compiler model memory ceiling, clamping defaults to container memory."""

    os_module = compiler_override("os", os)
    default_max_model_bytes = compiler_override(
        "PTG2_V4_GRAPH_DEFAULT_MAX_MODEL_BYTES",
        PTG2_V4_GRAPH_DEFAULT_MAX_MODEL_BYTES,
    )
    reserve_bytes = compiler_override(
        "_V4_GRAPH_MODEL_MEMORY_RESERVE_BYTES",
        _V4_GRAPH_MODEL_MEMORY_RESERVE_BYTES,
    )
    env_name = graph_admission_environment_name(PTG2_V4_GRAPH_MAX_MODEL_BYTES_ENV)
    raw = os_module.getenv(env_name)
    if raw is not None and raw.strip():
        return _positive_env_int(env_name, default_max_model_bytes)
    memory_limit_fn = compiler_override("_finite_process_memory_limit_bytes", _finite_process_memory_limit_bytes)
    process_memory_limit = memory_limit_fn()
    if process_memory_limit is None or process_memory_limit <= 0:
        return default_max_model_bytes
    headroom_budget = min(
        (process_memory_limit * 3) // 4,
        max(
            process_memory_limit - reserve_bytes,
            process_memory_limit // 2,
        ),
    )
    return max(1, min(default_max_model_bytes, headroom_budget))


def _resource_admission_option_defaults() -> dict[str, int]:
    """Read build-time memory and factor-edge admission limits."""

    default_max_factor_edges = compiler_override(
        "PTG2_V4_GRAPH_DEFAULT_MAX_FACTOR_EDGES",
        PTG2_V4_GRAPH_DEFAULT_MAX_FACTOR_EDGES,
    )
    return {
        "max_estimated_model_bytes": _default_max_estimated_model_bytes(),
        "max_factor_edges": _positive_env_int(
            graph_admission_environment_name(PTG2_V4_GRAPH_MAX_FACTOR_EDGES_ENV),
            default_max_factor_edges,
        ),
    }


def _effective_compiler_options(
    options: Mapping[str, int] | None,
) -> dict[str, int]:
    """Merge explicit compiler options over sealed encoding policy and admission limits."""

    options_by_name = dict(options or {})
    defaults_by_name = {
        **PTG2_V4_GRAPH_ENCODING_POLICY,
        **_resource_admission_option_defaults(),
    }
    for name, default_value in defaults_by_name.items():
        options_by_name.setdefault(name, default_value)
    return options_by_name


def v4_graph_encoding_policy(
    options: Mapping[str, int] | None = None,
) -> dict[str, int]:
    """Return only output-affecting V4 compiler options for layout identity."""

    effective = _effective_compiler_options(options)
    return {name: int(effective[name]) for name in PTG2_V4_GRAPH_ENCODING_OPTION_NAMES}


def _strict_sha256(value: Any, *, label: str) -> str:
    if not isinstance(value, str) or len(value) != 64 or value != value.lower():
        raise RuntimeError(f"V4 graph compiler has invalid {label}")
    try:
        digest = bytes.fromhex(value)
    except ValueError as exc:
        raise RuntimeError(f"V4 graph compiler has invalid {label}") from exc
    if len(digest) != 32:
        raise RuntimeError(f"V4 graph compiler has invalid {label}")
    return value


def _sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            hasher.update(chunk)
    return hasher.hexdigest()


def _regular_file_without_symlink(
    raw_path: str | Path,
    *,
    label: str,
) -> tuple[Path, os.stat_result]:
    """Resolve one existing regular file only after rejecting a link leaf."""

    unresolved = Path(raw_path).expanduser()
    try:
        metadata = unresolved.lstat()
    except OSError as exc:
        raise RuntimeError(f"V4 {label} is unavailable") from exc
    if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISREG(metadata.st_mode):
        raise RuntimeError(f"V4 {label} is not a regular file")
    try:
        return unresolved.resolve(strict=True), metadata
    except OSError as exc:
        raise RuntimeError(f"V4 {label} is unavailable") from exc


def _private_scratch_child(
    raw_path: str | Path,
    *,
    label: str,
) -> tuple[Path, bool]:
    """Resolve one compiler scratch child beneath a private owned directory."""

    os_module = compiler_override("os", os)
    unresolved = Path(raw_path).expanduser().absolute()
    try:
        parent_metadata = unresolved.parent.lstat()
    except OSError as exc:
        raise RuntimeError(f"V4 {label} parent is unavailable") from exc
    if (
        stat.S_ISLNK(parent_metadata.st_mode)
        or not stat.S_ISDIR(parent_metadata.st_mode)
        or parent_metadata.st_uid != os_module.getuid()
        or stat.S_IMODE(parent_metadata.st_mode) & 0o077
    ):
        raise RuntimeError(f"V4 {label} parent is not private")
    parent = unresolved.parent.resolve(strict=True)
    path = parent / unresolved.name
    if not os_module.path.lexists(unresolved):
        return path, False
    try:
        path_metadata = unresolved.lstat()
    except OSError as exc:
        raise RuntimeError(f"V4 {label} changed") from exc
    if stat.S_ISLNK(path_metadata.st_mode):
        raise RuntimeError(f"V4 {label} is a symbolic link")
    return path, True


def _compiler_output_owner_path(output: Path) -> Path:
    return output / PTG2_V4_GRAPH_SCRATCH_OWNER_NAME


def _validate_compiler_output_owner(output: Path) -> None:
    owner, _metadata = _regular_file_without_symlink(
        _compiler_output_owner_path(output),
        label="graph compiler scratch owner",
    )
    if owner.parent != output or owner.read_bytes() != PTG2_V4_GRAPH_SCRATCH_OWNER_BYTES:
        raise RuntimeError("V4 graph compiler scratch ownership changed")


def _create_compiler_output(output: Path) -> None:
    os_module = compiler_override("os", os)
    output.mkdir(mode=0o700)
    owner = _compiler_output_owner_path(output)
    try:
        with owner.open("xb") as owner_file:
            owner_file.write(PTG2_V4_GRAPH_SCRATCH_OWNER_BYTES)
            owner_file.flush()
            os_module.fsync(owner_file.fileno())
    except BaseException:
        shutil.rmtree(output, ignore_errors=True)
        raise


def _canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def _length_prefixed_digest_field(digest: Any, value: bytes) -> None:
    digest.update(len(value).to_bytes(4, "big"))
    digest.update(value)


def _length_prefixed_sha256(domain: bytes, fields: Iterable[bytes]) -> str:
    hasher = hashlib.sha256()
    hasher.update(domain)
    for field in fields:
        hasher.update(struct.pack(">I", len(field)))
        hasher.update(field)
    return hasher.hexdigest()

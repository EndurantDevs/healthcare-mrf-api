# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Fail-closed early prerequisite validation for PTG V4 imports."""

from __future__ import annotations

import os
import re
import stat
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from process.ptg_parts.config import ptg_env_get

TIN_TOKEN_POLICY_ID_ENV = "HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID"
TIN_TOKEN_SECRET_FILE_ENV = "HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE"
_TIN_TOKEN_SECRET_BYTES = 32
_TIN_TOKEN_POLICY_ID_RE = re.compile(
    r"ptg-tin-hmac-sha256-v1:[a-z0-9](?:[a-z0-9._-]{0,31})\Z",
    flags=re.ASCII,
)
_TIN_TOKEN_POLICY_MAX_BYTES = 55


def validate_tin_token_policy_id(value: Any) -> str:
    """Validate one PTG TIN token policy ID against the scanner HMAC contract."""
    if not isinstance(value, str):
        raise ValueError(f"PTG V4 import requires a valid {TIN_TOKEN_POLICY_ID_ENV}")
    if len(value.encode("utf-8")) > _TIN_TOKEN_POLICY_MAX_BYTES or _TIN_TOKEN_POLICY_ID_RE.fullmatch(value) is None:
        raise ValueError(f"PTG V4 import requires a valid {TIN_TOKEN_POLICY_ID_ENV}")
    return value


def configured_tin_token_policy_id() -> str:
    """Read and validate the active PTG TIN token policy ID from config."""
    raw_policy_id = ptg_env_get(TIN_TOKEN_POLICY_ID_ENV)
    if raw_policy_id is None:
        raise RuntimeError(f"PTG V4 import requires {TIN_TOKEN_POLICY_ID_ENV}")
    try:
        return validate_tin_token_policy_id(raw_policy_id)
    except ValueError as exc:
        raise RuntimeError(f"PTG V4 import requires a valid {TIN_TOKEN_POLICY_ID_ENV}") from exc


def _validate_secret_file_stat(secret_path: Path) -> None:
    """Verify target is a regular 32-byte file without group/world write bits."""
    try:
        file_stat = os.stat(secret_path)
    except OSError as exc:
        raise RuntimeError(f"PTG V4 import requires a readable {TIN_TOKEN_SECRET_FILE_ENV}") from exc
    if not stat.S_ISREG(file_stat.st_mode):
        raise RuntimeError(f"PTG V4 import requires {TIN_TOKEN_SECRET_FILE_ENV} to be a regular file")
    if (file_stat.st_mode & 0o022) != 0:
        raise RuntimeError(
            f"PTG V4 import requires {TIN_TOKEN_SECRET_FILE_ENV} to disallow group/world write permissions"
        )
    if file_stat.st_size != _TIN_TOKEN_SECRET_BYTES:
        raise RuntimeError(f"PTG V4 import requires {TIN_TOKEN_SECRET_FILE_ENV} to contain exactly 32 raw bytes")


def _validate_secret_file_contents(secret_path: Path) -> None:
    """Read and scrub the secret payload without retaining bytes or logging paths."""
    secret_buffer = bytearray()
    try:
        with secret_path.open("rb") as handle:
            secret_buffer.extend(handle.read(_TIN_TOKEN_SECRET_BYTES + 1))
    except OSError as exc:
        raise RuntimeError(f"PTG V4 import requires a readable {TIN_TOKEN_SECRET_FILE_ENV}") from exc
    else:
        if len(secret_buffer) != _TIN_TOKEN_SECRET_BYTES:
            raise RuntimeError(f"PTG V4 import requires {TIN_TOKEN_SECRET_FILE_ENV} to contain exactly 32 raw bytes")
    finally:
        for index in range(len(secret_buffer)):
            secret_buffer[index] = 0
        secret_buffer.clear()


def validate_tin_token_secret_file(path_value: str | Path | None = None) -> None:
    """Validate the configured TIN HMAC secret file, supporting Kubernetes Secret symlinks."""
    configured_path = ptg_env_get(TIN_TOKEN_SECRET_FILE_ENV) if path_value is None else str(path_value)
    if configured_path is None or not str(configured_path).strip():
        raise RuntimeError(f"PTG V4 import requires {TIN_TOKEN_SECRET_FILE_ENV}")
    secret_path = Path(str(configured_path))
    _validate_secret_file_stat(secret_path)
    _validate_secret_file_contents(secret_path)


def _require_executable_binary(binary: Path | None, *, label: str) -> Path:
    if binary is None:
        raise RuntimeError(f"PTG V4 import requires {label}")
    candidate = Path(binary)
    if not candidate.is_file() or not os.access(candidate, os.X_OK):
        raise RuntimeError(f"PTG V4 import requires an executable {label}")
    return candidate


def needs_upfront_v4_preflight(
    *,
    toc_urls: Sequence[str] | None,
    toc_list: str | None,
    in_network_url: str | None,
    in_network_urls: Sequence[str] | None,
    allowed_url: str | None,
    cigna_toc_collection_proof: Mapping[str, Any] | None,
    normalized_frozen_rate_files: Sequence[Mapping[str, Any]],
) -> bool:
    """Return True when in-network V4 work is already known before TOC discovery."""
    if normalized_frozen_rate_files:
        return any(
            str(descriptor.get("source_type") or "").strip().lower() != "allowed_amounts"
            for descriptor in normalized_frozen_rate_files
        )
    if in_network_url or in_network_urls:
        return True
    return not (allowed_url or toc_urls or toc_list or cigna_toc_collection_proof is not None)


def validate_v4_import_prerequisites(
    *,
    scanner_binary: Path | None,
    compiler_binary: Path | None,
) -> str:
    """Fail closed before acquiring locks or downloading MRFs when V4 prerequisites are absent."""
    _require_executable_binary(scanner_binary, label="the PTG2 Rust scanner binary")
    _require_executable_binary(compiler_binary, label="the ptg2_provider_graph_v4 compiler binary")
    policy_id = configured_tin_token_policy_id()
    validate_tin_token_secret_file()
    return policy_id


def check_v4_preflight_stage(
    *,
    is_v4_enabled: bool,
    is_upfront: bool,
    import_inputs: Mapping[str, Any],
    scanner_binary: Path | None,
    compiler_binary: Path | None,
    on_error: Callable[[], None] | None = None,
) -> None:
    """Validate V4 prerequisites at the upfront or post-TOC stage when applicable."""
    if not is_v4_enabled:
        return
    needs_upfront = needs_upfront_v4_preflight(
        toc_urls=import_inputs.get("toc_urls"),
        toc_list=import_inputs.get("toc_list"),
        in_network_url=import_inputs.get("in_network_url"),
        in_network_urls=import_inputs.get("in_network_urls"),
        allowed_url=import_inputs.get("allowed_url"),
        cigna_toc_collection_proof=import_inputs.get("cigna_toc_collection_proof"),
        normalized_frozen_rate_files=import_inputs.get("normalized_frozen_rate_files") or (),
    )
    if needs_upfront != is_upfront:
        return
    try:
        validate_v4_import_prerequisites(
            scanner_binary=scanner_binary,
            compiler_binary=compiler_binary,
        )
    except BaseException:
        if on_error is not None:
            on_error()
        raise


def build_manifest_sidecar_paths(
    manifest_artifact_dir: Path,
    manifest_file_token: str,
    *,
    is_provider_graph_v4: bool,
) -> dict[str, Path | None]:
    """Return generation-scoped manifest sidecar paths for one scanned source file."""
    return {
        "provider_forward": (
            None if is_provider_graph_v4 else manifest_artifact_dir / f"provider_forward_{manifest_file_token}.ptg2sc"
        ),
        "provider_inverted": (
            None if is_provider_graph_v4 else manifest_artifact_dir / f"provider_inverted_{manifest_file_token}.ptg2sc"
        ),
        "provider_set_component": (
            manifest_artifact_dir / f"provider_set_component_{manifest_file_token}.ptg2sc"
            if is_provider_graph_v4
            else None
        ),
        "provider_component_group": (
            manifest_artifact_dir / f"provider_component_group_{manifest_file_token}.ptg2sc"
            if is_provider_graph_v4
            else None
        ),
        "provider_group_tax_identity": (
            manifest_artifact_dir / f"provider_group_tax_identity_{manifest_file_token}.ptg2tax"
            if is_provider_graph_v4
            else None
        ),
        "provider_group_npi": manifest_artifact_dir / f"provider_group_npi_{manifest_file_token}.ptg2sc",
        "provider_npi_group": manifest_artifact_dir / f"provider_npi_group_{manifest_file_token}.ptg2sc",
        "provider_npi_scope": (
            manifest_artifact_dir / f"provider_npi_scope_{manifest_file_token}.copy" if is_provider_graph_v4 else None
        ),
    }


def v4_compressed_acquisition_entries(
    buffered_downloads: Sequence[Any],
    *,
    is_provider_graph_v4: bool,
) -> tuple[dict[str, Any], ...] | None:
    """Collect raw compressed acquisition byte evidence for V4 snapshot publication."""
    if not is_provider_graph_v4:
        return None
    return tuple(
        {
            "raw_sha256": downloaded.raw_artifact.raw_sha256,
            "byte_count": downloaded.raw_artifact.byte_count,
        }
        for downloaded in buffered_downloads
        if downloaded.raw_artifact is not None
    )


__all__ = [
    "TIN_TOKEN_POLICY_ID_ENV",
    "TIN_TOKEN_SECRET_FILE_ENV",
    "build_manifest_sidecar_paths",
    "check_v4_preflight_stage",
    "configured_tin_token_policy_id",
    "needs_upfront_v4_preflight",
    "v4_compressed_acquisition_entries",
    "validate_tin_token_policy_id",
    "validate_tin_token_secret_file",
    "validate_v4_import_prerequisites",
]

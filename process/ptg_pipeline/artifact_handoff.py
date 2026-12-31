# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PTG2 manifest sidecar validation, NPI scope binding, and tax-identity handoff helpers."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import stat
import struct
import subprocess
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from process.ptg_parts.artifacts import sha256_file
from process.ptg_parts.ptg2_manifest_artifacts import (
    PTG2_MANIFEST_DENSE_MEMBERSHIP_FORMAT,
    PTG2_MANIFEST_MEMBERSHIP_FORMAT,
    membership_index_fence_metadata,
)
from process.ptg_parts.ptg2_tax_identity_source_binding import bind_tax_source_sidecars, build_tax_source_bindings
from process.ptg_parts.rust_scanner import _ptg2_rust_scanner_binary
from process.ptg_parts.values import build_source_trace_set
from process.ptg_pipeline.compat import ptg_attr, ptg_override


def _ptg2_copy_file_row_count(path: Path) -> int:
    if not path.exists() or path.stat().st_size <= 0:
        return 0
    with path.open("rb") as fp:
        return sum(1 for _line in fp)


def _collect_ptg2_manifest_sidecar_artifacts(
    sidecar_paths: dict[str, Path | None],
    *,
    provider_group_tax_identity_artifact: Mapping[str, Any] | None = None,
    membership_graph_metrics: Mapping[str, Any] | None = None,
) -> dict[str, dict[str, Any]]:
    """Collect authenticated graph sidecars without retaining scratch state."""

    artifacts_by_kind: dict[str, dict[str, Any]] = {}
    for artifact_kind, artifact_path in sidecar_paths.items():
        if artifact_kind == "provider_npi_scope":
            continue
        if artifact_kind == "provider_group_tax_identity":
            if artifact_path is None and provider_group_tax_identity_artifact is None:
                continue
            if artifact_path is None or not artifact_path.exists() or artifact_path.stat().st_size <= 0:
                raise RuntimeError("PTG V4 provider-group tax identity artifact is missing")
            artifacts_by_kind[artifact_kind] = ptg_override(
                "_validated_provider_group_tax_identity_artifact", _validated_provider_group_tax_identity_artifact
            )(
                artifact_path,
                provider_group_tax_identity_artifact,
            )
            continue
        artifact_by_field = ptg_override("_membership_sidecar_artifact", _membership_sidecar_artifact)(
            artifact_kind,
            artifact_path,
        )
        if artifact_by_field is not None:
            artifacts_by_kind[artifact_kind] = artifact_by_field
    scope_path = sidecar_paths.get("provider_npi_scope")
    if scope_path is not None:
        npi_group = artifacts_by_kind.get("provider_npi_group")
        summary_by_field = dict(membership_graph_metrics or {})
        if npi_group is None:
            raise RuntimeError("PTG V4 provider NPI scope lacks its reciprocal membership")
        artifacts_by_kind["provider_npi_scope"] = ptg_override(
            "_validated_provider_npi_scope_artifact", _validated_provider_npi_scope_artifact
        )(
            scope_path,
            summary=summary_by_field,
            provider_npi_group=npi_group,
        )
    return artifacts_by_kind


def _membership_sidecar_artifact(
    artifact_kind: str,
    artifact_path: Path | None,
) -> dict[str, Any] | None:
    """Build one present nonempty membership-sidecar manifest entry."""

    if artifact_path is None or not artifact_path.exists() or artifact_path.stat().st_size <= 0:
        return None
    digest, byte_count = ptg_override("sha256_file", sha256_file)(artifact_path)
    record_format = PTG2_MANIFEST_MEMBERSHIP_FORMAT
    with artifact_path.open("rb") as artifact_file:
        if artifact_file.read(8) == b"PTG2MNDS":
            record_format = PTG2_MANIFEST_DENSE_MEMBERSHIP_FORMAT
    return {
        "name": artifact_kind,
        "path": str(artifact_path),
        "record_format": record_format,
        "sha256": digest,
        "byte_count": byte_count,
        **ptg_override("membership_index_fence_metadata", membership_index_fence_metadata)(artifact_path),
    }


_PTG2_PROVIDER_NPI_SCOPE_FORMAT = "ptg2_provider_npi_scope_pg_binary_int8_v1"


_PTG2_PROVIDER_NPI_SCOPE_BINDING_CONTRACT = "provider_npi_scope_to_provider_npi_group_v1"


_PTG2_PROVIDER_NPI_SCOPE_BINDING_DOMAIN = b"ptg2:v4:provider-npi-scope-binding:v1\x00"


_PTG2_PROVIDER_NPI_SCOPE_SHARD_BINDING_CONTRACT = "provider_npi_scope_shard_binding_v1"


_PTG2_PROVIDER_NPI_SCOPE_SHARD_BINDING_DOMAIN = b"ptg2:v4:provider-npi-scope-shard-binding:v1\x00"


_PTG2_PROVIDER_NPI_SCOPE_RETENTION_CONTRACT = "shared_v4_publication_scratch_v1"


_PTG2_PG_BINARY_COPY_HEADER = b"PGCOPY\n\xff\r\n\0" + struct.pack(">II", 0, 0)


def _validated_provider_npi_scope_artifact(
    path: Path,
    *,
    summary: Mapping[str, Any],
    provider_npi_group: Mapping[str, Any],
) -> dict[str, Any]:
    """Authenticate one source-local NPI scope against its reverse graph."""

    path_metadata = path.lstat()
    if path.is_symlink() or not stat.S_ISREG(path_metadata.st_mode):
        raise RuntimeError("PTG V4 provider NPI scope is not a regular file")
    expected_path = str(path)
    try:
        row_count = int(summary["provider_npi_scope_copy_rows"])
        reported_bytes = int(summary["provider_npi_scope_copy_bytes"])
        reciprocal_bytes = int(summary["provider_npi_group_bytes"])
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("PTG V4 provider NPI scope summary is invalid") from exc
    reciprocal_owner_count = int(provider_npi_group["owner_count"])
    _ = int(provider_npi_group["member_count"])
    actual_bytes = path_metadata.st_size
    expected_bytes = len(_PTG2_PG_BINARY_COPY_HEADER) + row_count * 14 + 2
    if (
        summary.get("provider_npi_scope_copy_path") != expected_path
        or summary.get("provider_npi_scope_copy_format") != _PTG2_PROVIDER_NPI_SCOPE_FORMAT
        or row_count < 0
        or row_count != reciprocal_owner_count
        or reciprocal_bytes != int(provider_npi_group["byte_count"])
        or reported_bytes != actual_bytes
        or actual_bytes != expected_bytes
    ):
        raise RuntimeError("PTG V4 provider NPI scope is inconsistent with its reverse graph")
    ptg_override("_validate_provider_npi_scope_copy", _validate_provider_npi_scope_copy)(path, row_count=row_count)
    digest, byte_count = ptg_override("sha256_file", sha256_file)(path)
    binding_by_field = ptg_override("_provider_npi_scope_binding", _provider_npi_scope_binding)(
        digest=digest,
        byte_count=byte_count,
        row_count=row_count,
        provider_npi_group=provider_npi_group,
    )
    return {
        "name": "provider_npi_scope",
        "path": str(path),
        **binding_by_field,
        "binding_contract": _PTG2_PROVIDER_NPI_SCOPE_BINDING_CONTRACT,
        "binding_sha256": ptg_override("_provider_npi_scope_binding_sha256", _provider_npi_scope_binding_sha256)(
            binding_by_field
        ),
        "retention_contract": _PTG2_PROVIDER_NPI_SCOPE_RETENTION_CONTRACT,
    }


def _validate_provider_npi_scope_copy(path: Path, *, row_count: int) -> None:
    """Validate the dense ordered PostgreSQL COPY payload."""

    previous_npi = 0
    with path.open("rb") as scope_file:
        if scope_file.read(len(_PTG2_PG_BINARY_COPY_HEADER)) != (_PTG2_PG_BINARY_COPY_HEADER):
            raise RuntimeError("PTG V4 provider NPI scope COPY header is invalid")
        for _row_index in range(row_count):
            if scope_file.read(2) != b"\x00\x01" or scope_file.read(4) != b"\x00\x00\x00\x08":
                raise RuntimeError("PTG V4 provider NPI scope COPY row is invalid")
            raw_npi = scope_file.read(8)
            if len(raw_npi) != 8:
                raise RuntimeError("PTG V4 provider NPI scope COPY row is truncated")
            npi = int.from_bytes(raw_npi, "big", signed=True)
            if npi <= previous_npi or not 1_000_000_000 <= npi <= 9_999_999_999:
                raise RuntimeError("PTG V4 provider NPI scope is not strict NPI order")
            previous_npi = npi
        if scope_file.read(2) != b"\xff\xff" or scope_file.read(1):
            raise RuntimeError("PTG V4 provider NPI scope COPY trailer is invalid")


def _provider_npi_scope_binding(
    *,
    digest: str,
    byte_count: int,
    row_count: int,
    provider_npi_group: Mapping[str, Any],
) -> dict[str, Any]:
    """Return the fields that bind the NPI scope to its reciprocal graph."""

    return {
        "record_format": _PTG2_PROVIDER_NPI_SCOPE_FORMAT,
        "sha256": digest,
        "byte_count": byte_count,
        "row_count": row_count,
        "provider_npi_group_sha256": str(provider_npi_group["sha256"]),
        "provider_npi_group_record_format": str(provider_npi_group["record_format"]),
        "provider_npi_group_byte_count": int(provider_npi_group["byte_count"]),
        "provider_npi_group_owner_count": int(provider_npi_group["owner_count"]),
        "provider_npi_group_member_count": int(provider_npi_group["member_count"]),
        "provider_npi_group_member_global_count": int(provider_npi_group["member_global_count"]),
    }


def _provider_npi_scope_binding_sha256(
    binding_by_field: Mapping[str, Any],
) -> str:
    """Hash the complete source-scope-to-reciprocal binding."""

    binding_digest_builder = hashlib.sha256()
    binding_digest_builder.update(_PTG2_PROVIDER_NPI_SCOPE_BINDING_DOMAIN)
    format_bytes = _PTG2_PROVIDER_NPI_SCOPE_FORMAT.encode("ascii")
    binding_digest_builder.update(len(format_bytes).to_bytes(4, "big"))
    binding_digest_builder.update(format_bytes)
    binding_digest_builder.update(bytes.fromhex(str(binding_by_field["sha256"])))
    binding_digest_builder.update(int(binding_by_field["byte_count"]).to_bytes(8, "big"))
    binding_digest_builder.update(int(binding_by_field["row_count"]).to_bytes(8, "big"))
    binding_digest_builder.update(bytes.fromhex(str(binding_by_field["provider_npi_group_sha256"])))
    reciprocal_format = str(binding_by_field["provider_npi_group_record_format"]).encode("ascii")
    binding_digest_builder.update(len(reciprocal_format).to_bytes(4, "big"))
    binding_digest_builder.update(reciprocal_format)
    binding_digest_builder.update(int(binding_by_field["provider_npi_group_byte_count"]).to_bytes(8, "big"))
    binding_digest_builder.update(int(binding_by_field["provider_npi_group_owner_count"]).to_bytes(8, "big"))
    binding_digest_builder.update(int(binding_by_field["provider_npi_group_member_count"]).to_bytes(8, "big"))
    binding_digest_builder.update(int(binding_by_field["provider_npi_group_member_global_count"]).to_bytes(8, "big"))
    return binding_digest_builder.hexdigest()


def _bind_npi_scope_to_source_shard(
    sidecars: list[dict[str, Any]],
    *,
    source_shard_id: str,
) -> None:
    """Seal exact source provenance onto one temporary V4 scope artifact."""

    scope_rows = [sidecar for sidecar in sidecars if sidecar.get("name") == "provider_npi_scope"]
    reciprocal_rows = [sidecar for sidecar in sidecars if sidecar.get("name") == "provider_npi_group"]
    if not scope_rows:
        return
    if len(scope_rows) != 1 or len(reciprocal_rows) != 1:
        raise RuntimeError("PTG V4 provider NPI scope shard binding is incomplete")
    scope = scope_rows[0]
    reciprocal = reciprocal_rows[0]
    if any(
        scope.get(scope_name) != reciprocal.get(reciprocal_name)
        for scope_name, reciprocal_name in (
            ("provider_npi_group_sha256", "sha256"),
            ("provider_npi_group_record_format", "record_format"),
            ("provider_npi_group_byte_count", "byte_count"),
            ("provider_npi_group_owner_count", "owner_count"),
            ("provider_npi_group_member_count", "member_count"),
            (
                "provider_npi_group_member_global_count",
                "member_global_count",
            ),
        )
    ):
        raise RuntimeError("PTG V4 provider NPI scope reciprocal binding changed")
    digest = hashlib.sha256()
    digest.update(_PTG2_PROVIDER_NPI_SCOPE_SHARD_BINDING_DOMAIN)
    digest.update(bytes.fromhex(str(scope["binding_sha256"])))
    shard_bytes = source_shard_id.encode("utf-8")
    digest.update(len(shard_bytes).to_bytes(4, "big"))
    digest.update(shard_bytes)
    scope["shard_binding_contract"] = _PTG2_PROVIDER_NPI_SCOPE_SHARD_BINDING_CONTRACT
    scope["shard_binding_sha256"] = digest.hexdigest()


_PTG2_TAX_IDENTITY_MAGIC = b"PTG2TAX1"


_PTG2_TAX_IDENTITY_VERSION = 1


_PTG2_TAX_IDENTITY_RECORD_BYTES = 65


_PTG2_TAX_IDENTITY_POLICY_ID_RE = re.compile(r"ptg-tin-hmac-sha256-v1:[a-z0-9](?:[a-z0-9._-]{0,31})\Z")


_PTG2_TAX_IDENTITY_FRAME_FIELDS = frozenset(
    {
        "path",
        "bytes",
        "row_count",
        "provider_group_count",
        "matched_ein_count",
        "missing_count",
        "malformed_count",
        "unsupported_type_count",
        "format",
        "version",
        "record_bytes",
        "token_policy_id",
        "normalization_contract",
        "hmac_contract",
        "sha256",
        "final",
    }
)


def _validate_tax_identity_summary_frame(
    artifact_path: Path,
    scanner_artifact_by_field: Mapping[str, Any] | None,
) -> tuple[str, str, dict[str, int]]:
    if (
        not isinstance(scanner_artifact_by_field, Mapping)
        or set(scanner_artifact_by_field) != _PTG2_TAX_IDENTITY_FRAME_FIELDS
    ):
        raise RuntimeError("PTG V4 scanner omitted provider-group tax identity evidence")
    expected_path = artifact_path.resolve()
    reported_path = Path(str(scanner_artifact_by_field.get("path") or "")).resolve()
    policy_id = scanner_artifact_by_field.get("token_policy_id")
    digest = str(scanner_artifact_by_field.get("sha256") or "").lower()
    count_names = (
        "row_count",
        "provider_group_count",
        "matched_ein_count",
        "missing_count",
        "malformed_count",
        "unsupported_type_count",
    )
    raw_count_by_name = {name: scanner_artifact_by_field.get(name) for name in count_names}
    if (
        reported_path != expected_path
        or scanner_artifact_by_field.get("format") != "ptg2_provider_group_tax_identity_v1"
        or scanner_artifact_by_field.get("version") != _PTG2_TAX_IDENTITY_VERSION
        or scanner_artifact_by_field.get("record_bytes") != _PTG2_TAX_IDENTITY_RECORD_BYTES
        or scanner_artifact_by_field.get("normalization_contract") != "ein_ascii_digits_or_2_7_hyphen_v1"
        or scanner_artifact_by_field.get("hmac_contract") != "hmac_sha256_ptg_tin_v1"
        or scanner_artifact_by_field.get("final") is not True
        or not isinstance(policy_id, str)
        or len(policy_id.encode("ascii", errors="ignore")) != len(policy_id)
        or len(policy_id.encode("ascii")) > 55
        or _PTG2_TAX_IDENTITY_POLICY_ID_RE.fullmatch(policy_id) is None
        or len(digest) != 64
        or any(character not in "0123456789abcdef" for character in digest)
        or any(type(count_value) is not int or count_value < 0 for count_value in raw_count_by_name.values())
    ):
        raise RuntimeError("PTG V4 provider-group tax identity evidence is invalid")
    count_by_name: dict[str, int] = {
        name: int(value) for name, value in raw_count_by_name.items() if type(value) is int
    }
    return policy_id, digest, count_by_name


def _validate_tax_identity_artifact_content(
    artifact_path: Path,
    scanner_artifact_by_field: Mapping[str, Any],
    policy_id: str,
    digest: str,
    count_by_name: dict[str, int],
) -> int:
    row_count = count_by_name["row_count"]
    if (
        count_by_name["provider_group_count"] != row_count
        or sum(
            count_by_name[name]
            for name in (
                "matched_ein_count",
                "missing_count",
                "malformed_count",
                "unsupported_type_count",
            )
        )
        != row_count
    ):
        raise RuntimeError("PTG V4 provider-group tax identity counts are inconsistent")
    byte_count = artifact_path.stat().st_size
    policy_bytes = policy_id.encode("ascii")
    expected_bytes = 13 + len(policy_bytes) + row_count * _PTG2_TAX_IDENTITY_RECORD_BYTES
    if scanner_artifact_by_field.get("bytes") != byte_count or byte_count != expected_bytes:
        raise RuntimeError("PTG V4 provider-group tax identity artifact size changed")
    with artifact_path.open("rb") as artifact_file:
        header = artifact_file.read(13 + len(policy_bytes))
    if (
        len(header) != 13 + len(policy_bytes)
        or header[:8] != _PTG2_TAX_IDENTITY_MAGIC
        or int.from_bytes(header[8:10], "little") != _PTG2_TAX_IDENTITY_VERSION
        or int.from_bytes(header[10:12], "little") != _PTG2_TAX_IDENTITY_RECORD_BYTES
        or header[12] != len(policy_bytes)
        or header[13:] != policy_bytes
    ):
        raise RuntimeError("PTG V4 provider-group tax identity artifact header is invalid")
    actual_digest, actual_bytes = ptg_override("sha256_file", sha256_file)(artifact_path)
    if actual_digest != digest or actual_bytes != byte_count:
        raise RuntimeError("PTG V4 provider-group tax identity artifact digest changed")
    return byte_count


def _validated_provider_group_tax_identity_artifact(
    artifact_path: Path,
    scanner_artifact_by_field: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Authenticate the scanner's token-only tax-identity artifact summary."""

    policy_id, digest, count_by_name = ptg_override(
        "_validate_tax_identity_summary_frame", _validate_tax_identity_summary_frame
    )(
        artifact_path,
        scanner_artifact_by_field,
    )
    assert isinstance(scanner_artifact_by_field, Mapping)
    byte_count = ptg_override("_validate_tax_identity_artifact_content", _validate_tax_identity_artifact_content)(
        artifact_path,
        scanner_artifact_by_field,
        policy_id,
        digest,
        count_by_name,
    )
    return {
        "name": "provider_group_tax_identity",
        "path": str(artifact_path),
        "record_format": scanner_artifact_by_field["format"],
        "sha256": digest,
        "byte_count": byte_count,
        **{
            field_name: scanner_artifact_by_field[field_name]
            for field_name in _PTG2_TAX_IDENTITY_FRAME_FIELDS
            if field_name not in {"path", "bytes", "format", "sha256"}
        },
    }


def _ptg2_existing_manifest_copy_paths(input_paths: list[Path]) -> list[Path]:
    return [path for path in input_paths if path.exists() and path.stat().st_size > 0]


def _ptg2_provider_membership_sidecar_command(
    *,
    provider_group_npi_path: Path,
    provider_npi_group_path: Path,
    provider_npi_scope_copy_path: Path,
    input_paths: list[Path],
) -> list[str]:
    binary = ptg_override("_ptg2_rust_scanner_binary", _ptg2_rust_scanner_binary)()
    if binary is None:
        raise RuntimeError(
            "PTG2 provider membership sidecars require the Rust scanner binary; "
            "build it with `cargo build --release --manifest-path support/ptg2_scanner/Cargo.toml`"
        )
    return [
        str(binary),
        "--provider-membership-sidecars",
        str(provider_group_npi_path),
        str(provider_npi_group_path),
        str(provider_npi_scope_copy_path),
        *[str(path) for path in input_paths],
    ]


async def _build_ptg2_provider_membership_sidecars(
    *,
    provider_group_npi_path: Path,
    provider_npi_group_path: Path,
    provider_npi_scope_copy_path: Path,
    input_paths: list[Path],
) -> dict[str, Any]:
    existing_paths = ptg_override("_ptg2_existing_manifest_copy_paths", _ptg2_existing_manifest_copy_paths)(input_paths)
    command = ptg_override("_ptg2_provider_membership_sidecar_command", _ptg2_provider_membership_sidecar_command)(
        provider_group_npi_path=provider_group_npi_path,
        provider_npi_group_path=provider_npi_group_path,
        provider_npi_scope_copy_path=provider_npi_scope_copy_path,
        input_paths=existing_paths,
    )

    def _invoke_scanner() -> subprocess.CompletedProcess[bytes]:
        """Run the scanner without blocking the import event loop."""
        return ptg_override("subprocess", subprocess).run(command, check=True, capture_output=True)

    completed = await asyncio.to_thread(_invoke_scanner)
    try:
        header, rest = completed.stdout.split(b"\n", 1)
        record_kind, length_bytes = header.split(b"\t", 1)
        summary_json = rest[: int(length_bytes)]
        if record_kind != b"provider_membership_sidecars":
            raise ValueError(f"unexpected record kind: {record_kind!r}")
        return json.loads(summary_json)
    except Exception as exc:
        raise RuntimeError("PTG2 provider membership sidecar builder returned invalid output") from exc


def _manifest_sidecars_list(manifest_payload: dict[str, Any]) -> list[dict[str, Any]]:
    raw_sidecars = manifest_payload.get("sidecars") or {}
    if isinstance(raw_sidecars, dict):
        return [dict(sidecar) for sidecar in raw_sidecars.values() if isinstance(sidecar, dict)]
    if isinstance(raw_sidecars, list):
        return [dict(sidecar) for sidecar in raw_sidecars if isinstance(sidecar, dict)]
    return []


def _manifest_source_shard_id(
    file_summary: Mapping[str, Any],
    summary_payload: Mapping[str, Any],
    file_index: int,
) -> str:
    file_id = file_summary.get("file_id")
    if file_id is not None:
        return f"file:{file_id}"
    fallback_shard_id = (
        summary_payload.get("logical_sha256")
        or summary_payload.get("raw_sha256")
        or summary_payload.get("engine_source_identity_hash")
        or file_index
    )
    return f"manifest:{fallback_shard_id}"


@dataclass
class _ManifestArtifactCollection:
    sidecar_entries: list[dict[str, Any]] = field(default_factory=list)
    source_trace_hashes: set[str] = field(default_factory=set)
    fallback_trace_set_hashes: set[str] = field(default_factory=set)
    network_names: set[str] = field(default_factory=set)

    def add_manifest_identity(self, manifest_payload: Mapping[str, Any]) -> None:
        """Accumulate source traces and network names from one manifest."""

        source_trace_hash = str(manifest_payload.get("source_trace_hash") or "").strip()
        if source_trace_hash:
            self.source_trace_hashes.add(source_trace_hash)
        else:
            fallback_hash = str(manifest_payload.get("source_trace_set_hash") or "").strip()
            if fallback_hash:
                self.fallback_trace_set_hashes.add(fallback_hash)
        self.network_names.update(
            ptg_attr("_normalize_source_network_names")(manifest_payload.get("network_names") or [])
        )

    def finish(self) -> dict[str, Any]:
        """Return the canonical aggregate artifact identity."""

        artifacts_by_field: dict[str, Any] = {}
        if self.sidecar_entries:
            artifacts_by_field["sidecars"] = self.sidecar_entries
        if self.source_trace_hashes:
            artifacts_by_field["source_trace_set_hash"] = ptg_override(
                "build_source_trace_set", build_source_trace_set
            )(sorted(self.source_trace_hashes))["source_trace_set_hash"]
        elif len(self.fallback_trace_set_hashes) == 1:
            artifacts_by_field["source_trace_set_hash"] = next(iter(self.fallback_trace_set_hashes))
        if self.network_names:
            artifacts_by_field["network_names"] = sorted(
                self.network_names,
                key=str.casefold,
            )
        return artifacts_by_field


def _bound_manifest_sidecars(
    file_summary: Mapping[str, Any],
    summary_payload: Mapping[str, Any],
    manifest_payload: dict[str, Any],
    file_index: int,
) -> list[dict[str, Any]]:
    source_shard_id = ptg_override("_manifest_source_shard_id", _manifest_source_shard_id)(
        file_summary,
        summary_payload,
        file_index,
    )
    bound_sidecars = ptg_override("_manifest_sidecars_list", _manifest_sidecars_list)(manifest_payload)
    if not bound_sidecars:
        raw_path_map = manifest_payload.get("sidecar_paths")
        if not isinstance(raw_path_map, dict):
            return []
        path_by_name = {str(name): Path(str(raw_path)) if raw_path else None for name, raw_path in raw_path_map.items()}
        fallback_sidecars = ptg_override(
            "_collect_ptg2_manifest_sidecar_artifacts", _collect_ptg2_manifest_sidecar_artifacts
        )(
            path_by_name,
            membership_graph_metrics=manifest_payload.get("membership_graph"),
        )
        bound_sidecars = [dict(sidecar) for sidecar in fallback_sidecars.values()]
    for sidecar in bound_sidecars:
        sidecar["source_shard_id"] = source_shard_id
    ptg_override("_bind_npi_scope_to_source_shard", _bind_npi_scope_to_source_shard)(
        bound_sidecars,
        source_shard_id=source_shard_id,
    )
    return bound_sidecars


def _collect_manifest_artifacts(
    successful_files: list[dict[str, Any]],
) -> dict[str, Any]:
    """Aggregate manifest sidecars, trace identity, and network names by source shard."""

    collection = ptg_override("_ManifestArtifactCollection", _ManifestArtifactCollection)()
    for file_index, file_summary in enumerate(successful_files):
        summary_payload = file_summary.get("summary") if isinstance(file_summary, dict) else None
        if not isinstance(summary_payload, dict):
            continue
        manifest_payload = summary_payload.get("manifest")
        if not isinstance(summary_payload, Mapping) or not isinstance(manifest_payload, dict):
            continue
        collection.add_manifest_identity(manifest_payload)
        collection.sidecar_entries.extend(
            ptg_override("_bound_manifest_sidecars", _bound_manifest_sidecars)(
                file_summary,
                summary_payload,
                manifest_payload,
                file_index,
            )
        )
    return collection.finish()


def _bound_tax_identity_source_artifacts(
    file_results: Iterable[Mapping[str, Any]],
    source_assignments: Iterable[Any],
) -> tuple[dict[str, Any], ...]:
    """Bind one authenticated tax sidecar to each dense physical source."""

    binding_index = ptg_override("build_tax_source_bindings", build_tax_source_bindings)(source_assignments)
    sidecar_sources: list[tuple[dict[str, Any], object]] = []
    for file_index, file_summary in enumerate(file_results):
        summary_payload = file_summary.get("summary") if isinstance(file_summary, Mapping) else None
        manifest_payload = summary_payload.get("manifest") if isinstance(summary_payload, Mapping) else None
        if not isinstance(summary_payload, Mapping) or not isinstance(manifest_payload, dict):
            continue
        physical_identity = manifest_payload.get("physical_artifact_identity")
        tax_sidecars = tuple(
            sidecar
            for sidecar in ptg_override("_bound_manifest_sidecars", _bound_manifest_sidecars)(
                file_summary,
                summary_payload,
                manifest_payload,
                file_index,
            )
            if sidecar.get("name") == "provider_group_tax_identity"
        )
        if tax_sidecars and not isinstance(physical_identity, Mapping):
            raise RuntimeError("PTG V4 tax identity source binding is incomplete")
        sidecar_sources.extend((sidecar, physical_identity) for sidecar in tax_sidecars)
    return ptg_override("bind_tax_source_sidecars", bind_tax_source_sidecars)(
        sidecar_sources,
        binding_index=binding_index,
    )

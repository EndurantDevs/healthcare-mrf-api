# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compiler input manifest construction, authentication, and checkpoint persistence."""

from __future__ import annotations

import hashlib
import os
import struct
import uuid
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from process.ptg_pipeline.graph_v4.compat import compiler_override
from process.ptg_pipeline.graph_v4.models import (
    _ARTIFACT_FIELD_BY_NAME,
    _NPI_SCOPE_FIELD,
    _PG_COPY_HEADER,
    _REQUIRED_MEMBERSHIP_SHARD_FIELDS,
    _REQUIRED_SHARD_FIELDS,
    _TAX_IDENTITY_AUTHORITY_CONTRACT,
    _TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT,
    _TAX_IDENTITY_DICTIONARY_ENTRY_UPPER_BOUND_BYTES,
    _TAX_IDENTITY_FIELD,
    _TAX_IDENTITY_FORMAT,
    _TAX_IDENTITY_GROUP_ENTRY_UPPER_BOUND_BYTES,
    _TAX_IDENTITY_HMAC_CONTRACT,
    _TAX_IDENTITY_NORMALIZATION_CONTRACT,
    _TAX_IDENTITY_RECORD_BYTES,
    _TAX_IDENTITY_VERSION,
    _TAX_POLICY_DESCRIPTOR_HASH_DOMAIN,
    _TAX_POLICY_ID,
    _TAX_SOURCE_IDENTITY_COPY_UPPER_BOUND,
    _TAX_SOURCE_ORDINAL_FIXED_UPPER_BOUND_BYTES,
    _TAX_SOURCE_ORDINAL_HASH_DOMAIN,
    PTG2_V4_GRAPH_CHECKPOINT_FORMAT,
    PTG2_V4_GRAPH_ENCODING_OPTION_NAMES,
    PTG2_V4_GRAPH_SUMMARY_FORMAT,
    PTG2_V4_INFERRED_TAXONOMY_CATALOG_CONTRACT,
    PTG2_V4_INFERRED_TAXONOMY_INPUT_CONTRACT,
    PTG2_V4_INFERRED_TAXONOMY_VECTOR_FORMAT,
    PTG2_V4_NPI_SCOPE_ARTIFACT_FORMAT,
    PTG2_V4_NPI_SCOPE_BINDING_CONTRACT,
    PTG2_V4_NPI_SCOPE_BINDING_HASH_DOMAIN,
    PTG2_V4_NPI_SCOPE_FORMAT,
    PTG2_V4_NPI_SCOPE_RETENTION_CONTRACT,
    PTG2_V4_NPI_SCOPE_SHARD_BINDING_CONTRACT,
    PTG2_V4_NPI_SCOPE_SHARD_BINDING_HASH_DOMAIN,
    PTG2_V4_SHARED_FORMAT_VERSION,
    V4GraphCompilationResult,
    _canonical_json_bytes,
    _length_prefixed_digest_field,
    _length_prefixed_sha256,
    _regular_file_without_symlink,
    _sha256_file,
    _strict_nonnegative_int,
    _strict_sha256,
)


def _artifact_manifest(raw_entry: Mapping[str, Any]) -> tuple[dict[str, Any], int]:
    path_text = raw_entry.get("path")
    if not isinstance(path_text, str) or not path_text.strip():
        raise RuntimeError("V4 graph factor artifact lacks a path")
    path, path_metadata = _regular_file_without_symlink(
        path_text,
        label="graph factor artifact",
    )
    record_format = raw_entry.get("record_format")
    if not isinstance(record_format, str) or not record_format:
        raise RuntimeError("V4 graph factor artifact has invalid record_format")
    sha256 = _strict_sha256(raw_entry.get("sha256"), label="input sha256")
    byte_count = _strict_nonnegative_int(raw_entry.get("byte_count"), label="input byte_count")
    owner_count = _strict_nonnegative_int(raw_entry.get("owner_count"), label="input owner_count")
    member_count = _strict_nonnegative_int(raw_entry.get("member_count"), label="input member_count")
    if byte_count <= 0 or path_metadata.st_size != byte_count:
        raise RuntimeError(f"V4 graph factor byte count changed: {path}")
    metadata: dict[str, Any] = {
        "record_format": record_format,
        "sha256": sha256,
        "byte_count": byte_count,
        "owner_count": owner_count,
        "member_count": member_count,
    }
    member_global_count = raw_entry.get("member_global_count")
    if member_global_count is not None:
        metadata["member_global_count"] = _strict_nonnegative_int(
            member_global_count, label="input member_global_count"
        )
    for name in ("name", "source_shard_id", "shard_id"):
        metadata_value = raw_entry.get(name)
        if metadata_value is not None:
            if not isinstance(metadata_value, str):
                raise RuntimeError(f"V4 graph factor artifact has invalid {name}")
            metadata[name] = metadata_value
    return {"path": str(path), "metadata": metadata}, byte_count


def _npi_scope_binding_digest(metadata: Mapping[str, Any]) -> str:
    digest = hashlib.sha256()
    digest.update(PTG2_V4_NPI_SCOPE_BINDING_HASH_DOMAIN)
    _length_prefixed_digest_field(
        digest,
        str(metadata["record_format"]).encode("ascii"),
    )
    digest.update(bytes.fromhex(str(metadata["sha256"])))
    for field_name in ("byte_count", "row_count"):
        digest.update(int(metadata[field_name]).to_bytes(8, "big"))
    digest.update(bytes.fromhex(str(metadata["provider_npi_group_sha256"])))
    _length_prefixed_digest_field(
        digest,
        str(metadata["provider_npi_group_record_format"]).encode("ascii"),
    )
    for field_name in (
        "provider_npi_group_byte_count",
        "provider_npi_group_owner_count",
        "provider_npi_group_member_count",
        "provider_npi_group_member_global_count",
    ):
        digest.update(int(metadata[field_name]).to_bytes(8, "big"))
    return digest.hexdigest()


def _npi_scope_shard_binding_digest(
    binding_sha256: str,
    shard_id: str,
) -> str:
    digest = hashlib.sha256()
    digest.update(PTG2_V4_NPI_SCOPE_SHARD_BINDING_HASH_DOMAIN)
    digest.update(bytes.fromhex(binding_sha256))
    _length_prefixed_digest_field(digest, shard_id.encode("utf-8"))
    return digest.hexdigest()


def _npi_scope_metadata(
    raw_entry: Mapping[str, Any],
    *,
    shard_id: str,
) -> dict[str, Any]:
    integer_label_by_field = {
        "byte_count": "NPI scope byte_count",
        "row_count": "NPI scope row_count",
        "provider_npi_group_byte_count": "NPI scope reciprocal byte_count",
        "provider_npi_group_owner_count": "NPI scope reciprocal owner_count",
        "provider_npi_group_member_count": "NPI scope reciprocal member_count",
        "provider_npi_group_member_global_count": ("NPI scope reciprocal member_global_count"),
    }
    scope_by_field: dict[str, Any] = {
        field_name: _strict_nonnegative_int(
            raw_entry.get(field_name),
            label=field_label,
        )
        for field_name, field_label in integer_label_by_field.items()
    }
    scope_by_field.update(
        {
            "record_format": raw_entry.get("record_format"),
            "sha256": _strict_sha256(
                raw_entry.get("sha256"),
                label="NPI scope sha256",
            ),
            "provider_npi_group_sha256": _strict_sha256(
                raw_entry.get("provider_npi_group_sha256"),
                label="NPI scope reciprocal sha256",
            ),
            "provider_npi_group_record_format": raw_entry.get("provider_npi_group_record_format"),
            "binding_contract": raw_entry.get("binding_contract"),
            "binding_sha256": _strict_sha256(
                raw_entry.get("binding_sha256"),
                label="NPI scope binding sha256",
            ),
            "shard_binding_contract": raw_entry.get("shard_binding_contract"),
            "shard_binding_sha256": _strict_sha256(
                raw_entry.get("shard_binding_sha256"),
                label="NPI scope shard binding sha256",
            ),
            "retention_contract": raw_entry.get("retention_contract"),
            "name": "provider_npi_scope",
            "source_shard_id": shard_id,
        }
    )
    return scope_by_field


def _is_valid_npi_scope_binding(
    scope_by_field: Mapping[str, Any],
    reciprocal_by_field: Mapping[str, Any],
    *,
    path: Path,
    path_metadata: os.stat_result,
    shard_id: str,
) -> bool:
    expected_bytes = len(_PG_COPY_HEADER) + int(scope_by_field["row_count"]) * 14 + 2
    return (
        scope_by_field["record_format"] == PTG2_V4_NPI_SCOPE_ARTIFACT_FORMAT
        and scope_by_field["binding_contract"] == PTG2_V4_NPI_SCOPE_BINDING_CONTRACT
        and scope_by_field["shard_binding_contract"] == PTG2_V4_NPI_SCOPE_SHARD_BINDING_CONTRACT
        and scope_by_field["retention_contract"] == PTG2_V4_NPI_SCOPE_RETENTION_CONTRACT
        and scope_by_field["byte_count"] == expected_bytes
        and path_metadata.st_size == expected_bytes
        and _sha256_file(path) == scope_by_field["sha256"]
        and scope_by_field["row_count"] == reciprocal_by_field["owner_count"]
        and scope_by_field["provider_npi_group_sha256"] == reciprocal_by_field["sha256"]
        and scope_by_field["provider_npi_group_record_format"] == reciprocal_by_field["record_format"]
        and scope_by_field["provider_npi_group_byte_count"] == reciprocal_by_field["byte_count"]
        and scope_by_field["provider_npi_group_owner_count"] == reciprocal_by_field["owner_count"]
        and scope_by_field["provider_npi_group_member_count"] == reciprocal_by_field["member_count"]
        and scope_by_field["provider_npi_group_member_global_count"]
        == reciprocal_by_field.get("member_global_count", 0)
        and scope_by_field["binding_sha256"] == _npi_scope_binding_digest(scope_by_field)
        and scope_by_field["shard_binding_sha256"]
        == _npi_scope_shard_binding_digest(
            str(scope_by_field["binding_sha256"]),
            shard_id,
        )
    )


def _npi_scope_artifact_manifest(
    raw_entry: Mapping[str, Any],
    *,
    reciprocal: Mapping[str, Any],
    shard_id: str,
) -> dict[str, Any]:
    """Authenticate one scanner scope against its reciprocal owner index."""

    path_text = raw_entry.get("path")
    if not isinstance(path_text, str) or not path_text.strip():
        raise RuntimeError("V4 provider NPI scope artifact lacks a path")
    path, path_metadata = _regular_file_without_symlink(
        path_text,
        label="provider NPI scope artifact",
    )
    scope_by_field = _npi_scope_metadata(raw_entry, shard_id=shard_id)
    if not _is_valid_npi_scope_binding(
        scope_by_field,
        reciprocal["metadata"],
        path=path,
        path_metadata=path_metadata,
        shard_id=shard_id,
    ):
        raise RuntimeError("V4 provider NPI scope binding does not match its reciprocal graph")
    return {"path": str(path), "metadata": scope_by_field}


def _validated_tax_identity_artifact_counts(
    raw_entry: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate per-state scanner counts for one tax artifact."""

    count_by_name = {
        name: _strict_nonnegative_int(raw_entry.get(name), label=f"tax input {name}")
        for name in (
            "row_count",
            "provider_group_count",
            "matched_ein_count",
            "missing_count",
            "malformed_count",
            "unsupported_type_count",
        )
    }
    state_count = sum(
        count_by_name[name]
        for name in (
            "matched_ein_count",
            "missing_count",
            "malformed_count",
            "unsupported_type_count",
        )
    )
    if count_by_name["provider_group_count"] != count_by_name["row_count"] or state_count != count_by_name["row_count"]:
        raise RuntimeError("V4 provider tax identity counts are inconsistent")
    return count_by_name


def _validated_tax_identity_artifact_metadata(
    raw_entry: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate the authenticated metadata contract for one tax artifact."""

    record_format = raw_entry.get("record_format")
    token_policy_id = raw_entry.get("token_policy_id")
    if (
        record_format != _TAX_IDENTITY_FORMAT
        or raw_entry.get("version") != _TAX_IDENTITY_VERSION
        or raw_entry.get("record_bytes") != _TAX_IDENTITY_RECORD_BYTES
        or raw_entry.get("normalization_contract") != _TAX_IDENTITY_NORMALIZATION_CONTRACT
        or raw_entry.get("hmac_contract") != _TAX_IDENTITY_HMAC_CONTRACT
        or raw_entry.get("final") is not True
        or not isinstance(token_policy_id, str)
        or len(token_policy_id.encode("ascii", errors="ignore")) != len(token_policy_id)
        or len(token_policy_id.encode("ascii")) > 55
        or _TAX_POLICY_ID.fullmatch(token_policy_id) is None
    ):
        raise RuntimeError("V4 provider tax identity artifact metadata is invalid")
    digest = _strict_sha256(raw_entry.get("sha256"), label="tax input sha256")
    byte_count = _strict_nonnegative_int(raw_entry.get("byte_count"), label="tax input byte_count")
    count_by_name = _validated_tax_identity_artifact_counts(raw_entry)
    return {
        "record_format": record_format,
        "sha256": digest,
        "byte_count": byte_count,
        **count_by_name,
        "version": _TAX_IDENTITY_VERSION,
        "record_bytes": _TAX_IDENTITY_RECORD_BYTES,
        "token_policy_id": token_policy_id,
        "normalization_contract": _TAX_IDENTITY_NORMALIZATION_CONTRACT,
        "hmac_contract": _TAX_IDENTITY_HMAC_CONTRACT,
        "final": True,
        "name": "provider_group_tax_identity",
    }


def _validate_tax_identity_artifact_file(
    path: Path,
    *,
    metadata: Mapping[str, Any],
) -> None:
    """Authenticate fixed-record bytes against validated tax metadata."""

    policy_bytes = str(metadata["token_policy_id"]).encode("ascii")
    expected_bytes = 13 + len(policy_bytes) + (int(metadata["row_count"]) * _TAX_IDENTITY_RECORD_BYTES)
    if (
        metadata["byte_count"] != expected_bytes
        or path.stat().st_size != metadata["byte_count"]
        or _sha256_file(path) != metadata["sha256"]
    ):
        raise RuntimeError("V4 provider tax identity artifact authentication failed")
    with path.open("rb") as artifact_file:
        header = artifact_file.read(13 + len(policy_bytes))
    if (
        len(header) != 13 + len(policy_bytes)
        or header[:8] != b"PTG2TAX1"
        or int.from_bytes(header[8:10], "little") != _TAX_IDENTITY_VERSION
        or int.from_bytes(header[10:12], "little") != _TAX_IDENTITY_RECORD_BYTES
        or header[12] != len(policy_bytes)
        or header[13:] != policy_bytes
    ):
        raise RuntimeError("V4 provider tax identity artifact header is invalid")


def _tax_identity_artifact_manifest(
    raw_entry: Mapping[str, Any],
) -> tuple[dict[str, Any], int]:
    """Authenticate one fixed-record scanner tax-identity artifact."""

    path_text = raw_entry.get("path")
    if not isinstance(path_text, str) or not path_text.strip():
        raise RuntimeError("V4 provider tax identity artifact lacks a path")
    path, _path_metadata = _regular_file_without_symlink(
        path_text,
        label="provider tax identity artifact",
    )
    metadata = _validated_tax_identity_artifact_metadata(raw_entry)
    _validate_tax_identity_artifact_file(path, metadata=metadata)
    for name in ("source_shard_id", "shard_id"):
        metadata_value = raw_entry.get(name)
        if metadata_value is not None:
            if not isinstance(metadata_value, str):
                raise RuntimeError(f"V4 provider tax identity artifact has invalid {name}")
            metadata[name] = metadata_value
    return {"path": str(path), "metadata": metadata}, int(metadata["byte_count"])


def _tax_policy_descriptor_sha256(token_policy_id: str) -> str:
    return _length_prefixed_sha256(
        _TAX_POLICY_DESCRIPTOR_HASH_DOMAIN,
        (
            token_policy_id.encode("ascii"),
            _TAX_IDENTITY_NORMALIZATION_CONTRACT.encode("ascii"),
            _TAX_IDENTITY_HMAC_CONTRACT.encode("ascii"),
            _TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT.encode("ascii"),
            _TAX_IDENTITY_AUTHORITY_CONTRACT.encode("ascii"),
        ),
    )


def _tax_source_ordinal_digest(source_shard_ids: Iterable[str]) -> str:
    source_ids = tuple(source_shard_ids)
    hasher = hashlib.sha256()
    hasher.update(_TAX_SOURCE_ORDINAL_HASH_DOMAIN)
    hasher.update(struct.pack(">I", len(source_ids)))
    for ordinal, shard_id in enumerate(source_ids):
        encoded = shard_id.encode("utf-8")
        hasher.update(struct.pack(">I", len(encoded)))
        hasher.update(encoded)
        hasher.update(struct.pack(">I", ordinal))
    return hasher.hexdigest()


def _tax_manifest_expectation(manifest: Mapping[str, Any]) -> dict[str, Any]:
    source_shard_ids = tuple(str(shard["shard_id"]) for shard in manifest["shards"])
    if not source_shard_ids or tuple(sorted(source_shard_ids)) != source_shard_ids:
        raise RuntimeError("V4 tax identity shard order is not canonical")
    policies = {str(shard[_TAX_IDENTITY_FIELD]["metadata"]["token_policy_id"]) for shard in manifest["shards"]}
    if len(policies) != 1:
        raise RuntimeError("V4 provider tax identity token policy differs across shards")
    source_bitmap_bytes = (len(source_shard_ids) + 7) // 8
    group_occurrence_count = sum(
        int(shard[_TAX_IDENTITY_FIELD]["metadata"]["provider_group_count"]) for shard in manifest["shards"]
    )
    matched_ein_occurrence_count = sum(
        int(shard[_TAX_IDENTITY_FIELD]["metadata"]["matched_ein_count"]) for shard in manifest["shards"]
    )
    return {
        "token_policy_id": policies.pop(),
        "source_shard_ids": source_shard_ids,
        "merge_bitmap_upper_bound_bytes": (group_occurrence_count * source_bitmap_bytes),
        "source_ordinal_upper_bound_bytes": (
            len(source_shard_ids) * _TAX_SOURCE_ORDINAL_FIXED_UPPER_BOUND_BYTES
            + sum(
                len(shard_id.encode("utf-8")) * _TAX_SOURCE_IDENTITY_COPY_UPPER_BOUND for shard_id in source_shard_ids
            )
        ),
        "projection_upper_bound_bytes": (
            group_occurrence_count * (_TAX_IDENTITY_GROUP_ENTRY_UPPER_BOUND_BYTES + source_bitmap_bytes)
            + matched_ein_occurrence_count * _TAX_IDENTITY_DICTIONARY_ENTRY_UPPER_BOUND_BYTES
        ),
    }


def _build_v4_graph_manifest_shards(
    graph_artifact_entries: Iterable[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], int]:
    """Authenticate complete factor and source-scope bundles."""

    artifact_by_shard: dict[str, dict[str, Mapping[str, Any]]] = {}
    for raw_entry in graph_artifact_entries:
        if not isinstance(raw_entry, Mapping):
            continue
        artifact_name = str(raw_entry.get("name") or raw_entry.get("kind") or "").strip()
        field_name = _ARTIFACT_FIELD_BY_NAME.get(artifact_name)
        if field_name is None:
            continue
        shard_id = str(raw_entry.get("source_shard_id") or raw_entry.get("shard_id") or "").strip()
        if not shard_id:
            raise RuntimeError(f"V4 graph factor {artifact_name!r} lacks a shard ID")
        shard = artifact_by_shard.setdefault(shard_id, {})
        if field_name in shard:
            raise RuntimeError(f"V4 graph shard {shard_id!r} repeats factor {artifact_name!r}")
        shard[field_name] = raw_entry
    if not artifact_by_shard:
        raise RuntimeError("V4 graph compilation has no factor artifacts")

    manifest_shards: list[dict[str, Any]] = []
    input_byte_count = 0
    for shard_id, fields in sorted(artifact_by_shard.items()):
        missing = sorted(_REQUIRED_SHARD_FIELDS - fields.keys())
        if missing:
            raise RuntimeError(f"V4 graph shard {shard_id!r} is incomplete: missing {', '.join(missing)}")
        shard_manifest_by_field: dict[str, Any] = {"shard_id": shard_id}
        for field_name in sorted(_REQUIRED_SHARD_FIELDS - {_NPI_SCOPE_FIELD}):
            artifact, artifact_bytes = (
                _tax_identity_artifact_manifest(fields[field_name])
                if field_name == _TAX_IDENTITY_FIELD
                else _artifact_manifest(fields[field_name])
            )
            shard_manifest_by_field[field_name] = artifact
            input_byte_count += artifact_bytes
        shard_manifest_by_field[_NPI_SCOPE_FIELD] = _npi_scope_artifact_manifest(
            fields[_NPI_SCOPE_FIELD],
            reciprocal=shard_manifest_by_field["provider_npi_group"],
            shard_id=shard_id,
        )
        manifest_shards.append(shard_manifest_by_field)

    _tax_manifest_expectation({"shards": manifest_shards})
    return manifest_shards, input_byte_count


def _validated_npi_scope_input(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Authenticate the complete NPI-scope prepass result."""

    expected_fields = {
        "format",
        "row_count",
        "source_owner_count",
        "input_byte_count",
        "input_sha256",
        "output_byte_count",
        "output_sha256",
        "output_path",
    }
    if set(raw) != expected_fields:
        raise RuntimeError("V4 NPI scope prepass fields changed")
    path, path_metadata = _regular_file_without_symlink(
        str(raw.get("output_path") or ""),
        label="NPI scope prepass output",
    )
    scope_by_field = {
        "format": raw.get("format"),
        "row_count": _strict_nonnegative_int(raw.get("row_count"), label="NPI scope row_count"),
        "source_owner_count": _strict_nonnegative_int(
            raw.get("source_owner_count"), label="NPI scope source_owner_count"
        ),
        "input_byte_count": _strict_nonnegative_int(raw.get("input_byte_count"), label="NPI scope input_byte_count"),
        "input_sha256": _strict_sha256(raw.get("input_sha256"), label="NPI scope input sha256"),
        "output_byte_count": _strict_nonnegative_int(raw.get("output_byte_count"), label="NPI scope output_byte_count"),
        "output_sha256": _strict_sha256(raw.get("output_sha256"), label="NPI scope output sha256"),
        "output_path": str(path),
    }
    if (
        scope_by_field["format"] != PTG2_V4_NPI_SCOPE_FORMAT
        or path_metadata.st_size != scope_by_field["output_byte_count"]
        or scope_by_field["output_byte_count"] != len(_PG_COPY_HEADER) + scope_by_field["row_count"] * 22 + 2
        or _sha256_file(path) != scope_by_field["output_sha256"]
    ):
        raise RuntimeError("V4 NPI scope prepass output changed")
    return scope_by_field


def _validated_taxonomy_member_artifact(
    raw: Any,
) -> tuple[Path, int, str]:
    """Authenticate the prepared taxonomy member vector."""

    if not isinstance(raw, Mapping) or set(raw) != {
        "path",
        "byte_count",
        "sha256",
    }:
        raise RuntimeError("V4 inferred-taxonomy member artifact is invalid")
    member_path, member_metadata = _regular_file_without_symlink(
        str(raw.get("path") or ""),
        label="inferred-taxonomy member artifact",
    )
    member_bytes = _strict_nonnegative_int(raw.get("byte_count"), label="taxonomy member byte_count")
    member_sha256 = _strict_sha256(raw.get("sha256"), label="taxonomy member sha256")
    if member_metadata.st_size != member_bytes or member_bytes % 4 or _sha256_file(member_path) != member_sha256:
        raise RuntimeError("V4 inferred-taxonomy member artifact changed")
    return member_path, member_bytes, member_sha256


def _normalize_taxonomy_rule_slice(
    raw: Any,
    *,
    expected_offset: int,
    previous_digest: str,
) -> dict[str, Any]:
    """Normalize one strictly ordered taxonomy rule slice."""

    expected_fields = {
        "rule_digest",
        "catalog_digest",
        "member_count",
        "member_offset_bytes",
        "member_byte_count",
    }
    if not isinstance(raw, Mapping) or set(raw) != expected_fields:
        raise RuntimeError("V4 inferred-taxonomy rule input changed")
    rule_digest = _strict_sha256(raw.get("rule_digest"), label="taxonomy rule digest")
    rule_by_field = {
        "rule_digest": rule_digest,
        "catalog_digest": _strict_sha256(
            raw.get("catalog_digest"),
            label="taxonomy catalog digest",
        ),
        "member_count": _strict_nonnegative_int(
            raw.get("member_count"),
            label="taxonomy member_count",
        ),
        "member_offset_bytes": _strict_nonnegative_int(
            raw.get("member_offset_bytes"),
            label="taxonomy member_offset_bytes",
        ),
        "member_byte_count": _strict_nonnegative_int(
            raw.get("member_byte_count"),
            label="taxonomy member_byte_count",
        ),
    }
    if (
        rule_digest <= previous_digest
        or rule_by_field["member_offset_bytes"] != expected_offset
        or rule_by_field["member_byte_count"] != rule_by_field["member_count"] * 4
    ):
        raise RuntimeError("V4 inferred-taxonomy rules are not strict")
    return rule_by_field


def _authenticate_taxonomy_rule_bundle(
    raw: Any,
) -> tuple[list[dict[str, Any]], int]:
    """Authenticate all rule slices and their contiguous member span."""

    if not isinstance(raw, list) or not raw:
        raise RuntimeError("V4 inferred-taxonomy rules are incomplete")
    rules: list[dict[str, Any]] = []
    expected_offset = 0
    previous_digest = ""
    for rule_raw in raw:
        rule_by_field = _normalize_taxonomy_rule_slice(
            rule_raw,
            expected_offset=expected_offset,
            previous_digest=previous_digest,
        )
        expected_offset += rule_by_field["member_byte_count"]
        previous_digest = rule_by_field["rule_digest"]
        rules.append(rule_by_field)
    return rules, expected_offset


def _validated_inferred_taxonomy_input(
    raw: Mapping[str, Any],
    *,
    npi_scope_sha256: str,
) -> dict[str, Any]:
    """Authenticate the complete inferred-taxonomy compiler input."""

    expected_fields = {
        "contract",
        "catalog_contract",
        "vector_format",
        "npi_scope_sha256",
        "rule_set_digest",
        "members",
        "rules",
    }
    if set(raw) != expected_fields:
        raise RuntimeError("V4 inferred-taxonomy input fields changed")
    member_path, member_bytes, member_sha256 = _validated_taxonomy_member_artifact(raw.get("members"))
    rules, expected_offset = _authenticate_taxonomy_rule_bundle(raw.get("rules"))
    if (
        raw.get("contract") != PTG2_V4_INFERRED_TAXONOMY_INPUT_CONTRACT
        or raw.get("catalog_contract") != PTG2_V4_INFERRED_TAXONOMY_CATALOG_CONTRACT
        or raw.get("vector_format") != PTG2_V4_INFERRED_TAXONOMY_VECTOR_FORMAT
        or raw.get("npi_scope_sha256") != npi_scope_sha256
        or expected_offset != member_bytes
    ):
        raise RuntimeError("V4 inferred-taxonomy input contract changed")
    return {
        "contract": raw["contract"],
        "catalog_contract": raw["catalog_contract"],
        "vector_format": raw["vector_format"],
        "npi_scope_sha256": _strict_sha256(raw["npi_scope_sha256"], label="taxonomy scope sha256"),
        "rule_set_digest": _strict_sha256(raw.get("rule_set_digest"), label="taxonomy rule-set digest"),
        "members": {
            "path": str(member_path),
            "byte_count": member_bytes,
            "sha256": member_sha256,
        },
        "rules": rules,
    }


def build_v4_graph_compiler_manifest(
    *,
    graph_artifact_entries: Iterable[Mapping[str, Any]],
    provider_set_key_map_path: str | Path,
    npi_scope: Mapping[str, Any],
    inferred_taxonomy: Mapping[str, Any],
    output_directory: str | Path,
    options: Mapping[str, int] | None = None,
) -> tuple[dict[str, Any], int]:
    """Build a deterministic complete-shard manifest from scanner artifacts."""

    manifest_shards, input_byte_count = _build_v4_graph_manifest_shards(graph_artifact_entries)
    provider_map, provider_map_metadata = _regular_file_without_symlink(
        provider_set_key_map_path,
        label="authoritative provider-set map",
    )
    if provider_map_metadata.st_size <= 0:
        raise RuntimeError("V4 graph compilation requires an authoritative provider-set map")
    output = Path(output_directory).resolve()
    normalized_options_by_name: dict[str, int] = {}
    for name, option_value in sorted((options or {}).items()):
        if name not in set(PTG2_V4_GRAPH_ENCODING_OPTION_NAMES) | {
            "max_estimated_model_bytes",
            "max_factor_edges",
        }:
            raise RuntimeError(f"V4 graph compiler has unknown option {name!r}")
        normalized_options_by_name[name] = _strict_nonnegative_int(option_value, label=f"option {name}")
    normalized_scope = _validated_npi_scope_input(npi_scope)
    normalized_taxonomy = _validated_inferred_taxonomy_input(
        inferred_taxonomy,
        npi_scope_sha256=str(normalized_scope["output_sha256"]),
    )
    return (
        {
            "shards": manifest_shards,
            "provider_set_key_map_path": str(provider_map),
            "npi_scope": normalized_scope,
            "inferred_taxonomy": normalized_taxonomy,
            "output_directory": str(output),
            "options": normalized_options_by_name,
        },
        input_byte_count,
    )


def _manifest_factor_counts(manifest: Mapping[str, Any]) -> tuple[int, int]:
    edges = 0
    owners = 0
    for shard in manifest["shards"]:
        for field_name in sorted(_REQUIRED_MEMBERSHIP_SHARD_FIELDS):
            metadata = shard[field_name]["metadata"]
            edges += int(metadata["member_count"])
            owners += int(metadata["owner_count"])
        tax_metadata = shard[_TAX_IDENTITY_FIELD]["metadata"]
        edges += int(tax_metadata["row_count"])
        owners += int(tax_metadata["provider_group_count"])
    return edges, owners


def _checkpoint_binding(*, manifest_bytes: bytes, provider_set_key_map_path: Path) -> tuple[str, str]:
    provider_map_sha256 = _sha256_file(provider_set_key_map_path)
    hasher = hashlib.sha256()
    hasher.update(b"PTG2V4CHECKPOINT\x01")
    hasher.update(PTG2_V4_GRAPH_SUMMARY_FORMAT.encode("ascii"))
    hasher.update(b"\0")
    hasher.update(manifest_bytes)
    hasher.update(b"\0")
    hasher.update(bytes.fromhex(provider_map_sha256))
    return hasher.hexdigest(), provider_map_sha256


def _checkpoint_payload(
    *,
    compilation: V4GraphCompilationResult,
    binding_sha256: str,
    provider_map_sha256: str,
    options: Mapping[str, int],
    input_contracts: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "format": PTG2_V4_GRAPH_CHECKPOINT_FORMAT,
        "complete": True,
        "compiler_contract": PTG2_V4_GRAPH_SUMMARY_FORMAT,
        "shared_format_version": PTG2_V4_SHARED_FORMAT_VERSION,
        "binding_sha256": binding_sha256,
        "provider_set_key_map_sha256": provider_map_sha256,
        "options": dict(sorted(options.items())),
        "npi_scope": input_contracts["npi_scope"],
        "inferred_taxonomy": input_contracts["inferred_taxonomy"],
        "summary_sha256": _sha256_file(compilation.summary_path),
        "selected_layout": compilation.selected_layout,
        "block_count": compilation.block_count,
        "selected_encoded_bytes": compilation.selected_encoded_bytes,
        "tax_identity": compilation.summary["tax_identity"],
        "output_artifacts": [
            {
                "name": artifact.name,
                "byte_count": artifact.byte_count,
                "sha256": artifact.sha256,
                "row_count": artifact.row_count,
            }
            for artifact in compilation.output_artifacts
        ],
    }


def _write_checkpoint(path: Path, payload: Mapping[str, Any]) -> None:
    os_module = compiler_override("os", os)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    with temporary.open("xb") as target:
        target.write(_canonical_json_bytes(payload))
        target.write(b"\n")
        target.flush()
        os_module.fsync(target.fileno())
    os_module.replace(temporary, path)
    directory_fd = os_module.open(path.parent, os_module.O_RDONLY)
    try:
        os_module.fsync(directory_fd)
    finally:
        os_module.close(directory_fd)


def _validate_checkpoint(
    checkpoint: Any,
    *,
    validated_result: V4GraphCompilationResult,
    binding_sha256: str,
    provider_map_sha256: str,
    options: Mapping[str, int],
    input_contracts: Mapping[str, Any],
) -> None:
    if not isinstance(checkpoint, dict):
        raise RuntimeError("V4 graph checkpoint is not an object")
    expected_by_name = {
        "format": PTG2_V4_GRAPH_CHECKPOINT_FORMAT,
        "complete": True,
        "compiler_contract": PTG2_V4_GRAPH_SUMMARY_FORMAT,
        "shared_format_version": PTG2_V4_SHARED_FORMAT_VERSION,
        "binding_sha256": binding_sha256,
        "provider_set_key_map_sha256": provider_map_sha256,
        "selected_layout": validated_result.selected_layout,
        "block_count": validated_result.block_count,
        "selected_encoded_bytes": validated_result.selected_encoded_bytes,
    }
    for name, expected in expected_by_name.items():
        if checkpoint.get(name) != expected:
            raise RuntimeError(f"V4 graph checkpoint changed {name}")
    if checkpoint.get("options") != dict(sorted(options.items())):
        raise RuntimeError("V4 graph checkpoint changed compiler options")
    for field_name in ("npi_scope", "inferred_taxonomy"):
        if checkpoint.get(field_name) != input_contracts[field_name]:
            raise RuntimeError(f"V4 graph checkpoint changed {field_name} input")
    if checkpoint.get("summary_sha256") != _sha256_file(validated_result.summary_path):
        raise RuntimeError("V4 graph checkpoint changed summary bytes")
    if checkpoint.get("tax_identity") != validated_result.summary.get("tax_identity"):
        raise RuntimeError("V4 graph checkpoint changed tax identity binding")
    expected_artifacts = [
        {
            "name": artifact.name,
            "byte_count": artifact.byte_count,
            "sha256": artifact.sha256,
            "row_count": artifact.row_count,
        }
        for artifact in validated_result.output_artifacts
    ]
    if checkpoint.get("output_artifacts") != expected_artifacts:
        raise RuntimeError("V4 graph checkpoint changed output artifacts")

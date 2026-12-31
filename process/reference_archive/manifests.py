# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Manifest and validation-receipt parsing and cryptographic digest verification."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

from process.cms_doctors_immutable import doctors_manifest_spec
from process.reference_family_dictionary import reference_family_receive_spec
from process.reference_family_mrf_receipts import _manifest_auxiliary
from process.reference_family_result_generation import validate_reference_family_serving_generation
from process.reference_family_source_capture_contract import _validate_source_capture_contract

from .catalog_utils import (
    _canonical_json,
    _dependency_packages,
    _schema_digest,
    _schema_name,
    _source_metadata,
)
from .compat import archive_override
from .models import (
    CAPTURED_TIGER_CONTRACT,
    CAPTURED_TIGER_SNAPSHOT_CONTRACT,
    CONTRACT,
    MRF_CONTRACT,
    NUCC_CONTRACT,
    TERMINAL_CAPTURE_IMPORTERS,
    TYPED_MRF_CONTRACT,
    VALIDATION_CONTRACT,
    ReferenceFamilyArchiveError,
    ReferenceFamilyManifest,
    ReferenceFamilySpec,
    ReferenceFamilyValidationReceipt,
    ReferenceTableReceipt,
    reference_family_spec,
)


def _manifest_table_receipts(raw_tables: object, spec: ReferenceFamilySpec) -> tuple[ReferenceTableReceipt, ...]:
    if not isinstance(raw_tables, list) or len(raw_tables) != len(spec.model_types):
        raise ReferenceFamilyArchiveError("reference family manifest table set is invalid")
    receipts = []
    for raw_table, model_type in zip(raw_tables, spec.model_types, strict=True):
        if not isinstance(raw_table, Mapping) or set(raw_table) != {
            "model_name",
            "table_name",
            "schema_sha256",
            "row_count",
        }:
            raise ReferenceFamilyArchiveError("reference family table receipt is invalid")
        if (
            raw_table["model_name"] != model_type.__name__
            or raw_table["table_name"] != model_type.__tablename__
            or not re.fullmatch(r"[0-9a-f]{64}", str(raw_table["schema_sha256"]))
            or type(raw_table["row_count"]) is not int
            or raw_table["row_count"] < 0
        ):
            raise ReferenceFamilyArchiveError("reference family table receipt is invalid")
        receipts.append(ReferenceTableReceipt(**dict(raw_table)))
    return tuple(receipts)


def _manifest_family_spec(manifest_value: Mapping[str, Any]) -> ReferenceFamilySpec:
    """Recognize only the exact historical CMS payload, without changing stage ownership."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    spec = (
        spec_fn(manifest_value["importer_id"], canonical=True)
        if manifest_value["contract"] == TYPED_MRF_CONTRACT
        else spec_fn(manifest_value["importer_id"])
    )
    return doctors_manifest_spec(spec, manifest_value)


def _validate_manifest_authority(manifest_value: Mapping[str, Any], authority: object) -> None:
    """Reject unsupported publication authority before deriving trusted model membership."""
    if manifest_value["contract"] not in (CONTRACT, TYPED_MRF_CONTRACT) or authority not in {
        "manual-only",
        "tracked-generation",
        "captured-epoch",
    }:
        raise ReferenceFamilyArchiveError("reference family manifest authority is invalid")
    if authority == "captured-epoch" and manifest_value.get("source_capture_contract") not in {
        CAPTURED_TIGER_CONTRACT,
        CAPTURED_TIGER_SNAPSHOT_CONTRACT,
    }:
        raise ReferenceFamilyArchiveError("captured epoch contract is required")


def _validate_manifest_fields(manifest_value: Mapping[str, Any], authority: object) -> str:
    expected_fields = {
        "contract",
        "importer_id",
        "publication_authority",
        "tables",
        "source_metadata",
        "source_metadata_sha256",
        "schema_sha256",
    }
    if manifest_value.get("importer_id") == "mrf":
        expected_fields.add("auxiliary")
    if authority == "tracked-generation":
        expected_fields.add("source_serving_generation")
    if "source_capture_contract" in manifest_value:
        expected_fields.add("source_capture_contract")
        _validate_source_capture_contract(manifest_value)
    if set(manifest_value) - {"dependencies"} != expected_fields:
        raise ReferenceFamilyArchiveError("reference family manifest is invalid")
    _validate_manifest_authority(manifest_value, authority)
    assert isinstance(authority, str)
    return authority


def validate_reference_family_manifest(manifest_value: object) -> ReferenceFamilyManifest:
    """Validate the portable closed-family receipt without granting authority."""
    if isinstance(manifest_value, ReferenceFamilyManifest):
        manifest_value = manifest_value.as_dict()
    if not isinstance(manifest_value, Mapping):
        raise ReferenceFamilyArchiveError("reference family manifest is invalid")
    authority = _validate_manifest_fields(manifest_value, manifest_value.get("publication_authority"))
    spec = archive_override("_manifest_family_spec", _manifest_family_spec)(manifest_value)
    if spec.importer_id in TERMINAL_CAPTURE_IMPORTERS and authority != "manual-only":
        raise ReferenceFamilyArchiveError("terminal reference captures have no producer generation")
    if spec.importer_id == "label" and authority != "tracked-generation":
        raise ReferenceFamilyArchiveError("label source generation is required")
    metadata, metadata_sha256 = archive_override("_source_metadata", _source_metadata)(
        manifest_value["source_metadata"]
    )
    receipts = archive_override("_manifest_table_receipts", _manifest_table_receipts)(manifest_value["tables"], spec)
    auxiliary = archive_override("_manifest_auxiliary", _manifest_auxiliary)(manifest_value, spec, receipts)
    schema_sha256 = archive_override("_schema_digest", _schema_digest)(receipts)
    if manifest_value["source_metadata_sha256"] != metadata_sha256 or manifest_value["schema_sha256"] != schema_sha256:
        raise ReferenceFamilyArchiveError("reference family manifest digest differs")
    dependencies = archive_override("_dependency_packages", _dependency_packages)(
        spec.importer_id, manifest_value.get("dependencies", {})
    )
    try:
        source_serving_generation = (
            None
            if authority != "tracked-generation"
            else archive_override(
                "validate_reference_family_serving_generation", validate_reference_family_serving_generation
            )(manifest_value["source_serving_generation"])
        )
    except (KeyError, ValueError) as error:
        raise ReferenceFamilyArchiveError("reference family source generation is invalid") from error
    return ReferenceFamilyManifest(
        spec.importer_id,
        tuple(receipts),
        metadata,
        metadata_sha256,
        schema_sha256,
        dependencies,
        auxiliary,
        authority,
        source_serving_generation,
        manifest_value.get("source_capture_contract"),
    )


def _validation_digest(payload: Mapping[str, Any]) -> str:
    return hashlib.sha256(b"reference-family-validation/v1\0" + _canonical_json(dict(payload))).hexdigest()


def _validation_tables(value: Mapping[str, Any], spec: ReferenceFamilySpec) -> tuple[ReferenceTableReceipt, ...]:
    raw_tables = value["tables"]
    if not isinstance(raw_tables, list) or len(raw_tables) != len(spec.model_types):
        raise ReferenceFamilyArchiveError("reference family validation tables are invalid")
    table_receipts: list[ReferenceTableReceipt] = []
    for raw_table, model_type in zip(raw_tables, spec.model_types, strict=True):
        if not isinstance(raw_table, Mapping) or set(raw_table) != {
            "model_name",
            "table_name",
            "schema_sha256",
            "row_count",
        }:
            raise ReferenceFamilyArchiveError("reference family validation tables are invalid")
        if (
            raw_table["model_name"] != model_type.__name__
            or raw_table["table_name"] != model_type.__tablename__
            or re.fullmatch(r"[0-9a-f]{64}", str(raw_table["schema_sha256"])) is None
            or type(raw_table["row_count"]) is not int
            or raw_table["row_count"] < 0
        ):
            raise ReferenceFamilyArchiveError("reference family validation tables are invalid")
        table_receipts.append(ReferenceTableReceipt(**dict(raw_table)))
    return tuple(table_receipts)


def _validation_receipt_spec(receipt_value: Mapping[str, Any]) -> ReferenceFamilySpec:
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    spec = spec_fn(receipt_value["importer_id"], canonical=receipt_value["profile_contract"] == TYPED_MRF_CONTRACT)
    if spec.importer_id == "drug-claims":
        spec = archive_override("reference_family_receive_spec", reference_family_receive_spec)(spec.importer_id)
    if (
        receipt_value["contract"] != VALIDATION_CONTRACT
        or receipt_value["profile_contract"]
        not in (
            (CONTRACT, MRF_CONTRACT, TYPED_MRF_CONTRACT)
            if spec.importer_id == "mrf"
            else (NUCC_CONTRACT if spec.importer_id == "nucc" else CONTRACT,)
        )
        or any(
            re.fullmatch(r"[0-9a-f]{64}", str(receipt_value[key])) is None
            for key in ("package_id", "manifest_sha256", "validation_sha256")
        )
    ):
        raise ReferenceFamilyArchiveError("reference family validation receipt is invalid")
    return spec


def _validation_receipt_names(
    receipt_value: Mapping[str, Any],
    spec: ReferenceFamilySpec,
    schema: str,
    is_legacy: bool,
) -> tuple[str, ...]:
    try:
        if is_legacy:
            names = tuple(entry[0] for entry in receipt_value["relation_oids"])
        else:
            entries = receipt_value["relations"]
            if not isinstance(entries, list) or any(
                not isinstance(entry, Mapping)
                or set(entry) != {"schema_name", "relation_name"}
                or entry["schema_name"] != schema
                for entry in entries
            ):
                raise ValueError
            names = tuple(entry["relation_name"] for entry in entries)
        if names != tuple(sorted(spec.table_names)):
            raise ValueError
    except IndexError, KeyError, TypeError, ValueError:
        raise ReferenceFamilyArchiveError("reference family validation inventory is invalid") from None
    return names


def validate_reference_family_validation_receipt(receipt_value: object) -> ReferenceFamilyValidationReceipt:
    """Check full semantic scope; historical physical tokens remain opaque editions."""
    if isinstance(receipt_value, ReferenceFamilyValidationReceipt):
        receipt_value = receipt_value.as_dict()
    common_fields = {
        "contract",
        "importer_id",
        "package_id",
        "profile_contract",
        "stage_schema",
        "manifest_sha256",
        "tables",
        "validation_sha256",
    }
    if not isinstance(receipt_value, Mapping):
        raise ReferenceFamilyArchiveError("reference family validation receipt is invalid")
    is_legacy = set(receipt_value) == common_fields | {"stage_schema_oid", "relation_oids", "sealed_owner_oid"}
    if not is_legacy and set(receipt_value) != common_fields | {"relations"}:
        raise ReferenceFamilyArchiveError("reference family validation receipt is invalid")
    spec = archive_override("_validation_receipt_spec", _validation_receipt_spec)(receipt_value)
    schema = _schema_name(receipt_value["stage_schema"])
    names = archive_override("_validation_receipt_names", _validation_receipt_names)(
        receipt_value, spec, schema, is_legacy
    )
    tables = archive_override("_validation_tables", _validation_tables)(receipt_value, spec)
    if not is_legacy and receipt_value["validation_sha256"] != archive_override(
        "_validation_digest", _validation_digest
    )({key: field_value for key, field_value in receipt_value.items() if key != "validation_sha256"}):
        raise ReferenceFamilyArchiveError("reference family validation digest differs")
    return ReferenceFamilyValidationReceipt(
        spec.importer_id,
        receipt_value["package_id"],
        receipt_value["profile_contract"],
        schema,
        tuple((schema, name) for name in names),
        receipt_value["manifest_sha256"],
        tables,
        receipt_value["validation_sha256"],
        json.loads(json.dumps(dict(receipt_value))) if is_legacy else None,
    )

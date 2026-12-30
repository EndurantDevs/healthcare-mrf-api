# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Historical retained-UHC summary input and publication identity contracts."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_UHC_OUTCOME_COUNT_FIELDS,
    SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_FIELDS,
    SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_KEY,
)
from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID
from process.uhc_provider_quarantine_contract import (
    UhcProviderQuarantineError,
    provider_quarantine_catalog_limit,
    provider_quarantine_rejected_totals,
)

UHC_SEMANTIC_CONTRACT_ID = "healthporta.uhc.semantic-facts.v3"
UHC_SEMANTIC_CONTRACT_VERSION = 3
UHC_RETAINED_SUMMARY_INPUT_CONTRACT_ID = "healthporta.uhc.retained-summary-input.v1"
UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY = "uhc_retained_summary_input_v1"
UHC_RETAINED_PUBLICATION_CONTRACT_ID = "healthporta.uhc.retained-publication.v1"
UHC_RETAINED_PUBLICATION_METADATA_KEY = "uhc_retained_publication_v1"
UHC_RETAINED_SOURCE_ID = UHC_PROVIDER_FILE_SOURCE_ID
UHC_RETAINED_CANONICAL_CONTRACT_ID = "healthporta.uhc.provider-directory-canonical.v2"

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class UhcRetainedDatasetError(RuntimeError):
    """Fail closed when retained UHC publication evidence is incomplete."""


def _stable_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _json_digest(value: Any) -> str:
    return hashlib.sha256(_stable_json(value).encode()).hexdigest()


def _require_sha256(value: Any, field: str) -> str:
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise UhcRetainedDatasetError(f"retained UHC {field} is not a SHA-256")
    return value


def _positive_int(value: Any, field: str, *, allow_zero: bool = False) -> int:
    minimum = 0 if allow_zero else 1
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise UhcRetainedDatasetError(f"retained UHC {field} is invalid")
    return value


def _mapping(value: Any, field: str) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError as error:
            raise UhcRetainedDatasetError(f"retained UHC {field} is invalid") from error
    if not isinstance(value, Mapping):
        raise UhcRetainedDatasetError(f"retained UHC {field} is invalid")
    return dict(value)


def _summary_input_hash(summary_input: Mapping[str, Any]) -> str:
    return _json_digest({key: value for key, value in summary_input.items() if key != "input_sha256"})


def _validate_summary_contract(summary_input_by_field: dict[str, Any]) -> None:
    expected_fields = {
        "contract_id",
        "complete",
        "source_id",
        "catalog_set_sha256",
        "semantic_contract_id",
        "semantic_contract_version",
        "canonical_contract_id",
        "semantic_build_ids",
        "semantic_set_sha256",
        "input_set_sha256",
        "layout_set_sha256",
        "encoder_digest",
        "quarantine_proof_sha256",
        "count_by_field",
        "count_by_category",
        "input_sha256",
    }
    if set(summary_input_by_field) != expected_fields:
        raise UhcRetainedDatasetError("retained UHC summary input shape is invalid")
    expected_identity_by_field = {
        "contract_id": UHC_RETAINED_SUMMARY_INPUT_CONTRACT_ID,
        "complete": True,
        "source_id": UHC_RETAINED_SOURCE_ID,
        "semantic_contract_id": UHC_SEMANTIC_CONTRACT_ID,
        "semantic_contract_version": UHC_SEMANTIC_CONTRACT_VERSION,
        "canonical_contract_id": UHC_RETAINED_CANONICAL_CONTRACT_ID,
    }
    if any(
        summary_input_by_field[field_name] != expected_value
        for field_name, expected_value in expected_identity_by_field.items()
    ):
        raise UhcRetainedDatasetError("retained UHC summary input contract is invalid")
    for field_name in (
        "catalog_set_sha256",
        "semantic_set_sha256",
        "input_set_sha256",
        "layout_set_sha256",
        "encoder_digest",
        "input_sha256",
        "quarantine_proof_sha256",
    ):
        _require_sha256(summary_input_by_field[field_name], field_name)


def _validate_summary_build_ids(summary_input_by_field: dict[str, Any]) -> None:
    build_ids = summary_input_by_field["semantic_build_ids"]
    if (
        not isinstance(build_ids, list)
        or not build_ids
        or build_ids != sorted(set(build_ids))
        or any(_SHA256_RE.fullmatch(build_id) is None for build_id in build_ids)
    ):
        raise UhcRetainedDatasetError("retained UHC summary semantic build set is invalid")


def _validated_summary_count_maps(
    summary_input_by_field: Mapping[str, Any],
) -> tuple[Mapping[str, Any], Mapping[str, Mapping[str, Any]]]:
    count_by_field = _mapping(summary_input_by_field["count_by_field"], "count_by_field")
    if set(count_by_field) != set(SOURCE_SUMMARY_UHC_OUTCOME_COUNT_FIELDS):
        raise UhcRetainedDatasetError("retained UHC summary count fields are incomplete")
    for field_name, count in count_by_field.items():
        _positive_int(count, field_name, allow_zero=True)
    count_by_category = _mapping(
        summary_input_by_field["count_by_category"],
        "count_by_category",
    )
    expected_categories = {
        "conflict_counts",
        "rejected_counts",
        "intentional_drop_counts",
        "unknown_field_counts",
    }
    if set(count_by_category) != expected_categories or any(
        not isinstance(category_map, Mapping) for category_map in count_by_category.values()
    ):
        raise UhcRetainedDatasetError("retained UHC summary count categories are invalid")
    return count_by_field, count_by_category


def _is_summary_rejected_count_map_valid(
    count_by_field: Mapping[str, Any],
    rejected_count_by_field: Mapping[str, Any],
) -> bool:
    invalid_npi_count = count_by_field["invalid_npi_count"]
    try:
        rejected_totals = provider_quarantine_rejected_totals(
            rejected_count_by_field,
            invalid_npi_count,
        )
    except UhcProviderQuarantineError:
        return False
    return (
        rejected_totals["individual_records"] <= count_by_field["raw_individual_records"]
        and rejected_totals["facility_records"] <= count_by_field["raw_facility_records"]
        and rejected_totals["address_rows"] <= count_by_field["raw_address_rows"]
        and rejected_totals["provider_plan_rows"] <= count_by_field["raw_provider_plan_rows"]
        and invalid_npi_count <= provider_quarantine_catalog_limit(count_by_field["provider_file_count"])
    )


def _is_summary_drop_count_map_valid(
    intentional_drop_count_by_field: Mapping[str, Any],
) -> bool:
    return not intentional_drop_count_by_field or (
        set(intentional_drop_count_by_field) == set(SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_FIELDS)
        and _positive_int(
            intentional_drop_count_by_field.get(SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_KEY),
            SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_KEY,
        )
        > 0
        and all(
            _positive_int(
                intentional_drop_count_by_field.get(drop_key),
                drop_key,
                allow_zero=True,
            )
            >= 0
            for drop_key in SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_FIELDS
        )
    )


def _validate_summary_counts(summary_input_by_field: dict[str, Any]) -> None:
    """Reject unbalanced or unaccounted UHC summary counters."""
    count_by_field, count_by_category = _validated_summary_count_maps(summary_input_by_field)
    rejected_count_by_field = count_by_category["rejected_counts"]
    intentional_drop_count_by_field = count_by_category["intentional_drop_counts"]
    if (
        not _is_summary_rejected_count_map_valid(count_by_field, rejected_count_by_field)
        or not _is_summary_drop_count_map_valid(intentional_drop_count_by_field)
        or count_by_category["unknown_field_counts"]
    ):
        raise UhcRetainedDatasetError("retained UHC summary contains unaccounted semantics")


def validate_uhc_summary_input(raw_value: Any) -> dict[str, Any]:
    """Validate the durable pre-validation input used to build source_summary_v1."""

    summary_input_by_field = _mapping(raw_value, "summary input")
    _validate_summary_contract(summary_input_by_field)
    _validate_summary_build_ids(summary_input_by_field)
    _validate_summary_counts(summary_input_by_field)
    if summary_input_by_field["input_sha256"] != _summary_input_hash(summary_input_by_field):
        raise UhcRetainedDatasetError("retained UHC summary input hash is invalid")
    return dict(summary_input_by_field)


def publication_identity(
    summary_input: Mapping[str, Any],
    *,
    dataset_id: str,
    acquisition_root_run_id: str,
) -> dict[str, Any]:
    """Return the exact retained lineage marker persisted on the candidate."""

    validated = validate_uhc_summary_input(summary_input)
    return {
        "contract_id": UHC_RETAINED_PUBLICATION_CONTRACT_ID,
        "complete": True,
        "source_id": UHC_RETAINED_SOURCE_ID,
        "dataset_id": dataset_id,
        "acquisition_root_run_id": acquisition_root_run_id,
        "catalog_set_sha256": validated["catalog_set_sha256"],
        "semantic_contract_id": validated["semantic_contract_id"],
        "semantic_contract_version": validated["semantic_contract_version"],
        "semantic_set_sha256": validated["semantic_set_sha256"],
        "canonical_contract_id": validated["canonical_contract_id"],
        "summary_input_sha256": validated["input_sha256"],
    }


__all__ = [
    "UHC_RETAINED_CANONICAL_CONTRACT_ID",
    "UHC_RETAINED_PUBLICATION_CONTRACT_ID",
    "UHC_RETAINED_PUBLICATION_METADATA_KEY",
    "UHC_RETAINED_SOURCE_ID",
    "UHC_RETAINED_SUMMARY_INPUT_CONTRACT_ID",
    "UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY",
    "UHC_SEMANTIC_CONTRACT_ID",
    "UHC_SEMANTIC_CONTRACT_VERSION",
    "UhcRetainedDatasetError",
    "publication_identity",
    "validate_uhc_summary_input",
]

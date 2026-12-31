# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory canonical and endpoint-dataset resource row materialization helpers."""

from __future__ import annotations

import datetime
import re
from typing import Any

from db.models import ProviderDirectoryOrganization, ProviderDirectoryPractitioner
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_uhc_scan as uhc_scan
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import _validated_semantic_projection_as_of
from process.provider_directory_fhir_subset_completion import canonical_payload_sha256 as subset_payload_sha256
from process.provider_directory_organization_hash import (
    canonical_organization_payload,
    merge_organization_semantic_payloads,
)
from process.provider_directory_resource_hash import (
    DEFAULT_RESOURCE_HASH_CONTRACT,
    RESOURCE_HASH_CONTRACTS,
    SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    canonical_practitioner_payload,
    is_semantic_resource_hash_contract,
    merge_practitioner_semantic_payloads,
    resource_content_hash_payload,
    resource_payload_sha256_for_contract,
)
from process.provider_directory_role_merge import merge_semantic_resource_payloads

__all__ = (
    "_canonical_compatibility_resource_row",
    "_canonical_resource_payload",
    "_canonical_resource_rows",
    "_dataset_payloads_by_resource_id",
    "_endpoint_dataset_resource_rows",
    "_merge_resource_payload_for_contract",
    "_resource_payload_for_contract",
    "_retained_dataset_resource_record",
    "_validated_acquired_resource_sha256",
    "materialize_provider_directory_dataset_fhir_resource",
)


def _canonical_resource_payload(row: dict[str, Any]) -> dict[str, Any]:
    return {
        key: value
        if key == "resource_id"
        else monolith_override("compact_v2", compact_v2).strip_payload_value_nuls(value)
        for key, value in row.items()
        if key not in {"source_id", "last_seen_run_id", "observed_at", "updated_at", "_acquired_resource_sha256"}
    }


def _resource_payload_for_contract(
    model: type,
    resource_row_by_field: dict[str, Any],
    resource_hash_contract: str,
) -> dict[str, Any]:
    payload_by_field = monolith_override("_canonical_resource_payload", _canonical_resource_payload)(
        resource_row_by_field
    )
    if model is monolith_override("ProviderDirectoryPractitioner", ProviderDirectoryPractitioner) and monolith_override(
        "is_semantic_resource_hash_contract", is_semantic_resource_hash_contract
    )(resource_hash_contract):
        return monolith_override("canonical_practitioner_payload", canonical_practitioner_payload)(payload_by_field)
    if model is monolith_override(
        "ProviderDirectoryOrganization", ProviderDirectoryOrganization
    ) and resource_hash_contract == monolith_override(
        "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
    ):
        return monolith_override("canonical_organization_payload", canonical_organization_payload)(payload_by_field)
    return payload_by_field


def _merge_resource_payload_for_contract(
    model: type,
    first_payload: dict[str, Any],
    second_payload: dict[str, Any],
    resource_hash_contract: str,
) -> dict[str, Any]:
    if monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ):
        resource_type = monolith_attr("RESOURCE_TYPES_BY_MODEL").get(model)
        if resource_type is not None:
            first_payload = monolith_override("uhc_scan", uhc_scan).align_replayed_resource_id_tag(
                monolith_module(), resource_type, first_payload, second_payload
            )
        if model is monolith_override("ProviderDirectoryPractitioner", ProviderDirectoryPractitioner):
            return monolith_override("merge_practitioner_semantic_payloads", merge_practitioner_semantic_payloads)(
                first_payload, second_payload
            )
        if model is monolith_override(
            "ProviderDirectoryOrganization", ProviderDirectoryOrganization
        ) and resource_hash_contract == monolith_override(
            "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
        ):
            return monolith_override("merge_organization_semantic_payloads", merge_organization_semantic_payloads)(
                first_payload, second_payload
            )
        return monolith_override("merge_semantic_resource_payloads", merge_semantic_resource_payloads)(
            first_payload, second_payload
        )
    return second_payload


def _canonical_compatibility_resource_row(
    api_base: str,
    resource_type: str,
    resource_id: str,
    payload_by_field: dict[str, Any],
    observation_by_field: dict[str, Any],
    run_id: str | None,
    store_payload: bool,
    resource_hash_contract: str,
) -> dict[str, Any]:
    """Build one compatibility row from its selected observation."""

    observed_at = observation_by_field.get("observed_at") or monolith_attr("_now")()
    return {
        "canonical_api_base": api_base,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "resource_url": payload_by_field.get("resource_url"),
        "fhir_meta": payload_by_field.get("fhir_meta"),
        "fhir_self_url": payload_by_field.get("fhir_self_url"),
        "fhir_fetch_url": payload_by_field.get("fhir_fetch_url"),
        "fhir_fetch_mode": payload_by_field.get("fhir_fetch_mode"),
        "payload_hash": monolith_override("resource_payload_sha256_for_contract", resource_payload_sha256_for_contract)(
            payload_by_field,
            resource_hash_contract,
            resource_type=resource_type,
        ),
        "payload_json": payload_by_field if store_payload else None,
        "first_seen_run_id": run_id,
        "last_seen_run_id": run_id,
        "observed_at": observed_at,
        "updated_at": observation_by_field.get("updated_at") or observed_at,
    }


def _canonical_resource_rows(
    model,
    resource_rows: list[dict[str, Any]],
    *,
    canonical_api_base: str | None,
    run_id: str | None,
    store_payload: bool = True,
    resource_hash_contract: str = DEFAULT_RESOURCE_HASH_CONTRACT,
) -> list[dict[str, Any]]:
    """Build deterministic compatibility rows under one hash contract."""

    resource_type = monolith_attr("RESOURCE_TYPES_BY_MODEL").get(model)
    api_base = monolith_attr("_canonical_base")(canonical_api_base)
    if not resource_type or not api_base:
        return []
    payload_by_resource_id: dict[str, dict[str, Any]] = {}
    observation_by_resource_id: dict[str, dict[str, Any]] = {}
    for resource_row_by_field in resource_rows:
        resource_id = monolith_attr("_clean_text")(resource_row_by_field.get("resource_id"))
        if not resource_id:
            continue
        incoming_payload = monolith_override("_resource_payload_for_contract", _resource_payload_for_contract)(
            model,
            resource_row_by_field,
            resource_hash_contract,
        )
        existing_payload = payload_by_resource_id.get(resource_id)
        payload_by_resource_id[resource_id] = (
            monolith_override("_merge_resource_payload_for_contract", _merge_resource_payload_for_contract)(
                model,
                existing_payload,
                incoming_payload,
                resource_hash_contract,
            )
            if existing_payload is not None
            else incoming_payload
        )
        observation_by_resource_id[resource_id] = resource_row_by_field
    resource_rows_by_id: dict[str, dict[str, Any]] = {}
    for resource_id, payload_by_field in payload_by_resource_id.items():
        resource_rows_by_id[resource_id] = monolith_override(
            "_canonical_compatibility_resource_row", _canonical_compatibility_resource_row
        )(
            api_base,
            resource_type,
            resource_id,
            payload_by_field,
            observation_by_resource_id[resource_id],
            run_id,
            store_payload,
            resource_hash_contract,
        )
    return list(resource_rows_by_id.values())


def _validated_acquired_resource_sha256(
    resource_row_by_field: dict[str, Any],
    resource_hash_contract: str,
) -> str | None:
    """Validate one optional raw-resource commitment."""

    acquired_resource_sha256 = resource_row_by_field.get("_acquired_resource_sha256")
    if acquired_resource_sha256 is not None and (
        type(acquired_resource_sha256) is not str
        or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", acquired_resource_sha256) is None
    ):
        raise ValueError("provider_directory_subset_acquired_content_invalid")
    if acquired_resource_sha256 is not None and monolith_override(
        "is_semantic_resource_hash_contract", is_semantic_resource_hash_contract
    )(resource_hash_contract):
        raise ValueError("provider_directory_subset_resource_hash_contract_invalid")
    return acquired_resource_sha256


def _dataset_payloads_by_resource_id(
    model: type,
    resource_rows: list[dict[str, Any]],
    resource_hash_contract: str,
) -> tuple[dict[str, dict[str, Any]], dict[str, str | None]]:
    """Merge repeated identities and bind their raw-resource commitments."""

    payload_by_resource_id: dict[str, dict[str, Any]] = {}
    acquired_hash_by_resource_id: dict[str, str | None] = {}
    for resource_row_by_field in resource_rows:
        resource_id = monolith_attr("_clean_text")(resource_row_by_field.get("resource_id"))
        if not resource_id:
            continue
        acquired_sha256 = monolith_override("_validated_acquired_resource_sha256", _validated_acquired_resource_sha256)(
            resource_row_by_field,
            resource_hash_contract,
        )
        incoming_payload = monolith_override("_resource_payload_for_contract", _resource_payload_for_contract)(
            model,
            resource_row_by_field,
            resource_hash_contract,
        )
        existing_payload = payload_by_resource_id.get(resource_id)
        payload_by_resource_id[resource_id] = (
            monolith_override("_merge_resource_payload_for_contract", _merge_resource_payload_for_contract)(
                model,
                existing_payload,
                incoming_payload,
                resource_hash_contract,
            )
            if existing_payload is not None
            else incoming_payload
        )
        if resource_id in acquired_hash_by_resource_id:
            if acquired_hash_by_resource_id[resource_id] != acquired_sha256:
                raise ValueError("provider_directory_subset_acquired_content_conflict")
        else:
            acquired_hash_by_resource_id[resource_id] = acquired_sha256
    return payload_by_resource_id, acquired_hash_by_resource_id


def _retained_dataset_resource_record(
    dataset_id: str,
    resource_type: str,
    resource_id: str,
    payload_by_field: dict[str, Any],
    acquired_resource_sha256: str | None,
    resource_hash_contract: str,
) -> dict[str, Any]:
    """Build one retained row under its exact persisted hash contract."""

    payload_hash = (
        monolith_override("subset_payload_sha256", subset_payload_sha256)(
            monolith_override("resource_content_hash_payload", resource_content_hash_payload)(payload_by_field)
        )
        if acquired_resource_sha256 is not None
        else monolith_override("resource_payload_sha256_for_contract", resource_payload_sha256_for_contract)(
            payload_by_field,
            resource_hash_contract,
            resource_type=resource_type,
        )
    )
    return {
        "dataset_id": dataset_id,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": payload_hash,
        "payload_json": payload_by_field,
        "acquired_resource_sha256": acquired_resource_sha256,
    }


def _endpoint_dataset_resource_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    *,
    dataset_id: str | None,
    resource_hash_contract: str,
) -> list[dict[str, Any]]:
    """Build deduplicated retained rows with exact contract hashes."""

    resource_type = monolith_attr("RESOURCE_TYPES_BY_MODEL").get(model)
    if not dataset_id or not resource_type:
        return []
    if resource_hash_contract not in monolith_override("RESOURCE_HASH_CONTRACTS", RESOURCE_HASH_CONTRACTS):
        raise ValueError("provider_directory_resource_hash_contract_invalid")
    payload_by_resource_id, acquired_hash_by_resource_id = monolith_override(
        "_dataset_payloads_by_resource_id", _dataset_payloads_by_resource_id
    )(model, resource_rows, resource_hash_contract)
    resource_by_id: dict[str, dict[str, Any]] = {}
    for resource_id, payload_by_field in payload_by_resource_id.items():
        resource_by_id[resource_id] = monolith_override(
            "_retained_dataset_resource_record", _retained_dataset_resource_record
        )(
            dataset_id,
            resource_type,
            resource_id,
            payload_by_field,
            acquired_hash_by_resource_id[resource_id],
            resource_hash_contract,
        )
    return [resource_by_id[resource_id] for resource_id in sorted(resource_by_id)]


def materialize_provider_directory_dataset_fhir_resource(
    *,
    source_id: str,
    dataset_id: str,
    resource: dict[str, Any],
    run_id: str,
    semantic_projection_as_of: str,
    resource_hash_contract: str = SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT,
) -> dict[str, Any]:
    """Normalize one raw FHIR witness into one source-neutral dataset row."""

    projection_date = monolith_override("datetime", datetime).date.fromisoformat(
        monolith_override("_validated_semantic_projection_as_of", _validated_semantic_projection_as_of)(
            semantic_projection_as_of
        )
    )
    parsed = monolith_attr("parse_fhir_resource")(
        source_id,
        resource,
        acquisition=monolith_attr("FHIRAcquisitionContext")(
            semantic_projection_as_of=projection_date,
        ),
        run_id=run_id,
    )
    if parsed is None:
        raise ValueError("provider_directory_dataset_fhir_resource_unsupported")
    model, parsed_row = parsed
    retained_rows = monolith_override("_endpoint_dataset_resource_rows", _endpoint_dataset_resource_rows)(
        model,
        [parsed_row],
        dataset_id=dataset_id,
        resource_hash_contract=resource_hash_contract,
    )
    if len(retained_rows) != 1:
        raise ValueError("provider_directory_dataset_fhir_resource_invalid")
    return retained_rows[0]

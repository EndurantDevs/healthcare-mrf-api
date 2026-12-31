# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory FHIR evidence normalization, fetching, and endpoint provenance attachment."""

from __future__ import annotations

import contextlib
import json
import urllib.parse
from collections.abc import Mapping, Sequence
from typing import Any

from api.npi import npi_endpoint
from api.npi_address_score_helpers import _merge_unique_list_values


def _directory_source_ids(record_ids: Any) -> list[str]:
    if not record_ids:
        return []
    candidates = record_ids if isinstance(record_ids, (list, tuple, set)) else [record_ids]
    source_ids: list[str] = []
    seen_source_ids: set[str] = set()
    for raw_record in candidates:
        record_text = str(raw_record or "").strip()
        parts = record_text.split(":")
        if len(parts) < 3 or parts[0] != "provider_directory_fhir":
            continue
        source_id = parts[2].strip()
        if not source_id or source_id in seen_source_ids:
            continue
        seen_source_ids.add(source_id)
        source_ids.append(source_id)
    return source_ids


def _provider_directory_record_ids_from_address(address: Mapping[str, Any]) -> list[Any]:
    return _merge_unique_list_values(
        address.get("source_record_ids"),
        address.get("phone_source_record_ids"),
    )


def _provider_directory_source_ids_from_addresses(addresses: Sequence[Any]) -> list[str]:
    source_ids: list[str] = []
    seen_source_ids: set[str] = set()
    ep = npi_endpoint()
    for address in addresses or []:
        if not isinstance(address, Mapping):
            continue
        for source_id in ep._directory_source_ids(ep._provider_directory_record_ids_from_address(address)):
            if source_id in seen_source_ids:
                continue
            seen_source_ids.add(source_id)
            source_ids.append(source_id)
    return source_ids


def _directory_role_keys_from_records(record_ids: Any) -> list[tuple[str, str]]:
    candidates = record_ids if isinstance(record_ids, (list, tuple, set)) else [record_ids]
    role_key_list: list[tuple[str, str]] = []
    seen_set: set[tuple[str, str]] = set()
    for raw_record_id in candidates:
        parts = str(raw_record_id or "").split(":")
        if len(parts) < 5 or parts[:2] != ["provider_directory_fhir", "practitioner_role"]:
            continue
        role_key = (parts[2].strip(), parts[3].strip())
        if not all(role_key) or role_key in seen_set:
            continue
        seen_set.add(role_key)
        role_key_list.append(role_key)
    return role_key_list


def _provider_directory_role_keys_from_addresses(
    addresses: Sequence[Any],
) -> list[tuple[str, str]]:
    ep = npi_endpoint()
    max_keys = ep.MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_KEYS
    role_key_list: list[tuple[str, str]] = []
    seen_set: set[tuple[str, str]] = set()
    for address in addresses or []:
        if not isinstance(address, Mapping):
            continue
        for role_key in ep._directory_role_keys_from_records(ep._provider_directory_record_ids_from_address(address)):
            if role_key in seen_set:
                continue
            seen_set.add(role_key)
            role_key_list.append(role_key)
            if len(role_key_list) >= max_keys:
                return role_key_list
    return role_key_list


def _directory_affiliation_keys_from_records(record_ids: Any) -> list[tuple[str, str]]:
    candidates = record_ids if isinstance(record_ids, (list, tuple, set)) else [record_ids]
    affiliation_key_list: list[tuple[str, str]] = []
    seen_set: set[tuple[str, str]] = set()
    for raw_record_id in candidates:
        parts = str(raw_record_id or "").split(":")
        if len(parts) < 5 or parts[:2] != [
            "provider_directory_fhir",
            "organization_affiliation",
        ]:
            continue
        affiliation_key = (parts[2].strip(), parts[3].strip())
        if not all(affiliation_key) or affiliation_key in seen_set:
            continue
        seen_set.add(affiliation_key)
        affiliation_key_list.append(affiliation_key)
    return affiliation_key_list


def _provider_directory_affiliation_keys_from_addresses(
    addresses: Sequence[Any],
) -> list[tuple[str, str]]:
    ep = npi_endpoint()
    max_keys = ep.MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_KEYS
    affiliation_key_list: list[tuple[str, str]] = []
    seen_set: set[tuple[str, str]] = set()
    for address in addresses or []:
        if not isinstance(address, Mapping):
            continue
        for affiliation_key in ep._directory_affiliation_keys_from_records(
            ep._provider_directory_record_ids_from_address(address)
        ):
            if affiliation_key in seen_set:
                continue
            seen_set.add(affiliation_key)
            affiliation_key_list.append(affiliation_key)
            if len(affiliation_key_list) >= max_keys:
                return affiliation_key_list
    return affiliation_key_list


def _provider_directory_plan_metadata(mapping: Mapping[str, Any]) -> dict[str, Any] | None:
    has_plan_metadata = mapping.get("plan_returned") is not None or mapping.get("catalog_complete") is not None
    if not has_plan_metadata:
        return None
    return {
        "returned": int(mapping["plan_returned"] or 0),
        "total": int(mapping["plan_total"]) if mapping.get("plan_total") is not None else None,
        "truncated": bool(mapping["plan_truncated"]) if mapping.get("plan_truncated") is not None else None,
        "catalog_complete": bool(mapping["catalog_complete"]),
    }


def _provider_directory_evidence_payload(
    mapping: Mapping[str, Any],
    field_name: str,
) -> Mapping[str, Any]:
    raw_field = mapping.get(field_name)
    if isinstance(raw_field, str):
        with contextlib.suppress(ValueError):
            raw_field = json.loads(raw_field)
    return raw_field if isinstance(raw_field, Mapping) else {}


def _provider_directory_evidence_field(
    mapping: Mapping[str, Any],
    prefix: str,
    payload_map: Mapping[str, Any],
    field_name: str,
) -> Any:
    if field_name in payload_map:
        return payload_map[field_name]
    return mapping.get(f"{prefix}_{field_name}" if prefix else field_name)


def _provider_directory_period(
    mapping: Mapping[str, Any],
    prefix: str,
    payload_map: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    resolved_payload = payload_map or {}
    period_map = {}
    for key in ("start", "end"):
        bound_value = _provider_directory_evidence_field(
            mapping,
            prefix,
            resolved_payload,
            f"period_{key}",
        )
        if bound_value is not None:
            period_map[key] = bound_value
    return period_map or None


def _bounded_provider_directory_fhir_text(raw_text: Any) -> str | None:
    if raw_text is None:
        return None
    max_length = npi_endpoint().MAX_PROVIDER_DIRECTORY_FHIR_PROVENANCE_TEXT_LENGTH
    return str(raw_text)[:max_length]


def _provider_directory_fhir_url_identity(raw_url: Any) -> str | None:
    text_value = _bounded_provider_directory_fhir_text(raw_url)
    if not text_value:
        return None
    try:
        parsed = urllib.parse.urlsplit(text_value)
        port = parsed.port
    except ValueError:
        return None
    if not parsed.scheme or not parsed.hostname:
        return urllib.parse.urlunsplit((parsed.scheme, "", parsed.path, "", ""))
    hostname = parsed.hostname.lower()
    if ":" in hostname and not hostname.startswith("["):
        hostname = f"[{hostname}]"
    netloc = f"{hostname}:{port}" if port is not None else hostname
    return urllib.parse.urlunsplit((parsed.scheme.lower(), netloc, parsed.path, "", ""))


def _bounded_provider_directory_fhir_codings(raw_codings: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_codings, list):
        return []
    max_values = npi_endpoint().MAX_PROVIDER_DIRECTORY_FHIR_PROVENANCE_VALUES
    codings: list[dict[str, Any]] = []
    for raw_coding in raw_codings[:max_values]:
        if not isinstance(raw_coding, Mapping):
            continue
        coding_map: dict[str, Any] = {}
        for key in ("system", "version", "code", "display"):
            text_value = _bounded_provider_directory_fhir_text(raw_coding.get(key))
            if text_value is not None:
                coding_map[key] = text_value
        if isinstance(raw_coding.get("userSelected"), bool):
            coding_map["user_selected"] = raw_coding["userSelected"]
        if coding_map:
            codings.append(coding_map)
    return codings


def _bounded_provider_directory_fhir_strings(raw_strings: Any) -> list[str]:
    if not isinstance(raw_strings, list):
        return []
    max_values = npi_endpoint().MAX_PROVIDER_DIRECTORY_FHIR_PROVENANCE_VALUES
    return [
        bounded_value
        for raw_entry in raw_strings[:max_values]
        if (bounded_value := _bounded_provider_directory_fhir_text(raw_entry))
    ]


def _provider_directory_fhir_meta(raw_meta: Any) -> dict[str, Any] | None:
    if isinstance(raw_meta, str):
        with contextlib.suppress(ValueError):
            raw_meta = json.loads(raw_meta)
    if not isinstance(raw_meta, Mapping):
        return None
    meta_map: dict[str, Any] = {}
    for key, normalized_key in (
        ("versionId", "version_id"),
        ("lastUpdated", "last_updated"),
    ):
        text_value = _bounded_provider_directory_fhir_text(raw_meta.get(key))
        if text_value is not None:
            meta_map[normalized_key] = text_value
    meta_source = _provider_directory_fhir_url_identity(raw_meta.get("source"))
    if meta_source is not None:
        meta_map["source"] = meta_source
    profiles = _bounded_provider_directory_fhir_strings(raw_meta.get("profile"))
    if profiles:
        meta_map["profiles"] = profiles
    for key, normalized_key in (("security", "security"), ("tag", "tags")):
        codings = _bounded_provider_directory_fhir_codings(raw_meta.get(key))
        if codings:
            meta_map[normalized_key] = codings
    return meta_map or None


def _provider_directory_fhir_provenance(
    mapping: Mapping[str, Any],
    prefix: str,
    payload_map: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    resolved_payload = payload_map or {}
    provenance_map: dict[str, Any] = {}
    meta = _provider_directory_fhir_meta(
        _provider_directory_evidence_field(
            mapping,
            prefix,
            resolved_payload,
            "fhir_meta",
        )
    )
    if meta is not None:
        provenance_map["meta"] = meta
    for field_name in ("self_url", "fetch_url", "fetch_mode"):
        field_value = _provider_directory_evidence_field(
            mapping,
            prefix,
            resolved_payload,
            f"fhir_{field_name}",
        )
        if field_value is not None:
            normalized_value = (
                _provider_directory_fhir_url_identity(field_value)
                if field_name.endswith("_url")
                else _bounded_provider_directory_fhir_text(field_value)
            )
            if normalized_value is not None:
                provenance_map[field_name] = normalized_value
    return provenance_map or None


def _provider_directory_role_detail(mapping: Mapping[str, Any]) -> dict[str, Any]:
    role_detail_map: dict[str, Any] = {
        "resource_type": "PractitionerRole",
        "source_id": mapping["source_id"],
        "resource_id": mapping["resource_id"],
    }
    for field_name in (
        "active",
        "identifiers",
        "organization_ref",
        "location_refs",
        "healthcare_service_refs",
        "endpoint_refs",
        "specialty_codes",
        "code_codes",
        "telecom",
        "available_time",
        "not_available",
        "availability_exceptions",
        "new_patient_acceptance",
        "accepting_patients",
        "telehealth",
        "accepting_medicaid",
    ):
        field_value = mapping.get(f"role_{field_name}")
        if field_value is not None:
            role_detail_map[field_name] = field_value
    if "new_patient_acceptance" not in role_detail_map and "accepting_patients" in role_detail_map:
        role_detail_map["new_patient_acceptance"] = role_detail_map["accepting_patients"]
    if "accepting_patients" not in role_detail_map and "new_patient_acceptance" in role_detail_map:
        role_detail_map["accepting_patients"] = role_detail_map["new_patient_acceptance"]
    ep = npi_endpoint()
    period = ep._provider_directory_period(mapping, "role")
    if period is not None:
        role_detail_map["period"] = period
    provenance = ep._provider_directory_fhir_provenance(mapping, "role")
    if provenance is not None:
        role_detail_map["fhir_provenance"] = provenance
    endpoints = ep._provider_directory_endpoint_details(mapping.get("role_endpoints"))
    if endpoints:
        role_detail_map["endpoints"] = endpoints
    healthcare_services = ep._provider_directory_healthcare_service_details(mapping.get("role_healthcare_services"))
    if healthcare_services:
        role_detail_map["healthcare_services"] = healthcare_services
    return role_detail_map


def _provider_directory_evidence_list(raw_entries: Any) -> list[Mapping[str, Any]]:
    if isinstance(raw_entries, str):
        with contextlib.suppress(ValueError):
            raw_entries = json.loads(raw_entries)
    return [entry for entry in raw_entries if isinstance(entry, Mapping)] if isinstance(raw_entries, list) else []


def _provider_directory_endpoint_details(raw_entries: Any) -> list[dict[str, Any]]:
    """Return bounded resolved Endpoint details scoped to one PractitionerRole."""
    details: list[dict[str, Any]] = []
    for raw_detail in _provider_directory_evidence_list(raw_entries):
        endpoint_detail_map: dict[str, Any] = {
            "resource_type": "Endpoint",
            "source_id": raw_detail.get("source_id"),
            "resource_id": raw_detail.get("resource_id"),
        }
        for field_name in (
            "status",
            "name",
            "managing_organization_ref",
            "contact",
            "payload_type_codes",
            "payload_mime_types",
        ):
            if raw_detail.get(field_name) is not None:
                endpoint_detail_map[field_name] = raw_detail[field_name]
        connection_type_map = {
            key: raw_detail[f"connection_type_{key}"]
            for key in ("system", "code", "display")
            if raw_detail.get(f"connection_type_{key}") is not None
        }
        if connection_type_map:
            endpoint_detail_map["connection_type"] = connection_type_map
        ep = npi_endpoint()
        period = ep._provider_directory_period(raw_detail, "")
        if period is not None:
            endpoint_detail_map["period"] = period
        address = _provider_directory_fhir_url_identity(raw_detail.get("address"))
        if address is not None:
            endpoint_detail_map["address"] = address
        provenance = ep._provider_directory_fhir_provenance(raw_detail, "")
        if provenance is not None:
            endpoint_detail_map["fhir_provenance"] = provenance
        details.append(endpoint_detail_map)
    return details


def _provider_directory_healthcare_service_details(
    raw_entries: Any,
) -> list[dict[str, Any]]:
    """Return source-backed HealthcareService details without inferring acceptance."""
    ep = npi_endpoint()
    details: list[dict[str, Any]] = []
    for raw_detail in _provider_directory_evidence_list(raw_entries):
        service_detail_map: dict[str, Any] = {
            "resource_type": "HealthcareService",
            "source_id": raw_detail.get("source_id"),
            "resource_id": raw_detail.get("resource_id"),
        }
        for field_name in (
            "active",
            "identifiers",
            "name",
            "type_codes",
            "category_codes",
            "specialty_codes",
            "program_codes",
            "communication_codes",
            "appointment_required",
            "location_refs",
            "endpoint_refs",
            "telecom",
            "available_time",
            "not_available",
            "availability_exceptions",
            "accepting_patients",
        ):
            if raw_detail.get(field_name) is not None:
                service_detail_map[field_name] = raw_detail[field_name]
        provenance = ep._provider_directory_fhir_provenance(raw_detail, "")
        if provenance is not None:
            service_detail_map["fhir_provenance"] = provenance
        details.append(service_detail_map)
    return details


def _append_provider_directory_plan_evidence(
    mapping: Mapping[str, Any],
    role_evidence: dict[str, Any],
    plan_keys: set[tuple[Any, ...]],
) -> None:
    plan_payload = _provider_directory_evidence_payload(
        mapping,
        "plan_payload_json",
    )
    plan_detail_map: dict[str, Any] = {
        "resource_type": "InsurancePlan",
        "resource_id": mapping["resource_id"],
        "identifier": mapping["identifier"],
    }
    if mapping.get("provenance") in {
        "network-derived",
        "organization-affiliation-network-derived",
    }:
        plan_detail_map["provenance"] = mapping["provenance"]
    for field_name in (
        "status",
        "name",
        "aliases",
        "type_codes",
        "owned_by_ref",
        "administered_by_ref",
        "product_identifiers",
        "backbones",
        "coverage",
    ):
        output_field = "plan_backbones" if field_name == "backbones" else field_name
        field_value = _provider_directory_evidence_field(
            mapping,
            "plan",
            plan_payload,
            output_field,
        )
        if field_value is not None:
            plan_detail_map[output_field] = field_value
    ep = npi_endpoint()
    period = ep._provider_directory_period(mapping, "plan", plan_payload)
    if period is not None:
        plan_detail_map["period"] = period
    provenance = ep._provider_directory_fhir_provenance(
        mapping,
        "plan",
        plan_payload,
    )
    if provenance is not None:
        plan_detail_map["fhir_provenance"] = provenance
    plan_fields = tuple(
        plan_detail_map.get(key) for key in ("resource_type", "resource_id", "identifier", "provenance")
    )
    if plan_fields not in plan_keys:
        plan_keys.add(plan_fields)
        role_evidence["insurance_plans"].append(plan_detail_map)


def _append_provider_directory_network_evidence(
    mapping: Mapping[str, Any],
    role_evidence: dict[str, Any],
    network_keys: set[tuple[Any, ...]],
) -> None:
    network_detail_map = {
        "resource_type": "Organization",
        "resource_id": mapping["resource_id"],
        "name": mapping["name"],
        "reference": mapping["reference"],
        "provenance": mapping["provenance"],
    }
    network_fields = tuple(
        network_detail_map.get(key) for key in ("resource_type", "resource_id", "name", "reference", "provenance")
    )
    if network_fields not in network_keys:
        network_keys.add(network_fields)
        role_evidence["networks"].append(network_detail_map)


def _map_provider_directory_role_evidence(
    evidence_rows: Sequence[Any],
) -> dict[tuple[str, str], dict[str, Any]]:
    """Map bounded SQL evidence with stable set-backed per-role deduplication."""
    role_evidence_map: dict[tuple[str, str], dict[str, Any]] = {}
    plan_keys_by_role: dict[tuple[str, str], set[tuple[Any, ...]]] = {}
    network_keys_by_role: dict[tuple[str, str], set[tuple[Any, ...]]] = {}
    evidence_row_total: int | None = None
    for evidence_row in evidence_rows:
        mapping = getattr(evidence_row, "_mapping", evidence_row)
        if mapping.get("evidence_row_total") is not None:
            evidence_row_total = int(mapping["evidence_row_total"])
        role_key = (str(mapping["source_id"]), str(mapping["role_id"]))
        role_evidence = role_evidence_map.setdefault(
            role_key,
            {"insurance_plans": [], "networks": []},
        )
        ep = npi_endpoint()
        evidence_type = mapping["evidence_type"]
        if evidence_type == "role":
            plan_metadata = ep._provider_directory_plan_metadata(mapping)
            if plan_metadata is not None:
                role_evidence["insurance_plan_metadata"] = plan_metadata
            role_evidence["practitioner_role"] = ep._provider_directory_role_detail(mapping)
        elif evidence_type == "insurance_plan":
            plan_keys = plan_keys_by_role.setdefault(role_key, set())
            ep._append_provider_directory_plan_evidence(mapping, role_evidence, plan_keys)
        elif evidence_type == "network":
            network_keys = network_keys_by_role.setdefault(role_key, set())
            ep._append_provider_directory_network_evidence(mapping, role_evidence, network_keys)
    for role_evidence in role_evidence_map.values():
        plan_metadata = role_evidence.get("insurance_plan_metadata")
        if isinstance(plan_metadata, dict) and evidence_row_total is not None:
            plan_metadata["returned"] = len(role_evidence["insurance_plans"])
        if evidence_row_total is not None:
            role_evidence["evidence_metadata"] = {
                "returned": len(evidence_rows),
                "total": evidence_row_total,
                "truncated": evidence_row_total > len(evidence_rows),
            }
    return role_evidence_map


def _map_provider_directory_affiliation_evidence(
    evidence_rows: Sequence[Any],
) -> dict[tuple[str, str], dict[str, Any]]:
    affiliation_evidence_map: dict[tuple[str, str], dict[str, Any]] = {}
    plan_keys_by_affiliation: dict[tuple[str, str], set[tuple[Any, ...]]] = {}
    network_keys_by_affiliation: dict[tuple[str, str], set[tuple[Any, ...]]] = {}
    evidence_row_total: int | None = None
    for evidence_row in evidence_rows:
        mapping = getattr(evidence_row, "_mapping", evidence_row)
        if mapping.get("evidence_row_total") is not None:
            evidence_row_total = int(mapping["evidence_row_total"])
        affiliation_key = (
            str(mapping["source_id"]),
            str(mapping["affiliation_id"]),
        )
        affiliation_evidence = affiliation_evidence_map.setdefault(
            affiliation_key,
            {"insurance_plans": [], "networks": []},
        )
        ep = npi_endpoint()
        evidence_type = mapping["evidence_type"]
        if evidence_type == "affiliation":
            plan_metadata = ep._provider_directory_plan_metadata(mapping)
            if plan_metadata is not None:
                affiliation_evidence["insurance_plan_metadata"] = plan_metadata
        elif evidence_type == "insurance_plan":
            plan_keys = plan_keys_by_affiliation.setdefault(affiliation_key, set())
            ep._append_provider_directory_plan_evidence(
                mapping,
                affiliation_evidence,
                plan_keys,
            )
        elif evidence_type == "network":
            network_keys = network_keys_by_affiliation.setdefault(affiliation_key, set())
            ep._append_provider_directory_network_evidence(
                mapping,
                affiliation_evidence,
                network_keys,
            )
    for affiliation_evidence in affiliation_evidence_map.values():
        plan_metadata = affiliation_evidence.get("insurance_plan_metadata")
        if isinstance(plan_metadata, dict) and evidence_row_total is not None:
            plan_metadata["returned"] = len(affiliation_evidence["insurance_plans"])
        if evidence_row_total is not None:
            affiliation_evidence["evidence_metadata"] = {
                "returned": len(evidence_rows),
                "total": evidence_row_total,
                "truncated": evidence_row_total > len(evidence_rows),
            }
    return affiliation_evidence_map


def _normalized_provider_directory_api_base(raw_api_base: Any) -> str:
    api_base = str(raw_api_base or "").strip()
    if not api_base:
        return ""
    sanitized_api_base = _provider_directory_fhir_url_identity(api_base)
    if sanitized_api_base is None:
        return ""
    return sanitized_api_base.rstrip("/")


def _provider_directory_endpoint_group_key(
    source_detail: Mapping[str, Any],
) -> tuple[str, str]:
    endpoint_id = str(source_detail.get("endpoint_id") or "").strip()
    canonical_api_base = _normalized_provider_directory_api_base(source_detail.get("canonical_api_base"))
    if endpoint_id:
        return "endpoint_id", endpoint_id
    if canonical_api_base:
        return "canonical_api_base", canonical_api_base
    return "source_id", str(source_detail.get("source_id") or "").strip()


def _provider_directory_catalog_alias(source_detail: Mapping[str, Any]) -> dict[str, Any]:
    alias_columns = npi_endpoint().PROVIDER_DIRECTORY_CATALOG_ALIAS_COLUMNS
    return {key: source_detail[key] for key in alias_columns if key in source_detail and source_detail[key] is not None}


def _merge_provider_directory_role_evidence(
    matching_role_evidence_list: Sequence[tuple[tuple[str, str], Mapping[str, Any]]],
    *,
    evidence_id_field: str = "practitioner_role_id",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[Mapping[str, Any]]]:
    insurance_plan_list: list[dict[str, Any]] = []
    network_list: list[dict[str, Any]] = []
    plan_indexes_by_key: dict[tuple[Any, ...], int] = {}
    network_keys: set[tuple[Any, ...]] = set()
    role_plan_metadata_list: list[dict[str, Any]] = []
    evidence_metadata_list: list[Mapping[str, Any]] = []
    for role_key, role_evidence in matching_role_evidence_list:
        for plan_detail in role_evidence.get("insurance_plans") or []:
            plan_key_parts = tuple(plan_detail.get(key) for key in ("resource_type", "resource_id"))
            existing_plan_index = plan_indexes_by_key.get(plan_key_parts)
            if existing_plan_index is None:
                plan_indexes_by_key[plan_key_parts] = len(insurance_plan_list)
                insurance_plan_list.append(dict(plan_detail))
            elif insurance_plan_list[existing_plan_index].get("provenance") and not plan_detail.get("provenance"):
                insurance_plan_list[existing_plan_index] = dict(plan_detail)
        for network_detail in role_evidence.get("networks") or []:
            network_fields = tuple(
                network_detail.get(key) for key in ("resource_type", "resource_id", "name", "reference", "provenance")
            )
            if network_fields not in network_keys:
                network_keys.add(network_fields)
                network_list.append(dict(network_detail))
        plan_metadata = role_evidence.get("insurance_plan_metadata")
        if isinstance(plan_metadata, Mapping):
            role_plan_metadata_list.append(
                {
                    "source_id": role_key[0],
                    evidence_id_field: role_key[1],
                    **dict(plan_metadata),
                }
            )
        evidence_metadata = role_evidence.get("evidence_metadata")
        if isinstance(evidence_metadata, Mapping):
            evidence_metadata_list.append(evidence_metadata)
    return (
        insurance_plan_list,
        network_list,
        role_plan_metadata_list,
        evidence_metadata_list,
    )


def _provider_directory_practitioner_role_details(
    matching_role_evidence_list: Sequence[tuple[tuple[str, str], Mapping[str, Any]]],
) -> list[dict[str, Any]]:
    return sorted(
        (
            dict(role_detail)
            for _role_key, role_evidence in matching_role_evidence_list
            if isinstance(
                role_detail := role_evidence.get("practitioner_role"),
                Mapping,
            )
        ),
        key=lambda detail: (str(detail["source_id"]), str(detail["resource_id"])),
    )


def _provider_directory_role_evidence_fields(
    source_ids: Sequence[str],
    role_keys: Sequence[tuple[str, str]],
    detail_by_id: Mapping[str, Mapping[str, Any]],
    endpoint_key: tuple[str, str],
    role_evidence_map: Mapping[tuple[str, str], Mapping[str, Any]],
) -> dict[str, Any]:
    """Return evidence limited to exact role keys for one endpoint group."""
    ep = npi_endpoint()
    endpoint_source_ids = {
        source_id
        for source_id in source_ids
        if (source_detail := detail_by_id.get(source_id))
        and ep._provider_directory_endpoint_group_key(source_detail) == endpoint_key
    }
    matching_role_evidence_list = []
    seen_role_keys: set[tuple[str, str]] = set()
    for role_key in role_keys:
        if role_key in seen_role_keys or role_key[0] not in endpoint_source_ids:
            continue
        seen_role_keys.add(role_key)
        role_evidence = role_evidence_map.get(role_key)
        if role_evidence is not None:
            matching_role_evidence_list.append((role_key, role_evidence))
    if not matching_role_evidence_list:
        return {}
    field_map: dict[str, Any] = {
        "source_ids": sorted(endpoint_source_ids),
        "practitioner_role_ids": sorted({role_key[1] for role_key, _role_evidence in matching_role_evidence_list}),
    }
    practitioner_roles = _provider_directory_practitioner_role_details(matching_role_evidence_list)
    if practitioner_roles:
        field_map["practitioner_roles"] = practitioner_roles
    plan_list, network_list, role_plan_metadata_list, evidence_metadata_list = (
        ep._merge_provider_directory_role_evidence(matching_role_evidence_list)
    )
    if plan_list:
        field_map["insurance_plans"] = plan_list
    if network_list:
        field_map["networks"] = network_list
    if len(role_plan_metadata_list) == 1:
        field_map["insurance_plan_metadata"] = {
            key: role_plan_metadata_list[0][key] for key in ("returned", "total", "truncated", "catalog_complete")
        }
    elif role_plan_metadata_list:
        field_map["insurance_plan_metadata_by_role"] = role_plan_metadata_list
    if evidence_metadata_list:
        field_map["evidence_metadata"] = dict(evidence_metadata_list[0])
    return field_map


def _provider_directory_affiliation_evidence_fields(
    source_ids: Sequence[str],
    affiliation_keys: Sequence[tuple[str, str]],
    detail_by_id: Mapping[str, Mapping[str, Any]],
    endpoint_key: tuple[str, str],
    affiliation_evidence_map: Mapping[tuple[str, str], Mapping[str, Any]],
) -> dict[str, Any]:
    """Return evidence limited to exact affiliation keys for one endpoint group."""
    ep = npi_endpoint()
    endpoint_source_ids = {
        source_id
        for source_id in source_ids
        if (source_detail := detail_by_id.get(source_id))
        and ep._provider_directory_endpoint_group_key(source_detail) == endpoint_key
    }
    matching_affiliation_evidence_list = []
    seen_affiliation_keys: set[tuple[str, str]] = set()
    for affiliation_key in affiliation_keys:
        if affiliation_key in seen_affiliation_keys or affiliation_key[0] not in endpoint_source_ids:
            continue
        seen_affiliation_keys.add(affiliation_key)
        affiliation_evidence = affiliation_evidence_map.get(affiliation_key)
        if affiliation_evidence is not None:
            matching_affiliation_evidence_list.append((affiliation_key, affiliation_evidence))
    if not matching_affiliation_evidence_list:
        return {}
    field_map: dict[str, Any] = {
        "organization_affiliation_ids": sorted(
            {affiliation_key[1] for affiliation_key, _affiliation_evidence in matching_affiliation_evidence_list}
        ),
    }
    plan_list, network_list, plan_metadata_list, evidence_metadata_list = ep._merge_provider_directory_role_evidence(
        matching_affiliation_evidence_list,
        evidence_id_field="organization_affiliation_id",
    )
    if plan_list:
        field_map["insurance_plans"] = plan_list
    if network_list:
        field_map["networks"] = network_list
    if len(plan_metadata_list) == 1:
        field_map["insurance_plan_metadata"] = {
            key: plan_metadata_list[0][key] for key in ("returned", "total", "truncated", "catalog_complete")
        }
    elif plan_metadata_list:
        field_map["insurance_plan_metadata_by_affiliation"] = plan_metadata_list
    if evidence_metadata_list:
        field_map["evidence_metadata"] = dict(evidence_metadata_list[0])
    return field_map


def _merge_provider_directory_affiliation_fields(
    endpoint_provenance_map: dict[str, Any],
    affiliation_field_map: Mapping[str, Any],
) -> None:
    for key in ("insurance_plans", "networks"):
        merged_values = _merge_unique_list_values(
            endpoint_provenance_map.get(key),
            affiliation_field_map.get(key),
        )
        if merged_values:
            endpoint_provenance_map[key] = merged_values
    affiliation_ids = affiliation_field_map.get("organization_affiliation_ids")
    if affiliation_ids:
        endpoint_provenance_map["organization_affiliation_ids"] = list(affiliation_ids)
    for key in (
        "insurance_plan_metadata",
        "insurance_plan_metadata_by_affiliation",
        "evidence_metadata",
    ):
        if key in affiliation_field_map and key not in endpoint_provenance_map:
            endpoint_provenance_map[key] = affiliation_field_map[key]


def _provider_directory_selected_endpoint_keys(
    source_ids: Sequence[str],
    detail_by_id: Mapping[str, Mapping[str, Any]],
) -> list[tuple[str, str]]:
    endpoint_keys: list[tuple[str, str]] = []
    seen_endpoint_keys: set[tuple[str, str]] = set()
    for source_id in source_ids:
        source_detail = detail_by_id.get(source_id)
        if not source_detail:
            continue
        endpoint_key = npi_endpoint()._provider_directory_endpoint_group_key(source_detail)
        if endpoint_key in seen_endpoint_keys:
            continue
        seen_endpoint_keys.add(endpoint_key)
        endpoint_keys.append(endpoint_key)
    return endpoint_keys


def _provider_directory_endpoint_provenance_item(
    endpoint_key: tuple[str, str],
    source_ids: Sequence[str],
    detail_by_id: Mapping[str, Mapping[str, Any]],
    role_evidence_map: Mapping[tuple[str, str], Mapping[str, Any]],
    role_keys: Sequence[tuple[str, str]],
    affiliation_evidence_map: Mapping[tuple[str, str], Mapping[str, Any]],
    affiliation_keys: Sequence[tuple[str, str]],
) -> dict[str, Any]:
    """Build one endpoint item from exact role and affiliation evidence keys."""
    ep = npi_endpoint()
    endpoint_aliases = sorted(
        (
            source_detail
            for source_detail in detail_by_id.values()
            if ep._provider_directory_endpoint_group_key(source_detail) == endpoint_key
        ),
        key=lambda source_detail: str(source_detail.get("source_id") or ""),
    )
    endpoint_provenance_map: dict[str, Any] = {
        "source": "provider_directory_fhir",
        "source_ids": sorted(
            source_id
            for source_id in source_ids
            if (source_detail := detail_by_id.get(source_id))
            and ep._provider_directory_endpoint_group_key(source_detail) == endpoint_key
        ),
        "catalog_aliases_verified": False,
        "catalog_aliases": [_provider_directory_catalog_alias(source_detail) for source_detail in endpoint_aliases],
    }
    if endpoint_key[0] == "endpoint_id":
        endpoint_provenance_map["endpoint_id"] = endpoint_key[1]
    endpoint_provenance_map.update(
        _provider_directory_role_evidence_fields(source_ids, role_keys, detail_by_id, endpoint_key, role_evidence_map)
    )
    _merge_provider_directory_affiliation_fields(
        endpoint_provenance_map,
        _provider_directory_affiliation_evidence_fields(
            source_ids,
            affiliation_keys,
            detail_by_id,
            endpoint_key,
            affiliation_evidence_map,
        ),
    )
    return endpoint_provenance_map


def _provider_directory_endpoint_provenance(
    source_ids: Sequence[str],
    detail_by_id: Mapping[str, Mapping[str, Any]],
    role_evidence_map: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
    role_keys: Sequence[tuple[str, str]] = (),
    affiliation_evidence_map: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
    affiliation_keys: Sequence[tuple[str, str]] = (),
) -> list[dict[str, Any]]:
    """Group requested sources and exact evidence keys by endpoint identity."""
    return [
        _provider_directory_endpoint_provenance_item(
            endpoint_key,
            source_ids,
            detail_by_id,
            role_evidence_map or {},
            role_keys,
            affiliation_evidence_map or {},
            affiliation_keys,
        )
        for endpoint_key in _provider_directory_selected_endpoint_keys(
            source_ids,
            detail_by_id,
        )
    ]

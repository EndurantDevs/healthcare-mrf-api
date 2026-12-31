# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""FHIR coding, reference, extension, identifier, insurance-plan, and telehealth normalization."""

from __future__ import annotations

import hashlib
import json
import re
import urllib.parse
from typing import Any

from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.normalization.primitives import _clean_text
from process.provider_directory_identifier_policy import CMS_NPD_SOURCE_ID
from process.provider_directory_identifier_policy import resource_npi as _policy_resource_npi

__all__ = (
    "_codings",
    "_extension_references",
    "_extension_url",
    "_first_reference",
    "_insurance_plan_network_references",
    "_network_references",
    "_normalize_identifier_record",
    "_normalized_identifiers",
    "_normalized_insurance_plan_backbones",
    "_normalized_insurance_plan_benefits",
    "_normalized_insurance_plan_coverage",
    "_normalized_network_reference",
    "_normalized_quantity",
    "_npi",
    "_organization_reference_identity",
    "_plan_net_accepting_patient_entry",
    "_plan_net_accepting_patients",
    "_practitioner_role_completeness_fields",
    "_references",
    "_resource_id",
    "_resource_npi",
    "_reviewed_boolean_extension",
    "_reviewed_telehealth",
)


def _resource_id(resource: dict[str, Any]) -> str:
    raw = monolith_override("_clean_text", _clean_text)(resource.get("id"))
    if raw:
        return raw[:256]
    digest = (
        monolith_override("hashlib", hashlib)
        .sha256(json.dumps(resource, sort_keys=True, default=str).encode("utf-8"))
        .hexdigest()
    )
    return f"generated-{digest[:48]}"


def _codings(values: Any) -> list[dict[str, Any]]:
    clean_text = monolith_override("_clean_text", _clean_text)
    coding_rows: list[dict[str, Any]] = []
    if isinstance(values, dict):
        values = [values]
    if not isinstance(values, list):
        return coding_rows
    for value in values:
        if not isinstance(value, dict):
            continue
        concept_items: list[dict[str, Any]] = []
        for coding in value.get("coding") or []:
            if not isinstance(coding, dict):
                continue
            coding_item_by_field = {
                "system": clean_text(coding.get("system")),
                "code": clean_text(coding.get("code")),
                "display": clean_text(coding.get("display")),
            }
            if any(coding_item_by_field.values()):
                concept_items.append(coding_item_by_field)
        text = clean_text(value.get("text"))
        if text:
            if concept_items:
                concept_items[0]["text"] = text
            else:
                concept_items.append({"text": text})
        coding_rows.extend(concept_items)
    return coding_rows


def _references(values: Any) -> list[str]:
    clean_text = monolith_override("_clean_text", _clean_text)
    if isinstance(values, dict):
        values = [values]
    refs: list[str] = []
    if not isinstance(values, list):
        return refs
    for value in values:
        if not isinstance(value, dict):
            continue
        ref = clean_text(value.get("reference"))
        if ref:
            refs.append(ref)
    return refs


def _extension_references(resource: dict[str, Any], *extension_urls: str) -> list[str]:
    """Collect references from matching FHIR extensions, including nested extensions."""

    clean_text = monolith_override("_clean_text", _clean_text)
    expected_urls = {url.strip().rstrip("/").lower() for url in extension_urls if url.strip()}
    references: list[str] = []

    def visit(raw_extensions: Any) -> None:
        """Append matching references while recursively traversing extensions."""

        extensions = [raw_extensions] if isinstance(raw_extensions, dict) else raw_extensions
        if not isinstance(extensions, list):
            return
        for extension in extensions:
            if not isinstance(extension, dict):
                continue
            extension_url = (clean_text(extension.get("url")) or "").split("|", 1)[0]
            if extension_url.rstrip("/").lower() in expected_urls:
                references.extend(_references(extension.get("valueReference")))
            visit(extension.get("extension"))

    visit(resource.get("extension"))
    return list(dict.fromkeys(references))


def _organization_reference_identity(reference: str) -> str | None:
    """Return a stable identity for relative or absolute Organization references."""

    path_segments = [
        urllib.parse.unquote(segment) for segment in urllib.parse.urlsplit(reference).path.split("/") if segment
    ]
    for index, segment in enumerate(path_segments[:-1]):
        if segment.lower() != "organization":
            continue
        resource_id = path_segments[index + 1]
        if re.fullmatch(r"[A-Za-z0-9\-.]{1,64}", resource_id):
            return f"organization/{resource_id}"
    return None


def _normalized_network_reference(reference: str) -> str | None:
    identity = _organization_reference_identity(reference)
    if not identity:
        return None
    _resource_type, resource_id = identity.split("/", 1)
    return f"Organization/{resource_id}"


def _insurance_plan_network_references(resource: dict[str, Any]) -> list[str]:
    """Collect direct and nested InsurancePlan network references."""
    references = list(_references(resource.get("network")))
    for field_name in ("plan", "coverage"):
        for entry in resource.get(field_name) or []:
            if isinstance(entry, dict):
                references.extend(_references(entry.get("network")))
    return list(dict.fromkeys(references))


def _network_references(resource: dict[str, Any]) -> list[str]:
    """Read and logically deduplicate PractitionerRole Plan-Net networks."""

    extension_references = [
        reference
        for reference in _extension_references(
            resource,
            *monolith_attr("PLAN_NET_NETWORK_REFERENCE_EXTENSION_URLS"),
        )
        if _organization_reference_identity(reference) is not None
    ]
    references: list[str] = []
    seen_identities: set[str] = set()
    for reference in _references(resource.get("network")) + extension_references:
        identity = _organization_reference_identity(reference) or f"raw:{reference}"
        if identity in seen_identities:
            continue
        seen_identities.add(identity)
        references.append(reference)
    return references


def _plan_net_accepting_patient_entry(extension: Any) -> dict[str, str] | None:
    """Normalize one Plan-Net NewPatients extension into its safe stored fields."""

    if not isinstance(extension, dict):
        return None
    clean_text = monolith_override("_clean_text", _clean_text)
    extension_url = (clean_text(extension.get("url")) or "").split("|", 1)[0]
    if extension_url.rstrip("/").lower() not in monolith_attr("PLAN_NET_NEW_PATIENTS_EXTENSION_URLS"):
        return None
    valid_codes = monolith_attr("PLAN_NET_ACCEPTING_PATIENTS_CODES")
    accepting_patient_code: str | None = None
    network_reference: str | None = None
    for nested_extension in extension.get("extension") or []:
        if not isinstance(nested_extension, dict):
            continue
        nested_url = clean_text(nested_extension.get("url"))
        if nested_url == "acceptingPatients":
            codeable_concept = nested_extension.get("valueCodeableConcept")
            codings = codeable_concept.get("coding") if isinstance(codeable_concept, dict) else []
            for coding in codings or []:
                if not isinstance(coding, dict):
                    continue
                code = (clean_text(coding.get("code")) or "").lower()
                if code in valid_codes:
                    accepting_patient_code = code
                    break
        elif nested_url == "fromNetwork":
            network_reference = _first_reference(nested_extension.get("valueReference"))
    if not accepting_patient_code:
        return None
    normalized_entry_dict = {"code": accepting_patient_code}
    if network_reference:
        normalized_entry_dict["from_network_ref"] = network_reference
    return normalized_entry_dict


def _plan_net_accepting_patients(resource: dict[str, Any]) -> list[dict[str, str]]:
    """Return normalized Plan-Net NewPatients values without retaining arbitrary extensions."""

    return [
        normalized_entry
        for extension in resource.get("extension") or []
        if (normalized_entry := _plan_net_accepting_patient_entry(extension)) is not None
    ]


def _normalize_identifier_record(identifier: Any) -> dict[str, Any] | None:
    if not isinstance(identifier, dict):
        return None
    clean_text = monolith_override("_clean_text", _clean_text)
    period = identifier.get("period") if isinstance(identifier.get("period"), dict) else {}
    identifier_map = {
        "use": clean_text(identifier.get("use")),
        "type_codes": _codings(identifier.get("type")),
        "system": clean_text(identifier.get("system")),
        "value": clean_text(identifier.get("value")),
        "period_start": clean_text(period.get("start")),
        "period_end": clean_text(period.get("end")),
        "assigner_ref": _first_reference(identifier.get("assigner")),
        "assigner_display": clean_text(
            identifier.get("assigner", {}).get("display") if isinstance(identifier.get("assigner"), dict) else None
        ),
    }
    return {key: value for key, value in identifier_map.items() if value not in (None, [], {})} or None


def _normalized_identifiers(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    return [normalized for identifier in value if (normalized := _normalize_identifier_record(identifier)) is not None]


def _normalized_insurance_plan_backbones(resource: dict[str, Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for plan in resource.get("plan") or []:
        if not isinstance(plan, dict):
            continue
        rows.append(
            {
                "identifiers": _normalized_identifiers(plan.get("identifier")),
                "type_codes": _codings(plan.get("type")),
                "coverage_area_refs": _references(plan.get("coverageArea")),
                "network_refs": _references(plan.get("network")),
            }
        )
    return rows


def _normalized_quantity(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    clean_text = monolith_override("_clean_text", _clean_text)
    quantity_map = {
        "value": value.get("value"),
        "comparator": clean_text(value.get("comparator")),
        "unit": clean_text(value.get("unit")),
        "system": clean_text(value.get("system")),
        "code": clean_text(value.get("code")),
    }
    return {key: quantity_value for key, quantity_value in quantity_map.items() if quantity_value is not None} or None


def _normalized_insurance_plan_benefits(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    clean_text = monolith_override("_clean_text", _clean_text)
    benefits: list[dict[str, Any]] = []
    for benefit in value:
        if not isinstance(benefit, dict):
            continue
        limits = []
        for limit in benefit.get("limit") or []:
            if not isinstance(limit, dict):
                continue
            limits.append(
                {
                    "value": _normalized_quantity(limit.get("value")),
                    "code_codes": _codings(limit.get("code")),
                }
            )
        benefits.append(
            {
                "type_codes": _codings(benefit.get("type")),
                "requirement": clean_text(benefit.get("requirement")),
                "limits": limits,
            }
        )
    return benefits


def _normalized_insurance_plan_coverage(resource: dict[str, Any]) -> list[dict[str, Any]]:
    coverage_rows: list[dict[str, Any]] = []
    for coverage in resource.get("coverage") or []:
        if not isinstance(coverage, dict):
            continue
        coverage_rows.append(
            {
                "type_codes": _codings(coverage.get("type")),
                "network_refs": _references(coverage.get("network")),
                "benefits": _normalized_insurance_plan_benefits(coverage.get("benefit")),
            }
        )
    return coverage_rows


def _extension_url(extension: dict[str, Any]) -> str:
    return (
        (monolith_override("_clean_text", _clean_text)(extension.get("url")) or "").split("|", 1)[0].rstrip("/").lower()
    )


def _reviewed_telehealth(resource: dict[str, Any]) -> list[dict[str, Any]]:
    from process.telehealth_location_modality import reviewed_telehealth_entries

    return reviewed_telehealth_entries(
        resource,
        extension_url_fn=monolith_override("_extension_url", _extension_url),
        codings_fn=monolith_override("_codings", _codings),
        clean_text_fn=monolith_override("_clean_text", _clean_text),
        telehealth_urls=monolith_attr("REVIEWED_TELEHEALTH_EXTENSION_URLS"),
        delivery_method_urls=monolith_attr("PLAN_NET_DELIVERY_METHOD_EXTENSION_URLS"),
    )


def _reviewed_boolean_extension(
    resource: dict[str, Any],
    extension_urls: frozenset[str],
) -> bool | None:
    values = {
        extension["valueBoolean"]
        for extension in resource.get("extension") or []
        if isinstance(extension, dict)
        and _extension_url(extension) in extension_urls
        and isinstance(extension.get("valueBoolean"), bool)
    }
    return next(iter(values)) if len(values) == 1 else None


def _practitioner_role_completeness_fields(
    resource: dict[str, Any],
) -> dict[str, Any]:
    new_patient_entries = monolith_override("_plan_net_accepting_patients", _plan_net_accepting_patients)(resource)
    return {
        "accepting_patients": new_patient_entries,
        "available_time": [entry for entry in resource.get("availableTime") or [] if isinstance(entry, dict)],
        "not_available": [entry for entry in resource.get("notAvailable") or [] if isinstance(entry, dict)],
        "availability_exceptions": monolith_override("_clean_text", _clean_text)(
            resource.get("availabilityExceptions")
        ),
        "new_patient_acceptance": new_patient_entries,
        "telehealth": monolith_override("_reviewed_telehealth", _reviewed_telehealth)(resource),
        "accepting_medicaid": monolith_override("_reviewed_boolean_extension", _reviewed_boolean_extension)(
            resource,
            monolith_attr("REVIEWED_ACCEPTING_MEDICAID_EXTENSION_URLS"),
        ),
    }


def _first_reference(value: Any) -> str | None:
    refs = monolith_override("_references", _references)(value)
    return refs[0] if refs else None


def _resource_npi(resource: dict[str, Any], *, source_id: str, allow_id_fallback: bool = True) -> int | None:
    resource_id = (
        monolith_override("_resource_id", _resource_id)(resource)
        if allow_id_fallback and source_id != CMS_NPD_SOURCE_ID
        else None
    )
    return monolith_override("_policy_resource_npi", _policy_resource_npi)(
        resource,
        source_id=source_id,
        resource_id=resource_id,
    )


def _npi(resource: dict[str, Any]) -> int | None:
    """Retain the identifier-only helper for existing legacy callers."""
    return monolith_override("_resource_npi", _resource_npi)(resource, source_id="", allow_id_fallback=False)

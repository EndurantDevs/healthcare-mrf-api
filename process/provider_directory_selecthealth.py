# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SelectHealth public provider-directory constants and Plan-Net extension normalization."""

from __future__ import annotations

from typing import Any

API_BASE = "https://api.selecthealth.org/provider-directory/v1/fhir"
SOURCE_ID = "pdfhir_1570dd67cd52df0a5be7c341"
RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "Practitioner",
    "PractitionerRole",
)
REQUEST_TIMEOUT_SECONDS = 90
_EXTENSION_BASE = API_BASE.rstrip("/").lower()
_ACCEPTING_PATIENTS_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS".lower()
_PLAN_NET_NETWORK_REFERENCE_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
_PLAN_NET_NEW_PATIENTS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"


def _is_selecthealth_extension(extension: Any) -> bool:
    if not isinstance(extension, dict):
        return False
    url = extension.get("url")
    return isinstance(url, str) and url.strip().split("|", 1)[0].rstrip("/").lower() == _EXTENSION_BASE


def _has_accepting_patients_coding(concept: Any) -> bool:
    if not isinstance(concept, dict):
        return False
    codings = concept.get("coding")
    if not isinstance(codings, list):
        return False
    return any(
        isinstance(coding, dict)
        and isinstance(coding.get("system"), str)
        and coding["system"].strip().lower() == _ACCEPTING_PATIENTS_SYSTEM
        for coding in codings
    )


def _normalize_selecthealth_extension(extension: dict[str, Any]) -> dict[str, Any]:
    value_reference = extension.get("valueReference")
    if isinstance(value_reference, dict) and isinstance(value_reference.get("reference"), str):
        return {
            "url": _PLAN_NET_NETWORK_REFERENCE_URL,
            "valueReference": value_reference,
        }
    nested_items = extension.get("extension")
    if not isinstance(nested_items, list):
        return extension
    accepting_concept: dict[str, Any] | None = None
    network_reference: dict[str, Any] | None = None
    for nested in nested_items:
        if not isinstance(nested, dict):
            continue
        concept = nested.get("valueCodeableConcept")
        if accepting_concept is None and _has_accepting_patients_coding(concept):
            accepting_concept = concept
        elif network_reference is None and isinstance(nested.get("valueReference"), dict):
            network_reference = nested["valueReference"]
    if accepting_concept is None:
        return extension
    normalized_nested_items: list[dict[str, Any]] = [
        {"url": "acceptingPatients", "valueCodeableConcept": accepting_concept},
    ]
    if network_reference is not None:
        normalized_nested_items.append({"url": "fromNetwork", "valueReference": network_reference})
    return {
        "url": _PLAN_NET_NEW_PATIENTS_URL,
        "extension": normalized_nested_items,
    }


def normalize_practitioner_role_resource(resource: dict[str, Any]) -> dict[str, Any]:
    """Map SelectHealth's base-URL PractitionerRole extensions to standard Plan-Net URLs."""
    if not isinstance(resource, dict):
        return resource
    extensions = resource.get("extension")
    if not isinstance(extensions, list) or not any(_is_selecthealth_extension(item) for item in extensions):
        return resource
    normalized_extensions = [
        _normalize_selecthealth_extension(item) if _is_selecthealth_extension(item) else item for item in extensions
    ]
    return {**resource, "extension": normalized_extensions}

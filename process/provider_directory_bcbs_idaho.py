# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross of Idaho public Smile CDR FHIR Provider Directory helpers."""

from __future__ import annotations

from typing import Any

ENTRY_ID = "bcbs-idaho"
SOURCE_ID = "pdfhir_be2bddce7dec62cb494cd8e6"
API_BASE = "https://fhir.bcidaho.com"
DOC_URL = "https://www.bcidaho.com/resources/developers"

# Endpoint returns HTTP 401 Unauthorized, so the seven populated collections (A7) are acquired.
RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
)
EXPECTED_NONEMPTY_RESOURCES = RESOURCES
RESOURCE_FETCH_ORDER = (
    "PractitionerRole",
    "HealthcareService",
    "Practitioner",
    "Location",
    "OrganizationAffiliation",
    "Organization",
    "InsurancePlan",
)

PAGE_COUNT = 1000
# Smile CDR pretty-prints InsurancePlan bundles (~100-158 KB per dense plan), so
# _count=1000 exceeds the 20 MiB JSON body ceiling while _count=100 stays ~11 MiB.
PAGE_COUNT_CAPS: dict[str, int] = {"InsurancePlan": 100}
REQUEST_TIMEOUT_SECONDS = 90
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 4

PLANNET_NETWORK_REF_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Blue Cross of Idaho Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _normalized_extension_url(value: Any) -> str:
    text = str(value or "").strip().split("|", 1)[0].rstrip("/").lower()
    if text.startswith("https://"):
        return "http://" + text[len("https://") :]
    return text


def _reference_string(value_ref: Any) -> str | None:
    if not isinstance(value_ref, dict):
        return None
    ref = str(value_ref.get("reference") or "").strip()
    return ref or None


def _normalize_organization_affiliation(resource: dict[str, Any]) -> dict[str, Any]:
    """Promote Plan-Net network-reference extensions onto OrganizationAffiliation.network."""
    raw_extensions = resource.get("extension")
    if not isinstance(raw_extensions, list):
        return resource
    extracted_refs: list[dict[str, Any]] = []
    for ext in raw_extensions:
        if not isinstance(ext, dict):
            continue
        if _normalized_extension_url(ext.get("url")) != PLANNET_NETWORK_REF_URL.lower():
            continue
        value_ref = ext.get("valueReference")
        if _reference_string(value_ref) is not None:
            extracted_refs.append(value_ref)
    if not extracted_refs:
        return resource
    raw_network = resource.get("network")
    network_refs = list(raw_network) if isinstance(raw_network, list) else []
    existing_refs = {ref for entry in network_refs if (ref := _reference_string(entry)) is not None}
    has_added = False
    for value_ref in extracted_refs:
        ref = _reference_string(value_ref)
        if ref is not None and ref not in existing_refs:
            network_refs.append(value_ref)
            existing_refs.add(ref)
            has_added = True
    if not has_added:
        return resource
    return {**resource, "network": network_refs}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Normalize Blue Cross of Idaho OrganizationAffiliation network-reference extensions."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    if resource.get("resourceType") == "OrganizationAffiliation":
        return _normalize_organization_affiliation(resource), resource_url
    return resource, resource_url

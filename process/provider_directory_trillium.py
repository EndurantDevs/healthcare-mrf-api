# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Trillium Health Resources public 1upHealth FHIR Provider Directory helpers."""

from __future__ import annotations

from typing import Any

ENTRY_ID = "trillium"
SOURCE_ID = "pdfhir_c326d8e40e641b5e522ccfef"
API_BASE = "https://gateway.1up.health/v1/trillium/r4/public"

ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
# Network names by the line-of-business tag the payer Organizations carry.
NETWORK_NAMES_BY_LOB_TAG = {
    "LOB-TP": "Trillium Health Resources Tailored Plan",
    "LOB-MD": "Trillium Health Resources Medicaid Direct",
}


def _type_codes(resource: dict[str, Any]) -> set[str]:
    return {
        str(coding.get("code") or "").strip().lower()
        for concept in resource.get("type") or ()
        if isinstance(concept, dict)
        for coding in concept.get("coding") or ()
        if isinstance(coding, dict)
    }


def _network_name(resource: dict[str, Any]) -> str | None:
    meta = resource.get("meta")
    tags = meta.get("tag") if isinstance(meta, dict) else None
    for tag in tags or ():
        if isinstance(tag, dict) and (name := NETWORK_NAMES_BY_LOB_TAG.get(str(tag.get("code") or "").strip())):
            return name
    return None


def _normalize_organization(resource: dict[str, Any]) -> dict[str, Any]:
    codes = _type_codes(resource)
    # Every PractitionerRole network-reference points at one of the payer Organizations, which carry no ntwk type.
    if "payer" not in codes or "ntwk" in codes:
        return resource
    network_type_dict = {"coding": [{"system": ORG_TYPE_SYSTEM, "code": "ntwk", "display": "Network"}]}
    normalized_dict = {**resource, "type": [*(resource.get("type") or ()), network_type_dict]}
    if name := _network_name(resource):
        normalized_dict["name"] = name
    return normalized_dict


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Type Trillium's payer Organizations as the Plan-Net networks its roles reference."""
    if source_id != SOURCE_ID or not isinstance(resource, dict) or resource.get("resourceType") != "Organization":
        return resource, resource_url
    return _normalize_organization(resource), resource_url

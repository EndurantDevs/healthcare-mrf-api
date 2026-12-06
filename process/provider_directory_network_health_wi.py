# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Network Health Wisconsin public 1upHealth FHIR Provider Directory helpers."""

from __future__ import annotations

import logging
from typing import Any

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "network-health-wi"
SOURCE_ID = "pdfhir_ca2f629a7b0750bc86eda963"
API_BASE = "https://gateway.1up.health/v1/network/r4/public"
DOC_URL = "https://networkhealth.com/legal/interoperability-apis"

POPULATED_RESOURCES = (
    "Organization",
    "Location",
    "Practitioner",
    "PractitionerRole",
)
RESOURCES = POPULATED_RESOURCES + (
    "InsurancePlan",
    "OrganizationAffiliation",
    "HealthcareService",
    "Endpoint",
)
EXPECTED_NONEMPTY_RESOURCES = POPULATED_RESOURCES

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
RESOURCE_SCAN_CONCURRENCY = 8

CANONICAL_NETWORK_ID = "network-health-wi-network"
CANONICAL_NETWORK_NAME = "Network Health Wisconsin Provider Network"
NETWORK_IDENTIFIER_SYSTEM = "https://networkhealth.com/fhir/network"
NETWORK_REFERENCE_EXTENSION_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"


def is_api_base(api_base: str | None) -> bool:
    """Return whether a URL matches the canonical Network Health Wisconsin FHIR base."""
    return isinstance(api_base, str) and api_base.strip().rstrip("/") == API_BASE


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Network Health Wisconsin Provider Directory FHIR base."""
    raw_base = source_record.get("canonical_api_base") or source_record.get("api_base")
    canonicalize = getattr(directory, "_canonical_base", None)
    canonical = canonicalize(raw_base) if callable(canonicalize) else raw_base
    return is_api_base(canonical)


def _normalized_extension_url(extension_by_field: dict[str, Any]) -> str:
    return str(extension_by_field.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()


def _reference_target(value_reference: Any) -> str | None:
    if not isinstance(value_reference, dict):
        return None
    reference = value_reference.get("reference")
    if not isinstance(reference, str):
        return None
    stripped = reference.strip()
    return stripped or None


def _existing_network_references(resource: dict[str, Any]) -> set[str]:
    refs: set[str] = set()
    for entry in resource.get("network") or []:
        target = _reference_target(entry)
        if target:
            refs.add(target)
    for extension_by_field in resource.get("extension") or []:
        if not isinstance(extension_by_field, dict):
            continue
        if _normalized_extension_url(extension_by_field) != NETWORK_REFERENCE_EXTENSION_URL.lower():
            continue
        target = _reference_target(extension_by_field.get("valueReference"))
        if target:
            refs.add(target)
    return refs


def _is_empty_network_reference_extension(extension_by_field: dict[str, Any]) -> bool:
    if _normalized_extension_url(extension_by_field) != NETWORK_REFERENCE_EXTENSION_URL.lower():
        return False
    if isinstance(extension_by_field.get("extension"), list) and extension_by_field["extension"]:
        return False
    return _reference_target(extension_by_field.get("valueReference")) is None


def _normalize_practitioner_role(resource: dict[str, Any]) -> dict[str, Any]:
    raw_extensions = resource.get("extension")
    extensions = list(raw_extensions) if isinstance(raw_extensions, list) else []
    filtered_extensions: list[Any] = []
    has_changes = False
    for extension_by_field in extensions:
        if isinstance(extension_by_field, dict) and _is_empty_network_reference_extension(extension_by_field):
            has_changes = True
            continue
        filtered_extensions.append(extension_by_field)
    if not _existing_network_references(resource):
        filtered_extensions.append(
            {
                "url": NETWORK_REFERENCE_EXTENSION_URL,
                "valueReference": {
                    "reference": f"Organization/{CANONICAL_NETWORK_ID}",
                    "display": CANONICAL_NETWORK_NAME,
                },
            }
        )
        has_changes = True
    if not has_changes:
        return resource
    return {**resource, "extension": filtered_extensions}


def _first_nonempty_alias(resource: dict[str, Any]) -> str | None:
    aliases = resource.get("alias")
    if not isinstance(aliases, list):
        return None
    for alias in aliases:
        if isinstance(alias, str) and alias.strip():
            return alias.strip()
    return None


def _normalize_location(resource: dict[str, Any]) -> dict[str, Any]:
    raw_name = resource.get("name")
    if isinstance(raw_name, str) and raw_name.strip():
        return resource
    fallback_name = _first_nonempty_alias(resource)
    if not fallback_name:
        return resource
    return {**resource, "name": fallback_name}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Attach canonical network references on PractitionerRole and alias fallback names on Location."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType")
    if resource_type == "PractitionerRole":
        return _normalize_practitioner_role(resource), resource_url
    if resource_type == "Location":
        return _normalize_location(resource), resource_url
    return resource, resource_url


def canonical_network_organization_resource() -> dict[str, Any]:
    """Build the canonical plannet-Network Organization for Network Health Wisconsin."""
    return {
        "resourceType": "Organization",
        "id": CANONICAL_NETWORK_ID,
        "meta": {"profile": [PLANNET_NETWORK_PROFILE]},
        "identifier": [{"system": NETWORK_IDENTIFIER_SYSTEM, "value": CANONICAL_NETWORK_ID}],
        "active": True,
        "type": [
            {
                "coding": [
                    {
                        "system": ORG_TYPE_SYSTEM,
                        "code": "ntwk",
                        "display": "Network",
                    }
                ]
            }
        ],
        "name": CANONICAL_NETWORK_NAME,
    }


def _parse_canonical_network_row(
    directory: Any,
    source_record: dict[str, Any],
    run_id: str | None,
) -> dict[str, Any]:
    org_url = f"{API_BASE}/Organization/{CANONICAL_NETWORK_ID}"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=org_url,
        fetch_url=f"{API_BASE}/Organization",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=directory._source_semantic_projection_as_of(source_record),
    )
    parsed = directory.parse_fhir_resource(
        SOURCE_ID,
        canonical_network_organization_resource(),
        resource_url=org_url,
        acquisition=acquisition,
        run_id=run_id,
    )
    if parsed is None or parsed[0] is not directory.ProviderDirectoryOrganization:
        raise RuntimeError("network_health_wi_canonical_network_parse_failed")
    return parsed[1]


async def close_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    diagnostics_by_type: dict[str, dict[str, Any]],
    count_by_type: dict[str, int],
    *,
    timeout: int,
    run_id: str | None,
) -> None:
    """Persist the canonical Network Health Wisconsin plannet-Network Organization after complete scans."""
    del timeout
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record) or not diagnostics_by_type:
        return
    if not all(uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()):
        return
    org_diagnostic = diagnostics_by_type.get("Organization")
    if org_diagnostic is None:
        return
    parsed_row = _parse_canonical_network_row(directory, source_record, run_id)
    written = await persist(directory.ProviderDirectoryOrganization, [parsed_row])
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
    org_diagnostic["network_health_wi_networks"] = {
        "canonical_network_ids": [CANONICAL_NETWORK_ID],
        "rows_written": written,
    }
    _LOGGER.info(
        "Network Health Wisconsin network Organization closure persisted %d row (%s)",
        written,
        CANONICAL_NETWORK_ID,
    )

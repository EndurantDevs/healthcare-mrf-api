# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Upper Peninsula Health Plan MI Coordinated Health (D-SNP) public 1upHealth Plan-Net FHIR helpers.

Every PractitionerRole carries a network-reference, but most point at an Organization the route does not
serve. The route's only plannet-Network Organization, which its InsurancePlan and every
OrganizationAffiliation also reference, replaces them.
"""

from __future__ import annotations

from typing import Any

DOC_URL = "https://www.uphp.com/"
ENTRY_ID = "uphp-dsnp"
SOURCE_ID = "pdfhir_9325d6c3f98788e9cf8a99bc"
API_BASE = "https://gateway.1up.health/v1/uphp/r4/public-dsnp"
# shortcut: the route served exactly one plannet-Network on 2026-12-05; revisit if it adds another.
NETWORK_REFERENCE = "Organization/LyNVExpLZx0xxuRcYkmMiud3g3NV84BypRz6cAx1up"

RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
    "Endpoint",
)
PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60

NETWORK_REFERENCE_EXTENSION_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"


def _is_network_reference_extension(extension_by_field: Any) -> bool:
    if not isinstance(extension_by_field, dict):
        return False
    url = str(extension_by_field.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()
    return url == NETWORK_REFERENCE_EXTENSION_URL.lower()


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Point every PractitionerRole network-reference at the route's plannet-Network Organization."""
    if source_id != SOURCE_ID or not isinstance(resource, dict) or resource.get("resourceType") != "PractitionerRole":
        return resource, resource_url
    raw_extensions = resource.get("extension")
    extensions = [
        extension_by_field
        for extension_by_field in (raw_extensions if isinstance(raw_extensions, list) else [])
        if not _is_network_reference_extension(extension_by_field)
    ]
    extensions.append({"url": NETWORK_REFERENCE_EXTENSION_URL, "valueReference": {"reference": NETWORK_REFERENCE}})
    return {**resource, "extension": extensions}, resource_url

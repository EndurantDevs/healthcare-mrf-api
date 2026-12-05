# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Alliant Health Plans public 1upHealth FHIR Provider Directory helpers.

The directory links PractitionerRole to Practitioner and Location only through ``display`` strings that carry
upstream business identifiers (``Practitioner/<NPI>``, ``Location/<location identifier>``), carries no network
references, and publishes NUCC taxonomy in a bare ``code`` extension. Normalization keys Practitioner and Location
by those business identifiers, promotes matching display strings to references, and attaches one canonical network.
"""

from __future__ import annotations

import logging
import re
from typing import Any

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "alliant"
SOURCE_ID = "pdfhir_a66fd051044506d398b9b155"
API_BASE = "https://api.allianthealthplansfhir.com/r4/public"
DOC_URL = "https://alliantplans.com/interoperability-and-patient-access-api/"

POPULATED_RESOURCES = (
    "Organization",
    "Location",
    "Practitioner",
    "PractitionerRole",
)
RESOURCES = POPULATED_RESOURCES + (
    "OrganizationAffiliation",
    "InsurancePlan",
    "HealthcareService",
    "Endpoint",
)
FETCH_ORDER = (
    "PractitionerRole",
    "Location",
    "Practitioner",
    "Organization",
    "OrganizationAffiliation",
    "InsurancePlan",
    "HealthcareService",
    "Endpoint",
)

EXPECTED_NONEMPTY_RESOURCES = POPULATED_RESOURCES

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 4

NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
LOCATION_IDENTIFIER_SYSTEM = "https://api.allianthealthplansfhir.com/r4"
NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
NETWORK_REFERENCE_EXTENSION_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"

CANONICAL_NETWORK_ID = "alliant-network"
CANONICAL_NETWORK_NAME = "Alliant Health Plans"

NETWORK_CLOSURE_STORAGE_ERROR = "alliant_network_closure_storage_required"

_DISPLAY_REFERENCE_RE = {
    "practitioner": re.compile(r"^Practitioner/[0-9]{10}$"),
    "location": re.compile(r"^Location/[A-Za-z0-9.-]{1,64}$"),
}
_NPI_RE = re.compile(r"^[0-9]{10}$")
_LOCATION_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Alliant Health Plans Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _single_identifier_value(resource: dict[str, Any], system: str, pattern: re.Pattern[str]) -> str | None:
    values = {
        str(identifier.get("value") or "").strip()
        for identifier in resource.get("identifier") or []
        if isinstance(identifier, dict) and identifier.get("system") == system
    }
    if len(values) != 1:
        return None
    value = values.pop()
    return value if pattern.fullmatch(value) else None


def _rekeyed(
    resource: dict[str, Any], resource_url: str | None, business_id: str | None
) -> tuple[dict[str, Any], str | None]:
    if business_id is None:
        return resource, resource_url
    return {**resource, "id": business_id}, f"{API_BASE}/{resource['resourceType']}/{business_id}"


def _display_reference(value: Any, field: str) -> Any:
    if not isinstance(value, dict) or value.get("reference"):
        return value
    display = str(value.get("display") or "").strip()
    if not _DISPLAY_REFERENCE_RE[field].fullmatch(display):
        return value
    return {**value, "reference": display}


def _has_network_reference(resource: dict[str, Any]) -> bool:
    for extension in resource.get("extension") or []:
        if not isinstance(extension, dict):
            continue
        ext_url = str(extension.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()
        value_ref = extension.get("valueReference")
        if (
            ext_url == NETWORK_REFERENCE_EXTENSION_URL.lower()
            and isinstance(value_ref, dict)
            and value_ref.get("reference")
        ):
            return True
    return any(isinstance(entry, dict) and entry.get("reference") for entry in resource.get("network") or [])


def _taxonomy_specialties(resource: dict[str, Any]) -> list[dict[str, Any]]:
    specialties: list[dict[str, Any]] = []
    for extension in resource.get("extension") or []:
        if not isinstance(extension, dict) or extension.get("url") != "code":
            continue
        concept = extension.get("valueCodeableConcept")
        codings = concept.get("coding") if isinstance(concept, dict) else None
        if isinstance(codings, list) and any(isinstance(c, dict) and c.get("system") == NUCC_SYSTEM for c in codings):
            specialties.append(concept)
    return specialties


def _normalize_practitioner_role(resource: dict[str, Any]) -> dict[str, Any]:
    role_by_field = dict(resource)
    if "practitioner" in role_by_field:
        role_by_field["practitioner"] = _display_reference(role_by_field["practitioner"], "practitioner")
    if isinstance(role_by_field.get("location"), list):
        role_by_field["location"] = [_display_reference(item, "location") for item in role_by_field["location"]]
    if not role_by_field.get("specialty"):
        specialties = _taxonomy_specialties(role_by_field)
        if specialties:
            role_by_field["specialty"] = specialties
    if not _has_network_reference(role_by_field):
        extensions = list(role_by_field.get("extension") or [])
        extensions.append(
            {
                "url": NETWORK_REFERENCE_EXTENSION_URL,
                "valueReference": {"reference": f"Organization/{CANONICAL_NETWORK_ID}"},
            }
        )
        role_by_field["extension"] = extensions
    return role_by_field


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Key Practitioner/Location by business identifiers and link roles to them and the canonical network."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType")
    if resource_type == "PractitionerRole":
        return _normalize_practitioner_role(resource), resource_url
    if resource_type == "Practitioner":
        return _rekeyed(resource, resource_url, _single_identifier_value(resource, NPI_SYSTEM, _NPI_RE))
    if resource_type == "Location":
        return _rekeyed(
            resource, resource_url, _single_identifier_value(resource, LOCATION_IDENTIFIER_SYSTEM, _LOCATION_ID_RE)
        )
    return resource, resource_url


def canonical_network_organization_resource() -> dict[str, Any]:
    """Build the Plan-Net plannet-Network Organization every Alliant PractitionerRole references."""
    return {
        "resourceType": "Organization",
        "id": CANONICAL_NETWORK_ID,
        "meta": {"profile": [PLANNET_NETWORK_PROFILE]},
        "identifier": [{"system": LOCATION_IDENTIFIER_SYSTEM, "value": CANONICAL_NETWORK_ID}],
        "active": True,
        "type": [{"coding": [{"system": ORG_TYPE_SYSTEM, "code": "ntwk", "display": "Network"}]}],
        "name": CANONICAL_NETWORK_NAME,
    }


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
    """Persist the canonical plannet-Network Organization once every scan completed."""
    from process import provider_directory_uhc_scan as uhc_scan

    del timeout
    if not is_source(directory, source_record) or not diagnostics_by_type:
        return
    if not all(uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()):
        return
    org_diagnostic = diagnostics_by_type.get("Organization")
    if org_diagnostic is None or "PractitionerRole" not in diagnostics_by_type:
        return
    if not directory.is_source_storage_required():
        return
    if not directory._clean_text(source_record.get("_endpoint_dataset_id")):
        org_diagnostic["error"] = NETWORK_CLOSURE_STORAGE_ERROR
        return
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
        raise RuntimeError("alliant_network_organization_parse_failed")
    written = await persist(directory.ProviderDirectoryOrganization, [parsed[1]])
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
    org_diagnostic["alliant_networks"] = {"synthesized_network_ids": [CANONICAL_NETWORK_ID], "rows_written": written}
    _LOGGER.info("Alliant canonical network Organization persisted (%d rows)", written)

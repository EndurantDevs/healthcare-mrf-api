# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Empower Healthcare Solutions public 1upHealth FHIR Provider Directory helpers.

PractitionerRole carries practitioner and organization references only. Each Organization is one practice
site with exactly one ``work`` address, and the upstream Location collection is a week-by-week accumulation of
unreferenced copies of those same site addresses. Location is therefore not scanned: every role points at a
Location derived from its Organization's work address, and those Locations are persisted at reference closure
together with the canonical Empower network.
"""

from __future__ import annotations

import logging
from typing import Any

from process import provider_directory_countycare as countycare

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "empower"
SOURCE_ID = "pdfhir_04e70fecd0d1e3d170a9083e"
API_BASE = "https://gateway.1up.health/v1/empower/r4/public"
DOC_URL = "https://getempowerhealth.com/"

SCANNED_RESOURCES = ("PractitionerRole", "Practitioner", "Organization")
RESOURCES = ("Practitioner", "Organization", "Location", "PractitionerRole")
FETCH_ORDER = SCANNED_RESOURCES
EXPECTED_NONEMPTY_RESOURCES = SCANNED_RESOURCES

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 3

IDENTIFIER_SYSTEM = "https://api.empowerfhir.com/r4"
CANONICAL_NETWORK_ID = "empower-network"
CANONICAL_NETWORK_NAME = "Empower Healthcare Solutions"
CLOSURE_STORAGE_ERROR = "empower_reference_closure_storage_required"
SITE_LOCATIONS_MISSING_ERROR = "empower_site_locations_missing"


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Empower Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _organization_id(reference: Any) -> str | None:
    raw = reference.get("reference") if isinstance(reference, dict) else None
    if not isinstance(raw, str) or not raw.strip().startswith("Organization/"):
        return None
    resource_id = raw.strip().split("/", 1)[1]
    return resource_id if countycare._SAFE_RESOURCE_ID_RE.fullmatch(resource_id) else None


def _normalize_practitioner_role(role_by_field: dict[str, Any]) -> dict[str, Any]:
    if not countycare._existing_network_references(role_by_field):
        network_extension_by_field = {
            "url": countycare.NETWORK_REFERENCE_EXTENSION_URL,
            "valueReference": {"reference": f"Organization/{CANONICAL_NETWORK_ID}"},
        }
        extensions = [*(role_by_field.get("extension") or []), network_extension_by_field]
        role_by_field = {**role_by_field, "extension": extensions}
    if role_by_field.get("location"):
        return role_by_field
    organization_id = _organization_id(role_by_field.get("organization"))
    if organization_id is None:
        return role_by_field
    # The derived site Location shares its Organization's id (see site_location_resource).
    return {**role_by_field, "location": [{"reference": f"Location/{organization_id}"}]}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Attach the canonical network and the Organization site Location to Empower PractitionerRoles."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    if resource.get("resourceType") == "PractitionerRole":
        return _normalize_practitioner_role(resource), resource_url
    return resource, resource_url


def site_location_resource(organization_row: dict[str, Any]) -> dict[str, Any] | None:
    """Build the practice-site Location for one stored Organization row; it has no address without a work address.

    Every role referencing the Organization points at this Location, so it is written even without an address.
    """
    resource_id = organization_row.get("resource_id")
    if not isinstance(resource_id, str):
        return None
    location_by_field = {
        "resourceType": "Location",
        "id": resource_id,
        "status": "inactive" if organization_row.get("active") is False else "active",
        "name": organization_row.get("name"),
        "telecom": [item for item in organization_row.get("telecom") or () if isinstance(item, dict)],
        "managingOrganization": {"reference": f"Organization/{resource_id}"},
    }
    addresses = [item for item in organization_row.get("address_json") or () if isinstance(item, dict)]
    work = next((item for item in addresses if item.get("use") == "work"), None)
    if work is not None:
        location_by_field["address"] = work
    return location_by_field


def _parse(directory: Any, source_record: dict[str, Any], raw: dict[str, Any], *, run_id: str | None):
    resource_type = raw["resourceType"]
    url = f"{API_BASE}/{resource_type}/{raw['id']}"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=url,
        fetch_url=f"{API_BASE}/Organization",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=directory._source_semantic_projection_as_of(source_record),
    )
    parsed = directory.parse_fhir_resource(SOURCE_ID, raw, resource_url=url, acquisition=acquisition, run_id=run_id)
    if parsed is None:
        raise RuntimeError(f"empower_derived_{resource_type.lower()}_parse_failed:{raw['id']}")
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
    """Persist the canonical network Organization and one site Location per stored Organization."""
    from process import provider_directory_uhc_scan as uhc_scan

    del timeout
    diagnostics = [diagnostics_by_type.get(resource_type) for resource_type in SCANNED_RESOURCES]
    if not all(diagnostic and uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics):
        return
    org_diagnostic = diagnostics_by_type["Organization"]
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id or not directory.is_source_storage_required():
        org_diagnostic["error"] = CLOSURE_STORAGE_ERROR
        return
    location_rows: list[dict[str, Any]] = []
    without_work_address = 0
    async for organization_row in uhc_scan._stored_rows(directory, dataset_id, "Organization"):
        location = site_location_resource(organization_row)
        if location is None:
            continue
        without_work_address += "address" not in location
        location_rows.append(_parse(directory, source_record, location, run_id=run_id))
    if location_rows and without_work_address == len(location_rows):
        # No Organization yielded a work address: stored rows lost their addresses, so fail rather than publish none.
        org_diagnostic["error"] = SITE_LOCATIONS_MISSING_ERROR
        return
    network = countycare.canonical_network_organization_resource(CANONICAL_NETWORK_ID, CANONICAL_NETWORK_NAME)
    network["identifier"] = [{"system": IDENTIFIER_SYSTEM, "value": CANONICAL_NETWORK_ID}]
    network_rows = [_parse(directory, source_record, network, run_id=run_id)]
    networks_written = await persist(directory.ProviderDirectoryOrganization, network_rows)
    locations_written = await persist(directory.ProviderDirectoryLocation, location_rows)
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + networks_written
    count_by_type["Location"] = count_by_type.get("Location", 0) + locations_written
    org_diagnostic["empower_closure"] = {
        "network_rows_written": networks_written,
        "site_locations_written": locations_written,
        "organizations_without_work_address": without_work_address,
    }
    _LOGGER.info(
        "Empower closure persisted %d network and %d site Location rows (%d organizations without work address)",
        networks_written,
        locations_written,
        without_work_address,
    )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cascade Health Alliance public 1upHealth FHIR Provider Directory helpers."""

from __future__ import annotations

import logging
from typing import Any

from process import provider_directory_countycare as countycare

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "cascade-health-alliance"
SOURCE_ID = "pdfhir_0da8ecd62cdf43135c140934"
API_BASE = "https://gateway.1up.health/v1/cascade/r4/public"
DOC_URL = "https://www.cascadehealthalliance.com/"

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

CANONICAL_NETWORK_ID = "cascade-health-alliance-network"
CANONICAL_NETWORK_NAME = "Cascade Health Alliance"
NETWORK_IDENTIFIER_SYSTEM = "https://api.cascadecompfhir.com/r4"

NETWORK_CLOSURE_STORAGE_ERROR = "cascade_network_closure_storage_required"
UNEXPECTED_NETWORK_ERROR = "cascade_unexpected_network_reference"


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Cascade Health Alliance Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Attach the canonical Cascade network reference to PractitionerRole resources lacking one."""
    if source_id != SOURCE_ID or not isinstance(resource, dict) or resource.get("resourceType") != "PractitionerRole":
        return resource, resource_url
    if countycare._existing_network_references(resource):
        return resource, resource_url
    raw_extensions = resource.get("extension")
    extensions = list(raw_extensions) if isinstance(raw_extensions, list) else []
    extensions.append(
        {
            "url": countycare.NETWORK_REFERENCE_EXTENSION_URL,
            "valueReference": {"reference": f"Organization/{CANONICAL_NETWORK_ID}"},
        }
    )
    return {**resource, "extension": extensions}, resource_url


def canonical_network_organization_resource() -> dict[str, Any]:
    """Build the Plan-Net plannet-Network Organization for the Cascade network."""
    network = countycare.canonical_network_organization_resource(CANONICAL_NETWORK_ID, CANONICAL_NETWORK_NAME)
    return {**network, "identifier": [{"system": NETWORK_IDENTIFIER_SYSTEM, "value": CANONICAL_NETWORK_ID}]}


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
    """Persist the synthesized canonical network Organization referenced by every PractitionerRole."""
    from process import provider_directory_uhc_scan as uhc_scan

    del timeout  # the canonical network is synthesized, never fetched
    if not is_source(directory, source_record) or not diagnostics_by_type:
        return
    if not all(uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()):
        return
    org_diagnostic = diagnostics_by_type.get("Organization")
    if (
        org_diagnostic is None
        or "PractitionerRole" not in diagnostics_by_type
        or not directory.is_source_storage_required()
    ):
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id:
        org_diagnostic["error"] = NETWORK_CLOSURE_STORAGE_ERROR
        return
    missing_ids, _ = await countycare._missing_network_references(directory, dataset_id, {"PractitionerRole"})
    if not missing_ids:
        return
    if missing_ids != [CANONICAL_NETWORK_ID]:
        org_diagnostic["error"] = f"{UNEXPECTED_NETWORK_ERROR}:{','.join(missing_ids)}"
        return
    org_url = f"{API_BASE}/Organization/{CANONICAL_NETWORK_ID}"
    parsed = directory.parse_fhir_resource(
        SOURCE_ID,
        canonical_network_organization_resource(),
        resource_url=org_url,
        acquisition=directory.FHIRAcquisitionContext(
            self_url=org_url,
            fetch_url=f"{API_BASE}/Organization",
            fetch_mode="rest_bundle",
            semantic_projection_as_of=directory._source_semantic_projection_as_of(source_record),
        ),
        run_id=run_id,
    )
    if parsed is None or parsed[0] is not directory.ProviderDirectoryOrganization:
        raise RuntimeError(f"cascade_network_organization_parse_failed:{CANONICAL_NETWORK_ID}")
    written = await persist(directory.ProviderDirectoryOrganization, [parsed[1]])
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
    org_diagnostic["cascade_networks"] = {"synthesized_network_ids": missing_ids, "rows_written": written}
    _LOGGER.info("Cascade network Organization closure persisted %d rows", written)

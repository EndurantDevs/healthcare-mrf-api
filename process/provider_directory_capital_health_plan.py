# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Capital Health Plan (Florida) public 1upHealth FHIR Provider Directory helpers."""

from __future__ import annotations

import dataclasses
import logging
import re
from typing import Any

from process import provider_directory_countycare as countycare

_LOGGER = logging.getLogger(__name__)

GATEWAY_BASE = "https://gateway.1up.health/v1/chp/r4"
DOC_URL = "https://capitalhealth.com/legal/transparency-in-coverage/"
ORG_NAME = "Capital Health Plan"
IDENTIFIER_SYSTEM = "https://api.capitalhealthplanfhir.com/r4"

RESOURCES = (
    "OrganizationAffiliation",
    "HealthcareService",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "InsurancePlan",
    "Endpoint",
)
FETCH_ORDER = RESOURCES
EXPECTED_NONEMPTY_RESOURCES = RESOURCES[:-1]

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 6

# The source publishes this commercial network id on every commercial affiliation but not as an Organization.
COMMERCIAL_NETWORK_ID = "ojFQzWHLn9kIhGWxHWNiLlqAo7cIkdSBeicJ0ox1up"
NETWORK_NAMES_BY_ID = {COMMERCIAL_NETWORK_ID: "Capital Health Plan Commercial"}

NETWORK_CLOSURE_STORAGE_ERROR = "capital_health_plan_network_closure_storage_required"
NETWORK_ORG_FETCH_FAILED_ERROR = "capital_health_plan_network_organization_fetch_failed"

_ONEUP_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9]{16,60}x1up$")


@dataclasses.dataclass(frozen=True)
class Product:
    entry_id: str
    route: str
    display_name: str
    source_id: str
    role_network_id: str
    missing_network_name: str

    @property
    def api_base(self) -> str:
        """Return the product's canonical FHIR base URL."""
        return f"{GATEWAY_BASE}/{self.route}"


PRODUCTS = (
    Product(
        entry_id="capital-health-plan-commercial",
        route="public-comm",
        display_name="Capital Health Plan Commercial",
        source_id="pdfhir_6c2761f2862ee0cf658a6ed6",
        role_network_id=COMMERCIAL_NETWORK_ID,
        missing_network_name="Capital Health Plan Commercial",
    ),
    Product(
        entry_id="capital-health-plan-medicare",
        route="public-ma",
        display_name="Capital Health Plan Medicare",
        source_id="pdfhir_7030b2bf8c68997d15e49d60",
        role_network_id="ZiMEnvlXxxfYxe2TmXrsFpWlxQnVPAAeE6cSVYx1up",
        missing_network_name="Capital Health Plan Medicare Advantage",
    ),
    Product(
        entry_id="capital-health-plan-individual",
        route="public-qhp",
        display_name="Capital Health Plan Individual",
        source_id="pdfhir_ab047c5c56b40527f36aa317",
        role_network_id="G7c6QnU0DSMDzuxJHJwZBxkkqkpPYALrxyzTW8x1up",
        missing_network_name="Capital Health Plan Individual",
    ),
)
API_BASES = tuple(product.api_base for product in PRODUCTS)
SOURCE_IDS = tuple(product.source_id for product in PRODUCTS)
_PRODUCT_BY_BASE = {product.api_base: product for product in PRODUCTS}
_PRODUCT_BY_SOURCE_ID = {product.source_id: product for product in PRODUCTS}


def product_for_source(directory: Any, source_record: dict[str, Any]) -> Product | None:
    """Return the product whose canonical route matches the source record, if any."""
    return _PRODUCT_BY_BASE.get(
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    )


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the three canonical Capital Health Plan product routes."""
    return product_for_source(directory, source_record) is not None


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Give a PractitionerRole without any network reference the product's in-network reference."""
    product = _PRODUCT_BY_SOURCE_ID.get(source_id)
    if (
        product is None
        or not isinstance(resource, dict)
        or resource.get("resourceType") != "PractitionerRole"
        or countycare._existing_network_references(resource)
    ):
        return resource, resource_url
    raw_extensions = resource.get("extension")
    extensions = list(raw_extensions) if isinstance(raw_extensions, list) else []
    extensions.append(
        {
            "url": countycare.NETWORK_REFERENCE_EXTENSION_URL,
            "valueReference": {"reference": f"Organization/{product.role_network_id}"},
        }
    )
    return {**resource, "extension": extensions}, resource_url


def network_organization_resource(resource_id: str, name: str) -> dict[str, Any]:
    """Build the Plan-Net network Organization for a referenced id the source does not publish."""
    network_by_field = countycare.canonical_network_organization_resource(resource_id, name)
    network_by_field["identifier"] = [{"system": IDENTIFIER_SYSTEM, "value": resource_id}]
    return network_by_field


async def _missing_network_ids(directory: Any, dataset_id: str, scanned_types: set[str]) -> list[str]:
    from process import provider_directory_uhc_scan as uhc_scan

    existing_ids = set()
    async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "Organization"):
        resource_id = directory._clean_text(stored_row.get("resource_id"))
        if resource_id:
            existing_ids.add(resource_id)
    referenced_ids = set()
    for resource_type in ("PractitionerRole", "OrganizationAffiliation"):
        if resource_type not in scanned_types:
            continue
        async for stored_row in uhc_scan._stored_rows(directory, dataset_id, resource_type):
            for reference in stored_row.get("network_refs") or ():
                network_id = countycare._safe_organization_id(directory, reference)
                if network_id:
                    referenced_ids.add(network_id)
    return sorted(referenced_ids - existing_ids)


async def _network_organization(
    directory: Any, source_record: dict[str, Any], product: Product, network_id: str, *, timeout: int
) -> tuple[dict[str, Any] | None, str | None]:
    """Read a missing network by id; only a clean 404 on a source-shaped id is synthesized."""
    org_url = f"{product.api_base}/Organization/{network_id}"
    status, response_by_field, error, _ = await directory._fetch_source_json(source_record, org_url, timeout=timeout)
    if (
        status == 200
        and not error
        and isinstance(response_by_field, dict)
        and response_by_field.get("resourceType") == "Organization"
        and response_by_field.get("id") == network_id
    ):
        return response_by_field, "rest_read"
    if status == 404 and not error and _ONEUP_RESOURCE_ID_RE.fullmatch(network_id):
        name = NETWORK_NAMES_BY_ID.get(network_id, product.missing_network_name)
        return network_organization_resource(network_id, name), "rest_bundle"
    return None, None


def _parse_network_row(
    directory: Any, source_record: dict[str, Any], product: Product, network_id: str, raw_org, fetch_mode, run_id
) -> dict[str, Any]:
    org_url = f"{product.api_base}/Organization/{network_id}"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=org_url,
        fetch_url=org_url if fetch_mode == "rest_read" else f"{product.api_base}/Organization",
        fetch_mode=fetch_mode,
        semantic_projection_as_of=directory._source_semantic_projection_as_of(source_record),
    )
    parsed = directory.parse_fhir_resource(
        product.source_id, raw_org, resource_url=org_url, acquisition=acquisition, run_id=run_id
    )
    if parsed is None or parsed[0] is not directory.ProviderDirectoryOrganization:
        raise RuntimeError(f"capital_health_plan_network_organization_parse_failed:{network_id}")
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
    """Persist every network Organization referenced by roles and affiliations but absent from the scan."""
    from process import provider_directory_uhc_scan as uhc_scan

    product = product_for_source(directory, source_record)
    if product is None or not diagnostics_by_type:
        return
    if not all(uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()):
        return
    org_diagnostic = diagnostics_by_type.get("Organization")
    scanned_types = set(diagnostics_by_type)
    if (
        org_diagnostic is None
        or not ({"PractitionerRole", "OrganizationAffiliation"} & scanned_types)
        or not directory.is_source_storage_required()
    ):
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id:
        org_diagnostic["error"] = NETWORK_CLOSURE_STORAGE_ERROR
        return
    missing_ids = await _missing_network_ids(directory, dataset_id, scanned_types)
    if not missing_ids:
        return
    parsed_rows, fetched_ids, synthesized_ids = [], [], []
    for network_id in missing_ids:
        raw_org, fetch_mode = await _network_organization(
            directory, source_record, product, network_id, timeout=timeout
        )
        if raw_org is None:
            org_diagnostic["error"] = f"{NETWORK_ORG_FETCH_FAILED_ERROR}:{network_id}"
            return
        (fetched_ids if fetch_mode == "rest_read" else synthesized_ids).append(network_id)
        parsed_rows.append(
            _parse_network_row(directory, source_record, product, network_id, raw_org, fetch_mode, run_id)
        )
    written = await persist(directory.ProviderDirectoryOrganization, parsed_rows)
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
    org_diagnostic["capital_health_plan_networks"] = {
        "resolved_network_ids": missing_ids,
        "fetched_network_ids": fetched_ids,
        "synthesized_network_ids": synthesized_ids,
        "rows_written": written,
    }
    _LOGGER.info(
        "Capital Health Plan %s network closure persisted %d rows (fetched=%s synthesized=%s)",
        product.entry_id,
        written,
        fetched_ids,
        synthesized_ids,
    )

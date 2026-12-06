# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CommunityCare of Oklahoma public 1upHealth FHIR Provider Directory helpers."""

from __future__ import annotations

from typing import Any

from process import provider_directory_countycare as countycare

DOC_URL = "https://www.ccok.com/members/interoperability.asp"
HOST_BASE = "https://api.communitycarefhir.com/r4"
# entry_id -> (route, source_id, network label used for networks only named by InsurancePlan)
PRODUCTS = {
    "communitycare-ok-commercial": ("public-prod-comm", "pdfhir_dbbe76d4162343a681ef8f4f", "CommunityCare"),
    "communitycare-ok-medicare": (
        "public-prod-ma",
        "pdfhir_eb2c57e06146a8b4b3ed4edd",
        "CommunityCare Medicare Advantage",
    ),
    "communitycare-ok-marketplace": ("public-prod-qhp", "pdfhir_d38e59588eed5cbec316a79e", "CommunityCare Marketplace"),
}
API_BASES = tuple(f"{HOST_BASE}/{route}" for route, _source_id, _label in PRODUCTS.values())
SOURCE_IDS = tuple(source_id for _route, source_id, _label in PRODUCTS.values())
NETWORK_LABEL_BY_BASE = {f"{HOST_BASE}/{route}": label for route, _source_id, label in PRODUCTS.values()}
SOURCE_ID_BY_BASE = {f"{HOST_BASE}/{route}": source_id for route, source_id, _label in PRODUCTS.values()}

# HealthcareService and Endpoint are empty search sets on every route.
RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60

NETWORK_CLOSURE_STORAGE_ERROR = "communitycare_ok_network_closure_storage_required"
NETWORK_ORG_FETCH_FAILED_ERROR = "communitycare_ok_network_organization_fetch_failed"


def _base(directory: Any, source_record: dict[str, Any]) -> str | None:
    return directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the three canonical CommunityCare product bases."""
    return _base(directory, source_record) in SOURCE_ID_BY_BASE


async def _plan_names_by_network(directory: Any, dataset_id: str) -> dict[str, set[str]]:
    from process import provider_directory_uhc_scan as uhc_scan

    names_by_network: dict[str, set[str]] = {}
    async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "InsurancePlan"):
        name = directory._clean_text(stored_row.get("name"))
        for reference in stored_row.get("network_refs") or ():
            network_id = countycare._safe_organization_id(directory, reference)
            if network_id and name:
                names_by_network.setdefault(network_id, set()).add(name.title())
    return names_by_network


async def _network_organization(
    directory: Any,
    source_record: dict[str, Any],
    api_base: str,
    network_id: str,
    plan_names: set[str],
    *,
    timeout: int,
) -> tuple[dict[str, Any] | None, str | None]:
    """Read the network Organization; synthesize it only when it is 404 and named by InsurancePlan.network."""
    status, response_by_field, error, _ = await directory._fetch_source_json(
        source_record,
        f"{api_base}/Organization/{network_id}",
        timeout=directory._source_resource_timeout(source_record, "Organization", timeout),
    )
    if (
        status == 200
        and not error
        and isinstance(response_by_field, dict)
        and response_by_field.get("resourceType") == "Organization"
        and response_by_field.get("id") == network_id
    ):
        return response_by_field, "rest_read"
    if status == 404 and not error and plan_names:
        label = NETWORK_LABEL_BY_BASE[api_base]
        organization = countycare.canonical_network_organization_resource(
            network_id, f"{label} Network ({', '.join(sorted(plan_names))})"
        )
        organization["identifier"] = [{"system": HOST_BASE, "value": network_id}]
        return organization, "rest_bundle"
    return None, None


async def _network_organization_row(
    directory: Any,
    source_record: dict[str, Any],
    network_id: str,
    plan_names: set[str],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[dict[str, Any] | None, bool]:
    """Return the parsed network Organization row and whether it was synthesized, or None to fail closed."""
    api_base = _base(directory, source_record)
    raw_org, fetch_mode = await _network_organization(
        directory, source_record, api_base, network_id, plan_names, timeout=timeout
    )
    if raw_org is None or fetch_mode is None:
        return None, False
    org_url = f"{api_base}/Organization/{network_id}"
    parsed = directory.parse_fhir_resource(
        SOURCE_ID_BY_BASE[api_base],
        raw_org,
        resource_url=org_url,
        acquisition=directory.FHIRAcquisitionContext(
            self_url=org_url,
            fetch_url=org_url if fetch_mode == "rest_read" else f"{api_base}/Organization",
            fetch_mode=fetch_mode,
            semantic_projection_as_of=directory._source_semantic_projection_as_of(source_record),
        ),
        run_id=run_id,
    )
    if parsed is None or parsed[0] is not directory.ProviderDirectoryOrganization:
        return None, False
    return parsed[1], fetch_mode == "rest_bundle"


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
    """Persist plannet-Network Organizations that roles and affiliations reference but the scan did not return."""
    from process import provider_directory_uhc_scan as uhc_scan

    if not (is_source(directory, source_record) and diagnostics_by_type) or not all(
        uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()
    ):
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
    missing_ids, _pharmacy_only_ids = await countycare._missing_network_references(directory, dataset_id, scanned_types)
    if not missing_ids:
        return
    plan_names_by_network = await _plan_names_by_network(directory, dataset_id)
    parsed_rows: list[dict[str, Any]] = []
    synthesized_ids: list[str] = []
    for network_id in missing_ids:
        parsed_row, is_synthesized = await _network_organization_row(
            directory,
            source_record,
            network_id,
            plan_names_by_network.get(network_id, set()),
            timeout=timeout,
            run_id=run_id,
        )
        if parsed_row is None:
            org_diagnostic["error"] = f"{NETWORK_ORG_FETCH_FAILED_ERROR}:{network_id}"
            return
        parsed_rows.append(parsed_row)
        if is_synthesized:
            synthesized_ids.append(network_id)
    written = await persist(directory.ProviderDirectoryOrganization, parsed_rows)
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
    org_diagnostic["communitycare_ok_networks"] = {
        "resolved_network_ids": missing_ids,
        "synthesized_network_ids": synthesized_ids,
        "rows_written": written,
    }

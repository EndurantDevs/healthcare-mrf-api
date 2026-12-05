# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CountyCare Health Plan public 1upHealth FHIR Provider Directory helpers."""

from __future__ import annotations

import logging
import re
from typing import Any

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "countycare"
SOURCE_ID = "pdfhir_a7f6e026c1561c77c2481d0a"
API_BASE = "https://api.cookcountyhealthfhir.com/r4/publiccountycare"
DOC_URL = "https://countycare.com/transparency-in-coverage/"

POPULATED_RESOURCES = (
    "Organization",
    "Location",
    "Practitioner",
    "PractitionerRole",
    "OrganizationAffiliation",
)
RESOURCES = POPULATED_RESOURCES + (
    "InsurancePlan",
    "HealthcareService",
    "Endpoint",
)
FETCH_ORDER = (
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "OrganizationAffiliation",
    "Location",
    "InsurancePlan",
    "HealthcareService",
    "Endpoint",
)
EXPECTED_NONEMPTY_RESOURCES = POPULATED_RESOURCES

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 5

COUNTCARE_IDENTIFIER_SYSTEM = "https://api.cookcountyhealthfhir.com/r4"
NETWORK_REFERENCE_EXTENSION_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"

CANONICAL_NETWORK_ID = "countycare-network"
CANONICAL_NETWORK_NAME = "CountyCare Health Plan"
PHARMACY_NETWORK_NAME = "CountyCare Health Plan Pharmacy Network"

NETWORK_CLOSURE_STORAGE_ERROR = "countycare_network_closure_storage_required"
NETWORK_ORG_FETCH_FAILED_ERROR = "countycare_network_organization_fetch_failed"

_SAFE_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_ONEUP_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9]{16,60}x1up$")


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical CountyCare Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _existing_network_references(resource: dict[str, Any]) -> set[str]:
    refs: set[str] = set()
    for entry in resource.get("network") or []:
        if isinstance(entry, dict) and isinstance(entry.get("reference"), str) and entry["reference"].strip():
            refs.add(entry["reference"].strip())
    for extension_by_field in resource.get("extension") or []:
        if not isinstance(extension_by_field, dict):
            continue
        ext_url = str(extension_by_field.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()
        if ext_url != NETWORK_REFERENCE_EXTENSION_URL.lower():
            continue
        value_ref = extension_by_field.get("valueReference")
        raw_ref = value_ref.get("reference") if isinstance(value_ref, dict) else None
        if isinstance(raw_ref, str) and raw_ref.strip():
            refs.add(raw_ref.strip())
    return refs


def _normalize_practitioner_role(resource: dict[str, Any]) -> dict[str, Any]:
    if _existing_network_references(resource):
        return resource
    raw_extensions = resource.get("extension")
    extensions = list(raw_extensions) if isinstance(raw_extensions, list) else []
    extensions.append(
        {
            "url": NETWORK_REFERENCE_EXTENSION_URL,
            "valueReference": {"reference": f"Organization/{CANONICAL_NETWORK_ID}"},
        }
    )
    return {**resource, "extension": extensions}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Attach the canonical CountyCare network reference to PractitionerRole resources lacking one."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    if resource.get("resourceType") == "PractitionerRole":
        return _normalize_practitioner_role(resource), resource_url
    return resource, resource_url


def canonical_network_organization_resource(resource_id: str, name: str) -> dict[str, Any]:
    """Build a Plan-Net plannet-Network Organization resource for CountyCare."""
    return {
        "resourceType": "Organization",
        "id": resource_id,
        "meta": {"profile": [PLANNET_NETWORK_PROFILE]},
        "identifier": [{"system": COUNTCARE_IDENTIFIER_SYSTEM, "value": resource_id}],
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
        "name": name,
    }


def _safe_organization_id(directory: Any, reference: Any) -> str | None:
    identity = directory._organization_reference_identity(reference)
    if not identity or not identity.startswith("organization/"):
        return None
    resource_id = identity.split("/", 1)[1].strip()
    if resource_id in {"", ".", ".."} or not _SAFE_RESOURCE_ID_RE.fullmatch(resource_id):
        return None
    return resource_id


def _is_pharmacy_affiliation(stored_row: dict[str, Any]) -> bool:
    for coding in stored_row.get("code_codes") or ():
        if isinstance(coding, dict) and str(coding.get("code") or "").strip().lower() == "pharmacy":
            return True
    return False


async def _missing_network_references(
    directory: Any,
    dataset_id: str,
    scanned_types: set[str],
) -> tuple[list[str], set[str]]:
    from process import provider_directory_uhc_scan as uhc_scan

    existing_org_ids: set[str] = set()
    async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "Organization"):
        resource_id = directory._clean_text(stored_row.get("resource_id"))
        if resource_id:
            existing_org_ids.add(resource_id)

    referenced_ids: set[str] = set()
    pharmacy_only_ids: set[str] = set()
    non_pharmacy_ids: set[str] = set()

    if "PractitionerRole" in scanned_types:
        async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "PractitionerRole"):
            for reference in stored_row.get("network_refs") or ():
                network_id = _safe_organization_id(directory, reference)
                if network_id:
                    referenced_ids.add(network_id)
                    non_pharmacy_ids.add(network_id)

    if "OrganizationAffiliation" in scanned_types:
        async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "OrganizationAffiliation"):
            is_pharmacy = _is_pharmacy_affiliation(stored_row)
            for reference in stored_row.get("network_refs") or ():
                network_id = _safe_organization_id(directory, reference)
                if not network_id:
                    continue
                referenced_ids.add(network_id)
                if is_pharmacy:
                    pharmacy_only_ids.add(network_id)
                else:
                    non_pharmacy_ids.add(network_id)

    missing_ids = sorted(referenced_ids - existing_org_ids)
    return missing_ids, pharmacy_only_ids - non_pharmacy_ids


async def _resolve_missing_network_organization(
    directory: Any,
    source_record: dict[str, Any],
    network_id: str,
    *,
    is_pharmacy_only: bool,
    timeout: int,
) -> tuple[dict[str, Any] | None, str | None]:
    """Persist the canonical network or resolve/synthesize a 404 pharmacy network Organization."""
    if network_id == CANONICAL_NETWORK_ID:
        return canonical_network_organization_resource(network_id, CANONICAL_NETWORK_NAME), "rest_bundle"
    org_url = f"{API_BASE}/Organization/{network_id}"
    status, response_by_field, error, _ = await directory._fetch_source_json(source_record, org_url, timeout=timeout)
    if (
        status == 200
        and not error
        and isinstance(response_by_field, dict)
        and response_by_field.get("resourceType") == "Organization"
        and response_by_field.get("id") == network_id
    ):
        return response_by_field, "rest_read"
    if status == 404 and not error and is_pharmacy_only and _ONEUP_RESOURCE_ID_RE.fullmatch(network_id):
        return canonical_network_organization_resource(network_id, PHARMACY_NETWORK_NAME), "rest_bundle"
    return None, None


def _parse_network_organization_row(
    directory: Any,
    network_id: str,
    raw_org: dict[str, Any],
    *,
    fetch_mode: str,
    semantic_as_of: Any,
    run_id: str | None,
) -> dict[str, Any]:
    org_url = f"{API_BASE}/Organization/{network_id}"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=org_url,
        fetch_url=org_url if fetch_mode == "rest_read" else f"{API_BASE}/Organization",
        fetch_mode=fetch_mode,
        semantic_projection_as_of=semantic_as_of,
    )
    parsed = directory.parse_fhir_resource(
        SOURCE_ID,
        raw_org,
        resource_url=org_url,
        acquisition=acquisition,
        run_id=run_id,
    )
    if parsed is None or parsed[0] is not directory.ProviderDirectoryOrganization:
        raise RuntimeError(f"countycare_network_organization_parse_failed:{network_id}")
    return parsed[1]


async def _build_missing_network_rows(
    directory: Any,
    source_record: dict[str, Any],
    missing_ids: list[str],
    pharmacy_only_ids: set[str],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[list[dict[str, Any]] | None, list[str], list[str], str | None]:
    semantic_as_of = directory._source_semantic_projection_as_of(source_record)
    parsed_rows: list[dict[str, Any]] = []
    fetched_ids: list[str] = []
    synthesized_ids: list[str] = []
    for network_id in missing_ids:
        raw_org, fetch_mode = await _resolve_missing_network_organization(
            directory,
            source_record,
            network_id,
            is_pharmacy_only=network_id in pharmacy_only_ids,
            timeout=timeout,
        )
        if raw_org is None or fetch_mode is None:
            return None, fetched_ids, synthesized_ids, f"{NETWORK_ORG_FETCH_FAILED_ERROR}:{network_id}"
        (fetched_ids if fetch_mode == "rest_read" else synthesized_ids).append(network_id)
        parsed_rows.append(
            _parse_network_organization_row(
                directory,
                network_id,
                raw_org,
                fetch_mode=fetch_mode,
                semantic_as_of=semantic_as_of,
                run_id=run_id,
            )
        )
    return parsed_rows, fetched_ids, synthesized_ids, None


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
    """Resolve or persist missing plannet-Network Organizations referenced by roles and affiliations."""
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record) or not diagnostics_by_type:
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
    missing_ids, pharmacy_only_ids = await _missing_network_references(directory, dataset_id, scanned_types)
    if not missing_ids:
        return
    parsed_rows, fetched_ids, synthesized_ids, fetch_error = await _build_missing_network_rows(
        directory,
        source_record,
        missing_ids,
        pharmacy_only_ids,
        timeout=timeout,
        run_id=run_id,
    )
    if fetch_error is not None or parsed_rows is None:
        org_diagnostic["error"] = fetch_error or NETWORK_ORG_FETCH_FAILED_ERROR
        return
    written = await persist(directory.ProviderDirectoryOrganization, parsed_rows)
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
    org_diagnostic["countycare_networks"] = {
        "resolved_network_ids": missing_ids,
        "fetched_network_ids": fetched_ids,
        "synthesized_network_ids": synthesized_ids,
        "rows_written": written,
    }
    _LOGGER.info(
        "CountyCare network Organization closure persisted %d rows (fetched=%s synthesized=%s)",
        written,
        fetched_ids,
        synthesized_ids,
    )

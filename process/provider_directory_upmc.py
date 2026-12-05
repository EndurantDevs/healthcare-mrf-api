# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""UPMC Health Plan public Bulk FHIR R4 Provider Directory helpers."""

from __future__ import annotations

import logging
import re
import time
import urllib.parse
from typing import Any

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "upmc"
SOURCE_ID = "pdfhir_3d8542d6efd2a20aeaaa5bd1"
API_BASE = "https://apis.upmchp.com/FHIR/R4"
DOC_URL = "https://www.upmchealthplan.com/interop/api-documentation"
DEVPORTAL_URL = "https://www.upmchealthplan.com/interop/"
GROUP_EXPORT_URL = f"{API_BASE}/Group/ProviderDirectory/$export"
EXPORT_STATUS_URL = "https://apis.upmchp.com/fhir/R4/Group/ProviderDirectory/$exportStatus"

ALLOWED_EXPORT_HOSTS = frozenset({"apis.upmchp.com"})
ALLOWED_OUTPUT_HOSTS = frozenset({"content.upmchp.com"})

RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
)
EXPECTED_NONEMPTY_RESOURCES = (
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
    "Location",
    "HealthcareService",
)
OPTIONAL_RESOURCES = frozenset({"InsurancePlan"})
RESOURCE_FETCH_ORDER = (
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
    "Location",
    "HealthcareService",
    "InsurancePlan",
)

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
RESOURCE_SCAN_CONCURRENCY = 4
CHECKPOINT_STATE_KEY = "upmc_bulk_ndjson"

PAYER_ORGANIZATION_ID = "----1"
PAYER_ORGANIZATION_REF = f"Organization/{PAYER_ORGANIZATION_ID}"
UPSTREAM_PAYER_ORGANIZATION_REF = "Organization/--1"
PAYER_DISPLAY_NAME = "UPMC Health Plan"
PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
PLANNET_NETWORK_REF_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
NETWORK_IDENTIFIER_SYSTEM = "https://www.upmchealthplan.com/fhir/NetworkIdentifier"

NETWORK_CLOSURE_STORAGE_ERROR = "upmc_network_closure_storage_required"

_NETWORK_SHORT_REF_RE = re.compile(r"^Network/([A-Za-z0-9.-]{1,56})$")
_CANONICAL_NETWORK_ID_RE = re.compile(r"^Network-([A-Za-z0-9.-]{1,56})$")
_SAFE_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical UPMC Health Plan Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def is_allowed_export_url(url: str) -> bool:
    """Require credential-free HTTPS URLs on the canonical UPMC export host."""
    parsed = urllib.parse.urlsplit(url)
    host = (parsed.hostname or "").rstrip(".").lower()
    return (
        parsed.scheme == "https"
        and host in ALLOWED_EXPORT_HOSTS
        and (parsed.port or 443) == 443
        and not parsed.username
        and not parsed.password
        and not parsed.fragment
    )


def is_allowed_output_url(url: str) -> bool:
    """Require credential-free HTTPS URLs on UPMC's bulk NDJSON content host."""
    parsed = urllib.parse.urlsplit(url)
    host = (parsed.hostname or "").rstrip(".").lower()
    return (
        parsed.scheme == "https"
        and host in ALLOWED_OUTPUT_HOSTS
        and (parsed.port or 443) == 443
        and not parsed.username
        and not parsed.password
        and not parsed.fragment
    )


def _coordinate_float(raw_value: Any) -> float | None:
    if isinstance(raw_value, bool) or raw_value is None:
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if parsed == parsed else None


def _normalize_location(resource: dict[str, Any]) -> dict[str, Any]:
    """Repair swapped US (longitude, latitude) pairs emitted in UPMC Location.position."""
    position = resource.get("position")
    if not isinstance(position, dict):
        return resource
    latitude = _coordinate_float(position.get("latitude"))
    longitude = _coordinate_float(position.get("longitude"))
    if latitude is None or longitude is None:
        return resource
    if not (-180.0 <= latitude <= -60.0 and 15.0 <= longitude <= 72.0):
        return resource
    return {
        **resource,
        "position": {
            **position,
            "latitude": position["longitude"],
            "longitude": position["latitude"],
        },
    }


def _normalize_organization_affiliation(resource: dict[str, Any]) -> dict[str, Any]:
    """Align upstream Organization/--1 payer references to Organization/----1."""
    organization = resource.get("organization")
    if not isinstance(organization, dict):
        return resource
    raw_ref = organization.get("reference")
    if not isinstance(raw_ref, str) or raw_ref.strip() != UPSTREAM_PAYER_ORGANIZATION_REF:
        return resource
    return {
        **resource,
        "organization": {
            **organization,
            "reference": PAYER_ORGANIZATION_REF,
        },
    }


def _normalized_network_reference(raw_reference: Any) -> Any:
    if not isinstance(raw_reference, str):
        return raw_reference
    match = _NETWORK_SHORT_REF_RE.fullmatch(raw_reference.strip())
    if not match:
        return raw_reference
    return f"Organization/Network-{match[1]}"


def _normalize_practitioner_role(resource: dict[str, Any]) -> dict[str, Any]:
    """Rewrite Network/<id> Plan-Net network-reference extensions to Organization/Network-<id>."""
    raw_extensions = resource.get("extension")
    if not isinstance(raw_extensions, list):
        return resource
    has_changes = False
    normalized_extensions: list[Any] = []
    for extension_by_field in raw_extensions:
        if not isinstance(extension_by_field, dict):
            normalized_extensions.append(extension_by_field)
            continue
        ext_url = str(extension_by_field.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()
        value_ref = extension_by_field.get("valueReference")
        if ext_url != PLANNET_NETWORK_REF_URL.lower() or not isinstance(value_ref, dict):
            normalized_extensions.append(extension_by_field)
            continue
        raw_ref = value_ref.get("reference")
        updated_ref = _normalized_network_reference(raw_ref)
        if updated_ref == raw_ref:
            normalized_extensions.append(extension_by_field)
            continue
        has_changes = True
        normalized_extensions.append(
            {
                **extension_by_field,
                "valueReference": {**value_ref, "reference": updated_ref},
            }
        )
    if not has_changes:
        return resource
    return {**resource, "extension": normalized_extensions}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Normalize UPMC Location coordinates, payer references, and PractitionerRole network references."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType")
    if resource_type == "Location":
        return _normalize_location(resource), resource_url
    if resource_type == "OrganizationAffiliation":
        return _normalize_organization_affiliation(resource), resource_url
    if resource_type == "PractitionerRole":
        return _normalize_practitioner_role(resource), resource_url
    return resource, resource_url


def canonical_network_name(resource_id: str) -> str | None:
    """Derive a stable display name for a referenced UPMC Network-<id> Organization."""
    match = _CANONICAL_NETWORK_ID_RE.fullmatch(resource_id)
    if not match:
        return None
    return f"{PAYER_DISPLAY_NAME} Network {match[1]}"


def canonical_network_organization_resource(resource_id: str, name: str) -> dict[str, Any]:
    """Build a plannet-Network Organization linked to UPMC Health Plan (Organization/----1)."""
    return {
        "resourceType": "Organization",
        "id": resource_id,
        "meta": {"profile": [PLANNET_NETWORK_PROFILE]},
        "identifier": [{"system": NETWORK_IDENTIFIER_SYSTEM, "value": resource_id}],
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
        "partOf": {
            "reference": PAYER_ORGANIZATION_REF,
            "type": "Organization",
            "display": PAYER_DISPLAY_NAME,
        },
    }


def _safe_network_organization_id(directory: Any, reference: Any) -> str | None:
    identity = directory._organization_reference_identity(reference)
    if not identity or not identity.startswith("organization/"):
        return None
    resource_id = identity.split("/", 1)[1].strip()
    if not _SAFE_RESOURCE_ID_RE.fullmatch(resource_id) or canonical_network_name(resource_id) is None:
        return None
    return resource_id


async def _missing_network_organization_ids(directory: Any, dataset_id: str) -> list[str]:
    from process import provider_directory_uhc_scan as uhc_scan

    existing_org_ids: set[str] = set()
    async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "Organization"):
        resource_id = directory._clean_text(stored_row.get("resource_id"))
        if resource_id:
            existing_org_ids.add(resource_id)

    referenced_network_ids: set[str] = set()
    for owner_type in ("PractitionerRole", "OrganizationAffiliation"):
        async for stored_row in uhc_scan._stored_rows(directory, dataset_id, owner_type):
            for reference in stored_row.get("network_refs") or ():
                network_id = _safe_network_organization_id(directory, reference)
                if network_id:
                    referenced_network_ids.add(network_id)

    return sorted(referenced_network_ids - existing_org_ids)


def _parse_network_organization_row(
    directory: Any,
    network_id: str,
    raw_org: dict[str, Any],
    *,
    semantic_as_of: Any,
    run_id: str | None,
) -> dict[str, Any]:
    org_url = f"{API_BASE}/Organization/{network_id}"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=org_url,
        fetch_url=EXPORT_STATUS_URL,
        fetch_mode="bulk_ndjson",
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
        raise RuntimeError(f"upmc_network_organization_parse_failed:{network_id}")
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
    """Persist missing plannet-Network Organizations referenced by PractitionerRole or OrganizationAffiliation."""
    from process import provider_directory_uhc_scan as uhc_scan

    del timeout
    if not is_source(directory, source_record) or not diagnostics_by_type:
        return
    if not all(uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()):
        return
    org_diagnostic = diagnostics_by_type.get("Organization")
    if org_diagnostic is None or not directory.is_source_storage_required():
        return
    if "PractitionerRole" not in diagnostics_by_type and "OrganizationAffiliation" not in diagnostics_by_type:
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id:
        org_diagnostic["error"] = NETWORK_CLOSURE_STORAGE_ERROR
        return
    missing_ids = await _missing_network_organization_ids(directory, dataset_id)
    if not missing_ids:
        return
    semantic_as_of = directory._source_semantic_projection_as_of(source_record)
    parsed_rows = [
        _parse_network_organization_row(
            directory,
            network_id,
            canonical_network_organization_resource(network_id, canonical_network_name(network_id) or network_id),
            semantic_as_of=semantic_as_of,
            run_id=run_id,
        )
        for network_id in missing_ids
    ]
    written = await persist(directory.ProviderDirectoryOrganization, parsed_rows)
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
    org_diagnostic["upmc_networks"] = {
        "synthesized_network_ids": missing_ids,
        "rows_written": written,
    }
    _LOGGER.info(
        "UPMC network Organization closure persisted %d rows (%d distinct networks)",
        written,
        len(missing_ids),
    )


def _probe_result(
    *,
    status: str,
    http_status: int | None,
    elapsed_ms: int,
    url: str,
    error: str | None,
    run_id: str | None,
    manifest: Any | None = None,
) -> dict[str, Any]:
    probe_dict: dict[str, Any] = {
        "status": status,
        "http_status": http_status,
        "response_time_ms": elapsed_ms,
        "url": url,
        "api_base": API_BASE,
        "error": error,
        "run_id": run_id,
        "credential": None,
    }
    if manifest is not None:
        probe_dict["bulk_export_manifest"] = {
            "status_url": manifest.status_url,
            "transaction_time": manifest.transaction_time,
            "output_types": sorted(manifest.outputs_by_type),
        }
    return probe_dict


async def probe(
    directory: Any,
    source_record: dict[str, Any],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Qualify UPMC via /metadata and unauthenticated Group/ProviderDirectory/$export."""
    from process import provider_directory_upmc_bulk as upmc_bulk

    started = time.monotonic()
    metadata_url = f"{API_BASE}/metadata"
    status_code, capability_payload, fetch_error, _elapsed = await directory._fetch_source_json(
        source_record, metadata_url, timeout=timeout
    )
    elapsed_ms = int((time.monotonic() - started) * 1000)
    is_valid_capability = (
        not fetch_error
        and status_code == 200
        and isinstance(capability_payload, dict)
        and capability_payload.get("resourceType") == "CapabilityStatement"
    )
    if not is_valid_capability:
        probe_status = "metadata_error" if status_code == 200 else "unreachable"
        capability = capability_payload if isinstance(capability_payload, dict) else None
        probe_dict = _probe_result(
            status=probe_status,
            http_status=status_code,
            elapsed_ms=elapsed_ms,
            url=metadata_url,
            error=fetch_error or f"unexpected_metadata_status_{status_code}",
            run_id=run_id,
        )
        return probe_dict, capability
    manifest, manifest_error = await upmc_bulk.discover_export_manifest(directory, timeout=timeout)
    elapsed_ms = int((time.monotonic() - started) * 1000)
    if manifest_error or manifest is None:
        probe_dict = _probe_result(
            status="resource_error",
            http_status=status_code,
            elapsed_ms=elapsed_ms,
            url=GROUP_EXPORT_URL,
            error=manifest_error or "upmc_bulk_manifest_unavailable",
            run_id=run_id,
        )
        return probe_dict, capability_payload
    probe_dict = _probe_result(
        status="valid",
        http_status=200,
        elapsed_ms=elapsed_ms,
        url=metadata_url,
        error=None,
        run_id=run_id,
        manifest=manifest,
    )
    return probe_dict, capability_payload

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""UCare public FHIR Provider Directory helpers."""

from __future__ import annotations

import hashlib
import logging
import re
import urllib.parse
from dataclasses import dataclass
from typing import Any

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "ucare"
SOURCE_ID = "pdfhir_0e5ac772cfc00146b0f97923"
API_BASE = "https://api.ucarefhir.com/r4/public"
DOC_URL = "https://www.ucare.org/legal-notices/interoperability"

POPULATED_RESOURCES = (
    "Organization",
    "PractitionerRole",
    "Practitioner",
    "Location",
    "OrganizationAffiliation",
)
RESOURCES = POPULATED_RESOURCES + (
    "InsurancePlan",
    "HealthcareService",
    "Endpoint",
)
EXPECTED_NONEMPTY_RESOURCES = POPULATED_RESOURCES

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 8
REFERENCE_CLOSURE_CONCURRENCY = 8

UCARE_IDENTIFIER_SYSTEM = "https://api.ucarefhir.com/r4"
PLANNET_NETWORK_REFERENCE_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
PLANNET_ORGANIZATION_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Organization"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"

PAYER_ORGANIZATION_ID = "ucare-payer"
PAYER_ORGANIZATION_REF = f"Organization/{PAYER_ORGANIZATION_ID}"
PAYER_ORGANIZATION_NAME = "UCare"
NETWORK_ID_PREFIX = "ucare-network-"

CLOSURE_STORAGE_ERROR = "ucare_reference_closure_storage_required"
CLOSURE_FETCH_FAILED_ERROR = "ucare_reference_closure_fetch_failed"
NETWORK_DISPLAY_FETCH_FAILED_ERROR = "ucare_network_display_fetch_failed"

_SLUG_SPLIT_RE = re.compile(r"[^a-z0-9]+")
_NETWORK_ID_RE = re.compile(r"^ucare-network-([a-z0-9-]+)-([0-9a-f]{12})$")
_OBSERVED_NETWORK_NAME_BY_ID: dict[str, str] = {}


@dataclass(frozen=True)
class _ClosureRunContext:
    """Shared parameters for post-scan UCare reference and network closure."""

    directory: Any
    source_record: dict[str, Any]
    persist: Any
    diagnostics_by_type: dict[str, dict[str, Any]]
    count_by_type: dict[str, int]
    timeout: int
    run_id: str | None


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical UCare public Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _clean_display_name(raw_display: Any) -> str | None:
    if not isinstance(raw_display, str):
        return None
    cleaned = " ".join(raw_display.split()).strip()
    return cleaned or None


def canonical_network_id(display_name: str) -> str:
    """Build a deterministic HL7 FHIR R4 Organization id from a UCare network display name."""
    cleaned = _clean_display_name(display_name)
    if not cleaned:
        raise ValueError("empty_ucare_network_display_name")
    slug = _SLUG_SPLIT_RE.sub("-", cleaned.lower()).strip("-")
    slug = slug[:36].rstrip("-") or "network"
    digest = hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:12]
    return f"{NETWORK_ID_PREFIX}{slug}-{digest}"


def is_synthetic_organization_id(resource_id: str) -> bool:
    """Identify canonical UCare payer and display-derived network Organization ids."""
    return resource_id == PAYER_ORGANIZATION_ID or resource_id.startswith(NETWORK_ID_PREFIX)


def fallback_network_name_from_id(network_id: str) -> str:
    """Derive a readable network label when a crash-resume sample resource is no longer live."""
    match = _NETWORK_ID_RE.fullmatch(network_id)
    if not match:
        return network_id
    words = [token for token in match[1].split("-") if token]
    return " ".join(token.upper() if token in {"aep", "msho"} else token.capitalize() for token in words) or network_id


def _normalize_network_reference_dict(reference_by_field: dict[str, Any]) -> tuple[dict[str, Any], str | None, bool]:
    existing_ref = reference_by_field.get("reference")
    if isinstance(existing_ref, str) and existing_ref.strip():
        return reference_by_field, existing_ref.strip(), False
    display_name = _clean_display_name(reference_by_field.get("display"))
    if not display_name:
        return reference_by_field, None, False
    network_id = canonical_network_id(display_name)
    _OBSERVED_NETWORK_NAME_BY_ID[network_id] = display_name
    canonical_ref = f"Organization/{network_id}"
    return {**reference_by_field, "reference": canonical_ref, "display": display_name}, canonical_ref, True


def _normalize_practitioner_role(resource: dict[str, Any]) -> dict[str, Any]:
    raw_extensions = resource.get("extension")
    if not isinstance(raw_extensions, list):
        return resource
    has_changes = False
    seen_network_refs: set[str] = set()
    normalized_extensions: list[Any] = []
    for extension_by_field in raw_extensions:
        if not isinstance(extension_by_field, dict):
            normalized_extensions.append(extension_by_field)
            continue
        ext_url = str(extension_by_field.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()
        value_reference = extension_by_field.get("valueReference")
        if ext_url != PLANNET_NETWORK_REFERENCE_URL.lower() or not isinstance(value_reference, dict):
            normalized_extensions.append(extension_by_field)
            continue
        updated_ref_by_field, canonical_ref, is_updated = _normalize_network_reference_dict(value_reference)
        if canonical_ref is not None and canonical_ref in seen_network_refs:
            has_changes = True
            continue
        if canonical_ref is not None:
            seen_network_refs.add(canonical_ref)
        if is_updated:
            has_changes = True
            normalized_extensions.append({**extension_by_field, "valueReference": updated_ref_by_field})
        else:
            normalized_extensions.append(extension_by_field)
    if not has_changes:
        return resource
    return {**resource, "extension": normalized_extensions}


def _normalize_organization_affiliation(resource: dict[str, Any]) -> dict[str, Any]:
    raw_networks = resource.get("network")
    if not isinstance(raw_networks, list):
        return resource
    has_changes = False
    seen_network_refs: set[str] = set()
    normalized_networks: list[Any] = []
    for network_entry in raw_networks:
        if not isinstance(network_entry, dict):
            normalized_networks.append(network_entry)
            continue
        updated_entry, canonical_ref, is_updated = _normalize_network_reference_dict(network_entry)
        if canonical_ref is not None and canonical_ref in seen_network_refs:
            has_changes = True
            continue
        if canonical_ref is not None:
            seen_network_refs.add(canonical_ref)
        if is_updated:
            has_changes = True
        normalized_networks.append(updated_entry)
    if not has_changes:
        return resource
    return {**resource, "network": normalized_networks}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Attach canonical Organization references to display-only UCare network links."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType")
    if resource_type == "PractitionerRole":
        return _normalize_practitioner_role(resource), resource_url
    if resource_type == "OrganizationAffiliation":
        return _normalize_organization_affiliation(resource), resource_url
    return resource, resource_url


def canonical_payer_organization_resource() -> dict[str, Any]:
    """Build the canonical UCare payer Organization referenced by network partOf links."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORGANIZATION_ID,
        "meta": {"profile": [PLANNET_ORGANIZATION_PROFILE]},
        "identifier": [{"system": UCARE_IDENTIFIER_SYSTEM, "value": PAYER_ORGANIZATION_ID}],
        "active": True,
        "type": [
            {
                "coding": [
                    {
                        "system": ORG_TYPE_SYSTEM,
                        "code": "payer",
                        "display": "Payer",
                    }
                ]
            }
        ],
        "name": PAYER_ORGANIZATION_NAME,
    }


def canonical_network_organization_resource(resource_id: str, name: str) -> dict[str, Any]:
    """Build a canonical plannet-Network Organization for a UCare network display name."""
    return {
        "resourceType": "Organization",
        "id": resource_id,
        "meta": {"profile": [PLANNET_NETWORK_PROFILE]},
        "identifier": [{"system": UCARE_IDENTIFIER_SYSTEM, "value": resource_id}],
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
        "partOf": {"reference": PAYER_ORGANIZATION_REF, "type": "Organization"},
    }


def _extract_display_names_from_raw_resource(resource: dict[str, Any]) -> dict[str, str]:
    display_by_id: dict[str, str] = {}
    resource_type = resource.get("resourceType")
    if resource_type == "PractitionerRole":
        for ext in resource.get("extension") or []:
            if not isinstance(ext, dict):
                continue
            ext_url = str(ext.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()
            value_ref = ext.get("valueReference")
            if ext_url == PLANNET_NETWORK_REFERENCE_URL.lower() and isinstance(value_ref, dict):
                display_name = _clean_display_name(value_ref.get("display"))
                if display_name:
                    display_by_id[canonical_network_id(display_name)] = display_name
    elif resource_type == "OrganizationAffiliation":
        for entry in resource.get("network") or []:
            if isinstance(entry, dict) and (display_name := _clean_display_name(entry.get("display"))):
                display_by_id[canonical_network_id(display_name)] = display_name
    return display_by_id


def _collect_source_row_targets(
    directory: Any,
    source_type: str,
    stored_row: dict[str, Any],
    fields_by_target: dict[str, tuple[str, ...]],
    acquired_ids_by_type: dict[str, set[str]],
    remote_missing_keys: set[tuple[str, str]],
    network_sample_by_id: dict[str, tuple[str, str]],
) -> None:
    source_resource_id = directory._clean_text(stored_row.get("resource_id"))
    for target_type, reference, _field in directory._row_linked_reference_candidates(stored_row, fields_by_target):
        key = directory._reference_resource_key(reference, target_type)
        if not key or (key[0] == "Organization" and is_synthetic_organization_id(key[1])):
            continue
        if key[1] not in acquired_ids_by_type[target_type]:
            remote_missing_keys.add(key)
    for reference in stored_row.get("network_refs") or ():
        key = directory._reference_resource_key(reference, "Organization")
        if key and key[1].startswith(NETWORK_ID_PREFIX) and key[1] not in network_sample_by_id and source_resource_id:
            network_sample_by_id[key[1]] = (source_type, source_resource_id)


async def _collect_closure_targets(
    directory: Any,
    dataset_id: str,
    fields_by_source: dict[str, dict[str, tuple[str, ...]]],
    target_types: list[str],
) -> tuple[dict[str, set[str]], list[tuple[str, str]], dict[str, tuple[str, str]]]:
    from process import provider_directory_uhc_scan as uhc_scan

    acquired_ids_by_type: dict[str, set[str]] = {resource_type: set() for resource_type in target_types}
    for resource_type in target_types:
        async for stored_row in uhc_scan._stored_rows(directory, dataset_id, resource_type):
            resource_id = directory._clean_text(stored_row.get("resource_id"))
            if resource_id:
                acquired_ids_by_type[resource_type].add(resource_id)

    remote_missing_keys: set[tuple[str, str]] = set()
    network_sample_by_id: dict[str, tuple[str, str]] = {}
    for source_type, fields_by_target in fields_by_source.items():
        async for stored_row in uhc_scan._stored_rows(directory, dataset_id, source_type):
            _collect_source_row_targets(
                directory,
                source_type,
                stored_row,
                fields_by_target,
                acquired_ids_by_type,
                remote_missing_keys,
                network_sample_by_id,
            )

    return acquired_ids_by_type, sorted(remote_missing_keys), network_sample_by_id


async def _resolve_network_display_names(
    directory: Any,
    source_record: dict[str, Any],
    missing_network_ids: list[str],
    network_sample_by_id: dict[str, tuple[str, str]],
    *,
    timeout: int,
) -> tuple[dict[str, str] | None, str | None]:
    resolved_by_id: dict[str, str] = {}
    for network_id in missing_network_ids:
        cached_name = _OBSERVED_NETWORK_NAME_BY_ID.get(network_id)
        if cached_name:
            resolved_by_id[network_id] = cached_name
            continue
        sample = network_sample_by_id.get(network_id)
        if sample is None:
            resolved_by_id[network_id] = fallback_network_name_from_id(network_id)
            continue
        sample_type, sample_id = sample
        url = f"{API_BASE}/{sample_type}/{urllib.parse.quote(sample_id, safe='')}"
        status, response_by_field, error, _ = await directory._fetch_source_json(source_record, url, timeout=timeout)
        if status == 200 and not error and isinstance(response_by_field, dict):
            extracted = _extract_display_names_from_raw_resource(response_by_field)
            _OBSERVED_NETWORK_NAME_BY_ID.update(extracted)
            resolved_by_id[network_id] = extracted.get(network_id) or fallback_network_name_from_id(network_id)
            continue
        if status in {404, 410} and not error:
            resolved_by_id[network_id] = fallback_network_name_from_id(network_id)
            continue
        return None, f"{NETWORK_DISPLAY_FETCH_FAILED_ERROR}:{network_id}"
    return resolved_by_id, None


def _parse_organization_row(
    directory: Any,
    raw_org: dict[str, Any],
    *,
    semantic_as_of: Any,
    run_id: str | None,
) -> dict[str, Any]:
    org_id = raw_org["id"]
    org_url = f"{API_BASE}/Organization/{org_id}"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=org_url,
        fetch_url=f"{API_BASE}/Organization",
        fetch_mode="rest_bundle",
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
        raise RuntimeError(f"ucare_network_organization_parse_failed:{org_id}")
    return parsed[1]


async def _has_remote_reference_failures(
    context: _ClosureRunContext,
    target_types: list[str],
    remote_missing_keys: list[tuple[str, str]],
) -> bool:
    from process import provider_directory_uhc_scan as uhc_scan

    reader = uhc_scan._ReferenceReader(
        context.directory,
        context.source_record,
        context.persist,
        timeout=context.timeout,
        run_id=context.run_id,
        use_batches=False,
        concurrency=REFERENCE_CLOSURE_CONCURRENCY,
    )
    if remote_missing_keys:
        await reader.read(remote_missing_keys)
    has_failures = False
    for resource_type in target_types:
        diagnostic = context.diagnostics_by_type[resource_type]
        diagnostic["ucare_reference_closure"] = dict(reader.counts_by_type[resource_type])
        context.count_by_type[resource_type] = (
            context.count_by_type.get(resource_type, 0) + reader.written_by_type[resource_type]
        )
        if reader.counts_by_type[resource_type]["failed"]:
            diagnostic["error"] = CLOSURE_FETCH_FAILED_ERROR
            has_failures = True
    return has_failures


async def _persist_canonical_networks(
    context: _ClosureRunContext,
    existing_org_ids: set[str],
    network_sample_by_id: dict[str, tuple[str, str]],
) -> None:
    org_diagnostic = context.diagnostics_by_type.get("Organization")
    if org_diagnostic is None:
        return
    missing_network_ids = sorted(set(network_sample_by_id) - existing_org_ids)
    if not missing_network_ids:
        return
    display_by_id, resolve_error = await _resolve_network_display_names(
        context.directory, context.source_record, missing_network_ids, network_sample_by_id, timeout=context.timeout
    )
    if resolve_error is not None or display_by_id is None:
        org_diagnostic["error"] = resolve_error or NETWORK_DISPLAY_FETCH_FAILED_ERROR
        return
    semantic_as_of = context.directory._source_semantic_projection_as_of(context.source_record)
    raw_orgs: list[dict[str, Any]] = []
    if PAYER_ORGANIZATION_ID not in existing_org_ids:
        raw_orgs.append(canonical_payer_organization_resource())
    raw_orgs.extend(
        canonical_network_organization_resource(network_id, display_by_id[network_id])
        for network_id in missing_network_ids
    )
    parsed_rows = [
        _parse_organization_row(context.directory, raw_org, semantic_as_of=semantic_as_of, run_id=context.run_id)
        for raw_org in raw_orgs
    ]
    written = await context.persist(context.directory.ProviderDirectoryOrganization, parsed_rows)
    context.count_by_type["Organization"] = context.count_by_type.get("Organization", 0) + written
    org_diagnostic["ucare_networks"] = {
        "payer_organization_id": PAYER_ORGANIZATION_ID,
        "network_ids": missing_network_ids,
        "rows_written": written,
    }
    _LOGGER.info(
        "UCare reference closure persisted %d network/payer Organization rows (%d networks)",
        written,
        len(missing_network_ids),
    )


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
    """Close missing remote target references and persist canonical UCare network Organizations."""
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record) or not diagnostics_by_type:
        return
    if not all(uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in diagnostics_by_type.values()):
        return
    if not directory.is_source_storage_required():
        return
    target_types = [
        resource_type for resource_type in uhc_scan.REFERENCE_TARGET_TYPES if resource_type in diagnostics_by_type
    ]
    if not target_types:
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id:
        for resource_type in target_types:
            diagnostics_by_type[resource_type]["error"] = CLOSURE_STORAGE_ERROR
        return

    context = _ClosureRunContext(
        directory=directory,
        source_record=source_record,
        persist=persist,
        diagnostics_by_type=diagnostics_by_type,
        count_by_type=count_by_type,
        timeout=timeout,
        run_id=run_id,
    )
    fields_by_source = uhc_scan.reference_fields(directory, set(diagnostics_by_type))
    acquired_ids_by_type, remote_missing_keys, network_sample_by_id = await _collect_closure_targets(
        directory, dataset_id, fields_by_source, target_types
    )
    if await _has_remote_reference_failures(context, target_types, remote_missing_keys):
        return
    await _persist_canonical_networks(context, acquired_ids_by_type.get("Organization", set()), network_sample_by_id)

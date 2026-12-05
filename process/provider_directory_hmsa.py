# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Hawaii Medical Service Association (HMSA) public FHIR Provider Directory helpers."""

from __future__ import annotations

import hashlib
import logging
import re
from contextlib import aclosing
from typing import Any

from process.provider_directory_projection_fhir_values import is_valid_npi

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "hmsa"
SOURCE_ID = "pdfhir_bea49ab415424ccca726b830"
API_BASE = "https://io-api.hmsa-services.com:9443/fhir/r4/providerdirectory"
DOC_URL = "https://hmsa.com/help-center/developing-a-mobile-health-app/"
DEVPORTAL_URL = "https://io-devportal.hmsa-services.com:8446/HMSADevPortal/documentation/provider"

CHUNKED_RESOURCES = (
    "Organization",
    "Location",
    "Practitioner",
    "HealthcareService",
    "PractitionerRole",
)
RESOURCES = CHUNKED_RESOURCES + (
    "InsurancePlan",
    "OrganizationAffiliation",
    "Endpoint",
)
EXPECTED_NONEMPTY_RESOURCES = CHUNKED_RESOURCES

PAGE_COUNT = 100
VERSIONED_SEARCH_LIMIT = 1000
PARTITION_CEILING = 800
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 8

HMSA_IDENTIFIER_SYSTEM = "https://www.HMSAhealthcare.com"
US_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
PLANNET_ORG_AFFILIATION_PROFILE = (
    "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-OrganizationAffiliation"
)
PLANNET_NEW_PATIENTS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
PAYER_ORGANIZATION_REF = "Organization/HMSA"
ORG_AFFILIATION_ID_PREFIX = "hmsa-org-affil-"
ORG_AFFILIATION_BATCH_SIZE = 500

NETWORK_CLOSURE_STORAGE_ERROR = "hmsa_network_closure_storage_required"
NETWORK_ORG_FETCH_FAILED_ERROR = "hmsa_network_organization_fetch_failed"

_HMSA_NPI_ID_RE = re.compile(r"^HMSA-([0-9]{10})$")
_FHIR_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")
_SAFE_RESOURCE_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_CANONICAL_NETWORK_ID_RE = re.compile(r"^HMSA-([A-Za-z][A-Za-z0-9_-]{0,58})$")


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical HMSA Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _has_explicit_us_npi(resource: dict[str, Any]) -> bool:
    for identifier_by_field in resource.get("identifier") or []:
        if not isinstance(identifier_by_field, dict):
            continue
        system = str(identifier_by_field.get("system") or "").strip().lower()
        value = str(identifier_by_field.get("value") or "").strip()
        if system == US_NPI_SYSTEM and value:
            return True
    return False


def _extract_hmsa_organization_npi(resource: dict[str, Any]) -> str | None:
    """Extract a checksum-validated 10-digit NPI from HMSA-<NPI> provider group IDs."""
    candidates: list[str] = []
    raw_id = resource.get("id")
    if isinstance(raw_id, str):
        candidates.append(raw_id.strip())
    for identifier_by_field in resource.get("identifier") or []:
        if not isinstance(identifier_by_field, dict):
            continue
        if str(identifier_by_field.get("system") or "").strip().lower() != HMSA_IDENTIFIER_SYSTEM.lower():
            continue
        raw_value = identifier_by_field.get("value")
        if isinstance(raw_value, str):
            candidates.append(raw_value.strip())
    for candidate in candidates:
        match = _HMSA_NPI_ID_RE.fullmatch(candidate)
        if match and is_valid_npi(match[1]):
            return match[1]
    return None


def _normalize_organization(resource: dict[str, Any]) -> dict[str, Any]:
    if _has_explicit_us_npi(resource):
        return resource
    npi = _extract_hmsa_organization_npi(resource)
    if not npi:
        return resource
    raw_identifiers = resource.get("identifier")
    identifiers = list(raw_identifiers) if isinstance(raw_identifiers, list) else []
    identifiers.append({"system": US_NPI_SYSTEM, "value": npi})
    return {**resource, "identifier": identifiers}


def _flat_new_patients_codes(extension_by_field: dict[str, Any]) -> list[dict[str, Any]]:
    concept = extension_by_field.get("valueCodeableConcept")
    if not isinstance(concept, dict):
        return []
    codings = concept.get("coding")
    if not isinstance(codings, list):
        return []
    return [coding for coding in codings if isinstance(coding, dict) and str(coding.get("code") or "").strip()]


def _normalize_practitioner_role(resource: dict[str, Any]) -> dict[str, Any]:
    raw_extensions = resource.get("extension")
    if not isinstance(raw_extensions, list):
        return resource
    has_changes = False
    seen_flat_codes: set[str] = set()
    normalized_extensions: list[Any] = []
    for extension_by_field in raw_extensions:
        if not isinstance(extension_by_field, dict):
            normalized_extensions.append(extension_by_field)
            continue
        ext_url = str(extension_by_field.get("url") or "").strip().split("|", 1)[0].rstrip("/").lower()
        if (
            ext_url != PLANNET_NEW_PATIENTS_URL.lower()
            or isinstance(extension_by_field.get("extension"), list)
            or "valueCodeableConcept" not in extension_by_field
        ):
            normalized_extensions.append(extension_by_field)
            continue
        codings = _flat_new_patients_codes(extension_by_field)
        if not codings:
            normalized_extensions.append(extension_by_field)
            continue
        has_changes = True
        for coding in codings:
            code_key = str(coding.get("code") or "").strip().lower()
            if not code_key or code_key in seen_flat_codes:
                continue
            seen_flat_codes.add(code_key)
            normalized_extensions.append(
                {
                    "url": PLANNET_NEW_PATIENTS_URL,
                    "extension": [
                        {
                            "url": "acceptingPatients",
                            "valueCodeableConcept": {"coding": [coding]},
                        }
                    ],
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
    """Normalize HMSA Organization NPIs and flat PractitionerRole newpatients extensions."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType")
    if resource_type == "Organization":
        return _normalize_organization(resource), resource_url
    if resource_type == "PractitionerRole":
        return _normalize_practitioner_role(resource), resource_url
    return resource, resource_url


def canonical_network_name(resource_id: str) -> str | None:
    """Derive a clean display label for an HMSA-<NETWORK> identifier absent from /Organization."""
    match = _CANONICAL_NETWORK_ID_RE.fullmatch(resource_id)
    if not match:
        return None
    return match[1].replace("-", " ").replace("_", " ").strip() or None


def canonical_network_organization_resource(resource_id: str, name: str) -> dict[str, Any]:
    """Build a plannet-Network Organization matching HMSA's native Organization/HMSA-MEDICARE shape."""
    return {
        "resourceType": "Organization",
        "id": resource_id,
        "meta": {"profile": [PLANNET_NETWORK_PROFILE]},
        "identifier": [{"system": HMSA_IDENTIFIER_SYSTEM, "value": resource_id}],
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


def _safe_organization_id(directory: Any, reference: Any) -> str | None:
    if type(reference) is not str:
        return None
    identity = directory._organization_reference_identity(reference)
    if not identity or not identity.startswith("organization/"):
        return None
    resource_id = identity.split("/", 1)[1].strip()
    if resource_id in {"", ".", ".."} or not _SAFE_RESOURCE_ID_RE.fullmatch(resource_id):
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
    async for stored_row in uhc_scan._stored_rows(directory, dataset_id, "PractitionerRole"):
        for reference in stored_row.get("network_refs") or ():
            network_id = _safe_organization_id(directory, reference)
            if network_id:
                referenced_network_ids.add(network_id)

    return sorted(referenced_network_ids - existing_org_ids)


async def _resolve_missing_network_organization(
    directory: Any,
    source_record: dict[str, Any],
    network_id: str,
    *,
    timeout: int,
) -> tuple[dict[str, Any] | None, str | None]:
    """Fetch a referenced network Organization or synthesize it only after a clean HTTP 404."""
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
    if status == 404 and not error and (display_name := canonical_network_name(network_id)) is not None:
        return canonical_network_organization_resource(network_id, display_name), "rest_bundle"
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
        raise RuntimeError(f"hmsa_network_organization_parse_failed:{network_id}")
    return parsed[1]


async def _build_missing_network_rows(
    directory: Any,
    source_record: dict[str, Any],
    missing_ids: list[str],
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
            directory, source_record, network_id, timeout=timeout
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


def synthesized_affiliation_id(role_id: str) -> str:
    """Build a deterministic FHIR-safe OrganizationAffiliation ID from an org-only role ID."""
    cleaned_id = role_id.strip()
    candidate = f"{ORG_AFFILIATION_ID_PREFIX}{cleaned_id}"
    if len(candidate) <= 64 and _FHIR_ID_RE.fullmatch(candidate):
        return candidate
    digest = hashlib.sha256(cleaned_id.encode("utf-8")).hexdigest()[:32]
    return f"{ORG_AFFILIATION_ID_PREFIX}{digest}"


def _fhir_reference_entries(raw_refs: Any, resource_type: str) -> list[dict[str, str]]:
    if not isinstance(raw_refs, list):
        return []
    entries: list[dict[str, str]] = []
    seen_refs: set[str] = set()
    for raw_ref in raw_refs:
        if not isinstance(raw_ref, str):
            continue
        cleaned_ref = raw_ref.strip()
        if not cleaned_ref or cleaned_ref in seen_refs:
            continue
        seen_refs.add(cleaned_ref)
        entries.append({"reference": cleaned_ref, "type": resource_type})
    return entries


def _codeable_concepts_from_codings(raw_codings: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_codings, list):
        return []
    concepts: list[dict[str, Any]] = []
    seen_keys: set[tuple[str | None, str | None, str | None, str | None]] = set()
    for coding_by_field in raw_codings:
        if not isinstance(coding_by_field, dict):
            continue
        system = str(coding_by_field.get("system") or "").strip() or None
        code = str(coding_by_field.get("code") or "").strip() or None
        display = str(coding_by_field.get("display") or "").strip() or None
        text = str(coding_by_field.get("text") or "").strip() or None
        dedupe_key = (system, code, display, text)
        if not any(dedupe_key) or dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)
        coding_entry_by_field = {
            field: value
            for field, value in (("system", system), ("code", code), ("display", display))
            if value is not None
        }
        concept_by_field: dict[str, Any] = {}
        if coding_entry_by_field:
            concept_by_field["coding"] = [coding_entry_by_field]
        if text is not None:
            concept_by_field["text"] = text
        concepts.append(concept_by_field)
    return concepts


def _fhir_identifier_entry(stored_identifier_by_field: dict[str, Any]) -> dict[str, Any] | None:
    identifier_by_field: dict[str, Any] = {}
    for field_name in ("use", "system", "value"):
        cleaned = str(stored_identifier_by_field.get(field_name) or "").strip()
        if cleaned:
            identifier_by_field[field_name] = cleaned
    type_concepts = _codeable_concepts_from_codings(stored_identifier_by_field.get("type_codes"))
    if type_concepts:
        identifier_by_field["type"] = type_concepts[0]
    period_by_field = _fhir_period(
        stored_identifier_by_field.get("period_start"), stored_identifier_by_field.get("period_end")
    )
    if period_by_field:
        identifier_by_field["period"] = period_by_field
    assigner_by_field = _fhir_assigner(
        stored_identifier_by_field.get("assigner_ref"), stored_identifier_by_field.get("assigner_display")
    )
    if assigner_by_field:
        identifier_by_field["assigner"] = assigner_by_field
    return identifier_by_field or None


def _fhir_period(raw_start: Any, raw_end: Any) -> dict[str, str]:
    period_by_field: dict[str, str] = {}
    start_text = str(raw_start or "").strip()
    end_text = str(raw_end or "").strip()
    if start_text:
        period_by_field["start"] = start_text
    if end_text:
        period_by_field["end"] = end_text
    return period_by_field


def _fhir_assigner(raw_ref: Any, raw_display: Any) -> dict[str, str]:
    assigner_by_field: dict[str, str] = {}
    ref_text = str(raw_ref or "").strip()
    display_text = str(raw_display or "").strip()
    if ref_text:
        assigner_by_field["reference"] = ref_text
    if display_text:
        assigner_by_field["display"] = display_text
    return assigner_by_field


def _fhir_identifiers_from_stored(raw_identifiers: Any, role_id: str) -> list[dict[str, Any]]:
    identifiers: list[dict[str, Any]] = []
    if isinstance(raw_identifiers, list):
        for entry_by_field in raw_identifiers:
            if not isinstance(entry_by_field, dict):
                continue
            rebuilt_by_field = _fhir_identifier_entry(entry_by_field)
            if rebuilt_by_field:
                identifiers.append(rebuilt_by_field)
    return identifiers or [{"system": HMSA_IDENTIFIER_SYSTEM, "value": role_id}]


def _fhir_telecom_from_stored(raw_telecom: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_telecom, list):
        return []
    return [
        dict(contact_by_field)
        for contact_by_field in raw_telecom
        if isinstance(contact_by_field, dict) and contact_by_field
    ]


def _safe_network_organization_refs(
    directory: Any,
    raw_network_refs: Any,
    *,
    excluded_network_ids: set[str] | frozenset[str] = frozenset(),
) -> list[str]:
    if not isinstance(raw_network_refs, list):
        return []
    refs: list[str] = []
    seen_ids: set[str] = set()
    for reference in raw_network_refs:
        network_id = _safe_organization_id(directory, reference)
        if (
            not network_id
            or not _FHIR_ID_RE.fullmatch(network_id)
            or network_id in seen_ids
            or network_id in excluded_network_ids
        ):
            continue
        seen_ids.add(network_id)
        refs.append(f"Organization/{network_id}")
    return refs


def organization_affiliation_resource_from_role(
    directory: Any,
    stored_role_by_field: dict[str, Any],
    *,
    excluded_network_ids: set[str] | frozenset[str] = frozenset(),
) -> dict[str, Any] | None:
    """Project an HMSA org-only PractitionerRole record into a plannet-OrganizationAffiliation."""
    if directory._clean_text(stored_role_by_field.get("practitioner_ref")):
        return None
    role_id = directory._clean_text(stored_role_by_field.get("resource_id"))
    org_id = _safe_organization_id(directory, stored_role_by_field.get("organization_ref"))
    if not role_id or not org_id or not _FHIR_ID_RE.fullmatch(org_id):
        return None
    participating_org_ref = f"Organization/{org_id}"
    if participating_org_ref == PAYER_ORGANIZATION_REF:
        return None
    network_refs = _safe_network_organization_refs(
        directory,
        stored_role_by_field.get("network_refs"),
        excluded_network_ids=excluded_network_ids,
    )
    if not network_refs:
        return None
    affiliation_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": synthesized_affiliation_id(role_id),
        "meta": {"profile": [PLANNET_ORG_AFFILIATION_PROFILE]},
        "identifier": _fhir_identifiers_from_stored(stored_role_by_field.get("identifiers"), role_id),
        "active": stored_role_by_field.get("active") if isinstance(stored_role_by_field.get("active"), bool) else True,
        "organization": {"reference": PAYER_ORGANIZATION_REF, "type": "Organization"},
        "participatingOrganization": {"reference": participating_org_ref, "type": "Organization"},
        "network": [{"reference": network_ref, "type": "Organization"} for network_ref in network_refs],
    }
    optional_by_field: dict[str, Any] = {
        "location": _fhir_reference_entries(stored_role_by_field.get("location_refs"), "Location"),
        "healthcareService": _fhir_reference_entries(
            stored_role_by_field.get("healthcare_service_refs"), "HealthcareService"
        ),
        "endpoint": _fhir_reference_entries(stored_role_by_field.get("endpoint_refs"), "Endpoint"),
        "code": _codeable_concepts_from_codings(stored_role_by_field.get("code_codes")),
        "specialty": _codeable_concepts_from_codings(stored_role_by_field.get("specialty_codes")),
        "telecom": _fhir_telecom_from_stored(stored_role_by_field.get("telecom")),
        "period": _fhir_period(stored_role_by_field.get("period_start"), stored_role_by_field.get("period_end")),
    }
    for field_name, field_value in optional_by_field.items():
        if field_value:
            affiliation_by_field[field_name] = field_value
    return affiliation_by_field


def _parse_organization_affiliation_row(
    directory: Any,
    affiliation_by_field: dict[str, Any],
    *,
    role_id: str,
    semantic_as_of: Any,
    run_id: str | None,
) -> dict[str, Any]:
    affiliation_id = str(affiliation_by_field["id"])
    affiliation_url = f"{API_BASE}/OrganizationAffiliation/{affiliation_id}"
    acquisition = directory.FHIRAcquisitionContext(
        self_url=affiliation_url,
        fetch_url=f"{API_BASE}/PractitionerRole/{role_id}",
        fetch_mode="rest_bundle",
        semantic_projection_as_of=semantic_as_of,
    )
    parsed = directory.parse_fhir_resource(
        SOURCE_ID,
        affiliation_by_field,
        resource_url=affiliation_url,
        acquisition=acquisition,
        run_id=run_id,
    )
    if parsed is None or parsed[0] is not directory.ProviderDirectoryOrganizationAffiliation:
        raise RuntimeError(f"hmsa_organization_affiliation_parse_failed:{affiliation_id}")
    return parsed[1]


async def _existing_organization_affiliation_state(
    directory: Any,
    dataset_id: str,
) -> tuple[set[str], dict[str, set[str]]]:
    from process import provider_directory_uhc_scan as uhc_scan

    existing_ids: set[str] = set()
    native_networks_by_org_id: dict[str, set[str]] = {}
    async for stored_affiliation_by_field in uhc_scan._stored_rows(directory, dataset_id, "OrganizationAffiliation"):
        affiliation_id = directory._clean_text(stored_affiliation_by_field.get("resource_id"))
        if not affiliation_id:
            continue
        existing_ids.add(affiliation_id)
        if affiliation_id.startswith(ORG_AFFILIATION_ID_PREFIX):
            continue
        org_id = _safe_organization_id(directory, stored_affiliation_by_field.get("participating_organization_ref"))
        if not org_id:
            continue
        covered_network_ids = native_networks_by_org_id.setdefault(org_id, set())
        for reference in stored_affiliation_by_field.get("network_refs") or ():
            network_id = _safe_organization_id(directory, reference)
            if network_id:
                covered_network_ids.add(network_id)
    return existing_ids, native_networks_by_org_id


async def _close_network_organizations(
    directory: Any,
    source_record: dict[str, Any],
    dataset_id: str,
    persist: Any,
    org_diagnostic: dict[str, Any],
    count_by_type: dict[str, int],
    *,
    timeout: int,
    run_id: str | None,
) -> None:
    missing_ids = await _missing_network_organization_ids(directory, dataset_id)
    if not missing_ids:
        return
    parsed_rows, fetched_ids, synthesized_ids, fetch_error = await _build_missing_network_rows(
        directory, source_record, missing_ids, timeout=timeout, run_id=run_id
    )
    if fetch_error is not None or parsed_rows is None:
        org_diagnostic["error"] = fetch_error or NETWORK_ORG_FETCH_FAILED_ERROR
        return
    written = await persist(directory.ProviderDirectoryOrganization, parsed_rows)
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + written
    org_diagnostic["hmsa_networks"] = {
        "resolved_network_ids": missing_ids,
        "fetched_network_ids": fetched_ids,
        "synthesized_network_ids": synthesized_ids,
        "rows_written": written,
    }
    _LOGGER.info(
        "HMSA network Organization closure persisted %d rows (fetched=%s synthesized=%s)",
        written,
        fetched_ids,
        synthesized_ids,
    )


def _projected_affiliation_candidate(
    directory: Any,
    stored_role_by_field: dict[str, Any],
    existing_ids: set[str],
    native_networks_by_org_id: dict[str, set[str]],
) -> tuple[dict[str, Any] | None, int]:
    org_id = _safe_organization_id(directory, stored_role_by_field.get("organization_ref"))
    excluded_network_ids = native_networks_by_org_id.get(org_id, set()) if org_id else set()
    affiliation_by_field = organization_affiliation_resource_from_role(
        directory,
        stored_role_by_field,
        excluded_network_ids=excluded_network_ids,
    )
    if affiliation_by_field is None:
        was_covered = bool(
            excluded_network_ids
            and organization_affiliation_resource_from_role(directory, stored_role_by_field) is not None
        )
        return None, 1 if was_covered else 0
    if str(affiliation_by_field["id"]) in existing_ids:
        return None, 1
    return affiliation_by_field, 0


async def _scan_affiliation_batch(
    directory: Any,
    dataset_id: str,
    existing_ids: set[str],
    emitted_ids: set[str],
    native_networks_by_org_id: dict[str, set[str]],
    parse_row: Any,
) -> tuple[list[dict[str, Any]], int, bool]:
    """Collect at most one batch of new projections; the scan closes before the caller writes."""
    from process import provider_directory_uhc_scan as uhc_scan

    batch_rows: list[dict[str, Any]] = []
    skipped_existing = 0
    async with aclosing(uhc_scan._stored_rows(directory, dataset_id, "PractitionerRole")) as stored_roles:
        async for stored_role_by_field in stored_roles:
            affiliation_by_field, skipped_delta = _projected_affiliation_candidate(
                directory, stored_role_by_field, existing_ids, native_networks_by_org_id
            )
            skipped_existing += skipped_delta
            if affiliation_by_field is None or affiliation_by_field["id"] in emitted_ids:
                continue
            if len(batch_rows) >= ORG_AFFILIATION_BATCH_SIZE:
                return batch_rows, skipped_existing, False
            emitted_ids.add(affiliation_by_field["id"])
            batch_rows.append(parse_row(affiliation_by_field, str(stored_role_by_field["resource_id"]).strip()))
    return batch_rows, skipped_existing, True


async def _project_organization_affiliations(
    directory: Any,
    source_record: dict[str, Any],
    dataset_id: str,
    persist: Any,
    affiliation_diagnostic: dict[str, Any],
    count_by_type: dict[str, int],
    *,
    run_id: str | None,
) -> None:
    existing_ids, native_networks_by_org_id = await _existing_organization_affiliation_state(directory, dataset_id)
    semantic_as_of = directory._source_semantic_projection_as_of(source_record)

    def parse_row(affiliation_by_field: dict[str, Any], role_id: str) -> dict[str, Any]:
        """Build the stored affiliation row for one projected org-only role."""
        return _parse_organization_affiliation_row(
            directory, affiliation_by_field, role_id=role_id, semantic_as_of=semantic_as_of, run_id=run_id
        )

    emitted_ids: set[str] = set()
    written = 0
    is_complete = False
    # Re-scan per batch so memory stays bounded and no write happens while the scan holds the connection.
    while not is_complete:
        batch_rows, skipped_existing, is_complete = await _scan_affiliation_batch(
            directory, dataset_id, existing_ids, emitted_ids, native_networks_by_org_id, parse_row
        )
        if batch_rows:
            written += await persist(directory.ProviderDirectoryOrganizationAffiliation, batch_rows)
    if not written and not skipped_existing:
        return
    count_by_type["OrganizationAffiliation"] = count_by_type.get("OrganizationAffiliation", 0) + written
    affiliation_diagnostic["hmsa_org_affiliations"] = {
        "projected_rows": written,
        "skipped_existing": skipped_existing,
    }
    _LOGGER.info(
        "HMSA OrganizationAffiliation projection persisted %d rows (skipped_existing=%d)",
        written,
        skipped_existing,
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
    """Close missing plannet-Network Organizations and project org-only PractitionerRoles."""
    from process import provider_directory_uhc_scan as uhc_scan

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
    await _close_network_organizations(
        directory,
        source_record,
        dataset_id,
        persist,
        org_diagnostic,
        count_by_type,
        timeout=timeout,
        run_id=run_id,
    )
    if org_diagnostic.get("error"):
        return
    affiliation_diagnostic = diagnostics_by_type.get("OrganizationAffiliation")
    if affiliation_diagnostic is None:
        return
    await _project_organization_affiliations(
        directory,
        source_record,
        dataset_id,
        persist,
        affiliation_diagnostic,
        count_by_type,
        run_id=run_id,
    )

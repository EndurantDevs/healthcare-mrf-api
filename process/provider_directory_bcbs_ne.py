# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross and Blue Shield of Nebraska (BCBSNE) public FHIR Provider Directory helpers."""

from __future__ import annotations

from typing import Any

from process.provider_directory_projection_fhir_values import is_valid_npi

ENTRY_ID = "bcbs-nebraska"
SOURCE_ID = "pdfhir_b6691fa31c9cb54c0bdebbab"
API_BASE = "https://api.bcbsnefhir.com/r4/public"
DOC_URL = "https://www.nebraskablue.com/shop-plans/individual-and-family-plans/Interoperability-Resources"

POPULATED_RESOURCES = (
    "HealthcareService",
    "Practitioner",
    "Organization",
    "OrganizationAffiliation",
    "Location",
    "PractitionerRole",
)
RESOURCES = POPULATED_RESOURCES + (
    "InsurancePlan",
    "Endpoint",
)
EXPECTED_NONEMPTY_RESOURCES = POPULATED_RESOURCES

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 6

US_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
PLANNET_NETWORK_PROFILE = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
PLANNET_NETWORK_REF_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
PLANNET_NEW_PATIENTS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"
PLANNET_ACCEPTING_PATIENTS_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
BCBS_ACCEPTING_PATIENTS_SYSTEM = "http://bpd.bcbs.com/CodeSystem/AcceptingPatientsCS"
BCBS_BPD_NETWORK_REF_URL = "http://bpd.bcbs.com/StructureDefinition/networkreference"
BCBS_BPD_NEW_PATIENTS_URL = "http://bpd.bcbs.com/StructureDefinition/newpatients"
BCBSNE_ORG_TYPE_SYSTEM = "https://BcbsneServices.NEBlueCloudPrd.com/CodeSystem/organization-type"

_BCBS_ACCEPTING_CODE_MAP: dict[str, tuple[str, str]] = {
    "yes": ("newpt", "Accepting"),
    "no": ("nopt", "Not Accepting"),
}
_PLANNET_ACCEPTING_CODES = frozenset({"newpt", "nopt", "existptonly", "existptfam"})
_BCBS_ORG_TYPE_MAP: dict[str, tuple[str, str]] = {
    "netwk": ("ntwk", "Network"),
    "ins": ("payer", "Payer"),
}


def _normalized_url(value: Any) -> str:
    return str(value or "").strip().split("|", 1)[0].rstrip("/").lower()


def _has_explicit_us_npi(identifiers: list[Any]) -> bool:
    for entry in identifiers:
        if not isinstance(entry, dict):
            continue
        system = str(entry.get("system") or "").strip().lower()
        value = str(entry.get("value") or "").strip()
        if system == US_NPI_SYSTEM and value:
            return True
    return False


def _is_npi_type_identifier(entry: dict[str, Any]) -> bool:
    type_concept = entry.get("type")
    if not isinstance(type_concept, dict):
        return False
    for coding in type_concept.get("coding") or []:
        if isinstance(coding, dict) and str(coding.get("code") or "").strip().upper() == "NPI":
            return True
    return False


def _promote_npi_identifiers(resource: dict[str, Any]) -> dict[str, Any]:
    raw_identifiers = resource.get("identifier")
    if not isinstance(raw_identifiers, list) or _has_explicit_us_npi(raw_identifiers):
        return resource
    updated_identifiers: list[Any] = []
    has_promoted = False
    extra_us_npi_by_field: dict[str, Any] | None = None
    for entry in raw_identifiers:
        if (
            not has_promoted
            and isinstance(entry, dict)
            and _is_npi_type_identifier(entry)
            and is_valid_npi(str(entry.get("value") or "").strip())
        ):
            npi_value = str(entry.get("value") or "").strip()
            existing_system = str(entry.get("system") or "").strip()
            if not existing_system:
                updated_identifiers.append({**entry, "system": US_NPI_SYSTEM, "value": npi_value})
            else:
                updated_identifiers.append(entry)
                extra_us_npi_by_field = {"system": US_NPI_SYSTEM, "value": npi_value}
            has_promoted = True
        else:
            updated_identifiers.append(entry)
    if not has_promoted:
        return resource
    if extra_us_npi_by_field is not None:
        updated_identifiers.append(extra_us_npi_by_field)
    return {**resource, "identifier": updated_identifiers}


def _normalize_organization_types(resource: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    raw_types = resource.get("type")
    if not isinstance(raw_types, list):
        return resource, False
    updated_types: list[Any] = []
    has_changes = False
    is_network = False
    for concept in raw_types:
        if not isinstance(concept, dict) or not isinstance(concept.get("coding"), list):
            updated_types.append(concept)
            continue
        codings = list(concept["coding"])
        existing_codes = {
            str(coding.get("code") or "").strip().lower() for coding in codings if isinstance(coding, dict)
        }
        added_codings: list[dict[str, str]] = []
        for coding in codings:
            if not isinstance(coding, dict):
                continue
            system = _normalized_url(coding.get("system"))
            code = str(coding.get("code") or "").strip().lower()
            if system != BCBSNE_ORG_TYPE_SYSTEM.lower() or code not in _BCBS_ORG_TYPE_MAP:
                continue
            if code == "netwk":
                is_network = True
            mapped_code, mapped_display = _BCBS_ORG_TYPE_MAP[code]
            if mapped_code not in existing_codes:
                added_codings.append({"system": ORG_TYPE_SYSTEM, "code": mapped_code, "display": mapped_display})
                existing_codes.add(mapped_code)
        if added_codings:
            updated_types.append({**concept, "coding": [*codings, *added_codings]})
            has_changes = True
        else:
            updated_types.append(concept)
    if not has_changes:
        return resource, is_network
    return {**resource, "type": updated_types}, is_network


def _ensure_network_profile(resource: dict[str, Any]) -> dict[str, Any]:
    raw_meta = resource.get("meta")
    meta_by_field = dict(raw_meta) if isinstance(raw_meta, dict) else {}
    raw_profiles = meta_by_field.get("profile")
    profiles = list(raw_profiles) if isinstance(raw_profiles, list) else []
    if any(_normalized_url(profile) == PLANNET_NETWORK_PROFILE.lower() for profile in profiles):
        return resource
    profiles.append(PLANNET_NETWORK_PROFILE)
    meta_by_field["profile"] = profiles
    return {**resource, "meta": meta_by_field}


def _normalize_organization(resource: dict[str, Any]) -> dict[str, Any]:
    normalized = _promote_npi_identifiers(resource)
    normalized, is_network = _normalize_organization_types(normalized)
    if is_network:
        normalized = _ensure_network_profile(normalized)
    return normalized


def _normalize_accepting_concept(concept: Any) -> tuple[dict[str, Any] | None, bool]:
    if not isinstance(concept, dict) or not isinstance(concept.get("coding"), list):
        return None, False
    mapped_codings: list[dict[str, Any]] = []
    other_codings: list[Any] = []
    seen_codes: set[str] = set()
    has_changed = False
    for coding in concept["coding"]:
        if not isinstance(coding, dict):
            other_codings.append(coding)
            continue
        code = str(coding.get("code") or "").strip().lower()
        system = str(coding.get("system") or "").strip().rstrip("/").lower()
        if system == BCBS_ACCEPTING_PATIENTS_SYSTEM.lower() and code in _BCBS_ACCEPTING_CODE_MAP:
            plannet_code, plannet_display = _BCBS_ACCEPTING_CODE_MAP[code]
            has_changed = True
            if plannet_code not in seen_codes:
                mapped_codings.append(
                    {
                        "system": PLANNET_ACCEPTING_PATIENTS_SYSTEM,
                        "code": plannet_code,
                        "display": plannet_display,
                    }
                )
                seen_codes.add(plannet_code)
        elif code in _PLANNET_ACCEPTING_CODES and code not in seen_codes:
            mapped_codings.append(coding)
            seen_codes.add(code)
        elif code not in _PLANNET_ACCEPTING_CODES:
            other_codings.append(coding)
    if not mapped_codings:
        return None, False
    # Plan-Net codings first (readers take the first accepting code); unmapped codings are kept as-is.
    return {**concept, "coding": mapped_codings + other_codings}, has_changed


def _normalize_new_patients_extension(extension_by_field: dict[str, Any]) -> dict[str, Any] | None:
    nested = extension_by_field.get("extension")
    if not isinstance(nested, list):
        return None
    normalized_nested_extensions: list[Any] = []
    has_accepting = False
    for sub_extension in nested:
        if not isinstance(sub_extension, dict):
            normalized_nested_extensions.append(sub_extension)
            continue
        if str(sub_extension.get("url") or "").strip() == "acceptingPatients":
            concept, _has_changed = _normalize_accepting_concept(sub_extension.get("valueCodeableConcept"))
            if concept is not None:
                normalized_nested_extensions.append({**sub_extension, "valueCodeableConcept": concept})
                has_accepting = True
                continue
        normalized_nested_extensions.append(sub_extension)
    if not has_accepting:
        return None
    return {**extension_by_field, "url": PLANNET_NEW_PATIENTS_URL, "extension": normalized_nested_extensions}


def _reference_string(value_ref: Any) -> str | None:
    if not isinstance(value_ref, dict):
        return None
    ref = str(value_ref.get("reference") or "").strip()
    return ref or None


def _existing_plannet_network_refs(raw_extensions: list[Any]) -> set[str]:
    refs: set[str] = set()
    for ext in raw_extensions:
        if not isinstance(ext, dict):
            continue
        if _normalized_url(ext.get("url")) == PLANNET_NETWORK_REF_URL.lower():
            if ref := _reference_string(ext.get("valueReference")):
                refs.add(ref)
    return refs


def _normalize_bpd_extensions(
    resource: dict[str, Any],
    *,
    normalize_network_refs: bool,
    normalize_new_patients: bool,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    raw_extensions = resource.get("extension")
    if not isinstance(raw_extensions, list):
        return resource, []
    seen_network_refs = _existing_plannet_network_refs(raw_extensions) if normalize_network_refs else set()
    extracted_network_refs: list[dict[str, Any]] = []
    updated_extensions: list[Any] = []
    has_changes = False
    for ext in raw_extensions:
        if not isinstance(ext, dict):
            updated_extensions.append(ext)
            continue
        ext_url = _normalized_url(ext.get("url"))
        if normalize_network_refs and ext_url == BCBS_BPD_NETWORK_REF_URL.lower():
            ref = _reference_string(ext.get("valueReference"))
            if ref is not None:
                extracted_network_refs.append(ext["valueReference"])
                has_changes = True
                if ref not in seen_network_refs:
                    updated_extensions.append({**ext, "url": PLANNET_NETWORK_REF_URL})
                    seen_network_refs.add(ref)
                continue
        if normalize_new_patients and ext_url == BCBS_BPD_NEW_PATIENTS_URL.lower():
            normalized_ext = _normalize_new_patients_extension(ext)
            if normalized_ext is not None:
                updated_extensions.append(normalized_ext)
                has_changes = True
                continue
        updated_extensions.append(ext)
    if not has_changes:
        return resource, extracted_network_refs
    return {**resource, "extension": updated_extensions}, extracted_network_refs


def _normalize_organization_affiliation(resource: dict[str, Any]) -> dict[str, Any]:
    normalized, extracted_refs = _normalize_bpd_extensions(
        resource, normalize_network_refs=True, normalize_new_patients=False
    )
    if not extracted_refs:
        return normalized
    raw_network = normalized.get("network")
    network_refs = list(raw_network) if isinstance(raw_network, list) else []
    existing_refs = {ref for entry in network_refs if (ref := _reference_string(entry)) is not None}
    has_added = False
    for value_ref in extracted_refs:
        ref = _reference_string(value_ref)
        if ref is not None and ref not in existing_refs:
            network_refs.append(value_ref)
            existing_refs.add(ref)
            has_added = True
    if not has_added:
        return normalized
    return {**normalized, "network": network_refs}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Normalize BCBSNE NPIs, network Organization types, and BPD extensions."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    resource_type = resource.get("resourceType")
    if resource_type == "Organization":
        return _normalize_organization(resource), resource_url
    if resource_type == "Practitioner":
        return _promote_npi_identifiers(resource), resource_url
    if resource_type == "PractitionerRole":
        normalized, _refs = _normalize_bpd_extensions(
            resource, normalize_network_refs=True, normalize_new_patients=True
        )
        return normalized, resource_url
    if resource_type == "HealthcareService":
        normalized, _refs = _normalize_bpd_extensions(
            resource, normalize_network_refs=False, normalize_new_patients=True
        )
        return normalized, resource_url
    if resource_type == "OrganizationAffiliation":
        return _normalize_organization_affiliation(resource), resource_url
    return resource, resource_url

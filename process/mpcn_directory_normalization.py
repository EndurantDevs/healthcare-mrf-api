# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize validated MPCN and First Choice HPN rosters into multi-network Plan-Net M5 FHIR."""

from __future__ import annotations

import gzip
import hashlib
import os
import re
import tempfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.cofinity_directory_normalization import _NUCC_BY_SPECIALTY
from process.mpcn_directory_contract import (
    NETWORK_SPECS,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
    RESOURCE_TYPES,
    MpcnDirectoryEntry,
    MpcnParsedSnapshot,
    clean_string,
    require,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_CODE_SYSTEM = "urn:mpcn:network-code"
_OFFICE_SYSTEM = "urn:mpcn:office"
_FACILITY_SYSTEM = "urn:mpcn:facility"
_PROVIDER_SYSTEM = "urn:mpcn:provider"
_UPSTREAM_ID_SYSTEM = "urn:mpcn:upstream-id"
_SPECIALTY_SYSTEM = "urn:mpcn:specialty"

_ALNUM_RE = re.compile(r"[^A-Z0-9]+")
_CREDENTIAL_BOARD_RE = re.compile(r"^[A-Z]{2,8}-(?:BC|C|S|NP)$")

_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_CREDENTIAL_TOKENS = frozenset(
    {
        "MD",
        "DO",
        "NP",
        "PA",
        "PAC",
        "PA-C",
        "FNP",
        "CFNP",
        "ANP",
        "ACNP",
        "AGNP",
        "AGACNP",
        "AGPCNP",
        "APRN",
        "PMHNP",
        "WHNP",
        "PNP",
        "DNP",
        "CRNA",
        "CNM",
        "CNS",
        "DPM",
        "DC",
        "OD",
        "DDS",
        "DMD",
        "PHD",
        "PSYD",
        "LCSW",
        "LMSW",
        "LPC",
        "LCPC",
        "LMFT",
        "LMHC",
        "PT",
        "DPT",
        "OT",
        "OTR",
        "SLP",
        "AUD",
        "RD",
        "BCBA",
        "RN",
        "LPN",
        "PHARMD",
        "RPH",
        "MBBS",
        "FACS",
        "FACP",
        "MSN",
        "BSN",
    }
)
_ORG_KEYWORDS = frozenset(
    {
        "ASSOCIATES",
        "CENTER",
        "CLINIC",
        "CORP",
        "CORPORATION",
        "DIALYSIS",
        "DIAGNOSTIC",
        "HEALTH",
        "HEALTHCARE",
        "HOSPICE",
        "HOSPITAL",
        "IMAGING",
        "INC",
        "LAB",
        "LABORATORY",
        "LLC",
        "LLP",
        "LTD",
        "MEDICAL",
        "ORTHOTICS",
        "PHARMACY",
        "PROSTHETICS",
        "REHAB",
        "SERVICES",
        "SUPPLY",
        "SURGERY",
        "THERAPY",
        "URGENT",
    }
)
_MPCN_NUCC_BY_SPECIALTY = {
    "FAMILY PRACTICE": ("207Q00000X", "Family Medicine"),
    "GENERAL PRACTICE": ("208D00000X", "General Practice"),
    "ALLERGY & IMMUNOLOGY": ("207K00000X", "Allergy & Immunology"),
    "ALLERGY AND IMMUNOLOGY": ("207K00000X", "Allergy & Immunology"),
    "ENDOCRINOLOGY": ("207RE0101X", "Endocrinology, Diabetes & Metabolism"),
    "FAMILY NURSE PRACTITIONER": ("363LF0000X", "Nurse Practitioner - Family"),
    "NURSE PRACTITIONER": ("363L00000X", "Nurse Practitioner"),
    "PHYSICIAN ASSISTANT": ("363A00000X", "Physician Assistant"),
    "CRNA": ("367500000X", "Nurse Anesthetist, Certified Registered"),
    "AUDIOLOGY": ("231H00000X", "Audiologist"),
    "ADDICTION MEDICINE": ("2083A0300X", "Addiction Medicine"),
    "CARDIOVASCULAR & THORACIC SURGERY": ("208G00000X", "Thoracic Surgery (Cardiothoracic Vascular Surgery)"),
    "COLON & RECTAL SURGERY": ("208C00000X", "Colon & Rectal Surgery"),
    "CRITICAL CARE MEDICINE": ("207RC0200X", "Critical Care Medicine"),
    "GERIATRIC MEDICINE": ("207RG0300X", "Geriatric Medicine"),
    "GYNECOLOGY": ("207VG0400X", "Gynecology"),
    "GYNECOLOGIC ONCOLOGY": ("207VX0201X", "Gynecologic Oncology"),
    "INFECTIOUS DISEASE": ("207RI0200X", "Infectious Disease"),
    "NEUROSURGERY": ("207T00000X", "Neurological Surgery"),
    "ONCOLOGY": ("207RX0202X", "Medical Oncology"),
    "PAIN MANAGEMENT": ("208VP0014X", "Interventional Pain Medicine"),
    "PLASTIC SURGERY": ("208200000X", "Plastic Surgery"),
    "SLEEP MEDICINE": ("207RS0012X", "Sleep Medicine"),
    "SPORTS MEDICINE": ("207QS0010X", "Sports Medicine"),
    "VASCULAR SURGERY": ("2086S0129X", "Vascular Surgery"),
    "AMBULATORY SURGERY CENTER": ("261QA1903X", "Ambulatory Surgical"),
    "AMBULATORY SURGICAL CENTER": ("261QA1903X", "Ambulatory Surgical"),
    "DURABLE MEDICAL EQUIPMENT": ("332B00000X", "Durable Medical Equipment & Medical Supplies"),
    "DURABLE MEDICAL EQUIPMENT, DME": ("332B00000X", "Durable Medical Equipment & Medical Supplies"),
    "HOME HEALTHCARE": ("251E00000X", "Home Health"),
    "HOSPICE CARE FACILITY": ("251G00000X", "Hospice Care, Community Based"),
    "HOSPITAL": ("282N00000X", "General Acute Care Hospital"),
    "LABORATORY SERVICES": ("291U00000X", "Clinical Medical Laboratory"),
    "OUTPATIENT THERAPY SERVICES": ("261QR0400X", "Rehabilitation"),
    "PHYSICAL THERAPY, REHAB SERVICES": ("225100000X", "Physical Therapist"),
    "SKILLED NURSING FACILITY": ("314000000X", "Skilled Nursing Facility"),
    "URGENT CARE": ("261QU0200X", "Urgent Care Clinic/Center"),
}


@dataclass(frozen=True)
class MpcnParsedName:
    """Structured person name extracted from MPCN JSON or HPN HTML listings."""

    family: str
    given_tokens: tuple[str, ...]
    suffixes: tuple[str, ...]
    credentials: tuple[str, ...]


@dataclass(frozen=True)
class MpcnRosterIndex:
    """Deduplicated clinician offices, facility entries, and multi-network clinician-office pairs."""

    offices_by_id: dict[str, dict[str, Any]]
    facilities_by_id: dict[str, dict[str, Any]]
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...]
    clinician_entry_count: int
    facility_entry_count: int
    clinician_office_pairs: int


@dataclass(frozen=True)
class MpcnNormalizationSummary:
    """Verified per-family NDJSON output metadata and normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    total_clinician_offices: int
    total_facilities: int
    clinician_office_pairs: int
    clinician_offices_with_npi: int
    clinician_offices_without_npi: int
    npi_resolution_by_tier: dict[str, int]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json(list(keys)).encode("utf-8")).hexdigest()[:32]
    return f"mpcn-{kind}-{digest}"


def _norm_key_text(raw_text: str) -> str:
    return _ALNUM_RE.sub(" ", (raw_text or "").upper()).strip()


def _is_credential_token(token: str) -> bool:
    cleaned = token.strip(".,()").upper()
    if not cleaned:
        return False
    if cleaned in _CREDENTIAL_TOKENS or cleaned.replace(".", "") in _CREDENTIAL_TOKENS:
        return True
    return _CREDENTIAL_BOARD_RE.fullmatch(cleaned) is not None


def _strip_qualifiers_from_tokens(
    tokens: list[str],
    suffixes: list[str],
    credentials: list[str],
) -> list[str]:
    kept_tokens: list[str] = []
    for raw_token in tokens:
        cleaned = raw_token.strip(".,")
        upper = cleaned.upper()
        if not cleaned:
            continue
        if _is_credential_token(cleaned):
            credentials.append(upper)
        elif upper in _SUFFIX_TOKENS:
            suffixes.append(cleaned)
        else:
            kept_tokens.append(cleaned)
    return kept_tokens


def _parse_mpcn_json_name(raw_name: str) -> MpcnParsedName:
    parts = [segment.strip() for segment in raw_name.split(",") if segment.strip()]
    if not parts:
        return MpcnParsedName("", (), (), ())
    suffixes: list[str] = []
    credentials: list[str] = []
    if len(parts) == 1:
        tokens = _strip_qualifiers_from_tokens(parts[0].split(), suffixes, credentials)
        if not tokens:
            return MpcnParsedName("", (), tuple(suffixes), tuple(credentials))
        return MpcnParsedName(tokens[-1], tuple(tokens[:-1]), tuple(suffixes), tuple(credentials))

    family_tokens = _strip_qualifiers_from_tokens(parts[0].split(), suffixes, credentials)
    given_tokens: list[str] = []
    for trailing_part in parts[1:]:
        given_tokens.extend(_strip_qualifiers_from_tokens(trailing_part.split(), suffixes, credentials))
    family = " ".join(family_tokens)
    return MpcnParsedName(family, tuple(given_tokens), tuple(suffixes), tuple(credentials))


def _parse_hpn_html_name(raw_display_name: str, cleaned_name: str) -> MpcnParsedName:
    suffixes: list[str] = []
    credentials: list[str] = []
    normalized_nbsp = raw_display_name.replace("&nbsp;", "\xa0").replace("&NBSP;", "\xa0")
    comma_parts = [segment.strip() for segment in normalized_nbsp.split(",") if segment.strip()]
    if not comma_parts:
        return _parse_mpcn_json_name(cleaned_name)

    person_part = comma_parts[0]
    for extra_part in comma_parts[1:]:
        _strip_qualifiers_from_tokens(extra_part.split(), suffixes, credentials)

    if "\xa0" in person_part:
        left_part, right_part = person_part.rsplit("\xa0", 1)
        given_tokens = _strip_qualifiers_from_tokens(clean_string(left_part).split(), suffixes, credentials)
        family_tokens = _strip_qualifiers_from_tokens(clean_string(right_part).split(), suffixes, credentials)
        return MpcnParsedName(
            " ".join(family_tokens),
            tuple(given_tokens),
            tuple(suffixes),
            tuple(credentials),
        )

    all_tokens = _strip_qualifiers_from_tokens(clean_string(person_part).split(), suffixes, credentials)
    if not all_tokens:
        return MpcnParsedName("", (), tuple(suffixes), tuple(credentials))
    return MpcnParsedName(all_tokens[-1], tuple(all_tokens[:-1]), tuple(suffixes), tuple(credentials))


def parse_mpcn_clinician_name(entry: MpcnDirectoryEntry) -> MpcnParsedName:
    """Parse clinician names from either MPCN comma-first or HPN given-first formats."""
    if entry.origin_channel == "hpn_html":
        return _parse_hpn_html_name(entry.raw_display_name, entry.reference_name)
    return _parse_mpcn_json_name(entry.reference_name)


def _has_organization_keyword(raw_name: str) -> bool:
    tokens = set(_norm_key_text(raw_name).split())
    return bool(tokens & _ORG_KEYWORDS)


def is_clinician_entry(entry: MpcnDirectoryEntry) -> bool:
    """Classify an MPCN or HPN directory entry as an individual clinician vs facility."""
    if entry.search_kind in {"facility", "hospital", "other"}:
        return False
    category_upper = entry.prac_category.upper()
    if category_upper in {"HOSPITAL", "ANCILLARY"}:
        return False
    parsed_name = parse_mpcn_clinician_name(entry)
    if not parsed_name.family:
        return False
    if entry.origin_channel == "hpn_html":
        return not _has_organization_keyword(entry.reference_name) or bool(parsed_name.credentials)
    if category_upper in {"PHYSICIAN (MD,DO)", "ALLIED"}:
        if "," not in entry.reference_name and _has_organization_keyword(entry.reference_name):
            return False
        return True
    if _has_organization_keyword(entry.reference_name) and not parsed_name.credentials:
        return False
    return "," in entry.reference_name and (bool(parsed_name.given_tokens) or bool(parsed_name.credentials))


def _address_identity_tuple(entry: MpcnDirectoryEntry) -> tuple[str, str, str, str]:
    zip5 = re.sub(r"\D", "", entry.postal_code)[:5]
    return (
        _norm_key_text(entry.address),
        _norm_key_text(entry.city),
        entry.state.upper(),
        zip5,
    )


def _office_identity_key(entry: MpcnDirectoryEntry) -> str:
    addr_tuple = _address_identity_tuple(entry)
    return hashlib.sha256(canonical_json(["office", *addr_tuple]).encode("utf-8")).hexdigest()[:32]


def _facility_identity_key(entry: MpcnDirectoryEntry) -> str:
    addr_tuple = _address_identity_tuple(entry)
    facility_name = _norm_key_text(entry.reference_name or entry.medical_group)
    return hashlib.sha256(canonical_json(["facility", facility_name, *addr_tuple]).encode("utf-8")).hexdigest()[:32]


def _clinician_identity_key(parsed_name: MpcnParsedName) -> str:
    family_key = _norm_key_text(parsed_name.family).lower()
    given_keys = _norm_key_text(" ".join(parsed_name.given_tokens)).lower().split()
    key_parts = [family_key, *given_keys]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:24]


def _register_clinician_office(offices_by_id: dict[str, dict[str, Any]], entry: MpcnDirectoryEntry) -> str:
    office_id = _office_identity_key(entry)
    existing_by_field = offices_by_id.get(office_id)
    office_name = entry.medical_group or entry.address or "MPCN Practice Office"
    if existing_by_field is None:
        offices_by_id[office_id] = {
            "OfficeId": office_id,
            "OfficeName": entry.medical_group or "",
            "FallbackName": office_name,
            "Address1": entry.address,
            "Address2": "",
            "City": entry.city,
            "State": entry.state,
            "Zip": entry.postal_code,
            "ContactPhone": entry.phone,
            "NetworkOrgIds": {entry.network_org_id},
        }
        return office_id
    if not existing_by_field["OfficeName"] and entry.medical_group:
        existing_by_field["OfficeName"] = entry.medical_group
    if not existing_by_field["ContactPhone"] and entry.phone:
        existing_by_field["ContactPhone"] = entry.phone
    if not existing_by_field["State"] and entry.state:
        existing_by_field["State"] = entry.state
    if not existing_by_field["Zip"] and entry.postal_code:
        existing_by_field["Zip"] = entry.postal_code
    existing_by_field["NetworkOrgIds"].add(entry.network_org_id)
    return office_id


def _register_facility(facilities_by_id: dict[str, dict[str, Any]], entry: MpcnDirectoryEntry) -> str:
    facility_id = _facility_identity_key(entry)
    existing_by_field = facilities_by_id.get(facility_id)
    specialties = set(entry.specialties)
    if not specialties and entry.prac_category.upper() == "HOSPITAL":
        specialties.add("General Acute Care Hospital")
    if existing_by_field is None:
        facilities_by_id[facility_id] = {
            "FacilityId": facility_id,
            "FacilityName": entry.reference_name or entry.medical_group or f"MPCN Facility {facility_id}",
            "Address1": entry.address,
            "Address2": "",
            "City": entry.city,
            "State": entry.state,
            "Zip": entry.postal_code,
            "ContactPhone": entry.phone,
            "NetworkOrgIds": {entry.network_org_id},
            "Specialties": specialties,
            "UpstreamIds": {entry.upstream_id} if entry.upstream_id else set(),
            "Categories": {entry.prac_category} if entry.prac_category else set(),
        }
        return facility_id
    if not existing_by_field["ContactPhone"] and entry.phone:
        existing_by_field["ContactPhone"] = entry.phone
    if not existing_by_field["State"] and entry.state:
        existing_by_field["State"] = entry.state
    existing_by_field["NetworkOrgIds"].add(entry.network_org_id)
    existing_by_field["Specialties"].update(specialties)
    if entry.upstream_id:
        existing_by_field["UpstreamIds"].add(entry.upstream_id)
    if entry.prac_category:
        existing_by_field["Categories"].add(entry.prac_category)
    return facility_id


def _merge_clinician_pair(
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]],
    office_id: str,
    provider_id: str,
    parsed_name: MpcnParsedName,
    entry: MpcnDirectoryEntry,
) -> None:
    pair = (office_id, provider_id)
    first_with_middle = " ".join(parsed_name.given_tokens)
    existing_tuple = clinician_by_pair.get(pair)
    if existing_tuple is None:
        clinician_by_pair[pair] = (
            entry.state,
            {
                "ProviderId": provider_id,
                "ProviderFirstName": first_with_middle,
                "ProviderLastName": parsed_name.family,
                "ProviderSex": "",
                "GivenTokens": list(parsed_name.given_tokens),
                "Family": parsed_name.family,
                "Suffixes": set(parsed_name.suffixes),
                "Credentials": set(parsed_name.credentials),
                "Specialties": set(entry.specialties),
                "NetworkOrgIds": {entry.network_org_id},
                "UpstreamIds": {entry.upstream_id} if entry.upstream_id else set(),
            },
        )
        return
    prev_state, existing_map = existing_tuple
    if not prev_state and entry.state:
        clinician_by_pair[pair] = (entry.state, existing_map)
    if len(parsed_name.given_tokens) > len(existing_map["GivenTokens"]):
        existing_map["GivenTokens"] = list(parsed_name.given_tokens)
        existing_map["ProviderFirstName"] = first_with_middle
    existing_map["Suffixes"].update(parsed_name.suffixes)
    existing_map["Credentials"].update(parsed_name.credentials)
    existing_map["Specialties"].update(entry.specialties)
    existing_map["NetworkOrgIds"].add(entry.network_org_id)
    if entry.upstream_id:
        existing_map["UpstreamIds"].add(entry.upstream_id)


def extract_roster_index(parsed_snapshot: MpcnParsedSnapshot) -> MpcnRosterIndex:
    """Deduplicate offices, facilities, and multi-network clinician-office bindings."""
    offices_by_id: dict[str, dict[str, Any]] = {}
    facilities_by_id: dict[str, dict[str, Any]] = {}
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}
    clinician_entry_count = 0
    facility_entry_count = 0

    for entry in parsed_snapshot.entries:
        if is_clinician_entry(entry):
            clinician_entry_count += 1
            parsed_name = parse_mpcn_clinician_name(entry)
            provider_id = _clinician_identity_key(parsed_name)
            office_id = _register_clinician_office(offices_by_id, entry)
            _merge_clinician_pair(clinician_by_pair, office_id, provider_id, parsed_name, entry)
        else:
            facility_entry_count += 1
            _register_facility(facilities_by_id, entry)

    ordered_clinicians = tuple(
        (office_id, provider_id, state_code, clinician_map)
        for (office_id, provider_id), (state_code, clinician_map) in sorted(clinician_by_pair.items())
    )
    return MpcnRosterIndex(
        offices_by_id=offices_by_id,
        facilities_by_id=facilities_by_id,
        clinician_entries=ordered_clinicians,
        clinician_entry_count=clinician_entry_count,
        facility_entry_count=facility_entry_count,
        clinician_office_pairs=len(ordered_clinicians),
    )


def build_payer_organization() -> dict[str, Any]:
    """Emit the managing MPCN payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": PAYER_ORG_NAME,
    }


def build_network_organization(network_spec) -> dict[str, Any]:
    """Emit one canonical Plan-Net Network Organization under the MPCN payer."""
    return {
        "resourceType": "Organization",
        "id": network_spec.network_org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_CODE_SYSTEM, "value": network_spec.code_identifier}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "name": network_spec.display_name,
    }


def _lookup_nucc_specialty(raw_specialty: str) -> tuple[str, str] | None:
    upper = raw_specialty.strip().upper()
    if upper in _NUCC_BY_SPECIALTY:
        return _NUCC_BY_SPECIALTY[upper]
    return _MPCN_NUCC_BY_SPECIALTY.get(upper)


def _specialty_codings(specialties: set[str]) -> list[dict[str, Any]]:
    concepts: list[dict[str, Any]] = []
    for raw_spec in sorted(specialties):
        if not raw_spec:
            continue
        nucc = _lookup_nucc_specialty(raw_spec)
        codings: list[dict[str, str]] = []
        if nucc is not None:
            codings.append({"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]})
        codings.append({"system": _SPECIALTY_SYSTEM, "code": raw_spec, "display": raw_spec})
        concepts.append({"coding": codings, "text": nucc[1] if nucc is not None else raw_spec})
    return concepts


def _build_address(site_by_field: dict[str, Any]) -> dict[str, Any] | None:
    lines = [line for line in (site_by_field.get("Address1"), site_by_field.get("Address2")) if line]
    city = site_by_field.get("City") or ""
    state = site_by_field.get("State") or ""
    postal = site_by_field.get("Zip") or ""
    if not (lines or city or state or postal):
        return None
    address_by_field: dict[str, Any] = {"country": "US"}
    if lines:
        address_by_field["line"] = lines
    if city:
        address_by_field["city"] = city
    if state:
        address_by_field["state"] = state
    if postal:
        address_by_field["postalCode"] = postal
    return address_by_field


def _build_site_location(
    loc_id: str,
    identifier_system: str,
    site_key: str,
    display_name: str,
    site_by_field: dict[str, Any],
) -> dict[str, Any]:
    location_by_field: dict[str, Any] = {
        "resourceType": "Location",
        "id": loc_id,
        "status": "active",
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "identifier": [{"system": identifier_system, "value": site_key}],
        "name": display_name,
    }
    if address_by_field := _build_address(site_by_field):
        location_by_field["address"] = address_by_field
    if phone := site_by_field.get("ContactPhone"):
        location_by_field["telecom"] = [{"system": "phone", "value": phone}]
    return location_by_field


def _collect_office_resources(
    offices_by_id: dict[str, dict[str, Any]],
    locations_by_id: dict[str, dict[str, Any]],
    organizations_by_id: dict[str, dict[str, Any]],
    affiliations_by_id: dict[str, dict[str, Any]],
) -> dict[str, tuple[str, str]]:
    refs_by_office: dict[str, tuple[str, str]] = {}
    for office_id in sorted(offices_by_id):
        office_by_field = offices_by_id[office_id]
        display_name = office_by_field["OfficeName"] or office_by_field["FallbackName"]
        loc_id = _hashed_id("loc", "office", office_id)
        org_id = _hashed_id("org", "grp", office_id)
        loc_resource = _build_site_location(loc_id, _OFFICE_SYSTEM, office_id, display_name, office_by_field)
        org_by_field: dict[str, Any] = {
            "resourceType": "Organization",
            "id": org_id,
            "active": True,
            "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
            "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
            "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "prvgrp"}]}],
            "name": display_name,
        }
        if telecom := loc_resource.get("telecom"):
            org_by_field["telecom"] = telecom
        aff_id = _hashed_id("aff", org_id, loc_id)
        affiliations_by_id[aff_id] = {
            "resourceType": "OrganizationAffiliation",
            "id": aff_id,
            "active": True,
            "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
            "participatingOrganization": {"reference": f"Organization/{org_id}"},
            "organization": {"reference": f"Organization/{PAYER_ORG_ID}"},
            "location": [{"reference": f"Location/{loc_id}"}],
            "network": [{"reference": f"Organization/{net_id}"} for net_id in sorted(office_by_field["NetworkOrgIds"])],
        }
        locations_by_id[loc_id] = loc_resource
        organizations_by_id[org_id] = org_by_field
        refs_by_office[office_id] = (loc_id, org_id)
    return refs_by_office


def _collect_facility_resources(
    facilities_by_id: dict[str, dict[str, Any]],
    locations_by_id: dict[str, dict[str, Any]],
    organizations_by_id: dict[str, dict[str, Any]],
    affiliations_by_id: dict[str, dict[str, Any]],
) -> None:
    for facility_id in sorted(facilities_by_id):
        fac_by_field = facilities_by_id[facility_id]
        loc_id = _hashed_id("loc", "fac", facility_id)
        org_id = _hashed_id("org", "fac", facility_id)
        loc_resource = _build_site_location(
            loc_id, _FACILITY_SYSTEM, facility_id, fac_by_field["FacilityName"], fac_by_field
        )
        identifiers = [{"system": _FACILITY_SYSTEM, "value": facility_id}]
        for upstream_id in sorted(fac_by_field["UpstreamIds"]):
            identifiers.append({"system": _UPSTREAM_ID_SYSTEM, "value": upstream_id})
        org_by_field: dict[str, Any] = {
            "resourceType": "Organization",
            "id": org_id,
            "active": True,
            "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
            "identifier": identifiers,
            "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "fac"}]}],
            "name": fac_by_field["FacilityName"],
        }
        if address_by_field := loc_resource.get("address"):
            org_by_field["address"] = [address_by_field]
        if telecom := loc_resource.get("telecom"):
            org_by_field["telecom"] = telecom
        aff_id = _hashed_id("aff", org_id, loc_id)
        aff_by_field: dict[str, Any] = {
            "resourceType": "OrganizationAffiliation",
            "id": aff_id,
            "active": True,
            "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
            "participatingOrganization": {"reference": f"Organization/{org_id}"},
            "organization": {"reference": f"Organization/{PAYER_ORG_ID}"},
            "location": [{"reference": f"Location/{loc_id}"}],
            "network": [{"reference": f"Organization/{net_id}"} for net_id in sorted(fac_by_field["NetworkOrgIds"])],
        }
        if specialties := _specialty_codings(fac_by_field["Specialties"]):
            aff_by_field["specialty"] = specialties
        locations_by_id[loc_id] = loc_resource
        organizations_by_id[org_id] = org_by_field
        affiliations_by_id[aff_id] = aff_by_field


def _collect_site_resources(
    roster: MpcnRosterIndex,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, tuple[str, str]]]:
    locations_by_id: dict[str, dict[str, Any]] = {}
    organizations_by_id: dict[str, dict[str, Any]] = {PAYER_ORG_ID: build_payer_organization()}
    for spec in NETWORK_SPECS:
        organizations_by_id[spec.network_org_id] = build_network_organization(spec)
    affiliations_by_id: dict[str, dict[str, Any]] = {}
    refs_by_office = _collect_office_resources(
        roster.offices_by_id, locations_by_id, organizations_by_id, affiliations_by_id
    )
    _collect_facility_resources(roster.facilities_by_id, locations_by_id, organizations_by_id, affiliations_by_id)
    return locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office


def _practitioner_id(provider_id: str, valid_npi: str | None) -> str:
    if valid_npi:
        return f"mpcn-npi-{valid_npi}"
    return f"mpcn-prac-{provider_id}"


def _build_practitioner(prac_id: str, valid_npi: str | None, state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    if valid_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": valid_npi})
    for pid in sorted(state_by_field["provider_ids"]):
        identifiers.append({"system": _PROVIDER_SYSTEM, "value": pid})
    for upstream_id in sorted(state_by_field["upstream_ids"]):
        identifiers.append({"system": _UPSTREAM_ID_SYSTEM, "value": upstream_id})
    name_by_field: dict[str, Any] = {"family": state_by_field["family"]}
    if state_by_field["given"]:
        name_by_field["given"] = state_by_field["given"]
    if state_by_field["suffixes"]:
        name_by_field["suffix"] = sorted(state_by_field["suffixes"])
    person_by_field: dict[str, Any] = {
        "resourceType": "Practitioner",
        "id": prac_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "identifier": identifiers,
        "name": [name_by_field],
    }
    qualifications = [{"code": {"text": cred}} for cred in sorted(state_by_field["credentials"])]
    if qualifications:
        person_by_field["qualification"] = qualifications
    return person_by_field


def _build_practitioner_role(
    role_id: str,
    prac_id: str,
    loc_id: str,
    role_by_field: dict[str, Any],
) -> dict[str, Any]:
    extensions = [
        {
            "url": _PLAN_NET + "network-reference",
            "valueReference": {"reference": f"Organization/{net_id}"},
        }
        for net_id in sorted(role_by_field["network_org_ids"])
    ]
    resource_by_field: dict[str, Any] = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "practitioner": {"reference": f"Practitioner/{prac_id}"},
        "organization": {"reference": f"Organization/{role_by_field['org_id']}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": extensions,
    }
    if specialties := _specialty_codings(role_by_field["specialties"]):
        resource_by_field["specialty"] = specialties
    if telecom := role_by_field.get("telecom"):
        resource_by_field["telecom"] = telecom
    return resource_by_field


def _collect_clinician_resources(
    roster: MpcnRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    refs_by_office: dict[str, tuple[str, str]],
    stats_by_name: Counter[str],
) -> tuple[dict[tuple[str, str | None], dict[str, Any]], dict[tuple[str, str], dict[str, Any]]]:
    prac_by_key: dict[tuple[str, str | None], dict[str, Any]] = {}
    role_by_pair: dict[tuple[str, str], dict[str, Any]] = {}

    for office_id, provider_id, _state_code, clinician_by_field in roster.clinician_entries:
        loc_id, org_id = refs_by_office[office_id]
        office_by_field = roster.offices_by_id[office_id]
        resolved_npi = npi_by_pair.get((office_id, provider_id))
        valid_npi = resolved_npi if is_valid_npi(resolved_npi) else None
        stats_by_name["clinician_offices_with_npi" if valid_npi else "clinician_offices_without_npi"] += 1

        prac_id = _practitioner_id(provider_id, valid_npi)
        prac_key = (prac_id, valid_npi)
        if prac_key not in prac_by_key:
            require(bool(clinician_by_field["Family"]), "mpcn_directory_clinician_name_missing")
            prac_by_key[prac_key] = {
                "family": clinician_by_field["Family"],
                "given": list(clinician_by_field["GivenTokens"]),
                "suffixes": set(),
                "credentials": set(),
                "provider_ids": set(),
                "upstream_ids": set(),
            }
        prac_state = prac_by_key[prac_key]
        if len(clinician_by_field["GivenTokens"]) > len(prac_state["given"]):
            prac_state["given"] = list(clinician_by_field["GivenTokens"])
        prac_state["provider_ids"].add(provider_id)
        prac_state["upstream_ids"].update(clinician_by_field["UpstreamIds"])
        prac_state["suffixes"].update(clinician_by_field["Suffixes"])
        prac_state["credentials"].update(clinician_by_field["Credentials"])

        role_key = (prac_id, loc_id)
        if role_key not in role_by_pair:
            phone = office_by_field.get("ContactPhone")
            role_by_pair[role_key] = {
                "org_id": org_id,
                "network_org_ids": set(),
                "specialties": set(),
                "telecom": [{"system": "phone", "value": phone}] if phone else [],
            }
        role_by_pair[role_key]["network_org_ids"].update(clinician_by_field["NetworkOrgIds"])
        role_by_pair[role_key]["specialties"].update(clinician_by_field["Specialties"])

    return prac_by_key, role_by_pair


def iter_normalized_resources(
    roster: MpcnRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    stats_by_name: Counter[str] | None = None,
):
    """Yield Plan-Net M5 FHIR resources strictly sorted by (resourceType, id)."""
    counts_by_name = stats_by_name if stats_by_name is not None else Counter()
    locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office = _collect_site_resources(roster)
    prac_by_key, role_by_pair = _collect_clinician_resources(roster, npi_by_pair, refs_by_office, counts_by_name)

    for loc_id in sorted(locations_by_id):
        yield locations_by_id.pop(loc_id)
    for org_id in sorted(organizations_by_id):
        yield organizations_by_id.pop(org_id)
    for aff_id in sorted(affiliations_by_id):
        yield affiliations_by_id.pop(aff_id)
    for (prac_id, valid_npi), prac_state in sorted(prac_by_key.items(), key=lambda entry: entry[0][0]):
        yield _build_practitioner(prac_id, valid_npi, prac_state)
    ordered_roles = sorted((_hashed_id("role", prac_id, loc_id), prac_id, loc_id) for prac_id, loc_id in role_by_pair)
    for role_id, prac_id, loc_id in ordered_roles:
        yield _build_practitioner_role(role_id, prac_id, loc_id, role_by_pair.pop((prac_id, loc_id)))


def _open_family_writers(
    normalized_dir: Path,
    temp_paths_by_family: dict[str, Path],
    handles_by_family: dict[str, gzip.GzipFile],
) -> None:
    for family in RESOURCE_TYPES:
        fd, temp_name = tempfile.mkstemp(prefix=f".{family}-", dir=normalized_dir)
        temp_paths_by_family[family] = Path(temp_name)
        raw_file = None
        try:
            os.fchmod(fd, 0o640)
            raw_file = os.fdopen(fd, "wb")
            handles_by_family[family] = gzip.GzipFile(filename="", mode="wb", fileobj=raw_file, mtime=0)
        except BaseException:
            if raw_file is not None:
                raw_file.close()
            else:
                os.close(fd)
            raise


def _close_remaining_writers(
    handles_by_family: dict[str, gzip.GzipFile], temp_paths_by_family: dict[str, Path]
) -> None:
    for gz_handle in handles_by_family.values():
        underlying = gz_handle.fileobj
        try:
            gz_handle.close()
        finally:
            if underlying is not None and not underlying.closed:
                underlying.close()
    for leftover_path in temp_paths_by_family.values():
        leftover_path.unlink(missing_ok=True)


def _fsync_directory(directory_path: Path) -> None:
    dir_fd = os.open(directory_path, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def _commit_family_writers(
    normalized_dir: Path,
    handles_by_family: dict[str, gzip.GzipFile],
    temp_paths_by_family: dict[str, Path],
    counts_by_family: dict[str, int],
    digests_by_family: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    outputs_by_family: dict[str, dict[str, Any]] = {}
    for family in RESOURCE_TYPES:
        gz_handle = handles_by_family[family]
        underlying = gz_handle.fileobj
        try:
            gz_handle.close()
            if underlying is not None:
                underlying.flush()
                os.fsync(underlying.fileno())
        finally:
            handles_by_family.pop(family, None)
            if underlying is not None and not underlying.closed:
                underlying.close()
        final_name = f"{family}.ndjson.gz"
        final_path = normalized_dir / final_name
        os.replace(temp_paths_by_family[family], final_path)
        temp_paths_by_family.pop(family, None)
        outputs_by_family[family] = {
            "filename": final_name,
            "count": counts_by_family[family],
            "sha256": digests_by_family[family].hexdigest(),
            "compressed_bytes": final_path.stat().st_size,
        }
    _fsync_directory(normalized_dir)
    return outputs_by_family


def write_normalized_families(
    normalized_dir: Path,
    roster: MpcnRosterIndex,
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]],
) -> MpcnNormalizationSummary:
    """Write sorted gzipped NDJSON per Plan-Net M5 family with SHA-256 digests."""
    _directory(normalized_dir)
    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items() if npi}
    tier_counts = Counter(tier for _npi, tier in resolutions_by_pair.values())
    stats_by_name: Counter[str] = Counter()
    digests_by_family = {family: hashlib.sha256() for family in RESOURCE_TYPES}
    counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
    temp_paths_by_family: dict[str, Path] = {}
    handles_by_family: dict[str, gzip.GzipFile] = {}
    try:
        _open_family_writers(normalized_dir, temp_paths_by_family, handles_by_family)
        for resource_map in iter_normalized_resources(roster, npi_by_pair, stats_by_name):
            family = resource_map["resourceType"]
            line_bytes = (canonical_json(resource_map) + "\n").encode("utf-8")
            handles_by_family[family].write(line_bytes)
            digests_by_family[family].update(line_bytes)
            counts_by_family[family] += 1
        outputs_by_family = _commit_family_writers(
            normalized_dir, handles_by_family, temp_paths_by_family, counts_by_family, digests_by_family
        )
    finally:
        _close_remaining_writers(handles_by_family, temp_paths_by_family)

    return MpcnNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        total_clinician_offices=len(roster.offices_by_id),
        total_facilities=len(roster.facilities_by_id),
        clinician_office_pairs=roster.clinician_office_pairs,
        clinician_offices_with_npi=stats_by_name["clinician_offices_with_npi"],
        clinician_offices_without_npi=stats_by_name["clinician_offices_without_npi"],
        npi_resolution_by_tier=dict(sorted(tier_counts.items())),
    )

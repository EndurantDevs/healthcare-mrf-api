# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize validated PHP KC multi-network rosters and resolved NPIs into Plan-Net M5 FHIR."""

from __future__ import annotations

import gzip
import hashlib
import os
import re
import tempfile
from collections import Counter
from dataclasses import dataclass
from itertools import combinations
from pathlib import Path
from typing import Any

from process.cofinity_directory_normalization import _NUCC_BY_SPECIALTY as _BASE_NUCC_BY_SPECIALTY
from process.phpkc_directory_contract import (
    NETWORK_SPECS,
    NETWORK_SPECS_BY_ID,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
    RESOURCE_TYPES,
    PhpkcClinicRecord,
    PhpkcNetworkSpec,
    PhpkcProviderMember,
    PhpkcSearchEntry,
    require,
)
from process.phpkc_directory_npi_resolution import (
    is_clinician_identity_compatible,
    prepare_phpkc_clinician_name,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_SYSTEM = "urn:phpkc:network"
_OFFICE_SYSTEM = "urn:phpkc:office"
_ADDRESS_ID_SYSTEM = "urn:phpkc:address-id"
_TAX_ID_SYSTEM = "urn:phpkc:tax-id"
_PROVIDER_ID_SYSTEM = "urn:phpkc:provider-id"
_SPECIALTY_SYSTEM = "urn:phpkc:specialty"
_SPECIALTY_ID_SYSTEM = "urn:phpkc:specialty-id"

_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_GENDER_BY_CODE = {"M": "male", "F": "female"}
_ALNUM_RE = re.compile(r"[^A-Z0-9]+")

_EXTRA_NUCC_BY_SPECIALTY = {
    "NURSE - ADVANCED PRACTICE": ("363L00000X", "Nurse Practitioner"),
    "NURSE PRACTITIONER": ("363L00000X", "Nurse Practitioner"),
    "FAMILY PRACTICE": ("207Q00000X", "Family Medicine"),
    "PHYSICIAN ASSISTANT": ("363A00000X", "Physician Assistant"),
    "GENERAL DENTISTRY": ("1223G0001X", "General Practice Dentistry"),
    "DENTISTRY": ("122300000X", "Dentist"),
    "DENTIST": ("122300000X", "Dentist"),
    "ENDODONTICS": ("1223E0200X", "Endodontics"),
    "ORAL SURGERY": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "ORAL AND MAXILLOFACIAL SURGERY": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "ORTHODONTICS": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "PEDIATRIC DENTISTRY": ("1223P0221X", "Pediatric Dentistry"),
    "PERIODONTICS": ("1223P0300X", "Periodontics"),
    "PROSTHODONTICS": ("1223P0700X", "Prosthodontics"),
    "OPTOMETRIST": ("152W00000X", "Optometrist"),
    "OCCUPATIONAL THERAPY": ("225X00000X", "Occupational Therapist"),
    "SPEECH THERAPY": ("235Z00000X", "Speech-Language Pathologist"),
    "AUDIOLOGY": ("231H00000X", "Audiologist"),
    "URGENT CARE": ("261QU0200X", "Urgent Care Clinic/Center"),
    "HOSPITAL": ("282N00000X", "General Acute Care Hospital"),
}
_NUCC_BY_SPECIALTY = {**_BASE_NUCC_BY_SPECIALTY, **_EXTRA_NUCC_BY_SPECIALTY}


@dataclass(frozen=True)
class PhpkcRosterIndex:
    """Deduplicated clinics, clinicians, and multi-network telemetry ready for Stage-2 NPI and M5."""

    offices_by_id: dict[str, dict[str, Any]]
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...]
    clinician_office_pairs: int
    offices_with_clinicians: int
    facility_only_offices: int
    nucc_from_address1_count: int
    network_entry_counts: dict[str, int]
    distinct_states: tuple[str, ...]
    omitted_unusable_clinicians: int = 0


@dataclass(frozen=True)
class PhpkcNormalizationSummary:
    """Verified per-family NDJSON output metadata and normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    total_offices: int
    facility_only_offices: int
    clinician_office_pairs: int
    clinician_offices_with_npi: int
    clinician_offices_without_npi: int
    npi_resolution_by_tier: dict[str, int]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json(list(keys)).encode("utf-8")).hexdigest()[:32]
    return f"phpkc-{kind}-{digest}"


def _norm_key_text(raw_text: str) -> str:
    return _ALNUM_RE.sub(" ", (raw_text or "").upper()).strip()


def _office_identity_key(clinic: PhpkcClinicRecord) -> str:
    zip5 = clinic.postal_code[:5] if len(clinic.postal_code) >= 5 else clinic.postal_code
    if clinic.sys_address_id:
        key_parts = [
            "addr",
            clinic.sys_address_id,
            clinic.street_1.lower(),
            clinic.city.lower(),
            clinic.state.upper(),
            zip5,
        ]
    else:
        key_parts = [
            "loc",
            clinic.clinic_name.lower(),
            clinic.street_1.lower(),
            clinic.street_2.lower(),
            clinic.city.lower(),
            clinic.state.upper(),
            zip5,
        ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:32]


def _clinician_provider_key(member: PhpkcProviderMember) -> str:
    if member.sys_provider_id:
        return f"pid:{member.sys_provider_id}"
    digest = hashlib.sha256(
        canonical_json(
            [
                member.last_name.lower(),
                member.first_name.lower(),
                member.middle_initial.lower(),
                member.suffix.lower(),
            ]
        ).encode("utf-8")
    ).hexdigest()[:24]
    return f"name:{digest}"


def _name_tokens(raw_text: str) -> list[str]:
    return [tok.strip(".,") for tok in (raw_text or "").split() if tok.strip(".,")]


def _is_individual_member(member: PhpkcProviderMember) -> bool:
    return bool(_name_tokens(member.first_name) and _name_tokens(member.last_name))


def _register_office(
    offices_by_id: dict[str, dict[str, Any]],
    clinic: PhpkcClinicRecord,
    network_org_id: str,
) -> str:
    office_id = _office_identity_key(clinic)
    existing = offices_by_id.get(office_id)
    if existing is None:
        offices_by_id[office_id] = {
            "OfficeId": office_id,
            "SysAddressId": clinic.sys_address_id,
            "ClinicTaxId": clinic.clinic_tax_id,
            "OfficeName": clinic.clinic_name,
            "Address1": clinic.street_1,
            "Address2": clinic.street_2,
            "City": clinic.city,
            "State": clinic.state,
            "Zip": clinic.postal_code,
            "Latitude": clinic.latitude,
            "Longitude": clinic.longitude,
            "ContactPhone": clinic.phone,
            "Fax": clinic.fax,
            "WebsiteUrl": clinic.website_url,
            "NetworkIds": {network_org_id},
            "ExtractedNuccCodes": set(clinic.extracted_nucc_codes),
            "FacilitySpecialties": set(),
        }
        return office_id
    existing["NetworkIds"].add(network_org_id)
    existing["ExtractedNuccCodes"].update(clinic.extracted_nucc_codes)
    for field_name, candidate_val in (
        ("SysAddressId", clinic.sys_address_id),
        ("ClinicTaxId", clinic.clinic_tax_id),
        ("OfficeName", clinic.clinic_name),
        ("Address1", clinic.street_1),
        ("Address2", clinic.street_2),
        ("ContactPhone", clinic.phone),
        ("Fax", clinic.fax),
        ("WebsiteUrl", clinic.website_url),
    ):
        if not existing[field_name] and candidate_val:
            existing[field_name] = candidate_val
    if (
        existing["Latitude"] is None
        and existing["Longitude"] is None
        and clinic.latitude is not None
        and clinic.longitude is not None
    ):
        existing["Latitude"] = clinic.latitude
        existing["Longitude"] = clinic.longitude
    return office_id


def _merge_clinician_pair(
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]],
    office_id: str,
    member: PhpkcProviderMember,
    clinic: PhpkcClinicRecord,
    spec: PhpkcNetworkSpec,
) -> str:
    provider_key = _clinician_provider_key(member)
    pair = (office_id, provider_key)
    first_with_middle = " ".join(part for part in (member.first_name, member.middle_initial) if part)
    specialty_pair = (member.primary_specialty_id, member.primary_specialty)
    existing_entry = clinician_by_pair.get(pair)
    if existing_entry is None:
        clinician_by_pair[pair] = (
            clinic.state,
            {
                "ProviderId": provider_key,
                "SysProviderId": member.sys_provider_id,
                "ProviderFirstName": first_with_middle,
                "ProviderLastName": member.last_name,
                "ProviderSex": member.gender,
                "FirstName": member.first_name,
                "MiddleName": member.middle_initial,
                "LastName": member.last_name,
                "Suffix": member.suffix,
                "Phone": member.phone,
                "Degrees": {member.degree} if member.degree else set(),
                "Specialties": {specialty_pair} if any(specialty_pair) else set(),
                "ExtractedNuccCodes": set(clinic.extracted_nucc_codes),
                "NetworkIds": {spec.network_org_id},
            },
        )
        return provider_key
    clinician_map = existing_entry[1]
    clinician_map["NetworkIds"].add(spec.network_org_id)
    clinician_map["ExtractedNuccCodes"].update(clinic.extracted_nucc_codes)
    if any(specialty_pair):
        clinician_map["Specialties"].add(specialty_pair)
    if member.degree:
        clinician_map["Degrees"].add(member.degree)
    if not clinician_map["Phone"] and member.phone:
        clinician_map["Phone"] = member.phone
    if not clinician_map["ProviderSex"] and member.gender:
        clinician_map["ProviderSex"] = member.gender
    if not clinician_map["MiddleName"] and member.middle_initial:
        clinician_map["MiddleName"] = member.middle_initial
        clinician_map["ProviderFirstName"] = first_with_middle
    return provider_key


def extract_roster_index(parsed_entries: list[PhpkcSearchEntry] | tuple[PhpkcSearchEntry, ...]) -> PhpkcRosterIndex:
    """Deduplicate multi-network clinics and clinician-office bindings for NPI and M5 staging."""
    offices_by_id: dict[str, dict[str, Any]] = {}
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}
    offices_with_clinicians: set[str] = set()
    network_counts: Counter[str] = Counter()
    flags_by_provider: dict[str, list[bool]] = {}
    nucc_from_address1_count = 0
    omitted_unusable_clinicians = 0
    states: set[str] = set()

    for search_entry in parsed_entries:
        spec = NETWORK_SPECS_BY_ID[search_entry.directory_id]
        network_counts[spec.directory_id] += 1
        clinic = search_entry.clinic
        if clinic.extracted_nucc_codes:
            nucc_from_address1_count += 1
        if clinic.state:
            states.add(clinic.state)
        office_id = _register_office(offices_by_id, clinic, spec.network_org_id)
        individual_members: list[PhpkcProviderMember] = []
        for member in search_entry.providers:
            if _is_individual_member(member):
                individual_members.append(member)
            elif member.first_name or member.last_name:
                omitted_unusable_clinicians += 1
        if not individual_members:
            if search_entry.provider_specialty:
                offices_by_id[office_id]["FacilitySpecialties"].add(("", search_entry.provider_specialty))
            continue
        offices_with_clinicians.add(office_id)
        for member in individual_members:
            provider_key = _merge_clinician_pair(clinician_by_pair, office_id, member, clinic, spec)
            flag_key = f"{office_id}:{provider_key}" if provider_key.startswith("name:") else provider_key
            provider_flags = flags_by_provider.setdefault(flag_key, [False, False])
            if spec.is_dental:
                provider_flags[1] = True
            else:
                provider_flags[0] = True

    for (office_id, provider_key), (_state, clinician_map) in clinician_by_pair.items():
        flag_key = f"{office_id}:{provider_key}" if provider_key.startswith("name:") else provider_key
        has_medical, has_dental = flags_by_provider[flag_key]
        clinician_map["IsDentalOnly"] = has_dental and not has_medical

    ordered_clinicians = tuple(
        (office_id, provider_key, state_code, clinician_map)
        for (office_id, provider_key), (state_code, clinician_map) in sorted(clinician_by_pair.items())
    )
    return PhpkcRosterIndex(
        offices_by_id=offices_by_id,
        clinician_entries=ordered_clinicians,
        clinician_office_pairs=len(ordered_clinicians),
        offices_with_clinicians=len(offices_with_clinicians),
        facility_only_offices=len(offices_by_id) - len(offices_with_clinicians),
        nucc_from_address1_count=nucc_from_address1_count,
        network_entry_counts=dict(sorted(network_counts.items())),
        distinct_states=tuple(sorted(states)),
        omitted_unusable_clinicians=omitted_unusable_clinicians,
    )


def build_payer_organization() -> dict[str, Any]:
    """Emit the managing Preferred Health Professionals payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": PAYER_ORG_NAME,
    }


def build_network_organization(spec: PhpkcNetworkSpec) -> dict[str, Any]:
    """Emit one canonical Plan-Net Network Organization for a PHP KC public network."""
    return {
        "resourceType": "Organization",
        "id": spec.network_org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_SYSTEM, "value": spec.code}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "name": spec.display_name,
    }


def _office_telecom(office_by_field: dict[str, Any]) -> list[dict[str, str]]:
    telecom_entries: list[dict[str, str]] = []
    if phone := office_by_field.get("ContactPhone"):
        telecom_entries.append({"system": "phone", "value": phone})
    if fax := office_by_field.get("Fax"):
        telecom_entries.append({"system": "fax", "value": fax})
    if website := office_by_field.get("WebsiteUrl"):
        telecom_entries.append({"system": "url", "value": website})
    return telecom_entries


def _build_location(office_by_field: dict[str, Any]) -> dict[str, Any]:
    office_id = office_by_field["OfficeId"]
    lines = [line for line in (office_by_field.get("Address1"), office_by_field.get("Address2")) if line]
    address_by_field: dict[str, Any] = {}
    if lines:
        address_by_field["line"] = lines
    if city := office_by_field.get("City"):
        address_by_field["city"] = city
    if state := office_by_field.get("State"):
        address_by_field["state"] = state
    if postal_code := office_by_field.get("Zip"):
        address_by_field["postalCode"] = postal_code

    identifiers = [{"system": _OFFICE_SYSTEM, "value": office_id}]
    if sys_address_id := office_by_field.get("SysAddressId"):
        identifiers.insert(0, {"system": _ADDRESS_ID_SYSTEM, "value": sys_address_id})

    location_by_field: dict[str, Any] = {
        "resourceType": "Location",
        "id": _hashed_id("loc", office_id),
        "status": "active",
        "identifier": identifiers,
    }
    if office_name := office_by_field.get("OfficeName"):
        location_by_field["name"] = office_name
    if address_by_field:
        location_by_field["address"] = address_by_field
    if office_by_field.get("Latitude") is not None and office_by_field.get("Longitude") is not None:
        location_by_field["position"] = {
            "longitude": office_by_field["Longitude"],
            "latitude": office_by_field["Latitude"],
        }
    if telecom := _office_telecom(office_by_field):
        location_by_field["telecom"] = telecom
    return location_by_field


def _specialty_concepts(
    specialties: set[tuple[str, str]],
    extracted_nucc_codes: set[str],
) -> list[dict[str, Any]]:
    concepts: list[dict[str, Any]] = []
    seen_nucc_codes: set[str] = set()
    for nucc_code in sorted(extracted_nucc_codes):
        if nucc_code and nucc_code not in seen_nucc_codes:
            seen_nucc_codes.add(nucc_code)
            concepts.append({"coding": [{"system": _NUCC_SYSTEM, "code": nucc_code}], "text": nucc_code})
    for spec_id, spec_name in sorted(specialties):
        codings: list[dict[str, str]] = []
        mapped = _NUCC_BY_SPECIALTY.get(spec_name.upper()) if spec_name else None
        if mapped and mapped[0] not in seen_nucc_codes:
            seen_nucc_codes.add(mapped[0])
            codings.append({"system": _NUCC_SYSTEM, "code": mapped[0], "display": mapped[1]})
        if spec_id:
            codings.append({"system": _SPECIALTY_ID_SYSTEM, "code": spec_id})
        if spec_name:
            codings.append({"system": _SPECIALTY_SYSTEM, "code": spec_name, "display": spec_name})
        if codings:
            concepts.append({"coding": codings, "text": mapped[1] if mapped else (spec_name or spec_id)})
    return concepts


def _clinic_org_id(office_by_field: dict[str, Any], loc_id: str) -> str:
    tax_id = office_by_field.get("ClinicTaxId") or ""
    norm_name = _norm_key_text(office_by_field.get("OfficeName") or "")
    if tax_id and norm_name:
        return _hashed_id("org", "tin", tax_id, norm_name)
    if tax_id:
        return _hashed_id("org", "tin", tax_id)
    return _hashed_id("org", "loc", loc_id)


def _merge_clinic_org(
    org_states_by_id: dict[str, dict[str, Any]],
    org_id: str,
    office_by_field: dict[str, Any],
    location_by_field: dict[str, Any],
) -> None:
    state = org_states_by_id.get(org_id)
    if state is None:
        org_states_by_id[org_id] = {
            "name": location_by_field.get("name") or f"PHP KC Clinic {office_by_field['OfficeId']}",
            "tax_id": office_by_field.get("ClinicTaxId") or "",
            "office_ids": {office_by_field["OfficeId"]},
            "telecom": list(location_by_field.get("telecom") or ()),
        }
        return
    state["office_ids"].add(office_by_field["OfficeId"])
    if not state["telecom"] and location_by_field.get("telecom"):
        state["telecom"] = list(location_by_field["telecom"])


def _build_clinic_org(org_id: str, state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    if tax_id := state_by_field["tax_id"]:
        identifiers.append({"system": _TAX_ID_SYSTEM, "value": tax_id})
    for office_id in sorted(state_by_field["office_ids"]):
        identifiers.append({"system": _OFFICE_SYSTEM, "value": office_id})
    org_by_field: dict[str, Any] = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "prov"}]}],
        "identifier": identifiers,
        "name": state_by_field["name"],
    }
    if state_by_field["telecom"]:
        org_by_field["telecom"] = state_by_field["telecom"]
    return org_by_field


def _build_affiliation(org_id: str, loc_id: str, office_by_field: dict[str, Any]) -> dict[str, Any]:
    affiliation_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, loc_id),
        "active": True,
        "participatingOrganization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "network": [{"reference": f"Organization/{net_id}"} for net_id in sorted(office_by_field["NetworkIds"])],
    }
    specialties = _specialty_concepts(
        office_by_field["FacilitySpecialties"],
        office_by_field["ExtractedNuccCodes"],
    )
    if specialties:
        affiliation_by_field["specialty"] = specialties
    return affiliation_by_field


def _parsed_human_name(clinician_by_field: dict[str, Any]) -> dict[str, Any]:
    family_tokens = _name_tokens(clinician_by_field.get("LastName") or "")
    given_tokens = _name_tokens(clinician_by_field.get("FirstName") or "")
    given_tokens.extend(_name_tokens(clinician_by_field.get("MiddleName") or ""))
    suffixes = _name_tokens(clinician_by_field.get("Suffix") or "")
    while len(family_tokens) > 1 and family_tokens[-1].upper() in _SUFFIX_TOKENS:
        suffixes.insert(0, family_tokens.pop())
    family = " ".join(family_tokens)
    if not family and given_tokens:
        family = given_tokens.pop()
    require(bool(family), "phpkc_directory_clinician_name_missing")
    name_by_field: dict[str, Any] = {"family": family}
    if given_tokens:
        name_by_field["given"] = given_tokens
    if suffixes:
        name_by_field["suffix"] = suffixes
    return name_by_field


def _is_valid_sys_provider_id(sys_provider_id: str) -> bool:
    return (
        bool(sys_provider_id)
        and sys_provider_id.isascii()
        and sys_provider_id.isdecimal()
        and len(sys_provider_id) <= 40
    )


def _practitioner_id(office_id: str, provider_key: str, sys_provider_id: str, valid_npi: str | None) -> str:
    if valid_npi:
        return f"phpkc-npi-{valid_npi}"
    if _is_valid_sys_provider_id(sys_provider_id):
        return f"phpkc-prac-pid-{sys_provider_id}"
    return _hashed_id("prac", office_id, provider_key)


def _build_practitioner(prac_id: str, valid_npi: str | None, state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    if valid_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": valid_npi})
    for sys_pid in sorted(state_by_field["sys_provider_ids"]):
        identifiers.append({"system": _PROVIDER_ID_SYSTEM, "value": sys_pid})
    person_by_field: dict[str, Any] = {
        "resourceType": "Practitioner",
        "id": prac_id,
        "active": True,
        "name": [state_by_field["name"]],
    }
    if identifiers:
        person_by_field["identifier"] = identifiers
    if gender_val := state_by_field.get("gender"):
        person_by_field["gender"] = gender_val
    qualifications = [{"code": {"text": degree}} for degree in sorted(state_by_field["degrees"])]
    if qualifications:
        person_by_field["qualification"] = qualifications
    return person_by_field


def _build_practitioner_role(
    role_id: str,
    prac_id: str,
    org_id: str,
    loc_id: str,
    role_by_field: dict[str, Any],
) -> dict[str, Any]:
    resource_by_field: dict[str, Any] = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "practitioner": {"reference": f"Practitioner/{prac_id}"},
        "organization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": [
            {
                "url": _PLAN_NET + "network-reference",
                "valueReference": {"reference": f"Organization/{net_id}"},
            }
            for net_id in sorted(role_by_field["network_ids"])
        ],
    }
    specialties = _specialty_concepts(role_by_field["specialties"], role_by_field["extracted_nucc_codes"])
    if specialties:
        resource_by_field["specialty"] = specialties
    if role_by_field["phones"]:
        resource_by_field["telecom"] = [
            {"system": "phone", "value": phone_num} for phone_num in sorted(role_by_field["phones"])
        ]
    return resource_by_field


def _collect_office_resources(
    offices_by_id: dict[str, dict[str, Any]],
) -> tuple[
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
    dict[str, tuple[str, str]],
]:
    locations_by_id: dict[str, dict[str, Any]] = {}
    organizations_by_id: dict[str, dict[str, Any]] = {
        PAYER_ORG_ID: build_payer_organization(),
        **{spec.network_org_id: build_network_organization(spec) for spec in NETWORK_SPECS},
    }
    org_states_by_id: dict[str, dict[str, Any]] = {}
    affiliations_by_id: dict[str, dict[str, Any]] = {}
    refs_by_office: dict[str, tuple[str, str]] = {}

    for office_id in sorted(offices_by_id):
        office_by_field = offices_by_id[office_id]
        location_by_field = _build_location(office_by_field)
        loc_id = location_by_field["id"]
        org_id = _clinic_org_id(office_by_field, loc_id)
        _merge_clinic_org(org_states_by_id, org_id, office_by_field, location_by_field)
        affiliation = _build_affiliation(org_id, loc_id, office_by_field)
        locations_by_id[loc_id] = location_by_field
        affiliations_by_id[affiliation["id"]] = affiliation
        refs_by_office[office_id] = (loc_id, org_id)

    for org_id, state_by_field in org_states_by_id.items():
        organizations_by_id[org_id] = _build_clinic_org(org_id, state_by_field)

    return locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office


def _is_compatible_pid_group(members: list[tuple[str | None, Any, str]]) -> bool:
    return all(
        is_clinician_identity_compatible(left_name, left_sex, right_name, right_sex)
        for (_left_npi, left_name, left_sex), (_right_npi, right_name, right_sex) in combinations(members, 2)
    )


def _reconcile_publisher_id_npis(
    roster: PhpkcRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
) -> tuple[dict[str, str], set[str]]:
    groups_by_pid: dict[str, list[tuple[str | None, Any, str]]] = {}
    for office_id, provider_key, _state_code, clinician_by_field in roster.clinician_entries:
        sys_pid = clinician_by_field.get("SysProviderId") or ""
        if not _is_valid_sys_provider_id(sys_pid):
            continue
        resolved = npi_by_pair.get((office_id, provider_key))
        valid_npi = resolved if is_valid_npi(resolved) else None
        groups_by_pid.setdefault(sys_pid, []).append(
            (
                valid_npi,
                prepare_phpkc_clinician_name(clinician_by_field),
                str(clinician_by_field.get("ProviderSex") or "").strip().upper(),
            )
        )

    reconciled_npi_by_pid: dict[str, str] = {}
    conflicting_pids: set[str] = set()
    for sys_pid, members in groups_by_pid.items():
        if len(members) < 2:
            continue
        resolved_npis = {npi for npi, _name, _sex in members if npi}
        if len(resolved_npis) > 1 or not _is_compatible_pid_group(members):
            conflicting_pids.add(sys_pid)
        elif len(resolved_npis) == 1:
            reconciled_npi_by_pid[sys_pid] = next(iter(resolved_npis))
    return reconciled_npi_by_pid, conflicting_pids


def _collect_clinician_resources(
    roster: PhpkcRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    refs_by_office: dict[str, tuple[str, str]],
    stats_by_name: Counter[str],
) -> tuple[dict[tuple[str, str | None], dict[str, Any]], dict[tuple[str, str, str], dict[str, Any]]]:
    prac_by_key: dict[tuple[str, str | None], dict[str, Any]] = {}
    role_by_triple: dict[tuple[str, str, str], dict[str, Any]] = {}
    reconciled_npi_by_pid, conflicting_pids = _reconcile_publisher_id_npis(roster, npi_by_pair)

    for office_id, provider_key, _state_code, clinician_by_field in roster.clinician_entries:
        loc_id, org_id = refs_by_office[office_id]
        office_by_field = roster.offices_by_id[office_id]
        resolved = npi_by_pair.get((office_id, provider_key))
        sys_pid = clinician_by_field.get("SysProviderId") or ""
        valid_npi = resolved if is_valid_npi(resolved) else reconciled_npi_by_pid.get(sys_pid)
        stats_by_name["clinician_offices_with_npi" if valid_npi else "clinician_offices_without_npi"] += 1

        effective_pid = "" if sys_pid in conflicting_pids else sys_pid
        prac_id = _practitioner_id(office_id, provider_key, effective_pid, valid_npi)
        prac_key = (prac_id, valid_npi)
        if prac_key not in prac_by_key:
            prac_by_key[prac_key] = {
                "name": _parsed_human_name(clinician_by_field),
                "sys_provider_ids": set(),
                "degrees": set(),
                "gender": _GENDER_BY_CODE.get(clinician_by_field.get("ProviderSex") or "", ""),
            }
        if effective_pid:
            prac_by_key[prac_key]["sys_provider_ids"].add(effective_pid)
        prac_by_key[prac_key]["degrees"].update(clinician_by_field["Degrees"])
        if not prac_by_key[prac_key]["gender"]:
            prac_by_key[prac_key]["gender"] = _GENDER_BY_CODE.get(clinician_by_field.get("ProviderSex") or "", "")

        role_key = (prac_id, org_id, loc_id)
        if role_key not in role_by_triple:
            role_by_triple[role_key] = {
                "network_ids": set(),
                "specialties": set(),
                "extracted_nucc_codes": set(),
                "phones": set(),
            }
        role_state = role_by_triple[role_key]
        role_state["network_ids"].update(clinician_by_field["NetworkIds"])
        role_state["specialties"].update(clinician_by_field["Specialties"])
        role_state["extracted_nucc_codes"].update(clinician_by_field["ExtractedNuccCodes"])
        phone_val = clinician_by_field.get("Phone") or office_by_field.get("ContactPhone") or ""
        if phone_val:
            role_state["phones"].add(phone_val)

    return prac_by_key, role_by_triple


def iter_normalized_resources(
    roster: PhpkcRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    stats_by_name: Counter[str] | None = None,
):
    """Yield Plan-Net M5 FHIR resources strictly sorted by (resourceType, id)."""
    counts = stats_by_name if stats_by_name is not None else Counter()
    locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office = _collect_office_resources(
        roster.offices_by_id
    )
    prac_by_key, role_by_triple = _collect_clinician_resources(roster, npi_by_pair, refs_by_office, counts)

    for loc_id in sorted(locations_by_id):
        yield locations_by_id.pop(loc_id)
    for org_id in sorted(organizations_by_id):
        yield organizations_by_id.pop(org_id)
    for aff_id in sorted(affiliations_by_id):
        yield affiliations_by_id.pop(aff_id)
    for (prac_id, valid_npi), prac_state in sorted(prac_by_key.items(), key=lambda entry: entry[0][0]):
        yield _build_practitioner(prac_id, valid_npi, prac_state)
    ordered_roles = sorted(
        (_hashed_id("role", prac_id, org_id, loc_id), prac_id, org_id, loc_id)
        for prac_id, org_id, loc_id in role_by_triple
    )
    for role_id, prac_id, org_id, loc_id in ordered_roles:
        yield _build_practitioner_role(role_id, prac_id, org_id, loc_id, role_by_triple.pop((prac_id, org_id, loc_id)))


def _open_single_family_writer(
    normalized_dir: Path,
    family: str,
    temp_paths_by_family: dict[str, Path],
) -> gzip.GzipFile:
    fd, temp_name = tempfile.mkstemp(prefix=f".{family}-", dir=normalized_dir)
    temp_paths_by_family[family] = Path(temp_name)
    raw_file = None
    try:
        os.fchmod(fd, 0o640)
        raw_file = os.fdopen(fd, "wb")
        fd = -1
        return gzip.GzipFile(filename="", mode="wb", fileobj=raw_file, mtime=0)
    except Exception:
        if raw_file is not None:
            raw_file.close()
        elif fd >= 0:
            os.close(fd)
        raise


def _open_family_writers(normalized_dir: Path) -> tuple[dict[str, Path], dict[str, gzip.GzipFile]]:
    temp_paths_by_family: dict[str, Path] = {}
    handles_by_family: dict[str, gzip.GzipFile] = {}
    try:
        for family in RESOURCE_TYPES:
            handles_by_family[family] = _open_single_family_writer(normalized_dir, family, temp_paths_by_family)
    except Exception:
        _close_remaining_writers(handles_by_family, temp_paths_by_family, suppress_errors=True)
        raise
    return temp_paths_by_family, handles_by_family


def _close_single_writer(gz_handle: gzip.GzipFile) -> OSError | None:
    underlying = gz_handle.fileobj
    first_error: OSError | None = None
    try:
        gz_handle.close()
    except OSError as error:
        first_error = error
    finally:
        if underlying is not None and not underlying.closed:
            try:
                underlying.close()
            except OSError as error:
                if first_error is None:
                    first_error = error
    return first_error


def _close_remaining_writers(
    handles_by_family: dict[str, gzip.GzipFile],
    temp_paths_by_family: dict[str, Path],
    *,
    suppress_errors: bool = False,
) -> None:
    first_error: OSError | None = None
    for gz_handle in handles_by_family.values():
        close_error = _close_single_writer(gz_handle)
        if first_error is None and close_error is not None:
            first_error = close_error
    for leftover_path in temp_paths_by_family.values():
        try:
            leftover_path.unlink(missing_ok=True)
        except OSError as error:
            if first_error is None:
                first_error = error
    if first_error is not None and not suppress_errors:
        raise first_error


def _commit_family_writers(
    normalized_dir: Path,
    handles_by_family: dict[str, gzip.GzipFile],
    temp_paths_by_family: dict[str, Path],
    counts_by_family: dict[str, int],
    digests_by_family: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    outputs_by_family: dict[str, dict[str, Any]] = {}
    for family in RESOURCE_TYPES:
        gz_handle = handles_by_family.pop(family)
        underlying = gz_handle.fileobj
        try:
            gz_handle.close()
            if underlying is not None:
                underlying.flush()
                os.fsync(underlying.fileno())
        finally:
            if underlying is not None and not underlying.closed:
                underlying.close()
        final_name = f"{family}.ndjson.gz"
        final_path = normalized_dir / final_name
        os.replace(temp_paths_by_family[family], final_path)
        temp_paths_by_family.pop(family)
        outputs_by_family[family] = {
            "filename": final_name,
            "count": counts_by_family[family],
            "sha256": digests_by_family[family].hexdigest(),
            "compressed_bytes": final_path.stat().st_size,
        }
    return outputs_by_family


def write_normalized_families(
    normalized_dir: Path,
    roster: PhpkcRosterIndex,
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]],
) -> PhpkcNormalizationSummary:
    """Write sorted gzipped NDJSON per Plan-Net M5 family with SHA-256 digests."""
    _directory(normalized_dir)
    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items() if npi}
    tier_counts = Counter(tier for _npi, tier in resolutions_by_pair.values())
    stats_by_name: Counter[str] = Counter()
    digests_by_family = {family: hashlib.sha256() for family in RESOURCE_TYPES}
    counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
    temp_paths_by_family, handles_by_family = _open_family_writers(normalized_dir)
    has_active_error = False
    try:
        for resource_map in iter_normalized_resources(roster, npi_by_pair, stats_by_name):
            family = resource_map["resourceType"]
            line_bytes = (canonical_json(resource_map) + "\n").encode("utf-8")
            handles_by_family[family].write(line_bytes)
            digests_by_family[family].update(line_bytes)
            counts_by_family[family] += 1
        outputs_by_family = _commit_family_writers(
            normalized_dir, handles_by_family, temp_paths_by_family, counts_by_family, digests_by_family
        )
    except BaseException:
        has_active_error = True
        raise
    finally:
        _close_remaining_writers(handles_by_family, temp_paths_by_family, suppress_errors=has_active_error)

    return PhpkcNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        total_offices=len(roster.offices_by_id),
        facility_only_offices=roster.facility_only_offices,
        clinician_office_pairs=roster.clinician_office_pairs,
        clinician_offices_with_npi=stats_by_name["clinician_offices_with_npi"],
        clinician_offices_without_npi=stats_by_name["clinician_offices_without_npi"],
        npi_resolution_by_tier=dict(sorted(tier_counts.items())),
    )

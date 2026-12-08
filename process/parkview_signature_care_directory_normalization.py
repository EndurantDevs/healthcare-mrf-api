# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize parsed Parkview Signature Care rosters and resolved NPIs into Plan-Net M5 FHIR."""

from __future__ import annotations

import gzip
import hashlib
import os
import tempfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.cofinity_directory_normalization import _NUCC_BY_SPECIALTY, parse_clinician_name
from process.parkview_signature_care_directory_contract import (
    EPO_NETWORK_ORG_ID,
    NETWORK_SPECS,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
    PPO_NETWORK_ORG_ID,
    RESOURCE_TYPES,
    ParkviewClinicianLocation,
    ParkviewFacilityEntry,
    ParkviewNetworkSpec,
    ParkviewParsedDirectory,
    require,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_CODE_SYSTEM = "urn:parkview-signature-care:network-code"
_OFFICE_SYSTEM = "urn:parkview-signature-care:office"
_PROVIDER_SYSTEM = "urn:parkview-signature-care:provider"
_SPECIALTY_SYSTEM = "urn:parkview-signature-care:specialty"

_BOTH_NETWORK_IDS = (EPO_NETWORK_ORG_ID, PPO_NETWORK_ORG_ID)
_PPO_ONLY_NETWORK_IDS = (PPO_NETWORK_ORG_ID,)

_EXTRA_NUCC_BY_SPECIALTY = {
    "ALLERGY AND IMMUNOLOGY": ("207K00000X", "Allergy & Immunology"),
    "AMBULATORY SURGERY CENTER": ("261QA1903X", "Ambulatory Surgical"),
    "AUDIOLOGY": ("231H00000X", "Audiologist"),
    "CHIROPRACTICS": ("111N00000X", "Chiropractor"),
    "CRITICAL CARE MEDICINE": ("207RC0200X", "Critical Care Medicine"),
    "DENTISTRY": ("122300000X", "Dentist"),
    "DIALYSIS SERVICES": ("261QE0700X", "End-Stage Renal Disease (ESRD) Treatment"),
    "DURABLE MEDICAL EQUIPMENT": ("332B00000X", "Durable Medical Equipment & Medical Supplies"),
    "ENDOCRINOLOGY": ("207RE0101X", "Endocrinology, Diabetes & Metabolism"),
    "GERIATRICS": ("207QG0300X", "Geriatric Medicine"),
    "HOSPITAL": ("282N00000X", "General Acute Care Hospital"),
    "HOSPITALIST": ("208M00000X", "Hospitalist"),
    "INFECTIOUS DISEASE": ("207RI0200X", "Infectious Disease"),
    "MENTAL HEALTH COUNSELOR": ("101YM0800X", "Mental Health"),
    "NURSE ANESTHETIST": ("367500000X", "Nurse Anesthetist, Certified Registered"),
    "NURSE PRACTITIONER": ("363L00000X", "Nurse Practitioner"),
    "OCCUPATIONAL THERAPY": ("225X00000X", "Occupational Therapist"),
    "ONCOLOGY/HEMATOLOGY": ("207RH0003X", "Hematology & Oncology"),
    "PHYSICIAN ASSISTANT": ("363A00000X", "Physician Assistant"),
    "PLASTIC SURGERY": ("208200000X", "Plastic Surgery"),
    "SOCIAL WORK": ("1041C0700X", "Clinical Social Worker"),
    "SPEECH THERAPY": ("235Z00000X", "Speech-Language Pathologist"),
    "URGENT CARE CENTER": ("261QU0200X", "Urgent Care Clinic/Center"),
}


@dataclass(frozen=True)
class ParkviewRosterIndex:
    """Deduplicated facilities, practice offices, and clinician bindings ready for NPI resolution."""

    offices_by_id: dict[str, dict[str, Any]]
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...]
    facility_office_count: int
    epo_facility_office_count: int
    practice_office_count: int
    clinician_office_pairs: int
    specialty_by_code: dict[str, str]


@dataclass(frozen=True)
class ParkviewNormalizationSummary:
    """Verified per-family NDJSON metadata and normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    total_offices: int
    facility_office_count: int
    epo_facility_office_count: int
    practice_office_count: int
    clinician_office_pairs: int
    clinician_offices_with_npi: int
    clinician_offices_without_npi: int
    npi_resolution_by_tier: dict[str, int]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json(list(keys)).encode("utf-8")).hexdigest()[:32]
    return f"parkview-signature-care-{kind}-{digest}"


def _office_identity_key(
    kind: str,
    office_name: str,
    street_address: str,
    city: str,
    state: str,
    postal_code: str,
) -> str:
    zip5 = postal_code[:5] if len(postal_code) >= 5 else postal_code
    key_parts = [
        kind,
        office_name.lower(),
        street_address.lower(),
        city.lower(),
        state.upper(),
        zip5,
    ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:32]


def _clinician_identity_key(family: str, given_tokens: list[str], suffixes: list[str]) -> str:
    key_parts = [
        family.lower(),
        " ".join(given_tokens).lower(),
        " ".join(suffixes).lower(),
    ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:24]


def _register_facility_office(
    offices_by_id: dict[str, dict[str, Any]],
    entry: ParkviewFacilityEntry,
) -> str:
    office_id = _office_identity_key(
        "fac",
        entry.name,
        entry.street_address,
        entry.city,
        entry.state,
        entry.postal_code,
    )
    existing_by_field = offices_by_id.get(office_id)
    if existing_by_field is None:
        offices_by_id[office_id] = {
            "OfficeId": office_id,
            "OrgTypeCode": "fac",
            "OfficeName": entry.name,
            "Address1": entry.street_address,
            "Address2": "",
            "City": entry.city,
            "State": entry.state,
            "Zip": entry.postal_code,
            "County": "",
            "ContactPhone": entry.phone,
            "IsEpoFacility": entry.is_epo_facility,
            "Categories": {entry.category} if entry.category else set(),
            "SpecialtyCodes": set(),
        }
        return office_id
    if not existing_by_field["ContactPhone"] and entry.phone:
        existing_by_field["ContactPhone"] = entry.phone
    if entry.is_epo_facility:
        existing_by_field["IsEpoFacility"] = True
    if entry.category:
        existing_by_field["Categories"].add(entry.category)
    return office_id


def _register_practice_office(
    offices_by_id: dict[str, dict[str, Any]],
    entry: ParkviewClinicianLocation,
) -> str:
    office_name = entry.practice_name or entry.street_address or "Parkview Signature Care Practice"
    office_id = _office_identity_key(
        "prvgrp",
        office_name,
        entry.street_address,
        entry.city,
        entry.state,
        entry.postal_code,
    )
    existing_by_field = offices_by_id.get(office_id)
    if existing_by_field is None:
        offices_by_id[office_id] = {
            "OfficeId": office_id,
            "OrgTypeCode": "prvgrp",
            "OfficeName": office_name,
            "Address1": entry.street_address,
            "Address2": "",
            "City": entry.city,
            "State": entry.state,
            "Zip": entry.postal_code,
            "County": entry.county,
            "ContactPhone": entry.phone,
            "IsEpoFacility": True,
            "Categories": set(),
            "SpecialtyCodes": set(entry.specialty_codes),
        }
        return office_id
    if not existing_by_field["ContactPhone"] and entry.phone:
        existing_by_field["ContactPhone"] = entry.phone
    if not existing_by_field["County"] and entry.county:
        existing_by_field["County"] = entry.county
    existing_by_field["SpecialtyCodes"].update(entry.specialty_codes)
    return office_id


def _clinician_entry_map(
    entry: ParkviewClinicianLocation,
    provider_id: str,
    family: str,
    given_tokens: list[str],
    suffixes: list[str],
    credentials: list[str],
) -> dict[str, Any]:
    return {
        "ProviderId": provider_id,
        "ProviderFirstName": " ".join(given_tokens),
        "ProviderLastName": family,
        "ProviderSex": "",
        "FamilyName": family,
        "GivenTokens": tuple(given_tokens),
        "Suffixes": tuple(suffixes),
        "Credentials": tuple(credentials),
        "SpecialtyCodes": set(entry.specialty_codes),
        "HasAcceptingRow": not entry.is_not_accepting_new_patients,
        "HasNotAcceptingRow": entry.is_not_accepting_new_patients,
        "HasPrimaryLocation": entry.is_primary_location,
        "ContactPhone": entry.phone,
    }


def _merge_clinician_entry(existing_by_field: dict[str, Any], entry: ParkviewClinicianLocation) -> None:
    existing_by_field["SpecialtyCodes"].update(entry.specialty_codes)
    if entry.is_not_accepting_new_patients:
        existing_by_field["HasNotAcceptingRow"] = True
    else:
        existing_by_field["HasAcceptingRow"] = True
    if entry.is_primary_location:
        existing_by_field["HasPrimaryLocation"] = True
    if not existing_by_field["ContactPhone"] and entry.phone:
        existing_by_field["ContactPhone"] = entry.phone


def extract_roster_index(parsed_directory: ParkviewParsedDirectory) -> ParkviewRosterIndex:
    """Deduplicate facilities, clinician practice offices, and provider-office pairs."""
    offices_by_id: dict[str, dict[str, Any]] = {}
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}

    for hospital in parsed_directory.hospitals:
        _register_facility_office(offices_by_id, hospital)
    for facility in parsed_directory.specialty_facilities:
        _register_facility_office(offices_by_id, facility)
    for unnamed in parsed_directory.unnamed_practice_locations:
        _register_practice_office(offices_by_id, unnamed)

    for clinician_loc in parsed_directory.clinician_locations:
        office_id = _register_practice_office(offices_by_id, clinician_loc)
        family, given_tokens, suffixes, credentials = parse_clinician_name(clinician_loc.clinician_name)
        if not family:
            continue
        provider_id = _clinician_identity_key(family, given_tokens, suffixes)
        pair = (office_id, provider_id)
        if pair not in clinician_by_pair:
            clinician_by_pair[pair] = (
                clinician_loc.state,
                _clinician_entry_map(clinician_loc, provider_id, family, given_tokens, suffixes, credentials),
            )
        else:
            _merge_clinician_entry(clinician_by_pair[pair][1], clinician_loc)

    ordered_clinicians = tuple(
        (office_id, provider_id, state_code, clinician_map)
        for (office_id, provider_id), (state_code, clinician_map) in sorted(clinician_by_pair.items())
    )
    facility_offices = [office for office in offices_by_id.values() if office["OrgTypeCode"] == "fac"]
    return ParkviewRosterIndex(
        offices_by_id=offices_by_id,
        clinician_entries=ordered_clinicians,
        facility_office_count=len(facility_offices),
        epo_facility_office_count=sum(1 for office in facility_offices if office["IsEpoFacility"]),
        practice_office_count=len(offices_by_id) - len(facility_offices),
        clinician_office_pairs=len(ordered_clinicians),
        specialty_by_code=dict(parsed_directory.specialty_by_code),
    )


def build_npi_resolution_inputs(
    roster: ParkviewRosterIndex,
) -> tuple[
    dict[str, dict[str, Any]],
    tuple[tuple[str, str, str, dict[str, Any]], ...],
    dict[str, str],
]:
    """Build phone-scoped office views so ZIP-tier NPI resolution uses each clinician's own phone."""
    resolver_offices_by_id: dict[str, dict[str, Any]] = {}
    resolver_entries: list[tuple[str, str, str, dict[str, Any]]] = []
    canonical_office_by_resolver_id: dict[str, str] = {}
    resolver_id_by_office_phone: dict[tuple[str, str], str] = {}

    for office_id, provider_id, state_code, clinician_map in roster.clinician_entries:
        office_by_field = roster.offices_by_id[office_id]
        clinician_phone = str(clinician_map.get("ContactPhone") or "")
        scope_key = (office_id, clinician_phone)
        resolver_office_id = resolver_id_by_office_phone.get(scope_key)
        if resolver_office_id is None:
            if clinician_phone == str(office_by_field.get("ContactPhone") or ""):
                resolver_office_id = office_id
            else:
                phone_digest = hashlib.sha256(clinician_phone.encode("utf-8")).hexdigest()[:12]
                resolver_office_id = f"{office_id}:{phone_digest}"
            resolver_id_by_office_phone[scope_key] = resolver_office_id
            canonical_office_by_resolver_id[resolver_office_id] = office_id
            resolver_offices_by_id[resolver_office_id] = {
                **office_by_field,
                "OfficeId": resolver_office_id,
                "ContactPhone": clinician_phone,
            }
        resolver_entries.append((resolver_office_id, provider_id, state_code, clinician_map))

    return resolver_offices_by_id, tuple(resolver_entries), canonical_office_by_resolver_id


def build_payer_organization() -> dict[str, Any]:
    """Emit the managing Parkview Signature Care payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": PAYER_ORG_NAME,
    }


def build_network_organization(network_spec: ParkviewNetworkSpec) -> dict[str, Any]:
    """Emit one canonical Plan-Net Network Organization under the Parkview payer."""
    return {
        "resourceType": "Organization",
        "id": network_spec.network_org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_CODE_SYSTEM, "value": network_spec.code_identifier}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "name": network_spec.display_name,
        "alias": list(network_spec.aliases),
    }


def _lookup_nucc(label: str) -> tuple[str, str] | None:
    upper_label = label.strip().upper()
    return _NUCC_BY_SPECIALTY.get(upper_label) or _EXTRA_NUCC_BY_SPECIALTY.get(upper_label)


def _specialty_codings(
    specialty_codes: set[str],
    categories: set[str],
    specialty_by_code: dict[str, str],
) -> list[dict[str, Any]]:
    concepts: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for code in sorted(specialty_codes):
        description = specialty_by_code.get(code, code)
        if code in seen_keys:
            continue
        seen_keys.add(code)
        codings: list[dict[str, str]] = []
        nucc = _lookup_nucc(description)
        if nucc is not None:
            codings.append({"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]})
        codings.append({"system": _SPECIALTY_SYSTEM, "code": code, "display": description})
        concepts.append({"coding": codings, "text": nucc[1] if nucc is not None else description})
    for category in sorted(categories):
        if not category or category in seen_keys:
            continue
        seen_keys.add(category)
        codings = []
        nucc = _lookup_nucc(category)
        if nucc is not None:
            codings.append({"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]})
        codings.append({"system": _SPECIALTY_SYSTEM, "code": category, "display": category})
        concepts.append({"coding": codings, "text": nucc[1] if nucc is not None else category})
    return concepts


def _office_address(office_by_field: dict[str, Any]) -> dict[str, Any]:
    address_by_field: dict[str, Any] = {
        "line": [office_by_field["Address1"]],
        "city": office_by_field["City"],
        "state": office_by_field["State"],
        "country": "US",
    }
    if postal_code := office_by_field.get("Zip"):
        address_by_field["postalCode"] = postal_code
    if county := office_by_field.get("County"):
        address_by_field["district"] = county
    return address_by_field


def _build_location(office_by_field: dict[str, Any], org_id: str) -> dict[str, Any]:
    office_id = office_by_field["OfficeId"]
    location_by_field: dict[str, Any] = {
        "resourceType": "Location",
        "id": _hashed_id("loc", office_id),
        "status": "active",
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "name": office_by_field["OfficeName"],
        "address": _office_address(office_by_field),
        "managingOrganization": {"reference": f"Organization/{org_id}"},
    }
    if phone := office_by_field.get("ContactPhone"):
        location_by_field["telecom"] = [{"system": "phone", "value": phone}]
    return location_by_field


def _build_office_org_and_affiliation(
    office_by_field: dict[str, Any],
    location_id: str,
    specialty_by_code: dict[str, str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    office_id = office_by_field["OfficeId"]
    org_id = _hashed_id("org", office_id)
    org_by_field: dict[str, Any] = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": office_by_field["OrgTypeCode"]}]}],
        "name": office_by_field["OfficeName"],
        "address": [_office_address(office_by_field)],
    }
    if phone := office_by_field.get("ContactPhone"):
        org_by_field["telecom"] = [{"system": "phone", "value": phone}]

    network_ids = _BOTH_NETWORK_IDS if office_by_field["IsEpoFacility"] else _PPO_ONLY_NETWORK_IDS
    affiliation_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, location_id),
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "organization": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "participatingOrganization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{location_id}"}],
        "network": [{"reference": f"Organization/{net_id}"} for net_id in network_ids],
    }
    specialties = _specialty_codings(
        office_by_field["SpecialtyCodes"],
        office_by_field["Categories"],
        specialty_by_code,
    )
    if specialties:
        affiliation_by_field["specialty"] = specialties
    return org_by_field, affiliation_by_field


def _practitioner_id(provider_id: str, valid_npi: str | None) -> str:
    if valid_npi:
        return f"parkview-signature-care-npi-{valid_npi}"
    return f"parkview-signature-care-prac-{provider_id}"


def _build_practitioner(prac_id: str, valid_npi: str | None, state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    if valid_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": valid_npi})
    for pid in sorted(state_by_field["provider_ids"]):
        identifiers.append({"system": _PROVIDER_SYSTEM, "value": pid})
    name_by_field: dict[str, Any] = {"family": state_by_field["family"]}
    if state_by_field["given"]:
        name_by_field["given"] = list(state_by_field["given"])
    if state_by_field["suffixes"]:
        name_by_field["suffix"] = sorted(state_by_field["suffixes"])
    resource_by_field: dict[str, Any] = {
        "resourceType": "Practitioner",
        "id": prac_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "identifier": identifiers,
        "name": [name_by_field],
    }
    qualifications = [{"code": {"text": cred}} for cred in sorted(state_by_field["credentials"])]
    if qualifications:
        resource_by_field["qualification"] = qualifications
    return resource_by_field


def _build_practitioner_role(
    role_id: str,
    prac_id: str,
    loc_id: str,
    role_by_field: dict[str, Any],
    specialty_by_code: dict[str, str],
) -> dict[str, Any]:
    extensions: list[dict[str, Any]] = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": f"Organization/{net_id}"}}
        for net_id in _BOTH_NETWORK_IDS
    ]
    is_not_accepting = role_by_field["has_not_accepting"] and not role_by_field["has_accepting"]
    accept_code = "nopt" if is_not_accepting else "newpt"
    for net_id in _BOTH_NETWORK_IDS:
        extensions.append(
            {
                "url": _PLAN_NET + "newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {"coding": [{"system": _ACCEPTING_CS, "code": accept_code}]},
                    },
                    {"url": "fromNetwork", "valueReference": {"reference": f"Organization/{net_id}"}},
                ],
            }
        )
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
    specialties = _specialty_codings(role_by_field["specialty_codes"], set(), specialty_by_code)
    if specialties:
        resource_by_field["specialty"] = specialties
    if phone := role_by_field.get("phone"):
        resource_by_field["telecom"] = [{"system": "phone", "value": phone}]
    return resource_by_field


def _collect_office_resources(
    offices_by_id: dict[str, dict[str, Any]],
    specialty_by_code: dict[str, str],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, tuple[str, str]]]:
    locations_by_id: dict[str, dict[str, Any]] = {}
    organizations_by_id: dict[str, dict[str, Any]] = {PAYER_ORG_ID: build_payer_organization()}
    for network_spec in NETWORK_SPECS:
        organizations_by_id[network_spec.network_org_id] = build_network_organization(network_spec)
    affiliations_by_id: dict[str, dict[str, Any]] = {}
    refs_by_office: dict[str, tuple[str, str]] = {}

    for office_id in sorted(offices_by_id):
        office_by_field = offices_by_id[office_id]
        org_id = _hashed_id("org", office_id)
        location_by_field = _build_location(office_by_field, org_id)
        office_org, affiliation = _build_office_org_and_affiliation(
            office_by_field, location_by_field["id"], specialty_by_code
        )
        locations_by_id[location_by_field["id"]] = location_by_field
        organizations_by_id[office_org["id"]] = office_org
        affiliations_by_id[affiliation["id"]] = affiliation
        refs_by_office[office_id] = (location_by_field["id"], office_org["id"])

    return locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office


def _collect_clinician_resources(
    roster: ParkviewRosterIndex,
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
        if valid_npi:
            stats_by_name["clinician_offices_with_npi"] += 1
        else:
            stats_by_name["clinician_offices_without_npi"] += 1

        prac_id = _practitioner_id(provider_id, valid_npi)
        prac_key = (prac_id, valid_npi)
        if prac_key not in prac_by_key:
            prac_by_key[prac_key] = {
                "family": clinician_by_field["FamilyName"],
                "given": list(clinician_by_field["GivenTokens"]),
                "suffixes": set(clinician_by_field["Suffixes"]),
                "credentials": set(clinician_by_field["Credentials"]),
                "provider_ids": set(),
            }
        else:
            if len(clinician_by_field["GivenTokens"]) > len(prac_by_key[prac_key]["given"]):
                prac_by_key[prac_key]["given"] = list(clinician_by_field["GivenTokens"])
            prac_by_key[prac_key]["suffixes"].update(clinician_by_field["Suffixes"])
            prac_by_key[prac_key]["credentials"].update(clinician_by_field["Credentials"])
        prac_by_key[prac_key]["provider_ids"].add(provider_id)

        role_key = (prac_id, loc_id)
        if role_key not in role_by_pair:
            role_by_pair[role_key] = {
                "org_id": org_id,
                "specialty_codes": set(),
                "has_accepting": False,
                "has_not_accepting": False,
                "phone": clinician_by_field.get("ContactPhone") or office_by_field.get("ContactPhone") or "",
            }
        role_by_pair[role_key]["specialty_codes"].update(clinician_by_field["SpecialtyCodes"])
        if clinician_by_field["HasAcceptingRow"]:
            role_by_pair[role_key]["has_accepting"] = True
        if clinician_by_field["HasNotAcceptingRow"]:
            role_by_pair[role_key]["has_not_accepting"] = True

    return prac_by_key, role_by_pair


def iter_normalized_resources(
    roster: ParkviewRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    stats_by_name: Counter[str] | None = None,
):
    """Yield Plan-Net M5 FHIR resources strictly sorted by (resourceType, id)."""
    counts = stats_by_name if stats_by_name is not None else Counter()
    locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office = _collect_office_resources(
        roster.offices_by_id, roster.specialty_by_code
    )
    prac_by_key, role_by_pair = _collect_clinician_resources(roster, npi_by_pair, refs_by_office, counts)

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
        yield _build_practitioner_role(
            role_id, prac_id, loc_id, role_by_pair.pop((prac_id, loc_id)), roster.specialty_by_code
        )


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
            fd = -1
            handles_by_family[family] = gzip.GzipFile(filename="", mode="wb", fileobj=raw_file, mtime=0)
        except Exception:
            if raw_file is not None and not raw_file.closed:
                raw_file.close()
            elif fd >= 0:
                os.close(fd)
            raise


def _close_remaining_writers(
    handles_by_family: dict[str, gzip.GzipFile], temp_paths_by_family: dict[str, Path]
) -> None:
    for gz_handle in list(handles_by_family.values()):
        underlying = gz_handle.fileobj
        try:
            gz_handle.close()
        finally:
            if underlying is not None and not underlying.closed:
                underlying.close()
    for leftover_path in list(temp_paths_by_family.values()):
        leftover_path.unlink(missing_ok=True)


def _fsync_directory(dir_path: Path) -> None:
    dir_fd = os.open(dir_path, os.O_RDONLY)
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
        del temp_paths_by_family[family]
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
    roster: ParkviewRosterIndex,
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]],
) -> ParkviewNormalizationSummary:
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

    require(
        all(counts_by_family[family] > 0 for family in RESOURCE_TYPES),
        "parkview_signature_care_directory_normalization_incomplete",
    )
    return ParkviewNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        total_offices=len(roster.offices_by_id),
        facility_office_count=roster.facility_office_count,
        epo_facility_office_count=roster.epo_facility_office_count,
        practice_office_count=roster.practice_office_count,
        clinician_office_pairs=roster.clinician_office_pairs,
        clinician_offices_with_npi=stats_by_name["clinician_offices_with_npi"],
        clinician_offices_without_npi=stats_by_name["clinician_offices_without_npi"],
        npi_resolution_by_tier=dict(sorted(tier_counts.items())),
    )

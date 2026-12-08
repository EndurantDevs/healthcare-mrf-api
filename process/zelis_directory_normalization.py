# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize deduplicated Zelis multi-network rows and resolved NPIs into Plan-Net M5 FHIR."""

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

from process.clinician_name_matching import parse_clinician_display_name
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory
from process.zelis_directory_contract import (
    NETWORK_SPECS,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
    RESOURCE_TYPES,
    ZelisNetworkSpec,
    format_phone,
    network_spec_for_slug,
    normalize_postal_code,
    parse_coordinate,
)

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_HL7 = "http://terminology.hl7.org/CodeSystem/organization-type"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_DELIVERY_METHOD_EXT = _PLAN_NET + "delivery-method"
_DELIVERY_METHOD_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/DeliveryMethodCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_SYSTEM = "urn:zelis:network"
_OFFICE_SYSTEM = "urn:zelis:office"
_PROVIDER_SYSTEM = "urn:zelis:provider"
_LICENSE_SYSTEM = "urn:zelis:license"
_SPECIALTY_SYSTEM = "urn:zelis:specialty"

_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_CREDENTIAL_TOKENS = frozenset(
    {"MD", "DO", "DDS", "DMD", "NP", "PA", "PA-C", "PAC", "DPM", "DC", "OD", "PHD", "RN", "APRN", "CRNA", "LCSW", "PT"}
)
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_GENDER_BY_LABEL = {
    "m": "male",
    "male": "male",
    "f": "female",
    "female": "female",
    "o": "other",
    "other": "other",
    "u": "unknown",
    "unknown": "unknown",
}
_NUCC_BY_SPECIALTY = {
    "FAMILY PRACTICE": ("207Q00000X", "Family Medicine"),
    "FAMILY MEDICINE": ("207Q00000X", "Family Medicine"),
    "INTERNAL MEDICINE": ("207R00000X", "Internal Medicine"),
    "PEDIATRICS": ("208000000X", "Pediatrics"),
    "CARDIOLOGY": ("207RC0000X", "Cardiovascular Disease"),
    "CARDIOVASCULAR DISEASE": ("207RC0000X", "Cardiovascular Disease"),
    "DERMATOLOGY": ("207N00000X", "Dermatology"),
    "OBSTETRICS & GYNECOLOGY": ("207V00000X", "Obstetrics & Gynecology"),
    "OBSTETRICS AND GYNECOLOGY": ("207V00000X", "Obstetrics & Gynecology"),
    "ORTHOPEDIC SURGERY": ("207X00000X", "Orthopaedic Surgery"),
    "GENERAL SURGERY": ("208600000X", "Surgery"),
    "OPHTHALMOLOGY": ("207W00000X", "Ophthalmology"),
    "OPTOMETRY": ("152W00000X", "Optometrist"),
    "PSYCHIATRY": ("2084P0800X", "Psychiatry"),
    "NEUROLOGY": ("2084N0400X", "Neurology"),
    "ANESTHESIOLOGY": ("207L00000X", "Anesthesiology"),
    "EMERGENCY MEDICINE": ("207P00000X", "Emergency Medicine"),
    "RADIOLOGY": ("2085R0202X", "Diagnostic Radiology"),
    "GENERAL DENTISTRY": ("1223G0001X", "General Practice Dentistry"),
    "DENTIST": ("122300000X", "Dentist"),
    "ORTHODONTICS": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "ENDODONTICS": ("1223E0200X", "Endodontics"),
    "PERIODONTICS": ("1223P0300X", "Periodontics"),
    "PROSTHODONTICS": ("1223P0700X", "Prosthodontics"),
    "PEDIATRIC DENTISTRY": ("1223P0221X", "Pediatric Dentistry"),
    "ORAL SURGERY": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "ORAL AND MAXILLOFACIAL SURGERY": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "HOSPITAL": ("282N00000X", "General Acute Care Hospital"),
    "GENERAL ACUTE CARE HOSPITAL": ("282N00000X", "General Acute Care Hospital"),
    "URGENT CARE": ("261QU0200X", "Urgent Care Clinic/Center"),
    "AMBULATORY SURGICAL CENTER": ("261QA1903X", "Ambulatory Surgical Clinic/Center"),
}


@dataclass(frozen=True)
class ZelisRosterIndex:
    """Deduplicated offices and clinician-office bindings across all Zelis networks."""

    offices_by_id: dict[str, dict[str, Any]]
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...]
    raw_rows_processed: int
    clinician_rows_processed: int
    facility_hospital_rows_processed: int


@dataclass(frozen=True)
class ZelisNormalizationSummary:
    """Verified per-family NDJSON output metadata and normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    total_offices: int
    clinician_office_pairs: int
    clinician_offices_with_npi: int
    clinician_offices_without_npi: int
    npi_resolution_by_tier: dict[str, int]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json(list(keys)).encode("utf-8")).hexdigest()[:32]
    return f"zelis-{kind}-{digest}"


def _split_delimited_values(raw_text: str) -> list[str]:
    if not raw_text:
        return []
    parts = [part.strip() for part in re.split(r"[;,|]", raw_text) if part.strip()]
    return list(dict.fromkeys(parts))


def _parse_bool_flag(raw_text: str) -> bool | None:
    normalized = (raw_text or "").strip().lower()
    if normalized in {"y", "yes", "true", "1", "accepting", "new"}:
        return True
    if normalized in {"n", "no", "false", "0", "not accepting"}:
        return False
    return None


def _sanitize_email(raw_email: str) -> str:
    cleaned = (raw_email or "").strip()
    return cleaned if _EMAIL_RE.fullmatch(cleaned) else ""


def _office_name_for_entry(entry_by_field: dict[str, str], search_kind: str) -> str:
    if search_kind in {"facility", "hospital"}:
        return entry_by_field.get("providername") or entry_by_field.get("provideraddress") or "Zelis Facility"
    groups = _split_delimited_values(entry_by_field.get("providergroupaffilications", ""))
    if groups:
        return groups[0]
    return entry_by_field.get("provideraddress") or entry_by_field.get("providername") or "Zelis Practice"


def _office_identity_key(office_name: str, entry_by_field: dict[str, str], state_code: str) -> str:
    postal = normalize_postal_code(entry_by_field.get("providerzip", ""))
    key_parts = [
        office_name.lower(),
        entry_by_field.get("provideraddress", "").lower(),
        entry_by_field.get("providercity", "").lower(),
        state_code.strip().upper(),
        postal[:5],
    ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:32]


def _extract_person_name_parts(entry_by_field: dict[str, str]) -> tuple[str, str, str, list[str], list[str]]:
    first_raw = entry_by_field.get("providerfirstname", "").strip()
    last_raw = entry_by_field.get("providerlastname", "").strip()
    display_raw = entry_by_field.get("providername", "").strip()
    if not last_raw and not first_raw and display_raw:
        parsed = parse_clinician_display_name(display_raw)
        last_raw = " ".join(parsed.surname_tokens)
        first_raw = " ".join(parsed.given_tokens)
    raw_last_tokens = [tok.strip(".,") for tok in last_raw.split() if tok.strip(".,")]
    raw_first_tokens = [tok.strip(".,") for tok in first_raw.split() if tok.strip(".,")]
    suffixes: list[str] = []
    credentials: list[str] = []
    while len(raw_last_tokens) > 1 and raw_last_tokens[-1].upper() in (_SUFFIX_TOKENS | _CREDENTIAL_TOKENS):
        tok = raw_last_tokens.pop()
        if tok.upper() in _SUFFIX_TOKENS:
            suffixes.insert(0, tok)
        else:
            credentials.insert(0, tok.upper())
    family = " ".join(raw_last_tokens)
    first_name = raw_first_tokens[0] if raw_first_tokens else ""
    middle_name = " ".join(raw_first_tokens[1:]) if len(raw_first_tokens) > 1 else ""
    return family, first_name, middle_name, suffixes, credentials


def _clinician_identity_key(family: str, first_name: str, middle_name: str, gender: str, suffixes: list[str]) -> str:
    norm_suffixes = [tok.lower() for tok in suffixes]
    key_parts = [family.lower(), first_name.lower(), middle_name.lower(), gender.lower(), norm_suffixes]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:24]


def _register_office(
    offices_by_id: dict[str, dict[str, Any]],
    entry_by_field: dict[str, str],
    *,
    network_org_id: str,
    search_kind: str,
    state_fallback: str,
) -> str:
    office_name = _office_name_for_entry(entry_by_field, search_kind)
    state_code = (entry_by_field.get("providerstate") or state_fallback).strip().upper()
    office_id = _office_identity_key(office_name, entry_by_field, state_code)
    postal = normalize_postal_code(entry_by_field.get("providerzip", ""))
    phone = format_phone(entry_by_field.get("providerphone", ""))
    email = _sanitize_email(entry_by_field.get("provideremail", ""))
    lat = parse_coordinate(entry_by_field.get("providerlatitude", ""), min_val=-90.0, max_val=90.0)
    lon = parse_coordinate(entry_by_field.get("providerlongitude", ""), min_val=-180.0, max_val=180.0)

    office_by_field = offices_by_id.get(office_id)
    if office_by_field is None:
        office_by_field = {
            "OfficeId": office_id,
            "OfficeName": office_name,
            "Address1": entry_by_field.get("provideraddress", ""),
            "Address2": "",
            "City": entry_by_field.get("providercity", ""),
            "State": state_code,
            "Zip": postal,
            "County": entry_by_field.get("providercounty", ""),
            "ContactPhone": phone,
            "Email": email,
            "Latitude": lat,
            "Longitude": lon,
            "NetworkOrgIds": set(),
            "OrgSpecialties": set(),
        }
        offices_by_id[office_id] = office_by_field
    office_by_field["NetworkOrgIds"].add(network_org_id)
    if not office_by_field["ContactPhone"] and phone:
        office_by_field["ContactPhone"] = phone
    if not office_by_field["Email"] and email:
        office_by_field["Email"] = email
    if not office_by_field["County"] and entry_by_field.get("providercounty"):
        office_by_field["County"] = entry_by_field["providercounty"]
    if (
        (office_by_field["Latitude"] is None or office_by_field["Longitude"] is None)
        and lat is not None
        and lon is not None
    ):
        office_by_field["Latitude"] = lat
        office_by_field["Longitude"] = lon
    if search_kind in {"facility", "hospital"}:
        if spec_text := entry_by_field.get("providertype", ""):
            office_by_field["OrgSpecialties"].add(spec_text)
        elif search_kind == "hospital":
            office_by_field["OrgSpecialties"].add("Hospital")
    return office_id


def _new_clinician_map(
    provider_id: str,
    first_name: str,
    middle_name: str,
    family: str,
    sex_code: str,
    gender_norm: str,
) -> dict[str, Any]:
    return {
        "ProviderId": provider_id,
        "ProviderFirstName": first_name,
        "ProviderMiddleName": middle_name,
        "ProviderLastName": family,
        "ProviderSex": sex_code,
        "Gender": gender_norm,
        "Suffixes": set(),
        "Credentials": set(),
        "Certifications": set(),
        "Licenses": set(),
        "Languages": set(),
        "Specialties": set(),
        "NetworkOrgIds": set(),
        "Phones": set(),
        "Emails": set(),
        "AcceptingNewByNetwork": {},
        "Telemedicine": False,
        "HasDental": False,
        "HasMedical": False,
    }


def _apply_clinician_attributes(
    clinician_map: dict[str, Any],
    entry_by_field: dict[str, str],
    *,
    network_org_id: str,
    suffixes: list[str],
    credentials: list[str],
    is_dental: bool,
) -> None:
    clinician_map["NetworkOrgIds"].add(network_org_id)
    clinician_map["Suffixes"].update(suffixes)
    clinician_map["Credentials"].update(credentials)
    clinician_map["Certifications"].update(_split_delimited_values(entry_by_field.get("providercertifications", "")))
    clinician_map["Languages"].update(_split_delimited_values(entry_by_field.get("providerlanguages", "")))
    if lic := entry_by_field.get("providerlicensenumber", ""):
        clinician_map["Licenses"].add(lic)
    if spec := entry_by_field.get("providertype", ""):
        clinician_map["Specialties"].add(spec)
    if phone := format_phone(entry_by_field.get("providerphone", "")):
        clinician_map["Phones"].add(phone)
    if email := _sanitize_email(entry_by_field.get("provideremail", "")):
        clinician_map["Emails"].add(email)
    accept_flag = _parse_bool_flag(entry_by_field.get("provideracceptnewpatients", ""))
    if accept_flag is not None:
        prev_flag = clinician_map["AcceptingNewByNetwork"].get(network_org_id)
        if accept_flag is True or prev_flag is None:
            clinician_map["AcceptingNewByNetwork"][network_org_id] = accept_flag
    if _parse_bool_flag(entry_by_field.get("providertelemedicine", "")) is True:
        clinician_map["Telemedicine"] = True
    clinician_map["HasDental" if is_dental else "HasMedical"] = True
    clinician_map["IsDental"] = clinician_map["HasDental"] and not clinician_map["HasMedical"]


def _has_merged_clinician_entry(
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]],
    office_id: str,
    state_code: str,
    entry_by_field: dict[str, str],
    *,
    network_org_id: str,
    is_dental: bool,
) -> bool:
    family, first_name, middle_name, suffixes, credentials = _extract_person_name_parts(entry_by_field)
    if not family:
        return False
    gender_norm = _GENDER_BY_LABEL.get(entry_by_field.get("providergender", "").strip().lower(), "")
    sex_code = "M" if gender_norm == "male" else ("F" if gender_norm == "female" else "")
    provider_id = _clinician_identity_key(family, first_name, middle_name, sex_code, suffixes)
    pair = (office_id, provider_id)
    if pair not in clinician_by_pair:
        clinician_by_pair[pair] = (
            state_code,
            _new_clinician_map(provider_id, first_name, middle_name, family, sex_code, gender_norm),
        )
    _apply_clinician_attributes(
        clinician_by_pair[pair][1],
        entry_by_field,
        network_org_id=network_org_id,
        suffixes=suffixes,
        credentials=credentials,
        is_dental=is_dental,
    )
    return True


def extract_roster_index(raw_entries_iter) -> ZelisRosterIndex:
    """Deduplicate offices and clinician-office bindings across all captured Zelis networks."""
    offices_by_id: dict[str, dict[str, Any]] = {}
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}
    raw_count = 0
    clinician_count = 0
    org_count = 0

    for network_slug, search_kind, state_fallback, entry_by_field in raw_entries_iter:
        raw_count += 1
        net_spec = network_spec_for_slug(network_slug)
        office_id = _register_office(
            offices_by_id,
            entry_by_field,
            network_org_id=net_spec.network_org_id,
            search_kind=search_kind,
            state_fallback=state_fallback,
        )
        if search_kind in {"physician", "dentist"}:
            state_code = (entry_by_field.get("providerstate") or state_fallback).upper()
            has_clinician = _has_merged_clinician_entry(
                clinician_by_pair,
                office_id,
                state_code,
                entry_by_field,
                network_org_id=net_spec.network_org_id,
                is_dental=(net_spec.kind == "dental" or search_kind == "dentist"),
            )
            if has_clinician:
                clinician_count += 1
            else:
                org_count += 1
        else:
            org_count += 1

    ordered_clinicians = tuple(
        (office_id, provider_id, state_code, clinician_map)
        for (office_id, provider_id), (state_code, clinician_map) in sorted(clinician_by_pair.items())
    )
    return ZelisRosterIndex(
        offices_by_id=offices_by_id,
        clinician_entries=ordered_clinicians,
        raw_rows_processed=raw_count,
        clinician_rows_processed=clinician_count,
        facility_hospital_rows_processed=org_count,
    )


def build_payer_organization() -> dict[str, Any]:
    """Emit the managing Zelis payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_HL7, "code": "pay"}]}],
        "name": PAYER_ORG_NAME,
    }


def build_network_organization(network_spec: ZelisNetworkSpec) -> dict[str, Any]:
    """Emit one canonical Plan-Net Network Organization for a Zelis network."""
    return {
        "resourceType": "Organization",
        "id": network_spec.network_org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_SYSTEM, "value": f"{network_spec.network_id}:{network_spec.system_id}"}],
        "type": [{"coding": [{"system": _ORG_TYPE_HL7, "code": "ntwk"}]}],
        "partOf": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "name": network_spec.display_name,
    }


def _specialty_concepts(specialties: set[str]) -> list[dict[str, Any]]:
    concepts: list[dict[str, Any]] = []
    for raw_spec in sorted(specialties):
        if not raw_spec:
            continue
        nucc = _NUCC_BY_SPECIALTY.get(raw_spec.upper())
        codings = []
        if nucc is not None:
            codings.append({"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]})
        codings.append({"system": _SPECIALTY_SYSTEM, "code": raw_spec, "display": raw_spec})
        concepts.append({"coding": codings, "text": nucc[1] if nucc is not None else raw_spec})
    return concepts


def _build_location(office_by_field: dict[str, Any], org_id: str) -> dict[str, Any]:
    office_id = office_by_field["OfficeId"]
    address_by_field: dict[str, Any] = {"country": "US"}
    if office_by_field.get("Address1"):
        address_by_field["line"] = [office_by_field["Address1"]]
    if office_by_field.get("City"):
        address_by_field["city"] = office_by_field["City"]
    if office_by_field.get("State"):
        address_by_field["state"] = office_by_field["State"]
    if office_by_field.get("Zip"):
        address_by_field["postalCode"] = office_by_field["Zip"]
    if office_by_field.get("County"):
        address_by_field["district"] = office_by_field["County"]
    location_by_field: dict[str, Any] = {
        "resourceType": "Location",
        "id": _hashed_id("loc", office_id),
        "status": "active",
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "name": office_by_field.get("OfficeName") or f"Zelis Location {office_id}",
        "address": address_by_field,
        "managingOrganization": {"reference": f"Organization/{org_id}"},
    }
    if office_by_field.get("Latitude") is not None and office_by_field.get("Longitude") is not None:
        location_by_field["position"] = {
            "latitude": office_by_field["Latitude"],
            "longitude": office_by_field["Longitude"],
        }
    telecom_entries: list[dict[str, str]] = []
    if phone := office_by_field.get("ContactPhone"):
        telecom_entries.append({"system": "phone", "value": phone})
    if email := office_by_field.get("Email"):
        telecom_entries.append({"system": "email", "value": email})
    if telecom_entries:
        location_by_field["telecom"] = telecom_entries
    return location_by_field


def _build_office_org_and_affiliation(
    office_by_field: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    office_id = office_by_field["OfficeId"]
    org_id = _hashed_id("org", office_id)
    location_by_field = _build_location(office_by_field, org_id)
    org_by_field: dict[str, Any] = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "type": [{"coding": [{"system": _ORG_TYPE_HL7, "code": "prov"}]}],
        "name": location_by_field["name"],
    }
    if telecom := location_by_field.get("telecom"):
        org_by_field["telecom"] = telecom
    network_refs = [{"reference": f"Organization/{net_id}"} for net_id in sorted(office_by_field["NetworkOrgIds"])]
    affiliation_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, location_by_field["id"]),
        "active": True,
        "participatingOrganization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{location_by_field['id']}"}],
        "network": network_refs,
    }
    if specialties := _specialty_concepts(office_by_field["OrgSpecialties"]):
        affiliation_by_field["specialty"] = specialties
    return location_by_field, org_by_field, affiliation_by_field


def _practitioner_id(office_id: str, provider_id: str, valid_npi: str | None) -> str:
    if valid_npi:
        return f"zelis-npi-{valid_npi}"
    return _hashed_id("prac", office_id, provider_id)


def _build_practitioner(prac_id: str, valid_npi: str | None, state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    if valid_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": valid_npi})
    for pid in sorted(state_by_field["provider_ids"]):
        identifiers.append({"system": _PROVIDER_SYSTEM, "value": pid})
    for lic in sorted(state_by_field["licenses"]):
        identifiers.append({"system": _LICENSE_SYSTEM, "value": lic})
    human_name_map: dict[str, Any] = {"family": state_by_field["family"]}
    if state_by_field["given"]:
        human_name_map["given"] = state_by_field["given"]
    if state_by_field["suffixes"]:
        human_name_map["suffix"] = sorted(state_by_field["suffixes"])
    person_by_field: dict[str, Any] = {
        "resourceType": "Practitioner",
        "id": prac_id,
        "active": True,
        "identifier": identifiers,
        "name": [human_name_map],
    }
    if state_by_field["gender"]:
        person_by_field["gender"] = state_by_field["gender"]
    if state_by_field["languages"]:
        person_by_field["communication"] = [{"text": lang} for lang in sorted(state_by_field["languages"])]
    quals = sorted(state_by_field["credentials"] | state_by_field["certifications"])
    if quals:
        person_by_field["qualification"] = [{"code": {"text": qual}} for qual in quals]
    return person_by_field


def _build_practitioner_role(role_id: str, prac_id: str, org_id: str, loc_id: str, role_by_field: dict[str, Any]):
    extensions: list[dict[str, Any]] = [
        {
            "url": _PLAN_NET + "network-reference",
            "valueReference": {"reference": f"Organization/{net_id}"},
        }
        for net_id in sorted(role_by_field["network_org_ids"])
    ]
    for net_id, accept_flag in sorted(role_by_field["accepting_new_by_network"].items()):
        code = "newpt" if accept_flag else "nopt"
        extensions.append(
            {
                "url": _PLAN_NET + "newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {"coding": [{"system": _ACCEPTING_CS, "code": code}]},
                    },
                    {
                        "url": "fromNetwork",
                        "valueReference": {"reference": f"Organization/{net_id}"},
                    },
                ],
            }
        )
    if role_by_field["telemedicine"]:
        extensions.append(
            {
                "url": _DELIVERY_METHOD_EXT,
                "extension": [
                    {
                        "url": "type",
                        "valueCodeableConcept": {
                            "coding": [{"system": _DELIVERY_METHOD_CS, "code": "virtual", "display": "Virtual"}]
                        },
                    }
                ],
            }
        )
    resource_by_field: dict[str, Any] = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "practitioner": {"reference": f"Practitioner/{prac_id}"},
        "organization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": extensions,
    }
    if specialties := _specialty_concepts(role_by_field["specialties"]):
        resource_by_field["specialty"] = specialties
    telecom_entries = [
        *({"system": "phone", "value": phone} for phone in sorted(role_by_field["phones"])),
        *({"system": "email", "value": email} for email in sorted(role_by_field["emails"])),
    ]
    if telecom_entries:
        resource_by_field["telecom"] = telecom_entries
    return resource_by_field


def _collect_office_resources(offices_by_id: dict[str, dict[str, Any]]):
    locations_by_id: dict[str, dict[str, Any]] = {}
    organizations_by_id: dict[str, dict[str, Any]] = {
        PAYER_ORG_ID: build_payer_organization(),
        **{spec.network_org_id: build_network_organization(spec) for spec in NETWORK_SPECS},
    }
    affiliations_by_id: dict[str, dict[str, Any]] = {}
    refs_by_office: dict[str, tuple[str, str]] = {}
    for office_id in sorted(offices_by_id):
        loc_map, org_map, aff_map = _build_office_org_and_affiliation(offices_by_id[office_id])
        locations_by_id[loc_map["id"]] = loc_map
        organizations_by_id[org_map["id"]] = org_map
        affiliations_by_id[aff_map["id"]] = aff_map
        refs_by_office[office_id] = (loc_map["id"], org_map["id"])
    return locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office


def _merge_practitioner_state(prac_by_key, prac_key, provider_id: str, clinician_by_field: dict[str, Any]) -> None:
    if prac_key not in prac_by_key:
        given_list = [
            tok
            for tok in (clinician_by_field["ProviderFirstName"], *clinician_by_field["ProviderMiddleName"].split())
            if tok
        ]
        prac_by_key[prac_key] = {
            "family": clinician_by_field["ProviderLastName"],
            "given": given_list,
            "suffixes": set(),
            "gender": clinician_by_field["Gender"],
            "provider_ids": set(),
            "licenses": set(),
            "languages": set(),
            "credentials": set(),
            "certifications": set(),
        }
    state_map = prac_by_key[prac_key]
    state_map["provider_ids"].add(provider_id)
    state_map["suffixes"].update(clinician_by_field["Suffixes"])
    state_map["licenses"].update(clinician_by_field["Licenses"])
    state_map["languages"].update(clinician_by_field["Languages"])
    state_map["credentials"].update(clinician_by_field["Credentials"])
    state_map["certifications"].update(clinician_by_field["Certifications"])
    if not state_map["gender"] and clinician_by_field["Gender"]:
        state_map["gender"] = clinician_by_field["Gender"]


def _merge_role_state(role_by_triple, role_key, clinician_by_field: dict[str, Any], office_by_field: dict[str, Any]):
    if role_key not in role_by_triple:
        role_by_triple[role_key] = {
            "network_org_ids": set(),
            "specialties": set(),
            "phones": set(),
            "emails": set(),
            "accepting_new_by_network": {},
            "telemedicine": False,
        }
    role_map = role_by_triple[role_key]
    role_map["network_org_ids"].update(clinician_by_field["NetworkOrgIds"])
    role_map["specialties"].update(clinician_by_field["Specialties"])
    role_map["phones"].update(clinician_by_field["Phones"])
    if not role_map["phones"] and office_by_field.get("ContactPhone"):
        role_map["phones"].add(office_by_field["ContactPhone"])
    role_map["emails"].update(clinician_by_field["Emails"])
    if not role_map["emails"] and office_by_field.get("Email"):
        role_map["emails"].add(office_by_field["Email"])
    for net_id, accept_flag in clinician_by_field["AcceptingNewByNetwork"].items():
        prev_flag = role_map["accepting_new_by_network"].get(net_id)
        if accept_flag is True or prev_flag is None:
            role_map["accepting_new_by_network"][net_id] = accept_flag
    if clinician_by_field["Telemedicine"]:
        role_map["telemedicine"] = True


def _collect_clinician_resources(
    roster: ZelisRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    refs_by_office: dict[str, tuple[str, str]],
    stats_by_name: Counter[str],
):
    prac_by_key: dict[tuple[str, str | None], dict[str, Any]] = {}
    role_by_triple: dict[tuple[str, str, str], dict[str, Any]] = {}
    for office_id, provider_id, _state_code, clinician_by_field in roster.clinician_entries:
        loc_id, org_id = refs_by_office[office_id]
        resolved = npi_by_pair.get((office_id, provider_id))
        valid_npi = resolved if is_valid_npi(resolved) else None
        stats_by_name["clinician_offices_with_npi" if valid_npi else "clinician_offices_without_npi"] += 1
        prac_id = _practitioner_id(office_id, provider_id, valid_npi)
        _merge_practitioner_state(prac_by_key, (prac_id, valid_npi), provider_id, clinician_by_field)
        _merge_role_state(
            role_by_triple, (prac_id, org_id, loc_id), clinician_by_field, roster.offices_by_id[office_id]
        )
    return prac_by_key, role_by_triple


def iter_normalized_resources(
    roster: ZelisRosterIndex,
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


def _open_one_family_writer(normalized_dir: Path, family: str, temp_paths_by_family: dict[str, Path]) -> gzip.GzipFile:
    fd, temp_name = tempfile.mkstemp(prefix=f".{family}-", dir=normalized_dir)
    temp_paths_by_family[family] = Path(temp_name)
    raw_file = None
    try:
        os.fchmod(fd, 0o640)
        raw_file = os.fdopen(fd, "wb")
        return gzip.GzipFile(filename="", mode="wb", fileobj=raw_file, mtime=0)
    except Exception:
        if raw_file is not None:
            raw_file.close()
        else:
            os.close(fd)
        raise


def _open_family_writers(normalized_dir: Path) -> tuple[dict[str, Path], dict[str, gzip.GzipFile]]:
    temp_paths_by_family: dict[str, Path] = {}
    handles_by_family: dict[str, gzip.GzipFile] = {}
    try:
        for family in RESOURCE_TYPES:
            handles_by_family[family] = _open_one_family_writer(normalized_dir, family, temp_paths_by_family)
    except Exception:
        _close_remaining_writers(handles_by_family, temp_paths_by_family)
        raise
    return temp_paths_by_family, handles_by_family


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
    roster: ZelisRosterIndex,
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]],
) -> ZelisNormalizationSummary:
    """Write sorted gzipped NDJSON per Plan-Net M5 family with SHA-256 digests."""
    _directory(normalized_dir)
    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items() if npi}
    tier_counts = Counter(tier for _npi, tier in resolutions_by_pair.values())
    stats_by_name: Counter[str] = Counter()
    digests_by_family = {family: hashlib.sha256() for family in RESOURCE_TYPES}
    counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
    temp_paths_by_family, handles_by_family = _open_family_writers(normalized_dir)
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
    finally:
        _close_remaining_writers(handles_by_family, temp_paths_by_family)

    return ZelisNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        total_offices=len(roster.offices_by_id),
        clinician_office_pairs=len(roster.clinician_entries),
        clinician_offices_with_npi=stats_by_name["clinician_offices_with_npi"],
        clinician_offices_without_npi=stats_by_name["clinician_offices_without_npi"],
        npi_resolution_by_tier=dict(sorted(tier_counts.items())),
    )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize captured Alabama Premier Network (NAMCI) providers, facilities, and NPIs to Plan-Net M5."""

from __future__ import annotations

import gzip
import hashlib
import os
import re
import tempfile
from collections import Counter
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.apn_namci_directory_contract import (
    NETWORK_CODE,
    NETWORK_DISPLAY_NAME,
    NETWORK_ORG_ID,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
    RESOURCE_TYPES,
    NamciProfile,
    NamciProfileLocation,
    NamciSearchRow,
    parse_city_state_zip,
    require,
)
from process.cofinity_directory_normalization import _NUCC_BY_SPECIALTY
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_CODE_SYSTEM = "urn:apn-namci:network-code"
_OFFICE_SYSTEM = "urn:apn-namci:office"
_PROVIDER_SYSTEM = "urn:apn-namci:provider"
_FACILITY_SYSTEM = "urn:apn-namci:facility"
_SPECIALTY_SYSTEM = "urn:apn-namci:specialty"

_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_CREDENTIAL_TOKENS = frozenset(
    {
        "MD",
        "DO",
        "CRNP",
        "CRNA",
        "PA",
        "PAC",
        "PA-C",
        "NP",
        "DNP",
        "FNP",
        "APRN",
        "DC",
        "DPM",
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
        "CNM",
        "PT",
        "DPT",
        "OT",
        "OTR",
        "SLP",
        "AUD",
        "RD",
        "BCBA",
        "RN",
        "AA",
        "AA-C",
        "FACS",
        "FAAP",
        "FACP",
        "FACOG",
    }
)
_NAMCI_NUCC_OVERLAY = {
    **_NUCC_BY_SPECIALTY,
    "FAMILY PRACTICE": ("207Q00000X", "Family Medicine"),
    "GENERAL PRACTICE": ("208D00000X", "General Practice"),
    "CARDIOVASCULAR DISEASES": ("207RC0000X", "Cardiovascular Disease"),
    "CARDIOTHORACIC SURGERY": ("208G00000X", "Thoracic Surgery (Cardiothoracic Vascular Surgery)"),
    "ENT/OTOLARYNGOLOGY": ("207Y00000X", "Otolaryngology"),
    "HOSPITAL": ("282N00000X", "General Acute Care Hospital"),
    "HOSPITALIST": ("208M00000X", "Hospitalist"),
    "URGENT CARE": ("261QU0200X", "Urgent Care Clinic/Center"),
    "DURABLE MEDICAL EQUIPMENT": ("332B00000X", "Durable Medical Equipment & Medical Supplies"),
    "AMBULANCE SERVICES": ("341600000X", "Ambulance"),
    "DIALYSIS": ("261QE0700X", "End-Stage Renal Disease (ESRD) Treatment Clinic/Center"),
    "ALLERGY": ("207K00000X", "Allergy & Immunology"),
    "AUDIOLOGY": ("231H00000X", "Audiologist"),
    "BEHAVIORAL HEALTH": ("101Y00000X", "Counselor"),
    "COUNSELING": ("101Y00000X", "Counselor"),
    "CERTIFIED NURSE MIDWIFE": ("367A00000X", "Advanced Practice Midwife"),
    "CRNP": ("363L00000X", "Nurse Practitioner"),
    "CRNP/FAMILY PRACTICE": ("363LF0000X", "Family Nurse Practitioner"),
    "CRNP/EMERGENCY MEDICINE": ("363L00000X", "Nurse Practitioner"),
    "CRNP/PEDIATRICS": ("363LP0200X", "Pediatric Nurse Practitioner"),
    "CRNP/PSYCHIATRY": ("363LP0808X", "Psychiatric/Mental Health Nurse Practitioner"),
    "CRNP/ACUTE CARE": ("363LA2100X", "Acute Care Nurse Practitioner"),
    "CRNP/ADULT CARE": ("363LA2200X", "Adult Health Nurse Practitioner"),
    "CRNP/GERONTOLOGY": ("363LG0600X", "Gerontology Nurse Practitioner"),
    "CRNA/ANESTHESIOLOGY": ("367500000X", "Certified Registered Nurse Anesthetist"),
    "AA/ANESTHESIOLOGY": ("367H00000X", "Anesthesiologist Assistant"),
    "CRITICAL CARE": ("207RC0200X", "Critical Care Medicine"),
    "ENDOCRINOLOGY": ("207RE0101X", "Endocrinology, Diabetes & Metabolism"),
    "ENDOCRINOLOGY & METABOLISM": ("207RE0101X", "Endocrinology, Diabetes & Metabolism"),
    "GERIATRICS": ("207QG0300X", "Geriatric Medicine"),
    "DENTIST": ("122300000X", "Dentist"),
    "ENDODONTIST": ("1223E0200X", "Endodontics"),
}
_ALNUM_RE = re.compile(r"[^A-Z0-9]+")


@dataclass(frozen=True)
class NamciRosterIndex:
    """Deduplicated offices, facilities, and clinician-office bindings ready for NPI resolution and M5 staging."""

    offices_by_id: dict[str, dict[str, Any]]
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...]
    clinician_office_pairs: int
    provider_count: int
    facility_count: int


@dataclass(frozen=True)
class NamciNormalizationSummary:
    """Verified per-family NDJSON output metadata and normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    total_offices: int
    provider_count: int
    facility_count: int
    clinician_office_pairs: int
    clinician_offices_with_npi: int
    clinician_offices_without_npi: int
    npi_resolution_by_tier: dict[str, int]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json(list(keys)).encode("utf-8")).hexdigest()[:32]
    return f"apn-namci-{kind}-{digest}"


def _norm_key(raw_text: str) -> str:
    return _ALNUM_RE.sub(" ", (raw_text or "").upper()).strip()


def _office_identity_key(
    practice_name: str, street_1: str, street_2: str, city: str, state: str, postal_code: str
) -> str:
    zip5 = postal_code[:5] if len(postal_code) >= 5 else postal_code
    key_parts = [
        _norm_key(practice_name),
        _norm_key(street_1),
        _norm_key(street_2),
        _norm_key(city),
        state.upper(),
        zip5,
    ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:32]


def _is_unseparated_credential(raw_token: str, upper_tail: str, compact_tail: str, *, is_all_upper: bool) -> bool:
    if upper_tail not in _CREDENTIAL_TOKENS and compact_tail not in _CREDENTIAL_TOKENS:
        return False
    if len(compact_tail) > 2 or "." in raw_token:
        return True
    compact_raw = raw_token.strip(".,()").replace(".", "")
    if compact_tail == "DO":
        return compact_raw == "DO" and not is_all_upper
    return compact_raw == compact_tail


def _strip_credential_and_suffix_tokens(
    tokens: list[str],
    *,
    include_credentials: bool = True,
    min_remaining: int = 0,
    is_unseparated: bool = False,
    is_all_upper: bool = False,
) -> tuple[list[str], list[str]]:
    suffixes: list[str] = []
    credentials: list[str] = []
    while len(tokens) > min_remaining:
        raw_token = tokens[-1]
        raw_tail = raw_token.strip(".,()")
        upper_tail = raw_tail.upper()
        compact_tail = upper_tail.replace(".", "")
        if include_credentials and (upper_tail in _CREDENTIAL_TOKENS or compact_tail in _CREDENTIAL_TOKENS):
            if not is_unseparated or _is_unseparated_credential(
                raw_token, upper_tail, compact_tail, is_all_upper=is_all_upper
            ):
                normalized_cred = upper_tail if upper_tail in _CREDENTIAL_TOKENS else compact_tail
                credentials.insert(0, normalized_cred)
                tokens.pop()
                continue
        if upper_tail in _SUFFIX_TOKENS:
            suffixes.insert(0, upper_tail)
            tokens.pop()
            continue
        break
    return suffixes, credentials


def parse_namci_clinician_name(raw_name: str) -> tuple[str, str, str, tuple[str, ...], tuple[str, ...]]:
    """Parse 'Amanda Dariani Smith, DO' into (first, middle, last, suffixes, credentials)."""
    cleaned = " ".join((raw_name or "").replace("\xa0", " ").split())
    if not cleaned:
        return "", "", "", (), ()
    segments = [part.strip() for part in cleaned.split(",") if part.strip()]
    base_tokens: list[str] = []
    trailing_tokens: list[str] = []
    for index, segment in enumerate(segments):
        seg_tokens = [tok for tok in segment.split() if tok]
        if index == 0:
            base_tokens.extend(seg_tokens)
        else:
            trailing_tokens.extend(seg_tokens)
    suffixes, credentials = _strip_credential_and_suffix_tokens(trailing_tokens)
    if trailing_tokens:
        base_tokens.extend(trailing_tokens)
    base_suffixes, base_creds = _strip_credential_and_suffix_tokens(
        base_tokens,
        include_credentials=not credentials,
        min_remaining=2,
        is_unseparated=True,
        is_all_upper=cleaned.isupper(),
    )
    all_suffixes = tuple(dict.fromkeys([*base_suffixes, *suffixes]))
    all_creds = tuple(dict.fromkeys([*base_creds, *credentials]))
    cleaned_base_tokens = [tok.strip(".,") for tok in base_tokens if tok.strip(".,")]
    if not cleaned_base_tokens:
        return "", "", "", all_suffixes, all_creds
    if len(cleaned_base_tokens) == 1:
        return "", "", cleaned_base_tokens[0], all_suffixes, all_creds
    first_name = cleaned_base_tokens[0]
    last_name = cleaned_base_tokens[-1]
    middle_name = " ".join(cleaned_base_tokens[1:-1])
    return first_name, middle_name, last_name, all_suffixes, all_creds


def _register_office(
    offices_by_id: dict[str, dict[str, Any]],
    office_name: str,
    loc: NamciProfileLocation,
    *,
    specialties: tuple[str, ...] = (),
    facility_id: str = "",
) -> str:
    office_id = _office_identity_key(office_name, loc.street_1, loc.street_2, loc.city, loc.state, loc.postal_code)
    clean_specs = {spec for spec in specialties if spec}
    existing = offices_by_id.get(office_id)
    if existing is None:
        offices_by_id[office_id] = {
            "OfficeId": office_id,
            "OfficeName": office_name,
            "Address1": loc.street_1,
            "Address2": loc.street_2,
            "City": loc.city,
            "State": loc.state,
            "Zip": loc.postal_code,
            "ContactPhone": loc.phone,
            "Specialties": clean_specs,
            "FacilityIds": {facility_id} if facility_id else set(),
        }
        return office_id
    if not existing["OfficeName"] and office_name:
        existing["OfficeName"] = office_name
    if not existing["ContactPhone"] and loc.phone:
        existing["ContactPhone"] = loc.phone
    if clean_specs:
        existing["Specialties"].update(clean_specs)
    if facility_id:
        existing["FacilityIds"].add(facility_id)
    return office_id


def _fallback_locations_for_row(discovered_row: NamciSearchRow) -> tuple[NamciProfileLocation, ...]:
    fallback_locs: list[NamciProfileLocation] = []
    for loc_line in discovered_row.locations:
        city, state, postal = parse_city_state_zip(loc_line)
        if city and state:
            fallback_locs.append(
                NamciProfileLocation(
                    practice_name=discovered_row.practice_name or discovered_row.display_name,
                    street_1="",
                    street_2="",
                    city=city,
                    state=state,
                    postal_code=postal,
                    phone="",
                    specialty="",
                )
            )
    return tuple(fallback_locs)


def _resolved_locations_for_row(
    discovered_row: NamciSearchRow, profiles_by_key: dict[tuple[str, str], NamciProfile]
) -> tuple[str, tuple[NamciProfileLocation, ...]]:
    profile = profiles_by_key.get((discovered_row.kind, discovered_row.record_id))
    display_name = profile.display_name if profile and profile.display_name else discovered_row.display_name
    if profile and profile.locations:
        return display_name, profile.locations
    return display_name, _fallback_locations_for_row(discovered_row)


def _clinician_record_map(
    provider_id: str,
    display_name: str,
    specialties: tuple[str, ...],
) -> dict[str, Any]:
    first_name, middle_name, last_name, suffixes, credentials = parse_namci_clinician_name(display_name)
    first_with_middle = " ".join(part for part in (first_name, middle_name) if part)
    return {
        "ProviderId": provider_id,
        "ProviderFirstName": first_with_middle,
        "ProviderLastName": last_name,
        "ProviderSex": "",
        "FirstName": first_name,
        "MiddleName": middle_name,
        "LastName": last_name,
        "Suffixes": list(suffixes),
        "Credentials": list(credentials),
        "Specialties": {spec for spec in specialties if spec},
    }


def _register_facility_locations(
    offices_by_id: dict[str, dict[str, Any]],
    discovered_row: NamciSearchRow,
    display_name: str,
    locations: tuple[NamciProfileLocation, ...],
) -> None:
    for loc in locations:
        specialties = (loc.specialty,) if loc.specialty else discovered_row.all_specialties
        _register_office(
            offices_by_id,
            display_name or loc.practice_name,
            loc,
            specialties=specialties,
            facility_id=discovered_row.record_id,
        )


def _register_provider_locations(
    offices_by_id: dict[str, dict[str, Any]],
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]],
    discovered_row: NamciSearchRow,
    display_name: str,
    locations: tuple[NamciProfileLocation, ...],
) -> None:
    for loc in locations:
        office_name = loc.practice_name or discovered_row.practice_name or display_name
        specialties = (loc.specialty,) if loc.specialty else discovered_row.all_specialties
        office_id = _register_office(offices_by_id, office_name, loc, specialties=specialties)
        pair = (office_id, discovered_row.record_id)
        existing_pair = clinician_by_pair.get(pair)
        if existing_pair is None:
            clinician_by_pair[pair] = (
                loc.state,
                _clinician_record_map(discovered_row.record_id, display_name, specialties),
            )
        elif specialties:
            existing_pair[1]["Specialties"].update(spec for spec in specialties if spec)


def extract_namci_roster(
    discovered_rows: list[NamciSearchRow],
    profiles_by_key: dict[tuple[str, str], NamciProfile],
) -> NamciRosterIndex:
    """Build deduplicated offices, facility organizations, and clinician-office bindings."""
    offices_by_id: dict[str, dict[str, Any]] = {}
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}
    provider_ids: set[str] = set()
    facility_ids: set[str] = set()

    for discovered_row in discovered_rows:
        display_name, locations = _resolved_locations_for_row(discovered_row, profiles_by_key)
        if not locations:
            continue
        if discovered_row.kind == "facility":
            facility_ids.add(discovered_row.record_id)
            _register_facility_locations(offices_by_id, discovered_row, display_name, locations)
        else:
            provider_ids.add(discovered_row.record_id)
            _register_provider_locations(offices_by_id, clinician_by_pair, discovered_row, display_name, locations)

    ordered_clinicians = tuple(
        (office_id, provider_id, state_code, clinician_map)
        for (office_id, provider_id), (state_code, clinician_map) in sorted(clinician_by_pair.items())
    )
    return NamciRosterIndex(
        offices_by_id=offices_by_id,
        clinician_entries=ordered_clinicians,
        clinician_office_pairs=len(ordered_clinicians),
        provider_count=len(provider_ids),
        facility_count=len(facility_ids),
    )


def build_payer_organization() -> dict[str, Any]:
    """Emit the managing Alabama Premier Network (NAMCI) payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": PAYER_ORG_NAME,
    }


def build_network_organization() -> dict[str, Any]:
    """Emit the canonical Plan-Net Network Organization for Alabama Premier Network / NAMCI PPO."""
    return {
        "resourceType": "Organization",
        "id": NETWORK_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_CODE_SYSTEM, "value": NETWORK_CODE}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "name": NETWORK_DISPLAY_NAME,
    }


def _specialty_concepts(specialties: set[str]) -> list[dict[str, Any]]:
    concepts: list[dict[str, Any]] = []
    for raw_spec in sorted(spec for spec in specialties if spec):
        nucc = _NAMCI_NUCC_OVERLAY.get(raw_spec.upper())
        codings: list[dict[str, str]] = []
        if nucc is not None:
            codings.append({"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]})
        codings.append({"system": _SPECIALTY_SYSTEM, "code": raw_spec, "display": raw_spec})
        concepts.append({"coding": codings, "text": nucc[1] if nucc is not None else raw_spec})
    return concepts


def _build_location(office_by_field: dict[str, Any]) -> dict[str, Any]:
    office_id = office_by_field["OfficeId"]
    line_1 = office_by_field.get("Address1") or ""
    line_2 = office_by_field.get("Address2") or ""
    lines = [line for line in (line_1, line_2) if line]
    address_by_field: dict[str, Any] = {}
    if lines:
        address_by_field["line"] = lines
    if city := office_by_field.get("City"):
        address_by_field["city"] = city
    if state := office_by_field.get("State"):
        address_by_field["state"] = state
    if postal_code := office_by_field.get("Zip"):
        address_by_field["postalCode"] = postal_code
    location_by_field: dict[str, Any] = {
        "resourceType": "Location",
        "id": _hashed_id("loc", office_id),
        "status": "active",
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "address": address_by_field,
    }
    if office_name := office_by_field.get("OfficeName"):
        location_by_field["name"] = office_name
    if phone := office_by_field.get("ContactPhone"):
        location_by_field["telecom"] = [{"system": "phone", "value": phone}]
    return location_by_field


def _build_office_org_and_affiliation(
    office_by_field: dict[str, Any],
    location_by_field: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    office_id = office_by_field["OfficeId"]
    org_id = _hashed_id("org", office_id)
    identifiers = [{"system": _OFFICE_SYSTEM, "value": office_id}]
    for facility_id in sorted(office_by_field.get("FacilityIds") or ()):
        identifiers.append({"system": _FACILITY_SYSTEM, "value": facility_id})
    org_by_field: dict[str, Any] = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "identifier": identifiers,
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "prov"}]}],
        "name": location_by_field.get("name") or f"APN NAMCI Practice {office_id[:8]}",
    }
    if telecom := location_by_field.get("telecom"):
        org_by_field["telecom"] = telecom
    affiliation_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, location_by_field["id"]),
        "active": True,
        "participatingOrganization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{location_by_field['id']}"}],
        "network": [{"reference": f"Organization/{NETWORK_ORG_ID}"}],
    }
    if specialties := _specialty_concepts(office_by_field.get("Specialties") or set()):
        affiliation_by_field["specialty"] = specialties
    return org_by_field, affiliation_by_field


def _parsed_human_name(clinician_by_field: dict[str, Any]) -> dict[str, Any]:
    family = (clinician_by_field.get("LastName") or "").strip()
    given_tokens = [tok for tok in (clinician_by_field.get("FirstName") or "").split() if tok]
    given_tokens.extend(tok for tok in (clinician_by_field.get("MiddleName") or "").split() if tok)
    suffixes = list(clinician_by_field.get("Suffixes") or ())
    if not family and given_tokens:
        family = given_tokens.pop()
    require(bool(family), "apn_namci_directory_clinician_name_missing")
    name_by_field: dict[str, Any] = {"family": family}
    if given_tokens:
        name_by_field["given"] = given_tokens
    if suffixes:
        name_by_field["suffix"] = suffixes
    return name_by_field


def _practitioner_id(provider_id: str, valid_npi: str | None) -> str:
    if valid_npi:
        return f"apn-namci-npi-{valid_npi}"
    return _hashed_id("prac", provider_id)


def _build_practitioner(prac_id: str, valid_npi: str | None, state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    if valid_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": valid_npi})
    for pid in sorted(state_by_field["provider_ids"]):
        identifiers.append({"system": _PROVIDER_SYSTEM, "value": pid})
    person_by_field: dict[str, Any] = {
        "resourceType": "Practitioner",
        "id": prac_id,
        "active": True,
        "identifier": identifiers,
        "name": [state_by_field["name"]],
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
    resource_by_field: dict[str, Any] = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "practitioner": {"reference": f"Practitioner/{prac_id}"},
        "organization": {"reference": f"Organization/{role_by_field['org_id']}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": [
            {
                "url": _PLAN_NET + "network-reference",
                "valueReference": {"reference": f"Organization/{NETWORK_ORG_ID}"},
            }
        ],
    }
    if specialties := _specialty_concepts(role_by_field["specialties"]):
        resource_by_field["specialty"] = specialties
    if telecom := role_by_field.get("telecom"):
        resource_by_field["telecom"] = telecom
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
        NETWORK_ORG_ID: build_network_organization(),
    }
    affiliations_by_id: dict[str, dict[str, Any]] = {}
    refs_by_office: dict[str, tuple[str, str]] = {}

    for office_id in sorted(offices_by_id):
        office_by_field = offices_by_id[office_id]
        location_by_field = _build_location(office_by_field)
        office_org, affiliation = _build_office_org_and_affiliation(office_by_field, location_by_field)
        locations_by_id[location_by_field["id"]] = location_by_field
        organizations_by_id[office_org["id"]] = office_org
        affiliations_by_id[affiliation["id"]] = affiliation
        refs_by_office[office_id] = (location_by_field["id"], office_org["id"])

    return locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office


def _collect_clinician_resources(
    roster: NamciRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    refs_by_office: dict[str, tuple[str, str]],
    stats_by_name: Counter[str],
) -> tuple[dict[tuple[str, str | None], dict[str, Any]], dict[tuple[str, str], dict[str, Any]]]:
    prac_by_key: dict[tuple[str, str | None], dict[str, Any]] = {}
    role_by_pair: dict[tuple[str, str], dict[str, Any]] = {}

    for office_id, provider_id, _state_code, clinician_by_field in roster.clinician_entries:
        loc_id, org_id = refs_by_office[office_id]
        office_by_field = roster.offices_by_id[office_id]
        resolved = npi_by_pair.get((office_id, provider_id))
        valid_npi = resolved if is_valid_npi(resolved) else None
        if valid_npi:
            stats_by_name["clinician_offices_with_npi"] += 1
        else:
            stats_by_name["clinician_offices_without_npi"] += 1

        prac_id = _practitioner_id(provider_id, valid_npi)
        prac_key = (prac_id, valid_npi)
        if prac_key not in prac_by_key:
            prac_by_key[prac_key] = {
                "name": _parsed_human_name(clinician_by_field),
                "provider_ids": set(),
                "credentials": set(),
            }
        prac_by_key[prac_key]["provider_ids"].add(provider_id)
        prac_by_key[prac_key]["credentials"].update(clinician_by_field.get("Credentials") or ())

        role_key = (prac_id, loc_id)
        if role_key not in role_by_pair:
            role_by_pair[role_key] = {
                "org_id": org_id,
                "specialties": set(),
                "telecom": [{"system": "phone", "value": office_by_field["ContactPhone"]}]
                if office_by_field.get("ContactPhone")
                else [],
            }
        role_by_pair[role_key]["specialties"].update(clinician_by_field.get("Specialties") or ())

    return prac_by_key, role_by_pair


def iter_normalized_resources(
    roster: NamciRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    stats_by_name: Counter[str] | None = None,
):
    """Yield Plan-Net M5 FHIR resources strictly sorted by (resourceType, id)."""
    counts = stats_by_name if stats_by_name is not None else Counter()
    locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office = _collect_office_resources(
        roster.offices_by_id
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


def _close_gzip_and_file(gz_handle: gzip.GzipFile, *, should_sync: bool = False) -> None:
    underlying = gz_handle.fileobj
    try:
        gz_handle.close()
        if should_sync and underlying is not None:
            underlying.flush()
            os.fsync(underlying.fileno())
    finally:
        if underlying is not None and not underlying.closed:
            underlying.close()


def _close_remaining_writers(
    handles_by_family: dict[str, gzip.GzipFile], temp_paths_by_family: dict[str, Path]
) -> None:
    for gz_handle in list(handles_by_family.values()):
        with suppress(OSError):
            _close_gzip_and_file(gz_handle)
    handles_by_family.clear()
    for leftover_path in list(temp_paths_by_family.values()):
        leftover_path.unlink(missing_ok=True)
    temp_paths_by_family.clear()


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
        _close_gzip_and_file(gz_handle, should_sync=True)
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
    return outputs_by_family


def write_normalized_families(
    normalized_dir: Path,
    roster: NamciRosterIndex,
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]],
) -> NamciNormalizationSummary:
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

    return NamciNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        total_offices=len(roster.offices_by_id),
        provider_count=roster.provider_count,
        facility_count=roster.facility_count,
        clinician_office_pairs=roster.clinician_office_pairs,
        clinician_offices_with_npi=stats_by_name["clinician_offices_with_npi"],
        clinician_offices_without_npi=stats_by_name["clinician_offices_without_npi"],
        npi_resolution_by_tier=dict(sorted(tier_counts.items())),
    )

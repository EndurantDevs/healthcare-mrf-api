# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize validated Trilogy multi-network rosters and resolved NPIs into Plan-Net M5 FHIR."""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import os
import tempfile
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from itertools import combinations
from pathlib import Path
from typing import Any

from process.clinician_name_matching import is_given_sequence_compatible, is_surname_group_compatible
from process.cofinity_directory_normalization import _GENDER_BY_LABEL, _NUCC_BY_SPECIALTY
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.trilogy_directory_contract import (
    NETWORK_SPECS,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
    RESOURCE_TYPES,
    TrilogyNetworkSpec,
    TrilogyProviderEntry,
    is_facility_entry,
    is_inactive_provider_status,
    network_spec_for_owner,
    require,
)
from process.trilogy_directory_npi_resolution import prepare_medical_clinician_name
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_HL7_ORG_TYPE_CS = "http://terminology.hl7.org/CodeSystem/organization-type"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_V3_ROLE_CODE_CS = "http://terminology.hl7.org/CodeSystem/v3-RoleCode"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_CODE_SYSTEM = "urn:trilogy:network-code"
_OFFICE_SYSTEM = "urn:trilogy:office"
_PROVIDER_SYSTEM = "urn:trilogy:provider"
_SPECIALTY_SYSTEM = "urn:trilogy:specialty"
_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})


@dataclass(frozen=True)
class TrilogyRosterIndex:
    """Deduplicated offices and clinician-office bindings structured for NPI resolution and M5 output."""

    offices_by_id: dict[str, dict[str, Any]]
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...]
    unresolved_clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...]
    raw_entries_seen: int
    inactive_entries_skipped: int
    clinician_office_pairs: int
    facility_only_offices: int


@dataclass(frozen=True)
class TrilogyNormalizationSummary:
    """Verified per-family NDJSON output metadata and normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    total_offices: int
    facility_only_offices: int
    clinician_office_pairs: int
    clinician_offices_with_npi: int
    clinician_offices_without_npi: int
    npi_resolution_by_tier: dict[str, int]
    networks_observed: tuple[str, ...]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json([kind, *keys]).encode("utf-8")).hexdigest()[:40]
    return f"trilogy-{kind}-{digest}"


def _office_name_for_entry(entry: TrilogyProviderEntry, *, is_facility: bool) -> str:
    if is_facility:
        return (
            entry.facility_name
            or entry.group_affiliation
            or entry.display_name
            or entry.address
            or f"Trilogy Facility {entry.provider_id or entry.p_id or 'Unknown'}"
        )
    return (
        entry.group_affiliation
        or entry.facility_name
        or entry.address
        or (
            "Virtual Office - " + entry.state
            if entry.query_type == "virtual_care" and entry.state
            else "Trilogy Practice"
        )
    )


def _office_identity_key(entry: TrilogyProviderEntry, office_name: str) -> str:
    zip5 = entry.postal_code[:5] if len(entry.postal_code) >= 5 else entry.postal_code
    is_virtual_only = entry.query_type == "virtual_care" and not entry.address
    if is_virtual_only:
        key_parts = ["VIRTUAL", office_name.lower(), entry.state.upper(), entry.phone]
    else:
        key_parts = [
            office_name.lower(),
            entry.address.lower(),
            entry.city.lower(),
            entry.state.upper(),
            zip5,
        ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:32]


def _clinician_name_parts(entry: TrilogyProviderEntry) -> tuple[str, str, str]:
    if entry.last_name or entry.first_name:
        return entry.first_name, entry.middle_name, entry.last_name
    tokens = [tok for tok in entry.display_name.split() if tok]
    if len(tokens) >= 2:
        return tokens[0], " ".join(tokens[1:-1]), tokens[-1]
    if len(tokens) == 1:
        return "", "", tokens[0]
    return "", "", ""


def _clinician_identity_key(entry: TrilogyProviderEntry, first_name: str, middle_name: str, last_name: str) -> str:
    if entry.provider_id:
        return hashlib.sha256(canonical_json(["pid", entry.provider_id]).encode("utf-8")).hexdigest()[:24]
    key_parts = [first_name.lower(), middle_name.lower(), last_name.lower(), entry.medical_title.upper()]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:24]


def _register_office(
    offices_by_id: dict[str, dict[str, Any]],
    entry: TrilogyProviderEntry,
    *,
    network_org_id: str,
    is_facility: bool,
) -> str:
    office_name = _office_name_for_entry(entry, is_facility=is_facility)
    office_id = _office_identity_key(entry, office_name)
    valid_fac_npi = entry.npi_number if is_facility and is_valid_npi(entry.npi_number) else ""
    existing = offices_by_id.get(office_id)
    if existing is None:
        offices_by_id[office_id] = {
            "OfficeId": office_id,
            "OfficeName": office_name,
            "Address1": entry.address,
            "Address2": "",
            "City": entry.city,
            "State": entry.state,
            "Zip": entry.postal_code,
            "County": entry.county_name,
            "ContactPhone": entry.phone,
            "Email": entry.email,
            "WebsiteUrl": entry.website_url,
            "Latitude": entry.latitude,
            "Longitude": entry.longitude,
            "IsVirtual": entry.query_type == "virtual_care",
            "IsFacility": is_facility,
            "FacilityNpi": valid_fac_npi,
            "ProviderIds": {pid for pid in (entry.provider_id, entry.p_id) if pid and is_facility},
            "NetworkOrgIds": {network_org_id},
            "Specialties": set(entry.specialties) if is_facility else set(),
        }
        return office_id
    existing["NetworkOrgIds"].add(network_org_id)
    if is_facility:
        existing["IsFacility"] = True
        existing["Specialties"].update(entry.specialties)
        if valid_fac_npi and not existing["FacilityNpi"]:
            existing["FacilityNpi"] = valid_fac_npi
        for pid in (entry.provider_id, entry.p_id):
            if pid:
                existing["ProviderIds"].add(pid)
    for field_name, incoming in (
        ("ContactPhone", entry.phone),
        ("Email", entry.email),
        ("WebsiteUrl", entry.website_url),
        ("County", entry.county_name),
        ("Latitude", entry.latitude),
        ("Longitude", entry.longitude),
    ):
        if not existing[field_name] and incoming:
            existing[field_name] = incoming
    if entry.query_type == "virtual_care":
        existing["IsVirtual"] = True
    return office_id


def _new_clinician_record(
    provider_key: str,
    entry: TrilogyProviderEntry,
    name_parts: tuple[str, str, str],
    network_org_id: str,
    valid_source_npi: str,
) -> dict[str, Any]:
    first_name, middle_name, last_name = name_parts
    return {
        "ProviderId": provider_key,
        "ProviderFirstName": first_name,
        "ProviderMiddleName": middle_name,
        "ProviderLastName": last_name,
        "ProviderSex": entry.gender,
        "HasStableProviderId": bool(entry.provider_id),
        "SourceNpi": valid_source_npi,
        "SourceNpiConflict": False,
        "SourceProviderIds": {pid for pid in (entry.provider_id, entry.p_id) if pid},
        "MedicalTitles": {entry.medical_title} if entry.medical_title else set(),
        "IsBoardCertified": entry.is_board_certified,
        "Languages": {lang for lang in (entry.primary_language, entry.secondary_language) if lang},
        "Specialties": set(entry.specialties),
        "NetworkOrgIds": {network_org_id},
        "AcceptingByNetwork": (
            {network_org_id: entry.accepting_new_patients} if entry.accepting_new_patients is not None else {}
        ),
        "ContactPhone": entry.phone,
        "Email": entry.email,
    }


def _is_pair_clinician_compatible(existing_map: dict[str, Any], incoming_map: dict[str, Any]) -> bool:
    left_name = prepare_medical_clinician_name(existing_map)
    right_name = prepare_medical_clinician_name(incoming_map)
    if not left_name.surname or not right_name.surname:
        return False
    if not is_surname_group_compatible([left_name, right_name]):
        return False
    sexes = {
        _GENDER_BY_LABEL.get((clinician_map.get("ProviderSex") or "").strip().casefold(), "")
        for clinician_map in (existing_map, incoming_map)
    }
    sexes.discard("")
    if len(sexes) > 1:
        return False
    left_given, right_given = left_name.given_tokens, right_name.given_tokens
    if not left_given and not right_given:
        return True
    if not left_given or not right_given:
        return False
    return is_given_sequence_compatible(left_given, right_given[:1], right_given[1:]) or is_given_sequence_compatible(
        right_given, left_given[:1], left_given[1:]
    )


def _split_clinician_key(
    base_provider_key: str,
    name_parts: tuple[str, str, str],
    gender: str,
    existing_keys: set[str],
) -> str:
    first_name, middle_name, last_name = name_parts
    key_parts = [
        "split",
        base_provider_key,
        first_name.lower(),
        middle_name.lower(),
        last_name.lower(),
        gender.upper(),
    ]
    candidate = hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:24]
    suffix = 1
    while candidate in existing_keys:
        candidate = hashlib.sha256(canonical_json([*key_parts, suffix]).encode("utf-8")).hexdigest()[:24]
        suffix += 1
    return candidate


def _resolve_office_clinician_key(
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]],
    keys_by_office_base: dict[tuple[str, str], list[str]],
    office_id: str,
    base_provider_key: str,
    entry: TrilogyProviderEntry,
    name_parts: tuple[str, str, str],
) -> tuple[str, bool]:
    office_base = (office_id, base_provider_key)
    candidate_keys = keys_by_office_base.get(office_base, [])
    if not candidate_keys:
        keys_by_office_base[office_base] = [base_provider_key]
        return base_provider_key, False
    incoming_by_field = {
        "ProviderFirstName": name_parts[0],
        "ProviderMiddleName": name_parts[1],
        "ProviderLastName": name_parts[2],
        "ProviderSex": entry.gender,
    }
    for existing_key in candidate_keys:
        _state_code, existing_map = clinician_by_pair[(office_id, existing_key)]
        if _is_pair_clinician_compatible(existing_map, incoming_by_field):
            return existing_key, len(candidate_keys) > 1
    for existing_key in candidate_keys:
        clinician_by_pair[(office_id, existing_key)][1]["HasStableProviderId"] = False
    existing_office_keys = {key for oid, key in clinician_by_pair if oid == office_id}
    split_key = _split_clinician_key(base_provider_key, name_parts, entry.gender, existing_office_keys)
    candidate_keys.append(split_key)
    return split_key, True


def _merge_clinician_entry(
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]],
    office_id: str,
    provider_key: str,
    entry: TrilogyProviderEntry,
    name_parts: tuple[str, str, str],
    network_org_id: str,
    *,
    is_split_collision: bool = False,
) -> None:
    pair = (office_id, provider_key)
    valid_source_npi = entry.npi_number if is_valid_npi(entry.npi_number) else ""
    existing = clinician_by_pair.get(pair)
    if existing is None:
        new_record = _new_clinician_record(provider_key, entry, name_parts, network_org_id, valid_source_npi)
        if is_split_collision:
            new_record["HasStableProviderId"] = False
        clinician_by_pair[pair] = (entry.state, new_record)
        return
    _state_code, clinician_map = existing
    clinician_map["NetworkOrgIds"].add(network_org_id)
    clinician_map["Specialties"].update(entry.specialties)
    if entry.accepting_new_patients is not None:
        clinician_map["AcceptingByNetwork"][network_org_id] = entry.accepting_new_patients
    if entry.provider_id and not is_split_collision:
        clinician_map["HasStableProviderId"] = True
    if valid_source_npi and not clinician_map["SourceNpiConflict"]:
        if not clinician_map["SourceNpi"]:
            clinician_map["SourceNpi"] = valid_source_npi
        elif clinician_map["SourceNpi"] != valid_source_npi:
            clinician_map["SourceNpi"] = ""
            clinician_map["SourceNpiConflict"] = True
    for key_name, incoming in (
        ("ProviderSex", entry.gender),
        ("ProviderMiddleName", name_parts[1]),
        ("ContactPhone", entry.phone),
        ("Email", entry.email),
    ):
        if incoming and not clinician_map[key_name]:
            clinician_map[key_name] = incoming
    if entry.medical_title:
        clinician_map["MedicalTitles"].add(entry.medical_title)
    if entry.is_board_certified:
        clinician_map["IsBoardCertified"] = True
    clinician_map["Languages"].update(lang for lang in (entry.primary_language, entry.secondary_language) if lang)
    clinician_map["SourceProviderIds"].update(pid for pid in (entry.provider_id, entry.p_id) if pid)


def extract_roster_index(raw_entries: Iterable[TrilogyProviderEntry]) -> TrilogyRosterIndex:
    """Deduplicate offices and clinicians across specialties and networks while keeping membership."""
    offices_by_id: dict[str, dict[str, Any]] = {}
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}
    keys_by_office_base: dict[tuple[str, str], list[str]] = {}
    offices_with_clinicians: set[str] = set()
    raw_entries_seen = 0
    inactive_skipped = 0

    for entry in raw_entries:
        raw_entries_seen += 1
        if is_inactive_provider_status(entry.provider_status):
            inactive_skipped += 1
            continue
        network_org_id = network_spec_for_owner(entry.owner_id).network_org_id
        is_facility = is_facility_entry(entry)
        office_id = _register_office(offices_by_id, entry, network_org_id=network_org_id, is_facility=is_facility)
        if is_facility:
            continue
        name_parts = _clinician_name_parts(entry)
        if not name_parts[2]:
            continue
        base_provider_key = _clinician_identity_key(entry, *name_parts)
        provider_key, is_split_collision = _resolve_office_clinician_key(
            clinician_by_pair, keys_by_office_base, office_id, base_provider_key, entry, name_parts
        )
        offices_with_clinicians.add(office_id)
        _merge_clinician_entry(
            clinician_by_pair,
            office_id,
            provider_key,
            entry,
            name_parts,
            network_org_id,
            is_split_collision=is_split_collision,
        )

    ordered_clinicians = tuple(
        (office_id, provider_key, state_code, clinician_map)
        for (office_id, provider_key), (state_code, clinician_map) in sorted(clinician_by_pair.items())
    )
    unresolved_entries = tuple(
        entry_tuple
        for entry_tuple in ordered_clinicians
        if entry_tuple[3].get("SourceNpiConflict") or not entry_tuple[3].get("SourceNpi")
    )
    return TrilogyRosterIndex(
        offices_by_id=offices_by_id,
        clinician_entries=ordered_clinicians,
        unresolved_clinician_entries=unresolved_entries,
        raw_entries_seen=raw_entries_seen,
        inactive_entries_skipped=inactive_skipped,
        clinician_office_pairs=len(ordered_clinicians),
        facility_only_offices=len(offices_by_id) - len(offices_with_clinicians),
    )


def build_payer_organization() -> dict[str, Any]:
    """Emit the managing Trilogy Health Solutions payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": PAYER_ORG_NAME,
    }


def build_network_organization(network_spec: TrilogyNetworkSpec) -> dict[str, Any]:
    """Emit one canonical Plan-Net Network Organization for an official Trilogy network."""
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


def _specialty_codings(specialties: set[str]) -> list[dict[str, Any]]:
    concepts: list[dict[str, Any]] = []
    for raw_spec in sorted(specialties):
        if not raw_spec:
            continue
        nucc = _NUCC_BY_SPECIALTY.get(raw_spec.upper())
        codings: list[dict[str, str]] = []
        if nucc is not None:
            codings.append({"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]})
        codings.append({"system": _SPECIALTY_SYSTEM, "code": raw_spec, "display": raw_spec})
        concepts.append({"coding": codings, "text": nucc[1] if nucc is not None else raw_spec})
    return concepts


def _office_telecom(office_by_field: dict[str, Any]) -> list[dict[str, str]]:
    telecoms: list[dict[str, str]] = []
    if phone := office_by_field.get("ContactPhone"):
        telecoms.append({"system": "phone", "value": phone})
    if email := office_by_field.get("Email"):
        telecoms.append({"system": "email", "value": email})
    if website := office_by_field.get("WebsiteUrl"):
        telecoms.append({"system": "url", "value": website})
    return telecoms


def _build_address(office_by_field: dict[str, Any]) -> dict[str, Any] | None:
    line_1 = office_by_field.get("Address1") or ""
    line_2 = office_by_field.get("Address2") or ""
    lines = [line for line in (line_1, line_2) if line]
    city = office_by_field.get("City") or ""
    state = office_by_field.get("State") or ""
    postal = office_by_field.get("Zip") or ""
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
        "name": office_by_field.get("OfficeName") or f"Trilogy Office {office_id}",
        "managingOrganization": {"reference": f"Organization/{org_id}"},
    }
    if office_by_field.get("IsVirtual"):
        location_by_field["type"] = [{"coding": [{"system": _V3_ROLE_CODE_CS, "code": "VI", "display": "Virtual"}]}]
    if address_by_field := _build_address(office_by_field):
        location_by_field["address"] = address_by_field
    if telecoms := _office_telecom(office_by_field):
        location_by_field["telecom"] = telecoms
    lat, lon = office_by_field.get("Latitude"), office_by_field.get("Longitude")
    if lat is not None and lon is not None:
        location_by_field["position"] = {"longitude": lon, "latitude": lat}
    return location_by_field


def _build_office_org_and_affiliation(
    office_by_field: dict[str, Any],
    org_id: str,
    location_by_field: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    office_id = office_by_field["OfficeId"]
    identifiers: list[dict[str, str]] = []
    if fac_npi := office_by_field.get("FacilityNpi"):
        identifiers.append({"system": _NPI_SYSTEM, "value": fac_npi})
    identifiers.append({"system": _OFFICE_SYSTEM, "value": office_id})
    for pid in sorted(office_by_field.get("ProviderIds") or ()):
        identifiers.append({"system": _PROVIDER_SYSTEM, "value": pid})
    org_by_field: dict[str, Any] = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "identifier": identifiers,
        "type": [{"coding": [{"system": _HL7_ORG_TYPE_CS, "code": "prov"}]}],
        "name": location_by_field["name"],
    }
    if address_by_field := location_by_field.get("address"):
        org_by_field["address"] = [address_by_field]
    if telecoms := location_by_field.get("telecom"):
        org_by_field["telecom"] = telecoms

    affiliation_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, location_by_field["id"]),
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "organization": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "participatingOrganization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{location_by_field['id']}"}],
        "network": [{"reference": f"Organization/{net_id}"} for net_id in sorted(office_by_field["NetworkOrgIds"])],
    }
    if specialties := _specialty_codings(office_by_field.get("Specialties") or set()):
        affiliation_by_field["specialty"] = specialties
    return org_by_field, affiliation_by_field


def _parsed_human_name(clinician_by_field: dict[str, Any]) -> dict[str, Any]:
    family_tokens = [
        tok.strip(".,") for tok in (clinician_by_field.get("ProviderLastName") or "").split() if tok.strip(".,")
    ]
    given_tokens = [
        tok.strip(".,") for tok in (clinician_by_field.get("ProviderFirstName") or "").split() if tok.strip(".,")
    ]
    middle_tokens = [
        tok.strip(".,") for tok in (clinician_by_field.get("ProviderMiddleName") or "").split() if tok.strip(".,")
    ]
    given_tokens.extend(middle_tokens)
    suffixes: list[str] = []
    while len(family_tokens) > 1 and family_tokens[-1].upper() in _SUFFIX_TOKENS:
        suffixes.insert(0, family_tokens.pop())
    family = " ".join(family_tokens)
    if not family and given_tokens:
        family = given_tokens.pop()
    require(bool(family), "trilogy_directory_clinician_name_missing")
    name_by_field: dict[str, Any] = {"family": family}
    if given_tokens:
        name_by_field["given"] = given_tokens
    if suffixes:
        name_by_field["suffix"] = suffixes
    return name_by_field


def _practitioner_id(provider_key: str, valid_npi: str | None) -> str:
    if valid_npi:
        return f"trilogy-npi-{valid_npi}"
    return f"trilogy-prac-{provider_key}"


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
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "identifier": identifiers,
        "name": [state_by_field["name"]],
    }
    if gender := state_by_field.get("gender"):
        person_by_field["gender"] = gender
    qualifications = [{"code": {"text": title}} for title in sorted(state_by_field["titles"])]
    if state_by_field.get("is_board_certified"):
        qualifications.append({"code": {"text": "Board Certified"}})
    if qualifications:
        person_by_field["qualification"] = qualifications
    languages = sorted(state_by_field["languages"])
    if languages:
        person_by_field["communication"] = [{"text": lang} for lang in languages]
    return person_by_field


def _build_practitioner_role(
    role_id: str,
    prac_id: str,
    org_id: str,
    loc_id: str,
    role_by_field: dict[str, Any],
) -> dict[str, Any]:
    sorted_networks = sorted(role_by_field["network_org_ids"])
    extensions: list[dict[str, Any]] = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": f"Organization/{net_id}"}}
        for net_id in sorted_networks
    ]
    accepting_by_net: dict[str, bool] = role_by_field["accepting_by_network"]
    for net_id in sorted_networks:
        if net_id not in accepting_by_net:
            continue
        accept_code = "newpt" if accepting_by_net[net_id] else "nopt"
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
        "organization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": extensions,
    }
    if specialties := _specialty_codings(role_by_field["specialties"]):
        resource_by_field["specialty"] = specialties
    telecoms: list[dict[str, str]] = []
    if phone := role_by_field.get("phone"):
        telecoms.append({"system": "phone", "value": phone})
    if email := role_by_field.get("email"):
        telecoms.append({"system": "email", "value": email})
    if telecoms:
        resource_by_field["telecom"] = telecoms
    return resource_by_field


def _collect_office_resources(
    offices_by_id: dict[str, dict[str, Any]],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, tuple[str, str]]]:
    locations_by_id: dict[str, dict[str, Any]] = {}
    organizations_by_id: dict[str, dict[str, Any]] = {PAYER_ORG_ID: build_payer_organization()}
    for spec in NETWORK_SPECS:
        organizations_by_id[spec.network_org_id] = build_network_organization(spec)
    affiliations_by_id: dict[str, dict[str, Any]] = {}
    refs_by_office: dict[str, tuple[str, str]] = {}

    for office_id in sorted(offices_by_id):
        office_by_field = offices_by_id[office_id]
        org_id = _hashed_id("org", office_id)
        location_by_field = _build_location(office_by_field, org_id)
        office_org, affiliation = _build_office_org_and_affiliation(office_by_field, org_id, location_by_field)
        locations_by_id[location_by_field["id"]] = location_by_field
        organizations_by_id[office_org["id"]] = office_org
        affiliations_by_id[affiliation["id"]] = affiliation
        refs_by_office[office_id] = (location_by_field["id"], office_org["id"])

    return locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office


def _merge_practitioner_state(
    prac_by_key: dict[tuple[str, str | None], dict[str, Any]],
    prac_key: tuple[str, str | None],
    provider_key: str,
    clinician_by_field: dict[str, Any],
) -> None:
    gender_code = _GENDER_BY_LABEL.get((clinician_by_field.get("ProviderSex") or "").strip().casefold(), "")
    if prac_key not in prac_by_key:
        prac_by_key[prac_key] = {
            "name": _parsed_human_name(clinician_by_field),
            "provider_ids": set(),
            "titles": set(),
            "languages": set(),
            "gender": gender_code,
            "is_board_certified": False,
        }
    state_map = prac_by_key[prac_key]
    state_map["provider_ids"].add(provider_key)
    state_map["provider_ids"].update(clinician_by_field.get("SourceProviderIds") or ())
    state_map["titles"].update(clinician_by_field.get("MedicalTitles") or ())
    state_map["languages"].update(clinician_by_field.get("Languages") or ())
    if gender_code and not state_map["gender"]:
        state_map["gender"] = gender_code
    if clinician_by_field.get("IsBoardCertified"):
        state_map["is_board_certified"] = True


def _is_clinician_group_compatible(clinician_maps: list[dict[str, Any]]) -> bool:
    prepared_names = [prepare_medical_clinician_name(clinician_map) for clinician_map in clinician_maps]
    if any(not name.surname or not name.given_tokens for name in prepared_names):
        return False
    if not is_surname_group_compatible(prepared_names):
        return False
    sexes = {
        _GENDER_BY_LABEL.get((clinician_map.get("ProviderSex") or "").strip().casefold(), "")
        for clinician_map in clinician_maps
    }
    sexes.discard("")
    if len(sexes) > 1:
        return False
    for left_name, right_name in combinations(prepared_names, 2):
        left_given, right_given = left_name.given_tokens, right_name.given_tokens
        is_compatible = is_given_sequence_compatible(
            left_given, right_given[:1], right_given[1:]
        ) or is_given_sequence_compatible(right_given, left_given[:1], left_given[1:])
        if not is_compatible:
            return False
    return True


def _effective_npi_resolutions(
    roster: TrilogyRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
) -> tuple[dict[tuple[str, str], str], set[tuple[str, str]]]:
    effective_by_pair: dict[tuple[str, str], str] = {}
    entries_by_provider_key: dict[str, list[tuple[tuple[str, str], dict[str, Any]]]] = defaultdict(list)
    for office_id, provider_key, _state_code, clinician_by_field in roster.clinician_entries:
        pair = (office_id, provider_key)
        has_source_conflict = bool(clinician_by_field.get("SourceNpiConflict"))
        source_npi = "" if has_source_conflict else (clinician_by_field.get("SourceNpi") or "")
        candidate = source_npi if is_valid_npi(source_npi) else npi_by_pair.get(pair)
        if candidate and is_valid_npi(candidate):
            effective_by_pair[pair] = candidate
        if clinician_by_field.get("HasStableProviderId"):
            entries_by_provider_key[provider_key].append((pair, clinician_by_field))

    reused_pairs: set[tuple[str, str]] = set()
    for group in entries_by_provider_key.values():
        if len(group) < 2 or any(cmap.get("SourceNpiConflict") for _pair, cmap in group):
            continue
        distinct_npis = {effective_by_pair[pair] for pair, _cmap in group if pair in effective_by_pair}
        if len(distinct_npis) != 1:
            continue
        if not _is_clinician_group_compatible([cmap for _pair, cmap in group]):
            continue
        shared_npi = next(iter(distinct_npis))
        for pair, _cmap in group:
            if pair not in effective_by_pair:
                effective_by_pair[pair] = shared_npi
                reused_pairs.add(pair)
    return effective_by_pair, reused_pairs


def _collect_clinician_resources(
    roster: TrilogyRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    refs_by_office: dict[str, tuple[str, str]],
    stats_by_name: Counter[str],
) -> tuple[dict[tuple[str, str | None], dict[str, Any]], dict[tuple[str, str, str], dict[str, Any]]]:
    prac_by_key: dict[tuple[str, str | None], dict[str, Any]] = {}
    role_by_triple: dict[tuple[str, str, str], dict[str, Any]] = {}
    effective_by_pair, _reused_pairs = _effective_npi_resolutions(roster, npi_by_pair)

    for office_id, provider_key, _state_code, clinician_by_field in roster.clinician_entries:
        loc_id, org_id = refs_by_office[office_id]
        office_by_field = roster.offices_by_id[office_id]
        valid_npi = effective_by_pair.get((office_id, provider_key))
        if valid_npi:
            stats_by_name["clinician_offices_with_npi"] += 1
        else:
            stats_by_name["clinician_offices_without_npi"] += 1

        prac_id = _practitioner_id(provider_key, valid_npi)
        _merge_practitioner_state(prac_by_key, (prac_id, valid_npi), provider_key, clinician_by_field)

        role_key = (prac_id, org_id, loc_id)
        if role_key not in role_by_triple:
            role_by_triple[role_key] = {
                "network_org_ids": set(),
                "accepting_by_network": {},
                "specialties": set(),
                "phone": clinician_by_field.get("ContactPhone") or office_by_field.get("ContactPhone") or "",
                "email": clinician_by_field.get("Email") or office_by_field.get("Email") or "",
            }
        role_map = role_by_triple[role_key]
        role_map["network_org_ids"].update(clinician_by_field["NetworkOrgIds"])
        role_map["specialties"].update(clinician_by_field["Specialties"])
        role_map["accepting_by_network"].update(clinician_by_field["AcceptingByNetwork"])
        if not role_map["phone"]:
            role_map["phone"] = clinician_by_field.get("ContactPhone") or office_by_field.get("ContactPhone") or ""
        if not role_map["email"]:
            role_map["email"] = clinician_by_field.get("Email") or office_by_field.get("Email") or ""

    return prac_by_key, role_by_triple


def iter_normalized_resources(
    roster: TrilogyRosterIndex,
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
        except Exception:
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
        with contextlib.suppress(OSError):
            gz_handle.close()
        if underlying is not None and not underlying.closed:
            with contextlib.suppress(OSError):
                underlying.close()
    for leftover_path in temp_paths_by_family.values():
        with contextlib.suppress(OSError):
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
        temp_paths_by_family.pop(family, None)
        outputs_by_family[family] = {
            "filename": final_name,
            "count": counts_by_family[family],
            "sha256": digests_by_family[family].hexdigest(),
            "compressed_bytes": final_path.stat().st_size,
        }
    return outputs_by_family


def _count_npi_resolution_tiers(
    roster: TrilogyRosterIndex,
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]],
    reused_pairs: set[tuple[str, str]],
) -> dict[str, int]:
    tier_counts: Counter[str] = Counter()
    for office_id, provider_key, _state_code, clinician_by_field in roster.clinician_entries:
        pair = (office_id, provider_key)
        if not clinician_by_field.get("SourceNpiConflict") and is_valid_npi(clinician_by_field.get("SourceNpi")):
            tier_counts["source_npi"] += 1
        elif pair in reused_pairs:
            tier_counts["tier_4_provider_id"] += 1
        else:
            tier_counts[resolutions_by_pair.get(pair, (None, "unmatched"))[1]] += 1
    return dict(sorted(tier_counts.items()))


def write_normalized_families(
    normalized_dir: Path,
    roster: TrilogyRosterIndex,
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]],
) -> TrilogyNormalizationSummary:
    """Write sorted gzipped NDJSON per Plan-Net M5 family with SHA-256 digests."""
    _directory(normalized_dir)
    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items() if npi}
    _effective_by_pair, reused_pairs = _effective_npi_resolutions(roster, npi_by_pair)
    npi_resolution_by_tier = _count_npi_resolution_tiers(roster, resolutions_by_pair, reused_pairs)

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

    observed_networks = sorted(
        {net_id for office_map in roster.offices_by_id.values() for net_id in office_map["NetworkOrgIds"]}
    )
    return TrilogyNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        total_offices=len(roster.offices_by_id),
        facility_only_offices=roster.facility_only_offices,
        clinician_office_pairs=roster.clinician_office_pairs,
        clinician_offices_with_npi=stats_by_name["clinician_offices_with_npi"],
        clinician_offices_without_npi=stats_by_name["clinician_offices_without_npi"],
        npi_resolution_by_tier=npi_resolution_by_tier,
        networks_observed=tuple(observed_networks),
    )

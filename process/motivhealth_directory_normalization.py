# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize validated multi-network MotivHealth snapshots into Plan-Net M5 FHIR resources."""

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

from process.motivhealth_directory_contract import (
    NETWORK_SPECS,
    ORG_NAME,
    PAYER_ORG_ID,
    RESOURCE_TYPES,
    MotivHealthAddress,
    MotivHealthFacilityEntry,
    MotivHealthNetworkSpec,
    MotivHealthParsedSnapshot,
    MotivHealthProviderEntry,
    MotivHealthSpecialty,
    is_valid_nucc_code,
    network_spec_for_code,
    normalize_key_text,
    postal_zip5,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_ACCESSIBILITY_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AccessibilityCS"
_ROLE_CODE_CS = "http://terminology.hl7.org/CodeSystem/practitioner-role"
_V3_ROLE_CODE_CS = "http://terminology.hl7.org/CodeSystem/v3-RoleCode"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_CODE_SYSTEM = "urn:motivhealth:network-code"
_PROVIDER_SYSTEM = "urn:motivhealth:provider"
_FACILITY_SYSTEM = "urn:motivhealth:facility"
_SPECIALTY_SYSTEM = "urn:motivhealth:specialty"
_FACILITY_TYPE_SYSTEM = "urn:motivhealth:facility-type"

_GENDER_BY_LABEL = {"male": "male", "m": "male", "female": "female", "f": "female"}
_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_CREDENTIAL_TOKENS = frozenset(
    {
        "ACMHC",
        "APRN",
        "AUD",
        "BCBA",
        "CCC-A",
        "CMHC",
        "CNM",
        "CRNA",
        "CSW",
        "DC",
        "DDS",
        "DMD",
        "DNP",
        "DO",
        "DPM",
        "DPT",
        "FNP",
        "LAC",
        "LCS",
        "LCSW",
        "LMFT",
        "LPC",
        "MD",
        "MFT",
        "NNP",
        "NP",
        "OD",
        "OT",
        "PA",
        "PA-C",
        "PAC",
        "PHD",
        "PMHNP",
        "PSYD",
        "PT",
        "RD",
        "RN",
        "SLP",
        "SP",
    }
)


@dataclass(frozen=True)
class MotivHealthNormalizationSummary:
    """Verified per-family NDJSON output metadata and multi-network normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    practitioners_with_npi: int
    practitioners_without_npi: int
    facilities_with_npi: int
    facilities_without_npi: int
    networks_emitted: tuple[str, ...]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json([kind, *keys]).encode("utf-8")).hexdigest()[:32]
    return f"motivhealth-{kind}-{digest}"


def build_payer_organization() -> dict[str, Any]:
    """Emit the managing MotivHealth Insurance Company payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": ORG_NAME,
    }


def build_network_organization(network_spec: MotivHealthNetworkSpec) -> dict[str, Any]:
    """Emit one canonical Plan-Net Network Organization linked to the MotivHealth payer."""
    return {
        "resourceType": "Organization",
        "id": network_spec.network_org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_CODE_SYSTEM, "value": network_spec.network_code}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "name": network_spec.display_name,
    }


def _extract_trailing_tokens(
    tokens: list[str],
    suffixes: list[str],
    credentials: list[str],
    *,
    include_credentials: bool,
) -> None:
    while len(tokens) > 1:
        tail = tokens[-1].strip(".,").upper()
        if include_credentials and tail in _CREDENTIAL_TOKENS:
            credentials.insert(0, tail)
            tokens.pop()
            continue
        if tail in _SUFFIX_TOKENS:
            suffixes.insert(0, tail)
            tokens.pop()
            continue
        break


def parse_clinician_name(raw_name: str) -> tuple[str, list[str], list[str], list[str]]:
    """Parse MotivHealth 'First [Middle] Last, Credential' names into FHIR HumanName parts."""
    cleaned = " ".join((raw_name or "").replace("\xa0", " ").split())
    if not cleaned:
        return "", [], [], []
    suffixes: list[str] = []
    credentials: list[str] = []
    has_comma = "," in cleaned
    if has_comma:
        name_head, qualifier_tail = cleaned.split(",", 1)
        name_tokens = [tok.strip(".,") for tok in name_head.split() if tok.strip(".,")]
        for raw_segment in qualifier_tail.split(","):
            segment = raw_segment.strip(" .")
            if not segment:
                continue
            if segment.upper() in _SUFFIX_TOKENS:
                suffixes.append(segment.upper())
            else:
                credentials.append(segment)
    else:
        name_tokens = [tok.strip(".,") for tok in cleaned.split() if tok.strip(".,")]
    _extract_trailing_tokens(name_tokens, suffixes, credentials, include_credentials=not has_comma)
    if not name_tokens:
        return cleaned, [], suffixes, credentials
    if len(name_tokens) == 1:
        return name_tokens[0], [], suffixes, credentials
    return name_tokens[-1], name_tokens[:-1], suffixes, credentials


def _is_virtual_address(address: MotivHealthAddress, is_telehealth: bool | None = None) -> bool:
    has_telehealth_street = address.street.strip().upper() == "TELEHEALTH"
    has_physical_parts = bool(address.city or address.state or address.postal_code)
    if has_telehealth_street and not has_physical_parts:
        return True
    return bool(is_telehealth and not address.street and not has_physical_parts)


def _location_key(display_name: str, address: MotivHealthAddress, *, is_virtual: bool) -> tuple[str, ...]:
    if is_virtual:
        phone_digits = re.sub(r"\D", "", address.phone)
        return ("VIRTUAL", normalize_key_text(display_name), phone_digits)
    return (
        normalize_key_text(display_name),
        normalize_key_text(address.street),
        normalize_key_text(address.city),
        address.state.upper(),
        postal_zip5(address.postal_code),
    )


def _facility_identity_tuple(entry: MotivHealthFacilityEntry) -> tuple[str, ...]:
    return (
        normalize_key_text(entry.name),
        normalize_key_text(entry.address.street),
        normalize_key_text(entry.address.city),
        entry.address.state.upper(),
        postal_zip5(entry.address.postal_code),
    )


@dataclass(frozen=True)
class _LocationObservation:
    """Normalized fields observed for a practice or facility Location resource."""

    loc_id: str
    display_name: str
    address: MotivHealthAddress
    county: str
    is_virtual: bool
    is_ada_compliant: bool | None
    managing_org_id: str
    is_facility_owner: bool


@dataclass(frozen=True)
class _OrgObservation:
    """Normalized fields observed for a facility or practice group Organization resource."""

    org_id: str
    name: str
    org_type_code: str
    address: MotivHealthAddress
    county: str
    loc_id: str
    network_org_id: str
    facility_id: str = ""
    specialties: tuple[MotivHealthSpecialty, ...] = ()


def _merge_location_state(
    locations_by_id: dict[str, dict[str, Any]],
    observation: _LocationObservation,
) -> None:
    existing_map = locations_by_id.get(observation.loc_id)
    address = observation.address
    if existing_map is None:
        locations_by_id[observation.loc_id] = {
            "id": observation.loc_id,
            "name": observation.display_name,
            "street": address.street,
            "city": address.city,
            "state": address.state,
            "postal_code": address.postal_code,
            "county": observation.county,
            "phone": address.phone,
            "latitude": address.latitude,
            "longitude": address.longitude,
            "is_virtual": observation.is_virtual,
            "is_ada_compliant": bool(observation.is_ada_compliant),
            "managing_org_id": observation.managing_org_id,
            "has_facility_owner": observation.is_facility_owner,
        }
        return
    for field_name, incoming in (
        ("name", observation.display_name),
        ("street", address.street),
        ("city", address.city),
        ("state", address.state),
        ("postal_code", address.postal_code),
        ("county", observation.county),
        ("phone", address.phone),
    ):
        if not existing_map[field_name] and incoming:
            existing_map[field_name] = incoming
    if existing_map["latitude"] is None and address.latitude is not None and address.longitude is not None:
        existing_map["latitude"] = address.latitude
        existing_map["longitude"] = address.longitude
    if observation.is_virtual:
        existing_map["is_virtual"] = True
    if observation.is_ada_compliant:
        existing_map["is_ada_compliant"] = True
    if observation.is_facility_owner and not existing_map["has_facility_owner"]:
        existing_map["managing_org_id"] = observation.managing_org_id
        existing_map["has_facility_owner"] = True


def _build_address_map(state_by_field: dict[str, Any]) -> dict[str, Any] | None:
    has_any_field = any(state_by_field[field] for field in ("street", "city", "state", "postal_code", "county"))
    if not has_any_field:
        return None
    address_by_field: dict[str, Any] = {"country": "US"}
    if state_by_field["street"]:
        address_by_field["line"] = [state_by_field["street"]]
    if state_by_field["city"]:
        address_by_field["city"] = state_by_field["city"]
    if state_by_field["state"]:
        address_by_field["state"] = state_by_field["state"]
    if state_by_field["postal_code"]:
        address_by_field["postalCode"] = state_by_field["postal_code"]
    if state_by_field["county"]:
        address_by_field["district"] = state_by_field["county"]
    return address_by_field


def _build_location_resource(state_by_field: dict[str, Any]) -> dict[str, Any]:
    resource_by_field: dict[str, Any] = {
        "resourceType": "Location",
        "id": state_by_field["id"],
        "status": "active",
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "name": state_by_field["name"] or state_by_field["street"] or "MotivHealth Office",
    }
    if state_by_field["is_virtual"]:
        resource_by_field["type"] = [{"coding": [{"system": _V3_ROLE_CODE_CS, "code": "VI", "display": "Virtual"}]}]
    if address_by_field := _build_address_map(state_by_field):
        resource_by_field["address"] = address_by_field
    if state_by_field["phone"]:
        resource_by_field["telecom"] = [{"system": "phone", "value": state_by_field["phone"]}]
    if state_by_field["latitude"] is not None and state_by_field["longitude"] is not None:
        resource_by_field["position"] = {
            "latitude": state_by_field["latitude"],
            "longitude": state_by_field["longitude"],
        }
    if state_by_field["is_ada_compliant"]:
        resource_by_field["extension"] = [
            {
                "url": _PLAN_NET + "accessibility",
                "valueCodeableConcept": {
                    "coding": [{"system": _ACCESSIBILITY_CS, "code": "handiaccess", "display": "Handicap Accessible"}]
                },
            }
        ]
    if state_by_field["managing_org_id"]:
        resource_by_field["managingOrganization"] = {"reference": f"Organization/{state_by_field['managing_org_id']}"}
    return resource_by_field


def _specialty_concepts(
    specialties: set[tuple[str, str]],
    *,
    local_system: str,
) -> list[dict[str, Any]]:
    concepts: list[dict[str, Any]] = []
    for spec_name, taxonomy_code in sorted(specialties):
        codings: list[dict[str, str]] = []
        if is_valid_nucc_code(taxonomy_code):
            nucc_coding_map: dict[str, str] = {"system": _NUCC_SYSTEM, "code": taxonomy_code}
            if spec_name:
                nucc_coding_map["display"] = spec_name
            codings.append(nucc_coding_map)
        if spec_name:
            codings.append({"system": local_system, "code": spec_name, "display": spec_name})
        if codings:
            concepts.append({"coding": codings, "text": spec_name or taxonomy_code})
    return concepts


def _build_org_resource(state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    for npi_val in sorted(state_by_field["npis"]):
        identifiers.append({"system": _NPI_SYSTEM, "value": npi_val})
    for facility_id in sorted(state_by_field["facility_ids"]):
        identifiers.append({"system": _FACILITY_SYSTEM, "value": facility_id})
    resource_by_field: dict[str, Any] = {
        "resourceType": "Organization",
        "id": state_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": state_by_field["org_type_code"]}]}],
        "name": state_by_field["name"],
    }
    if identifiers:
        resource_by_field["identifier"] = identifiers
    if address_by_field := _build_address_map(state_by_field):
        resource_by_field["address"] = [address_by_field]
    if state_by_field["phone"]:
        resource_by_field["telecom"] = [{"system": "phone", "value": state_by_field["phone"]}]
    return resource_by_field


def _build_organization_affiliation(org_state_by_field: dict[str, Any]) -> dict[str, Any]:
    aff_id = _hashed_id("aff", org_state_by_field["id"])
    resource_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": aff_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "participatingOrganization": {"reference": f"Organization/{org_state_by_field['id']}"},
        "organization": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "network": [
            {"reference": f"Organization/{net_org_id}"} for net_org_id in sorted(org_state_by_field["network_org_ids"])
        ],
        "location": [{"reference": f"Location/{loc_id}"} for loc_id in sorted(org_state_by_field["location_ids"])],
    }
    if specialties := _specialty_concepts(org_state_by_field["specialties"], local_system=_FACILITY_TYPE_SYSTEM):
        resource_by_field["specialty"] = specialties
    return resource_by_field


def _build_practitioner_resource(state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    if state_by_field["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state_by_field["npi"]})
    for prov_id in sorted(state_by_field["provider_ids"]):
        if prov_id != state_by_field["npi"]:
            identifiers.append({"system": _PROVIDER_SYSTEM, "value": prov_id})
    name_by_field: dict[str, Any] = {"family": state_by_field["family"]}
    if state_by_field["given"]:
        name_by_field["given"] = state_by_field["given"]
    if state_by_field["suffixes"]:
        name_by_field["suffix"] = sorted(state_by_field["suffixes"])
    resource_by_field: dict[str, Any] = {
        "resourceType": "Practitioner",
        "id": state_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "name": [name_by_field],
    }
    if identifiers:
        resource_by_field["identifier"] = identifiers
    if state_by_field["gender"]:
        resource_by_field["gender"] = state_by_field["gender"]
    qualifications = [{"code": {"text": qual}} for qual in sorted(state_by_field["qualifications"])]
    if qualifications:
        resource_by_field["qualification"] = qualifications
    if state_by_field["languages"]:
        resource_by_field["communication"] = [{"text": lang} for lang in sorted(state_by_field["languages"])]
    return resource_by_field


def _build_practitioner_role(role_id: str, role_by_field: dict[str, Any]) -> dict[str, Any]:
    sorted_networks = sorted(role_by_field["network_org_ids"])
    extensions: list[dict[str, Any]] = [
        {
            "url": _PLAN_NET + "network-reference",
            "valueReference": {"reference": f"Organization/{net_org_id}"},
        }
        for net_org_id in sorted_networks
    ]
    accepting_by_network = role_by_field["accepting_by_network"]
    for net_org_id in sorted_networks:
        if net_org_id not in accepting_by_network:
            continue
        accept_code = "newpt" if accepting_by_network[net_org_id] else "nopt"
        extensions.append(
            {
                "url": _PLAN_NET + "newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {"coding": [{"system": _ACCEPTING_CS, "code": accept_code}]},
                    },
                    {"url": "fromNetwork", "valueReference": {"reference": f"Organization/{net_org_id}"}},
                ],
            }
        )
    resource_by_field: dict[str, Any] = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "practitioner": {"reference": f"Practitioner/{role_by_field['practitioner_id']}"},
        "organization": {"reference": f"Organization/{role_by_field['org_id']}"},
        "location": [{"reference": f"Location/{role_by_field['location_id']}"}],
        "extension": extensions,
    }
    if role_by_field["is_primary_care"]:
        resource_by_field["code"] = [
            {"coding": [{"system": _ROLE_CODE_CS, "code": "doctor", "display": "Primary Care Provider"}]}
        ]
    if specialties := _specialty_concepts(role_by_field["specialties"], local_system=_SPECIALTY_SYSTEM):
        resource_by_field["specialty"] = specialties
    if role_by_field["phone"]:
        resource_by_field["telecom"] = [{"system": "phone", "value": role_by_field["phone"]}]
    return resource_by_field


def _register_org_state(
    orgs_by_id: dict[str, dict[str, Any]],
    observation: _OrgObservation,
) -> None:
    existing_map = orgs_by_id.get(observation.org_id)
    address = observation.address
    if existing_map is None:
        existing_map = {
            "id": observation.org_id,
            "name": observation.name,
            "org_type_code": observation.org_type_code,
            "npis": set(),
            "facility_ids": set(),
            "location_ids": set(),
            "network_org_ids": set(),
            "specialties": set(),
            "street": address.street,
            "city": address.city,
            "state": address.state,
            "postal_code": address.postal_code,
            "county": observation.county,
            "phone": address.phone,
        }
        orgs_by_id[observation.org_id] = existing_map
    for field_name, incoming in (
        ("name", observation.name),
        ("street", address.street),
        ("city", address.city),
        ("state", address.state),
        ("postal_code", address.postal_code),
        ("county", observation.county),
        ("phone", address.phone),
    ):
        if not existing_map[field_name] and incoming:
            existing_map[field_name] = incoming
    if observation.facility_id:
        if is_valid_npi(observation.facility_id):
            existing_map["npis"].add(observation.facility_id)
        else:
            existing_map["facility_ids"].add(observation.facility_id)
    existing_map["location_ids"].add(observation.loc_id)
    existing_map["network_org_ids"].add(observation.network_org_id)
    for spec in observation.specialties:
        existing_map["specialties"].add((spec.name, spec.taxonomy_code))


def _collect_facilities(
    facilities: tuple[MotivHealthFacilityEntry, ...],
    locations_by_id: dict[str, dict[str, Any]],
    orgs_by_id: dict[str, dict[str, Any]],
) -> None:
    for entry in facilities:
        network_org_id = network_spec_for_code(entry.network_code).network_org_id
        is_virtual = _is_virtual_address(entry.address)
        loc_id = _hashed_id("loc", *_location_key(entry.name, entry.address, is_virtual=is_virtual))
        org_id = _hashed_id("fac", *_facility_identity_tuple(entry))
        _merge_location_state(
            locations_by_id,
            _LocationObservation(
                loc_id=loc_id,
                display_name=entry.name,
                address=entry.address,
                county=entry.county,
                is_virtual=is_virtual,
                is_ada_compliant=entry.is_ada_compliant,
                managing_org_id=org_id,
                is_facility_owner=True,
            ),
        )
        _register_org_state(
            orgs_by_id,
            _OrgObservation(
                org_id=org_id,
                name=entry.name,
                org_type_code="fac",
                address=entry.address,
                county=entry.county,
                loc_id=loc_id,
                network_org_id=network_org_id,
                facility_id=entry.facility_id,
                specialties=entry.facility_types,
            ),
        )


def _practitioner_identity(
    entry: MotivHealthProviderEntry,
    family: str,
    given_list: list[str],
    *,
    loc_id: str,
) -> tuple[str, str]:
    if is_valid_npi(entry.provider_id):
        return f"motivhealth-npi-{entry.provider_id}", entry.provider_id
    fallback_token = entry.provider_id if entry.provider_id and entry.provider_id != "0" else ""
    if fallback_token:
        return _hashed_id("prac", fallback_token), ""
    name_key = normalize_key_text(f"{family} {' '.join(given_list)}")
    return _hashed_id("prac", name_key, loc_id), ""


def _practice_display_name(entry: MotivHealthProviderEntry, family: str, given_list: list[str]) -> str:
    if entry.office_name:
        return entry.office_name
    if entry.address.street and entry.address.street.upper() != "TELEHEALTH":
        return entry.address.street
    clinician_label = " ".join([*given_list, family]).strip()
    return f"{clinician_label} Practice" if clinician_label else "MotivHealth Practice"


def _merge_practitioner_state(
    pracs_by_id: dict[str, dict[str, Any]],
    *,
    prac_id: str,
    valid_npi: str,
    entry: MotivHealthProviderEntry,
    family: str,
    given_list: list[str],
    suffixes: list[str],
    credentials: list[str],
) -> None:
    existing_map = pracs_by_id.get(prac_id)
    gender_code = _GENDER_BY_LABEL.get(entry.gender.strip().casefold(), "")
    if existing_map is None:
        existing_map = {
            "id": prac_id,
            "npi": valid_npi,
            "provider_ids": set(),
            "family": family,
            "given": list(given_list),
            "suffixes": set(suffixes),
            "qualifications": set(),
            "languages": set(),
            "gender": gender_code,
        }
        pracs_by_id[prac_id] = existing_map
    if len(given_list) > len(existing_map["given"]):
        existing_map["given"] = list(given_list)
    if not existing_map["gender"] and gender_code:
        existing_map["gender"] = gender_code
    if entry.provider_id and entry.provider_id != "0":
        existing_map["provider_ids"].add(entry.provider_id)
    existing_map["suffixes"].update(suffixes)
    existing_map["qualifications"].update(credentials)
    existing_map["qualifications"].update(entry.degrees)
    existing_map["languages"].update(entry.languages)


def _merge_role_state(
    roles_by_pair: dict[tuple[str, str], dict[str, Any]],
    *,
    prac_id: str,
    loc_id: str,
    org_id: str,
    network_org_id: str,
    entry: MotivHealthProviderEntry,
) -> None:
    role_key = (prac_id, loc_id)
    existing_map = roles_by_pair.get(role_key)
    if existing_map is None:
        existing_map = {
            "practitioner_id": prac_id,
            "location_id": loc_id,
            "org_id": org_id,
            "network_org_ids": set(),
            "specialties": set(),
            "is_primary_care": False,
            "accepting_by_network": {},
            "phone": entry.address.phone,
        }
        roles_by_pair[role_key] = existing_map
    existing_map["network_org_ids"].add(network_org_id)
    for spec in entry.specialties:
        existing_map["specialties"].add((spec.name, spec.taxonomy_code))
    if entry.is_primary_care:
        existing_map["is_primary_care"] = True
    if entry.accepting_new_patients is not None:
        prior_flag = existing_map["accepting_by_network"].get(network_org_id)
        if entry.accepting_new_patients is True or prior_flag is None:
            existing_map["accepting_by_network"][network_org_id] = entry.accepting_new_patients
    if not existing_map["phone"] and entry.address.phone:
        existing_map["phone"] = entry.address.phone


def _record_provider_location_and_org(
    entry: MotivHealthProviderEntry,
    *,
    practice_name: str,
    network_org_id: str,
    locations_by_id: dict[str, dict[str, Any]],
    orgs_by_id: dict[str, dict[str, Any]],
) -> tuple[str, str]:
    is_virtual = _is_virtual_address(entry.address, entry.is_telehealth)
    loc_key = _location_key(practice_name, entry.address, is_virtual=is_virtual)
    loc_id = _hashed_id("loc", *loc_key)
    org_id = _hashed_id("grp", *loc_key)
    _merge_location_state(
        locations_by_id,
        _LocationObservation(
            loc_id=loc_id,
            display_name=practice_name,
            address=entry.address,
            county=entry.county,
            is_virtual=is_virtual,
            is_ada_compliant=entry.is_ada_compliant,
            managing_org_id=org_id,
            is_facility_owner=False,
        ),
    )
    _register_org_state(
        orgs_by_id,
        _OrgObservation(
            org_id=org_id,
            name=practice_name,
            org_type_code="prvgrp",
            address=entry.address,
            county=entry.county,
            loc_id=loc_id,
            network_org_id=network_org_id,
        ),
    )
    return loc_id, org_id


def _collect_providers(
    providers: tuple[MotivHealthProviderEntry, ...],
    locations_by_id: dict[str, dict[str, Any]],
    orgs_by_id: dict[str, dict[str, Any]],
) -> tuple[dict[str, dict[str, Any]], dict[tuple[str, str], dict[str, Any]]]:
    pracs_by_id: dict[str, dict[str, Any]] = {}
    roles_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
    for entry in providers:
        family, given_list, suffixes, credentials = parse_clinician_name(entry.raw_name)
        if not family:
            continue
        network_org_id = network_spec_for_code(entry.network_code).network_org_id
        practice_name = _practice_display_name(entry, family, given_list)
        loc_id, org_id = _record_provider_location_and_org(
            entry,
            practice_name=practice_name,
            network_org_id=network_org_id,
            locations_by_id=locations_by_id,
            orgs_by_id=orgs_by_id,
        )
        prac_id, valid_npi = _practitioner_identity(entry, family, given_list, loc_id=loc_id)
        _merge_practitioner_state(
            pracs_by_id,
            prac_id=prac_id,
            valid_npi=valid_npi,
            entry=entry,
            family=family,
            given_list=given_list,
            suffixes=suffixes,
            credentials=credentials,
        )
        _merge_role_state(
            roles_by_pair,
            prac_id=prac_id,
            loc_id=loc_id,
            org_id=org_id,
            network_org_id=network_org_id,
            entry=entry,
        )
    return pracs_by_id, roles_by_pair


def iter_normalized_resources(
    snapshot: MotivHealthParsedSnapshot,
    stats_by_name: Counter[str] | None = None,
):
    """Yield Plan-Net M5 FHIR resources strictly sorted by (resourceType, id)."""
    counts_by_metric = stats_by_name if stats_by_name is not None else Counter()
    locations_by_id: dict[str, dict[str, Any]] = {}
    orgs_by_id: dict[str, dict[str, Any]] = {}
    _collect_facilities(snapshot.facilities, locations_by_id, orgs_by_id)
    pracs_by_id, roles_by_pair = _collect_providers(snapshot.providers, locations_by_id, orgs_by_id)

    for loc_id in sorted(locations_by_id):
        yield _build_location_resource(locations_by_id.pop(loc_id))

    all_org_resources_by_id: dict[str, dict[str, Any]] = {PAYER_ORG_ID: build_payer_organization()}
    for spec in NETWORK_SPECS:
        all_org_resources_by_id[spec.network_org_id] = build_network_organization(spec)
    for org_id, org_state_by_field in orgs_by_id.items():
        if org_state_by_field["org_type_code"] == "fac":
            metric_key = "facilities_with_npi" if org_state_by_field["npis"] else "facilities_without_npi"
            counts_by_metric[metric_key] += 1
        all_org_resources_by_id[org_id] = _build_org_resource(org_state_by_field)
    for org_id in sorted(all_org_resources_by_id):
        yield all_org_resources_by_id.pop(org_id)

    affiliations_by_id = {
        aff_map["id"]: aff_map
        for aff_map in (_build_organization_affiliation(org_state) for org_state in orgs_by_id.values())
    }
    for aff_id in sorted(affiliations_by_id):
        yield affiliations_by_id.pop(aff_id)

    for prac_id in sorted(pracs_by_id):
        prac_state_by_field = pracs_by_id.pop(prac_id)
        metric_key = "practitioners_with_npi" if prac_state_by_field["npi"] else "practitioners_without_npi"
        counts_by_metric[metric_key] += 1
        yield _build_practitioner_resource(prac_state_by_field)

    ordered_roles = sorted((_hashed_id("role", prac_id, loc_id), prac_id, loc_id) for prac_id, loc_id in roles_by_pair)
    for role_id, prac_id, loc_id in ordered_roles:
        yield _build_practitioner_role(role_id, roles_by_pair.pop((prac_id, loc_id)))


def _open_one_family_writer(
    normalized_dir: Path,
    family: str,
    temp_paths_by_family: dict[str, Path],
    handles_by_family: dict[str, gzip.GzipFile],
) -> None:
    fd, temp_name = tempfile.mkstemp(prefix=f".{family}-", dir=normalized_dir)
    temp_paths_by_family[family] = Path(temp_name)
    raw_file = None
    try:
        os.fchmod(fd, 0o640)
        raw_file = os.fdopen(fd, "wb")
        fd = -1
        handles_by_family[family] = gzip.GzipFile(filename="", mode="wb", fileobj=raw_file, mtime=0)
    except BaseException:
        if raw_file is not None:
            raw_file.close()
        elif fd >= 0:
            os.close(fd)
        raise


def _open_family_writers(
    normalized_dir: Path,
    temp_paths_by_family: dict[str, Path],
    handles_by_family: dict[str, gzip.GzipFile],
) -> None:
    for family in RESOURCE_TYPES:
        _open_one_family_writer(normalized_dir, family, temp_paths_by_family, handles_by_family)


def _close_remaining_writers(
    handles_by_family: dict[str, gzip.GzipFile], temp_paths_by_family: dict[str, Path]
) -> None:
    for gz_handle in handles_by_family.values():
        underlying = gz_handle.fileobj
        with suppress(OSError):
            gz_handle.close()
        if underlying is not None and not underlying.closed:
            with suppress(OSError):
                underlying.close()
    for leftover_path in temp_paths_by_family.values():
        leftover_path.unlink(missing_ok=True)


def _fsync_directory(target_dir: Path) -> None:
    dir_fd = os.open(target_dir, os.O_RDONLY)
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
        temp_path = temp_paths_by_family[family]
        os.replace(temp_path, final_path)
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
    snapshot: MotivHealthParsedSnapshot,
) -> MotivHealthNormalizationSummary:
    """Write sorted gzipped NDJSON per Plan-Net M5 family with SHA-256 verification digests."""
    _directory(normalized_dir)
    stats_by_name: Counter[str] = Counter()
    digests_by_family = {family: hashlib.sha256() for family in RESOURCE_TYPES}
    counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
    temp_paths_by_family: dict[str, Path] = {}
    handles_by_family: dict[str, gzip.GzipFile] = {}
    try:
        _open_family_writers(normalized_dir, temp_paths_by_family, handles_by_family)
        for resource_map in iter_normalized_resources(snapshot, stats_by_name):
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

    return MotivHealthNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        practitioners_with_npi=stats_by_name["practitioners_with_npi"],
        practitioners_without_npi=stats_by_name["practitioners_without_npi"],
        facilities_with_npi=stats_by_name["facilities_with_npi"],
        facilities_without_npi=stats_by_name["facilities_without_npi"],
        networks_emitted=tuple(spec.network_org_id for spec in NETWORK_SPECS),
    )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Vision Care Direct offices, doctors, and resolved NPIs into Plan-Net resources."""

import re
from collections import Counter, defaultdict
from typing import NamedTuple

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vision_care_direct_directory_contract import GLASSES_SERVICE, RESOURCE_TYPES, URN

NETWORK_ORG_ID = f"{URN}-network"
PLUS_NETWORK_ORG_ID = f"{URN}-network-vcd-plus"
NETWORK_NAMES_BY_ID = {NETWORK_ORG_ID: "Vision Care Direct", PLUS_NETWORK_ORG_ID: "VCD PLUS"}

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_OFFICE_SYSTEM = f"urn:{URN}:office-id"
_DOCTOR_SYSTEM = f"urn:{URN}:doctor-id"

_OPTOMETRIST = ("152W00000X", "Optometrist")
_OPHTHALMOLOGY = ("207W00000X", "Ophthalmology")
_EYEWEAR_SUPPLIER = ("332H00000X", "Eyewear Supplier")
# The publisher spells O.D. as "O.O." on a few listings.
_SPECIALTY_BY_DEGREE = {"OD": _OPTOMETRIST, "OO": _OPTOMETRIST, "MD": _OPHTHALMOLOGY, "DO": _OPHTHALMOLOGY}
_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})


class DoctorName(NamedTuple):
    """One clinician's parsed display name."""

    family: str
    given: list[str]
    suffixes: list[str]
    degree: str


def parse_doctor_name(raw_name):
    """Split "First Middle Last[, Jr.], O.D."; return None for a store listed under its own name."""
    name, *credentials = raw_name.split(",")
    codes = [re.sub(r"[^A-Z]", "", credential.upper()) for credential in credentials]
    degree = next((code for code in codes if code in _SPECIALTY_BY_DEGREE), None)
    tokens = [token for word in name.split() if (token := word.strip("."))]
    if degree is None or not tokens:
        return None
    suffixes = [code for code in codes if code in _SUFFIXES]
    while len(tokens) > 1 and tokens[-1].upper() in _SUFFIXES:
        suffixes.insert(0, tokens.pop().upper())
    if len(tokens) > 1 and tokens[0].upper() == "DR":
        tokens.pop(0)
    return DoctorName(tokens[-1], tokens[:-1], suffixes, degree)


def _clinicians(details):
    for doctor_id, raw_name in details["doctors"]:
        if name := parse_doctor_name(raw_name):
            yield doctor_id, name


def build_npi_resolution_inputs(listings):
    """Build the office and clinician inputs of the shared deterministic vision NPI resolver."""
    offices_by_id = {}
    clinicians_by_pair = {}
    for office, details in listings:
        offices_by_id[office.office_id] = {
            "Address1": " ".join(office.lines[:1]),
            "Address2": " ".join(office.lines[1:]),
            "City": office.city,
            "State": office.state,
            "Zip": office.postal_code[:5],
            "ContactPhone": office.phone,
        }
        for doctor_id, name in _clinicians(details):
            clinicians_by_pair[office.office_id, doctor_id] = (
                office.state,
                {"ProviderLastName": name.family, "ProviderFirstName": " ".join(name.given), "ProviderSex": ""},
            )
    return offices_by_id, [(*pair, *clinician) for pair, clinician in clinicians_by_pair.items()]


def unanimous_npis(resolutions):
    """Keep a doctor's NPI only when every office that resolved it agrees on the same one."""
    npis_by_doctor = defaultdict(set)
    for _office_id, doctor_id, npi, _tier in resolutions:
        if npi and is_valid_npi(npi):
            npis_by_doctor[str(doctor_id)].add(npi)
    return {doctor_id: npis.pop() for doctor_id, npis in npis_by_doctor.items() if len(npis) == 1}


def _concept(specialty):
    code, display = specialty
    return {"coding": [{"system": _NUCC_SYSTEM, "code": code, "display": display}], "text": display}


def _reference(resource):
    return {"reference": f"{resource['resourceType']}/{resource['id']}"}


def _network_organizations():
    return [
        {
            "resourceType": "Organization",
            "id": network_id,
            "active": True,
            "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
            "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "ntwk"}]}],
            "name": name,
        }
        for network_id, name in NETWORK_NAMES_BY_ID.items()
    ]


def _office_resources(office, details, network_refs):
    """Build one office's Location, Organization, and network affiliation."""
    address_by_field = {
        "line": list(office.lines),
        "city": office.city,
        "state": office.state,
        "postalCode": office.postal_code,
    }
    address_by_field = {field: text for field, text in address_by_field.items() if text}
    shared_by_field = {
        "identifier": [{"system": _OFFICE_SYSTEM, "value": str(office.office_id)}],
        "name": office.name,
    }
    digits = re.sub(r"\D", "", office.phone)
    if len(digits) == 10:
        shared_by_field["telecom"] = [
            {"system": "phone", "value": f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"},
        ]
    organization_by_field = {
        "resourceType": "Organization",
        "id": f"{URN}-org-{office.office_id}",
        "active": True,
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "prvgrp"}]}],
        "address": [address_by_field],
        **shared_by_field,
    }
    location_by_field = {
        "resourceType": "Location",
        "id": f"{URN}-loc-{office.office_id}",
        "status": "active",
        "address": address_by_field,
        "managingOrganization": _reference(organization_by_field),
        **shared_by_field,
    }
    if office.latitude and office.longitude:
        location_by_field["position"] = {"latitude": office.latitude, "longitude": office.longitude}
    affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": f"{URN}-aff-{office.office_id}",
        "active": True,
        "participatingOrganization": _reference(organization_by_field),
        "network": network_refs,
        "location": [_reference(location_by_field)],
    }
    if GLASSES_SERVICE in details["services"]:
        affiliation_by_field["specialty"] = [_concept(_EYEWEAR_SUPPLIER)]
    return location_by_field, organization_by_field, affiliation_by_field


def _practitioner(person_key, npi, name):
    name_by_field = {"family": name.family}
    if name.given:
        name_by_field["given"] = name.given
    if name.suffixes:
        name_by_field["suffix"] = name.suffixes
    return {
        "resourceType": "Practitioner",
        "id": f"{URN}-{person_key}",
        "active": True,
        "identifier": [{"system": _NPI_SYSTEM, "value": npi}] if npi else [],
        "name": [name_by_field],
        "qualification": [{"code": {"text": name.degree}}],
    }


def _practitioner_role(person_key, practitioner, office, office_resources, network_refs, name):
    location, organization, _affiliation = office_resources
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": f"{URN}-role-{office.office_id}-{person_key}",
        "active": True,
        "practitioner": _reference(practitioner),
        "organization": _reference(organization),
        "location": [_reference(location)],
        "specialty": [_concept(_SPECIALTY_BY_DEGREE[name.degree])],
        "extension": [{"url": _PLAN_NET + "network-reference", "valueReference": ref} for ref in network_refs],
    }
    if telecom := location.get("telecom"):
        role_by_field["telecom"] = telecom
    return role_by_field


def normalize(listings, npi_by_doctor):
    """Return all Plan-Net resources and their counts; a doctor is one person across every office."""
    office_resources_list = []
    practitioners_by_key = {}
    doctor_ids_by_key = defaultdict(set)
    roles_by_id = {}
    stats = Counter()
    for office, details in listings:
        network_ids = [NETWORK_ORG_ID, PLUS_NETWORK_ORG_ID] if office.is_plus else [NETWORK_ORG_ID]
        network_refs = [{"reference": f"Organization/{network_id}"} for network_id in network_ids]
        stats["plus_offices"] += office.is_plus
        office_resources = _office_resources(office, details, network_refs)
        office_resources_list.extend(office_resources)
        for doctor_id, name in _clinicians(details):
            npi = npi_by_doctor.get(str(doctor_id))
            person_key = f"npi-{npi}" if npi else f"doctor-{doctor_id}"
            practitioner = practitioners_by_key.setdefault(person_key, _practitioner(person_key, npi, name))
            doctor_ids_by_key[person_key].add(doctor_id)
            role = _practitioner_role(person_key, practitioner, office, office_resources, network_refs, name)
            roles_by_id[role["id"]] = role
            stats["clinician_entries"] += 1
        stats["doctor_entries"] += len(details["doctors"])
    for person_key, practitioner in practitioners_by_key.items():
        practitioner["identifier"] += [
            {"system": _DOCTOR_SYSTEM, "value": str(doctor_id)} for doctor_id in sorted(doctor_ids_by_key[person_key])
        ]
    resources = [
        *_network_organizations(),
        *office_resources_list,
        *practitioners_by_key.values(),
        *roles_by_id.values(),
    ]
    counts = Counter(resource["resourceType"] for resource in resources)
    return resources, {
        "resource_counts": {family: counts[family] for family in RESOURCE_TYPES},
        "offices": len(listings),
        "plus_offices": stats["plus_offices"],
        "doctor_entries": stats["doctor_entries"],
        "entries_without_clinical_degree": stats["doctor_entries"] - stats["clinician_entries"],
        "practitioners_with_npi": sum(key.startswith("npi-") for key in practitioners_by_key),
    }

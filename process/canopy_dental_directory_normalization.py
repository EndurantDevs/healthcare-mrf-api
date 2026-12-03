# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Canopy Insurance Dental rows and resolved NPIs into Plan-Net M5 FHIR resources."""

from __future__ import annotations

import hashlib
import re
from collections import Counter

from process.canopy_dental_directory_contract import network_spec_for_label
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_ID_SYSTEM = "urn:canopy-dental:network-id"
_NETWORK_NAME_SYSTEM = "urn:canopy-dental:network-name"
_PROVIDER_CODE_SYSTEM = "urn:canopy-dental:provider-code"
_LOCATION_ID_SYSTEM = "urn:canopy-dental:location-id"
_SPECIALTY_SYSTEM = "urn:canopy-dental:specialty"
PAYER_ORG_ID = "canopy-dental-payer"
_PAYER_ORG_NAME = "Canopy Insurance"

_NUCC_BY_SPECIALTY = {
    "GENERAL DENTISTRY": ("1223G0001X", "General Practice"),
    "GENERAL PRACTICE": ("1223G0001X", "General Practice"),
    "GENERAL DENTIST": ("1223G0001X", "General Practice"),
    "GP": ("1223G0001X", "General Practice"),
    "ENDODONTIST": ("1223E0200X", "Endodontics"),
    "ENDODONTICS": ("1223E0200X", "Endodontics"),
    "EN": ("1223E0200X", "Endodontics"),
    "ORTHODONTIST": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "ORTHODONTICS": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "OR": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "ORAL AND MAXILLOFACIAL SURGERY": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "ORAL SURGEON": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "OS": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "PEDIATRIC DENTISTRY": ("1223P0221X", "Pediatric Dentistry"),
    "PEDIATRIC DENTIST": ("1223P0221X", "Pediatric Dentistry"),
    "PD": ("1223P0221X", "Pediatric Dentistry"),
    "PERIODONTIST": ("1223P0300X", "Periodontics"),
    "PERIODONTICS": ("1223P0300X", "Periodontics"),
    "PROSTHODONTIST": ("1223P0700X", "Prosthodontics"),
    "PROSTHODONTICS": ("1223P0700X", "Prosthodontics"),
}
_CREDENTIAL_TOKENS = frozenset(
    {"DDS", "DMD", "MD", "DO", "MS", "MSD", "MPH", "PHD", "FAGD", "MAGD", "FICD", "FACD", "BDS", "RDH"}
)
_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_PREFIX_TOKENS = frozenset({"DR", "MR", "MRS", "MS", "MISS"})
_ALNUM_RE = re.compile(r"[^A-Z0-9]+")


def _hashed_id(kind, *keys):
    digest = hashlib.sha256(canonical_json(keys).encode("utf-8")).hexdigest()[:40]
    return f"canopy-dental-{kind}-{digest}"


def _norm_key_text(text):
    return _ALNUM_RE.sub(" ", (text or "").upper()).strip()


def _format_postal_code(raw_zip):
    digits = re.sub(r"\D", "", raw_zip or "")
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}"
    if len(digits) >= 5:
        return digits[:5]
    return (raw_zip or "").strip()


def _format_phone(raw_phone):
    digits = re.sub(r"\D", "", raw_phone or "")
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:10]}"
    return (raw_phone or "").strip()


def parse_provider_name(raw_name):
    """Parse Canopy 'LAST, FIRST [MIDDLE] [CRED]' into (family, given_list, suffixes, credentials)."""
    cleaned = " ".join((raw_name or "").replace("\xa0", " ").split())
    if not cleaned:
        return "", [], [], []
    credentials = []
    suffixes = []
    if "," in cleaned:
        family_raw, given_raw = cleaned.split(",", 1)
        family_tokens = [tok for tok in family_raw.split() if tok]
        given_tokens = [tok for tok in given_raw.split() if tok]
    else:
        all_tokens = [tok for tok in cleaned.split() if tok]
        while all_tokens:
            tail = all_tokens[-1].strip(".,").upper()
            if tail in _CREDENTIAL_TOKENS:
                credentials.insert(0, tail)
                all_tokens.pop()
                continue
            if tail in _SUFFIX_TOKENS:
                suffixes.insert(0, tail)
                all_tokens.pop()
                continue
            break
        family_tokens = [all_tokens[-1]] if all_tokens else []
        given_tokens = all_tokens[:-1]
    while len(given_tokens) > 1 and given_tokens[0].strip(".").upper() in _PREFIX_TOKENS:
        given_tokens.pop(0)
    while given_tokens:
        tail = given_tokens[-1].strip(".,").upper()
        if tail in _CREDENTIAL_TOKENS:
            credentials.insert(0, tail)
            given_tokens.pop()
            continue
        if tail in _SUFFIX_TOKENS:
            suffixes.insert(0, tail)
            given_tokens.pop()
            continue
        break
    while len(family_tokens) > 1:
        tail = family_tokens[-1].strip(".,").upper()
        if tail in _SUFFIX_TOKENS:
            suffixes.insert(0, tail)
            family_tokens.pop()
            continue
        break
    family = " ".join(family_tokens).strip()
    return family, given_tokens, suffixes, credentials


def build_payer_organization():
    """Emit the managing Canopy Insurance payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": _PAYER_ORG_NAME,
    }


def build_network_organization(slug, org_id, display_name, aliases):
    """Emit one Plan-Net Network Organization for an observed Canopy network."""
    resource_by_field = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [
            {"system": _NETWORK_ID_SYSTEM, "value": slug},
            {"system": _NETWORK_NAME_SYSTEM, "value": display_name},
        ],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": "Organization/" + PAYER_ORG_ID},
        "name": display_name,
    }
    if aliases:
        resource_by_field["alias"] = list(aliases)
    return resource_by_field


def _specialty_codings(specialties):
    coded_list = []
    for raw_spec in sorted(specialties):
        if not raw_spec:
            continue
        nucc = _NUCC_BY_SPECIALTY.get(raw_spec.upper())
        codings = []
        if nucc is not None:
            codings.append({"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]})
        codings.append({"system": _SPECIALTY_SYSTEM, "code": raw_spec, "display": raw_spec})
        coded_list.append({"coding": codings, "text": nucc[1] if nucc is not None else raw_spec})
    return coded_list


def _location_key(entry):
    return (
        _norm_key_text(entry["practice_name"]),
        _norm_key_text(entry["address_line1"]),
        _norm_key_text(entry["address_line2"]),
        _norm_key_text(entry["city"]),
        entry["state"].upper(),
        re.sub(r"\D", "", entry["zip_code"])[:5],
    )


def _practice_key(entry):
    practice_norm = _norm_key_text(entry["practice_name"])
    if practice_norm:
        return (practice_norm, entry["state"].upper(), re.sub(r"\D", "", entry["zip_code"])[:5])
    return _location_key(entry)


def _upsert_location(locations_by_id, entry):
    loc_key = _location_key(entry)
    loc_id = _hashed_id("loc", *loc_key)
    state_by_field = locations_by_id.get(loc_id)
    if state_by_field is None:
        state_by_field = {
            "id": loc_id,
            "name": entry["practice_name"] or entry["address_line1"] or "Dental Practice",
            "address_line1": entry["address_line1"],
            "address_line2": entry["address_line2"],
            "city": entry["city"],
            "county": entry["county"],
            "state": entry["state"],
            "zip_code": entry["zip_code"],
            "phone": entry["phone"],
            "fax": entry["fax"],
            "latitude": entry["latitude"],
            "longitude": entry["longitude"],
            "location_ids": set(),
            "practice_org_id": None,
        }
        locations_by_id[loc_id] = state_by_field
    if entry["location_id"] is not None:
        state_by_field["location_ids"].add(str(entry["location_id"]))
    if not state_by_field["phone"] and entry["phone"]:
        state_by_field["phone"] = entry["phone"]
    if not state_by_field["fax"] and entry["fax"]:
        state_by_field["fax"] = entry["fax"]
    if state_by_field["latitude"] is None and entry["latitude"] is not None:
        state_by_field["latitude"] = entry["latitude"]
        state_by_field["longitude"] = entry["longitude"]
    return loc_id, state_by_field


def _upsert_practice(practices_by_id, entry, loc_id, network_org_id):
    p_key = _practice_key(entry)
    org_id = _hashed_id("org", *p_key)
    state_by_field = practices_by_id.get(org_id)
    if state_by_field is None:
        state_by_field = {
            "id": org_id,
            "name": entry["practice_name"] or entry["address_line1"] or "Dental Practice",
            "address_line1": entry["address_line1"],
            "address_line2": entry["address_line2"],
            "city": entry["city"],
            "state": entry["state"],
            "zip_code": entry["zip_code"],
            "phone": entry["phone"],
            "location_ids": set(),
            "network_org_ids": set(),
        }
        practices_by_id[org_id] = state_by_field
    state_by_field["location_ids"].add(loc_id)
    state_by_field["network_org_ids"].add(network_org_id)
    return org_id


def _upsert_practitioner(practitioners_by_id, entry, resolved_npi, loc_id):
    family, given_tokens, suffixes, credentials = parse_provider_name(entry["provider_name"])
    if not family and not given_tokens:
        return None
    valid_npi = resolved_npi if is_valid_npi(resolved_npi or "") else ""
    if valid_npi:
        prac_id = f"canopy-dental-npi-{valid_npi}"
    else:
        first_norm = _norm_key_text(given_tokens[0]) if given_tokens else ""
        prac_id = _hashed_id("clinician", _norm_key_text(family), first_norm, loc_id)
    state_by_field = practitioners_by_id.get(prac_id)
    if state_by_field is None:
        state_by_field = {
            "id": prac_id,
            "npi": valid_npi,
            "family": family,
            "given": list(given_tokens),
            "suffixes": set(suffixes),
            "credentials": set(credentials),
            "provider_codes": set(),
        }
        practitioners_by_id[prac_id] = state_by_field
    else:
        if len(given_tokens) > len(state_by_field["given"]):
            state_by_field["given"] = list(given_tokens)
        state_by_field["suffixes"].update(suffixes)
        state_by_field["credentials"].update(credentials)
    if entry["raw_npi_code"]:
        state_by_field["provider_codes"].add(entry["raw_npi_code"])
    return prac_id


def _build_address(state_by_field, *, include_county=False):
    lines = [line for line in (state_by_field["address_line1"], state_by_field["address_line2"]) if line]
    address_by_field = {}
    if lines:
        address_by_field["line"] = lines
    if state_by_field["city"]:
        address_by_field["city"] = state_by_field["city"]
    if state_by_field["state"]:
        address_by_field["state"] = state_by_field["state"]
    postal = _format_postal_code(state_by_field["zip_code"])
    if postal:
        address_by_field["postalCode"] = postal
    if include_county and state_by_field.get("county"):
        address_by_field["district"] = state_by_field["county"]
    return address_by_field


def _build_location_resource(state_by_field):
    address_by_field = _build_address(state_by_field, include_county=True)
    telecom_entries = []
    phone = _format_phone(state_by_field["phone"])
    fax = _format_phone(state_by_field["fax"])
    if phone:
        telecom_entries.append({"system": "phone", "value": phone})
    if fax:
        telecom_entries.append({"system": "fax", "value": fax})
    resource_by_field = {
        "resourceType": "Location",
        "id": state_by_field["id"],
        "status": "active",
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "name": state_by_field["name"],
    }
    if address_by_field:
        resource_by_field["address"] = address_by_field
    if state_by_field["location_ids"]:
        resource_by_field["identifier"] = [
            {"system": _LOCATION_ID_SYSTEM, "value": loc_val} for loc_val in sorted(state_by_field["location_ids"])
        ]
    if telecom_entries:
        resource_by_field["telecom"] = telecom_entries
    if state_by_field["latitude"] is not None and state_by_field["longitude"] is not None:
        resource_by_field["position"] = {
            "latitude": state_by_field["latitude"],
            "longitude": state_by_field["longitude"],
        }
    if state_by_field["practice_org_id"]:
        resource_by_field["managingOrganization"] = {"reference": "Organization/" + state_by_field["practice_org_id"]}
    return resource_by_field


def _build_practice_organization(state_by_field):
    address_by_field = _build_address(state_by_field)
    resource_by_field = {
        "resourceType": "Organization",
        "id": state_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "prvgrp"}]}],
        "name": state_by_field["name"],
    }
    if address_by_field:
        resource_by_field["address"] = [address_by_field]
    phone = _format_phone(state_by_field["phone"])
    if phone:
        resource_by_field["telecom"] = [{"system": "phone", "value": phone}]
    return resource_by_field


def _build_organization_affiliation(practice_by_field):
    aff_id = _hashed_id("aff", practice_by_field["id"])
    return {
        "resourceType": "OrganizationAffiliation",
        "id": aff_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "participatingOrganization": {"reference": "Organization/" + practice_by_field["id"]},
        "organization": {"reference": "Organization/" + PAYER_ORG_ID},
        "network": [{"reference": "Organization/" + net_id} for net_id in sorted(practice_by_field["network_org_ids"])],
        "location": [{"reference": "Location/" + loc_id} for loc_id in sorted(practice_by_field["location_ids"])],
    }


def _build_practitioner_resource(state_by_field):
    identifiers = []
    if state_by_field["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state_by_field["npi"]})
    for code in sorted(state_by_field["provider_codes"]):
        identifiers.append({"system": _PROVIDER_CODE_SYSTEM, "value": code})
    name_by_field = {}
    if state_by_field["family"]:
        name_by_field["family"] = state_by_field["family"]
    if state_by_field["given"]:
        name_by_field["given"] = state_by_field["given"]
    if state_by_field["suffixes"]:
        name_by_field["suffix"] = sorted(state_by_field["suffixes"])
    resource_by_field = {
        "resourceType": "Practitioner",
        "id": state_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "name": [name_by_field],
    }
    if identifiers:
        resource_by_field["identifier"] = identifiers
    if state_by_field["credentials"]:
        resource_by_field["qualification"] = [
            {"code": {"text": cred}} for cred in sorted(state_by_field["credentials"])
        ]
    return resource_by_field


def _build_practitioner_role(role_state):
    resource_by_field = {
        "resourceType": "PractitionerRole",
        "id": role_state["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "practitioner": {"reference": "Practitioner/" + role_state["practitioner_id"]},
        "organization": {"reference": "Organization/" + role_state["practice_org_id"]},
        "location": [{"reference": "Location/" + role_state["location_id"]}],
        "extension": [
            {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": "Organization/" + net_id}}
            for net_id in sorted(role_state["network_org_ids"])
        ],
    }
    specialties = _specialty_codings(role_state["specialties"])
    if specialties:
        resource_by_field["specialty"] = specialties
    return resource_by_field


def _collect_normalized_state(provider_entries, npi_by_address_id):
    networks_by_id = {}
    locations_by_id = {}
    practices_by_id = {}
    practitioners_by_id = {}
    roles_by_id = {}
    network_role_counts = Counter()
    rows_seen = 0
    for entry in provider_entries:
        rows_seen += 1
        slug, net_org_id, display_name, aliases = network_spec_for_label(entry["network"])
        networks_by_id.setdefault(net_org_id, (slug, net_org_id, display_name, aliases))
        loc_id, loc_state = _upsert_location(locations_by_id, entry)
        practice_org_id = _upsert_practice(practices_by_id, entry, loc_id, net_org_id)
        if loc_state["practice_org_id"] is None:
            loc_state["practice_org_id"] = practice_org_id
        resolved_npi, _tier = npi_by_address_id.get(entry["provider_address_id"], (entry["publisher_npi"] or None, ""))
        prac_id = _upsert_practitioner(practitioners_by_id, entry, resolved_npi, loc_id)
        if prac_id is None:
            continue
        role_id = _hashed_id("role", prac_id, loc_id)
        role_by_field = roles_by_id.get(role_id)
        if role_by_field is None:
            role_by_field = {
                "id": role_id,
                "practitioner_id": prac_id,
                "practice_org_id": practice_org_id,
                "location_id": loc_id,
                "network_org_ids": set(),
                "specialties": set(),
            }
            roles_by_id[role_id] = role_by_field
        if net_org_id not in role_by_field["network_org_ids"]:
            role_by_field["network_org_ids"].add(net_org_id)
            network_role_counts[net_org_id] += 1
        if entry["specialty"]:
            role_by_field["specialties"].add(entry["specialty"])
    return {
        "rows_seen": rows_seen,
        "networks_by_id": networks_by_id,
        "locations_by_id": locations_by_id,
        "practices_by_id": practices_by_id,
        "practitioners_by_id": practitioners_by_id,
        "roles_by_id": roles_by_id,
        "network_role_counts": dict(sorted(network_role_counts.items())),
    }


def _iter_sorted_resources(state_by_kind):
    for loc_id in sorted(state_by_kind["locations_by_id"]):
        yield _build_location_resource(state_by_kind["locations_by_id"][loc_id])
    organizations_by_id = {PAYER_ORG_ID: build_payer_organization()}
    for net_id, spec in state_by_kind["networks_by_id"].items():
        organizations_by_id[net_id] = build_network_organization(*spec)
    for org_id, practice_state in state_by_kind["practices_by_id"].items():
        organizations_by_id[org_id] = _build_practice_organization(practice_state)
    for org_id in sorted(organizations_by_id):
        yield organizations_by_id[org_id]
    affiliations_by_id = {}
    for practice_state in state_by_kind["practices_by_id"].values():
        aff = _build_organization_affiliation(practice_state)
        affiliations_by_id[aff["id"]] = aff
    for aff_id in sorted(affiliations_by_id):
        yield affiliations_by_id[aff_id]
    for prac_id in sorted(state_by_kind["practitioners_by_id"]):
        yield _build_practitioner_resource(state_by_kind["practitioners_by_id"][prac_id])
    for role_id in sorted(state_by_kind["roles_by_id"]):
        yield _build_practitioner_role(state_by_kind["roles_by_id"][role_id])


def normalize_and_stage(capture):
    """Normalize captured Canopy provider rows and NPI bindings into compressed M5 SQLite blocks."""
    npi_by_address_id = capture.npi_lookup_map()
    state_by_kind = _collect_normalized_state(capture.iter_provider_rows(), npi_by_address_id)
    with_npi_count = sum(1 for prac in state_by_kind["practitioners_by_id"].values() if prac["npi"])
    telemetry_by_key = {}

    def _telemetry(counts_by_family):
        telemetry_by_field = {
            "networks_observed": sorted(state_by_kind["networks_by_id"]),
            "network_role_counts": state_by_kind["network_role_counts"],
            "practitioners_with_npi": with_npi_count,
            "practitioners_without_npi": len(state_by_kind["practitioners_by_id"]) - with_npi_count,
            "duplicate_rows_collapsed": max(0, state_by_kind["rows_seen"] - len(state_by_kind["roles_by_id"])),
            "resource_counts": counts_by_family,
        }
        telemetry_by_key.update(telemetry_by_field)
        return telemetry_by_field

    capture.store_resource_blocks(_iter_sorted_resources(state_by_kind), telemetry_builder=_telemetry)
    return telemetry_by_key

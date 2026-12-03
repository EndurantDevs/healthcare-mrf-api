# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize TruAssure Dental rows and resolved NPIs into Plan-Net M5 FHIR resources."""

from __future__ import annotations

import hashlib
import re
from collections import Counter

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.truassure_dental_directory_contract import COMPOSITE_NETWORK_SPEC, subnetwork_spec_for_label
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_ID_SYSTEM = "urn:truassure-dental:network-id"
_NETWORK_NAME_SYSTEM = "urn:truassure-dental:network-name"
_FACILITY_ID_SYSTEM = "urn:truassure-dental:facility-id"
_SPECIALTY_SYSTEM = "urn:truassure-dental:specialty"
PAYER_ORG_ID = "truassure-dental-payer"
_PAYER_ORG_NAME = "TruAssure Insurance Company"

_NUCC_BY_SPECIALTY = {
    "GENERAL DENTISTRY": ("1223G0001X", "General Practice"),
    "GENERAL PRACTICE": ("1223G0001X", "General Practice"),
    "GENERAL DENTIST": ("1223G0001X", "General Practice"),
    "ENDODONTICS": ("1223E0200X", "Endodontics"),
    "ENDODONTIST": ("1223E0200X", "Endodontics"),
    "ORTHODONTICS": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "ORTHODONTIST": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "ORTHODONTICS AND DENTOFACIAL ORTHOPEDICS": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "ORAL SURGERY": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "ORAL AND MAXILLOFACIAL SURGERY": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "ORAL SURGEON": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "PEDIATRIC DENTISTRY": ("1223P0221X", "Pediatric Dentistry"),
    "PEDIATRIC DENTIST": ("1223P0221X", "Pediatric Dentistry"),
    "PEDODONTICS": ("1223P0221X", "Pediatric Dentistry"),
    "PERIODONTICS": ("1223P0300X", "Periodontics"),
    "PERIODONTIST": ("1223P0300X", "Periodontics"),
    "PROSTHODONTICS": ("1223P0700X", "Prosthodontics"),
    "PROSTHODONTIST": ("1223P0700X", "Prosthodontics"),
    "ORAL PATHOLOGY": ("1223P0106X", "Oral and Maxillofacial Pathology"),
    "DENTAL PUBLIC HEALTH": ("1223D0001X", "Dental Public Health"),
}
_ALNUM_RE = re.compile(r"[^A-Z0-9]+")


def _hashed_id(kind, *keys):
    digest = hashlib.sha256(canonical_json(keys).encode("utf-8")).hexdigest()[:40]
    return f"truassure-dental-{kind}-{digest}"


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


def build_payer_organization():
    """Emit the managing TruAssure Insurance Company payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": _PAYER_ORG_NAME,
    }


def build_network_organization(slug, org_id, display_name, aliases):
    """Emit one Plan-Net Network Organization for TruAssure DenteMax Plus or an observed sub-network."""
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


def _location_key(entry_by_field):
    facility_norm = _norm_key_text(entry_by_field["facility_id"])
    if facility_norm:
        return ("facility", facility_norm)
    return (
        "address",
        _norm_key_text(entry_by_field["business_name"]),
        _norm_key_text(entry_by_field["address_one"]),
        _norm_key_text(entry_by_field["address_two"]),
        _norm_key_text(entry_by_field["city"]),
        entry_by_field["state_code"].upper(),
        re.sub(r"\D", "", entry_by_field["zip_code"])[:5],
    )


def _practice_key(entry_by_field):
    practice_norm = _norm_key_text(entry_by_field["business_name"])
    if practice_norm:
        return (practice_norm, entry_by_field["state_code"].upper(), re.sub(r"\D", "", entry_by_field["zip_code"])[:5])
    return _location_key(entry_by_field)


def _upsert_location(locations_by_id, entry_by_field):
    loc_key = _location_key(entry_by_field)
    loc_id = _hashed_id("loc", *loc_key)
    state_by_field = locations_by_id.get(loc_id)
    if state_by_field is None:
        state_by_field = {
            "id": loc_id,
            "name": entry_by_field["business_name"] or entry_by_field["address_one"] or "Dental Practice",
            "address_one": entry_by_field["address_one"],
            "address_two": entry_by_field["address_two"],
            "city": entry_by_field["city"],
            "state_code": entry_by_field["state_code"],
            "zip_code": entry_by_field["zip_code"],
            "phone": entry_by_field["phone"],
            "email": entry_by_field["office_email"],
            "url": entry_by_field["url"],
            "latitude": entry_by_field["latitude"],
            "longitude": entry_by_field["longitude"],
            "handicapped_accessible": entry_by_field["handicapped_accessible"],
            "facility_ids": set(),
            "practice_org_id": None,
        }
        locations_by_id[loc_id] = state_by_field
    if entry_by_field["facility_id"]:
        state_by_field["facility_ids"].add(entry_by_field["facility_id"])
    for field_name, src_key in (("phone", "phone"), ("email", "office_email"), ("url", "url")):
        if not state_by_field[field_name] and entry_by_field[src_key]:
            state_by_field[field_name] = entry_by_field[src_key]
    if state_by_field["handicapped_accessible"] != "Y" and entry_by_field["handicapped_accessible"] == "Y":
        state_by_field["handicapped_accessible"] = "Y"
    if state_by_field["latitude"] is None and entry_by_field["latitude"] is not None:
        state_by_field["latitude"] = entry_by_field["latitude"]
        state_by_field["longitude"] = entry_by_field["longitude"]
    return loc_id, state_by_field


def _upsert_practice(practices_by_id, entry_by_field, loc_id, network_org_ids):
    p_key = _practice_key(entry_by_field)
    org_id = _hashed_id("org", *p_key)
    state_by_field = practices_by_id.get(org_id)
    if state_by_field is None:
        state_by_field = {
            "id": org_id,
            "name": entry_by_field["business_name"] or entry_by_field["address_one"] or "Dental Practice",
            "address_one": entry_by_field["address_one"],
            "address_two": entry_by_field["address_two"],
            "city": entry_by_field["city"],
            "state_code": entry_by_field["state_code"],
            "zip_code": entry_by_field["zip_code"],
            "phone": entry_by_field["phone"],
            "location_ids": set(),
            "network_org_ids": set(),
        }
        practices_by_id[org_id] = state_by_field
    state_by_field["location_ids"].add(loc_id)
    state_by_field["network_org_ids"].update(network_org_ids)
    return org_id


def _upsert_practitioner(practitioners_by_id, entry_by_field, resolved_npi, loc_id):
    family = entry_by_field["last_name"].strip()
    given_tokens = [tok for tok in (entry_by_field["first_name"], entry_by_field["middle_initial"]) if tok]
    if not family and not given_tokens:
        return None
    valid_npi = resolved_npi if is_valid_npi(resolved_npi or "") else ""
    if valid_npi:
        prac_id = f"truassure-dental-npi-{valid_npi}"
    else:
        prac_id = _hashed_id(
            "clinician",
            _norm_key_text(family),
            _norm_key_text(entry_by_field["first_name"]),
            _norm_key_text(entry_by_field["middle_initial"]),
            loc_id,
        )
    state_by_field = practitioners_by_id.get(prac_id)
    if state_by_field is None:
        state_by_field = {
            "id": prac_id,
            "npi": valid_npi,
            "family": family,
            "given": list(given_tokens),
            "suffixes": set(),
            "gender_code": entry_by_field["gender_code"],
            "email": entry_by_field["provider_email"],
            "education": set(),
            "languages": set(),
        }
        practitioners_by_id[prac_id] = state_by_field
    else:
        if len(given_tokens) > len(state_by_field["given"]):
            state_by_field["given"] = list(given_tokens)
        if not state_by_field["gender_code"] and entry_by_field["gender_code"]:
            state_by_field["gender_code"] = entry_by_field["gender_code"]
        if not state_by_field["email"] and entry_by_field["provider_email"]:
            state_by_field["email"] = entry_by_field["provider_email"]
    if entry_by_field["suffix"]:
        state_by_field["suffixes"].add(entry_by_field["suffix"])
    state_by_field["education"].update(entry_by_field["education"])
    state_by_field["languages"].update(entry_by_field["provider_languages"])
    return prac_id


def _build_address(state_by_field):
    lines = [line for line in (state_by_field["address_one"], state_by_field["address_two"]) if line]
    address_by_field = {}
    if lines:
        address_by_field["line"] = lines
    if state_by_field["city"]:
        address_by_field["city"] = state_by_field["city"]
    if state_by_field["state_code"]:
        address_by_field["state"] = state_by_field["state_code"]
    postal = _format_postal_code(state_by_field["zip_code"])
    if postal:
        address_by_field["postalCode"] = postal
    return address_by_field


def _build_location_resource(state_by_field):
    address_by_field = _build_address(state_by_field)
    telecom_entries = []
    phone = _format_phone(state_by_field["phone"])
    if phone:
        telecom_entries.append({"system": "phone", "value": phone})
    if state_by_field["email"]:
        telecom_entries.append({"system": "email", "value": state_by_field["email"]})
    if state_by_field["url"]:
        telecom_entries.append({"system": "url", "value": state_by_field["url"]})
    resource_by_field = {
        "resourceType": "Location",
        "id": state_by_field["id"],
        "status": "active",
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "name": state_by_field["name"],
    }
    if address_by_field:
        resource_by_field["address"] = address_by_field
    if state_by_field["facility_ids"]:
        resource_by_field["identifier"] = [
            {"system": _FACILITY_ID_SYSTEM, "value": fac_id} for fac_id in sorted(state_by_field["facility_ids"])
        ]
    if telecom_entries:
        resource_by_field["telecom"] = telecom_entries
    if state_by_field["latitude"] is not None and state_by_field["longitude"] is not None:
        resource_by_field["position"] = {
            "latitude": state_by_field["latitude"],
            "longitude": state_by_field["longitude"],
        }
    if state_by_field["handicapped_accessible"] == "Y":
        resource_by_field["extension"] = [
            {"url": _PLAN_NET + "accessibility", "valueCodeableConcept": {"text": "Handicapped Accessible"}}
        ]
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
    if state_by_field["npi"]:
        resource_by_field["identifier"] = [{"system": _NPI_SYSTEM, "value": state_by_field["npi"]}]
    if state_by_field["gender_code"] == "M":
        resource_by_field["gender"] = "male"
    elif state_by_field["gender_code"] == "F":
        resource_by_field["gender"] = "female"
    if state_by_field["email"]:
        resource_by_field["telecom"] = [{"system": "email", "value": state_by_field["email"]}]
    if state_by_field["education"]:
        resource_by_field["qualification"] = [{"code": {"text": edu}} for edu in sorted(state_by_field["education"])]
    if state_by_field["languages"]:
        resource_by_field["communication"] = [{"text": lang} for lang in sorted(state_by_field["languages"])]
    return resource_by_field


def _build_practitioner_role(role_by_field):
    extensions = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": "Organization/" + net_id}}
        for net_id in sorted(role_by_field["network_org_ids"])
    ]
    accepting_by_net = role_by_field["accepting_by_net"]
    for net_id in sorted(role_by_field["network_org_ids"]):
        observations = accepting_by_net.get(net_id)
        if not observations:
            continue
        code = "newpt" if any(observations) else "nopt"
        extensions.append(
            {
                "url": _PLAN_NET + "newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {"coding": [{"system": _ACCEPTING_CS, "code": code}]},
                    },
                    {"url": "fromNetwork", "valueReference": {"reference": "Organization/" + net_id}},
                ],
            }
        )
    resource_by_field = {
        "resourceType": "PractitionerRole",
        "id": role_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "practitioner": {"reference": "Practitioner/" + role_by_field["practitioner_id"]},
        "organization": {"reference": "Organization/" + role_by_field["practice_org_id"]},
        "location": [{"reference": "Location/" + role_by_field["location_id"]}],
        "extension": extensions,
    }
    specialties = _specialty_codings(role_by_field["specialties"])
    if specialties:
        resource_by_field["specialty"] = specialties
    return resource_by_field


def _resolve_row_networks(entry_by_field, networks_by_id, composite_org_id):
    row_network_ids = {composite_org_id}
    accepting_by_net_obs = {}
    composite_accepting_obs = []
    for product_type, is_accepting_new in entry_by_field["products"]:
        spec = subnetwork_spec_for_label(product_type)
        networks_by_id.setdefault(spec[1], spec)
        row_network_ids.add(spec[1])
        if is_accepting_new is not None:
            accepting_by_net_obs.setdefault(spec[1], []).append(bool(is_accepting_new))
            composite_accepting_obs.append(bool(is_accepting_new))
    if composite_accepting_obs:
        accepting_by_net_obs[composite_org_id] = composite_accepting_obs
    return row_network_ids, accepting_by_net_obs


def _upsert_role(
    roles_by_id,
    network_role_counts,
    *,
    prac_id,
    practice_org_id,
    loc_id,
    row_network_ids,
    accepting_by_net_obs,
    specialties,
):
    role_id = _hashed_id("role", prac_id, loc_id)
    role_by_field = roles_by_id.get(role_id)
    if role_by_field is None:
        role_by_field = {
            "id": role_id,
            "practitioner_id": prac_id,
            "practice_org_id": practice_org_id,
            "location_id": loc_id,
            "network_org_ids": set(),
            "accepting_by_net": {},
            "specialties": set(),
        }
        roles_by_id[role_id] = role_by_field
    for net_id in row_network_ids:
        if net_id not in role_by_field["network_org_ids"]:
            role_by_field["network_org_ids"].add(net_id)
            network_role_counts[net_id] += 1
    for net_id, flags in accepting_by_net_obs.items():
        role_by_field["accepting_by_net"].setdefault(net_id, []).extend(flags)
    role_by_field["specialties"].update(specialties)


def _collect_normalized_state(provider_entries, npi_by_row_key):
    """Project captured provider rows into deduplicated Plan-Net entity tables."""
    composite_slug, composite_org_id, composite_name, composite_aliases = COMPOSITE_NETWORK_SPEC
    networks_by_id = {composite_org_id: (composite_slug, composite_org_id, composite_name, composite_aliases)}
    locations_by_id = {}
    practices_by_id = {}
    practitioners_by_id = {}
    roles_by_id = {}
    network_role_counts = Counter()
    rows_seen = 0
    for entry_by_field in provider_entries:
        rows_seen += 1
        row_network_ids, accepting_by_net_obs = _resolve_row_networks(entry_by_field, networks_by_id, composite_org_id)
        loc_id, loc_by_field = _upsert_location(locations_by_id, entry_by_field)
        practice_org_id = _upsert_practice(practices_by_id, entry_by_field, loc_id, row_network_ids)
        if loc_by_field["practice_org_id"] is None:
            loc_by_field["practice_org_id"] = practice_org_id
        resolved_npi, _tier = npi_by_row_key.get(entry_by_field["row_key"], (None, ""))
        prac_id = _upsert_practitioner(practitioners_by_id, entry_by_field, resolved_npi, loc_id)
        if prac_id is not None:
            _upsert_role(
                roles_by_id,
                network_role_counts,
                prac_id=prac_id,
                practice_org_id=practice_org_id,
                loc_id=loc_id,
                row_network_ids=row_network_ids,
                accepting_by_net_obs=accepting_by_net_obs,
                specialties=entry_by_field["specialties"],
            )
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
    for org_id, practice_by_field in state_by_kind["practices_by_id"].items():
        organizations_by_id[org_id] = _build_practice_organization(practice_by_field)
    for org_id in sorted(organizations_by_id):
        yield organizations_by_id[org_id]
    affiliations_by_id = {}
    for practice_by_field in state_by_kind["practices_by_id"].values():
        affiliation_by_field = _build_organization_affiliation(practice_by_field)
        affiliations_by_id[affiliation_by_field["id"]] = affiliation_by_field
    for aff_id in sorted(affiliations_by_id):
        yield affiliations_by_id[aff_id]
    for prac_id in sorted(state_by_kind["practitioners_by_id"]):
        yield _build_practitioner_resource(state_by_kind["practitioners_by_id"][prac_id])
    for role_id in sorted(state_by_kind["roles_by_id"]):
        yield _build_practitioner_role(state_by_kind["roles_by_id"][role_id])


def normalize_and_stage(capture):
    """Normalize captured TruAssure provider rows and NPI bindings into compressed M5 SQLite blocks."""
    npi_by_row_key = capture.npi_lookup_map()
    state_by_kind = _collect_normalized_state(capture.iter_provider_rows(), npi_by_row_key)
    with_npi_count = sum(1 for prac in state_by_kind["practitioners_by_id"].values() if prac["npi"])
    telemetry_by_key = {}

    def _telemetry(counts_by_family):
        telemetry_by_field = {
            "networks_observed": sorted(state_by_kind["networks_by_id"]),
            "network_role_counts": state_by_kind["network_role_counts"],
            "practitioners_with_npi": with_npi_count,
            "practitioners_without_npi": len(state_by_kind["practitioners_by_id"]) - with_npi_count,
            "resource_counts": counts_by_family,
        }
        telemetry_by_key.update(telemetry_by_field)
        return telemetry_by_field

    capture.store_resource_blocks(_iter_sorted_resources(state_by_kind), telemetry_builder=_telemetry)
    return telemetry_by_key

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Cofinity captured rows and provider details into Plan-Net M5 FHIR resources."""

from __future__ import annotations

import hashlib
import re
from typing import Any

from process.cofinity_directory_contract import (
    NETWORK_ALIASES,
    NETWORK_DISPLAY_NAME,
    NETWORK_ORG_ID,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_ACCESSIBILITY_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AccessibilityCS"
_ROLE_CODE_CS = "http://terminology.hl7.org/CodeSystem/practitioner-role"
_V3_ROLE_CODE_CS = "http://terminology.hl7.org/CodeSystem/v3-RoleCode"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_CODE_SYSTEM = "urn:cofinity:network-code"
_PROVIDER_NUM_SYSTEM = "urn:cofinity:provider-number"
_LOCATION_ID_SYSTEM = "urn:cofinity:location-id"
_TIN_SYSTEM = "urn:cofinity:tax-id"
_LICENSE_SYSTEM = "urn:cofinity:medical-license"
_SPECIALTY_SYSTEM = "urn:cofinity:specialty"
_FOCUS_SYSTEM = "urn:cofinity:focus"

_GENDER_BY_LABEL = {"male": "male", "m": "male", "female": "female", "f": "female"}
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
        "DNP",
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
        "LLPC",
        "LMFT",
        "CRNA",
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
    }
)
_FACILITY_PROVIDER_TYPES = frozenset({"hospital", "urgent care center", "lab and radiology", "all medical providers"})
_ALNUM_RE = re.compile(r"[^A-Z0-9]+")

_NUCC_BY_SPECIALTY = {
    "FAMILY MEDICINE": ("207Q00000X", "Family Medicine"),
    "INTERNAL MEDICINE": ("207R00000X", "Internal Medicine"),
    "PEDIATRICS": ("208000000X", "Pediatrics"),
    "OBSTETRICS & GYNECOLOGY": ("207V00000X", "Obstetrics & Gynecology"),
    "OBSTETRICS AND GYNECOLOGY": ("207V00000X", "Obstetrics & Gynecology"),
    "CARDIOLOGY": ("207RC0000X", "Cardiovascular Disease"),
    "CARDIOVASCULAR DISEASE": ("207RC0000X", "Cardiovascular Disease"),
    "DERMATOLOGY": ("207N00000X", "Dermatology"),
    "EMERGENCY MEDICINE": ("207P00000X", "Emergency Medicine"),
    "ENDOCRINOLOGY, DIABETES AND METABOLISM": ("207RE0101X", "Endocrinology, Diabetes & Metabolism"),
    "GASTROENTEROLOGY": ("207RG0100X", "Gastroenterology"),
    "GENERAL SURGERY": ("208600000X", "Surgery"),
    "SURGERY": ("208600000X", "Surgery"),
    "HEMATOLOGY & ONCOLOGY": ("207RH0003X", "Hematology & Oncology"),
    "NEUROLOGY": ("2084N0400X", "Neurology"),
    "OPHTHALMOLOGY": ("207W00000X", "Ophthalmology"),
    "OPTOMETRY": ("152W00000X", "Optometrist"),
    "ORTHOPAEDIC SURGERY": ("207X00000X", "Orthopaedic Surgery"),
    "ORTHOPEDIC SURGERY": ("207X00000X", "Orthopaedic Surgery"),
    "OTOLARYNGOLOGY": ("207Y00000X", "Otolaryngology"),
    "PSYCHIATRY": ("2084P0800X", "Psychiatry"),
    "PSYCHOLOGY": ("103T00000X", "Psychologist"),
    "CLINICAL SOCIAL WORK": ("1041C0700X", "Clinical Social Worker"),
    "PULMONARY DISEASE": ("207RP1001X", "Pulmonary Disease"),
    "DIAGNOSTIC RADIOLOGY": ("2085R0202X", "Diagnostic Radiology"),
    "RADIATION ONCOLOGY": ("2085R0001X", "Radiation Oncology"),
    "RHEUMATOLOGY": ("207RR0500X", "Rheumatology"),
    "UROLOGY": ("208800000X", "Urology"),
    "ANESTHESIOLOGY": ("207L00000X", "Anesthesiology"),
    "NEPHROLOGY": ("207RN0300X", "Nephrology"),
    "PATHOLOGY": ("207ZP0102X", "Anatomic Pathology & Clinical Pathology"),
    "PHYSICAL MEDICINE & REHABILITATION": ("208100000X", "Physical Medicine & Rehabilitation"),
    "PHYSICAL THERAPY": ("225100000X", "Physical Therapist"),
    "CHIROPRACTIC": ("111N00000X", "Chiropractor"),
    "PODIATRY": ("213E00000X", "Podiatrist"),
    "URGENT CARE CLINIC": ("261QU0200X", "Urgent Care Clinic/Center"),
    "GENERAL ACUTE CARE HOSPITAL": ("282N00000X", "General Acute Care Hospital"),
    "MARRIAGE & FAMILY THERAPY": ("106H00000X", "Marriage & Family Therapist"),
}


def _hashed_id(kind, *keys):
    digest = hashlib.sha256(canonical_json(keys).encode("utf-8")).hexdigest()[:40]
    return f"cofinity-{kind}-{digest}"


def _norm_key_text(raw_text):
    return _ALNUM_RE.sub(" ", (raw_text or "").upper()).strip()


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


def _strip_trailing_qualifiers(tokens, suffixes, credentials):
    while tokens:
        tail = tokens[-1].strip(".,").upper()
        if tail in _CREDENTIAL_TOKENS:
            credentials.insert(0, tail)
            tokens.pop()
            continue
        if tail in _SUFFIX_TOKENS:
            suffixes.insert(0, tail)
            tokens.pop()
            continue
        break


def parse_clinician_name(raw_name):
    """Parse Cofinity 'LastName  FirstName [MiddleName]' into (family, given_list, suffixes, credentials)."""
    raw_clean = (raw_name or "").replace("\xa0", " ").strip()
    if not raw_clean:
        return "", [], [], []
    suffixes = []
    credentials = []
    if "  " in raw_clean:
        family_part, given_part = raw_clean.split("  ", 1)
        family_tokens = [tok for tok in family_part.split() if tok]
        given_tokens = [tok for tok in given_part.split() if tok]
    elif "," in raw_clean:
        family_part, given_part = raw_clean.split(",", 1)
        family_tokens = [tok for tok in family_part.split() if tok]
        given_tokens = [tok for tok in given_part.split() if tok]
    else:
        all_tokens = [tok for tok in raw_clean.split() if tok]
        _strip_trailing_qualifiers(all_tokens, suffixes, credentials)
        family_tokens = [all_tokens[0]] if all_tokens else []
        given_tokens = all_tokens[1:]
    _strip_trailing_qualifiers(given_tokens, suffixes, credentials)
    given_tokens = [tok.rstrip(",") for tok in given_tokens if tok.rstrip(",")]
    if len(family_tokens) > 1:
        _strip_trailing_qualifiers(family_tokens, suffixes, credentials)
    family = " ".join(family_tokens).strip()
    return family, given_tokens, suffixes, credentials


def is_individual_provider(entry_by_field, detail_by_field):
    """Classify a Cofinity entry as an individual clinician vs an organization/facility."""
    provider_type = (detail_by_field.get("provider_type") or "").strip().casefold()
    gender = (detail_by_field.get("gender") or "").strip()
    if provider_type == "physician":
        return True
    if provider_type in _FACILITY_PROVIDER_TYPES:
        return False
    if gender:
        return True
    return entry_by_field.get("provider_type_id") == "1"


def build_payer_organization():
    """Emit the managing Cofinity payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": PAYER_ORG_NAME,
    }


def build_network_organization():
    """Emit the canonical Plan-Net Network Organization for Cofinity PPO."""
    return {
        "resourceType": "Organization",
        "id": NETWORK_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_CODE_SYSTEM, "value": "COFI"}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": "Organization/" + PAYER_ORG_ID},
        "name": NETWORK_DISPLAY_NAME,
        "alias": list(NETWORK_ALIASES),
    }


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


def _address_match_key(addr1, addr2, city, state, zip_code):
    return (
        _norm_key_text(addr1),
        _norm_key_text(addr2),
        _norm_key_text(city),
        (state or "").upper(),
        re.sub(r"\D", "", zip_code or "")[:5],
    )


def _street_match_key(addr1, city, state, zip_code):
    return (
        _norm_key_text(addr1),
        _norm_key_text(city),
        (state or "").upper(),
        re.sub(r"\D", "", zip_code or "")[:5],
    )


def _detail_location_lookup(detail_by_field):
    exact_by_key = {}
    street_by_key = {}
    for loc_by_field in detail_by_field.get("locations") or ():
        if loc_by_field.get("is_virtual"):
            exact_by_key.setdefault(("VIRTUAL",), loc_by_field)
            continue
        exact_key = _address_match_key(
            loc_by_field.get("address_line1", ""),
            loc_by_field.get("address_line2", ""),
            loc_by_field.get("city", ""),
            loc_by_field.get("state", ""),
            loc_by_field.get("zip_code", ""),
        )
        exact_by_key.setdefault(exact_key, loc_by_field)
        street_key = _street_match_key(
            loc_by_field.get("address_line1", ""),
            loc_by_field.get("city", ""),
            loc_by_field.get("state", ""),
            loc_by_field.get("zip_code", ""),
        )
        if street_key in street_by_key:
            street_by_key[street_key] = None
        else:
            street_by_key[street_key] = loc_by_field
    return exact_by_key, street_by_key


def _resolved_practice_name(entry_by_field, detail_by_field, *, is_individual):
    if not is_individual:
        return (
            entry_by_field["practice_name"]
            or detail_by_field.get("practice_name")
            or " ".join(entry_by_field["raw_name"].split())
            or entry_by_field["address_line1"]
            or "Cofinity Facility"
        )
    return (
        entry_by_field["practice_name"]
        or detail_by_field.get("practice_name")
        or entry_by_field["address_line1"]
        or ("Virtual Office - " + entry_by_field["state_code"] if entry_by_field["is_virtual"] else "Cofinity Practice")
    )


def _upsert_location(locations_by_id, entry_by_field, enrichment_by_field, practice_name):
    if entry_by_field["is_virtual"] and not entry_by_field["address_line1"]:
        state_code = (entry_by_field["address_state"] or entry_by_field["state_code"]).upper()
        phone_digits = re.sub(r"\D", "", entry_by_field["phone"] or enrichment_by_field.get("phone", ""))
        loc_key = ("VIRTUAL", _norm_key_text(practice_name), state_code, phone_digits)
        loc_name = f"{practice_name} (Virtual Office)" if practice_name else f"Virtual Office - {state_code}"
    else:
        state_code = (entry_by_field["address_state"] or entry_by_field["state_code"]).upper()
        zip5 = re.sub(r"\D", "", entry_by_field["zip_code"])[:5]
        loc_key = (
            _norm_key_text(practice_name),
            _norm_key_text(entry_by_field["address_line1"]),
            _norm_key_text(entry_by_field["address_line2"]),
            _norm_key_text(entry_by_field["city"]),
            state_code,
            zip5,
        )
        loc_name = practice_name or entry_by_field["address_line1"] or "Cofinity Office"
    loc_id = _hashed_id("loc", *loc_key)
    state_by_field: dict[str, Any] | None = locations_by_id.get(loc_id)
    if state_by_field is None:
        state_by_field = {
            "id": loc_id,
            "name": loc_name,
            "is_virtual": bool(entry_by_field["is_virtual"] and not entry_by_field["address_line1"]),
            "address_line1": entry_by_field["address_line1"],
            "address_line2": entry_by_field["address_line2"],
            "city": entry_by_field["city"],
            "county": entry_by_field["county_name"] or enrichment_by_field.get("county", ""),
            "state": state_code,
            "zip_code": entry_by_field["zip_code"],
            "phone": entry_by_field["phone"] or enrichment_by_field.get("phone", ""),
            "fax": enrichment_by_field.get("fax", ""),
            "email": enrichment_by_field.get("email", ""),
            "ada_accessible": enrichment_by_field.get("ada_accessible", ""),
            "location_ids": set(),
            "practice_org_id": None,
        }
        locations_by_id[loc_id] = state_by_field
    if entry_by_field["location_id"]:
        state_by_field["location_ids"].add(entry_by_field["location_id"])
    if not state_by_field["county"] and (entry_by_field["county_name"] or enrichment_by_field.get("county")):
        state_by_field["county"] = entry_by_field["county_name"] or enrichment_by_field.get("county", "")
    if not state_by_field["phone"] and (entry_by_field["phone"] or enrichment_by_field.get("phone")):
        state_by_field["phone"] = entry_by_field["phone"] or enrichment_by_field.get("phone", "")
    if not state_by_field["fax"] and enrichment_by_field.get("fax"):
        state_by_field["fax"] = enrichment_by_field.get("fax", "")
    if not state_by_field["email"] and enrichment_by_field.get("email"):
        state_by_field["email"] = enrichment_by_field.get("email", "")
    if state_by_field["ada_accessible"].casefold() != "yes" and enrichment_by_field.get("ada_accessible"):
        state_by_field["ada_accessible"] = enrichment_by_field["ada_accessible"]
    return loc_id, state_by_field


def _upsert_organization(orgs_by_id, entry_by_field, detail_by_field, loc_id, practice_name, *, is_individual):
    state_code = (entry_by_field["address_state"] or entry_by_field["state_code"]).upper()
    zip5 = re.sub(r"\D", "", entry_by_field["zip_code"])[:5]
    facility_npi = detail_by_field.get("npi", "") if not is_individual else ""
    valid_org_npi = facility_npi if is_valid_npi(facility_npi) else ""
    if not is_individual and valid_org_npi:
        org_id = f"cofinity-org-npi-{valid_org_npi}"
    elif not is_individual:
        org_id = f"cofinity-fac-{entry_by_field['provider_id']}"
    else:
        org_key = (_norm_key_text(practice_name), entry_by_field["tin"] or zip5, state_code)
        org_id = _hashed_id("org", *org_key)
    state_by_field: dict[str, Any] | None = orgs_by_id.get(org_id)
    if state_by_field is None:
        org_type_code = "prvgrp" if is_individual else "fac"
        state_by_field = {
            "id": org_id,
            "name": practice_name,
            "org_type_code": org_type_code,
            "npi": valid_org_npi,
            "tins": set(),
            "provider_ids": set(),
            "address_line1": entry_by_field["address_line1"],
            "address_line2": entry_by_field["address_line2"],
            "city": entry_by_field["city"],
            "state": state_code,
            "zip_code": entry_by_field["zip_code"],
            "phone": entry_by_field["phone"],
            "location_ids": set(),
            "specialties": set(),
        }
        orgs_by_id[org_id] = state_by_field
    if entry_by_field["tin"]:
        state_by_field["tins"].add(entry_by_field["tin"])
    if not is_individual:
        state_by_field["provider_ids"].add(entry_by_field["provider_id"])
        state_by_field["specialties"].update(entry_by_field["specialties"])
        state_by_field["specialties"].update(detail_by_field.get("specialties") or ())
        if valid_org_npi and not state_by_field["npi"]:
            state_by_field["npi"] = valid_org_npi
    state_by_field["location_ids"].add(loc_id)
    return org_id


def _upsert_practitioner(practitioners_by_id, entry_by_field, detail_by_field):
    family, given_tokens, suffixes, credentials = parse_clinician_name(entry_by_field["raw_name"])
    if not family and not given_tokens:
        return None
    raw_npi = detail_by_field.get("npi", "")
    valid_npi = raw_npi if is_valid_npi(raw_npi) else ""
    prac_id = f"cofinity-npi-{valid_npi}" if valid_npi else f"cofinity-provider-{entry_by_field['provider_id']}"
    state_by_field: dict[str, Any] | None = practitioners_by_id.get(prac_id)
    if state_by_field is None:
        state_by_field = {
            "id": prac_id,
            "npi": valid_npi,
            "family": family,
            "given": list(given_tokens),
            "suffixes": set(suffixes),
            "credentials": set(credentials),
            "board_certifications": set(),
            "gender": _GENDER_BY_LABEL.get((detail_by_field.get("gender") or "").strip().lower(), ""),
            "provider_ids": set(),
            "licenses": set(),
        }
        practitioners_by_id[prac_id] = state_by_field
    else:
        if len(given_tokens) > len(state_by_field["given"]):
            state_by_field["given"] = list(given_tokens)
        state_by_field["suffixes"].update(suffixes)
        state_by_field["credentials"].update(credentials)
        if not state_by_field["gender"]:
            state_by_field["gender"] = _GENDER_BY_LABEL.get((detail_by_field.get("gender") or "").strip().lower(), "")
    state_by_field["provider_ids"].add(entry_by_field["provider_id"])
    if detail_by_field.get("medical_license"):
        state_by_field["licenses"].add(detail_by_field["medical_license"])
    state_by_field["board_certifications"].update(detail_by_field.get("board_certifications") or ())
    return prac_id


def _build_address(state_by_field, *, include_county=False):
    if state_by_field.get("is_virtual") and not state_by_field.get("address_line1"):
        address_by_field = {"text": "Virtual Office"}
        if state_by_field.get("state"):
            address_by_field["state"] = state_by_field["state"]
        return address_by_field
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
    if state_by_field["email"]:
        telecom_entries.append({"system": "email", "value": state_by_field["email"]})
    resource_by_field = {
        "resourceType": "Location",
        "id": state_by_field["id"],
        "status": "active",
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "name": state_by_field["name"],
    }
    if state_by_field["is_virtual"]:
        resource_by_field["mode"] = "instance"
        resource_by_field["type"] = [
            {"coding": [{"system": _V3_ROLE_CODE_CS, "code": "VI", "display": "Virtual"}], "text": "Virtual Office"}
        ]
    if address_by_field:
        resource_by_field["address"] = address_by_field
    if state_by_field["location_ids"]:
        resource_by_field["identifier"] = [
            {"system": _LOCATION_ID_SYSTEM, "value": loc_val} for loc_val in sorted(state_by_field["location_ids"])
        ]
    if telecom_entries:
        resource_by_field["telecom"] = telecom_entries
    if state_by_field["ada_accessible"].casefold() == "yes":
        resource_by_field["extension"] = [
            {
                "url": _PLAN_NET + "accessibility",
                "valueCodeableConcept": {
                    "coding": [{"system": _ACCESSIBILITY_CS, "code": "handiaccess", "display": "Handicap Accessible"}]
                },
            }
        ]
    if state_by_field["practice_org_id"]:
        resource_by_field["managingOrganization"] = {"reference": "Organization/" + state_by_field["practice_org_id"]}
    return resource_by_field


def _build_org_resource(state_by_field):
    identifiers = []
    if state_by_field["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state_by_field["npi"]})
    for prov_id in sorted(state_by_field["provider_ids"]):
        identifiers.append({"system": _PROVIDER_NUM_SYSTEM, "value": prov_id})
    for tin_val in sorted(state_by_field["tins"]):
        identifiers.append({"system": _TIN_SYSTEM, "value": tin_val})
    resource_by_field = {
        "resourceType": "Organization",
        "id": state_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": state_by_field["org_type_code"]}]}],
        "name": state_by_field["name"],
    }
    if identifiers:
        resource_by_field["identifier"] = identifiers
    address_by_field = _build_address(state_by_field)
    if address_by_field:
        resource_by_field["address"] = [address_by_field]
    phone = _format_phone(state_by_field["phone"])
    if phone:
        resource_by_field["telecom"] = [{"system": "phone", "value": phone}]
    return resource_by_field


def _build_organization_affiliation(org_state):
    aff_id = _hashed_id("aff", org_state["id"])
    resource_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": aff_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "participatingOrganization": {"reference": "Organization/" + org_state["id"]},
        "organization": {"reference": "Organization/" + PAYER_ORG_ID},
        "network": [{"reference": "Organization/" + NETWORK_ORG_ID}],
        "location": [{"reference": "Location/" + loc_id} for loc_id in sorted(org_state["location_ids"])],
    }
    specialties = _specialty_codings(org_state["specialties"])
    if specialties:
        resource_by_field["specialty"] = specialties
    return resource_by_field


def _build_practitioner_resource(state_by_field):
    identifiers = []
    if state_by_field["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state_by_field["npi"]})
    for prov_id in sorted(state_by_field["provider_ids"]):
        identifiers.append({"system": _PROVIDER_NUM_SYSTEM, "value": prov_id})
    for lic in sorted(state_by_field["licenses"]):
        identifiers.append({"system": _LICENSE_SYSTEM, "value": lic})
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
    if state_by_field["gender"]:
        resource_by_field["gender"] = state_by_field["gender"]
    qualifications = [{"code": {"text": cred}} for cred in sorted(state_by_field["credentials"])]
    qualifications.extend({"code": {"text": cert}} for cert in sorted(state_by_field["board_certifications"]))
    if qualifications:
        resource_by_field["qualification"] = qualifications
    return resource_by_field


def _build_practitioner_role(role_state):
    extensions = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": "Organization/" + NETWORK_ORG_ID}}
    ]
    if role_state["accepting_new_patients"] is not None:
        accept_code = "newpt" if role_state["accepting_new_patients"] else "nopt"
        extensions.append(
            {
                "url": _PLAN_NET + "newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {"coding": [{"system": _ACCEPTING_CS, "code": accept_code}]},
                    },
                    {"url": "fromNetwork", "valueReference": {"reference": "Organization/" + NETWORK_ORG_ID}},
                ],
            }
        )
    resource_by_field = {
        "resourceType": "PractitionerRole",
        "id": role_state["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "practitioner": {"reference": "Practitioner/" + role_state["practitioner_id"]},
        "organization": {"reference": "Organization/" + role_state["org_id"]},
        "location": [{"reference": "Location/" + role_state["location_id"]}],
        "extension": extensions,
    }
    if role_state["is_pcp"]:
        resource_by_field["code"] = [
            {"coding": [{"system": _ROLE_CODE_CS, "code": "doctor", "display": "Primary Care Provider"}]}
        ]
    specialties = _specialty_codings(role_state["specialties"])
    for focus in sorted(role_state["focus_types"]):
        specialties.append({"coding": [{"system": _FOCUS_SYSTEM, "code": focus, "display": focus}], "text": focus})
    if specialties:
        resource_by_field["specialty"] = specialties
    return resource_by_field


def _lookup_entry_enrichment(entry_by_field, detail_by_field, detail_locs_by_provider):
    provider_id = entry_by_field["provider_id"]
    loc_tables = detail_locs_by_provider.get(provider_id)
    if loc_tables is None:
        loc_tables = _detail_location_lookup(detail_by_field)
        detail_locs_by_provider[provider_id] = loc_tables
    exact_by_key, street_by_key = loc_tables
    if entry_by_field["is_virtual"] and not entry_by_field["address_line1"]:
        return exact_by_key.get(("VIRTUAL",), {})
    state_code = entry_by_field["address_state"] or entry_by_field["state_code"]
    exact_key = _address_match_key(
        entry_by_field["address_line1"],
        entry_by_field["address_line2"],
        entry_by_field["city"],
        state_code,
        entry_by_field["zip_code"],
    )
    if exact_key in exact_by_key:
        return exact_by_key[exact_key]
    street_key = _street_match_key(
        entry_by_field["address_line1"],
        entry_by_field["city"],
        state_code,
        entry_by_field["zip_code"],
    )
    return street_by_key.get(street_key) or {}


def _upsert_practitioner_role(roles_by_id, prac_id, org_id, loc_id, entry_by_field, detail_by_field):
    role_id = _hashed_id("role", prac_id, org_id, loc_id)
    role_by_field: dict[str, Any] | None = roles_by_id.get(role_id)
    if role_by_field is None:
        role_by_field = {
            "id": role_id,
            "practitioner_id": prac_id,
            "org_id": org_id,
            "location_id": loc_id,
            "specialties": set(),
            "focus_types": set(),
            "is_pcp": bool(entry_by_field["is_pcp"]),
            "accepting_new_patients": detail_by_field.get("accepting_new_patients"),
        }
        roles_by_id[role_id] = role_by_field
    role_by_field["specialties"].update(entry_by_field["specialties"])
    role_by_field["specialties"].update(detail_by_field.get("specialties") or ())
    role_by_field["focus_types"].update(entry_by_field["focus_types"])
    if entry_by_field["is_pcp"]:
        role_by_field["is_pcp"] = True
    if role_by_field["accepting_new_patients"] is None and detail_by_field.get("accepting_new_patients") is not None:
        role_by_field["accepting_new_patients"] = detail_by_field["accepting_new_patients"]


def _ingest_provider_entry(state_by_kind, entry_by_field, details_by_provider_id, detail_locs_by_provider):
    state_by_kind["rows_seen"] += 1
    detail_by_field = details_by_provider_id.get(entry_by_field["provider_id"], {})
    enrichment_by_field = _lookup_entry_enrichment(entry_by_field, detail_by_field, detail_locs_by_provider)
    is_individual = is_individual_provider(entry_by_field, detail_by_field)
    if entry_by_field["is_virtual"]:
        state_by_kind["virtual_rows"] += 1
    practice_name = _resolved_practice_name(entry_by_field, detail_by_field, is_individual=is_individual)
    loc_id, loc_state = _upsert_location(
        state_by_kind["locations_by_id"], entry_by_field, enrichment_by_field, practice_name
    )
    org_id = _upsert_organization(
        state_by_kind["orgs_by_id"],
        entry_by_field,
        detail_by_field,
        loc_id,
        practice_name,
        is_individual=is_individual,
    )
    if loc_state["practice_org_id"] is None:
        loc_state["practice_org_id"] = org_id
    if not is_individual:
        state_by_kind["facility_rows"] += 1
        return
    state_by_kind["individual_rows"] += 1
    prac_id = _upsert_practitioner(state_by_kind["practitioners_by_id"], entry_by_field, detail_by_field)
    if prac_id is not None:
        _upsert_practitioner_role(
            state_by_kind["roles_by_id"], prac_id, org_id, loc_id, entry_by_field, detail_by_field
        )


def _collect_normalized_state(provider_entries, details_by_provider_id):
    """Deduplicate captured Cofinity search rows and detail lookups into normalized entity maps."""
    state_by_kind = {
        "rows_seen": 0,
        "individual_rows": 0,
        "facility_rows": 0,
        "virtual_rows": 0,
        "locations_by_id": {},
        "orgs_by_id": {},
        "practitioners_by_id": {},
        "roles_by_id": {},
    }
    detail_locs_by_provider = {}
    for entry_by_field in provider_entries:
        _ingest_provider_entry(state_by_kind, entry_by_field, details_by_provider_id, detail_locs_by_provider)
    return state_by_kind


def _iter_sorted_resources(state_by_kind):
    for loc_id in sorted(state_by_kind["locations_by_id"]):
        yield _build_location_resource(state_by_kind["locations_by_id"][loc_id])
    organizations_by_id = {
        PAYER_ORG_ID: build_payer_organization(),
        NETWORK_ORG_ID: build_network_organization(),
    }
    for org_id, org_state in state_by_kind["orgs_by_id"].items():
        organizations_by_id[org_id] = _build_org_resource(org_state)
    for org_id in sorted(organizations_by_id):
        yield organizations_by_id[org_id]
    affiliations_by_id = {}
    for org_state in state_by_kind["orgs_by_id"].values():
        aff = _build_organization_affiliation(org_state)
        affiliations_by_id[aff["id"]] = aff
    for aff_id in sorted(affiliations_by_id):
        yield affiliations_by_id[aff_id]
    for prac_id in sorted(state_by_kind["practitioners_by_id"]):
        yield _build_practitioner_resource(state_by_kind["practitioners_by_id"][prac_id])
    for role_id in sorted(state_by_kind["roles_by_id"]):
        yield _build_practitioner_role(state_by_kind["roles_by_id"][role_id])


def normalize_and_stage(capture):
    """Normalize captured Cofinity rows and provider details into compressed M5 SQLite blocks."""
    details_by_provider_id = capture.detail_lookup_map()
    state_by_kind = _collect_normalized_state(capture.iter_provider_rows(), details_by_provider_id)
    practitioners_with_npi = sum(1 for prac in state_by_kind["practitioners_by_id"].values() if prac["npi"])
    facilities_with_npi = sum(
        1 for org in state_by_kind["orgs_by_id"].values() if org["org_type_code"] == "fac" and org["npi"]
    )
    telemetry_by_key = {}

    def _telemetry(counts_by_family):
        telemetry_by_field = {
            "network_org_id": NETWORK_ORG_ID,
            "rows_seen": state_by_kind["rows_seen"],
            "individual_rows": state_by_kind["individual_rows"],
            "facility_rows": state_by_kind["facility_rows"],
            "virtual_rows": state_by_kind["virtual_rows"],
            "practitioners_with_npi": practitioners_with_npi,
            "practitioners_without_npi": len(state_by_kind["practitioners_by_id"]) - practitioners_with_npi,
            "facilities_with_npi": facilities_with_npi,
            "resource_counts": counts_by_family,
        }
        telemetry_by_key.update(telemetry_by_field)
        return telemetry_by_field

    capture.store_resource_blocks(_iter_sorted_resources(state_by_kind), telemetry_builder=_telemetry)
    return telemetry_by_key

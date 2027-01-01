# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Unum First Look Vision offices, providers, and details into Plan-Net M5 FHIR resources."""

from __future__ import annotations

import hashlib
import re
from collections import Counter
from typing import Any

from process.importers.provider_directory.unum_vision.contract import (
    NETWORK_ID,
    NETWORK_NAME,
    NETWORK_ORG_ID,
    require,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_ACCESSIBILITY_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AccessibilityCS"
PAYER_ORG_ID = "unum-vision-payer"
_PAYER_ORG_NAME = "Unum"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_SYSTEM = "urn:unum-vision:network-id"
_OFFICE_SYSTEM = "urn:unum-vision:office-id"
_PROVIDER_SYSTEM = "urn:unum-vision:provider-id"
_SPECIALTY_SYSTEM = "urn:unum-vision:specialty"
_SERVICE_SYSTEM = "urn:unum-vision:service"
_DESIGNATION_SYSTEM = "urn:unum-vision:designation"

_NUCC_BY_SPECIALTY = {
    "OPTOMETRIST": ("152W00000X", "Optometrist"),
    "OPTOMETRY": ("152W00000X", "Optometrist"),
    "OPHTHALMOLOGIST": ("207W00000X", "Ophthalmology"),
    "OPHTHALMOLOGY": ("207W00000X", "Ophthalmology"),
    "OPTICIAN": ("156FX1800X", "Optician"),
    "RETINA SPECIALIST": ("207WX0107X", "Retina Specialist"),
    "GLAUCOMA SPECIALIST": ("207WX0009X", "Glaucoma Specialist"),
    "PEDIATRIC OPHTHALMOLOGY": ("207WX0110X", "Pediatric Ophthalmology and Strabismus Specialist"),
}
_NUCC_BY_CREDENTIAL = {
    "OD": ("152W00000X", "Optometrist"),
    "MD": ("207W00000X", "Ophthalmology"),
    "DO": ("207W00000X", "Ophthalmology"),
    "ABOC": ("156FX1800X", "Optician"),
}
_CREDENTIAL_TOKENS = frozenset({"OD", "MD", "DO", "FAAO", "FCOVD", "FACS", "PHD", "ABOC", "NCLE", "PA", "NP", "OPT"})
_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_PREFIX_TOKENS = frozenset({"DR", "MR", "MRS", "MS", "MISS"})
_SPLIT_TOKEN_RE = re.compile(r"[,;/]+")


def _hashed_id(kind, *keys):
    digest = hashlib.sha256(canonical_json(keys).encode("utf-8")).hexdigest()[:40]
    return f"unum-vision-{kind}-{digest}"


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


def _split_clean_tokens(raw_text):
    if not raw_text:
        return ()
    tokens = []
    for part in _SPLIT_TOKEN_RE.split(raw_text):
        cleaned = " ".join(part.split())
        if cleaned and cleaned.casefold() != "none":
            tokens.append(cleaned)
    return tuple(dict.fromkeys(tokens))


def build_payer_organization():
    """Emit the stable managing payer Organization referenced by the Plan-Net Network."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": _PAYER_ORG_NAME,
    }


def build_network_organization():
    """Emit the single canonical Plan-Net Network Organization for Unum First Look Vision."""
    return {
        "resourceType": "Organization",
        "id": NETWORK_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_SYSTEM, "value": NETWORK_ID}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": "Organization/" + PAYER_ORG_ID},
        "name": NETWORK_NAME,
    }


def _extract_trailing_tokens(tokens, credentials, suffixes):
    while len(tokens) > 1 and tokens[0].upper() in _PREFIX_TOKENS:
        tokens.pop(0)
    while len(tokens) > 1 and tokens[-1].upper() in _CREDENTIAL_TOKENS:
        credentials.insert(0, tokens.pop().upper())
    while len(tokens) > 1 and tokens[-1].upper() in _SUFFIX_TOKENS:
        suffixes.insert(0, tokens.pop().upper())


def parse_clinician_name(detail_name, fallback_name):
    """Parse clinician display names into FHIR HumanName plus extracted trailing credentials."""
    chosen = (detail_name or "").strip() or (fallback_name or "").strip()
    require(bool(chosen), "unum_vision_clinician_name_missing")
    credentials = []
    suffixes = []
    is_family_first = False
    if "," in chosen:
        left_raw, right_raw = chosen.split(",", 1)
        left_tokens = [tok.strip(".,") for tok in left_raw.strip().split() if tok.strip(".,")]
        right_tokens = [tok.strip(".,") for tok in right_raw.strip().split() if tok.strip(".,")]
        is_credential_tail = bool(right_tokens) and all(
            tok.upper() in _CREDENTIAL_TOKENS or tok.upper() in _SUFFIX_TOKENS for tok in right_tokens
        )
        if is_credential_tail and len(left_tokens) >= 2:
            raw_tokens = left_tokens + right_tokens
        else:
            is_family_first = True
            family_tokens = left_tokens
            _extract_trailing_tokens(family_tokens, credentials, suffixes)
            given_tokens = right_tokens
    else:
        raw_tokens = [tok.strip(".") for tok in chosen.split() if tok.strip(".")]
    if not is_family_first:
        _extract_trailing_tokens(raw_tokens, credentials, suffixes)
        family_tokens = [raw_tokens.pop()] if raw_tokens else []
        given_tokens = raw_tokens
    _extract_trailing_tokens(given_tokens, credentials, suffixes)
    family = " ".join(family_tokens).strip() or (given_tokens.pop() if given_tokens else chosen)
    name_by_field = {"family": family, "text": chosen}
    if given_tokens:
        name_by_field["given"] = given_tokens
    if suffixes:
        name_by_field["suffix"] = suffixes
    return name_by_field, tuple(dict.fromkeys(credentials))


def _build_location(office_by_field, extra_by_field):
    office_id = office_by_field["practice_office_id"]
    line1 = office_by_field["address1"] or extra_by_field.get("address1", "")
    line2 = office_by_field["address2"] or extra_by_field.get("address2", "")
    city = office_by_field["city"] or extra_by_field.get("city", "")
    state = (office_by_field["state"] or extra_by_field.get("state", "")).upper()
    postal = _format_postal_code(office_by_field["zip"] or extra_by_field.get("zip", ""))
    lines = [line1, *([line2] if line2 and line2 != line1 else [])] if line1 else ([line2] if line2 else [])
    address_by_field = {}
    if lines:
        address_by_field["line"] = lines
    if city:
        address_by_field["city"] = city
    if extra_by_field.get("county"):
        address_by_field["district"] = extra_by_field["county"]
    if re.fullmatch(r"[A-Z]{2}", state):
        address_by_field["state"] = state
    if postal:
        address_by_field["postalCode"] = postal
    require(bool(address_by_field), "unum_vision_address_invalid")
    location_by_field = {
        "resourceType": "Location",
        "id": _hashed_id("loc", office_id),
        "status": "active",
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "address": address_by_field,
    }
    office_name = office_by_field["practice_office_name"] or extra_by_field.get("practice_office_name", "")
    if office_name:
        location_by_field["name"] = office_name
    if phone := _format_phone(office_by_field["phone"] or extra_by_field.get("phone", "")):
        location_by_field["telecom"] = [{"system": "phone", "value": phone}]
    lat_val, lon_val = office_by_field.get("latitude"), office_by_field.get("longitude")
    if lat_val is not None and lon_val is not None:
        location_by_field["position"] = {"latitude": float(lat_val), "longitude": float(lon_val)}
    if extra_by_field.get("is_accessible"):
        location_by_field["extension"] = [
            {
                "url": _PLAN_NET + "accessibility",
                "valueCodeableConcept": {
                    "coding": [
                        {
                            "system": _ACCESSIBILITY_CS,
                            "code": "handiaccess",
                            "display": "Handicap Accessible",
                        }
                    ],
                    "text": "Handicap Accessible",
                },
            }
        ]
    return location_by_field


def _build_office_org_and_affiliation(office_by_field, location_by_field, service_labels, designation_labels):
    office_id = office_by_field["practice_office_id"]
    org_id = _hashed_id("org", office_id)
    org_by_field = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "prvgrp"}]}],
        "name": location_by_field.get("name") or f"Unum First Look Vision Office {office_id}",
    }
    if telecom := location_by_field.get("telecom"):
        org_by_field["telecom"] = telecom
    if address := location_by_field.get("address"):
        org_by_field["address"] = [address]
    affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, location_by_field["id"]),
        "active": True,
        "participatingOrganization": {"reference": "Organization/" + org_id},
        "location": [{"reference": "Location/" + location_by_field["id"]}],
        "network": [{"reference": "Organization/" + NETWORK_ORG_ID}],
    }
    extensions = _office_label_extensions(service_labels, designation_labels)
    if extensions:
        affiliation_by_field["extension"] = extensions
    return org_by_field, affiliation_by_field


def _office_label_extensions(service_labels, designation_labels):
    extensions = [{"url": _SERVICE_SYSTEM, "valueString": svc} for svc in sorted(service_labels)]
    extensions.extend({"url": _DESIGNATION_SYSTEM, "valueString": desig} for desig in sorted(designation_labels))
    return extensions


def _practitioner_id(provider_id, valid_npi):
    if valid_npi:
        return f"unum-vision-npi-{valid_npi}"
    candidate = f"unum-vision-provider-{provider_id}"
    return candidate if len(candidate) <= 64 else _hashed_id("prac", provider_id)


def _build_practitioner(prac_id, valid_npi, prac_state):
    identifiers = []
    if valid_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": valid_npi})
    for pid in sorted(prac_state["provider_ids"]):
        identifiers.append({"system": _PROVIDER_SYSTEM, "value": pid})
    person_by_field = {
        "resourceType": "Practitioner",
        "id": prac_id,
        "active": True,
        "identifier": identifiers,
        "name": [prac_state["human_name"]],
    }
    if prac_state["gender"] in {"male", "female"}:
        person_by_field["gender"] = prac_state["gender"]
    qualifications: list[dict[str, Any]] = [{"code": {"text": cred}} for cred in sorted(prac_state["credentials"])]
    for cert in sorted(prac_state["board_certs"]):
        qualifications.append({"code": {"text": cert}})
    for state_code, lic_num in sorted(prac_state["licenses"]):
        system = f"urn:unum-vision:state-license:{state_code}" if state_code else "urn:unum-vision:state-license"
        label = f"{state_code} Vision License" if state_code else "Vision License"
        qualifications.append({"identifier": [{"system": system, "value": lic_num}], "code": {"text": label}})
    if qualifications:
        person_by_field["qualification"] = qualifications
    if prac_state["languages"]:
        person_by_field["communication"] = [{"text": lang} for lang in sorted(prac_state["languages"])]
    return person_by_field


def _role_specialty_concepts(specialties, credentials):
    concepts = []
    unmapped_specialties = []
    seen_nucc_codes = set()
    for spec in sorted(specialties):
        mapped = _NUCC_BY_SPECIALTY.get(spec.upper())
        if mapped:
            nucc_code, display = mapped
            seen_nucc_codes.add(nucc_code)
            concepts.append(
                {
                    "coding": [
                        {"system": _NUCC_SYSTEM, "code": nucc_code, "display": display},
                    ],
                    "text": display,
                }
            )
        else:
            unmapped_specialties.append(spec)
    for cred in sorted(credentials):
        mapped = _NUCC_BY_CREDENTIAL.get(cred)
        if mapped and mapped[0] not in seen_nucc_codes:
            nucc_code, display = mapped
            seen_nucc_codes.add(nucc_code)
            concepts.append(
                {"coding": [{"system": _NUCC_SYSTEM, "code": nucc_code, "display": display}], "text": display}
            )
    return concepts, tuple(unmapped_specialties)


def _build_practitioner_role(prac_id, loc_id, org_id, role_state):
    network_ref_by_field = {"reference": "Organization/" + NETWORK_ORG_ID}
    extensions = [{"url": _PLAN_NET + "network-reference", "valueReference": network_ref_by_field}]
    if role_state["accepting"] in {"yes", "no"}:
        extensions.append(
            {
                "url": _PLAN_NET + "newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [{"code": "newpt" if role_state["accepting"] == "yes" else "nopt"}]
                        },
                    },
                    {"url": "fromNetwork", "valueReference": network_ref_by_field},
                ],
            }
        )
    concepts, unmapped_specialties = _role_specialty_concepts(role_state["specialties"], role_state["credentials"])
    for spec in unmapped_specialties:
        extensions.append({"url": _SPECIALTY_SYSTEM, "valueString": spec})
    for svc in sorted(role_state["services"]):
        extensions.append({"url": _SERVICE_SYSTEM, "valueString": svc})
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": _hashed_id("role", prac_id, loc_id),
        "active": True,
        "practitioner": {"reference": "Practitioner/" + prac_id},
        "organization": {"reference": "Organization/" + org_id},
        "location": [{"reference": "Location/" + loc_id}],
        "extension": extensions,
    }
    if role_state["phone"]:
        role_by_field["telecom"] = [{"system": "phone", "value": role_state["phone"]}]
    if concepts:
        role_by_field["specialty"] = concepts
    return role_by_field


def _normalize_gender(raw_gender):
    lowered = (raw_gender or "").strip().casefold()
    if lowered in {"m", "male"}:
        return "male"
    if lowered in {"f", "female"}:
        return "female"
    return ""


def _normalize_yes_no(raw_flag):
    lowered = (raw_flag or "").strip().casefold()
    if lowered in {"y", "yes", "true"}:
        return "yes"
    if lowered in {"n", "no", "false"}:
        return "no"
    return ""


def _collect_office_enrichment(capture):
    extra_by_office = {}
    clinician_entries = []
    for office_id, provider_id, display_name, detail_by_field in capture.iter_office_provider_details():
        clinician_entries.append((office_id, provider_id, display_name, detail_by_field))
        if not detail_by_field:
            continue
        extra = extra_by_office.setdefault(
            office_id,
            {"county": "", "is_accessible": False, "services": set(), "designations": set()},
        )
        if not extra["county"] and detail_by_field.get("county"):
            extra["county"] = detail_by_field["county"]
        if _normalize_yes_no(detail_by_field.get("accessibility")) == "yes":
            extra["is_accessible"] = True
        for field_name in ("practice_office_name", "address1", "address2", "city", "state", "zip", "phone"):
            if not extra.get(field_name) and detail_by_field.get(field_name):
                extra[field_name] = detail_by_field[field_name]
        if detail_by_field.get("service"):
            extra["services"].add(detail_by_field["service"])
        if detail_by_field.get("designation") and detail_by_field["designation"].casefold() != "none":
            extra["designations"].add(detail_by_field["designation"])
    return extra_by_office, clinician_entries


def _resolve_provider_npis(clinician_entries):
    observed_by_provider_id = {}
    for _office_id, provider_id, _display_name, detail_by_field in clinician_entries:
        raw_npi = (detail_by_field or {}).get("npid", "")
        if is_valid_npi(raw_npi):
            observed_by_provider_id.setdefault(provider_id, set()).add(raw_npi)
    npi_by_provider_id = {}
    conflicting_provider_ids = set()
    for provider_id, npis in observed_by_provider_id.items():
        if len(npis) == 1:
            npi_by_provider_id[provider_id] = next(iter(npis))
        else:
            conflicting_provider_ids.add(provider_id)
    return npi_by_provider_id, conflicting_provider_ids


def _merge_practitioner_state(
    prac_by_key, prac_id, valid_npi, office_state, provider_id, human_name, all_creds, detail_by_field
):
    pstate_by_field = prac_by_key.setdefault(
        (prac_id, valid_npi),
        {
            "human_name": human_name,
            "gender": "",
            "provider_ids": set(),
            "credentials": set(),
            "board_certs": set(),
            "licenses": set(),
            "languages": set(),
        },
    )
    pstate_by_field["provider_ids"].add(provider_id)
    pstate_by_field["credentials"].update(all_creds)
    if not detail_by_field:
        return
    gender = _normalize_gender(detail_by_field.get("gender"))
    if gender and not pstate_by_field["gender"]:
        pstate_by_field["gender"] = gender
    if detail_by_field.get("board_cert"):
        pstate_by_field["board_certs"].add(detail_by_field["board_cert"])
    if detail_by_field.get("license"):
        pstate_by_field["licenses"].add((office_state, detail_by_field["license"]))
    pstate_by_field["languages"].update(_split_clean_tokens(detail_by_field.get("provider_language")))


def _merge_role_state(role_by_pair, role_key, office_by_field, all_creds, detail_by_field, stats_by_name):
    rstate_by_field = role_by_pair.setdefault(
        role_key,
        {
            "accepting": "",
            "phone": _format_phone(office_by_field["phone"]),
            "specialties": set(),
            "credentials": set(),
            "services": set(office_by_field["services"]),
        },
    )
    rstate_by_field["credentials"].update(all_creds)
    if not detail_by_field:
        return
    if detail_by_field.get("specialty"):
        rstate_by_field["specialties"].add(detail_by_field["specialty"])
        stats_by_name[f"specialty:{detail_by_field['specialty']}"] += 1
    if detail_by_field.get("service"):
        rstate_by_field["services"].add(detail_by_field["service"])
    accepting = _normalize_yes_no(detail_by_field.get("accepting_new_patients"))
    if accepting and not rstate_by_field["accepting"]:
        rstate_by_field["accepting"] = accepting


def _accumulate_clinicians(clinician_entries, offices_by_id, loc_id_by_office, org_id_by_office, extra_by_office):
    """Aggregate practitioner and practitioner-role states across all captured offices."""
    npi_by_provider_id, conflicting_provider_ids = _resolve_provider_npis(clinician_entries)
    prac_by_key = {}
    role_by_pair = {}
    stats_by_name = Counter({"conflicting_npi_provider_ids": len(conflicting_provider_ids)})
    for office_id, provider_id, display_name, detail_by_field in clinician_entries:
        office_by_field = offices_by_id.get(office_id)
        if office_by_field is None:
            continue
        valid_npi = "" if provider_id in conflicting_provider_ids else npi_by_provider_id.get(provider_id, "")
        prac_id = _practitioner_id(provider_id, valid_npi)
        stats_by_name["clinician_office_pairs"] += 1
        stats_by_name["pairs_with_valid_npi" if valid_npi else "pairs_without_npi"] += 1
        human_name, creds = parse_clinician_name((detail_by_field or {}).get("provider_name", ""), display_name)
        all_creds = tuple(dict.fromkeys((*creds, *parse_clinician_name("", display_name)[1])))
        office_state = (
            office_by_field["state"]
            or (detail_by_field or {}).get("state")
            or extra_by_office.get(office_id, {}).get("state", "")
        ).upper()
        _merge_practitioner_state(
            prac_by_key,
            prac_id,
            valid_npi,
            office_state,
            provider_id,
            human_name,
            all_creds,
            detail_by_field,
        )
        role_key = (prac_id, loc_id_by_office[office_id], org_id_by_office[office_id])
        _merge_role_state(role_by_pair, role_key, office_by_field, all_creds, detail_by_field, stats_by_name)
    return prac_by_key, role_by_pair, stats_by_name


def _collect_office_resources(capture, extra_by_office, offices_with_clinicians):
    offices_by_id = {}
    locations_by_id = {}
    orgs_by_id = {
        PAYER_ORG_ID: build_payer_organization(),
        NETWORK_ORG_ID: build_network_organization(),
    }
    affiliations_by_id = {}
    loc_id_by_office = {}
    org_id_by_office = {}
    retail_only_count = 0
    for office_by_field in capture.iter_offices():
        office_id = office_by_field["practice_office_id"]
        offices_by_id[office_id] = office_by_field
        extra_by_field = extra_by_office.get(office_id, {})
        location_by_field = _build_location(office_by_field, extra_by_field)
        service_labels = set(office_by_field["services"]) | set(extra_by_field.get("services", ()))
        desig_labels = set(office_by_field["designations"]) | set(extra_by_field.get("designations", ()))
        org_by_field, aff_by_field = _build_office_org_and_affiliation(
            office_by_field, location_by_field, service_labels, desig_labels
        )
        locations_by_id[location_by_field["id"]] = location_by_field
        orgs_by_id[org_by_field["id"]] = org_by_field
        affiliations_by_id[aff_by_field["id"]] = aff_by_field
        loc_id_by_office[office_id] = location_by_field["id"]
        org_id_by_office[office_id] = org_by_field["id"]
        if office_id not in offices_with_clinicians:
            retail_only_count += 1
    return {
        "offices_by_id": offices_by_id,
        "locations_by_id": locations_by_id,
        "orgs_by_id": orgs_by_id,
        "affiliations_by_id": affiliations_by_id,
        "loc_id_by_office": loc_id_by_office,
        "org_id_by_office": org_id_by_office,
        "retail_only_count": retail_only_count,
    }


def _iter_sorted_m5(office_bundle_by_name, pracs_by_id, roles_by_id):
    families = (
        office_bundle_by_name["locations_by_id"],
        office_bundle_by_name["orgs_by_id"],
        office_bundle_by_name["affiliations_by_id"],
        pracs_by_id,
        roles_by_id,
    )
    for family_by_id in families:
        for resource_id in sorted(family_by_id):
            yield family_by_id[resource_id]


def normalize_and_stage(capture):
    """Build deterministic Plan-Net M5 resources, stage them atomically in SQLite, and return proof telemetry."""
    extra_by_office, clinician_entries = _collect_office_enrichment(capture)
    offices_with_clinicians = {office_id for office_id, *_rest in clinician_entries}
    office_bundle_by_name = _collect_office_resources(capture, extra_by_office, offices_with_clinicians)
    prac_by_key, role_by_pair, stats_by_name = _accumulate_clinicians(
        clinician_entries,
        office_bundle_by_name["offices_by_id"],
        office_bundle_by_name["loc_id_by_office"],
        office_bundle_by_name["org_id_by_office"],
        extra_by_office,
    )
    pracs_by_id = {
        prac_id: _build_practitioner(prac_id, valid_npi, pstate) for (prac_id, valid_npi), pstate in prac_by_key.items()
    }
    roles_by_id = {
        role_by_field["id"]: role_by_field
        for (prac_id, loc_id, org_id), rstate in role_by_pair.items()
        for role_by_field in (_build_practitioner_role(prac_id, loc_id, org_id, rstate),)
    }

    def _build_telemetry(counts_by_family):
        return {
            "normalized_output_only": True,
            "networks_emitted": [NETWORK_ORG_ID],
            "total_offices": len(office_bundle_by_name["offices_by_id"]),
            "retail_only_offices": office_bundle_by_name["retail_only_count"],
            "clinician_office_pairs": int(stats_by_name["clinician_office_pairs"]),
            "unique_practitioners": len(pracs_by_id),
            "clinician_npi_fill": {
                "pairs_with_valid_npi": int(stats_by_name["pairs_with_valid_npi"]),
                "pairs_without_npi": int(stats_by_name["pairs_without_npi"]),
                "conflicting_provider_ids": int(stats_by_name["conflicting_npi_provider_ids"]),
            },
            "resource_counts": counts_by_family,
        }

    counts_by_family = capture.store_resource_blocks(
        _iter_sorted_m5(office_bundle_by_name, pracs_by_id, roles_by_id),
        telemetry_builder=_build_telemetry,
    )
    return _build_telemetry(counts_by_family)

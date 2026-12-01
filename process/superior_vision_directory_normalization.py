# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Superior Vision office/clinician rosters and resolved NPIs into Plan-Net M5 FHIR resources."""

import hashlib
import re
from collections import Counter

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.superior_vision_directory_store import NETWORK_SPEC_BY_CODE, clean_text
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ACCESSIBILITY_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AccessibilityCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_SYSTEM = "urn:superior-vision:network"
_OFFICE_SYSTEM = "urn:superior-vision:office"
_PROVIDER_SYSTEM = "urn:superior-vision:provider"
_TITLE_SYSTEM = "urn:superior-vision:title"
_SPECIALTY_SYSTEM = "urn:superior-vision:specialty"
_SERVICE_SYSTEM = "urn:superior-vision:service"

_DAY_CODE_BY_LABEL = {
    "MON": "mon",
    "TUE": "tue",
    "WED": "wed",
    "THU": "thu",
    "FRI": "fri",
    "SAT": "sat",
    "SUN": "sun",
}
_NUCC_BY_TYPE = {
    "OD": ("152W00000X", "Optometrist"),
    "MD": ("207W00000X", "Ophthalmology"),
    "DO": ("207W00000X", "Ophthalmology"),
    "OP": ("156FX1800X", "Optician"),
}
_NUCC_BY_SPECIALTY = {
    "OPTOMETRIST": ("152W00000X", "Optometrist"),
    "CORNEAL AND CONTACT MANAGEMENT": ("152WC0802X", "Corneal and Contact Management"),
    "LOW VISION REHABILITATION": ("152WL0500X", "Low Vision Rehabilitation"),
    "OCCUPATIONAL VISION": ("152WX0102X", "Occupational Vision"),
    "PEDIATRICS": ("152WP0200X", "Pediatrics"),
    "SPORTS VISION": ("152WS0006X", "Sports Vision"),
    "VISION THERAPY": ("152WV0400X", "Vision Therapy"),
    "OPHTHALMOLOGY": ("207W00000X", "Ophthalmology"),
    "RETINA SPECIALIST": ("207WX0107X", "Retina Specialist"),
    "GLAUCOMA SPECIALIST": ("207WX0009X", "Glaucoma Specialist"),
    "PEDIATRIC OPHTHALMOLOGY AND STRABISMUS SPECIALIST": (
        "207WX0110X",
        "Pediatric Ophthalmology and Strabismus Specialist",
    ),
    "OPHTHALMIC PLASTIC AND RECONSTRUCTIVE SURGERY": (
        "207WX0200X",
        "Ophthalmic Plastic and Reconstructive Surgery",
    ),
    "OPTICIAN": ("156FX1800X", "Optician"),
    "EYEWEAR SUPPLIER (EQUIPMENT, NOT THE SERVICE)": ("332H00000X", "Eyewear Supplier"),
}
_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_CLOCK_RE = re.compile(r"^\s*(\d{1,2})(?::(\d{2}))?\s*(AM|PM)\s*$", re.I)


def _hashed_id(kind, *keys):
    digest = hashlib.sha256(canonical_json(keys).encode()).hexdigest()[:40]
    return f"superior-vision-{kind}-{digest}"


def _parse_clock(token):
    matched = _CLOCK_RE.match(token or "")
    if not matched:
        return None
    hour = int(matched.group(1))
    minute = int(matched.group(2) or "0")
    suffix = matched.group(3).upper()
    if not (1 <= hour <= 12 and 0 <= minute <= 59):
        return None
    hour_24 = (hour % 12) + (12 if suffix == "PM" else 0)
    return f"{hour_24:02d}:{minute:02d}:00"


def _hours_of_operation(office_by_field):
    entries = []
    for hour_entry in office_by_field.get("OfficeHours") or ():
        day_code = _DAY_CODE_BY_LABEL.get(clean_text(hour_entry, "Day").upper()[:3])
        opening = _parse_clock(clean_text(hour_entry, "StartTime"))
        closing = _parse_clock(clean_text(hour_entry, "EndTime"))
        if day_code and opening and closing:
            entries.append({"daysOfWeek": [day_code], "openingTime": opening, "closingTime": closing})
    return entries


def _format_postal_code(zip_digits):
    if len(zip_digits) >= 9:
        return f"{zip_digits[:5]}-{zip_digits[5:9]}"
    return zip_digits[:5]


def _format_phone(raw_phone, raw_ext):
    digits = re.sub(r"\D", "", raw_phone or "")
    if not digits:
        return ""
    formatted = f"({digits[:3]}) {digits[3:6]}-{digits[6:10]}" if len(digits) == 10 else raw_phone.strip()
    ext = (raw_ext or "").strip()
    return f"{formatted} ext. {ext}" if ext else formatted


def network_organizations(selected_networks):
    """Emit Plan-Net Network Organizations for every configured Superior Vision network."""
    organizations = []
    for code in selected_networks:
        if code not in NETWORK_SPEC_BY_CODE:
            raise ValueError("superior_vision_directory_network_invalid")
        net_code, org_id, display_name = NETWORK_SPEC_BY_CODE[code]
        organizations.append(
            {
                "resourceType": "Organization",
                "id": org_id,
                "active": True,
                "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
                "identifier": [{"system": _NETWORK_SYSTEM, "value": net_code}],
                "type": [
                    {"coding": [{"system": "http://terminology.hl7.org/CodeSystem/organization-type", "code": "ntwk"}]}
                ],
                "name": display_name,
            }
        )
    return organizations


def _build_location(office_by_field):
    office_id = office_by_field["OfficeId"]
    line1 = clean_text(office_by_field, "Address1")
    line2 = clean_text(office_by_field, "Address2")
    city = clean_text(office_by_field, "City")
    state = clean_text(office_by_field, "State").upper()
    zip_digits = re.sub(r"\D", "", clean_text(office_by_field, "Zip"))
    if not (line1 and city and re.fullmatch(r"[A-Z]{2}", state) and len(zip_digits) >= 5):
        raise ValueError("superior_vision_directory_address_invalid")
    lines = [line1, *([line2] if line2 and line2 != line1 else [])]
    address_by_field = {
        "line": lines,
        "city": city,
        "state": state,
        "postalCode": _format_postal_code(zip_digits),
    }
    if county := clean_text(office_by_field, "County"):
        address_by_field["district"] = county
    location_by_field = {
        "resourceType": "Location",
        "id": _hashed_id("loc", office_id),
        "status": "active",
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "address": address_by_field,
    }
    name = clean_text(office_by_field, "OfficeName") or clean_text(office_by_field, "PracticeName")
    if name:
        location_by_field["name"] = name
    if phone := _format_phone(clean_text(office_by_field, "ContactPhone"), clean_text(office_by_field, "ContactExt")):
        location_by_field["telecom"] = [{"system": "phone", "value": phone}]
    lat_val, lon_val = office_by_field.get("LATITUDE"), office_by_field.get("LONGITUDE")
    if lat_val is not None and lon_val is not None:
        location_by_field["position"] = {"latitude": float(lat_val), "longitude": float(lon_val)}
    if hours := _hours_of_operation(office_by_field):
        location_by_field["hoursOfOperation"] = hours
    if clean_text(office_by_field, "WheelchairAccess").upper() in {"Y", "YES"}:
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


def _build_office_org_and_affiliation(office_by_field, location_by_field, network_org_ids):
    office_id = office_by_field["OfficeId"]
    org_id = _hashed_id("org", office_id)
    org_by_field = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "name": location_by_field.get("name") or f"Superior Vision Office {office_id}",
    }
    if telecom := location_by_field.get("telecom"):
        org_by_field["telecom"] = telecom
    affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, location_by_field["id"]),
        "active": True,
        "participatingOrganization": {"reference": "Organization/" + org_id},
        "location": [{"reference": "Location/" + location_by_field["id"]}],
        "network": [{"reference": "Organization/" + net_id} for net_id in sorted(network_org_ids)],
    }
    return org_by_field, affiliation_by_field


def _parsed_human_name(first_name, last_name):
    family_tokens = [tok.strip(".,") for tok in (last_name or "").split() if tok.strip(".,")]
    given_tokens = [tok.strip(".,") for tok in (first_name or "").split() if tok.strip(".,")]
    suffixes = []
    while len(family_tokens) > 1 and family_tokens[-1].upper() in _SUFFIXES:
        suffixes.insert(0, family_tokens.pop())
    while len(given_tokens) > 1 and given_tokens[-1].upper() in _SUFFIXES:
        suffixes.insert(0, given_tokens.pop())
    family = " ".join(family_tokens)
    if not family and given_tokens:
        family = given_tokens.pop()
    if not family:
        raise ValueError("superior_vision_directory_clinician_name_missing")
    name_by_field = {"family": family}
    if given_tokens:
        name_by_field["given"] = given_tokens
    if suffixes:
        name_by_field["suffix"] = suffixes
    return name_by_field


def _practitioner_id(provider_id, valid_npi):
    if valid_npi:
        return f"superior-vision-npi-{valid_npi}"
    candidate = f"superior-vision-provider-{provider_id}"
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
        "name": [_parsed_human_name(prac_state["first_name"], prac_state["last_name"])],
    }
    if prac_state["sex"] in {"M", "F"}:
        person_by_field["gender"] = "male" if prac_state["sex"] == "M" else "female"
    qualifications = [{"code": {"text": ptype}} for ptype in sorted(prac_state["types"])]
    for st_code, lic in sorted(prac_state["licenses"]):
        qualifications.append(
            {
                "identifier": [{"system": f"urn:superior-vision:state-license:{st_code}", "value": lic}],
                "code": {"text": f"{st_code} Vision License"},
            }
        )
    if qualifications:
        person_by_field["qualification"] = qualifications
    if prac_state["languages"]:
        person_by_field["communication"] = [{"text": lang} for lang in sorted(prac_state["languages"])]
    return person_by_field


def _specialty_concepts(types, specialties, services):
    concepts = []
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
                        {"system": _SPECIALTY_SYSTEM, "code": spec, "display": spec},
                    ],
                    "text": display,
                }
            )
        else:
            concepts.append({"coding": [{"system": _SPECIALTY_SYSTEM, "code": spec}], "text": spec})
    for ptype in sorted(types):
        mapped = _NUCC_BY_TYPE.get(ptype)
        if mapped and mapped[0] not in seen_nucc_codes:
            nucc_code, display = mapped
            seen_nucc_codes.add(nucc_code)
            concepts.append(
                {
                    "coding": [
                        {"system": _NUCC_SYSTEM, "code": nucc_code, "display": display},
                        {"system": _TITLE_SYSTEM, "code": ptype},
                    ],
                    "text": display,
                }
            )
        elif not mapped:
            concepts.append({"coding": [{"system": _TITLE_SYSTEM, "code": ptype}], "text": ptype})
    for svc_code, svc_name in sorted(services):
        svc_coding_by_field = {"system": _SERVICE_SYSTEM, "code": svc_code}
        if svc_name:
            svc_coding_by_field["display"] = svc_name
        concepts.append({"coding": [svc_coding_by_field], "text": svc_name or svc_code})
    return concepts


def _build_practitioner_role(prac_id, loc_id, role_state):
    extensions = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": "Organization/" + net_id}}
        for net_id in sorted(role_state["networks"])
    ]
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": _hashed_id("role", prac_id, loc_id),
        "active": True,
        "practitioner": {"reference": "Practitioner/" + prac_id},
        "location": [{"reference": "Location/" + loc_id}],
        "extension": extensions,
    }
    if concepts := _specialty_concepts(role_state["types"], role_state["specialties"], role_state["services"]):
        role_by_field["specialty"] = concepts
    return role_by_field


def _record_clinician_state(prac_by_key, role_by_pair, context_tuple, clinician_by_field, net_org_ids, stats):
    office_id, provider_id, state_code, loc_id, office_services, valid_npi = context_tuple
    prac_id = _practitioner_id(provider_id, valid_npi)
    if valid_npi:
        stats["clinician_offices_with_npi"] += 1
    else:
        stats["clinician_offices_on_publisher_ids"] += 1
    stats["clinician_office_pairs"] += 1

    first_name = clean_text(clinician_by_field, "ProviderFirstName")
    last_name = clean_text(clinician_by_field, "ProviderLastName")
    sex = clean_text(clinician_by_field, "ProviderSex").upper()
    ptype = clean_text(clinician_by_field, "ProviderType").upper()
    lic = clean_text(clinician_by_field, "PrimaryLicenseNumber")

    pstate = prac_by_key.setdefault(
        (prac_id, valid_npi),
        {
            "first_name": first_name,
            "last_name": last_name,
            "sex": sex if sex in {"M", "F"} else "",
            "provider_ids": set(),
            "types": set(),
            "licenses": set(),
            "languages": set(),
        },
    )
    if not pstate["first_name"] and first_name:
        pstate["first_name"] = first_name
    if not pstate["last_name"] and last_name:
        pstate["last_name"] = last_name
    if not pstate["sex"] and sex in {"M", "F"}:
        pstate["sex"] = sex
    pstate["provider_ids"].add(provider_id)
    if ptype:
        pstate["types"].add(ptype)
    if lic and lic not in {"0", "0000000000"}:
        pstate["licenses"].add((state_code, lic))
    pstate["languages"].update(clinician_by_field.get("LanguagesSpoken") or ())

    rstate = role_by_pair.setdefault(
        (prac_id, loc_id),
        {"networks": set(), "types": set(), "specialties": set(), "services": set()},
    )
    rstate["networks"].update(net_org_ids)
    if ptype:
        rstate["types"].add(ptype)
    for spec_field in ("ProviderSpecialtyPrimary", "ProviderSpecialtyOther"):
        if spec_val := clean_text(clinician_by_field, spec_field):
            rstate["specialties"].add(spec_val)
    rstate["services"].update(office_services)


def _selected_network_org_ids(network_codes, selected_set):
    return tuple(NETWORK_SPEC_BY_CODE[code][1] for code in network_codes if code in selected_set)


def _collect_office_resources(offices_by_id, office_networks_by_id, selected_networks, stats_map):
    selected_set = set(selected_networks)
    locations_by_id = {}
    organizations_by_id = {org["id"]: org for org in network_organizations(selected_networks)}
    affiliations_by_id = {}
    services_by_office = {}
    loc_id_by_office = {}
    for office_id in sorted(offices_by_id):
        net_org_ids = _selected_network_org_ids(office_networks_by_id.get(office_id, ()), selected_set)
        if not net_org_ids:
            continue
        office_by_field = offices_by_id[office_id]
        location_by_field = _build_location(office_by_field)
        loc_id = location_by_field["id"]
        loc_id_by_office[office_id] = loc_id
        locations_by_id[loc_id] = location_by_field
        office_org, affiliation = _build_office_org_and_affiliation(office_by_field, location_by_field, net_org_ids)
        organizations_by_id[office_org["id"]] = office_org
        affiliations_by_id[affiliation["id"]] = affiliation
        services_by_office[office_id] = tuple(
            (svc["Code"], svc.get("Name") or "") for svc in office_by_field.get("Services") or ()
        )
        stats_map["total_offices"] += 1
    return locations_by_id, organizations_by_id, affiliations_by_id, loc_id_by_office, services_by_office


def _collect_clinician_resources(
    clinician_entries,
    clinician_networks_by_pair,
    npi_by_pair,
    loc_id_by_office,
    services_by_office,
    selected_set,
    stats_map,
):
    prac_by_key = {}
    role_by_pair = {}
    offices_with_clinicians = set()
    for office_id, provider_id, state_code, clinician_by_field in clinician_entries:
        loc_id = loc_id_by_office.get(office_id)
        if loc_id is None:
            continue
        net_org_ids = _selected_network_org_ids(
            clinician_networks_by_pair.get((office_id, provider_id), ()), selected_set
        )
        if not net_org_ids:
            continue
        offices_with_clinicians.add(office_id)
        resolved = npi_by_pair.get((office_id, provider_id))
        valid_npi = resolved if is_valid_npi(resolved) else None
        _record_clinician_state(
            prac_by_key,
            role_by_pair,
            (office_id, provider_id, state_code, loc_id, services_by_office[office_id], valid_npi),
            clinician_by_field,
            net_org_ids,
            stats_map,
        )
    stats_map["retail_only_offices"] = stats_map["total_offices"] - len(offices_with_clinicians)
    return prac_by_key, role_by_pair


def iter_normalized_resources(
    offices_by_id,
    office_networks_by_id,
    clinician_entries,
    clinician_networks_by_pair,
    npi_by_pair,
    selected_networks,
    stats=None,
):
    """Stream normalized Plan-Net M5 resources in canonical family and ID order."""
    stats_map = stats if stats is not None else Counter()
    locations_by_id, organizations_by_id, affiliations_by_id, loc_id_by_office, services_by_office = (
        _collect_office_resources(offices_by_id, office_networks_by_id, selected_networks, stats_map)
    )
    prac_by_key, role_by_pair = _collect_clinician_resources(
        clinician_entries,
        clinician_networks_by_pair,
        npi_by_pair,
        loc_id_by_office,
        services_by_office,
        set(selected_networks),
        stats_map,
    )
    for loc_id in sorted(locations_by_id):
        yield locations_by_id.pop(loc_id)
    for org_id in sorted(organizations_by_id):
        yield organizations_by_id.pop(org_id)
    for aff_id in sorted(affiliations_by_id):
        yield affiliations_by_id.pop(aff_id)
    for (prac_id, valid_npi), pstate in sorted(prac_by_key.items(), key=lambda pair: pair[0][0]):
        yield _build_practitioner(prac_id, valid_npi, pstate)
    ordered_roles = sorted((_hashed_id("role", pid, lid), pid, lid) for pid, lid in role_by_pair)
    for _role_id, prac_id, loc_id in ordered_roles:
        yield _build_practitioner_role(prac_id, loc_id, role_by_pair.pop((prac_id, loc_id)))


def normalize_and_stage(capture, selected_networks):
    """Build deterministic Plan-Net M5 resources, stage them in capture, and return telemetry."""
    offices_by_id = {office["OfficeId"]: office for office in capture.iter_offices()}
    office_networks_by_id = capture.office_networks_map()
    clinician_entries = list(capture.iter_clinicians())
    clinician_networks_by_pair = capture.clinician_networks_map()
    npi_by_pair = capture.npi_lookup_map()
    stats = Counter()
    counts_by_family = capture.store_resource_blocks(
        iter_normalized_resources(
            offices_by_id,
            office_networks_by_id,
            clinician_entries,
            clinician_networks_by_pair,
            npi_by_pair,
            selected_networks,
            stats=stats,
        )
    )
    telemetry_by_field = {
        "resource_counts": counts_by_family,
        "selected_networks": list(selected_networks),
        "total_offices": stats["total_offices"],
        "retail_only_offices": stats["retail_only_offices"],
        "clinician_office_pairs": stats["clinician_office_pairs"],
        "clinician_npi_fill": {
            "with_valid_npi": stats["clinician_offices_with_npi"],
            "on_publisher_ids": stats["clinician_offices_on_publisher_ids"],
        },
        "npi_resolution_by_tier": capture.npi_tier_counts(),
    }
    capture.set_meta("normalization_telemetry", telemetry_by_field)
    return telemetry_by_field

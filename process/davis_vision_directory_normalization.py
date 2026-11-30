# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Davis Vision directory rows and details into Plan-Net M5 FHIR resources."""

import hashlib
import re
from collections import Counter, defaultdict
from datetime import datetime

from process.davis_vision_directory_store import clean_text
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ACCESSIBILITY_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AccessibilityCS"
_DAVIS_ACCESSIBILITY_SYSTEM = "urn:davis-vision:accessibility"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_OFFICE_SYSTEM = "urn:davis-vision:office"
_PROVIDER_SYSTEM = "urn:davis-vision:provider"
_NETWORK_SYSTEM = "urn:davis-vision:network"
_MEDICAID_SYSTEM = "urn:davis-vision:medicaid-id"
_TITLE_SYSTEM = "urn:davis-vision:title"
_SERVICE_SYSTEM = "urn:davis-vision:service"

_DAY_FIELDS = (
    ("MondayHours", "mon"),
    ("TuesdayHours", "tue"),
    ("WednesdayHours", "wed"),
    ("ThursdayHours", "thu"),
    ("FridayHours", "fri"),
    ("SaturdayHours", "sat"),
    ("SundayHours", "sun"),
)
_ACCESSIBILITY_FLAGS = (
    ("AdaCompliant", _ACCESSIBILITY_CS, "adacomp", "ADA Compliant"),
    ("HandicapBuildingAccess", _DAVIS_ACCESSIBILITY_SYSTEM, "bldg", "Handicap Building Access"),
    ("HandicapParkingAccess", _DAVIS_ACCESSIBILITY_SYSTEM, "park", "Handicap Parking Access"),
    ("HandicapRestroomAccess", _DAVIS_ACCESSIBILITY_SYSTEM, "rest", "Handicap Restroom Access"),
    ("HandicapExamRoomAccess", _DAVIS_ACCESSIBILITY_SYSTEM, "examrm", "Handicap Exam Room Access"),
    ("HandicapExamEquipmentAccess", _DAVIS_ACCESSIBILITY_SYSTEM, "exameq", "Handicap Exam Equipment Access"),
)
_NETWORK_TOKEN_RE = re.compile(r"^[A-Za-z0-9.]+$")
_NUCC_BY_TITLE = {
    "OD": ("152W00000X", "Optometrist"),
    "MD": ("207W00000X", "Ophthalmology"),
    "DO": ("207W00000X", "Ophthalmology"),
}
_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_TIME_RANGE_RE = re.compile(
    r"^\s*(\d{1,4}(?::\d{2})?\s*(?:AM|PM))\s*[-–]\s*(\d{1,4}(?::\d{2})?\s*(?:AM|PM))\s*$",
    re.I,
)
_DISCLAIMER_DATE_RE = re.compile(
    r"current as of\s+(?:[A-Za-z]+,\s+)?([A-Za-z]+\s+\d{1,2},\s+\d{4})",
    re.I,
)


def _hashed_id(kind, *keys):
    digest = hashlib.sha256(canonical_json(keys).encode()).hexdigest()[:40]
    return f"davis-{kind}-{digest}"


def parse_disclaimer_date(message):
    """Extract ISO listing date from ProviderDisclaimerMessage when present."""
    if not isinstance(message, str) or not message.strip():
        return None
    normalized = " ".join(message.replace("\xa0", " ").split())
    matched = _DISCLAIMER_DATE_RE.search(normalized)
    if not matched:
        return None
    try:
        return datetime.strptime(matched.group(1), "%B %d, %Y").date().isoformat()
    except ValueError:
        return None


def _parse_clock_token(token):
    cleaned = re.sub(r"\s+", "", token.upper())
    suffix = cleaned[-2:]
    digits = cleaned[:-2].replace(":", "")
    if suffix not in {"AM", "PM"} or not digits.isdigit():
        return None
    if len(digits) <= 2:
        hour, minute = int(digits), 0
    elif len(digits) == 3:
        hour, minute = int(digits[0]), int(digits[1:])
    elif len(digits) == 4:
        hour, minute = int(digits[:2]), int(digits[2:])
    else:
        return None
    if not (1 <= hour <= 12 and 0 <= minute <= 59):
        return None
    hour_24 = (hour % 12) + (12 if suffix == "PM" else 0)
    return f"{hour_24:02d}:{minute:02d}:00"


def _hours_of_operation(detail):
    if not detail:
        return []
    entries = []
    for field, day_code in _DAY_FIELDS:
        raw_hours = clean_text(detail, field)
        if not raw_hours or raw_hours.casefold() == "closed":
            continue
        matched = _TIME_RANGE_RE.match(raw_hours)
        if not matched:
            continue
        opening = _parse_clock_token(matched.group(1))
        closing = _parse_clock_token(matched.group(2))
        if opening and closing:
            entries.append({"daysOfWeek": [day_code], "openingTime": opening, "closingTime": closing})
    return entries


def _accessibility_extensions(row_entry, detail):
    extensions = []
    seen_codes = set()
    if detail:
        for field, system, code, display in _ACCESSIBILITY_FLAGS:
            val = clean_text(detail, field).casefold()
            if val in {"yes", "y", "true"}:
                seen_codes.add(code)
                extensions.append(
                    {
                        "url": _PLAN_NET + "accessibility",
                        "valueCodeableConcept": {
                            "coding": [{"system": system, "code": code, "display": display}],
                            "text": display,
                        },
                    }
                )
    if clean_text(row_entry, "HandiCapAccess").upper() in {"Y", "YES"} and "bldg" not in seen_codes:
        extensions.append(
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
        )
    return extensions


def _address_tuple(row_entry):
    line1 = clean_text(row_entry, "ProviderPrimaryAddress1") or clean_text(row_entry, "StreetAddress")
    line2 = clean_text(row_entry, "ProviderPrimaryAddress2")
    line3 = clean_text(row_entry, "ProviderPrimaryAddress3")
    city = clean_text(row_entry, "City")
    state = clean_text(row_entry, "State").upper()
    zip5 = clean_text(row_entry, "ZipCode")[:5]
    county = clean_text(row_entry, "County")
    if not (line1 and city and re.fullmatch(r"[A-Z]{2}", state) and re.fullmatch(r"[0-9]{5}", zip5)):
        raise ValueError("davis_vision_directory_address_invalid")
    lines = [line1]
    for extra in (line2, line3):
        if extra and extra not in lines:
            lines.append(extra)
    return (tuple(lines), city, state, zip5, county)


def _address_key(addr_tuple):
    lines, city, state, zip5, _county = addr_tuple
    normalized_lines = tuple(" ".join(line.upper().split()) for line in lines)
    return (normalized_lines, city.upper(), state, zip5)


def _parsed_person_name(raw_name):
    if not raw_name:
        raise ValueError("davis_vision_directory_practitioner_name_missing")
    suffixes = []
    if "," in raw_name:
        family_part, given_part = raw_name.split(",", 1)
    else:
        tokens = [tok.strip(".,") for tok in raw_name.split() if tok.strip(".,")]
        while len(tokens) > 2 and tokens[-1].upper() in _SUFFIXES:
            suffixes.insert(0, tokens.pop())
        family_part, given_part = (tokens[-1], " ".join(tokens[:-1])) if len(tokens) > 1 else (raw_name, "")
    family = family_part.strip()
    given_tokens = [tok.strip(".,") for tok in given_part.split() if tok.strip(".,")]
    while len(given_tokens) > 1 and given_tokens[-1].upper() in _SUFFIXES:
        suffixes.insert(0, given_tokens.pop())
    if not family:
        raise ValueError("davis_vision_directory_practitioner_name_missing")
    name_by_field = {"family": family}
    if given_tokens:
        name_by_field["given"] = given_tokens
    if suffixes:
        name_by_field["suffix"] = suffixes
    return name_by_field


def _network_resource(group_code, panel_code):
    candidate = f"davis-network-{group_code.lower()}-{panel_code.lower()}"
    if _NETWORK_TOKEN_RE.fullmatch(group_code) and _NETWORK_TOKEN_RE.fullmatch(panel_code) and len(candidate) <= 64:
        net_id = candidate
    else:
        net_id = _hashed_id("network", group_code, panel_code)
    return {
        "resourceType": "Organization",
        "id": net_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_SYSTEM, "value": f"{group_code}:{panel_code}"}],
        "type": [{"coding": [{"system": "http://terminology.hl7.org/CodeSystem/organization-type", "code": "ntwk"}]}],
        "name": f"Davis Vision {group_code} {panel_code}",
    }


def _office_telecom(row_entry, detail):
    points = []
    if phone := clean_text(row_entry, "ProviderPhone"):
        points.append({"system": "phone", "value": phone})
    if detail:
        website = clean_text(detail, "FullWebsiteUrl") or clean_text(detail, "Website")
        if website:
            points.append({"system": "url", "value": website})
        if email := clean_text(detail, "Email"):
            points.append({"system": "email", "value": email})
    return points


def _build_location_resource(loc_id, provider_number, addr_tuple, row_entry, detail):
    lines, city, state, zip5, county = addr_tuple
    address_by_field = {"line": list(lines), "city": city, "state": state, "postalCode": zip5}
    if county:
        address_by_field["district"] = county
    location_by_field = {
        "resourceType": "Location",
        "id": loc_id,
        "status": "active",
        "identifier": [{"system": _OFFICE_SYSTEM, "value": provider_number}],
        "address": address_by_field,
    }
    name = (
        clean_text(row_entry, "ProviderDbaName")
        or clean_text(row_entry, "DisplayName")
        or clean_text(row_entry, "FullName")
    )
    if name:
        location_by_field["name"] = name
    if telecom := _office_telecom(row_entry, detail):
        location_by_field["telecom"] = telecom
    if hours := _hours_of_operation(detail):
        location_by_field["hoursOfOperation"] = hours
    if acc := _accessibility_extensions(row_entry, detail):
        location_by_field["extension"] = acc
    return location_by_field


def _build_office_org_and_affiliation(loc_key, provider_number, location_by_field, detail, network_ids):
    org_id = _hashed_id("org", *loc_key)
    identifiers = [{"system": _OFFICE_SYSTEM, "value": provider_number}]
    office_npi = clean_text(detail, "ProviderNpiNumber") if detail else ""
    valid_office_npi = office_npi if is_valid_npi(office_npi) else None
    if valid_office_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": valid_office_npi})
    medicaid_id = clean_text(detail, "MedicaidId") if detail else ""
    if medicaid_id:
        identifiers.append({"system": _MEDICAID_SYSTEM, "value": medicaid_id})
    org_by_field = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "identifier": identifiers,
        "name": location_by_field.get("name") or f"Davis Vision Office {provider_number}",
    }
    if telecom := location_by_field.get("telecom"):
        org_by_field["telecom"] = telecom
    aff_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, location_by_field["id"]),
        "active": True,
        "participatingOrganization": {"reference": "Organization/" + org_id},
        "location": [{"reference": "Location/" + location_by_field["id"]}],
        "network": [{"reference": "Organization/" + net_id} for net_id in sorted(network_ids)],
    }
    return org_by_field, aff_by_field, bool(valid_office_npi)


def _split_languages(raw_text):
    if not raw_text:
        return ()
    return tuple(part.strip() for part in re.split(r"[,;/]", raw_text) if part.strip())


def _build_practitioner(prac_id, valid_npi, state_map):
    identifiers = []
    if valid_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": valid_npi})
    for pnum, anum in sorted(state_map["pairs"]):
        identifiers.append({"system": _PROVIDER_SYSTEM, "value": f"{pnum}:{anum}"})
    person_by_field = {
        "resourceType": "Practitioner",
        "id": prac_id,
        "active": True,
        "identifier": identifiers,
        "name": [_parsed_person_name(state_map["name"])],
    }
    gender = state_map["gender"]
    if gender in {"M", "F"}:
        person_by_field["gender"] = "male" if gender == "M" else "female"
    qualifications: list[dict] = [{"code": {"text": title}} for title in sorted(state_map["titles"])]
    for st_code, lic in sorted(state_map["licenses"]):
        qualifications.append(
            {
                "identifier": [{"system": f"urn:davis-vision:state-license:{st_code}", "value": lic}],
                "code": {"text": f"{st_code} License"},
            }
        )
    if qualifications:
        person_by_field["qualification"] = qualifications
    if state_map["languages"]:
        person_by_field["communication"] = [{"text": lang} for lang in sorted(state_map["languages"])]
    return person_by_field


def _specialty_concepts(titles, services):
    concepts = []
    for title in sorted(titles):
        if title in _NUCC_BY_TITLE:
            nucc_code, display = _NUCC_BY_TITLE[title]
            concepts.append(
                {
                    "coding": [
                        {"system": _NUCC_SYSTEM, "code": nucc_code, "display": display},
                        {"system": _TITLE_SYSTEM, "code": title},
                    ],
                    "text": display,
                }
            )
        else:
            concepts.append({"coding": [{"system": _TITLE_SYSTEM, "code": title}], "text": title})
    for code, desc in sorted(services):
        concepts.append(
            {
                "coding": [{"system": _SERVICE_SYSTEM, "code": code, **({"display": desc} if desc else {})}],
                "text": desc or code,
            }
        )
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
    if concepts := _specialty_concepts(role_state["titles"], role_state["services"]):
        role_by_field["specialty"] = concepts
    return role_by_field


def _scan_address_multiplicity(capture):
    addrs_by_office = defaultdict(set)
    for row_entry in capture.iter_provider_rows():
        addrs_by_office[row_entry["ProviderNumber"]].add(_address_key(_address_tuple(row_entry)))
    return {pnum for pnum, keys in addrs_by_office.items() if len(keys) > 1}


def _record_clinician(prac_by_key, role_by_pair, row_entry, detail, loc_id, net_id, stats):
    pnum = row_entry["ProviderNumber"]
    anum = row_entry["ProviderAssociateNumber"]
    raw_npi = clean_text(detail, "ProviderNpiNumber") if detail else ""
    valid_npi = raw_npi if is_valid_npi(raw_npi) else None
    if valid_npi:
        prac_id = f"davis-npi-{valid_npi}"
        stats["clinicians_with_npi"] += 1
    else:
        prac_id = _hashed_id("prac", pnum, anum)
        stats["clinicians_on_publisher_ids"] += 1
    stats["clinician_pairs"] += 1

    name_text = (
        clean_text(row_entry, "FullName")
        or clean_text(row_entry, "ProviderFullName")
        or clean_text(row_entry, "DisplayName")
    )
    title = clean_text(row_entry, "Title").upper()
    lic = clean_text(row_entry, "StateLicense") or (clean_text(detail, "StateLicense") if detail else "")
    state_code = row_entry["State"]
    stats["clinician_keys"].add((state_code, lic.upper(), title, " ".join(name_text.upper().split())))

    pstate = prac_by_key.setdefault(
        (prac_id, valid_npi),
        {
            "name": name_text,
            "gender": clean_text(row_entry, "GenderCode").upper(),
            "pairs": set(),
            "titles": set(),
            "licenses": set(),
            "languages": set(),
        },
    )
    if not pstate["name"] and name_text:
        pstate["name"] = name_text
    gender = clean_text(row_entry, "GenderCode").upper()
    if not pstate["gender"] and gender in {"M", "F"}:
        pstate["gender"] = gender
    pstate["pairs"].add((pnum, anum))
    if title:
        pstate["titles"].add(title)
    if lic:
        pstate["licenses"].add((state_code, lic))
    pstate["languages"].update(_split_languages(clean_text(row_entry, "AltLanguages")))
    if detail:
        pstate["languages"].update(_split_languages(clean_text(detail, "LanguagesSpoken")))

    rstate = role_by_pair.setdefault(
        (prac_id, loc_id),
        {"networks": set(), "titles": set(), "services": set()},
    )
    rstate["networks"].add(net_id)
    if title:
        rstate["titles"].add(title)
    if scode := clean_text(row_entry, "ServiceCode"):
        rstate["services"].add((scode, clean_text(row_entry, "ServiceDescription")))


def _collect_office_and_network_resources(state_by_name):
    built_locations = []
    orgs_by_id = {org["id"]: org for org in state_by_name["networks_by_pair"].values()}
    affiliations = []
    for loc_key in sorted(state_by_name["locations_by_key"]):
        addr_tuple, row_entry, office_detail = state_by_name["locations_by_key"][loc_key]
        loc_res = _build_location_resource(
            _hashed_id("loc", *loc_key), loc_key[0], addr_tuple, row_entry, office_detail
        )
        built_locations.append(loc_res)
        _orow, odetail = (
            state_by_name["office_row_by_key"].get(loc_key) or state_by_name["fallback_row_by_key"][loc_key]
        )
        office_org, aff, has_npi = _build_office_org_and_affiliation(
            loc_key, loc_key[0], loc_res, odetail, state_by_name["nets_by_loc_key"][loc_key]
        )
        if has_npi:
            state_by_name["offices_with_npi"] += 1
        orgs_by_id[office_org["id"]] = office_org
        affiliations.append(aff)
    return built_locations, orgs_by_id, affiliations


def _emit_normalized_resources(state_by_name):
    built_locations, orgs_by_id, affiliations = _collect_office_and_network_resources(state_by_name)
    for loc_res in sorted(built_locations, key=lambda item: item["id"]):
        yield loc_res
    for org_id in sorted(orgs_by_id):
        yield orgs_by_id[org_id]
    for aff in sorted(affiliations, key=lambda item: item["id"]):
        yield aff
    for (prac_id, valid_npi), pstate in sorted(state_by_name["prac_by_key"].items(), key=lambda item: item[0][0]):
        yield _build_practitioner(prac_id, valid_npi, pstate)
    for (prac_id, loc_id), rstate in sorted(
        state_by_name["role_by_pair"].items(),
        key=lambda item: _hashed_id("role", item[0][0], item[0][1]),
    ):
        yield _build_practitioner_role(prac_id, loc_id, rstate)


def _init_normalization_state():
    return {
        "networks_by_pair": {},
        "locations_by_key": {},
        "office_row_by_key": {},
        "fallback_row_by_key": {},
        "nets_by_loc_key": defaultdict(set),
        "prac_by_key": {},
        "role_by_pair": {},
        "status_counts": Counter(),
        "indicator_counts": Counter(),
        "affiliation_counts": Counter(),
        "clinician_pairs": 0,
        "clinicians_with_npi": 0,
        "clinicians_on_publisher_ids": 0,
        "office_000_count": 0,
        "offices_with_npi": 0,
        "clinician_keys": set(),
    }


def _ingest_row_for_normalization(capture, row_entry, multi_addr_offices, state_by_name):
    pnum, anum = row_entry["ProviderNumber"], row_entry["ProviderAssociateNumber"]
    addr_tuple = _address_tuple(row_entry)
    loc_key = (pnum, _address_key(addr_tuple)) if pnum in multi_addr_offices else (pnum,)
    loc_id = _hashed_id("loc", *loc_key)
    group_code, panel_code = row_entry["Group"], row_entry["Panelcode"]
    net_org = state_by_name["networks_by_pair"].setdefault(
        (group_code, panel_code), _network_resource(group_code, panel_code)
    )
    state_by_name["nets_by_loc_key"][loc_key].add(net_org["id"])
    state_by_name["status_counts"][clean_text(row_entry, "StatusCode")] += 1
    state_by_name["indicator_counts"][clean_text(row_entry, "ProviderListIndicator")] += 1
    state_by_name["affiliation_counts"][clean_text(row_entry, "AffiliationCode")] += 1
    detail = capture.lookup_detail(pnum, anum)
    state_by_name["locations_by_key"].setdefault(loc_key, (addr_tuple, row_entry, detail if anum == "000" else None))
    if anum == "000":
        state_by_name["office_000_count"] += 1
        state_by_name["office_row_by_key"][loc_key] = (row_entry, detail)
        state_by_name["locations_by_key"][loc_key] = (addr_tuple, row_entry, detail)
    else:
        state_by_name["fallback_row_by_key"].setdefault(loc_key, (row_entry, None))
        _record_clinician(
            state_by_name["prac_by_key"],
            state_by_name["role_by_pair"],
            row_entry,
            detail,
            loc_id,
            net_org["id"],
            state_by_name,
        )


def normalize_and_stage(capture):
    """Build deterministic Plan-Net M5 resources, stage them in capture, and return proof telemetry."""
    multi_addr_offices = _scan_address_multiplicity(capture)
    state_by_name = _init_normalization_state()
    for row_entry in capture.iter_provider_rows():
        _ingest_row_for_normalization(capture, row_entry, multi_addr_offices, state_by_name)
    counts_by_family = capture.store_resource_blocks(_emit_normalized_resources(state_by_name))
    telemetry_by_field = {
        "resource_counts": counts_by_family,
        "networks_discovered": [
            {"id": org["id"], "group": gp[0], "panel": gp[1]}
            for gp, org in sorted(state_by_name["networks_by_pair"].items())
        ],
        "unique_pairs": state_by_name["office_000_count"] + state_by_name["clinician_pairs"],
        "office_000_count": state_by_name["office_000_count"],
        "clinician_pair_count": state_by_name["clinician_pairs"],
        "unique_clinician_keys": len(state_by_name["clinician_keys"]),
        "clinician_npi_fill": {
            "with_valid_npi": state_by_name["clinicians_with_npi"],
            "on_publisher_ids": state_by_name["clinicians_on_publisher_ids"],
        },
        "office_npi_fill": {
            "total_offices": len(state_by_name["locations_by_key"]),
            "with_valid_npi": state_by_name["offices_with_npi"],
        },
        "multi_address_offices": len(multi_addr_offices),
        "status_codes": dict(sorted(state_by_name["status_counts"].items())),
        "list_indicators": dict(sorted(state_by_name["indicator_counts"].items())),
        "affiliation_codes": dict(state_by_name["affiliation_counts"].most_common(25)),
    }
    capture.set_meta("normalization_telemetry", telemetry_by_field)
    return telemetry_by_field

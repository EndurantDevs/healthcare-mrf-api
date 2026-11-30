# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Ameritas dental directory rows into Plan-Net M5 FHIR resources."""

import hashlib
import re
from collections import defaultdict
from math import isfinite

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_PROVIDER_ID_SYSTEM = "urn:ameritas:provider-id"
_LOCATION_XREF_SYSTEM = "urn:ameritas:location-xref"
_PRACTICE_XREF_SYSTEM = "urn:ameritas:practice-xref"
_SPECIALTY_SYSTEM = "urn:ameritas:specialty"

NETWORK_SPECS = (
    ("classic-ppo", "ameritas-network-classic-ppo", "urn:ameritas:network", "Classic (PPO)", "isClassic"),
    (
        "classic-ppo-plus",
        "ameritas-network-classic-ppo-plus",
        "urn:ameritas:network",
        "Classic (PPO) & Plus",
        "isClassicPlus",
    ),
    (
        "platinum-coinsurance",
        "ameritas-network-platinum-coinsurance",
        "urn:ameritas:network",
        "Platinum (Coinsurance)",
        "isPlatinumCoinsurance",
    ),
    (
        "platinum-coinsurance",
        "dentalselect-network-platinum-coinsurance",
        "urn:dentalselect:network",
        "Dental Select Platinum (Coinsurance)",
        "isPlatinumCoinsurance",
    ),
    ("value", "ameritas-network-value", "urn:ameritas:network", "Value", "isValue"),
    (
        "prime-classic-ppo",
        "ameritas-network-prime-classic-ppo",
        "urn:ameritas:network",
        "Prime Classic (PPO)",
        "isPrimeClassic",
    ),
    (
        "platinum-copay",
        "ameritas-network-platinum-copay",
        "urn:ameritas:network",
        "Platinum (Copay)",
        "isPlatinumCopay",
    ),
    ("gold", "ameritas-network-gold", "urn:ameritas:network", "Gold", "isGold"),
)

NETWORK_SLUGS = tuple(dict.fromkeys(spec[0] for spec in NETWORK_SPECS))
NETWORK_FLAG_FIELDS = tuple(dict.fromkeys(spec[4] for spec in NETWORK_SPECS)) + ("isPct",)

SPECIALTY_NUCC_BY_CODE = {
    "GEN": ("1223G0001X", "General Practice"),
    "END": ("1223E0200X", "Endodontics"),
    "ORT": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "PAT": ("1223P0106X", "Oral and Maxillofacial Pathology"),
    "PED": ("1223P0221X", "Pediatric Dentistry"),
    "PER": ("1223P0300X", "Periodontics"),
    "PRO": ("1223P0700X", "Prosthodontics"),
    "SRG": ("1223S0112X", "Oral and Maxillofacial Surgery"),
}
SPECIALTY_CODES = tuple(SPECIALTY_NUCC_BY_CODE)
_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})


def _id(kind, *keys):
    digest = hashlib.sha256(canonical_json(keys).encode()).hexdigest()[:40]
    return f"ameritas-{kind}-{digest}"


def clean_field_text(entry_by_field, field):
    """Validate and trim a bounded string field on a publisher row."""
    raw_val = entry_by_field.get(field)
    if raw_val is None:
        return ""
    if not isinstance(raw_val, str) or len(raw_val) > 2048:
        raise ValueError("ameritas_directory_text_invalid")
    return raw_val.strip()


def require_digits_id(entry_by_field, field):
    """Require a canonical numeric publisher identifier."""
    raw_val = entry_by_field.get(field)
    text_val = str(raw_val).strip() if type(raw_val) in (int, str) else ""
    if not re.fullmatch(r"[0-9]{4,32}", text_val):
        raise ValueError("ameritas_directory_publisher_id_invalid")
    return text_val


def validate_network_flags(entry_by_field):
    """Require explicit boolean network flags and preserve the Classic subset invariant."""
    flags_by_field = {}
    for field in NETWORK_FLAG_FIELDS:
        flag_val = entry_by_field.get(field)
        if type(flag_val) is not bool:
            raise ValueError("ameritas_directory_network_flag_invalid")
        flags_by_field[field] = flag_val
    if flags_by_field["isClassic"] and not flags_by_field["isClassicPlus"]:
        raise ValueError("ameritas_directory_classic_subset_violated")
    if flags_by_field["isPct"] and not flags_by_field["isClassicPlus"]:
        raise ValueError("ameritas_directory_plus_subset_violated")
    return flags_by_field


def network_organizations(selected_slugs):
    """Emit Plan-Net Network Organizations for all configured network selectors."""
    slug_set = set(selected_slugs)
    organizations = []
    for slug, org_id, system, display_name, _flag in NETWORK_SPECS:
        if slug in slug_set:
            organizations.append(
                {
                    "resourceType": "Organization",
                    "id": org_id,
                    "active": True,
                    "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
                    "identifier": [{"system": system, "value": slug}],
                    "type": [
                        {
                            "coding": [
                                {"system": "http://terminology.hl7.org/CodeSystem/organization-type", "code": "ntwk"}
                            ]
                        }
                    ],
                    "name": display_name,
                }
            )
    return organizations


def row_network_org_ids(entry_by_field, selected_slugs):
    """Return verified network Organization IDs for one clinician-at-office row."""
    flags_by_field = validate_network_flags(entry_by_field)
    slug_set = set(selected_slugs)
    return tuple(
        org_id
        for slug, org_id, _system, _name, flag_field in NETWORK_SPECS
        if slug in slug_set and flags_by_field[flag_field]
    )


def _parsed_person_name(raw_name):
    if not raw_name:
        raise ValueError("ameritas_directory_practitioner_name_missing")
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
        raise ValueError("ameritas_directory_practitioner_name_missing")
    name_by_field = {"family": family}
    if given_tokens:
        name_by_field["given"] = given_tokens
    if suffixes:
        name_by_field["suffix"] = suffixes
    return name_by_field


def _position_map(entry_by_field):
    lat_raw, lon_raw = entry_by_field.get("latitude"), entry_by_field.get("longitude")
    if lat_raw in (None, "") or lon_raw in (None, ""):
        return None
    if type(lat_raw) not in (int, float, str) or type(lon_raw) not in (int, float, str):
        raise ValueError("ameritas_directory_position_invalid")
    try:
        lat_val, lon_val = float(lat_raw), float(lon_raw)
    except ValueError, OverflowError:
        raise ValueError("ameritas_directory_position_invalid") from None
    if not (isfinite(lat_val) and isfinite(lon_val) and -90.0 <= lat_val <= 90.0 and -180.0 <= lon_val <= 180.0):
        raise ValueError("ameritas_directory_position_invalid")
    if lat_val == 0.0 and lon_val == 0.0:
        return None
    return {"latitude": lat_val, "longitude": lon_val}


def build_location_resource(entry_by_field):
    """Build a canonical Plan-Net Location from one Ameritas office observation."""
    xref = require_digits_id(entry_by_field, "xrefNumber")
    line1 = clean_field_text(entry_by_field, "stdAddress")
    line2 = clean_field_text(entry_by_field, "stdAddress2")
    city = clean_field_text(entry_by_field, "stdCity")
    state = clean_field_text(entry_by_field, "stdState").upper()
    zip_raw = clean_field_text(entry_by_field, "stdZip")
    zip5 = zip_raw[:5]
    zip_ext = clean_field_text(entry_by_field, "zipExp")
    if not (line1 and city and re.fullmatch(r"[A-Z]{2}", state) and re.fullmatch(r"[0-9]{5}", zip5)):
        raise ValueError("ameritas_directory_address_invalid")
    postal_code = f"{zip5}-{zip_ext}" if re.fullmatch(r"[0-9]{4}", zip_ext) else zip5
    lines = [line1, *([line2] if line2 and line2 != line1 else [])]
    address_by_field = {"line": lines, "city": city, "state": state, "postalCode": postal_code}
    if county := clean_field_text(entry_by_field, "stdCounty"):
        address_by_field["district"] = county
    loc_id = _id("loc", xref, line1.upper(), line2.upper(), city.upper(), state, zip5)
    location_by_field = {
        "resourceType": "Location",
        "id": loc_id,
        "status": "active",
        "identifier": [{"system": _LOCATION_XREF_SYSTEM, "value": xref}],
        "address": address_by_field,
    }
    if business_name := clean_field_text(entry_by_field, "businessName"):
        location_by_field["name"] = business_name
    if telecom := _telecom_points(entry_by_field):
        location_by_field["telecom"] = telecom
    if position_by_field := _position_map(entry_by_field):
        location_by_field["position"] = position_by_field
    return location_by_field


def _telecom_points(entry_by_field):
    points = []
    for field, system in (("phone", "phone"), ("fax", "fax"), ("email", "email"), ("webAddress", "url")):
        text_val = clean_field_text(entry_by_field, field)
        if text_val:
            points.append({"system": system, "value": text_val})
    return points


def _specialty_concepts(specialty_codes):
    concepts = []
    for code in sorted(specialty_codes):
        if code in SPECIALTY_NUCC_BY_CODE:
            nucc_code, display = SPECIALTY_NUCC_BY_CODE[code]
            concepts.append(
                {
                    "coding": [
                        {"system": _NUCC_SYSTEM, "code": nucc_code, "display": display},
                        {"system": _SPECIALTY_SYSTEM, "code": code, "display": display},
                    ],
                    "text": display,
                }
            )
        elif code:
            concepts.append({"coding": [{"system": _SPECIALTY_SYSTEM, "code": code}], "text": code})
    return concepts


def _practitioner_resource(practitioner_id, resolved_npi, prac_state):
    name_text, gender_code, ains, degrees, licenses = prac_state
    identifiers = []
    if resolved_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": resolved_npi})
    identifiers.extend({"system": _PROVIDER_ID_SYSTEM, "value": ain} for ain in sorted(ains))
    person_by_field = {
        "resourceType": "Practitioner",
        "id": practitioner_id,
        "active": True,
        "identifier": identifiers,
        "name": [_parsed_person_name(name_text)],
    }
    if gender_code in {"M", "F"}:
        person_by_field["gender"] = "male" if gender_code == "M" else "female"
    qualifications = _qualifications(degrees, licenses)
    if qualifications:
        person_by_field["qualification"] = qualifications
    return person_by_field


def _qualifications(degrees, licenses):
    items = [{"code": {"text": degree}} for degree in sorted(degrees)]
    for state, lic in sorted(licenses):
        items.append(
            {
                "identifier": [{"system": f"urn:ameritas:state-license:{state}", "value": lic}],
                "code": {"text": f"{state} Dental License"},
            }
        )
    return items


def _role_resource(practitioner_id, location_id, network_org_ids, specialty_codes, accepting_by_net):
    extensions = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": "Organization/" + org_id}}
        for org_id in sorted(network_org_ids)
    ]
    for org_id in sorted(network_org_ids):
        net_obs = accepting_by_net.get(org_id)
        if not net_obs:
            continue
        is_accepting = any(net_obs)
        extensions.append(
            {
                "url": _PLAN_NET + "newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {"coding": [{"code": "newpt" if is_accepting else "nopt"}]},
                    },
                    {"url": "fromNetwork", "valueReference": {"reference": "Organization/" + org_id}},
                ],
            }
        )
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": _id("role", practitioner_id, location_id),
        "active": True,
        "practitioner": {"reference": "Practitioner/" + practitioner_id},
        "location": [{"reference": "Location/" + location_id}],
        "extension": extensions,
    }
    if concepts := _specialty_concepts(specialty_codes):
        role_by_field["specialty"] = concepts
    return role_by_field


def _practice_resources(location_by_field, practice_meta, network_org_ids):
    business_name, xref = practice_meta
    state = location_by_field["address"]["state"]
    zip5 = location_by_field["address"]["postalCode"][:5]
    practice_id = _id("practice", xref, business_name.upper(), state, zip5)
    practice_by_field = {
        "resourceType": "Organization",
        "id": practice_id,
        "active": True,
        "identifier": [{"system": _PRACTICE_XREF_SYSTEM, "value": xref}],
        "name": business_name,
    }
    affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": _id("aff", practice_id, location_by_field["id"]),
        "active": True,
        "participatingOrganization": {"reference": "Organization/" + practice_id},
        "location": [{"reference": "Location/" + location_by_field["id"]}],
        "network": [{"reference": "Organization/" + org_id} for org_id in sorted(network_org_ids)],
    }
    return practice_by_field, affiliation_by_field


def _index_captured_rows(provider_entries, npi_by_ain, selected_slugs):
    locations_by_id = {}
    practice_meta_by_loc = {}
    networks_by_loc = defaultdict(set)
    prac_state_by_key = {}
    role_state_by_pair = {}
    for entry_by_field in provider_entries:
        ain = require_digits_id(entry_by_field, "ain")
        net_org_ids = row_network_org_ids(entry_by_field, selected_slugs)
        if not net_org_ids:
            continue
        location_by_field = build_location_resource(entry_by_field)
        loc_id = location_by_field["id"]
        if loc_id not in locations_by_id:
            locations_by_id[loc_id] = location_by_field
        if loc_id not in practice_meta_by_loc and (bname := clean_field_text(entry_by_field, "businessName")):
            practice_meta_by_loc[loc_id] = (bname, location_by_field["identifier"][0]["value"])
        networks_by_loc[loc_id].update(net_org_ids)
        resolved_npi = npi_by_ain.get(ain)
        valid_npi = resolved_npi if is_valid_npi(resolved_npi) else None
        practitioner_id = f"ameritas-npi-{valid_npi}" if valid_npi else f"ameritas-ain-{ain}"
        _record_practitioner_observation(prac_state_by_key, (practitioner_id, valid_npi), ain, entry_by_field)
        _record_role_observation(role_state_by_pair, (practitioner_id, loc_id), entry_by_field, net_org_ids)
    return locations_by_id, practice_meta_by_loc, networks_by_loc, prac_state_by_key, role_state_by_pair


def _record_practitioner_observation(prac_state_by_key, prac_key, ain, entry_by_field):
    if prac_key not in prac_state_by_key:
        prac_state_by_key[prac_key] = (
            clean_field_text(entry_by_field, "name"),
            clean_field_text(entry_by_field, "gender").upper(),
            set(),
            set(),
            set(),
        )
    _name, _gender, ains, degrees, licenses = prac_state_by_key[prac_key]
    ains.add(ain)
    if degree := clean_field_text(entry_by_field, "providerTitle"):
        degrees.add(degree)
    lic = clean_field_text(entry_by_field, "license")
    if lic and lic not in {"0", "0000000000"}:
        licenses.add((clean_field_text(entry_by_field, "stdState").upper(), lic))


def _record_role_observation(role_state_by_pair, pair_key, entry_by_field, net_org_ids):
    if pair_key not in role_state_by_pair:
        role_state_by_pair[pair_key] = (set(), set(), defaultdict(list))
    role_nets, role_specs, accepting_by_net = role_state_by_pair[pair_key]
    role_nets.update(net_org_ids)
    if spec_code := clean_field_text(entry_by_field, "specialtyCode").upper():
        role_specs.add(spec_code)
    accepting_val = entry_by_field.get("acceptingNewPatients")
    if type(accepting_val) is bool:
        for org_id in net_org_ids:
            accepting_by_net[org_id].append(accepting_val)


def _yield_locations_orgs_and_affiliations(selected_slugs, locations_by_id, practice_meta_by_loc, networks_by_loc):
    """Yield Location, Organization, and OrganizationAffiliation resources in sorted ID order."""
    organizations_by_id = {net_org["id"]: net_org for net_org in network_organizations(selected_slugs)}
    affiliations_by_id = {}
    for loc_id in sorted(locations_by_id):
        loc_by_field = locations_by_id.pop(loc_id)
        practice_meta = practice_meta_by_loc.pop(loc_id, None)
        loc_nets = networks_by_loc.pop(loc_id, ())
        if practice_meta is not None:
            practice_org, affiliation = _practice_resources(loc_by_field, practice_meta, loc_nets)
            organizations_by_id[practice_org["id"]] = practice_org
            affiliations_by_id[affiliation["id"]] = affiliation
        yield loc_by_field
    for org_id in sorted(organizations_by_id):
        yield organizations_by_id.pop(org_id)
    for aff_id in sorted(affiliations_by_id):
        yield affiliations_by_id.pop(aff_id)


def iter_normalized_resources(provider_entries, npi_by_ain, selected_slugs):
    """Stream normalized M5 resources in canonical family and ID order without full-edition dict retention."""
    locations_by_id, practice_meta_by_loc, networks_by_loc, prac_state_by_key, roles_by_pair = _index_captured_rows(
        provider_entries, npi_by_ain, selected_slugs
    )
    del npi_by_ain
    yield from _yield_locations_orgs_and_affiliations(
        selected_slugs, locations_by_id, practice_meta_by_loc, networks_by_loc
    )
    for prac_key in sorted(prac_state_by_key):
        practitioner_id, valid_npi = prac_key
        yield _practitioner_resource(practitioner_id, valid_npi, prac_state_by_key.pop(prac_key))
    ordered_role_keys = sorted(
        (_id("role", practitioner_id, loc_id), practitioner_id, loc_id) for practitioner_id, loc_id in roles_by_pair
    )
    for _role_id, practitioner_id, loc_id in ordered_role_keys:
        role_nets, role_specs, accepting_by_net = roles_by_pair.pop((practitioner_id, loc_id))
        yield _role_resource(practitioner_id, loc_id, role_nets, role_specs, accepting_by_net)


def normalize_captured_rows(provider_entries, npi_by_ain, selected_slugs):
    """Project deduplicated Ameritas rows and resolved NPIs into deterministic M5 resources."""
    return list(iter_normalized_resources(provider_entries, npi_by_ain, selected_slugs))

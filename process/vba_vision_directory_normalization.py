# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize VBA Vision offices, clinicians, and resolved NPIs into Plan-Net M5 FHIR resources."""

from __future__ import annotations

import hashlib
import re
from collections import Counter

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vba_vision_directory_contract import (
    NETWORK_ALIASES,
    NETWORK_ID,
    NETWORK_NAME,
    NETWORK_ORG_ID,
    ORG_NAME,
    PAYER_ORG_ID,
    norm_key_text,
    require,
)
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_ID_SYSTEM = "urn:vba-vision:network-id"
_NETWORK_NAME_SYSTEM = "urn:vba-vision:network-name"
_OFFICE_KEY_SYSTEM = "urn:vba-vision:office-key"
_ENTRY_KEY_SYSTEM = "urn:vba-vision:entry-key"
_DEGREE_SYSTEM = "urn:vba-vision:degree"
_RETAIL_NOTICE_EXTENSION_URL = "urn:vba-vision:retail-verification-notice"
_RETAIL_NOTICE_TEXT = (
    "Verify in-network doctor availability and any retail membership requirements prior to scheduling."
)

_NUCC_BY_DEGREE = {
    "OD": ("152W00000X", "Optometrist"),
    "MD": ("207W00000X", "Ophthalmology"),
    "DO": ("207W00000X", "Ophthalmology"),
    "OPT": ("156FX1800X", "Optician"),
    "ABOC": ("156FX1800X", "Optician"),
}
_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_PREFIX_TOKENS = frozenset({"DR", "MR", "MRS", "MS", "MISS"})
_CREDENTIAL_TOKENS = frozenset({"OD", "MD", "DO", "FAAO", "FCOVD", "FACS", "PHD", "ABOC", "OPT"})


def _hashed_id(kind, *keys):
    digest = hashlib.sha256(canonical_json(keys).encode("utf-8")).hexdigest()[:40]
    return f"vba-vision-{kind}-{digest}"


def _format_phone(raw_phone):
    digits = re.sub(r"\D", "", raw_phone or "")
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:10]}"
    return (raw_phone or "").strip()


def _format_postal_code(postal_code):
    digits = re.sub(r"\D", "", postal_code or "")
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}"
    if len(digits) >= 5:
        return digits[:5]
    return (postal_code or "").strip()


def parse_clinician_name(display_name):
    """Parse VBA 'Last, First [Middle] [Suffix]' into (family, given_tokens, suffixes)."""
    cleaned = " ".join((display_name or "").replace("\xa0", " ").split())
    require(bool(cleaned), "vba_vision_clinician_name_missing")
    suffixes = []
    if "," in cleaned:
        left_raw, right_raw = cleaned.split(",", 1)
        family_tokens = [tok.strip(".,") for tok in left_raw.split() if tok.strip(".,")]
        given_tokens = [tok.strip(".,") for tok in right_raw.split() if tok.strip(".,")]
    else:
        all_tokens = [tok.strip(".,") for tok in cleaned.split() if tok.strip(".,")]
        family_tokens = [all_tokens.pop()] if all_tokens else []
        given_tokens = all_tokens
    while len(given_tokens) > 1 and given_tokens[0].upper() in _PREFIX_TOKENS:
        given_tokens.pop(0)
    while given_tokens:
        tail = given_tokens[-1].upper()
        if tail in _CREDENTIAL_TOKENS:
            given_tokens.pop()
            continue
        if tail in _SUFFIX_TOKENS:
            suffixes.insert(0, given_tokens.pop().upper())
            continue
        break
    while len(family_tokens) > 1 and family_tokens[-1].upper() in _SUFFIX_TOKENS:
        suffixes.insert(0, family_tokens.pop().upper())
    family = " ".join(family_tokens).strip()
    if not family and given_tokens:
        family = given_tokens.pop()
    require(bool(family), "vba_vision_clinician_name_missing")
    return family, given_tokens, tuple(dict.fromkeys(suffixes))


def build_npi_resolution_inputs(entries):
    """Build (offices_by_id, clinician_entries) for shared deterministic vision NPI resolution."""
    offices_by_id = {}
    clinician_entries = []
    for entry in entries:
        office_id = entry["office_key"]
        office_map = offices_by_id.get(office_id)
        if office_map is None:
            offices_by_id[office_id] = {
                "Address1": entry["street"],
                "Address2": "",
                "City": entry["city"],
                "State": entry["state"],
                "Zip": entry["zip5"],
                "ContactPhone": entry["phone"],
            }
        elif not office_map["ContactPhone"] and entry["phone"]:
            office_map["ContactPhone"] = entry["phone"]
        if not entry["is_clinician"]:
            continue
        family, given_tokens, _suffixes = parse_clinician_name(entry["display_name"])
        clinician_entries.append(
            (
                office_id,
                entry["entry_key"],
                entry["state"],
                {
                    "ProviderLastName": family,
                    "ProviderFirstName": " ".join(given_tokens),
                    "ProviderSex": "",
                },
            )
        )
    return offices_by_id, clinician_entries


def build_payer_organization():
    """Emit the managing Vision Benefits of America payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": ORG_NAME,
    }


def build_network_organization():
    """Emit the canonical Plan-Net Network Organization for the VBA Vision Network."""
    return {
        "resourceType": "Organization",
        "id": NETWORK_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [
            {"system": _NETWORK_ID_SYSTEM, "value": NETWORK_ID},
            {"system": _NETWORK_NAME_SYSTEM, "value": NETWORK_NAME},
        ],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": "Organization/" + PAYER_ORG_ID},
        "name": NETWORK_NAME,
        "alias": list(NETWORK_ALIASES),
    }


def _build_address(office_state):
    return {
        "line": [office_state["street"]],
        "city": office_state["city"],
        "state": office_state["state"],
        "postalCode": _format_postal_code(office_state["postal_code"]),
    }


def _collect_office_groups(entries):
    office_by_key = {}
    for entry in entries:
        office_key = entry["office_key"]
        office_by_field = office_by_key.get(office_key)
        if office_by_field is None:
            office_by_field = {
                "office_key": office_key,
                "street": entry["street"],
                "city": entry["city"],
                "state": entry["state"],
                "zip5": entry["zip5"],
                "postal_code": entry["postal_code"],
                "phones": set(),
                "retail_by_name": {},
                "has_clinicians": False,
                "has_retail_marker": False,
            }
            office_by_key[office_key] = office_by_field
        if formatted_phone := _format_phone(entry["phone"]):
            office_by_field["phones"].add(formatted_phone)
        if entry["is_retail_marker"]:
            office_by_field["has_retail_marker"] = True
        if entry["is_clinician"]:
            office_by_field["has_clinicians"] = True
        else:
            norm_name = norm_key_text(entry["display_name"])
            retail_by_field = office_by_field["retail_by_name"].setdefault(
                norm_name,
                {"name": entry["display_name"], "phones": set(), "has_retail_marker": False},
            )
            if formatted_phone:
                retail_by_field["phones"].add(formatted_phone)
            if entry["is_retail_marker"]:
                retail_by_field["has_retail_marker"] = True
    return office_by_key


def _office_org_specs(office_key, office_by_field, sorted_phones, stats_by_name):
    sorted_retail_keys = sorted(office_by_field["retail_by_name"])
    if sorted_retail_keys:
        bucket = "shared_retail_clinician_offices" if office_by_field["has_clinicians"] else "retail_only_offices"
        stats_by_name[bucket] += 1
        org_specs = [
            (
                _hashed_id("org", office_key, rkey),
                office_by_field["retail_by_name"][rkey]["name"],
                sorted(office_by_field["retail_by_name"][rkey]["phones"]) or sorted_phones,
                office_by_field["retail_by_name"][rkey]["has_retail_marker"],
            )
            for rkey in sorted_retail_keys
        ]
        loc_name = org_specs[0][1] if len(org_specs) == 1 else f"{office_by_field['street']}, {office_by_field['city']}"
        return loc_name, org_specs
    stats_by_name["clinician_only_offices"] += 1
    loc_name = f"{office_by_field['street']}, {office_by_field['city']}, {office_by_field['state']}"
    org_specs = [
        (
            _hashed_id("org", office_key),
            f"VBA Vision Practice - {office_by_field['street']}",
            sorted_phones,
            office_by_field["has_retail_marker"],
        )
    ]
    return loc_name, org_specs


def _build_org_and_affiliation(office_key, loc_id, address_by_field, org_spec):
    org_id, org_name, org_phones, is_retail_marked = org_spec
    org_by_field = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "identifier": [{"system": _OFFICE_KEY_SYSTEM, "value": office_key}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "prvgrp"}]}],
        "name": org_name,
        "address": [address_by_field],
    }
    if org_phones:
        org_by_field["telecom"] = [{"system": "phone", "value": phone} for phone in org_phones]
    aff_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, loc_id),
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "participatingOrganization": {"reference": "Organization/" + org_id},
        "organization": {"reference": "Organization/" + PAYER_ORG_ID},
        "network": [{"reference": "Organization/" + NETWORK_ORG_ID}],
        "location": [{"reference": "Location/" + loc_id}],
    }
    if is_retail_marked:
        aff_by_field["extension"] = [{"url": _RETAIL_NOTICE_EXTENSION_URL, "valueString": _RETAIL_NOTICE_TEXT}]
    return org_by_field, aff_by_field


def _build_office_resources(office_by_key):
    """Build deterministic Location, practice/retail Organization, and OrganizationAffiliation resources."""
    locations_by_id = {}
    orgs_by_id = {
        PAYER_ORG_ID: build_payer_organization(),
        NETWORK_ORG_ID: build_network_organization(),
    }
    affiliations_by_id = {}
    loc_id_by_office = {}
    primary_org_by_office = {}
    stats_by_name = Counter()

    for office_key in sorted(office_by_key):
        office_by_field = office_by_key[office_key]
        loc_id = _hashed_id("loc", office_key)
        address_by_field = _build_address(office_by_field)
        sorted_phones = sorted(office_by_field["phones"])
        loc_name, org_specs = _office_org_specs(office_key, office_by_field, sorted_phones, stats_by_name)
        has_retail = bool(office_by_field["retail_by_name"])
        primary_org_id = None if has_retail else org_specs[0][0]
        loc_by_field = {
            "resourceType": "Location",
            "id": loc_id,
            "status": "active",
            "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
            "identifier": [{"system": _OFFICE_KEY_SYSTEM, "value": office_key}],
            "name": loc_name,
            "address": address_by_field,
        }
        if sorted_phones:
            loc_by_field["telecom"] = [{"system": "phone", "value": phone} for phone in sorted_phones]
        if len(org_specs) == 1 and not (has_retail and office_by_field["has_clinicians"]):
            loc_by_field["managingOrganization"] = {"reference": "Organization/" + org_specs[0][0]}
        locations_by_id[loc_id] = loc_by_field
        loc_id_by_office[office_key] = loc_id
        primary_org_by_office[office_key] = primary_org_id
        for org_spec in org_specs:
            org_by_field, aff_by_field = _build_org_and_affiliation(office_key, loc_id, address_by_field, org_spec)
            orgs_by_id[org_by_field["id"]] = org_by_field
            affiliations_by_id[aff_by_field["id"]] = aff_by_field

    return {
        "locations_by_id": locations_by_id,
        "orgs_by_id": orgs_by_id,
        "affiliations_by_id": affiliations_by_id,
        "loc_id_by_office": loc_id_by_office,
        "primary_org_by_office": primary_org_by_office,
        "stats_by_name": stats_by_name,
    }


def _specialty_concepts(degrees):
    concepts = []
    seen_nucc_codes = set()
    for degree in sorted(degrees):
        mapped = _NUCC_BY_DEGREE.get(degree)
        if mapped and mapped[0] not in seen_nucc_codes:
            nucc_code, display = mapped
            seen_nucc_codes.add(nucc_code)
            concepts.append(
                {
                    "coding": [
                        {"system": _NUCC_SYSTEM, "code": nucc_code, "display": display},
                        {"system": _DEGREE_SYSTEM, "code": degree, "display": degree},
                    ],
                    "text": display,
                }
            )
        elif not mapped and degree:
            concepts.append(
                {
                    "coding": [{"system": _DEGREE_SYSTEM, "code": degree, "display": degree}],
                    "text": degree,
                }
            )
    return concepts


def _build_practitioner_resource(prac_state):
    identifiers = []
    if prac_state["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": prac_state["npi"]})
    for entry_key in sorted(prac_state["entry_keys"]):
        identifiers.append({"system": _ENTRY_KEY_SYSTEM, "value": entry_key})
    name_by_field = {"family": prac_state["family"]}
    if prac_state["given"]:
        name_by_field["given"] = prac_state["given"]
    if prac_state["suffixes"]:
        name_by_field["suffix"] = sorted(prac_state["suffixes"])
    resource_by_field = {
        "resourceType": "Practitioner",
        "id": prac_state["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "identifier": identifiers,
        "name": [name_by_field],
    }
    if prac_state["degrees"]:
        resource_by_field["qualification"] = [{"code": {"text": deg}} for deg in sorted(prac_state["degrees"])]
    return resource_by_field


def _build_practitioner_role_resource(prac_id, loc_id, org_id, role_state):
    extensions = [
        {
            "url": _PLAN_NET + "network-reference",
            "valueReference": {"reference": "Organization/" + NETWORK_ORG_ID},
        }
    ]
    if role_state["is_retail_marker"]:
        extensions.append({"url": _RETAIL_NOTICE_EXTENSION_URL, "valueString": _RETAIL_NOTICE_TEXT})
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": _hashed_id("role", prac_id, loc_id),
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "practitioner": {"reference": "Practitioner/" + prac_id},
        "location": [{"reference": "Location/" + loc_id}],
        "extension": extensions,
    }
    if org_id is not None:
        role_by_field["organization"] = {"reference": "Organization/" + org_id}
    if role_state["phones"]:
        role_by_field["telecom"] = [{"system": "phone", "value": phone} for phone in sorted(role_state["phones"])]
    if concepts := _specialty_concepts(role_state["degrees"]):
        role_by_field["specialty"] = concepts
    return role_by_field


def _merge_clinician_entry(prac_by_id, role_by_pair, entry, valid_npi, office_refs):
    loc_id, org_id = office_refs
    office_key = entry["office_key"]
    family, given_tokens, suffixes = parse_clinician_name(entry["display_name"])
    if valid_npi:
        prac_id = f"vba-vision-npi-{valid_npi}"
    else:
        given_norm = " ".join(norm_token for token in given_tokens if (norm_token := norm_key_text(token)))
        suffix_norm = " ".join(sorted(norm_suffix for suffix in suffixes if (norm_suffix := norm_key_text(suffix))))
        prac_id = _hashed_id("clinician", norm_key_text(family), given_norm, suffix_norm, office_key)
    prac_by_field = prac_by_id.get(prac_id)
    if prac_by_field is None:
        prac_by_field = {
            "id": prac_id,
            "npi": valid_npi,
            "family": family,
            "given": list(given_tokens),
            "suffixes": set(suffixes),
            "degrees": set(),
            "entry_keys": set(),
        }
        prac_by_id[prac_id] = prac_by_field
    else:
        if len(given_tokens) > len(prac_by_field["given"]):
            prac_by_field["given"] = list(given_tokens)
        prac_by_field["suffixes"].update(suffixes)
    if entry["degree"]:
        prac_by_field["degrees"].add(entry["degree"])
    prac_by_field["entry_keys"].add(entry["entry_key"])

    role_by_field = role_by_pair.setdefault(
        (prac_id, loc_id, org_id),
        {"degrees": set(), "phones": set(), "is_retail_marker": False},
    )
    if entry["degree"]:
        role_by_field["degrees"].add(entry["degree"])
    if formatted_phone := _format_phone(entry["phone"]):
        role_by_field["phones"].add(formatted_phone)
    if entry["is_retail_marker"]:
        role_by_field["is_retail_marker"] = True


def _accumulate_clinicians(entries, npi_by_key, loc_id_by_office, primary_org_by_office):
    """Aggregate Practitioner and PractitionerRole resources across all captured clinician entries."""
    prac_by_id = {}
    role_by_pair = {}
    stats_by_name = Counter()
    for entry in entries:
        if not entry["is_clinician"]:
            continue
        office_key = entry["office_key"]
        resolved_npi = (npi_by_key.get(entry["entry_key"]) or (None, "unmatched"))[0]
        valid_npi = resolved_npi if is_valid_npi(resolved_npi or "") else ""
        stats_by_name["clinician_office_pairs"] += 1
        stats_by_name["pairs_with_valid_npi" if valid_npi else "pairs_without_npi"] += 1
        office_refs = (loc_id_by_office[office_key], primary_org_by_office[office_key])
        _merge_clinician_entry(prac_by_id, role_by_pair, entry, valid_npi, office_refs)
    pracs_by_id = {prac_id: _build_practitioner_resource(pstate) for prac_id, pstate in prac_by_id.items()}
    roles_by_id = {}
    for (prac_id, loc_id, org_id), role_by_field in role_by_pair.items():
        built_role = _build_practitioner_role_resource(prac_id, loc_id, org_id, role_by_field)
        roles_by_id[built_role["id"]] = built_role
    return pracs_by_id, roles_by_id, stats_by_name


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
    """Build deterministic Plan-Net M5 resources, stage them in SQLite, and return proof telemetry."""
    entries = list(capture.iter_provider_entries())
    require(bool(entries), "vba_vision_capture_empty")
    npi_by_key = capture.npi_resolutions_by_key()
    office_by_key = _collect_office_groups(entries)
    office_bundle_by_name = _build_office_resources(office_by_key)
    pracs_by_id, roles_by_id, clinician_stats = _accumulate_clinicians(
        entries,
        npi_by_key,
        office_bundle_by_name["loc_id_by_office"],
        office_bundle_by_name["primary_org_by_office"],
    )
    office_stats = office_bundle_by_name["stats_by_name"]

    def _build_telemetry(counts_by_family):
        return {
            "normalized_output_only": True,
            "networks_emitted": [NETWORK_ORG_ID],
            "total_offices": len(office_by_key),
            "retail_only_offices": int(office_stats["retail_only_offices"]),
            "shared_retail_clinician_offices": int(office_stats["shared_retail_clinician_offices"]),
            "clinician_only_offices": int(office_stats["clinician_only_offices"]),
            "clinician_office_pairs": int(clinician_stats["clinician_office_pairs"]),
            "unique_practitioners": len(pracs_by_id),
            "clinician_npi_fill": {
                "pairs_with_valid_npi": int(clinician_stats["pairs_with_valid_npi"]),
                "pairs_without_npi": int(clinician_stats["pairs_without_npi"]),
            },
            "resource_counts": counts_by_family,
        }

    counts_by_family = capture.store_resource_blocks(
        _iter_sorted_m5(office_bundle_by_name, pracs_by_id, roles_by_id),
        telemetry_builder=_build_telemetry,
    )
    return _build_telemetry(counts_by_family)

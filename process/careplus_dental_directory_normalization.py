# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Qualify CarePlus clinician identities and project the verified M5 directory."""

import hashlib
from collections import Counter, defaultdict

from process.ameritas_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_rows_from_reference_index,
)
from process.careplus_dental_directory_contract import EXPECTED_CLINICS, URN, require
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.willamette_dental_directory_contract import SPECIALTY_NUCC_BY_LABEL
from process.willamette_dental_directory_normalization import parse_person_name

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE = "http://terminology.hl7.org/CodeSystem/organization-type"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NETWORK_ID = "careplus-wisconsin-dental-associates-network"
_NETWORK_NAME = "CarePlus Dental Plans Wisconsin Dental Associates"
_ADDRESS_TIERS = frozenset(
    {"tier_1a_address_key", "tier_1b_premise_key", "tier_1a_compound_last", "tier_1b_compound_last"}
)
_MIN_PAYER_OVERLAP_NUMERATOR = 3
_MIN_PAYER_OVERLAP_DENOMINATOR = 4
_MIN_VERIFIED_NPI_PERCENT = 80
_NUCC_CODES = {
    **SPECIALTY_NUCC_BY_LABEL,
    "general dentistry": ("1223G0001X", "General Practice"),
    "orthodontics": ("1223X0400X", "Orthodontics and Dentofacial Orthopedics"),
    "endodontics": ("1223E0200X", "Endodontics"),
    "periodontics": ("1223P0300X", "Periodontics"),
    "oral & maxillofacial surgeon": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "oral & maxillofacial surgery": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "pediatric dentistry": ("1223P0221X", "Pediatric Dentistry"),
    "prosthodontist": ("1223P0700X", "Prosthodontics"),
    "prosthodontics": ("1223P0700X", "Prosthodontics"),
}


def roster_evidence(clinics):
    """Record every carrier/practice pair discrepancy for qualification and audit."""
    require(set(clinics) == EXPECTED_CLINICS, "clinic_inventory_changed")
    payer_only_by_clinic = {}
    practice_only_by_clinic = {}
    shared_pairs = 0
    clinics_with_shared = 0
    for office, clinic in sorted(clinics.items()):
        payer_profiles = set(clinic["payer_roster"])
        practice_profiles = set(clinic["practice_roster"])
        require(payer_profiles and practice_profiles, "clinic_roster_empty")
        shared_count = len(payer_profiles & practice_profiles)
        shared_pairs += shared_count
        if shared_count > 0:
            clinics_with_shared += 1
        if payer_profiles - practice_profiles:
            payer_only_by_clinic[office] = sorted(payer_profiles - practice_profiles)
        if practice_profiles - payer_profiles:
            practice_only_by_clinic[office] = sorted(practice_profiles - payer_profiles)
    return {
        "clinics": len(clinics),
        "payer_clinician_clinic_pairs": sum(len(clinic["payer_roster"]) for clinic in clinics.values()),
        "practice_clinician_clinic_pairs": sum(len(clinic["practice_roster"]) for clinic in clinics.values()),
        "shared_clinician_clinic_pairs": shared_pairs,
        "clinics_with_shared_clinicians": clinics_with_shared,
        "clinics_with_roster_conflict": len(payer_only_by_clinic.keys() | practice_only_by_clinic.keys()),
        "payer_only": payer_only_by_clinic,
        "practice_only": practice_only_by_clinic,
    }


def validate_roster_alignment(clinics):
    """Require clinic-level payer/practice overlap and consistent clinician names across clinics."""
    evidence = roster_evidence(clinics)
    payer_pairs = evidence["payer_clinician_clinic_pairs"]
    shared_pairs = evidence["shared_clinician_clinic_pairs"]
    require(
        evidence["clinics_with_shared_clinicians"] == len(EXPECTED_CLINICS)
        and shared_pairs * _MIN_PAYER_OVERLAP_DENOMINATOR >= payer_pairs * _MIN_PAYER_OVERLAP_NUMERATOR,
        "roster_completeness_unverified",
    )
    name_by_profile = {}
    for clinic in clinics.values():
        for profile, provider in clinic["practice_roster"].items():
            _, lookup_name = parse_person_name(provider["name"])
            normalized_name = lookup_name.casefold()
            require(bool(normalized_name), "practice_roster_name_conflict")
            if existing := name_by_profile.get(profile):
                require(existing == normalized_name, "practice_roster_name_conflict")
            else:
                name_by_profile[profile] = normalized_name
    return evidence


async def resolve_npis(directory, clinics, cancel_check):
    """Resolve dental NPIs at each verified clinic address for the authoritative practice roster."""
    entries = []
    profiles_by_row = {}
    for office, clinic in sorted(clinics.items()):
        for profile, provider in sorted(clinic["practice_roster"].items()):
            _, lookup_name = parse_person_name(provider["name"])
            row = f"{len(entries) + 1:06}"
            entries.append(
                {
                    "ain": row,
                    "name": lookup_name,
                    "npi": "",
                    "stdAddress": clinic["street"],
                    "stdAddress2": "",
                    "stdCity": clinic["city"],
                    "stdState": "WI",
                    "stdZip": clinic["zip"][:5],
                    "gender": "",
                    "phone": "",
                }
            )
            profiles_by_row[row] = (profile, office, lookup_name.casefold())
    keys = compute_office_address_keys(entries)
    reference_index = await load_reference_index_from_db(directory, entries, keys, cancel_check)
    rows = resolve_rows_from_reference_index(entries, keys, reference_index)
    return reconcile_npis(profiles_by_row, rows)


def _classify_profile_decisions(decisions):
    direct_npis = {npi for _, _, npi, tier in decisions if tier in _ADDRESS_TIERS and is_valid_npi(npi)}
    other_npis = {npi for _, _, npi, _ in decisions if is_valid_npi(npi)}
    names = {name for _, name, _, _ in decisions}
    tiers = {tier for _, _, _, tier in decisions}
    clinics = sorted(office for office, _, _, _ in decisions)
    is_name_valid = len(names) == 1 and "" not in names
    has_ambiguous = any("ambiguous" in tier for tier in tiers)
    if is_name_valid and not has_ambiguous and len(direct_npis) == 1 and direct_npis == other_npis:
        return "verified", direct_npis.pop(), {"clinics": clinics, "tiers": sorted(tiers)}
    if is_name_valid and not has_ambiguous and not direct_npis and len(other_npis) <= 1:
        return "unmatched", None, {"clinics": clinics, "tiers": sorted(tiers)}
    return "conflict", None, {"clinics": clinics, "tiers": sorted(tiers)}


def reconcile_npis(profiles_by_row, resolution_rows):
    """Separate verified office-anchored NPIs, pure unmatched profiles, and hard identity conflicts."""
    decisions_by_profile = defaultdict(list)
    require(
        len(resolution_rows) == len(profiles_by_row)
        and {resolution[0] for resolution in resolution_rows} == profiles_by_row.keys(),
        "npi_rows_changed",
    )
    for row_id, npi, tier in resolution_rows:
        profile, office, name = profiles_by_row[row_id]
        decisions_by_profile[profile].append((office, name, npi, tier))
    npi_by_profile = {}
    unmatched_by_profile = {}
    conflicts_by_profile = {}
    for profile, decisions in sorted(decisions_by_profile.items()):
        outcome, resolved_npi, detail = _classify_profile_decisions(decisions)
        if outcome == "verified":
            npi_by_profile[profile] = resolved_npi
        elif outcome == "unmatched":
            unmatched_by_profile[profile] = detail
        else:
            conflicts_by_profile[profile] = detail
    profile_count_by_npi = Counter(npi_by_profile.values())
    for profile, npi in list(npi_by_profile.items()):
        if profile_count_by_npi[npi] > 1:
            conflicts_by_profile[profile] = {"tiers": ["duplicate_npi_across_source_profiles"]}
            npi_by_profile.pop(profile)
    return npi_by_profile, {
        "by_tier": dict(sorted(Counter(tier for _, _, tier in resolution_rows).items())),
        "unmatched": unmatched_by_profile,
        "conflicts": conflicts_by_profile,
        "verified_profiles": len(npi_by_profile),
        "unmatched_profiles": len(unmatched_by_profile),
        "total_profiles": len(decisions_by_profile),
    }


def _reference(family, identifier):
    return {"reference": f"{family}/{identifier}"}


def _resource(family, resource_id, **fields):
    return {"resourceType": family, "id": resource_id, "meta": {"profile": [_PLAN_NET + "plannet-" + family]}, **fields}


def _specialty(label):
    if coding := _NUCC_CODES.get(label.casefold()):
        return [
            {
                "text": label,
                "coding": [{"system": "http://nucc.org/provider-taxonomy", "code": coding[0], "display": coding[1]}],
            }
        ]
    return [{"text": label}] if label else []


def _clinic_resources(office, clinic, network_ref, organization_id, location_id):
    organization_ref = _reference("Organization", organization_id)
    return [
        _resource("Organization", organization_id, active=True, name=clinic["name"]),
        _resource(
            "Location",
            location_id,
            status="active",
            name=clinic["name"],
            managingOrganization=organization_ref,
            address={
                "line": [clinic["street"]],
                "city": clinic["city"],
                "state": "WI",
                "postalCode": clinic["zip"],
                "country": "US",
            },
            telecom=[{"system": "phone", "value": clinic["phone"]}],
        ),
        _resource(
            "OrganizationAffiliation",
            f"careplus-affiliation-{office}",
            active=True,
            participatingOrganization=organization_ref,
            location=[_reference("Location", location_id)],
            network=[network_ref],
        ),
    ]


def npi_coverage_summary(clinics, npi_by_profile):
    """Validate unique verified NPIs and compute profile and clinic-role coverage totals."""
    profiles = {profile for clinic in clinics.values() for profile in clinic["practice_roster"]}
    npis = set(npi_by_profile.values())
    require(
        set(npi_by_profile) <= profiles and len(npis) == len(npi_by_profile) and all(map(is_valid_npi, npis)),
        "npi_conflict",
    )
    total_profiles = len(profiles)
    verified_profiles = len(npi_by_profile)
    total_roles = sum(len(clinic["practice_roster"]) for clinic in clinics.values())
    verified_roles = sum(
        1 for clinic in clinics.values() for profile in clinic["practice_roster"] if profile in npi_by_profile
    )
    require(
        total_profiles > 0
        and total_roles > 0
        and verified_profiles * 100 >= total_profiles * _MIN_VERIFIED_NPI_PERCENT
        and verified_roles * 100 >= total_roles * _MIN_VERIFIED_NPI_PERCENT,
        "npi_completeness_unverified",
    )
    return {
        "clinician_profiles": {
            "total": total_profiles,
            "with_verified_npi": verified_profiles,
            "without_npi": total_profiles - verified_profiles,
        },
        "clinician_clinic_roles": {
            "total": total_roles,
            "with_verified_npi": verified_roles,
            "without_npi": total_roles - verified_roles,
        },
    }


def _bounded_resource_id(prefix, slug):
    candidate = f"{prefix}-{slug}"
    if len(candidate) <= 64:
        return candidate
    digest = hashlib.sha256(slug.encode("utf-8")).hexdigest()[:24]
    return f"{prefix}-{digest}"


def _practitioner_resource(profile, display_name, npi):
    human_name, _ = parse_person_name(display_name)
    identifiers = []
    if npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": npi})
    identifiers.append({"system": f"urn:{URN}:profile-id", "value": profile})
    return _resource(
        "Practitioner",
        _bounded_resource_id("careplus-practitioner", profile),
        active=True,
        identifier=identifiers,
        name=[human_name],
    )


def normalized_resources(clinics, npi_by_profile):
    """Emit one network and preserve each authoritative Dental Associates clinician-clinic role."""
    validate_roster_alignment(clinics)
    npi_coverage_summary(clinics, npi_by_profile)
    network = _resource(
        "Organization",
        _NETWORK_ID,
        active=True,
        type=[{"coding": [{"system": _ORG_TYPE, "code": "ntwk"}]}],
        identifier=[{"system": f"urn:{URN}:network-id", "value": _NETWORK_ID}],
        name=_NETWORK_NAME,
    )
    network["meta"]["profile"] = [_PLAN_NET + "plannet-Network"]
    resources = [network]
    network_ref = _reference("Organization", _NETWORK_ID)
    practitioner_by_profile = {}
    for office, clinic in sorted(clinics.items()):
        organization_id = f"careplus-clinic-{office}"
        location_id = f"careplus-location-{office}"
        organization_ref = _reference("Organization", organization_id)
        location_ref = _reference("Location", location_id)
        resources.extend(_clinic_resources(office, clinic, network_ref, organization_id, location_id))
        for profile, provider in sorted(clinic["practice_roster"].items()):
            practitioner_id = _bounded_resource_id("careplus-practitioner", profile)
            if profile not in practitioner_by_profile:
                practitioner_by_profile[profile] = _practitioner_resource(
                    profile, provider["name"], npi_by_profile.get(profile)
                )
            resources.append(
                _resource(
                    "PractitionerRole",
                    _bounded_resource_id("careplus-role", f"{office}-{profile}"),
                    active=True,
                    practitioner=_reference("Practitioner", practitioner_id),
                    organization=organization_ref,
                    location=[location_ref],
                    extension=[{"url": _PLAN_NET + "network-reference", "valueReference": network_ref}],
                    specialty=_specialty(provider["specialty"]),
                )
            )
    return sorted(
        [*resources, *practitioner_by_profile.values()], key=lambda entry: (entry["resourceType"], entry["id"])
    )

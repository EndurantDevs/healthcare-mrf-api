# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Qualify CarePlus clinician identities and project the verified M5 directory."""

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
_NUCC_CODES = {
    **SPECIALTY_NUCC_BY_LABEL,
    "oral & maxillofacial surgeon": ("1223S0112X", "Oral and Maxillofacial Surgery"),
    "prosthodontist": ("1223P0700X", "Prosthodontics"),
}


def roster_evidence(clinics):
    """Record every carrier/practice pair discrepancy without unioning the rosters."""
    require(set(clinics) == EXPECTED_CLINICS, "clinic_inventory_changed")
    payer_only_by_clinic = {}
    practice_only_by_clinic = {}
    for office, clinic in sorted(clinics.items()):
        payer_profiles = set(clinic["payer_roster"])
        practice_profiles = set(clinic["practice_roster"])
        require(payer_profiles and practice_profiles, "clinic_roster_empty")
        if payer_profiles - practice_profiles:
            payer_only_by_clinic[office] = sorted(payer_profiles - practice_profiles)
        if practice_profiles - payer_profiles:
            practice_only_by_clinic[office] = sorted(practice_profiles - payer_profiles)
    return {
        "clinics": len(clinics),
        "payer_clinician_clinic_pairs": sum(len(clinic["payer_roster"]) for clinic in clinics.values()),
        "practice_clinician_clinic_pairs": sum(len(clinic["practice_roster"]) for clinic in clinics.values()),
        "clinics_with_roster_conflict": len(payer_only_by_clinic.keys() | practice_only_by_clinic.keys()),
        "payer_only": payer_only_by_clinic,
        "practice_only": practice_only_by_clinic,
    }


async def resolve_npis(directory, clinics, cancel_check):
    """Require positive dental NPI matches at a roster address for each published profile."""
    entries = []
    profiles_by_row = {}
    for office, clinic in sorted(clinics.items()):
        for profile, provider in sorted(clinic["payer_roster"].items()):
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


def reconcile_npis(profiles_by_row, resolution_rows):
    """Allow an exact profile to span clinics only after consistent address and name evidence."""
    by_profile = defaultdict(list)
    require(
        len(resolution_rows) == len(profiles_by_row)
        and {resolution[0] for resolution in resolution_rows} == profiles_by_row.keys(),
        "npi_rows_changed",
    )
    for row_id, npi, tier in resolution_rows:
        profile, office, name = profiles_by_row[row_id]
        by_profile[profile].append((office, name, npi, tier))
    npi_by_profile = {}
    unresolved_by_profile = {}
    for profile, decisions in sorted(by_profile.items()):
        direct_npis = {npi for _, _, npi, tier in decisions if tier in _ADDRESS_TIERS and is_valid_npi(npi)}
        other_npis = {npi for _, _, npi, _ in decisions if is_valid_npi(npi)}
        names = {name for _, name, _, _ in decisions}
        tiers = {tier for _, _, _, tier in decisions}
        if (
            len(direct_npis) == 1
            and direct_npis == other_npis
            and len(names) == 1
            and "" not in names
            and not any("ambiguous" in tier for tier in tiers)
        ):
            npi_by_profile[profile] = direct_npis.pop()
        else:
            unresolved_by_profile[profile] = {
                "clinics": sorted(office for office, _, _, _ in decisions),
                "tiers": sorted(tiers),
            }
    profile_count_by_npi = Counter(npi_by_profile.values())
    for profile, npi in npi_by_profile.items():
        if profile_count_by_npi[npi] > 1:
            unresolved_by_profile[profile] = {"tiers": ["duplicate_npi_across_source_profiles"]}
    for profile in unresolved_by_profile:
        npi_by_profile.pop(profile, None)
    return npi_by_profile, {
        "by_tier": dict(sorted(Counter(tier for _, _, tier in resolution_rows).items())),
        "unresolved": unresolved_by_profile,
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


def normalized_resources(clinics, npi_by_profile):
    """Emit one network and preserve each confirmed clinician-to-clinic relationship."""
    evidence = roster_evidence(clinics)
    require(evidence["clinics_with_roster_conflict"] == 0, "roster_completeness_unverified")
    profiles = {profile for clinic in clinics.values() for profile in clinic["payer_roster"]}
    npis = set(npi_by_profile.values())
    require(
        profiles == npi_by_profile.keys() and len(npis) == len(profiles) and all(map(is_valid_npi, npis)),
        "npi_completeness_unverified",
    )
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
    practitioner_by_npi = {}
    for office, clinic in sorted(clinics.items()):
        organization_id = f"careplus-clinic-{office}"
        location_id = f"careplus-location-{office}"
        organization_ref = _reference("Organization", organization_id)
        location_ref = _reference("Location", location_id)
        resources.extend(_clinic_resources(office, clinic, network_ref, organization_id, location_id))
        for profile, provider in sorted(clinic["payer_roster"].items()):
            npi = npi_by_profile[profile]
            if npi not in practitioner_by_npi:
                human_name, _ = parse_person_name(provider["name"])
                practitioner_by_npi[npi] = _resource(
                    "Practitioner",
                    f"careplus-{npi}",
                    active=True,
                    identifier=[
                        {"system": _NPI_SYSTEM, "value": npi},
                        {"system": f"urn:{URN}:profile-id", "value": profile},
                    ],
                    name=[human_name],
                )
            resources.append(
                _resource(
                    "PractitionerRole",
                    f"careplus-role-{office}-{npi}",
                    active=True,
                    practitioner=_reference("Practitioner", f"careplus-{npi}"),
                    organization=organization_ref,
                    location=[location_ref],
                    extension=[{"url": _PLAN_NET + "network-reference", "valueReference": network_ref}],
                    specialty=_specialty(provider["specialty"]),
                )
            )
    return sorted([*resources, *practitioner_by_npi.values()], key=lambda row: (row["resourceType"], row["id"]))

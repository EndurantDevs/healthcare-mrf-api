# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Zelis multi-network M5 normalization and medical+dental NPI resolution."""

from __future__ import annotations

import importlib
from datetime import date

from process.zelis_directory_contract import NETWORK_SPECS, PAYER_ORG_ID, SOURCE_ID, TRANSPORT, URN
from process.zelis_directory_normalization import (
    extract_roster_index,
    iter_normalized_resources,
)
from process.zelis_directory_npi_resolution import (
    compute_office_address_keys,
    empty_reference_index,
    resolve_clinicians_from_reference_index,
)

directory = importlib.import_module("process.provider_directory_fhir")


def _sample_physician_map() -> dict[str, str]:
    return {
        "providername": "ALICE CARTER, MD",
        "providerfirstname": "ALICE",
        "providerlastname": "CARTER",
        "provideraddress": "250 OAK ST",
        "providercity": "DENVER",
        "providerstate": "CO",
        "providerzip": "80202",
        "providerphone": "(303) 555-0142",
        "providertype": "Internal Medicine",
        "providergender": "F",
        "providerlanguages": "English; Spanish",
        "provideracceptnewpatients": "Y",
        "providertelemedicine": "Y",
        "providerlicensenumber": "CO-MD-991",
        "providercertifications": "ABIM",
        "providergroupaffilications": "Mile High Clinic",
        "providerhospitalaffilications": "Denver Metro Hospital",
        "providercounty": "DENVER",
        "providerlatitude": "39.7392",
        "providerlongitude": "-104.9903",
        "provideremail": "clinic@example.org",
    }


def _sample_dentist_map() -> dict[str, str]:
    return {
        "providername": "ROBERT CHEN, DDS",
        "providerfirstname": "ROBERT",
        "providerlastname": "CHEN",
        "provideraddress": "500 ELM AVE",
        "providercity": "BOULDER",
        "providerstate": "CO",
        "providerzip": "80302",
        "providerphone": "(303) 555-0199",
        "providertype": "General Dentistry",
        "providergender": "M",
        "providerlanguages": "English",
        "provideracceptnewpatients": "N",
        "providertelemedicine": "N",
        "providerlicensenumber": "CO-DDS-55",
        "providercertifications": "",
        "providergroupaffilications": "Boulder Family Dental",
        "providerhospitalaffilications": "",
        "providercounty": "BOULDER",
        "providerlatitude": "40.0150",
        "providerlongitude": "-105.2705",
        "provideremail": "",
    }


def _sample_hospital_map() -> dict[str, str]:
    return {
        "providername": "DENVER METRO HOSPITAL",
        "providerfirstname": "",
        "providerlastname": "",
        "provideraddress": "900 HOSPITAL WAY",
        "providercity": "DENVER",
        "providerstate": "CO",
        "providerzip": "80203",
        "providerphone": "(303) 555-0100",
        "providertype": "General Acute Care Hospital",
        "providergender": "",
        "providerlanguages": "",
        "provideracceptnewpatients": "",
        "providertelemedicine": "",
        "providerlicensenumber": "",
        "providercertifications": "",
        "providergroupaffilications": "",
        "providerhospitalaffilications": "",
        "providercounty": "DENVER",
        "providerlatitude": "39.7310",
        "providerlongitude": "-104.9820",
        "provideremail": "",
    }


def _sample_zelis_raw_entries() -> list[tuple[str, str, str, dict[str, str]]]:
    """Return sample physician, dentist, and hospital entries across multiple Zelis networks."""
    physician_map = _sample_physician_map()
    dentist_map = _sample_dentist_map()
    hospital_map = _sample_hospital_map()
    return [
        ("4most-medical", "physician", "CO", physician_map),
        ("ppoplus", "physician", "CO", physician_map),
        ("4most-dental", "dentist", "CO", dentist_map),
        ("maverest-dental", "dentist", "CO", dentist_map),
        ("4most-medical", "hospital", "CO", hospital_map),
    ]


def _parse_and_group_resources(resources: list[dict]) -> dict[str, list[dict]]:
    by_family: dict[str, list[dict]] = {}
    acquisition = directory.FHIRAcquisitionContext(fetch_mode=TRANSPORT, semantic_projection_as_of=date(2026, 4, 1))
    for resource_map in resources:
        by_family.setdefault(resource_map["resourceType"], []).append(resource_map)
        model, parsed = directory.parse_fhir_resource(
            SOURCE_ID,
            resource_map,
            resource_url=f"urn:{URN}:normalized:{resource_map['resourceType']}:{resource_map['id']}",
            acquisition=acquisition,
            run_id="test-run",
        )
        assert model is not None and parsed is not None
    return by_family


def _role_network_refs(role_map: dict) -> list[str]:
    return [
        ext["valueReference"]["reference"] for ext in role_map["extension"] if ext["url"].endswith("/network-reference")
    ]


def test_multi_network_dedup_and_m5_fhir_parsing() -> None:
    """Verify multi-network clinician deduplication, 12 network orgs, and Plan-Net parsing."""
    roster = extract_roster_index(_sample_zelis_raw_entries())
    assert len(roster.offices_by_id) == 3
    assert len(roster.clinician_entries) == 2

    npi_by_pair = {
        (office_id, provider_id): "1234567893"
        for office_id, provider_id, _state, cmap in roster.clinician_entries
        if cmap["ProviderLastName"] == "CARTER"
    }
    resources = list(iter_normalized_resources(roster, npi_by_pair))
    ordered_keys = [(entry["resourceType"], entry["id"]) for entry in resources]
    assert ordered_keys == sorted(ordered_keys)

    by_family = _parse_and_group_resources(resources)
    org_by_id = {org["id"]: org for org in by_family["Organization"]}
    assert PAYER_ORG_ID in org_by_id
    assert len(org_by_id) == 1 + 12 + 3
    for spec in NETWORK_SPECS:
        assert org_by_id[spec.network_org_id]["partOf"] == {"reference": f"Organization/{PAYER_ORG_ID}"}
        assert org_by_id[spec.network_org_id]["name"] == spec.display_name

    prac_by_id = {prac["id"]: prac for prac in by_family["Practitioner"]}
    assert len(prac_by_id) == 2
    assert "zelis-npi-1234567893" in prac_by_id
    assert prac_by_id["zelis-npi-1234567893"]["gender"] == "female"
    assert sum(pid.startswith("zelis-prac-") for pid in prac_by_id) == 1

    roles = by_family["PractitionerRole"]
    assert len(roles) == 2
    carter_role = next(
        role for role in roles if role["practitioner"]["reference"] == "Practitioner/zelis-npi-1234567893"
    )
    chen_role = next(role for role in roles if role["practitioner"]["reference"] != "Practitioner/zelis-npi-1234567893")
    assert _role_network_refs(carter_role) == [
        "Organization/zelis-network-4most-medical",
        "Organization/zelis-network-ppoplus",
    ]
    assert _role_network_refs(chen_role) == [
        "Organization/zelis-network-4most-dental",
        "Organization/zelis-network-maverest-dental",
    ]
    assert any(ext["url"].endswith("/newpatients") for ext in carter_role["extension"])
    assert any(ext["url"].endswith("/delivery-method") for ext in carter_role["extension"])

    hospital_loc = next(loc for loc in by_family["Location"] if loc["name"] == "DENVER METRO HOSPITAL")
    assert hospital_loc["position"] == {"latitude": 39.731, "longitude": -104.982}
    assert hospital_loc["address"]["district"] == "DENVER"
    assert len(by_family["OrganizationAffiliation"]) == 3


def _nppes_candidate_map(
    npi: str, last: str, first: str, sex: str, taxonomy: str, cred: str, *, zips: list[str] | None = None
) -> dict:
    candidate_map = {
        "npi": npi,
        "provider_last_name": last,
        "provider_first_name": first,
        "provider_middle_name": "",
        "provider_other_last_name": None,
        "provider_other_first_name": None,
        "provider_other_middle_name": None,
        "provider_sex_code": sex,
        "search_taxonomy_codes": [taxonomy],
        "provider_credential_text": cred,
    }
    if zips is not None:
        candidate_map["zips"] = zips
        candidate_map["phones"] = []
    return candidate_map


def test_medical_and_dental_npi_resolution_and_ambiguity_veto() -> None:
    """Verify general medical Type 1 and dental Type 1 NPI resolution and ambiguity protection."""
    roster = extract_roster_index(_sample_zelis_raw_entries())
    keys_by_office = compute_office_address_keys(roster.offices_by_id)

    carter_office_id, carter_pid, _, _ = next(
        entry for entry in roster.clinician_entries if entry[3]["ProviderLastName"] == "CARTER"
    )
    chen_office_id, chen_pid, _, _ = next(
        entry for entry in roster.clinician_entries if entry[3]["ProviderLastName"] == "CHEN"
    )
    carter_ak, _ = keys_by_office[carter_office_id]

    ref_index = empty_reference_index()
    ref_index["cands_by_ak"][carter_ak].append(
        _nppes_candidate_map("1234567893", "CARTER", "ALICE", "F", "207R00000X", "MD")
    )
    ref_index["cands_by_state_last"][("CO", "CHEN")].extend(
        [
            _nppes_candidate_map("1003000126", "CHEN", "ROBERT", "M", "207Q00000X", "MD", zips=["80302"]),
            _nppes_candidate_map("1992999876", "CHEN", "ROBERT", "M", "1223G0001X", "DDS", zips=["80302"]),
        ]
    )

    resolutions = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    by_pair = {(oid, pid): (npi, tier) for oid, pid, npi, tier in resolutions}
    assert by_pair[(carter_office_id, carter_pid)] == ("1234567893", "tier_1a_address_key")
    assert by_pair[(chen_office_id, chen_pid)] == ("1992999876", "tier_2b_zip5")

    ref_index["cands_by_state_last"][("CO", "CHEN")].append(
        _nppes_candidate_map("1114025225", "CHEN", "ROBERT", "M", "122300000X", "DMD", zips=["80302"])
    )
    ambig_resolutions = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    ambig_by_pair = {(oid, pid): (npi, tier) for oid, pid, npi, tier in ambig_resolutions}
    assert ambig_by_pair[(chen_office_id, chen_pid)] == (None, "ambiguous")

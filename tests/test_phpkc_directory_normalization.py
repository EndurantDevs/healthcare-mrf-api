# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalization and Stage-2 NPPES NPI resolution tests for PHP KC."""

from __future__ import annotations

import re

from process.phpkc_directory_contract import (
    NETWORK_SPECS,
    PAYER_ORG_ID,
    RESOURCE_TYPES,
    parse_search_entry,
)
from process.phpkc_directory_normalization import (
    extract_roster_index,
    iter_normalized_resources,
    write_normalized_families,
)
from process.phpkc_directory_npi_resolution import (
    compute_office_address_keys,
    empty_reference_index,
    resolve_clinicians_from_reference_index,
)
from tests.test_phpkc_directory_contract import _sample_row


def _dental_sample_row() -> dict:
    return _sample_row(
        PracticeNameReport="Prairie Dental Office",
        ProviderName="Dental, Robert J",
        ProviderSpecialty="General Dentistry",
        NetworkName="Freedom Network Dental",
        SysProviderId=209001,
        clinic={
            "ClinicTaxID": "481112222",
            "Sys_Address_ID": 200101,
            "Clinic_Name": "PRAIRIE DENTAL OFFICE",
            "Address1": "500 State Ave",
            "Address2": "",
            "Address3": "",
            "City": "KANSAS CITY",
            "State": "KS",
            "Zip": "66101",
            "Phone": "9135550300",
            "Fax": None,
            "WebURL": None,
        },
        providers=[
            {
                "Last_Name": "DENTAL",
                "First_Name": "ROBERT",
                "Middle_Initial": "J",
                "Suffix": None,
                "Gender": "M",
                "Phone": "9135550300",
                "Sys_Provider_ID": 209001,
                "PrimarySpecialtyID": "GD",
                "PrimarySpecialty": "GENERAL DENTISTRY",
                "NetworkName": "Freedom Network Dental",
                "Degree": "DDS",
            }
        ],
    )


def _facility_sample_row() -> dict:
    return _sample_row(
        PracticeNameReport="Midwest Regional Hospital",
        ProviderName="Midwest Regional Hospital",
        ProviderSpecialty="Hospital",
        NetworkName="Freedom Network Select",
        SysProviderId=None,
        clinic={
            "ClinicTaxID": "449998888",
            "Sys_Address_ID": 300501,
            "Clinic_Name": "MIDWEST REGIONAL HOSPITAL",
            "Address1": "900 Hospital Dr",
            "Address2": "",
            "Address3": "",
            "City": "OVERLAND PARK",
            "State": "KS",
            "Zip": "66210",
            "Phone": "9135550400",
            "Fax": None,
            "WebURL": None,
        },
        providers=[],
    )


def _sample_multi_network_entries():
    """Build synthetic multi-network PHP KC rows covering NUCC-in-Address1, dental, and facilities."""
    php_row = _sample_row()
    fn_row = _sample_row(
        NetworkName="Freedom Network",
        providers=[
            {
                "Last_Name": "PRIMARY",
                "First_Name": "ALICE",
                "Middle_Initial": "K",
                "Suffix": None,
                "Gender": "F",
                "Phone": "8165550100",
                "Sys_Provider_ID": 102551,
                "PrimarySpecialtyID": "FM",
                "PrimarySpecialty": "FAMILY MEDICINE",
                "NetworkName": "Freedom Network",
                "Degree": "NP",
            }
        ],
    )
    nucc_clinic_row = _sample_row(
        PracticeNameReport="Northland Specialty Group",
        clinic={
            "ClinicTaxID": "431639807",
            "Sys_Address_ID": 157988,
            "Clinic_Name": "NORTHLAND SPECIALTY GROUP",
            "Address1": "363L00000X",
            "Address2": "",
            "Address3": "",
            "City": "LIBERTY",
            "State": "MO",
            "Zip": "64068",
            "Phone": "8165550200",
            "Fax": None,
            "WebURL": None,
        },
    )
    return [
        parse_search_entry(php_row, directory_id="PHP"),
        parse_search_entry(fn_row, directory_id="FN"),
        parse_search_entry(nucc_clinic_row, directory_id="PHP-PO"),
        parse_search_entry(_dental_sample_row(), directory_id="DNTL"),
        parse_search_entry(_facility_sample_row(), directory_id="FNS"),
    ]


def _sample_resolutions_by_pair(roster):
    return {
        (office_id, provider_key): (
            ("1234567893", "tier_1a_address_key")
            if clinician_map["LastName"] == "PRIMARY"
            else ("1245319599", "tier_1a_address_key")
        )
        for office_id, provider_key, _state, clinician_map in roster.clinician_entries
    }


def _sample_nppes_candidate(npi: str, last: str, first: str, sex: str, *, taxonomy: str, cred: str, is_dental: bool):
    return {
        "npi": npi,
        "provider_last_name": last,
        "provider_first_name": first,
        "provider_middle_name": "K" if last == "PRIMARY" else "J",
        "provider_other_last_name": None,
        "provider_other_first_name": None,
        "provider_other_middle_name": None,
        "provider_sex_code": sex,
        "search_taxonomy_codes": [taxonomy],
        "provider_credential_text": cred,
        "is_dental": is_dental,
    }


def test_multi_network_roster_and_orgs():
    """Verify multi-network deduplication, dental classification, sorting, and payer/network orgs."""
    roster = extract_roster_index(_sample_multi_network_entries())
    assert len(roster.offices_by_id) == 4
    assert roster.facility_only_offices == 1
    assert roster.clinician_office_pairs == 3
    assert roster.nucc_from_address1_count == 1
    assert roster.distinct_states == ("KS", "MO")

    dental_entries = [entry for entry in roster.clinician_entries if entry[3]["LastName"] == "DENTAL"]
    medical_entries = [entry for entry in roster.clinician_entries if entry[3]["LastName"] == "PRIMARY"]
    assert len(dental_entries) == 1 and dental_entries[0][3]["IsDentalOnly"] is True
    assert len(medical_entries) == 2 and all(entry[3]["IsDentalOnly"] is False for entry in medical_entries)

    npi_by_pair = {pair: npi for pair, (npi, _tier) in _sample_resolutions_by_pair(roster).items()}
    resources = list(iter_normalized_resources(roster, npi_by_pair))

    order_by_family = {family: idx for idx, family in enumerate(RESOURCE_TYPES)}
    ordered_keys = [(order_by_family[rsrc["resourceType"]], rsrc["id"]) for rsrc in resources]
    assert ordered_keys == sorted(ordered_keys) and len(ordered_keys) == len(set(ordered_keys))
    assert all(re.fullmatch(r"[A-Za-z0-9.-]{1,64}", rsrc["id"]) for rsrc in resources)

    orgs_by_id = {rsrc["id"]: rsrc for rsrc in resources if rsrc["resourceType"] == "Organization"}
    assert PAYER_ORG_ID in orgs_by_id
    for spec in NETWORK_SPECS:
        assert orgs_by_id[spec.network_org_id]["partOf"] == {"reference": f"Organization/{PAYER_ORG_ID}"}


def test_locations_affiliations_and_nucc_address1():
    """Verify Location coordinates, omitted street line on NUCC-in-Address1, and merged affiliations."""
    roster = extract_roster_index(_sample_multi_network_entries())
    npi_by_pair = {pair: npi for pair, (npi, _tier) in _sample_resolutions_by_pair(roster).items()}
    resources = list(iter_normalized_resources(roster, npi_by_pair))

    locs = [rsrc for rsrc in resources if rsrc["resourceType"] == "Location"]
    metro_loc = next(loc for loc in locs if loc["name"] == "METRO HEALTH CLINIC")
    assert metro_loc["address"]["line"] == ["100 Main St", "Suite 200"]
    assert metro_loc["position"] == {"latitude": 39.0997265, "longitude": -94.5785667}

    northland_loc = next(loc for loc in locs if loc["name"] == "NORTHLAND SPECIALTY GROUP")
    assert "line" not in northland_loc["address"]
    assert northland_loc["address"]["city"] == "LIBERTY"

    affs = [rsrc for rsrc in resources if rsrc["resourceType"] == "OrganizationAffiliation"]
    metro_aff = next(aff for aff in affs if aff["location"] == [{"reference": f"Location/{metro_loc['id']}"}])
    assert [net["reference"] for net in metro_aff["network"]] == [
        "Organization/phpkc-network-fn",
        "Organization/phpkc-network-php",
    ]
    northland_aff = next(aff for aff in affs if aff["location"] == [{"reference": f"Location/{northland_loc['id']}"}])
    assert any(
        coding.get("code") == "363L00000X"
        for spec_concept in northland_aff["specialty"]
        for coding in spec_concept["coding"]
    )


def test_practitioner_dedup_roles_and_ndjson_write(tmp_path):
    """Verify Practitioner deduplication, PractitionerRole merged networks, and NDJSON output."""
    roster = extract_roster_index(_sample_multi_network_entries())
    resolutions_by_pair = _sample_resolutions_by_pair(roster)
    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items()}
    resources = list(iter_normalized_resources(roster, npi_by_pair))

    practitioners = [rsrc for rsrc in resources if rsrc["resourceType"] == "Practitioner"]
    assert len(practitioners) == 2
    alice_prac = next(prac for prac in practitioners if prac["id"] == "phpkc-npi-1234567893")
    assert alice_prac["gender"] == "female"
    assert [qual["code"]["text"] for qual in alice_prac["qualification"]] == ["APRN", "NP"]

    locs = [rsrc for rsrc in resources if rsrc["resourceType"] == "Location"]
    metro_loc = next(loc for loc in locs if loc["name"] == "METRO HEALTH CLINIC")
    northland_loc = next(loc for loc in locs if loc["name"] == "NORTHLAND SPECIALTY GROUP")

    roles = [rsrc for rsrc in resources if rsrc["resourceType"] == "PractitionerRole"]
    assert len(roles) == 3
    metro_role = next(role for role in roles if role["location"] == [{"reference": f"Location/{metro_loc['id']}"}])
    assert [ext["valueReference"]["reference"] for ext in metro_role["extension"]] == [
        "Organization/phpkc-network-fn",
        "Organization/phpkc-network-php",
    ]
    northland_role = next(
        role for role in roles if role["location"] == [{"reference": f"Location/{northland_loc['id']}"}]
    )
    assert any(
        coding.get("code") == "363L00000X"
        for spec_concept in northland_role["specialty"]
        for coding in spec_concept["coding"]
    )

    summary = write_normalized_families(tmp_path / "normalized", roster, resolutions_by_pair)
    assert summary.resource_counts == {
        "Location": 4,
        "Organization": 10,
        "OrganizationAffiliation": 4,
        "Practitioner": 2,
        "PractitionerRole": 3,
    }
    assert summary.clinician_offices_with_npi == 3
    assert summary.clinician_offices_without_npi == 0


def test_npi_resolution_medical_dental_and_propagation():
    """Verify medical+dental Stage-2 NPPES resolution and SysProviderId propagation across NUCC clinics."""
    roster = extract_roster_index(_sample_multi_network_entries())
    keys_by_office = compute_office_address_keys(roster.offices_by_id)

    metro_oid = next(oid for oid, off in roster.offices_by_id.items() if off["OfficeName"] == "METRO HEALTH CLINIC")
    northland_oid = next(
        oid for oid, off in roster.offices_by_id.items() if off["OfficeName"] == "NORTHLAND SPECIALTY GROUP"
    )
    dental_oid = next(oid for oid, off in roster.offices_by_id.items() if off["OfficeName"] == "PRAIRIE DENTAL OFFICE")

    assert keys_by_office[northland_oid] == (None, None)
    assert keys_by_office[metro_oid][0] is not None
    assert keys_by_office[dental_oid][0] is not None

    ref_index = empty_reference_index()
    ref_index["cands_by_ak"][keys_by_office[metro_oid][0]].append(
        _sample_nppes_candidate(
            "1234567893", "PRIMARY", "ALICE", "F", taxonomy="363L00000X", cred="APRN", is_dental=False
        )
    )
    ref_index["cands_by_ak"][keys_by_office[dental_oid][0]].extend(
        [
            _sample_nppes_candidate(
                "1245319599", "DENTAL", "R", "M", taxonomy="1223G0001X", cred="DDS", is_dental=True
            ),
            _sample_nppes_candidate(
                "1992999991", "DENTAL", "R", "M", taxonomy="207Q00000X", cred="MD", is_dental=False
            ),
        ]
    )

    resolved = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    by_office = {office_id: (npi, tier) for office_id, _pk, npi, tier in resolved}
    assert by_office[metro_oid] == ("1234567893", "tier_1a_address_key")
    assert by_office[northland_oid] == ("1234567893", "tier_4_provider_id")
    assert by_office[dental_oid] == ("1245319599", "tier_1a_relaxed_first")

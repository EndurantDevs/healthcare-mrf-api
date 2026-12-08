# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalization and Stage-2 NPPES NPI resolution tests for PHP KC."""

from __future__ import annotations

import gzip
import os
import re
import tempfile

import pytest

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
    _query_state_candidates,
    compute_office_address_keys,
    empty_reference_index,
    prepare_phpkc_clinician_name,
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


def test_name_only_practitioner_is_office_scoped_while_pid_deduplicates():
    """Keep name-only Practitioner identities scoped per office while preserving ID deduplication."""
    member_by_field = {
        "Last_Name": "LEE",
        "First_Name": "ALEX",
        "Middle_Initial": "",
        "Suffix": None,
        "Gender": "M",
        "Phone": "8165550111",
        "Sys_Provider_ID": None,
        "PrimarySpecialtyID": "FM",
        "PrimarySpecialty": "FAMILY MEDICINE",
        "NetworkName": "PHP PPO",
        "Degree": "MD",
    }
    office_a = _sample_row(
        SysProviderId=None,
        clinic={"Sys_Address_ID": 7001, "Clinic_Name": "EAST CLINIC", "Address1": "10 East St"},
        providers=[member_by_field],
    )
    office_b = _sample_row(
        SysProviderId=None,
        clinic={"Sys_Address_ID": 7002, "Clinic_Name": "WEST DENTAL", "Address1": "20 West St"},
        providers=[{**member_by_field, "NetworkName": "Freedom Network Dental", "Degree": "DDS"}],
    )
    roster = extract_roster_index(
        [parse_search_entry(office_a, directory_id="PHP"), parse_search_entry(office_b, directory_id="DNTL")]
    )
    dental_flags = sorted(entry[3]["IsDentalOnly"] for entry in roster.clinician_entries)
    assert dental_flags == [False, True]

    resources = list(iter_normalized_resources(roster, {}))
    practitioners = [rsrc for rsrc in resources if rsrc["resourceType"] == "Practitioner"]
    roles = [rsrc for rsrc in resources if rsrc["resourceType"] == "PractitionerRole"]
    assert len(practitioners) == 2
    assert len({role["practitioner"]["reference"] for role in roles}) == 2

    pid_a = _sample_row(
        SysProviderId=88001,
        clinic={"Sys_Address_ID": 7001, "Clinic_Name": "EAST CLINIC", "Address1": "10 East St"},
        providers=[{**member_by_field, "Sys_Provider_ID": 88001}],
    )
    pid_b = _sample_row(
        SysProviderId=88001,
        clinic={"Sys_Address_ID": 7002, "Clinic_Name": "WEST CLINIC", "Address1": "20 West St"},
        providers=[{**member_by_field, "Sys_Provider_ID": 88001}],
    )
    pid_roster = extract_roster_index(
        [parse_search_entry(pid_a, directory_id="PHP"), parse_search_entry(pid_b, directory_id="PHP")]
    )
    pid_resources = list(iter_normalized_resources(pid_roster, {}))
    pid_pracs = [rsrc for rsrc in pid_resources if rsrc["resourceType"] == "Practitioner"]
    assert [prac["id"] for prac in pid_pracs] == ["phpkc-prac-pid-88001"]


def _member_by_field(last_name: str, first_name: str, **overrides) -> dict:
    member_map = {
        "Last_Name": last_name,
        "First_Name": first_name,
        "Middle_Initial": "",
        "Suffix": None,
        "Gender": "F",
        "Phone": "8165550100",
        "Sys_Provider_ID": None,
        "PrimarySpecialtyID": "FM",
        "PrimarySpecialty": "FAMILY MEDICINE",
        "NetworkName": "PHP PPO",
        "Degree": "MD",
    }
    member_map.update(overrides)
    return member_map


def test_reconciles_single_npi_across_compatible_pid_and_separates_conflicts():
    """Emit one Practitioner for a compatible PID with one NPI, keeping conflicting PIDs separate."""
    alex_by_field = _member_by_field("LEE", "ALEX", Middle_Initial="K", Sys_Provider_ID=88001, Phone="8165550111")
    mo_row = _sample_row(
        SysProviderId=88001,
        clinic={"Sys_Address_ID": 7101, "Clinic_Name": "MO CLINIC", "Address1": "10 Main St", "State": "MO"},
        providers=[alex_by_field],
    )
    ks_row = _sample_row(
        SysProviderId=88001,
        clinic={"Sys_Address_ID": 7102, "Clinic_Name": "KS CLINIC", "Address1": "20 Main St", "State": "KS"},
        providers=[{**alex_by_field, "Middle_Initial": ""}],
    )
    roster = extract_roster_index(
        [parse_search_entry(mo_row, directory_id="PHP"), parse_search_entry(ks_row, directory_id="PHP")]
    )
    mo_pair = next((oid, pk) for oid, pk, st, _cm in roster.clinician_entries if st == "MO")
    resources = list(iter_normalized_resources(roster, {mo_pair: "1234567893"}))
    pracs = [rsrc for rsrc in resources if rsrc["resourceType"] == "Practitioner"]
    roles = [rsrc for rsrc in resources if rsrc["resourceType"] == "PractitionerRole"]
    assert [prac["id"] for prac in pracs] == ["phpkc-npi-1234567893"]
    assert {role["practitioner"]["reference"] for role in roles} == {"Practitioner/phpkc-npi-1234567893"}

    conflict_a = _sample_row(
        SysProviderId=88002,
        clinic={"Sys_Address_ID": 7201, "Clinic_Name": "CLINIC A", "Address1": "30 Main St", "State": "MO"},
        providers=[{**alex_by_field, "Sys_Provider_ID": 88002}],
    )
    conflict_b = _sample_row(
        SysProviderId=88002,
        clinic={"Sys_Address_ID": 7202, "Clinic_Name": "CLINIC B", "Address1": "40 Main St", "State": "KS"},
        providers=[{**alex_by_field, "Sys_Provider_ID": 88002, "First_Name": "ROBERT", "Gender": "M"}],
    )
    conflict_roster = extract_roster_index(
        [parse_search_entry(conflict_a, directory_id="PHP"), parse_search_entry(conflict_b, directory_id="PHP")]
    )
    conflict_pair_a = next((oid, pk) for oid, pk, st, _cm in conflict_roster.clinician_entries if st == "MO")
    conflict_resources = list(iter_normalized_resources(conflict_roster, {conflict_pair_a: "1234567893"}))
    conflict_pracs = [rsrc for rsrc in conflict_resources if rsrc["resourceType"] == "Practitioner"]
    assert len(conflict_pracs) == 2


def test_omits_unusable_clinician_names_while_preserving_clinic():
    """Omit punctuation-only clinician names before normalization while keeping the clinic record."""
    unusable_row = _sample_row(
        SysProviderId=None,
        providers=[
            {
                "Last_Name": ".",
                "First_Name": ".",
                "Middle_Initial": "",
                "Suffix": None,
                "Gender": "",
                "Phone": "",
                "Sys_Provider_ID": None,
                "PrimarySpecialtyID": "FM",
                "PrimarySpecialty": "FAMILY MEDICINE",
                "NetworkName": "PHP PPO",
                "Degree": "",
            }
        ],
    )
    roster = extract_roster_index([parse_search_entry(unusable_row, directory_id="PHP")])
    assert roster.omitted_unusable_clinicians == 1
    assert len(roster.offices_by_id) == 1
    assert roster.clinician_office_pairs == 0
    resources = list(iter_normalized_resources(roster, {}))
    assert any(rsrc["resourceType"] == "Location" for rsrc in resources)
    assert not any(rsrc["resourceType"] == "Practitioner" for rsrc in resources)


def test_write_normalized_families_cleans_temp_files_on_errors(tmp_path, monkeypatch):
    """Verify temp files are cleaned up if mkstemp or os.replace fails mid-write."""
    roster = extract_roster_index(_sample_multi_network_entries())
    resolutions = _sample_resolutions_by_pair(roster)

    real_mkstemp = tempfile.mkstemp
    open_calls = [0]

    def _failing_mkstemp(*args, **kwargs):
        open_calls[0] += 1
        if open_calls[0] == 3:
            raise OSError("simulated mkstemp failure")
        return real_mkstemp(*args, **kwargs)

    open_dir = tmp_path / "open-fail"
    monkeypatch.setattr(tempfile, "mkstemp", _failing_mkstemp)
    with pytest.raises(OSError, match="simulated mkstemp failure"):
        write_normalized_families(open_dir, roster, resolutions)
    assert list(open_dir.iterdir()) == []
    monkeypatch.setattr(tempfile, "mkstemp", real_mkstemp)

    real_replace = os.replace
    replace_calls = [0]

    def _failing_replace(src, dst):
        replace_calls[0] += 1
        if replace_calls[0] == 2:
            raise OSError("simulated replace failure")
        return real_replace(src, dst)

    replace_dir = tmp_path / "replace-fail"
    monkeypatch.setattr(os, "replace", _failing_replace)
    with pytest.raises(OSError, match="simulated replace failure"):
        write_normalized_families(replace_dir, roster, resolutions)
    assert [entry.name for entry in replace_dir.iterdir() if entry.name.startswith(".")] == []


def test_write_normalized_families_preserves_write_error_when_close_fails(tmp_path, monkeypatch):
    """Continue closing underlying files and unlinking temps even if GzipFile.close raises."""
    roster = extract_roster_index(_sample_multi_network_entries())
    resolutions = _sample_resolutions_by_pair(roster)
    raw_handles: list = []
    real_gzip_file = gzip.GzipFile

    class _FailingGzipFile(real_gzip_file):
        def __init__(self, *args, **kwargs):
            raw_handles.append(kwargs["fileobj"])
            super().__init__(*args, **kwargs)

        def write(self, data):
            raise OSError("simulated disk full")

        def close(self):
            if not getattr(self, "_close_raised", False):
                self._close_raised = True
                raise OSError("simulated trailer write failure")
            self.fileobj = None

    out_dir = tmp_path / "close-fail"
    monkeypatch.setattr(gzip, "GzipFile", _FailingGzipFile)
    with pytest.raises(OSError, match="simulated disk full"):
        write_normalized_families(out_dir, roster, resolutions)
    assert raw_handles and all(handle.closed for handle in raw_handles)
    assert list(out_dir.iterdir()) == []


def test_npi_resolution_preserves_do_surname():
    """Preserve Do when it is the entire surname while stripping trailing credentials."""
    assert prepare_phpkc_clinician_name({"ProviderLastName": "DO", "ProviderFirstName": "ALICE"}).surname == "DO"
    assert prepare_phpkc_clinician_name({"ProviderLastName": "Do, DO", "ProviderFirstName": "Alice"}).surname == "DO"
    assert (
        prepare_phpkc_clinician_name({"ProviderLastName": "Smith, MD", "ProviderFirstName": "Bob"}).surname == "SMITH"
    )

    do_row = _sample_row(
        SysProviderId=301001,
        providers=[
            {
                "Last_Name": "DO",
                "First_Name": "ALICE",
                "Middle_Initial": "",
                "Suffix": None,
                "Gender": "F",
                "Phone": "8165550100",
                "Sys_Provider_ID": 301001,
                "PrimarySpecialtyID": "FM",
                "PrimarySpecialty": "FAMILY MEDICINE",
                "NetworkName": "PHP PPO",
                "Degree": "MD",
            }
        ],
    )
    roster = extract_roster_index([parse_search_entry(do_row, directory_id="PHP")])
    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    office_id = next(iter(roster.offices_by_id))
    ref_index = empty_reference_index()
    ref_index["cands_by_ak"][keys_by_office[office_id][0]].append(
        _sample_nppes_candidate("1234567893", "DO", "ALICE", "F", taxonomy="207Q00000X", cred="MD", is_dental=False)
    )
    resolved = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    assert resolved[0][2:] == ("1234567893", "tier_1a_address_key")


def _provider_id_conflict_entries() -> list:
    nucc_by_field = {"Address1": "363L00000X", "Address2": "", "Zip": "65806"}
    return [
        _sample_row(
            SysProviderId=401001,
            clinic={"Sys_Address_ID": 8101, "Clinic_Name": "OFF1", "Address1": "10 Oak St", "State": "MO"},
            providers=[_member_by_field("LEE", "ALICE", Middle_Initial="K", Sys_Provider_ID=401001)],
        ),
        _sample_row(
            SysProviderId=401001,
            clinic={
                **nucc_by_field,
                "Sys_Address_ID": 8102,
                "Clinic_Name": "OFF2",
                "Phone": "8165550222",
                "State": "MO",
            },
            providers=[
                _member_by_field(
                    "LEE", "BOB", Middle_Initial="R", Gender="M", Phone="8165550222", Sys_Provider_ID=401001
                )
            ],
        ),
        _sample_row(
            SysProviderId=401001,
            clinic={**nucc_by_field, "Sys_Address_ID": 8103, "Clinic_Name": "OFF3", "State": "MO"},
            providers=[_member_by_field("LEE", "ALICE", Middle_Initial="K", Phone="", Sys_Provider_ID=401001)],
        ),
        _sample_row(
            SysProviderId=401002,
            clinic={"Sys_Address_ID": 8104, "Clinic_Name": "OFF4", "Address1": "20 Oak St", "State": "KS"},
            providers=[_member_by_field("LEE", "ALICE", Middle_Initial="K", Sys_Provider_ID=401002)],
        ),
        _sample_row(
            SysProviderId=401002,
            clinic={**nucc_by_field, "Sys_Address_ID": 8105, "Clinic_Name": "OFF5", "State": "KS"},
            providers=[_member_by_field("LEE", "ALICE", Middle_Initial="M", Phone="", Sys_Provider_ID=401002)],
        ),
    ]


def test_provider_id_propagation_blocks_conflicting_npis_and_names():
    """Block Tier-4 provider-ID propagation on conflicting non-Tier-1 NPIs or mismatched middle names."""
    roster = extract_roster_index(
        [parse_search_entry(entry, directory_id="PHP") for entry in _provider_id_conflict_entries()]
    )
    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    oid_by_name = {off["OfficeName"]: oid for oid, off in roster.offices_by_id.items()}
    ref_index = empty_reference_index()
    alice_by_field = {
        **_sample_nppes_candidate("1234567893", "LEE", "ALICE", "F", taxonomy="207Q00000X", cred="MD", is_dental=False),
        "provider_middle_name": "K",
    }
    ref_index["cands_by_ak"][keys_by_office[oid_by_name["OFF1"]][0]].append(alice_by_field)
    ref_index["cands_by_ak"][keys_by_office[oid_by_name["OFF4"]][0]].append(alice_by_field)
    bob_cand = _sample_nppes_candidate(
        "1245319599", "LEE", "BOB", "M", taxonomy="207Q00000X", cred="MD", is_dental=False
    )
    ref_index["cands_by_state_last"]["MO", "LEE"].append(
        {**bob_cand, "provider_middle_name": "R", "phones": ["8165550222"], "zips": ["64116"]}
    )
    resolved = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    by_office = {oid: (npi, tier) for oid, _pk, npi, tier in resolved}
    assert by_office[oid_by_name["OFF1"]] == ("1234567893", "tier_1a_address_key")
    assert by_office[oid_by_name["OFF2"]] == ("1245319599", "tier_2a_phone")
    assert by_office[oid_by_name["OFF3"]] == (None, "unmatched")
    assert by_office[oid_by_name["OFF4"]] == ("1234567893", "tier_1a_address_key")
    assert by_office[oid_by_name["OFF5"]] == (None, "unmatched")


class _FakeStateDriver:
    def __init__(self, oneil_by_field: dict, compound_by_field: dict):
        self.oneil_by_field = oneil_by_field
        self.compound_by_field = compound_by_field
        self.observed_queries: list[tuple[str, tuple]] = []

    async def fetch(self, sql, *params):
        self.observed_queries.append((sql, params))
        if "u.state_code = $1" in sql:
            norm_last = re.sub(r"[^A-Z0-9]", "", self.oneil_by_field["provider_last_name"].upper())
            return [self.oneil_by_field] if params[0] == "MO" and norm_last in set(params[1]) else []
        if "u.zip5 = ANY($1::varchar[])" in sql:
            cand_tokens = set(re.split(r"[^A-Z0-9]+", self.compound_by_field["provider_last_name"].upper()))
            has_match = params[1] == "MO" and "64116" in set(params[0]) and bool(cand_tokens & set(params[2]))
            return [self.compound_by_field] if has_match else []
        return []


@pytest.mark.asyncio
async def test_state_candidate_loader_normalizes_punctuated_and_compound_surnames():
    """Verify state-scoped surname SQL and ZIP-scoped compound-surname token SQL."""
    nucc_by_field = {"Address1": "363L00000X", "Address2": "", "Zip": "64116", "State": "MO"}
    oneil_row = _sample_row(
        SysProviderId=302001,
        clinic={**nucc_by_field, "Sys_Address_ID": 8201},
        providers=[_member_by_field("O'Neil", "Alice", Sys_Provider_ID=302001)],
    )
    compound_row = _sample_row(
        SysProviderId=302002,
        clinic={**nucc_by_field, "Sys_Address_ID": 8202},
        providers=[_member_by_field("Smith-Jones", "Alice", Phone="", Sys_Provider_ID=302002)],
    )
    roster = extract_roster_index(
        [parse_search_entry(oneil_row, directory_id="PHP"), parse_search_entry(compound_row, directory_id="PHP")]
    )
    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    oneil_base = _sample_nppes_candidate(
        "1234567893", "O'NEIL", "ALICE", "F", taxonomy="207Q00000X", cred="MD", is_dental=False
    )
    compound_base = _sample_nppes_candidate(
        "1245319599", "SMITH-BROWN", "ALICE", "F", taxonomy="207Q00000X", cred="MD", is_dental=False
    )
    driver = _FakeStateDriver(
        {**oneil_base, "st": "MO", "zips": ["64116"], "phones": ["8165550100"]},
        {**compound_base, "st": "MO", "zips": ["64116"], "phones": []},
    )

    async def _no_cancel():
        return None

    ref_index = empty_reference_index()
    await _query_state_candidates(
        driver, "public", roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index, _no_cancel
    )
    assert any("u.state_code = $1" in sql for sql, _params in driver.observed_queries)
    assert any("u.zip5 = ANY($1::varchar[])" in sql for sql, _params in driver.observed_queries)
    resolved = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    by_pid = {pk: (npi, tier) for _oid, pk, npi, tier in resolved}
    assert by_pid["pid:302001"] == ("1234567893", "tier_2a_phone")
    assert by_pid["pid:302002"] == ("1245319599", "tier_2b_compound_zip5")

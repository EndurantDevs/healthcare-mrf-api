# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for APN (NAMCI) Plan-Net M5 normalization and general medical NPPES NPI resolution."""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from process import apn_namci_directory_npi_resolution as npi_res
from process.apn_namci_directory_contract import (
    NETWORK_CODE,
    NETWORK_ORG_ID,
    PAYER_ORG_ID,
    NamciProfile,
    NamciProfileLocation,
    NamciSearchRow,
)
from process.apn_namci_directory_normalization import (
    extract_namci_roster,
    iter_normalized_resources,
    parse_namci_clinician_name,
    write_normalized_families,
)


def _sample_discovered_rows() -> list[NamciSearchRow]:
    return [
        NamciSearchRow(
            kind="provider",
            record_id="1001",
            display_name="Jane A. Example, DO",
            practice_name="Valley Care Clinic LLC",
            locations=("Huntsville, AL 35801", "Madison, AL 35758"),
            specialty="Emergency Medicine",
            profile_path="/find-provider?view=providerprofile&provider_id=1001",
        ),
        NamciSearchRow(
            kind="provider",
            record_id="1002",
            display_name="Robert T. Sample, Jr., CRNP",
            practice_name="North Ridge Family Care",
            locations=("Decatur, AL 35601",),
            specialty="CRNP/Family Practice",
            profile_path="/find-provider?view=providerprofile&provider_id=1002",
        ),
        NamciSearchRow(
            kind="facility",
            record_id="5001",
            display_name="North Valley Regional Hospital",
            practice_name="North Valley Regional Hospital",
            locations=("Huntsville, AL 35801",),
            specialty="Hospital",
            profile_path="/find-facility?view=facilityprofile&provider_id=5001",
        ),
        NamciSearchRow(
            kind="facility",
            record_id="inline-abc1234567890def",
            display_name="Inline Urgent Care Clinic",
            practice_name="Inline Urgent Care Clinic",
            locations=("Madison, AL 35758",),
            specialty="Urgent Care",
            profile_path="",
        ),
    ]


def _sample_profiles_by_key() -> dict[tuple[str, str], NamciProfile]:
    """Build synthetic multi-location provider and facility profiles."""
    loc_1a = NamciProfileLocation(
        "Valley Care Clinic LLC",
        "100 Main Street",
        "Suite 200",
        "Huntsville",
        "AL",
        "35801",
        "(256) 555-0101",
        "Emergency Medicine",
    )
    loc_1b = NamciProfileLocation(
        "Madison Branch Clinic", "450 Oak Drive", "", "Madison", "AL", "35758", "(256) 555-0199", "Emergency Medicine"
    )
    loc_2 = NamciProfileLocation(
        "North Ridge Family Care",
        "200 Pine Ave",
        "",
        "Decatur",
        "AL",
        "35601",
        "(256) 555-0155",
        "CRNP/Family Practice",
    )
    loc_fac = NamciProfileLocation(
        "North Valley Regional Hospital",
        "101 Hospital Way",
        "",
        "Huntsville",
        "AL",
        "35801",
        "(256) 555-0200",
        "Hospital",
    )
    return {
        ("provider", "1001"): NamciProfile("provider", "1001", "Jane A. Example, DO", (loc_1a, loc_1b)),
        ("provider", "1002"): NamciProfile("provider", "1002", "Robert T. Sample, Jr., CRNP", (loc_2,)),
        ("facility", "5001"): NamciProfile("facility", "5001", "North Valley Regional Hospital", (loc_fac,)),
    }


def sample_discovered_and_profiles() -> tuple[list[NamciSearchRow], dict[tuple[str, str], NamciProfile]]:
    """Build deterministic multi-location providers, linked facilities, and inline facilities."""
    return _sample_discovered_rows(), _sample_profiles_by_key()


def test_parse_namci_clinician_name_variants():
    """Parse credentials and generational suffixes from NAMCI provider display names."""
    assert parse_namci_clinician_name("Jane A. Example, DO") == ("Jane", "A", "Example", (), ("DO",))
    assert parse_namci_clinician_name("Robert T. Sample, Jr., CRNP") == ("Robert", "T", "Sample", ("JR",), ("CRNP",))
    assert parse_namci_clinician_name("Aaron Smith, CRNA") == ("Aaron", "", "Smith", (), ("CRNA",))
    assert parse_namci_clinician_name("John Paul Jones III, MD") == ("John", "Paul", "Jones", ("III",), ("MD",))
    assert parse_namci_clinician_name("Alexa M. Doe, PA-C") == ("Alexa", "M", "Doe", (), ("PA-C",))


def _group_resources_by_family(emitted_resources: list[dict]) -> dict[str, list[dict]]:
    grouped_by_family: dict[str, list[dict]] = {}
    for resource_map in emitted_resources:
        grouped_by_family.setdefault(resource_map["resourceType"], []).append(resource_map)
    return grouped_by_family


def _assert_org_and_affiliation_invariants(by_family: dict[str, list[dict]]) -> None:
    org_by_id = {org["id"]: org for org in by_family["Organization"]}
    assert PAYER_ORG_ID in org_by_id
    assert org_by_id[PAYER_ORG_ID]["type"][0]["coding"][0]["code"] == "payer"
    assert NETWORK_ORG_ID in org_by_id
    assert org_by_id[NETWORK_ORG_ID]["identifier"][0]["value"] == NETWORK_CODE
    assert org_by_id[NETWORK_ORG_ID]["partOf"]["reference"] == f"Organization/{PAYER_ORG_ID}"
    assert len(org_by_id) == 7
    assert len(by_family["Location"]) == 5
    assert len(by_family["OrganizationAffiliation"]) == 5
    assert all(
        aff["network"][0]["reference"] == f"Organization/{NETWORK_ORG_ID}"
        for aff in by_family["OrganizationAffiliation"]
    )


def _assert_practitioner_and_role_invariants(by_family: dict[str, list[dict]]) -> None:
    prac_by_id = {prac["id"]: prac for prac in by_family["Practitioner"]}
    assert "apn-namci-npi-1234567893" in prac_by_id
    assert any(
        ident["system"] == "http://hl7.org/fhir/sid/us-npi" and ident["value"] == "1234567893"
        for ident in prac_by_id["apn-namci-npi-1234567893"]["identifier"]
    )
    assert "apn-namci-prac-1002" in prac_by_id
    assert prac_by_id["apn-namci-prac-1002"]["name"][0]["suffix"] == ["JR"]
    assert prac_by_id["apn-namci-prac-1002"]["qualification"] == [{"code": {"text": "CRNP"}}]
    roles = by_family["PractitionerRole"]
    assert len(roles) == 3
    assert all(
        role["extension"][0]["valueReference"]["reference"] == f"Organization/{NETWORK_ORG_ID}" for role in roles
    )
    nucc_codes = {
        coding["code"]
        for role in roles
        for spec in role.get("specialty", ())
        for coding in spec["coding"]
        if coding["system"] == "http://nucc.org/provider-taxonomy"
    }
    assert {"207P00000X", "363LF0000X"} <= nucc_codes


def test_m5_normalization_emits_sorted_plan_net_families(tmp_path):
    """Emit canonically ordered Plan-Net M5 resources with payer, network, facility, and NPI coverage."""
    discovered_rows, profiles_by_key = sample_discovered_and_profiles()
    roster = extract_namci_roster(discovered_rows, profiles_by_key)
    assert (roster.provider_count, roster.facility_count, len(roster.offices_by_id), roster.clinician_office_pairs) == (
        2,
        2,
        5,
        3,
    )
    resolutions_by_pair = {
        (office_id, provider_id): (
            ("1234567893", "tier_1a_address_key") if provider_id == "1001" else (None, "unmatched")
        )
        for office_id, provider_id, _state, _clin in roster.clinician_entries
    }
    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items() if npi}
    emitted_resources = list(iter_normalized_resources(roster, npi_by_pair))
    sort_keys = [(resource_map["resourceType"], resource_map["id"]) for resource_map in emitted_resources]
    assert sort_keys == sorted(sort_keys)

    by_family = _group_resources_by_family(emitted_resources)
    _assert_org_and_affiliation_invariants(by_family)
    _assert_practitioner_and_role_invariants(by_family)

    summary = write_normalized_families(tmp_path / "normalized", roster, resolutions_by_pair)
    assert summary.resource_counts == {
        "Location": 5,
        "Organization": 7,
        "OrganizationAffiliation": 5,
        "Practitioner": 2,
        "PractitionerRole": 3,
    }
    assert (summary.clinician_offices_with_npi, summary.clinician_offices_without_npi) == (2, 1)
    assert summary.npi_resolution_by_tier == {"tier_1a_address_key": 2, "unmatched": 1}


def _sample_npi_offices_and_entries():
    offices_by_id = {
        "off-1": {
            "Address1": "100 Main Street",
            "Address2": "Suite 200",
            "City": "Huntsville",
            "State": "AL",
            "Zip": "35801",
            "ContactPhone": "(256) 555-0101",
        },
        "off-2": {
            "Address1": "450 Oak Drive",
            "Address2": "",
            "City": "Madison",
            "State": "AL",
            "Zip": "35758",
            "ContactPhone": "(256) 555-0199",
        },
        "off-3": {
            "Address1": "200 Pine Ave",
            "Address2": "",
            "City": "Decatur",
            "State": "AL",
            "Zip": "35601",
            "ContactPhone": "(256) 555-0155",
        },
        "off-4": {
            "Address1": "900 Elm Road",
            "Address2": "",
            "City": "Florence",
            "State": "AL",
            "Zip": "35630",
            "ContactPhone": "(256) 555-0188",
        },
    }
    clinician_entries = (
        ("off-1", "1001", "AL", {"ProviderFirstName": "Jane A", "ProviderLastName": "Example", "ProviderSex": ""}),
        ("off-2", "1001", "AL", {"ProviderFirstName": "Jane A", "ProviderLastName": "Example", "ProviderSex": ""}),
        ("off-3", "1002", "AL", {"ProviderFirstName": "Robert T", "ProviderLastName": "Sample", "ProviderSex": ""}),
        ("off-4", "1003", "AL", {"ProviderFirstName": "Taylor", "ProviderLastName": "Ambiguous", "ProviderSex": ""}),
    )
    keys_by_office = {
        "off-1": ("ak-1", "pk-1"),
        "off-2": ("ak-2", "pk-2"),
        "off-3": ("ak-3", "pk-3"),
        "off-4": ("ak-4", "pk-4"),
    }
    return offices_by_id, clinician_entries, keys_by_office


def _sample_npi_reference_index():
    ref_index = npi_res.empty_reference_index()
    ref_index["alias_by_ak"]["ak-1"] = "ak-1-canon"
    ref_index["cands_by_ak"]["ak-1-canon"].append(
        {
            "npi": "1234567893",
            "provider_last_name": "EXAMPLE",
            "provider_first_name": "JANE",
            "provider_middle_name": "A",
            "provider_sex_code": "F",
        }
    )
    ref_index["cands_by_state_last"][("AL", "SAMPLE")].append(
        {
            "npi": "1003000126",
            "provider_last_name": "SAMPLE",
            "provider_first_name": "ROBERT",
            "provider_middle_name": "T",
            "provider_sex_code": "M",
            "phones": ["2565550155"],
            "zips": ["35601"],
        }
    )
    ref_index["cands_by_ak"]["ak-4"].extend(
        [
            {
                "npi": "1111111112",
                "provider_last_name": "AMBIGUOUS",
                "provider_first_name": "TAYLOR",
                "provider_middle_name": "",
                "provider_sex_code": "F",
            },
            {
                "npi": "1111111120",
                "provider_last_name": "AMBIGUOUS",
                "provider_first_name": "TAYLOR",
                "provider_middle_name": "",
                "provider_sex_code": "F",
            },
        ]
    )
    return ref_index


def test_medical_npi_resolution_tiers_and_propagation():
    """Verify Tier-1a alias match, Tier-4 provider_id anchor propagation, Tier-2a phone, and ambiguity refusal."""
    offices_by_id, clinician_entries, keys_by_office = _sample_npi_offices_and_entries()
    ref_index = _sample_npi_reference_index()
    resolved_entries = npi_res.resolve_medical_clinicians_from_index(
        offices_by_id, clinician_entries, keys_by_office, ref_index
    )
    by_pair = {(oid, pid): (npi, tier) for oid, pid, npi, tier in resolved_entries}
    assert by_pair[("off-1", "1001")] == ("1234567893", "tier_1a_address_key")
    assert by_pair[("off-2", "1001")] == ("1234567893", "tier_4_provider_id")
    assert by_pair[("off-3", "1002")] == ("1003000126", "tier_2a_phone")
    assert by_pair[("off-4", "1003")] == (None, "ambiguous")


@pytest.mark.asyncio
async def test_load_medical_reference_index_uses_readonly_active_type1_queries(monkeypatch):
    """Query active Type 1 medical NPPES clinicians read-only without vision-only taxonomy restrictions."""
    executed_queries: list[str] = []

    class _FakeDriver:
        async def fetchval(self, sql, *_args):
            executed_queries.append(sql)
            return 1

        async def fetch(self, sql, *_args):
            executed_queries.append(sql)
            if "address_alias_v1" in sql:
                return []
            if "address_key" in sql and "ANY" in sql:
                return [
                    {
                        "k": "ak-1",
                        "npi": "1234567893",
                        "provider_last_name": "EXAMPLE",
                        "provider_first_name": "JANE",
                        "provider_middle_name": "A",
                        "provider_other_last_name": None,
                        "provider_other_first_name": None,
                        "provider_other_middle_name": None,
                        "provider_sex_code": "F",
                    }
                ]
            return []

    @asynccontextmanager
    async def _fake_readonly(_db, isolation="read committed"):
        assert isolation == "read committed"
        yield SimpleNamespace()

    async def _fake_copy_driver(_session):
        return _FakeDriver()

    async def _noop():
        return None

    token = npi_res._FACTORY.set(object())
    try:
        monkeypatch.setattr(npi_res, "source_readonly_transaction", _fake_readonly)
        monkeypatch.setattr(npi_res, "_copy_driver", _fake_copy_driver)
        directory = SimpleNamespace(db=object(), _schema=lambda: "public")
        offices_by_id = {"off-1": {"Address1": "100 Main St", "City": "Huntsville", "State": "AL", "Zip": "35801"}}
        clinician_entries = (
            ("off-1", "1001", "AL", {"ProviderFirstName": "Jane A", "ProviderLastName": "Example", "ProviderSex": ""}),
        )
        index_by_kind = await npi_res.load_medical_reference_index_from_db(
            directory, offices_by_id, clinician_entries, {"off-1": ("ak-1", "pk-1")}, _noop
        )
    finally:
        npi_res._FACTORY.reset(token)

    assert len(index_by_kind["cands_by_ak"]["ak-1"]) == 1
    assert any("n.entity_type_code = 1" in sql for sql in executed_queries)
    assert not any("152W" in sql for sql in executed_queries)

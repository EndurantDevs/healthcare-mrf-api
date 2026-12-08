# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Health Payment Systems (HPS) Plan-Net M5 normalization."""

from __future__ import annotations

import gzip
import json

from process.hps_directory_contract import RESOURCE_TYPES
from process.hps_directory_normalization import build_roster_from_entries, write_normalized_families


def _sample_alice_entry() -> tuple[int, dict]:
    return (
        1,
        {
            "provider": {
                "providerId": 1001,
                "providerFirstName": "Alice",
                "providerMiddleName": "M",
                "providerLastName": "Example",
                "providerNpi": "1619598539",
                "providerGender": "F",
                "providerType": "MD",
                "languagesSpoken": ["English", "Spanish"],
                "specialties": [{"specialty": "Family Medicine", "isPrimary": True}],
                "providerOffices": [
                    {
                        "officeName": "Example Family Clinic",
                        "officeAddress1": "100 Main St",
                        "officeAddress2": "Suite 200",
                        "officeCity": "Milwaukee",
                        "officeState": "WI",
                        "officeZip": "53202",
                        "officePhone": "4145550100",
                        "officeFax": "4145550101",
                        "officeEmail": "info@example.org",
                        "officeLatitude": "43.0389",
                        "officeLongitude": "-87.9065",
                        "acceptingNewPatients": "Y",
                        "payerIds": [1],
                        "officeType": "Clinic/Center",
                        "websiteUrl": "https://example.org",
                    }
                ],
            },
            "officeProviders": None,
        },
    )


def _sample_bob_entry() -> tuple[int, dict]:
    return (
        3,
        {
            "provider": {
                "providerId": 1002,
                "providerFirstName": "Bob",
                "providerLastName": "Wpsdoc",
                "providerNpi": "1912553314",
                "providerGender": "M",
                "providerType": "DO",
                "specialties": [{"specialty": "Cardiology", "isPrimary": True}],
                "providerOffices": [
                    {
                        "officeName": "Heart Clinic",
                        "officeAddress1": "200 Oak Ave",
                        "officeCity": "Madison",
                        "officeState": "WI",
                        "officeZip": "53703",
                        "officePhone": "6085550123",
                        "acceptingNewPatients": "N",
                        "payerIds": [3],
                        "officeType": "Cardiology Clinic",
                    }
                ],
            },
            "officeProviders": None,
        },
    )


def _sample_facility_entry() -> tuple[int, dict]:
    return (
        4,
        {
            "provider": None,
            "officeProviders": {
                "madaketId": 999,
                "officeName": "Regional Surgical Center",
                "officeAddress1": "300 Pine Rd",
                "officeCity": "Green Bay",
                "officeState": "WI",
                "officeZip": "54301",
                "officePhone": "9205550199",
                "officeType": "Ambulatory Surgery Center",
                "payerIds": [4],
            },
        },
    )


def test_write_normalized_families_emits_m5_with_npis_and_networks(tmp_path):
    entries = [_sample_alice_entry(), _sample_bob_entry(), _sample_facility_entry()]
    offices, practitioners, roles = build_roster_from_entries(entries)
    summary = write_normalized_families(tmp_path / "normalized", offices, practitioners, roles)

    assert summary.total_offices == 3
    assert summary.total_practitioners == 2
    assert summary.practitioners_with_npi == 2
    assert summary.practitioners_without_npi == 0
    assert summary.resource_counts == {
        "Location": 3,
        "Organization": 7,  # payer + 3 networks + 3 office orgs
        "OrganizationAffiliation": 3,
        "Practitioner": 2,
        "PractitionerRole": 2,
    }
    assert summary.network_role_counts == {"hps-ppo": 1, "hps-trilogy": 1, "hps-wps": 2}
    assert summary.network_affiliation_counts == {"hps-ppo": 1, "hps-trilogy": 2, "hps-wps": 2}

    by_family: dict[str, list[dict]] = {}
    for family in RESOURCE_TYPES:
        gz_path = tmp_path / "normalized" / f"{family}.ndjson.gz"
        family_entries = [json.loads(line) for line in gzip.open(gz_path, "rt", encoding="utf-8")]
        assert [entry["id"] for entry in family_entries] == sorted(entry["id"] for entry in family_entries)
        by_family[family] = family_entries

    prac_ids = [person["id"] for person in by_family["Practitioner"]]
    assert prac_ids == ["hps-npi-1619598539", "hps-npi-1912553314"]

    alice_role = next(
        entry
        for entry in by_family["PractitionerRole"]
        if entry["practitioner"]["reference"] == "Practitioner/hps-npi-1619598539"
    )
    alice_nets = [
        ext["valueReference"]["reference"]
        for ext in alice_role["extension"]
        if ext["url"].endswith("/network-reference")
    ]
    assert alice_nets == [
        "Organization/hps-network-ppo",
        "Organization/hps-network-trilogy",
        "Organization/hps-network-wps",
    ]


def test_partial_coordinates_and_repeated_provider_id_npi_resolution(tmp_path):
    first_row = _sample_alice_entry()
    first_row[1]["provider"]["providerNpi"] = ""
    first_row[1]["provider"]["providerOffices"][0]["officeLongitude"] = None

    second_row = _sample_alice_entry()
    second_row[1]["provider"]["providerOffices"][0]["officeLatitude"] = "43.1111"
    second_row[1]["provider"]["providerOffices"][0]["officeLongitude"] = "-87.8888"

    third_row = _sample_alice_entry()
    third_row[1]["provider"]["providerOffices"][0]["officeLatitude"] = "44.0000"
    third_row[1]["provider"]["providerOffices"][0]["officeLongitude"] = "-88.0000"

    conflict_a = _sample_bob_entry()
    conflict_b = _sample_bob_entry()
    conflict_b[1]["provider"]["providerNpi"] = "1245319599"

    offices, practitioners, roles = build_roster_from_entries(
        [first_row, second_row, third_row, conflict_a, conflict_b]
    )
    summary = write_normalized_families(tmp_path / "normalized", offices, practitioners, roles)

    assert summary.total_practitioners == 3
    assert summary.resource_counts["PractitionerRole"] == 3
    locations = [
        json.loads(line) for line in gzip.open(tmp_path / "normalized" / "Location.ndjson.gz", "rt", encoding="utf-8")
    ]
    alice_loc = next(loc for loc in locations if loc["name"] == "Example Family Clinic")
    assert alice_loc["position"] == {"latitude": 43.1111, "longitude": -87.8888}

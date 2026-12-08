# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Willamette Dental M5 Plan-Net resource normalization."""

from __future__ import annotations

from pathlib import Path

from process.ameritas_directory_npi_resolution import (
    compute_office_address_keys,
    empty_reference_index,
    resolve_rows_from_reference_index,
)
from process.willamette_dental_directory_contract import (
    GROUP_NETWORK_ORG_ID,
    OHP_NETWORK_ORG_ID,
)
from process.willamette_dental_directory_normalization import (
    build_normalized_resources,
    extract_roster_rows,
    parse_person_name,
    to_ameritas_resolution_entries,
    write_normalized_families,
)


def _sample_or_office() -> dict:
    return {
        "office_id": "101",
        "slug": "office-or",
        "name": "Example Oregon",
        "url": "https://locations.willamettedental.com/office/office-or/",
        "street": "100 Oak St",
        "city": "Portland",
        "state": "OR",
        "postal_code": "97205",
        "phone": "(855) 433-6825",
        "latitude": 45.52,
        "longitude": -122.68,
        "hours": [{"day_code": "mon", "opens": "07:00:00", "closes": "17:30:00"}],
        "providers": [
            {
                "url": "https://locations.willamettedental.com/provider/100-oak-jane-doe/",
                "slug": "100-oak-jane-doe",
                "display_name": "Jane Q Doe, DDS, MSD",
                "specialty": "Orthodontist",
                "npi": "1000000004",
                "languages": ["English"],
            },
            {
                "url": "https://locations.willamettedental.com/provider/100-oak-pat-lee/",
                "slug": "100-oak-pat-lee",
                "display_name": "Pat Lee, DMD",
                "specialty": "General Dentist",
                "npi": "",
                "languages": ["English"],
            },
        ],
    }


def _sample_wa_office() -> dict:
    return {
        "office_id": "202",
        "slug": "office-wa",
        "name": "Example Washington",
        "url": "https://locations.willamettedental.com/office/office-wa/",
        "street": "200 Pine Ave",
        "city": "Vancouver",
        "state": "WA",
        "postal_code": "98665",
        "phone": "(855) 433-6825",
        "latitude": 45.68,
        "longitude": -122.66,
        "hours": [],
        "providers": [
            {
                "url": "https://locations.willamettedental.com/provider/200-pine-jane-doe/",
                "slug": "200-pine-jane-doe",
                "display_name": "Jane Q Doe, DDS, MSD",
                "specialty": "Orthodontist",
                "npi": "1000000004",
                "languages": ["English", "Spanish"],
            },
            {
                "url": "https://locations.willamettedental.com/provider/200-pine-sam-dent/",
                "slug": "200-pine-sam-dent",
                "display_name": "Sam Dent, LD",
                "specialty": "Denturist",
                "npi": "",
                "languages": ["English"],
            },
        ],
    }


def _sample_offices() -> list[dict]:
    return [_sample_or_office(), _sample_wa_office()]


def _sample_profiles_by_url() -> dict[str, dict]:
    base = "https://locations.willamettedental.com/provider"
    return {
        f"{base}/100-oak-jane-doe/": {
            "url": f"{base}/100-oak-jane-doe/",
            "slug": "100-oak-jane-doe",
            "npi": "1000000004",
            "languages": ["English"],
            "accepts_ohp": True,
            "ohp_accepting_new_patients": True,
        },
        f"{base}/100-oak-pat-lee/": {
            "url": f"{base}/100-oak-pat-lee/",
            "slug": "100-oak-pat-lee",
            "npi": "",
            "languages": ["English", "Korean"],
            "accepts_ohp": True,
            "ohp_accepting_new_patients": False,
        },
        f"{base}/200-pine-jane-doe/": {
            "url": f"{base}/200-pine-jane-doe/",
            "slug": "200-pine-jane-doe",
            "npi": "1000000004",
            "languages": ["Spanish"],
            "accepts_ohp": False,
            "ohp_accepting_new_patients": None,
        },
        f"{base}/200-pine-sam-dent/": {
            "url": f"{base}/200-pine-sam-dent/",
            "slug": "200-pine-sam-dent",
            "npi": "",
            "languages": ["English"],
            "accepts_ohp": False,
            "ohp_accepting_new_patients": None,
        },
    }


def _sample_snapshot() -> dict:
    return {
        "adapter_id": "willamette-dental-directory-html-v1",
        "distinct_states": ["ID", "OR", "WA"],
        "sitemap_office_count": 2,
        "sitemap_provider_count": 3,
        "offices": _sample_offices(),
        "profiles_by_url": _sample_profiles_by_url(),
    }


def _sample_resolutions_by_row() -> dict[int, tuple[str | None, str]]:
    return {
        1: ("1000000004", "tier_0_publisher_npi"),
        2: ("1000000012", "tier_1a_address_key"),
        3: ("1000000004", "tier_0_publisher_npi"),
        4: (None, "unmatched"),
    }


def test_parse_person_name_handles_prefixes_and_credentials():
    human, lookup = parse_person_name("Dr. Ruben I Alcazar")
    assert human["prefix"] == ["Dr."]
    assert human["given"] == ["Ruben", "I"]
    assert human["family"] == "Alcazar"
    assert lookup == "Ruben I Alcazar"

    human2, lookup2 = parse_person_name("Jane Q Doe, DDS, MSD")
    assert human2["given"] == ["Jane", "Q"]
    assert human2["family"] == "Doe"
    assert human2["suffix"] == ["DDS", "MSD"]
    assert lookup2 == "Jane Q Doe"

    human3, lookup3 = parse_person_name("Sam Dent, LD")
    assert human3["suffix"] == ["LD"]
    assert lookup3 == "Sam Dent"


def test_build_normalized_resources_deduplicates_and_emits_networks():
    snapshot = _sample_snapshot()
    roster_entries = extract_roster_rows(snapshot)
    assert len(roster_entries) == 4
    ameritas_entries = to_ameritas_resolution_entries(roster_entries)
    assert [entry["name"] for entry in ameritas_entries] == ["Jane Q Doe", "Pat Lee", "Jane Q Doe", "Sam Dent"]

    resources_by_family, stats_by_name = build_normalized_resources(
        snapshot, roster_entries, _sample_resolutions_by_row()
    )
    assert stats_by_name["total_offices"] == 2
    assert stats_by_name["ohp_offices"] == 1
    assert stats_by_name["clinician_offices_with_npi"] == 3
    assert stats_by_name["clinician_offices_without_npi"] == 1
    assert stats_by_name["ohp_clinician_office_pairs"] == 2

    org_ids = [org["id"] for org in resources_by_family["Organization"]]
    assert GROUP_NETWORK_ORG_ID in org_ids
    assert OHP_NETWORK_ORG_ID in org_ids
    assert "willamette-dental-clinic-101" in org_ids
    assert "willamette-dental-clinic-202" in org_ids

    assert len(resources_by_family["Practitioner"]) == 3
    jane = next(
        prac for prac in resources_by_family["Practitioner"] if prac["id"] == "willamette-dental-npi-1000000004"
    )
    assert [comm["text"] for comm in jane["communication"]] == ["English", "Spanish"]


def test_ohp_extensions_affiliations_and_ndjson_writer(tmp_path: Path):
    snapshot = _sample_snapshot()
    roster_entries = extract_roster_rows(snapshot)
    resolutions_by_row = _sample_resolutions_by_row()
    resources_by_family, _ = build_normalized_resources(snapshot, roster_entries, resolutions_by_row)

    roles_by_pair = {
        (role["practitioner"]["reference"], role["location"][0]["reference"]): role
        for role in resources_by_family["PractitionerRole"]
    }
    jane_or = roles_by_pair[("Practitioner/willamette-dental-npi-1000000004", "Location/willamette-dental-loc-101")]
    net_refs = [
        ext["valueReference"]["reference"] for ext in jane_or["extension"] if ext["url"].endswith("network-reference")
    ]
    assert net_refs == [f"Organization/{GROUP_NETWORK_ORG_ID}", f"Organization/{OHP_NETWORK_ORG_ID}"]
    jane_newpt_exts = [ext for ext in jane_or["extension"] if ext["url"].endswith("newpatients")]
    assert jane_newpt_exts[0]["extension"][0]["valueCodeableConcept"]["coding"][0]["code"] == "newpt"
    assert jane_or["specialty"][0]["coding"][0]["code"] == "1223X0400X"

    pat_or = roles_by_pair[("Practitioner/willamette-dental-npi-1000000012", "Location/willamette-dental-loc-101")]
    pat_newpt_exts = [ext for ext in pat_or["extension"] if ext["url"].endswith("newpatients")]
    assert pat_newpt_exts[0]["extension"][0]["valueCodeableConcept"]["coding"][0]["code"] == "nopt"

    aff_by_id = {aff["id"]: aff for aff in resources_by_family["OrganizationAffiliation"]}
    assert [net["reference"] for net in aff_by_id["willamette-dental-aff-101"]["network"]] == [
        f"Organization/{GROUP_NETWORK_ORG_ID}",
        f"Organization/{OHP_NETWORK_ORG_ID}",
    ]
    assert [net["reference"] for net in aff_by_id["willamette-dental-aff-202"]["network"]] == [
        f"Organization/{GROUP_NETWORK_ORG_ID}",
    ]

    summary = write_normalized_families(tmp_path / "normalized", snapshot, roster_entries, resolutions_by_row)
    assert summary.resource_counts == {
        "Location": 2,
        "Organization": 4,
        "OrganizationAffiliation": 2,
        "Practitioner": 3,
        "PractitionerRole": 4,
    }


def test_ameritas_resolution_entries_pass_reference_resolver():
    roster_entries = extract_roster_rows(_sample_snapshot())
    entries = to_ameritas_resolution_entries(roster_entries)
    keys_by_office = compute_office_address_keys(entries)
    resolved = resolve_rows_from_reference_index(entries, keys_by_office, empty_reference_index())
    resolved_by_row = {int(ain): (npi, tier) for ain, npi, tier in resolved}
    assert resolved_by_row[1] == ("1000000004", "tier_0_publisher_npi")
    assert resolved_by_row[2] == (None, "unmatched")
    assert resolved_by_row[3] == ("1000000004", "tier_0_publisher_npi")
    assert resolved_by_row[4] == (None, "unmatched")

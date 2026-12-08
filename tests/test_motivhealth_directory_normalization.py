# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for MotivHealth multi-network M5 FHIR normalization and parser compatibility."""

from __future__ import annotations

import gzip
import importlib
import itertools
import json
import os
from datetime import date

import pytest

from process.motivhealth_directory_contract import (
    NETWORK_SPECS,
    ORG_NAME,
    PAYER_ORG_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    MotivHealthAddress,
    MotivHealthFacilityEntry,
    MotivHealthParsedSnapshot,
    MotivHealthProviderEntry,
    MotivHealthSpecialty,
)
from process.motivhealth_directory_normalization import (
    iter_normalized_resources,
    parse_clinician_name,
    write_normalized_families,
)

directory = importlib.import_module("process.provider_directory_fhir")


def _sample_addresses() -> dict[str, MotivHealthAddress]:
    return {
        "slc": MotivHealthAddress(
            "50 Medical Dr N", "Salt Lake City", "UT", "84132", False, "(801) 585-7575", 40.7717018, -111.836998
        ),
        "telehealth": MotivHealthAddress("TELEHEALTH", "", "", "", False, "(385) 354-6584", 40.7632523, -111.8930435),
        "denver": MotivHealthAddress(
            "1875 Lawrence St Ste 350", "Denver", "CO", "80202", False, "(303) 315-6100", 39.7513046, -104.9933929
        ),
        "holy_cross": MotivHealthAddress(
            "1050 E S Temple", "Salt Lake City", "UT", "84102", False, "(801) 585-7575", 40.7679596, -111.8613205
        ),
    }


def _make_provider(
    network_code: str,
    provider_id: str,
    name: str,
    office: str,
    address: MotivHealthAddress,
    specialty: MotivHealthSpecialty,
    degree: str,
    **flags,
) -> MotivHealthProviderEntry:
    return MotivHealthProviderEntry(
        network_code=network_code,
        provider_id=provider_id,
        raw_name=name,
        office_name=office,
        address=address,
        specialties=(specialty,),
        degrees=(degree,),
        languages=flags.get("languages", ()),
        gender=flags.get("gender", ""),
        accepting_new_patients=flags.get("accepting"),
        is_primary_care=flags.get("primary_care"),
        is_telehealth=flags.get("telehealth"),
        is_board_certified=flags.get("board_certified"),
        is_ada_compliant=flags.get("ada_compliant"),
        county=flags.get("county", ""),
    )


def _sample_providers(addresses_by_key: dict[str, MotivHealthAddress]) -> tuple[MotivHealthProviderEntry, ...]:
    """Return representative multi-network clinician entries spanning UT, CO, and telehealth."""
    return (
        _make_provider(
            "MOT",
            "1952830416",
            "JORY LIANG, MD",
            "Vascular Neurology - SOM",
            addresses_by_key["slc"],
            MotivHealthSpecialty("Neurology", "2084N0400X"),
            "MD",
            languages=("English",),
            accepting=True,
            telehealth=False,
            primary_care=True,
            board_certified=True,
            ada_compliant=True,
            county="Salt Lake",
        ),
        _make_provider(
            "WAS",
            "1952830416",
            "JORY LIANG, MD",
            "Vascular Neurology - SOM",
            addresses_by_key["slc"],
            MotivHealthSpecialty("Vascular Neurology", "2084V0102X"),
            "MD",
            gender="F",
            accepting=True,
            telehealth=False,
        ),
        _make_provider(
            "TAC",
            "NON-NPI-99",
            "Leilah Deborah Zahedi-Spung, MD",
            "Children's Hospital CU Medicine",
            addresses_by_key["denver"],
            MotivHealthSpecialty("Maternal & Fetal Medicine", ""),
            "MD",
            gender="F",
            accepting=False,
            telehealth=False,
            county="Denver",
        ),
        _make_provider(
            "WSP",
            "1497725501",
            "DEBBIE SUTHERLAND, LCSW",
            "Virtual Behavioral Health",
            addresses_by_key["telehealth"],
            MotivHealthSpecialty("Clinical Social Work", "1041C0700X"),
            "LCSW",
            telehealth=True,
        ),
    )


def _sample_facilities(addresses_by_key: dict[str, MotivHealthAddress]) -> tuple[MotivHealthFacilityEntry, ...]:
    return (
        MotivHealthFacilityEntry(
            "MOT",
            "189980",
            "Holy Cross Hospital",
            addresses_by_key["holy_cross"],
            (MotivHealthSpecialty("Hospital", "282N00000X"),),
            None,
            True,
            "Salt Lake",
        ),
        MotivHealthFacilityEntry(
            "WAS",
            "",
            "Holy Cross Hospital",
            addresses_by_key["holy_cross"],
            (MotivHealthSpecialty("Clinic", ""),),
            None,
            None,
            "",
        ),
        MotivHealthFacilityEntry(
            "TAC",
            "1568904100",
            "Denver Regional Surgery Center",
            addresses_by_key["denver"],
            (MotivHealthSpecialty("Ambulatory Surgical Center", "261QA1903X"),),
            None,
            None,
            "Denver",
        ),
    )


def _sample_snapshot() -> MotivHealthParsedSnapshot:
    addresses_by_key = _sample_addresses()
    return MotivHealthParsedSnapshot(
        providers=_sample_providers(addresses_by_key),
        facilities=_sample_facilities(addresses_by_key),
        network_codes=("MOT", "WAS", "WSP", "TAC"),
        provider_specialty_counts_by_network={"MOT": 659, "WAS": 659, "WSP": 659, "TAC": 85},
        facility_specialty_counts_by_network={"MOT": 153, "WAS": 153, "WSP": 153, "TAC": 43},
    )


def test_parse_clinician_name_handles_motivhealth_formats():
    assert parse_clinician_name("BETTY LIU, MD") == ("LIU", ["BETTY"], [], ["MD"])
    assert parse_clinician_name("Leilah Deborah Zahedi-Spung, MD") == (
        "Zahedi-Spung",
        ["Leilah", "Deborah"],
        [],
        ["MD"],
    )
    assert parse_clinician_name("KIMBERLY READE, CMHC, LCSW") == ("READE", ["KIMBERLY"], [], ["CMHC", "LCSW"])
    assert parse_clinician_name("JOHN SMITH JR., MD") == ("SMITH", ["JOHN"], ["JR"], ["MD"])
    assert parse_clinician_name("JOHN SMITH, JR, MD") == ("SMITH", ["JOHN"], ["JR"], ["MD"])
    assert parse_clinician_name("Jane Do, MD") == ("Do", ["Jane"], [], ["MD"])
    assert parse_clinician_name("JANE DOE PA-C") == ("DOE", ["JANE"], [], ["PA-C"])


def test_normalization_emits_payer_networks_and_practitioners(tmp_path):
    snapshot = _sample_snapshot()
    summary = write_normalized_families(tmp_path / "normalized", snapshot)

    assert summary.practitioners_with_npi == 2
    assert summary.practitioners_without_npi == 1
    assert summary.facilities_with_npi == 1
    assert summary.facilities_without_npi == 1
    assert summary.resource_counts == {
        "Location": 5,
        "Organization": 10,
        "OrganizationAffiliation": 5,
        "Practitioner": 3,
        "PractitionerRole": 3,
    }

    resources = list(iter_normalized_resources(snapshot))
    keys = [(entry["resourceType"], entry["id"]) for entry in resources]
    assert keys == sorted(keys)

    orgs_by_id = {entry["id"]: entry for entry in resources if entry["resourceType"] == "Organization"}
    assert orgs_by_id[PAYER_ORG_ID]["name"] == ORG_NAME
    for spec in NETWORK_SPECS:
        net_org = orgs_by_id[spec.network_org_id]
        assert net_org["name"] == spec.display_name
        assert net_org["partOf"] == {"reference": f"Organization/{PAYER_ORG_ID}"}

    pracs_by_id = {entry["id"]: entry for entry in resources if entry["resourceType"] == "Practitioner"}
    jory_prac = pracs_by_id["motivhealth-npi-1952830416"]
    assert {"system": "http://hl7.org/fhir/sid/us-npi", "value": "1952830416"} in jory_prac["identifier"]
    assert jory_prac["gender"] == "female"
    assert jory_prac["name"] == [{"family": "LIANG", "given": ["JORY"]}]

    roles_by_prac = {
        entry["practitioner"]["reference"]: entry for entry in resources if entry["resourceType"] == "PractitionerRole"
    }
    jory_role = roles_by_prac["Practitioner/motivhealth-npi-1952830416"]
    network_refs = [
        ext["valueReference"]["reference"]
        for ext in jory_role["extension"]
        if ext["url"].endswith("/network-reference")
    ]
    assert network_refs == [
        "Organization/motivhealth-motiv-network",
        "Organization/motivhealth-wasatch-network",
    ]
    nucc_codes = {
        coding["code"]
        for spec_concept in jory_role["specialty"]
        for coding in spec_concept["coding"]
        if coding["system"] == "http://nucc.org/provider-taxonomy"
    }
    assert nucc_codes == {"2084N0400X", "2084V0102X"}


def test_normalization_emits_facilities_affiliations_and_locations():
    resources = list(iter_normalized_resources(_sample_snapshot()))
    orgs_by_id = {entry["id"]: entry for entry in resources if entry["resourceType"] == "Organization"}
    affiliations_by_org = {
        entry["participatingOrganization"]["reference"]: entry
        for entry in resources
        if entry["resourceType"] == "OrganizationAffiliation"
    }
    holy_cross_org = next(org_map for org_map in orgs_by_id.values() if org_map.get("name") == "Holy Cross Hospital")
    holy_cross_aff = affiliations_by_org[f"Organization/{holy_cross_org['id']}"]
    assert holy_cross_aff["network"] == [
        {"reference": "Organization/motivhealth-motiv-network"},
        {"reference": "Organization/motivhealth-wasatch-network"},
    ]
    assert {"system": "urn:motivhealth:facility", "value": "189980"} in holy_cross_org["identifier"]

    denver_fac_org = next(
        org_map for org_map in orgs_by_id.values() if org_map.get("name") == "Denver Regional Surgery Center"
    )
    assert {"system": "http://hl7.org/fhir/sid/us-npi", "value": "1568904100"} in denver_fac_org["identifier"]

    locations = [entry for entry in resources if entry["resourceType"] == "Location"]
    assert any(loc_map.get("position") == {"latitude": 40.7717018, "longitude": -111.836998} for loc_map in locations)
    assert any(
        any(coding["code"] == "VI" for type_cc in loc_map.get("type", []) for coding in type_cc.get("coding", []))
        for loc_map in locations
    )


def test_normalized_ndjson_parses_through_fhir_parser(monkeypatch, tmp_path):
    monkeypatch.setattr(directory, "FHIR_FETCH_MODES", directory.FHIR_FETCH_MODES | {TRANSPORT})
    snapshot = _sample_snapshot()
    summary = write_normalized_families(tmp_path / "normalized", snapshot)
    acquisition = directory.FHIRAcquisitionContext(
        fetch_mode=TRANSPORT,
        semantic_projection_as_of=date(2026, 12, 8),
    )
    parsed_count = 0
    for family in RESOURCE_TYPES:
        gz_path = tmp_path / "normalized" / f"{family}.ndjson.gz"
        with gzip.open(gz_path, "rt", encoding="utf-8") as handle:
            for line in handle:
                resource_map = json.loads(line)
                model, parsed_row = directory.parse_fhir_resource(
                    SOURCE_ID,
                    resource_map,
                    resource_url=f"urn:motivhealth:normalized:{family}:{resource_map['id']}",
                    acquisition=acquisition,
                    run_id="test-run",
                )
                assert model is not None and parsed_row is not None
                parsed_count += 1
    assert parsed_count == sum(summary.resource_counts.values())


def _extract_new_patients_by_network(role: dict[str, object]) -> dict[str, str]:
    new_patients_by_net: dict[str, str] = {}
    for ext in role["extension"]:
        if not ext["url"].endswith("/newpatients"):
            continue
        sub_by_url = {sub["url"]: sub for sub in ext["extension"]}
        net_ref = sub_by_url["fromNetwork"]["valueReference"]["reference"]
        new_patients_by_net[net_ref] = sub_by_url["acceptingPatients"]["valueCodeableConcept"]["coding"][0]["code"]
    return new_patients_by_net


def test_per_network_new_patients_and_helper_flags():
    slc_addr = _sample_addresses()["slc"]
    spec = MotivHealthSpecialty("Family Practice", "207Q00000X")
    providers = (
        _make_provider(
            "MOT",
            "1952830416",
            "JORY LIANG, MD",
            "Salt Lake Family Clinic",
            slc_addr,
            spec,
            "MD",
            accepting=True,
            primary_care=True,
            ada_compliant=True,
        ),
        _make_provider(
            "WAS", "1952830416", "JORY LIANG, MD", "Salt Lake Family Clinic", slc_addr, spec, "MD", accepting=False
        ),
        _make_provider(
            "WSP", "1952830416", "JORY LIANG, MD", "Salt Lake Family Clinic", slc_addr, spec, "MD", accepting=None
        ),
    )
    snapshot = MotivHealthParsedSnapshot(
        providers=providers,
        facilities=(),
        network_codes=("MOT", "WAS", "WSP"),
        provider_specialty_counts_by_network={"MOT": 1, "WAS": 1, "WSP": 1},
        facility_specialty_counts_by_network={"MOT": 0, "WAS": 0, "WSP": 0},
    )
    resources = list(iter_normalized_resources(snapshot))
    roles = [entry for entry in resources if entry["resourceType"] == "PractitionerRole"]
    assert len(roles) == 1
    assert roles[0]["code"][0]["coding"][0]["display"] == "Primary Care Provider"
    assert _extract_new_patients_by_network(roles[0]) == {
        "Organization/motivhealth-motiv-network": "newpt",
        "Organization/motivhealth-wasatch-network": "nopt",
    }
    locations = [entry for entry in resources if entry["resourceType"] == "Location"]
    assert len(locations) == 1
    assert any(ext["url"].endswith("/accessibility") for ext in locations[0].get("extension", []))


def test_zero_id_distinct_clinicians_and_office_scoped_name_fallback():
    addresses = _sample_addresses()
    spec = MotivHealthSpecialty("Family Practice", "207Q00000X")
    snapshot = MotivHealthParsedSnapshot(
        providers=(
            _make_provider("MOT", "0", "Jane Do, MD", "Salt Lake Clinic", addresses["slc"], spec, "MD"),
            _make_provider("MOT", "0", "John Smith, MD", "Salt Lake Clinic", addresses["slc"], spec, "MD"),
            _make_provider("WAS", "", "John Smith, MD", "Salt Lake Clinic", addresses["slc"], spec, "MD"),
            _make_provider("TAC", "", "John Smith, MD", "Denver Clinic", addresses["denver"], spec, "MD"),
        ),
        facilities=(),
        network_codes=("MOT", "WAS", "TAC"),
        provider_specialty_counts_by_network={"MOT": 1, "WAS": 1, "TAC": 1},
        facility_specialty_counts_by_network={"MOT": 0, "WAS": 0, "TAC": 0},
    )
    resources = list(iter_normalized_resources(snapshot))
    pracs = [entry for entry in resources if entry["resourceType"] == "Practitioner"]
    roles = [entry for entry in resources if entry["resourceType"] == "PractitionerRole"]

    assert len(pracs) == 3
    assert len(roles) == 3
    jane_prac = next(prac for prac in pracs if prac["name"][0]["family"] == "Do")
    assert jane_prac["name"] == [{"family": "Do", "given": ["Jane"]}]
    john_pracs = [prac for prac in pracs if prac["name"][0]["family"] == "Smith"]
    assert len(john_pracs) == 2
    assert john_pracs[0]["id"] != john_pracs[1]["id"]

    slc_john_roles = [
        role
        for role in roles
        if len([ext for ext in role["extension"] if ext["url"].endswith("/network-reference")]) == 2
    ]
    assert len(slc_john_roles) == 1


def test_write_normalized_families_cleans_up_temp_files_on_failure(monkeypatch, tmp_path):
    snapshot = _sample_snapshot()
    open_fail_dir = tmp_path / "open_fail"
    real_fchmod = os.fchmod
    chmod_counter = itertools.count(1)

    def _fail_third_fchmod(fd: int, mode: int) -> None:
        if next(chmod_counter) == 3:
            raise OSError("simulated fchmod failure")
        real_fchmod(fd, mode)

    monkeypatch.setattr(os, "fchmod", _fail_third_fchmod)
    with pytest.raises(OSError, match="simulated fchmod failure"):
        write_normalized_families(open_fail_dir, snapshot)
    assert list(open_fail_dir.iterdir()) == []

    monkeypatch.setattr(os, "fchmod", real_fchmod)
    replace_fail_dir = tmp_path / "replace_fail"
    real_replace = os.replace
    replace_counter = itertools.count(1)

    def _fail_second_replace(src, dst) -> None:
        if next(replace_counter) == 2:
            raise OSError("simulated replace failure")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", _fail_second_replace)
    with pytest.raises(OSError, match="simulated replace failure"):
        write_normalized_families(replace_fail_dir, snapshot)
    assert not [path for path in replace_fail_dir.iterdir() if path.name.startswith(".")]

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Sun Life Dental M5 FHIR normalization."""

from __future__ import annotations

from process.sunlife_dental_directory_contract import RESOURCE_TYPES
from process.sunlife_dental_directory_normalization import SunLifeNormalizationAccumulator


def _synthetic_row(**overrides):
    row_by_field = {
        "specialty": "00",
        "specLabel": "General Dentist",
        "fname": "JORDAN",
        "mname": "A",
        "lname": "EXAMPLE",
        "suffix": "",
        "gender": "F",
        "npi": "1234567893",
        "dentistId": "900001",
        "statelic": "DN-1001",
        "facilityName": "EXAMPLE DENTAL GROUP\r",
        "facilityNumber": "",
        "addr1": "100 MAIN ST",
        "addr2": "STE 200",
        "city": "SPRINGFIELD",
        "state": "MA",
        "zip": "01101",
        "latitude": "42.1015",
        "longitude": "-72.5898",
        "phone": "(413) 555-0100",
        "email": "office@example.test",
        "languages": "ENGLISH SPANISH",
        "openFlag": "Y",
        "accessFlag": "Y",
        "xhoursFlag": "N",
        "sbaFlag": "",
        "networkNumber": "47",
    }
    row_by_field.update(overrides)
    return row_by_field


def test_normalization_merges_multi_network_roles_and_preserves_distinct_offices():
    """One dentist in PPO 47 + DHMO 23 at one office yields one role with two network refs."""
    acc = SunLifeNormalizationAccumulator()
    acc.ingest_row("47", _synthetic_row(networkNumber="47", openFlag="Y", specialty="00", specLabel="General Dentist"))
    acc.ingest_row(
        "23",
        _synthetic_row(
            networkNumber="23",
            facilityNumber="0012345",
            openFlag="N",
            sbaFlag="SBA",
            specialty="20",
            specLabel="Orthodontist",
        ),
    )
    acc.ingest_row(
        "46",
        _synthetic_row(networkNumber="46", addr1="200 SECOND AVE", addr2="", facilityName="RIVER DENTAL CLINIC"),
    )
    by_family = {family: list(acc.iter_family(family)) for family in RESOURCE_TYPES}
    practitioner = by_family["Practitioner"][0]
    assert len(by_family["Practitioner"]) == 1 and practitioner["id"] == "sunlife-npi-1234567893"
    assert practitioner["communication"] == [{"text": "English"}, {"text": "Spanish"}]
    assert practitioner["qualification"][0]["identifier"][0]["value"] == "DN-1001"
    shared_loc = next(loc for loc in by_family["Location"] if loc["address"]["line"] == ["100 MAIN ST", "STE 200"])
    assert shared_loc["name"] == "EXAMPLE DENTAL GROUP"
    assert shared_loc["identifier"] == [{"system": "urn:sunlife-dental:facility-number", "value": "0012345"}]
    assert {"sunlife-network-ppo-47", "sunlife-network-focus-46", "sunlife-network-dhmo-23"} <= {
        org["id"] for org in by_family["Organization"]
    }
    assert len(by_family["OrganizationAffiliation"]) == 2 and len(by_family["PractitionerRole"]) == 2
    shared_role = next(
        role
        for role in by_family["PractitionerRole"]
        if role["location"][0]["reference"] == f"Location/{shared_loc['id']}"
    )
    net_refs = [
        ext["valueReference"]["reference"]
        for ext in shared_role["extension"]
        if ext["url"].endswith("network-reference")
    ]
    assert net_refs == ["Organization/sunlife-network-dhmo-23", "Organization/sunlife-network-ppo-47"]
    assert {"url": "urn:sunlife-dental:sba", "valueBoolean": True} in shared_role["extension"]
    nucc_codes = {
        coding["code"]
        for spec in shared_role["specialty"]
        for coding in spec["coding"]
        if coding["system"] == "http://nucc.org/provider-taxonomy"
    }
    assert nucc_codes == {"1223G0001X", "1223X0400X"}
    assert acc.network_counts()["sunlife-network-dhmo-23"]["practitioner_roles"] == 1


def test_normalization_falls_back_on_invalid_npi_and_skips_blank_address():
    """Count invalid NPIs, fall back to dentistId, and skip rows lacking address evidence."""
    acc = SunLifeNormalizationAccumulator()
    acc.ingest_row("47", _synthetic_row(npi="9999999999", dentistId="777001"))
    acc.ingest_row("47", _synthetic_row(addr1="", addr2="", city="", state="", zip=""))

    practitioners = list(acc.iter_family("Practitioner"))
    assert len(practitioners) == 1
    assert practitioners[0]["id"].startswith("sunlife-dentist-")
    assert practitioners[0]["identifier"] == [{"system": "urn:sunlife-dental:dentist-id", "value": "777001"}]
    assert acc.stats["npi_invalid"] == 1
    assert acc.stats["rows_skipped_no_address"] == 1

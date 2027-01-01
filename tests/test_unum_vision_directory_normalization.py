# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for SQLite capture merging and Plan-Net M5 FHIR normalization."""

import sqlite3

import pytest

from process.importers.provider_directory.unum_vision.contract import NETWORK_ORG_ID, RESOURCE_TYPES
from process.importers.provider_directory.unum_vision.normalization import (
    PAYER_ORG_ID,
    normalize_and_stage,
    parse_clinician_name,
)
from process.importers.provider_directory.unum_vision.store import (
    MemberWindowRecord,
    UnumVisionCapture,
    is_initialized_capture,
)

_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"

_SAMPLE_MERGED_ENTRIES = (
    {
        "practice_office_id": "1001",
        "practice_office_name": "SAMPLE EYE CARE #1",
        "address1": "100 MAIN ST",
        "address2": "",
        "city": "AUSTIN",
        "state": "TX",
        "zip": "787011234",
        "phone": "(512)555-0100",
        "latitude": 30.2672,
        "longitude": -97.7431,
        "distance_m": 500.0,
        "service": "Exam and Materials",
        "designation": "Value Added",
        "providers": (("501", "ALEX RIVERA OD"),),
    },
    {
        "practice_office_id": "1001",
        "practice_office_name": "SAMPLE EYE CARE #1",
        "address1": "100 MAIN ST",
        "address2": "",
        "city": "AUSTIN",
        "state": "TX",
        "zip": "787011234",
        "phone": "(512)555-0100",
        "latitude": 30.2672,
        "longitude": -97.7431,
        "distance_m": 500.0,
        "service": "Safety Eyewear*",
        "designation": "None",
        "providers": (("502", "JORDAN LEE MD"),),
    },
    {
        "practice_office_id": "1002",
        "practice_office_name": "SAMPLE EYE CARE #2",
        "address1": "200 OAK AVE",
        "address2": "STE 4",
        "city": "AUSTIN",
        "state": "TX",
        "zip": "78702",
        "phone": "5125550199",
        "latitude": 30.2700,
        "longitude": -97.7300,
        "distance_m": 1500.0,
        "service": "Exam Only",
        "designation": "None",
        "providers": (("501", "ALEX RIVERA OD"),),
    },
    {
        "practice_office_id": "1003",
        "practice_office_name": "SAMPLE RETAIL OPTICAL",
        "address1": "300 ELM ST",
        "address2": "",
        "city": "AUSTIN",
        "state": "TX",
        "zip": "78703",
        "phone": "(512)555-0155",
        "latitude": 30.2750,
        "longitude": -97.7500,
        "distance_m": 2100.0,
        "service": "Materials Only",
        "designation": "Costco",
        "providers": (),
    },
)

_SAMPLE_DETAIL_BATCH = (
    (
        "1001",
        "501",
        {
            "provider_name": "Dr. ALEX RIVERA",
            "specialty": "Optometrist",
            "gender": "Female",
            "license": "TX1001",
            "npid": "1234567893",
            "board_cert": "",
            "county": "Travis",
            "practice_office_name": "SAMPLE EYE CARE #1",
            "address1": "100 MAIN ST",
            "address2": "",
            "city": "AUSTIN",
            "state": "TX",
            "zip": "78701-1234",
            "phone": "(512)555-0100",
            "designation": "Value Added",
            "service": "Exam and Materials",
            "accepting_new_patients": "Yes",
            "accessibility": "Yes",
            "hours": "",
            "provider_language": "Spanish",
            "location_language": "",
        },
        "b" * 64,
    ),
    ("1002", "501", None, "c" * 64),
    (
        "1001",
        "502",
        {
            "provider_name": "Dr. JORDAN LEE",
            "specialty": "Ophthalmologist",
            "gender": "Male",
            "license": "TX2002",
            "npid": "",
            "board_cert": "ABO",
            "county": "Travis",
            "practice_office_name": "SAMPLE EYE CARE #1",
            "address1": "100 MAIN ST",
            "address2": "",
            "city": "AUSTIN",
            "state": "TX",
            "zip": "78701-1234",
            "phone": "(512)555-0100",
            "designation": "None",
            "service": "Exam and Materials",
            "accepting_new_patients": "No",
            "accessibility": "No",
            "hours": "",
            "provider_language": "",
            "location_language": "",
        },
        "d" * 64,
    ),
)


def _assert_emitted_practitioners_and_roles(emitted_resources):
    orgs_by_id = {
        entry_by_field["id"]: entry_by_field
        for entry_by_field in emitted_resources
        if entry_by_field["resourceType"] == "Organization"
    }
    assert PAYER_ORG_ID in orgs_by_id
    assert orgs_by_id[PAYER_ORG_ID]["type"][0]["coding"][0] == {"system": _ORG_TYPE_CS, "code": "payer"}
    network_org = orgs_by_id[NETWORK_ORG_ID]
    assert network_org["type"][0]["coding"][0] == {"system": _ORG_TYPE_CS, "code": "ntwk"}
    assert network_org["partOf"] == {"reference": "Organization/" + PAYER_ORG_ID}
    office_orgs = [
        org_by_field for org_id, org_by_field in orgs_by_id.items() if org_id not in {PAYER_ORG_ID, NETWORK_ORG_ID}
    ]
    assert len(office_orgs) == 3
    assert all(org["type"][0]["coding"][0] == {"system": _ORG_TYPE_CS, "code": "prvgrp"} for org in office_orgs)
    practitioners_by_id = {
        entry_by_field["id"]: entry_by_field
        for entry_by_field in emitted_resources
        if entry_by_field["resourceType"] == "Practitioner"
    }
    assert practitioners_by_id["unum-vision-npi-1234567893"]["gender"] == "female"
    assert practitioners_by_id["unum-vision-npi-1234567893"]["communication"] == [{"text": "Spanish"}]
    assert "unum-vision-provider-502" in practitioners_by_id
    roles = [
        entry_by_field for entry_by_field in emitted_resources if entry_by_field["resourceType"] == "PractitionerRole"
    ]
    assert all(
        coding["system"] == "http://nucc.org/provider-taxonomy"
        for role_by_field in roles
        for concept in role_by_field.get("specialty", ())
        for coding in concept["coding"]
    )
    affiliations = [
        entry_by_field
        for entry_by_field in emitted_resources
        if entry_by_field["resourceType"] == "OrganizationAffiliation"
    ]
    assert all("specialty" not in aff for aff in affiliations)
    assert any(
        ext["url"] == "urn:unum-vision:designation" and ext["valueString"] == "Costco"
        for aff in affiliations
        for ext in aff.get("extension", ())
    )
    shared_npi_roles = [
        role_by_field
        for role_by_field in roles
        if role_by_field["practitioner"]["reference"] == "Practitioner/unum-vision-npi-1234567893"
    ]
    assert len(shared_npi_roles) == 2


def test_parse_clinician_name_strips_titles_and_extracts_credentials():
    """Normalize display names with prefixes, credential commas, family-first commas, and suffixes."""
    human_name, creds = parse_clinician_name("Dr. ALEX M. RIVERA JR.", "ALEX RIVERA OD")
    assert human_name["family"] == "RIVERA"
    assert human_name["given"] == ["ALEX", "M"]
    assert human_name["suffix"] == ["JR"]
    assert creds == ()

    human_name_two, creds_two = parse_clinician_name("", "JORDAN TAYLOR OD")
    assert human_name_two["family"] == "TAYLOR"
    assert human_name_two["given"] == ["JORDAN"]
    assert creds_two == ("OD",)

    human_name_three, creds_three = parse_clinician_name("ALEX RIVERA, OD", "")
    assert human_name_three["family"] == "RIVERA"
    assert human_name_three["given"] == ["ALEX"]
    assert creds_three == ("OD",)

    human_name_four, creds_four = parse_clinician_name("RIVERA, ALEX OD", "")
    assert human_name_four["family"] == "RIVERA"
    assert human_name_four["given"] == ["ALEX"]
    assert creds_four == ("OD",)

    human_name_five, creds_five = parse_clinician_name("Dr. RIVERA, ALEX", "")
    assert human_name_five["family"] == "RIVERA"
    assert human_name_five["given"] == ["ALEX"]
    assert creds_five == ()

    human_name_six, creds_six = parse_clinician_name("RIVERA OD, ALEX", "")
    assert human_name_six["family"] == "RIVERA"
    assert human_name_six["given"] == ["ALEX"]
    assert creds_six == ("OD",)


def test_conflicting_npis_and_empty_roster_state_fallback():
    """Keep conflicting provider NPIs on one provider-scoped Practitioner and fall back to detail state."""
    connection = sqlite3.connect(":memory:")
    capture = UnumVisionCapture(connection, "scope-v2", 1000, is_fresh=True)
    conflict_entries = (
        {**_SAMPLE_MERGED_ENTRIES[0], "state": "", "providers": (("901", "ALEX RIVERA OD"),)},
        {**_SAMPLE_MERGED_ENTRIES[2], "providers": (("901", "ALEX RIVERA OD"),)},
    )
    capture.record_member_window(
        MemberWindowRecord(
            window_key="win-conflict",
            zip_code="tx-1",
            latitude=30.25,
            longitude=-97.75,
            entries=conflict_entries,
            certified_radius_m=150000.0,
            is_uncapped=True,
            raw_bytes=b"[]",
            sha256="e" * 64,
        )
    )
    capture.record_provider_details_batch(
        (
            ("1001", "901", {**_SAMPLE_DETAIL_BATCH[0][2], "npid": "1234567893", "state": "TX"}, "f" * 64),
            ("1002", "901", {**_SAMPLE_DETAIL_BATCH[0][2], "npid": "1111111112", "state": "TX"}, "0" * 64),
        )
    )
    telemetry_by_field = normalize_and_stage(capture)
    assert telemetry_by_field["clinician_npi_fill"]["conflicting_provider_ids"] == 1
    practitioners = [
        resource_by_field
        for resource_by_field in capture.iter_resources()
        if resource_by_field["resourceType"] == "Practitioner"
    ]
    assert len(practitioners) == 1
    assert practitioners[0]["id"] == "unum-vision-provider-901"
    assert all(ident["system"] != "http://hl7.org/fhir/sid/us-npi" for ident in practitioners[0]["identifier"])
    license_systems = [
        ident["system"] for qual in practitioners[0].get("qualification", ()) for ident in qual.get("identifier", ())
    ]
    assert "urn:unum-vision:state-license:TX" in license_systems
    connection.close()


def test_store_schema_initialization_rolls_back_atomically(monkeypatch):
    """Leave no partial schema or missing scope if schema initialization fails mid-transaction."""
    connection = sqlite3.connect(":memory:")

    def _boom():
        raise RuntimeError("simulated_init_interrupt")

    monkeypatch.setattr("process.importers.provider_directory.unum_vision.store._utc_now", _boom)
    with pytest.raises(RuntimeError, match="simulated_init_interrupt"):
        UnumVisionCapture(connection, "scope-v1", 1000, is_fresh=True)
    assert not is_initialized_capture(connection)
    monkeypatch.undo()
    capture = UnumVisionCapture(connection, "scope-v1", 1000, is_fresh=True)
    assert is_initialized_capture(connection)
    assert capture.get_meta("scope") == "scope-v1"
    connection.close()


def test_store_merges_split_office_rows_and_normalizes_m5_resources():
    """Merge multi-row office listings, share multi-office Practitioners by NPI, and emit retail affiliations."""
    connection = sqlite3.connect(":memory:")
    assert not is_initialized_capture(connection)
    capture = UnumVisionCapture(connection, "scope-v1", 1000, is_fresh=True)
    assert is_initialized_capture(connection)

    capture.record_member_window(
        MemberWindowRecord(
            window_key="win-1",
            zip_code="78701",
            latitude=30.2672,
            longitude=-97.7431,
            entries=_SAMPLE_MERGED_ENTRIES,
            certified_radius_m=150000.0,
            is_uncapped=True,
            raw_bytes=b"[]",
            sha256="a" * 64,
        )
    )
    assert capture.known_office_ids() == {"1001", "1002", "1003"}
    assert capture.known_provider_pairs() == {("1001", "501"), ("1001", "502"), ("1002", "501")}

    capture.record_provider_details_batch(_SAMPLE_DETAIL_BATCH)
    telemetry_by_field = normalize_and_stage(capture)
    counts_by_family = telemetry_by_field["resource_counts"]
    assert set(counts_by_family) == set(RESOURCE_TYPES)
    assert counts_by_family == {
        "Location": 3,
        "Organization": 5,
        "OrganizationAffiliation": 3,
        "Practitioner": 2,
        "PractitionerRole": 3,
    }
    assert telemetry_by_field["retail_only_offices"] == 1
    assert telemetry_by_field["clinician_npi_fill"] == {
        "pairs_with_valid_npi": 2,
        "pairs_without_npi": 1,
        "conflicting_provider_ids": 0,
    }

    emitted_resources = list(capture.iter_resources())
    assert len(emitted_resources) == sum(counts_by_family.values())
    _assert_emitted_practitioners_and_roles(emitted_resources)
    connection.close()

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for TruAssure Dental SQLite merging and Plan-Net M5 normalization."""

import sqlite3

import pytest

from process.provider_directory_fhir import parse_fhir_resource
from process.truassure_dental_directory_contract import (
    RESOURCE_TYPES,
    SOURCE_ID,
    TruAssureSearchResponse,
    provider_row_key,
)
from process.truassure_dental_directory_normalization import PAYER_ORG_ID, normalize_and_stage
from process.truassure_dental_directory_store import (
    SearchWindowRecord,
    TruAssureDentalCapture,
    build_npi_candidate_entries,
    is_initialized_capture,
)


def _make_entry(**overrides):
    entry_by_field = {
        "facility_id": "FAC-1001",
        "first_name": "ALICE",
        "middle_initial": "M",
        "last_name": "SAMPLE",
        "suffix": "",
        "gender_code": "F",
        "business_name": "OAK STREET DENTAL",
        "address_one": "100 OAK ST",
        "address_two": "STE 200",
        "city": "CHICAGO",
        "state_code": "IL",
        "zip_code": "606011234",
        "phone": "3125550100",
        "office_email": "office@example.com",
        "provider_email": "alice@example.com",
        "url": "https://example.com/dental",
        "latitude": 41.8853,
        "longitude": -87.6217,
        "distance": 1.0,
        "handicapped_accessible": "Y",
        "public_trans_avail": "Y",
        "specialties": ("General Dentistry",),
        "office_languages": ("English",),
        "provider_languages": ("English", "Spanish"),
        "office_times": ("Mon 8-5",),
        "education": ("DDS - Midwest Dental School",),
        "products": (("DenteMax", True),),
    }
    entry_by_field.update(overrides)
    entry_by_field["row_key"] = provider_row_key(entry_by_field)
    return entry_by_field


def test_store_schema_initialization_rolls_back_atomically(monkeypatch):
    """Ensure interrupted SQLite schema creation leaves no partial schema behind."""
    connection = sqlite3.connect(":memory:")

    def _boom():
        raise RuntimeError("simulated_init_interrupt")

    monkeypatch.setattr("process.truassure_dental_directory_store._utc_now", _boom)
    with pytest.raises(RuntimeError, match="simulated_init_interrupt"):
        TruAssureDentalCapture(connection, "scope-v1", 1000, is_fresh=True)
    assert not is_initialized_capture(connection)
    monkeypatch.undo()

    capture = TruAssureDentalCapture(connection, "scope-v1", 1000, is_fresh=True)
    assert is_initialized_capture(connection)
    assert capture.get_meta("scope") == "scope-v1"
    connection.close()


def _assert_emitted_truassure_resources(emitted_resources, expected_total):
    assert len(emitted_resources) == expected_total
    order_keys = [
        (resource_by_field["resourceType"], resource_by_field["id"]) for resource_by_field in emitted_resources
    ]
    assert order_keys == sorted(order_keys)

    for resource_by_field in emitted_resources:
        parsed_pair = parse_fhir_resource(SOURCE_ID, resource_by_field)
        assert parsed_pair is not None
        _model_cls, parsed_by_field = parsed_pair
        assert parsed_by_field["resource_id"] == resource_by_field["id"]

    orgs_by_id = {
        resource_by_field["id"]: resource_by_field
        for resource_by_field in emitted_resources
        if resource_by_field["resourceType"] == "Organization"
    }
    assert {
        PAYER_ORG_ID,
        "truassure-dental-network-dentemax-plus",
        "truassure-dental-network-dentemax",
        "truassure-dental-network-geha-connection-dental",
        "truassure-dental-network-united-concordia",
    } <= set(orgs_by_id)

    alice_roles = [
        resource_by_field
        for resource_by_field in emitted_resources
        if resource_by_field["resourceType"] == "PractitionerRole"
        and resource_by_field["practitioner"]["reference"] == "Practitioner/truassure-dental-npi-1234567893"
    ]
    assert len(alice_roles) == 1
    network_refs = {
        ext["valueReference"]["reference"]
        for ext in alice_roles[0]["extension"]
        if ext["url"].endswith("/network-reference")
    }
    assert network_refs == {
        "Organization/truassure-dental-network-dentemax-plus",
        "Organization/truassure-dental-network-dentemax",
        "Organization/truassure-dental-network-geha-connection-dental",
    }
    new_patient_codes_by_net = {
        next(sub["valueReference"]["reference"] for sub in ext["extension"] if sub["url"] == "fromNetwork"): next(
            sub["valueCodeableConcept"]["coding"][0]["code"]
            for sub in ext["extension"]
            if sub["url"] == "acceptingPatients"
        )
        for ext in alice_roles[0]["extension"]
        if ext["url"].endswith("/newpatients")
    }
    assert new_patient_codes_by_net == {
        "Organization/truassure-dental-network-dentemax-plus": "newpt",
        "Organization/truassure-dental-network-dentemax": "newpt",
        "Organization/truassure-dental-network-geha-connection-dental": "nopt",
    }


def _populate_overlapping_windows(capture):
    alice_win1 = _make_entry(products=(("DenteMax", True),), specialties=("General Dentistry",))
    alice_win2 = _make_entry(
        products=(("GEHA Connection Dental Network", False),),
        specialties=("Endodontics",),
    )
    bob_entry = _make_entry(
        facility_id="FAC-2002",
        first_name="BENJAMIN",
        middle_initial="",
        last_name="EXAMPLE",
        gender_code="M",
        business_name="PINE DENTAL GROUP",
        address_one="200 PINE AVE",
        address_two="",
        products=(("United Concordia", False),),
    )
    capture.record_search_window(
        SearchWindowRecord(
            "60601:10:5000",
            "60601",
            10,
            5000,
            TruAssureSearchResponse((alice_win1, bob_entry), 41.885, -87.622, 2.0, False, False),
            b"{}",
            "a" * 64,
        )
    )
    capture.record_search_window(
        SearchWindowRecord(
            "60602:10:5000",
            "60602",
            10,
            5000,
            TruAssureSearchResponse((alice_win2,), 41.883, -87.632, 1.0, False, False),
            b"{}",
            "b" * 64,
        )
    )
    return alice_win1["row_key"], bob_entry["row_key"]


def test_store_merges_overlapping_windows_and_emits_distinct_networks():
    """Merge overlapping disk rows, preserve composite+sub-networks and acceptsNewPatient, and pass FHIR parser."""
    connection = sqlite3.connect(":memory:")
    capture = TruAssureDentalCapture(connection, "scope-v1", 1000, is_fresh=True)
    alice_key, bob_key = _populate_overlapping_windows(capture)
    assert capture.provider_row_count() == 2

    candidate_entries, row_key_by_ain = build_npi_candidate_entries(list(capture.iter_provider_rows()))
    assert len(candidate_entries) == 2 and len(row_key_by_ain) == 2
    assert {entry["gender"] for entry in candidate_entries} == {"F", "M"}

    capture.store_npi_resolutions([(alice_key, "1234567893", "nppes_exact"), (bob_key, None, "unmatched")])
    telemetry_by_field = normalize_and_stage(capture)
    counts_by_family = telemetry_by_field["resource_counts"]
    assert set(counts_by_family) == set(RESOURCE_TYPES)
    assert counts_by_family == {
        "Location": 2,
        "Organization": 7,
        "OrganizationAffiliation": 2,
        "Practitioner": 2,
        "PractitionerRole": 2,
    }
    assert telemetry_by_field["practitioners_with_npi"] == 1
    assert telemetry_by_field["practitioners_without_npi"] == 1
    _assert_emitted_truassure_resources(list(capture.iter_resources()), sum(counts_by_family.values()))
    connection.close()

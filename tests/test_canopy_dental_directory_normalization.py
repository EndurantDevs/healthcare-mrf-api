# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Canopy Insurance Dental SQLite staging and Plan-Net M5 normalization."""

import sqlite3

import pytest

from process.canopy_dental_directory_contract import RESOURCE_TYPES, SOURCE_ID, CanopySearchPage
from process.canopy_dental_directory_normalization import (
    PAYER_ORG_ID,
    normalize_and_stage,
    parse_provider_name,
)
from process.canopy_dental_directory_store import (
    CanopyDentalCapture,
    build_npi_candidate_entries,
    is_initialized_capture,
)
from process.provider_directory_fhir import parse_fhir_resource


def _make_entry(**overrides):
    entry_by_field = {
        "provider_address_id": "11111111-1111-1111-1111-111111111111",
        "provider_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "location_id": 101,
        "provider_type": 1,
        "raw_npi_code": "DMLN00010001",
        "publisher_npi": "",
        "provider_name": "SAMPLE, ALICE M DDS",
        "specialty": "General Dentistry",
        "practice_name": "OAK STREET DENTAL",
        "address_line1": "100 OAK ST",
        "address_line2": "STE 200",
        "city": "AUSTIN",
        "county": "TRAVIS",
        "state": "TX",
        "zip_code": "787011234",
        "phone": "5125550100",
        "fax": "5125550101",
        "latitude": 30.2672,
        "longitude": -97.7431,
        "network": "DenteMax Plus",
    }
    entry_by_field.update(overrides)
    return entry_by_field


def test_parse_provider_name_variants():
    """Extract family, given names, suffixes, and credentials cleanly."""
    assert parse_provider_name("SAMPLE, ALICE M DDS") == ("SAMPLE", ["ALICE", "M"], [], ["DDS"])
    assert parse_provider_name("EXAMPLE JR, BENJAMIN DMD MS") == ("EXAMPLE", ["BENJAMIN"], ["JR"], ["DMD", "MS"])
    assert parse_provider_name("TESTER, DR. CARA III") == ("TESTER", ["CARA"], ["III"], [])
    assert parse_provider_name("DANA MILLER DDS") == ("MILLER", ["DANA"], [], ["DDS"])
    assert parse_provider_name("") == ("", [], [], [])


def test_store_schema_initialization_rolls_back_atomically(monkeypatch):
    """Ensure interrupted SQLite schema creation leaves no partial schema behind."""
    connection = sqlite3.connect(":memory:")

    def _boom():
        raise RuntimeError("simulated_init_interrupt")

    monkeypatch.setattr("process.canopy_dental_directory_store._utc_now", _boom)
    with pytest.raises(RuntimeError, match="simulated_init_interrupt"):
        CanopyDentalCapture(connection, "scope-v1", 1000, is_fresh=True)
    assert not is_initialized_capture(connection)
    monkeypatch.undo()

    capture = CanopyDentalCapture(connection, "scope-v1", 1000, is_fresh=True)
    assert is_initialized_capture(connection)
    assert capture.get_meta("scope") == "scope-v1"
    connection.close()


def _sample_normalization_entries():
    return (
        _make_entry(provider_address_id="11111111-1111-1111-1111-111111111111", raw_npi_code="DMLN00010001"),
        _make_entry(
            provider_address_id="22222222-2222-2222-2222-222222222222",
            raw_npi_code="DMLN00010002",
            specialty="Endodontics",
        ),
        _make_entry(
            provider_address_id="33333333-3333-3333-3333-333333333333",
            provider_id="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            location_id=202,
            raw_npi_code="DN1234567893",
            publisher_npi="1234567893",
            practice_name="BIRMINGHAM SMILE CLINIC",
            address_line1="200 PINE AVE",
            address_line2="",
            city="BIRMINGHAM",
            county="JEFFERSON",
            state="AL",
            zip_code="35203",
            phone="2055550199",
            fax="",
            latitude=33.5207,
            longitude=-86.8025,
            network="Dentanet",
        ),
        _make_entry(
            provider_address_id="44444444-4444-4444-4444-444444444444",
            provider_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
            raw_npi_code="DMLN00099999",
            provider_name="UNMATCHED, DANA DMD",
            specialty="",
        ),
    )


def _assert_emitted_m5_resources(emitted_resources, expected_total):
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
    assert {PAYER_ORG_ID, "canopy-dental-network-dentemax-plus", "canopy-dental-network-dentanet"} <= set(orgs_by_id)

    practitioners_by_id = {
        resource_by_field["id"]: resource_by_field
        for resource_by_field in emitted_resources
        if resource_by_field["resourceType"] == "Practitioner"
    }
    alice_codes = {
        ident["value"]
        for ident in practitioners_by_id["canopy-dental-npi-1234567893"]["identifier"]
        if ident["system"] == "urn:canopy-dental:provider-code"
    }
    assert alice_codes == {"DMLN00010001", "DMLN00010002", "DN1234567893"}

    alice_tx_roles = [
        resource_by_field
        for resource_by_field in emitted_resources
        if resource_by_field["resourceType"] == "PractitionerRole"
        and resource_by_field["practitioner"]["reference"] == "Practitioner/canopy-dental-npi-1234567893"
        and any(
            ext["valueReference"]["reference"] == "Organization/canopy-dental-network-dentemax-plus"
            for ext in resource_by_field["extension"]
        )
    ]
    assert len(alice_tx_roles) == 1
    nucc_codes = {
        coding["code"]
        for spec in alice_tx_roles[0]["specialty"]
        for coding in spec["coding"]
        if coding["system"] == "http://nucc.org/provider-taxonomy"
    }
    assert nucc_codes == {"1223G0001X", "1223E0200X"}


def test_normalization_collapses_dmln_duplicates_preserves_networks_and_passes_fhir_parser():
    """Emit valid Plan-Net M5 resources across DenteMax Plus and Dentanet with NPI collapse and fallback."""
    connection = sqlite3.connect(":memory:")
    capture = CanopyDentalCapture(connection, "scope-v1", 1000, is_fresh=True)
    page = CanopySearchPage(
        page_number=1, records_per_page=5000, total_pages=1, total_records=4, entries=_sample_normalization_entries()
    )
    capture.record_global_page(page, b"{}", "a" * 64)

    candidate_entries, address_id_by_ain = build_npi_candidate_entries(list(capture.iter_provider_rows()))
    assert len(candidate_entries) == 4 and len(address_id_by_ain) == 4
    assert candidate_entries[0]["name"] == "ALICE M DDS SAMPLE" and candidate_entries[2]["npi"] == "1234567893"

    capture.store_npi_resolutions(
        [
            ("11111111-1111-1111-1111-111111111111", "1234567893", "nppes_exact"),
            ("22222222-2222-2222-2222-222222222222", "1234567893", "nppes_exact"),
            ("33333333-3333-3333-3333-333333333333", "1234567893", "source_npi"),
            ("44444444-4444-4444-4444-444444444444", None, "unmatched"),
        ]
    )
    assert capture.has_npi_resolutions()

    telemetry_by_field = normalize_and_stage(capture)
    counts_by_family = telemetry_by_field["resource_counts"]
    assert set(counts_by_family) == set(RESOURCE_TYPES)
    assert counts_by_family == {
        "Location": 2,
        "Organization": 5,
        "OrganizationAffiliation": 2,
        "Practitioner": 2,
        "PractitionerRole": 3,
    }
    assert telemetry_by_field["networks_observed"] == [
        "canopy-dental-network-dentanet",
        "canopy-dental-network-dentemax-plus",
    ]
    assert telemetry_by_field["practitioners_with_npi"] == 1
    assert telemetry_by_field["practitioners_without_npi"] == 1
    assert telemetry_by_field["duplicate_rows_collapsed"] == 1

    _assert_emitted_m5_resources(list(capture.iter_resources()), sum(counts_by_family.values()))
    connection.close()

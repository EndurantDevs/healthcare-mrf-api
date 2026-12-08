# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic unit tests for VBA Vision Plan-Net M5 normalization and FHIR resource parsing."""

import sqlite3
from importlib import import_module

from process.vba_vision_directory_contract import (
    NETWORK_ORG_ID,
    PAYER_ORG_ID,
    SOURCE_ID,
    TRANSPORT,
    VbaDirectoryEntry,
)
from process.vba_vision_directory_normalization import (
    build_npi_resolution_inputs,
    normalize_and_stage,
    parse_clinician_name,
)
from process.vba_vision_directory_store import VbaVisionCapture

directory = import_module("process.provider_directory_fhir")


def _make_entry(entry_key, office_key, display_name, degree, address_tuple, *, is_retail_marker=False):
    street, city, state, zip5, phone = address_tuple
    return VbaDirectoryEntry(
        entry_key=entry_key,
        office_key=office_key,
        is_clinician=bool(degree),
        is_retail_marker=is_retail_marker,
        raw_name=display_name + (" *" if is_retail_marker else ""),
        display_name=display_name,
        degree=degree,
        street=street,
        city=city,
        state=state,
        zip5=zip5,
        postal_code=zip5,
        phone=phone,
        distance_miles=1.0,
    )


def _sample_entries():
    addr_pa1 = ("100 Main St", "Pittsburgh", "PA", "15219", "412-555-0100")
    addr_pa2 = ("200 Elm Ave", "Pittsburgh", "PA", "15213", "412-555-0200")
    addr_pr = ("300 Mall Blvd", "San Juan", "PR", "00918", "787-555-0300")
    addr_pr2 = ("300 Mall Blvd", "San Juan", "PR", "00918", "787-555-0301")
    return (
        _make_entry("e-retail-1", "off-1", "Summit Optical", "", addr_pa1, is_retail_marker=True),
        _make_entry("e-doc-1a", "off-1", "Doe, Jane Marie", "OD", addr_pa1),
        _make_entry("e-doc-1b", "off-2", "Doe, Jane", "OD", addr_pa2, is_retail_marker=True),
        _make_entry("e-doc-2", "off-2", "Roe, Alex", "MD", addr_pa2),
        _make_entry("e-retail-3a", "off-3", "Mall Optical A", "", addr_pr, is_retail_marker=True),
        _make_entry("e-retail-3b", "off-3", "Mall Vision B", "", addr_pr2),
    )


def test_parse_clinician_name_extracts_family_given_and_suffix():
    """Split VBA Last, First Middle Suffix names cleanly."""
    assert parse_clinician_name("Bittner, Robert Jr.") == ("Bittner", ["Robert"], ("JR",))
    assert parse_clinician_name("Van Der Berg, Anna Marie") == ("Van Der Berg", ["Anna", "Marie"], ())
    assert parse_clinician_name("Smith III, Dr. Jordan OD") == ("Smith", ["Jordan"], ("III",))


def test_normalize_and_stage_m5_graph():
    """Normalize shared retail+clinician, retail-only, and clinician-only offices with NPI dedup."""
    conn = sqlite3.connect(":memory:")
    capture = VbaVisionCapture(conn, "plan-v1", 100, is_fresh=True)
    capture.record_window(
        "15219", 10, is_capped=False, entries=_sample_entries(), raw_bytes=b"<html/>", sha256="a" * 64
    )

    offices_by_id, clinician_entries = build_npi_resolution_inputs(list(capture.iter_provider_entries()))
    assert len(offices_by_id) == 3 and len(clinician_entries) == 3

    capture.store_npi_resolutions(
        [
            ("e-doc-1a", "1234567893", "tier_1a_address_key"),
            ("e-doc-1b", "1234567893", "tier_1a_address_key"),
            ("e-doc-2", None, "unmatched"),
        ]
    )
    telemetry = normalize_and_stage(capture)
    assert telemetry["networks_emitted"] == [NETWORK_ORG_ID]
    assert telemetry["total_offices"] == 3 and telemetry["unique_practitioners"] == 2
    assert telemetry["clinician_npi_fill"] == {"pairs_with_valid_npi": 2, "pairs_without_npi": 1}

    resources = list(capture.iter_resources())
    resources_by_type = {}
    for res_map in resources:
        resources_by_type.setdefault(res_map["resourceType"], []).append(res_map)

    assert len(resources_by_type["Location"]) == 3
    assert len(resources_by_type["Organization"]) == 6
    assert len(resources_by_type["OrganizationAffiliation"]) == 4
    assert len(resources_by_type["Practitioner"]) == 2
    assert len(resources_by_type["PractitionerRole"]) == 3

    orgs_by_id = {org["id"]: org for org in resources_by_type["Organization"]}
    assert PAYER_ORG_ID in orgs_by_id and "VBA Vision" in orgs_by_id[NETWORK_ORG_ID]["alias"]

    nucc_codes = {
        coding["code"]
        for role in resources_by_type["PractitionerRole"]
        for spec in role.get("specialty", ())
        for coding in spec.get("coding", ())
        if coding.get("system") == "http://nucc.org/provider-taxonomy"
    }
    assert nucc_codes == {"152W00000X", "207W00000X"}

    acq = directory.FHIRAcquisitionContext(fetch_mode=TRANSPORT)
    for res_map in resources:
        model, parsed_row = directory.parse_fhir_resource(
            SOURCE_ID,
            res_map,
            resource_url=f"urn:vba-vision:normalized:{res_map['resourceType']}:{res_map['id']}",
            acquisition=acq,
            run_id="run-1",
        )
        assert model is not None and parsed_row["resource_id"] == res_map["id"]
    conn.close()


def test_shared_retail_omits_role_org_and_unresolved_names_stay_distinct():
    """Avoid guessing clinician-to-retailer links and preserve middle names/suffixes when NPI is absent."""
    addr_shared = ("500 Plaza Dr", "Pittsburgh", "PA", "15222", "412-555-0500")
    entries = (
        _make_entry("r-1", "off-shared", "Alpha Optical", "", addr_shared, is_retail_marker=True),
        _make_entry("r-2", "off-shared", "Beta Eyecare", "", addr_shared, is_retail_marker=True),
        _make_entry("c-1", "off-shared", "Smith, John Alan", "OD", addr_shared),
        _make_entry("c-2", "off-shared", "Smith, John Brian", "OD", addr_shared),
        _make_entry("c-3", "off-shared", "Smith, John Jr.", "OD", addr_shared),
        _make_entry("c-4", "off-shared", "Smith, John Sr.", "OD", addr_shared),
    )
    conn = sqlite3.connect(":memory:")
    capture = VbaVisionCapture(conn, "plan-shared", 100, is_fresh=True)
    capture.record_window("15222", 10, is_capped=False, entries=entries, raw_bytes=b"<html/>", sha256="c" * 64)
    capture.store_npi_resolutions([(entry.entry_key, None, "unmatched") for entry in entries if entry.is_clinician])

    normalize_and_stage(capture)
    resources = list(capture.iter_resources())
    by_type = {}
    for res_map in resources:
        by_type.setdefault(res_map["resourceType"], []).append(res_map)

    assert len(by_type["Practitioner"]) == 4
    assert len(by_type["PractitionerRole"]) == 4
    assert all("organization" not in role for role in by_type["PractitionerRole"])
    assert all("managingOrganization" not in loc for loc in by_type["Location"])

    acq = directory.FHIRAcquisitionContext(fetch_mode=TRANSPORT)
    for res_map in resources:
        model, parsed_row = directory.parse_fhir_resource(
            SOURCE_ID,
            res_map,
            resource_url=f"urn:vba-vision:normalized:{res_map['resourceType']}:{res_map['id']}",
            acquisition=acq,
            run_id="run-shared",
        )
        assert model is not None and parsed_row["resource_id"] == res_map["id"]
    conn.close()

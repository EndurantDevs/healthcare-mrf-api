# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Cofinity Plan-Net M5 normalization across clinicians, facilities, and virtual offices."""

import sqlite3
from importlib import import_module

from process.cofinity_directory_contract import (
    LOCATION_TYPE_PHYSICAL,
    LOCATION_TYPE_VIRTUAL,
    NETWORK_ORG_ID,
    PAYER_ORG_ID,
    SOURCE_ID,
    TRANSPORT,
    CofinityLocationDetail,
    CofinityProviderDetail,
    CofinitySearchCard,
    CofinitySearchPage,
    CofinitySearchSlice,
    make_slice_key,
)
from process.cofinity_directory_normalization import normalize_and_stage, parse_clinician_name
from process.cofinity_directory_store import CofinityCapture

directory = import_module("process.provider_directory_fhir")


def test_parse_clinician_name_handles_double_space_and_suffixes():
    """Preserve Cofinity's 'LastName  FirstName [Middle]' layout without swapping given and family names."""
    assert parse_clinician_name("Doe  Jane Marie ") == ("Doe", ["Jane", "Marie"], [], [])
    assert parse_clinician_name("Smith Jr  John A MD") == ("Smith", ["John", "A"], ["JR"], ["MD"])
    assert parse_clinician_name("Smith  Jane, MD") == ("Smith", ["Jane"], [], ["MD"])
    assert parse_clinician_name("Van Der Berg, Elena K., DO") == ("Van Der Berg", ["Elena", "K."], [], ["DO"])


_MULTI_SUITE_CARDS = (
    CofinitySearchCard(
        "2001_10_400000001",
        "2001",
        "10",
        "400000001",
        "1",
        "Lee  Sam ",
        "Oak Group",
        "500 Oak Rd",
        "Ste 100",
        "TROY",
        "MI",
        "48084",
        "555-010-1100",
        ("Endocrinology, Diabetes and Metabolism",),
        (),
        False,
        False,
        "",
        "",
    ),
    CofinitySearchCard(
        "2001_11_400000002",
        "2001",
        "11",
        "400000002",
        "1",
        "Lee  Sam ",
        "Oak Group",
        "500 Oak Rd",
        "Ste 100",
        "TROY",
        "MI",
        "48084",
        "555-010-1100",
        ("Internal Medicine",),
        (),
        False,
        False,
        "",
        "",
    ),
    CofinitySearchCard(
        "2001_12_400000001",
        "2001",
        "12",
        "400000001",
        "1",
        "Lee  Sam ",
        "Oak Group",
        "500 Oak Rd",
        "Ste 200",
        "TROY",
        "MI",
        "48084",
        "555-010-2200",
        ("Internal Medicine",),
        (),
        False,
        False,
        "",
        "",
    ),
)

_MULTI_SUITE_DETAIL = CofinityProviderDetail(
    "2001",
    "Physician",
    "1234567893",
    "Male",
    True,
    "",
    "Oak Group",
    "No",
    ("Endocrinology, Diabetes and Metabolism",),
    (),
    (),
    (
        CofinityLocationDetail(
            "500 Oak Rd",
            "Ste 100",
            "TROY",
            "MI",
            "48084",
            "Oakland",
            "555-010-1100",
            "555-010-1111",
            "s100@example.org",
            "Yes",
            False,
        ),
        CofinityLocationDetail(
            "500 Oak Rd",
            "Ste 200",
            "TROY",
            "MI",
            "48084",
            "Oakland",
            "555-010-2200",
            "555-010-2222",
            "s200@example.org",
            "No",
            False,
        ),
    ),
)


def test_multi_suite_enrichment_and_multi_tin_roles():
    """Isolate suite-specific office contacts and keep distinct PractitionerRole links per TIN/organization."""
    capture = CofinityCapture(sqlite3.connect(":memory:"), "suite-plan", 1000, is_fresh=True)
    phys_slice = CofinitySearchSlice(make_slice_key("MI", "Oakland", LOCATION_TYPE_PHYSICAL), "MI", "Oakland", "0")
    capture.record_slice(phys_slice, 3, 1)
    capture.record_search_page(
        phys_slice, 0, CofinitySearchPage(3, 1, 20, 0, "LastName", _MULTI_SUITE_CARDS), b"<html/>", "s1"
    )
    capture.record_provider_detail("2001_10_400000001", _MULTI_SUITE_DETAIL, b"<div/>", "sd1")
    normalize_and_stage(capture)
    staged_resources = list(capture.iter_resources())
    locations = [
        resource_by_field for resource_by_field in staged_resources if resource_by_field["resourceType"] == "Location"
    ]
    roles = [
        resource_by_field
        for resource_by_field in staged_resources
        if resource_by_field["resourceType"] == "PractitionerRole"
    ]
    assert len(locations) == 2
    by_suite = {loc["address"]["line"][1]: loc for loc in locations}
    assert {"system": "fax", "value": "(555) 010-1111"} in by_suite["Ste 100"]["telecom"]
    assert {"system": "fax", "value": "(555) 010-2222"} in by_suite["Ste 200"]["telecom"]
    assert "extension" in by_suite["Ste 100"] and "extension" not in by_suite["Ste 200"]
    assert len(roles) == 3
    nucc_codes = {
        coding["code"]
        for role in roles
        for spec in role.get("specialty", ())
        for coding in spec.get("coding", ())
        if coding.get("system") == "http://nucc.org/provider-taxonomy"
    }
    assert "207RE0101X" in nucc_codes


_SAMPLE_PHYS_CARDS = (
    CofinitySearchCard(
        composite_key="1000001_2000001_300000001",
        provider_id="1000001",
        location_id="2000001",
        tin="300000001",
        provider_type_id="1",
        raw_name="Doe  Jane Marie ",
        practice_name="Oak Clinic",
        address_line1="100 Main St",
        address_line2="Ste 200",
        city="SPRINGFIELD",
        address_state="MI",
        zip_code="48101-1000",
        phone="555-010-1000",
        specialties=("Internal Medicine",),
        focus_types=(),
        is_pcp=True,
        is_virtual=False,
        virtual_check="",
        virtual_care_type="",
    ),
    CofinitySearchCard(
        composite_key="1000003_2000003_300000003",
        provider_id="1000003",
        location_id="2000003",
        tin="300000003",
        provider_type_id="2",
        raw_name="Pinewood General Hospital",
        practice_name="",
        address_line1="200 Pine Ave",
        address_line2="",
        city="LANSING",
        address_state="MI",
        zip_code="48901",
        phone="555-010-3000",
        specialties=("General Acute Care Hospital",),
        focus_types=(),
        is_pcp=False,
        is_virtual=False,
        virtual_check="",
        virtual_care_type="",
    ),
)

_SAMPLE_VIRT_CARDS = (
    CofinitySearchCard(
        composite_key="1000002_2000002_300000002",
        provider_id="1000002",
        location_id="2000002",
        tin="300000002",
        provider_type_id="1",
        raw_name="Roe  Alex ",
        practice_name="Telehealth Group",
        address_line1="",
        address_line2="",
        city="",
        address_state="MI",
        zip_code="",
        phone="555-010-2000",
        specialties=("Clinical Social Work",),
        focus_types=("Telemedicine",),
        is_pcp=False,
        is_virtual=True,
        virtual_check="virtual",
        virtual_care_type="Behavioral Health Services Telehealth",
    ),
)

_SAMPLE_DETAILS = (
    (
        "1000001_2000001_300000001",
        CofinityProviderDetail(
            provider_id="1000001",
            provider_type="Physician",
            npi="1234567893",
            gender="Female",
            accepting_new_patients=True,
            medical_license="LIC-998811",
            practice_name="Oak Clinic",
            ecp_flag="No",
            specialties=("Internal Medicine",),
            board_certifications=("American Board of Internal Medicine",),
            hospital_affiliations=(),
            locations=(
                CofinityLocationDetail(
                    address_line1="100 Main St",
                    address_line2="Ste 200",
                    city="SPRINGFIELD",
                    state="MI",
                    zip_code="48101-1000",
                    county="Washtenaw",
                    phone="555-010-1000",
                    fax="555-010-1001",
                    email="office@example.org",
                    ada_accessible="Yes",
                    is_virtual=False,
                ),
            ),
        ),
        "sha-d1",
    ),
    (
        "1000002_2000002_300000002",
        CofinityProviderDetail(
            provider_id="1000002",
            provider_type="Physician",
            npi="1245319599",
            gender="Male",
            accepting_new_patients=False,
            medical_license="",
            practice_name="Telehealth Group",
            ecp_flag="No",
            specialties=("Clinical Social Work",),
            board_certifications=(),
            hospital_affiliations=(),
            locations=(
                CofinityLocationDetail(
                    address_line1="",
                    address_line2="",
                    city="",
                    state="",
                    zip_code="",
                    county="",
                    phone="555-010-2000",
                    fax="",
                    email="",
                    ada_accessible="",
                    is_virtual=True,
                ),
            ),
        ),
        "sha-d2",
    ),
    (
        "1000003_2000003_300000003",
        CofinityProviderDetail(
            provider_id="1000003",
            provider_type="Hospital",
            npi="1003000126",
            gender="",
            accepting_new_patients=None,
            medical_license="",
            practice_name="Pinewood General Hospital",
            ecp_flag="No",
            specialties=("General Acute Care Hospital",),
            board_certifications=(),
            hospital_affiliations=(),
            locations=(),
        ),
        "sha-d3",
    ),
)


def _seed_sample_capture():
    """Populate an in-memory Cofinity capture with physical, virtual, and facility fixtures."""
    capture = CofinityCapture(sqlite3.connect(":memory:"), "test-plan", 1000, is_fresh=True)
    phys_slice = CofinitySearchSlice(
        slice_key=make_slice_key("MI", "Washtenaw", LOCATION_TYPE_PHYSICAL),
        state_code="MI",
        county_name="Washtenaw",
        location_type=LOCATION_TYPE_PHYSICAL,
    )
    virt_slice = CofinitySearchSlice(
        slice_key=make_slice_key("MI", "", LOCATION_TYPE_VIRTUAL),
        state_code="MI",
        county_name="",
        location_type=LOCATION_TYPE_VIRTUAL,
    )
    capture.record_slice(phys_slice, 2, 1)
    capture.record_slice(virt_slice, 1, 1)
    capture.record_search_page(
        phys_slice, 0, CofinitySearchPage(2, 1, 20, 0, "LastName", _SAMPLE_PHYS_CARDS), b"<html/>", "s1"
    )
    capture.record_search_page(
        virt_slice, 0, CofinitySearchPage(1, 1, 20, 0, "LastName", _SAMPLE_VIRT_CARDS), b"<html/>", "s2"
    )
    for composite_key, detail, sha_hex in _SAMPLE_DETAILS:
        capture.record_provider_detail(composite_key, detail, b"<div/>", sha_hex)
    return capture


def test_normalize_and_stage_produces_valid_plannet_m5_resources():
    """Project physical clinicians, virtual offices, and facilities into parseable Plan-Net M5 records."""
    capture = _seed_sample_capture()
    telemetry_by_key = normalize_and_stage(capture)
    assert telemetry_by_key["practitioners_with_npi"] == 2
    assert telemetry_by_key["facilities_with_npi"] == 1
    assert telemetry_by_key["individual_rows"] == 2
    assert telemetry_by_key["facility_rows"] == 1
    assert telemetry_by_key["virtual_rows"] == 1

    staged_resources = list(capture.iter_resources())
    by_type_map = {}
    acquisition = directory.FHIRAcquisitionContext(fetch_mode=TRANSPORT)
    for resource_by_field in staged_resources:
        family = resource_by_field["resourceType"]
        by_type_map.setdefault(family, []).append(resource_by_field)
        parsed = directory.parse_fhir_resource(
            SOURCE_ID,
            resource_by_field,
            resource_url=f"urn:cofinity:normalized:{family}:{resource_by_field['id']}",
            acquisition=acquisition,
            run_id="run-test",
        )
        assert parsed is not None

    org_ids = {org["id"] for org in by_type_map["Organization"]}
    assert PAYER_ORG_ID in org_ids
    assert NETWORK_ORG_ID in org_ids
    assert "cofinity-org-npi-1003000126" in org_ids
    assert len(by_type_map["Practitioner"]) == 2
    assert len(by_type_map["PractitionerRole"]) == 2
    assert len(by_type_map["Location"]) == 3
    assert len(by_type_map["OrganizationAffiliation"]) == 3

    practitioner_by_id = {prac["id"]: prac for prac in by_type_map["Practitioner"]}
    jane = practitioner_by_id["cofinity-npi-1234567893"]
    assert jane["name"][0]["family"] == "Doe"
    assert jane["name"][0]["given"] == ["Jane", "Marie"]
    assert jane["gender"] == "female"

    role_by_prac = {role["practitioner"]["reference"]: role for role in by_type_map["PractitionerRole"]}
    jane_role = role_by_prac["Practitioner/cofinity-npi-1234567893"]
    accepting_exts = [ext for ext in jane_role["extension"] if ext["url"].endswith("/newpatients")]
    assert accepting_exts[0]["extension"][0]["valueCodeableConcept"]["coding"][0]["code"] == "newpt"
    alex_role = role_by_prac["Practitioner/cofinity-npi-1245319599"]
    alex_accepting_exts = [ext for ext in alex_role["extension"] if ext["url"].endswith("/newpatients")]
    assert alex_accepting_exts[0]["extension"][0]["valueCodeableConcept"]["coding"][0]["code"] == "nopt"

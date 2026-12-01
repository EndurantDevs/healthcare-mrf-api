# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise Superior Vision Plan-Net M5 FHIR normalization and canonical resource ordering."""

from datetime import date
from importlib import import_module
from sqlite3 import connect

from process.superior_vision_directory_normalization import (
    iter_normalized_resources,
    network_organizations,
    normalize_and_stage,
)
from process.superior_vision_directory_store import (
    NETWORK_CODES,
    SuperiorVisionCapture,
    sanitize_medimart_entry,
)
from process.vsp_directory_contract import canonical_json

directory = import_module("process.provider_directory_fhir")


def _build_raw_entry(office_id, name, *, state="NY", zip_code="100014255", clinicians=()):
    return {
        "Office": {
            "OfficeId": office_id,
            "OfficeName": name,
            "Address1": "200 Oak Ave",
            "Address2": "Suite 4",
            "City": "NEW YORK",
            "State": state,
            "Zip": zip_code,
            "County": "NEW YORK",
            "ContactPhone": "2125550199",
            "ContactExt": "10",
            "LATITUDE": 40.75,
            "LONGITUDE": -73.99,
            "WheelchairAccess": "Y",
            "Services": [
                {"Code": "REX", "Name": "Routine Exam"},
                {"Code": "EYE", "Name": "Eyewear Dispensed"},
            ],
            "OfficeHours": [
                {"Day": "Mon", "StartTime": "09:00 AM", "EndTime": "06:00 PM"},
                {"Day": "Sat", "StartTime": "10:00 AM", "EndTime": "02:00 PM"},
            ],
        },
        "Providers": list(clinicians),
    }


def _clinician(provider_id, first, last, *, ptype="OD", spec="Optometrist", sex="F", lic="LIC99"):
    return {
        "ProviderId": provider_id,
        "ProviderFirstName": first,
        "ProviderLastName": last,
        "ProviderType": ptype,
        "ProviderSpecialtyPrimary": spec,
        "ProviderSpecialtyOther": "",
        "ProviderSex": sex,
        "PrimaryLicenseNumber": lic,
        "LanguagesSpoken": ["English", "Spanish"],
        "ShowInWebDirectory": "Y",
    }


def test_network_organizations_cover_all_four_employer_networks():
    orgs = network_organizations(NETWORK_CODES)
    assert [(org["id"], org["name"], org["identifier"][0]["value"]) for org in orgs] == [
        ("superior-vision-network-national", "Superior National", "S"),
        ("superior-vision-network-select", "Superior Select", "SVBV"),
        ("superior-vision-network-select-midwest", "Superior Select Midwest", "SVWI"),
        ("superior-vision-network-select-southwest", "Superior Select Southwest", "SVTX"),
    ]


def _assert_m5_resource_shapes(resources):
    by_type = {}
    for resource_entry in resources:
        by_type.setdefault(resource_entry["resourceType"], []).append(resource_entry)
    expected_families = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")
    assert [len(by_type[family]) for family in expected_families] == [2, 6, 2, 2, 2]

    loc_by_oid = {loc["identifier"][0]["value"]: loc for loc in by_type["Location"]}
    assert loc_by_oid["1001"]["address"]["postalCode"] == "10001-4255"
    assert loc_by_oid["1001"]["telecom"] == [{"system": "phone", "value": "(212) 555-0199 ext. 10"}]
    assert loc_by_oid["1001"]["position"] == {"latitude": 40.75, "longitude": -73.99}
    assert loc_by_oid["1001"]["hoursOfOperation"][0] == {
        "daysOfWeek": ["mon"],
        "openingTime": "09:00:00",
        "closingTime": "18:00:00",
    }
    assert loc_by_oid["1001"]["extension"][0]["valueCodeableConcept"]["coding"][0]["code"] == "handiaccess"
    assert loc_by_oid["2002"]["address"]["postalCode"] == "10002"

    prac_by_id = {prac["id"]: prac for prac in by_type["Practitioner"]}
    assert "superior-vision-npi-1234567893" in prac_by_id
    assert prac_by_id["superior-vision-provider-502"]["name"] == [
        {"family": "Grant", "given": ["Marcus"], "suffix": ["Jr"]}
    ]

    role_by_prac = {role["practitioner"]["reference"]: role for role in by_type["PractitionerRole"]}
    alice_role = role_by_prac["Practitioner/superior-vision-npi-1234567893"]
    marcus_role = role_by_prac["Practitioner/superior-vision-provider-502"]
    assert [ext["valueReference"]["reference"] for ext in alice_role["extension"]] == [
        "Organization/superior-vision-network-national",
        "Organization/superior-vision-network-select",
    ]
    assert [ext["valueReference"]["reference"] for ext in marcus_role["extension"]] == [
        "Organization/superior-vision-network-national"
    ]

    acquisition = directory.FHIRAcquisitionContext(
        fetch_mode="superior_vision_directory_json", semantic_projection_as_of=date(2026, 12, 1)
    )
    for resource_entry in resources:
        _model, parsed = directory.parse_fhir_resource(
            "superior-vision-directory",
            resource_entry,
            resource_url=f"urn:superior-vision:normalized:{resource_entry['resourceType']}:{resource_entry['id']}",
            acquisition=acquisition,
            run_id="run-test",
        )
        assert parsed["resource_id"] == resource_entry["id"]
        assert len(resource_entry["id"]) <= 64


def test_normalize_and_stage_emits_m5_resources():
    """Normalize clinicians and retail-only offices into sorted M5 Plan-Net FHIR resources."""
    plan_identity = canonical_json(
        {
            "version": 1,
            "networks": list(NETWORK_CODES),
            "jurisdictions": ["NY"],
            "off_plan_zip_sample_size": 0,
        }
    )
    scope = canonical_json(["superior-vision-directory-json-v1", plan_identity])
    conn = connect(":memory:")
    capture = SuperiorVisionCapture(conn, scope, budget=10, is_fresh=True)

    entry_clinic_s = sanitize_medimart_entry(
        _build_raw_entry(
            1001,
            "Metro Eye Associates",
            clinicians=[
                _clinician(501, "Alice", "Carter", ptype="OD", spec="Vision Therapy", sex="F"),
                _clinician(502, "Marcus", "Grant Jr.", ptype="MD", spec="Retina Specialist", sex="M", lic="MD88"),
            ],
        )
    )
    entry_clinic_svbv = sanitize_medimart_entry(
        _build_raw_entry(
            1001,
            "Metro Eye Associates",
            clinicians=[_clinician(501, "Alice", "Carter", ptype="OD", spec="Vision Therapy", sex="F")],
        )
    )
    entry_retail_s = sanitize_medimart_entry(
        _build_raw_entry(2002, "City Optical Shop", zip_code="10002", clinicians=[])
    )

    capture.record_network_entries("S", [entry_clinic_s, entry_retail_s])
    capture.record_network_entries("SVBV", [entry_clinic_svbv])
    capture.store_npi_resolutions(
        [
            ("1001", "501", "1234567893", "tier_1a_address_key"),
            ("1001", "502", None, "unmatched"),
        ]
    )

    telemetry = normalize_and_stage(capture, NETWORK_CODES)
    assert telemetry["total_offices"] == 2
    assert telemetry["retail_only_offices"] == 1
    assert telemetry["clinician_npi_fill"] == {"with_valid_npi": 1, "on_publisher_ids": 1}

    resources = list(capture.iter_resources())
    keys = [(resource_entry["resourceType"], resource_entry["id"]) for resource_entry in resources]
    assert keys == sorted(keys)
    _assert_m5_resource_shapes(resources)
    conn.close()


def test_iter_normalized_resources_filters_to_selected_networks():
    office, clinicians = sanitize_medimart_entry(
        _build_raw_entry(1001, "Vision Center", clinicians=[_clinician(501, "Alice", "Carter")])
    )
    resources = list(
        iter_normalized_resources(
            {"1001": office},
            {"1001": ("SVBV",)},
            [("1001", "501", "NY", clinicians[0])],
            {("1001", "501"): ("SVBV",)},
            {},
            ("S",),
        )
    )
    assert [(r["resourceType"], r["id"]) for r in resources] == [("Organization", "superior-vision-network-national")]

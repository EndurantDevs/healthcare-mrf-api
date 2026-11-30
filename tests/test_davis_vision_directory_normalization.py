# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Davis Vision normalization into Plan-Net M5 resources using synthetic fixtures."""

import sqlite3
from contextlib import closing

from process.davis_vision_directory_normalization import (
    _ACCESSIBILITY_CS,
    _emit_normalized_resources,
    _init_normalization_state,
    normalize_and_stage,
    parse_disclaimer_date,
)
from process.davis_vision_directory_store import DavisVisionCapture, sanitize_search_row
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json

SYNTH_CLINICIAN_NPI = "1000000004"
SYNTH_OFFICE_NPI = "1000000012"


def make_synthetic_row(**overrides):
    """Build one synthetic Davis Vision search row."""
    row_by_field = {
        "ProviderNumber": "50001",
        "ProviderAssociateNumber": "000",
        "FullName": "OAKRIDGE OPTICAL",
        "DisplayName": "OAKRIDGE OPTICAL",
        "ProviderDbaName": "OAKRIDGE OPTICAL",
        "Title": "",
        "GenderCode": None,
        "StateLicense": "",
        "StreetAddress": "100 MAIN ST",
        "ProviderPrimaryAddress1": "100 MAIN ST",
        "ProviderPrimaryAddress2": "STE 200",
        "ProviderPrimaryAddress3": "",
        "City": "CHEYENNE",
        "State": "WY",
        "ZipCode": "82001",
        "County": "LARAMIE",
        "ProviderPhone": "307-555-0100",
        "AltLanguages": "Spanish",
        "HandiCapAccess": "Y",
        "ServiceCode": "F",
        "ServiceDescription": "Full Service",
        "Group": "NET",
        "Panelcode": "041",
        "StatusCode": "A",
        "ProviderListIndicator": "Y",
        "AffiliationCode": "70",
    }
    row_by_field.update(overrides)
    return row_by_field


def make_synthetic_detail(**overrides):
    """Build one synthetic Davis Vision GetDoctorDetails response."""
    detail_by_field = {
        "ProviderNumber": "50001",
        "ProviderAssociateNumber": "000",
        "ProviderNpiNumber": SYNTH_OFFICE_NPI,
        "MedicaidId": "999888777",
        "MondayHours": "8AM - 530PM",
        "TuesdayHours": "8:30AM - 5:00PM",
        "WednesdayHours": "Closed",
        "ThursdayHours": "",
        "FridayHours": "9AM - 4PM",
        "SaturdayHours": "Closed",
        "SundayHours": "Closed",
        "Website": "https://oakridge.example.test",
        "FullWebsiteUrl": "https://oakridge.example.test",
        "Email": "frontdesk@oakridge.example.test",
        "AdaCompliant": "Yes",
        "HandicapBuildingAccess": "Yes",
        "HandicapParkingAccess": "Yes",
        "HandicapRestroomAccess": "No",
        "HandicapExamRoomAccess": "",
        "HandicapExamEquipmentAccess": "",
        "LanguagesSpoken": "English, French",
        "StateLicense": "",
        "StatusCode": "A",
    }
    detail_by_field.update(overrides)
    return detail_by_field


def _store_row_and_detail(capture, row_by_field, detail_by_field):
    cleaned = sanitize_search_row(row_by_field)
    capture.record_provider_rows([cleaned])
    dkey = canonical_json(
        {"ProviderNumber": cleaned["ProviderNumber"], "ProviderAssociateNumber": cleaned["ProviderAssociateNumber"]}
    )
    capture.reserve("detail", dkey)
    capture.store("detail", dkey, canonical_json(detail_by_field).encode())
    capture.mark_detail_projected(dkey)


def _seed_sample_office(capture):
    _store_row_and_detail(capture, make_synthetic_row(), make_synthetic_detail())
    _store_row_and_detail(
        capture,
        make_synthetic_row(
            ProviderAssociateNumber="001",
            FullName="SMITH, JANE",
            Title="OD",
            GenderCode="F",
            StateLicense="WY1234",
            StatusCode="B",
            ProviderListIndicator="R",
        ),
        make_synthetic_detail(
            ProviderAssociateNumber="001",
            ProviderNpiNumber=SYNTH_CLINICIAN_NPI,
            MedicaidId=None,
            StateLicense="WY1234",
        ),
    )
    _store_row_and_detail(
        capture,
        make_synthetic_row(
            ProviderAssociateNumber="002",
            FullName="ALEXANDER LEE",
            Title="MD",
            GenderCode="M",
            StateLicense="WY9999",
            Panelcode="999",
        ),
        make_synthetic_detail(
            ProviderAssociateNumber="002",
            ProviderNpiNumber="",
            MedicaidId=None,
            StateLicense="WY9999",
        ),
    )


def test_disclaimer_date_and_synthetic_npis():
    assert is_valid_npi(SYNTH_CLINICIAN_NPI) and is_valid_npi(SYNTH_OFFICE_NPI)
    msg = "Our provider listing is current as of Sunday, November 29, 2026.\u00a0 More text."
    assert parse_disclaimer_date(msg) == "2026-11-29"
    assert parse_disclaimer_date("invalid text") is None


def test_normalization_emits_networks_offices_practitioners_and_roles():
    """Verify NPI vs publisher fallback, office affiliation, hours, accessibility, and second panel code."""
    with closing(sqlite3.connect(":memory:")) as conn:
        capture = DavisVisionCapture(conn, '["davis-vision-directory-json-v1","{}"]', 100, is_fresh=True)
        _seed_sample_office(capture)
        telemetry_by_field = normalize_and_stage(capture)
        resources = list(capture.iter_resources())

    by_type = {}
    for resource_item in resources:
        by_type.setdefault(resource_item["resourceType"], []).append(resource_item)

    assert len(by_type["Location"]) == 1
    loc = by_type["Location"][0]
    assert loc["hoursOfOperation"][0] == {"daysOfWeek": ["mon"], "openingTime": "08:00:00", "closingTime": "17:30:00"}
    assert len(loc["extension"]) >= 3
    codings = [coding for ext in loc["extension"] for coding in ext["valueCodeableConcept"]["coding"]]
    assert {"system": _ACCESSIBILITY_CS, "code": "adacomp", "display": "ADA Compliant"} in codings

    orgs_by_id = {org["id"]: org for org in by_type["Organization"]}
    assert {"davis-network-net-041", "davis-network-net-999"} <= orgs_by_id.keys()
    office_orgs = [org for org in by_type["Organization"] if not org["id"].startswith("davis-network-")]
    assert len(office_orgs) == 1
    assert any(ident["value"] == SYNTH_OFFICE_NPI for ident in office_orgs[0]["identifier"])
    assert any(ident["value"] == "999888777" for ident in office_orgs[0]["identifier"])

    aff = by_type["OrganizationAffiliation"][0]
    assert {ref["reference"] for ref in aff["network"]} == {
        "Organization/davis-network-net-041",
        "Organization/davis-network-net-999",
    }

    pracs_by_id = {prac["id"]: prac for prac in by_type["Practitioner"]}
    assert f"davis-npi-{SYNTH_CLINICIAN_NPI}" in pracs_by_id
    no_npi_pracs = [prac for pid, prac in pracs_by_id.items() if not pid.startswith("davis-npi-")]
    assert len(no_npi_pracs) == 1
    assert no_npi_pracs[0]["identifier"][0] == {"system": "urn:davis-vision:provider", "value": "50001:002"}

    assert telemetry_by_field["clinician_npi_fill"] == {"with_valid_npi": 1, "on_publisher_ids": 1}
    assert telemetry_by_field["office_npi_fill"] == {"total_offices": 1, "with_valid_npi": 1}
    assert telemetry_by_field["status_codes"] == {"A": 2, "B": 1}
    assert telemetry_by_field["list_indicators"] == {"R": 1, "Y": 2}
    assert len(telemetry_by_field["networks_discovered"]) == 2
    ordered_keys = [(resource_item["resourceType"], resource_item["id"]) for resource_item in resources]
    assert ordered_keys == sorted(ordered_keys)


def test_normalization_edge_cases_suites_network_ids_names_and_accessibility():
    """Cover suite separation, FHIR-safe network IDs, missing first name recovery, and handiaccess coding."""
    with closing(sqlite3.connect(":memory:")) as conn:
        capture = DavisVisionCapture(conn, '["davis-vision-directory-json-v1","{}"]', 100, is_fresh=True)
        _store_row_and_detail(
            capture,
            make_synthetic_row(
                ProviderNumber="60001",
                ProviderAssociateNumber="001",
                ProviderPrimaryAddress2="STE 200",
                FullName="",
                DisplayName="",
                Group="NET_A",
                Panelcode="041",
            ),
            make_synthetic_detail(
                ProviderNumber="60001",
                ProviderAssociateNumber="001",
                ProviderNpiNumber=SYNTH_CLINICIAN_NPI,
                AdaCompliant="No",
                HandicapBuildingAccess="No",
            ),
        )
        _store_row_and_detail(
            capture,
            make_synthetic_row(
                ProviderNumber="60001",
                ProviderAssociateNumber="002",
                ProviderPrimaryAddress2="STE 300",
                FullName="DOE, JANE",
                Group="LONG_" + "X" * 60,
                Panelcode="041",
            ),
            make_synthetic_detail(
                ProviderNumber="60001",
                ProviderAssociateNumber="002",
                ProviderNpiNumber=SYNTH_CLINICIAN_NPI,
            ),
        )
        normalize_and_stage(capture)
        resources = list(capture.iter_resources())

    by_type = {}
    for resource_item in resources:
        by_type.setdefault(resource_item["resourceType"], []).append(resource_item)
    assert len(by_type["Location"]) == 2
    assert len({role["location"][0]["reference"] for role in by_type["PractitionerRole"]}) == 2
    assert by_type["Practitioner"][0]["name"][0]["family"] == "DOE"
    net_orgs = [
        org for org in by_type["Organization"] if org.get("type", [{}])[0].get("coding", [{}])[0].get("code") == "ntwk"
    ]
    assert all(len(org["id"]) <= 64 and "_" not in org["id"] for org in net_orgs)
    assert any(
        coding == {"system": _ACCESSIBILITY_CS, "code": "handiaccess", "display": "Handicap Accessible"}
        for ext in by_type["Location"][0]["extension"]
        for coding in ext["valueCodeableConcept"]["coding"]
    )
    assert list(_emit_normalized_resources(_init_normalization_state())) == []

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise Superior Vision SQLite capture retention, sanitization, and per-network isolation."""

from sqlite3 import connect

import pytest

from process.superior_vision_directory_store import (
    SuperiorVisionCapture,
    is_initialized_capture,
    sanitize_medimart_entry,
)
from process.vsp_directory_contract import canonical_json


def _sample_entry(
    *,
    office_id=1001,
    state="WY",
    clinicians=None,
    extra_services=(),
):
    office_by_field = {
        "OfficeId": office_id,
        "OfficeName": "Sample Vision Clinic",
        "PracticeName": None,
        "Address1": "100 Main St",
        "Address2": None,
        "City": "CHEYENNE",
        "State": state,
        "Zip": "820011234",
        "County": "LARAMIE",
        "ContactPhone": "3075550101",
        "ContactExt": "2",
        "LATITUDE": 41.14,
        "LONGITUDE": -104.82,
        "WheelchairAccess": "Y",
        "Distance": 1.25,
        "Services": [{"Code": "REX", "Name": "Routine Exam"}, *extra_services],
        "AdditionalService1": "EYE",
        "AdditionalService1Name": "Eyewear Dispensed",
        "OfficeHours": [{"Day": "Mon", "StartTime": "08:00 AM", "EndTime": "05:00 PM", "EndHour": 17}],
    }
    return {
        "Office": office_by_field,
        "Providers": clinicians if clinicians is not None else [],
        "WebPriority": 1,
    }


def _sample_clinician(provider_id=501, first="Jane", last="Doe", *, visible="Y", languages=None):
    return {
        "ProviderId": provider_id,
        "ProviderFirstName": first,
        "ProviderLastName": last,
        "ProviderType": "OD",
        "ProviderEntityType": "1",
        "ShowInWebDirectory": visible,
        "ProviderSpecialtyPrimary": "Optometrist",
        "ProviderSpecialtyOther": "",
        "ProviderSex": "F",
        "LanguagesSpoken": languages if languages is not None else ["English"],
        "PrimaryLicenseNumber": "OD1234",
    }


def test_sanitize_medimart_entry_strips_transient_and_hidden_clinicians():
    raw_entry = _sample_entry(
        clinicians=[
            _sample_clinician(501, "Jane", "Doe", visible="Y", languages=["Spanish", "English", "English"]),
            _sample_clinician(502, "Hidden", "Doctor", visible="N"),
        ]
    )
    office, clinicians = sanitize_medimart_entry(raw_entry)
    assert office["OfficeId"] == "1001"
    assert "Distance" not in office
    assert [svc["Code"] for svc in office["Services"]] == ["EYE", "REX"]
    assert len(clinicians) == 1
    assert clinicians[0]["ProviderId"] == "501"
    assert clinicians[0]["LanguagesSpoken"] == ["English", "Spanish"]


def test_sanitize_medimart_entry_accepts_retail_office_and_omits_bad_coords():
    office, clinicians = sanitize_medimart_entry(_sample_entry(clinicians=[]))
    assert office["OfficeId"] == "1001" and clinicians == []

    bad_entry = _sample_entry()
    bad_entry["Office"]["LATITUDE"] = 4114
    bad_entry["Office"]["LONGITUDE"] = 10482
    cleaned_office, _ = sanitize_medimart_entry(bad_entry)
    assert cleaned_office["LATITUDE"] is None
    assert cleaned_office["LONGITUDE"] is None

    half_bad = _sample_entry()
    half_bad["Office"]["LATITUDE"] = 999.0
    cleaned_half, _ = sanitize_medimart_entry(half_bad)
    assert cleaned_half["LATITUDE"] is None
    assert cleaned_half["LONGITUDE"] is None

    bad_state = _sample_entry(state="INVALID")
    with pytest.raises(ValueError, match="address_invalid"):
        sanitize_medimart_entry(bad_state)


def _scope(networks, jurisdictions=("WY",)):
    plan_identity = canonical_json(
        {
            "version": 1,
            "networks": list(networks),
            "jurisdictions": list(jurisdictions),
            "off_plan_zip_sample_size": 0,
        }
    )
    return canonical_json(["adapter-v1", plan_identity])


def test_capture_preserves_per_network_office_and_clinician_memberships():
    scope = _scope(["S", "SVBV"])
    conn = connect(":memory:")
    assert not is_initialized_capture(conn)
    capture = SuperiorVisionCapture(conn, scope, budget=10, is_fresh=True)
    assert is_initialized_capture(conn)

    entry_s = sanitize_medimart_entry(
        _sample_entry(
            office_id=1001,
            clinicians=[_sample_clinician(501, "Jane", "Doe"), _sample_clinician(502, "Mark", "Roe")],
        )
    )
    entry_svbv = sanitize_medimart_entry(
        _sample_entry(office_id=1001, clinicians=[_sample_clinician(501, "Jane", "Doe", languages=["French"])])
    )
    capture.record_network_entries("S", [entry_s])
    capture.record_network_entries("SVBV", [entry_svbv])

    assert capture.has_office_network("1001", "S")
    assert capture.has_office_network("1001", "SVBV")
    assert not capture.has_office_network("1001", "SVWI")
    assert capture.office_networks_map() == {"1001": ("S", "SVBV")}
    assert capture.clinician_networks_map() == {
        ("1001", "501"): ("S", "SVBV"),
        ("1001", "502"): ("S",),
    }
    clinicians_by_id = {pid: clin for _oid, pid, _st, clin in capture.iter_clinicians()}
    assert clinicians_by_id["501"]["LanguagesSpoken"] == ["English", "French"]
    conn.close()


def test_capture_budget_request_lifecycle_gap_and_resource_blocks():
    scope = _scope(["S", "SVBV"])
    conn = connect(":memory:")
    capture = SuperiorVisionCapture(conn, scope, budget=1, is_fresh=True)

    capture.reserve("search", "k1")
    with pytest.raises(ValueError, match="budget_exhausted"):
        capture.reserve("search", "k2")
    capture.release_transient("search", "k2")
    capture.store("search", "k1", b'{"success":true,"providers":[]}')
    assert capture.lookup("search", "k1") == b'{"success":true,"providers":[]}'

    # Reopen with subset networks succeeds; different jurisdictions fails
    reopened = SuperiorVisionCapture(conn, _scope(["S"]), budget=1, is_fresh=False)
    assert reopened.attempt_count() == 1

    with pytest.raises(ValueError, match="retained_scope_changed"):
        SuperiorVisionCapture(conn, _scope(["S"], jurisdictions=("RI",)), budget=1, is_fresh=False)

    # Unsorted resource stream gets repacked in canonical (resourceType, id) order
    counts = reopened.store_resource_blocks(
        [
            {"resourceType": "Practitioner", "id": "p2"},
            {"resourceType": "Location", "id": "l1"},
            {"resourceType": "Practitioner", "id": "p1"},
        ]
    )
    assert counts == {"Location": 1, "Practitioner": 2}
    assert [(entry["resourceType"], entry["id"]) for entry in reopened.iter_resources()] == [
        ("Location", "l1"),
        ("Practitioner", "p1"),
        ("Practitioner", "p2"),
    ]

    # Gap blocks summary completion
    reopened.record_gap("zip:S:WY:82001", "S", "office_cap_reached", 500)
    with pytest.raises(ValueError, match="coverage_incomplete"):
        reopened.summary(("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole"))
    conn.close()

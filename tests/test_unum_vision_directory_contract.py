# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Unum First Look Vision contract parsing and validation."""

import pytest

from process.importers.provider_directory.unum_vision.contract import (
    BOUNDARY_EPSILON_METERS,
    SERVER_MAX_ROWS,
    UNCAPPED_CERTIFIED_RADIUS_METERS,
    UnumVisionDirectoryError,
    certified_cover_radius_meters,
    detail_request_url,
    member_request_url,
    parse_provider_info_entries,
    token_request_url,
    validate_member_response,
    validate_provider_detail_response,
)


def test_parse_provider_info_handles_leading_comma_multi_and_comma_names():
    """Parse leading commas, multiple entries, and clinician names containing commas."""
    assert parse_provider_info_entries("") == ()
    assert parse_provider_info_entries(None) == ()
    assert parse_provider_info_entries(",ALEX RIVERA OD:1001") == (("1001", "ALEX RIVERA OD"),)
    parsed = parse_provider_info_entries("SMITH, JORDAN OD:2002, CASEY PATEL MD:1005")
    assert parsed == (("1005", "CASEY PATEL MD"), ("2002", "SMITH, JORDAN OD"))


def test_parse_provider_info_rejects_malformed_text():
    """Fail closed when Provider_Info is not valid name:id pairs."""
    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_provider_info_invalid"):
        parse_provider_info_entries("MALFORMED_WITHOUT_COLON")
    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_provider_info_invalid"):
        parse_provider_info_entries("ALEX RIVERA:notdigits")


def test_validate_member_response_and_certified_radius():
    """Validate ascending distances, cap detection, and conservative cover radii."""
    raw_rows = [
        {
            "practice_office_id": 10001,
            "practice_office_name": "SAMPLE OPTICAL #1",
            "address1": "100 MAIN ST",
            "address2": "",
            "city": "AUSTIN",
            "state": "tx",
            "zip": "78701-1000",
            "phone": "(512)555-0100",
            "latitude": 30.2672,
            "longitude": -97.7431,
            "STDistance": 1200.5,
            "Provider_Info": ",ALEX RIVERA OD:5001",
            "Service": "Exam and Materials",
            "Designation": "None",
        },
        {
            "practice_office_id": 10002,
            "practice_office_name": "SAMPLE RETAIL VISION",
            "address1": "200 CONGRESS AVE",
            "address2": "STE 200",
            "city": "AUSTIN",
            "state": "TX",
            "zip": "78701",
            "phone": "(512)555-0101",
            "latitude": 30.2680,
            "longitude": -97.7420,
            "STDistance": 2500.0,
            "Provider_Info": "",
            "Service": "Materials Only",
            "Designation": "Value Added",
        },
    ]
    entries = validate_member_response(raw_rows)
    assert len(entries) == 2
    assert entries[0]["practice_office_id"] == "10001"
    assert entries[0]["state"] == "TX"
    assert entries[0]["providers"] == (("5001", "ALEX RIVERA OD"),)
    assert certified_cover_radius_meters(entries) == UNCAPPED_CERTIFIED_RADIUS_METERS

    capped_rows = [
        {**raw_rows[0], "practice_office_id": 20000 + idx, "STDistance": 100.0 * (idx + 1)}
        for idx in range(SERVER_MAX_ROWS)
    ]
    capped_entries = validate_member_response(capped_rows)
    assert certified_cover_radius_meters(capped_entries) == pytest.approx(10000.0 - BOUNDARY_EPSILON_METERS)


def test_validate_member_response_rejects_non_monotonic_distances():
    """Fail closed when STDistance decreases unexpectedly."""
    raw_rows = [
        {"practice_office_id": 1, "STDistance": 5000.0, "Provider_Info": ""},
        {"practice_office_id": 2, "STDistance": 1000.0, "Provider_Info": ""},
    ]
    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_distance_order_invalid"):
        validate_member_response(raw_rows)


def test_request_urls_and_detail_validation():
    """Build strict query URLs and normalize detail responses including empty lists."""
    assert "productType=X" in token_request_url()
    assert "latitude=30.267200" in member_request_url("tok123", 30.2672, -97.7431)
    assert "provider_id=5001&practice_id=10001" in detail_request_url("tok123", "5001", "10001")
    assert validate_provider_detail_response([]) is None
    detail_by_field = validate_provider_detail_response(
        [
            {
                "Provider_name": "Dr. ALEX RIVERA",
                "specialty": "Optometrist",
                "Gender": "Female",
                "license": "99881",
                "NPID": "1234567893",
                "BoardCert": None,
                "county": "Travis",
                "practice_office_name": "SAMPLE OPTICAL #1",
                "address1": "100 MAIN ST",
                "address2": "",
                "city": "AUSTIN",
                "state": "tx",
                "zip": "78701-1000",
                "phone": "(512)555-0100",
                "Designation": "None",
                "Service": "Exam and Materials",
                "AcceptingNewPatients": "Yes",
                "Accessibility": "Yes",
                "Hours": "",
                "ProviderLanguage": "Spanish",
                "LocationLanguage": "",
            }
        ]
    )
    assert detail_by_field["npid"] == "1234567893"
    assert detail_by_field["state"] == "TX"
    assert detail_by_field["board_cert"] == ""

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Trilogy provider-directory contract constants, CSRF parsing, and JSON validators."""

from __future__ import annotations

import json

import pytest

from process.trilogy_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    NETWORK_SPECS,
    ORG_NAME,
    OWNER_ID,
    PAYER_ORG_ID,
    PREFIX,
    REQUIRES_PROXY,
    RESOURCE_TYPES,
    SEARCH_TAB_SPECS,
    SOURCE_ID,
    TRANSPORT,
    URN,
    TrilogyDirectoryError,
    TrilogySearchSlice,
    build_autocomplete_form,
    build_provider_query_params,
    extract_csrf_token,
    format_phone,
    is_facility_entry,
    is_inactive_provider_status,
    make_slice_key,
    network_spec_for_owner,
    normalize_npi_digits,
    normalize_postal_code,
    parse_accepting_flag,
    parse_autocomplete_options,
    parse_coordinate,
    parse_provider_data_page,
    sanitize_email,
    sanitize_website_url,
    split_specialty_values,
    validated_url,
)


def test_identity_and_four_official_networks():
    assert OWNER_ID == "trilogy"
    assert SOURCE_ID == "trilogy-directory"
    assert ENTRY_ID == "trilogy-provider-directory"
    assert ORG_NAME == "Trilogy Health Solutions"
    assert PREFIX == "trilogy_directory"
    assert URN == "trilogy"
    assert ADAPTER_ID == "trilogy-directory-json-v1"
    assert TRANSPORT == "trilogy_directory_json"
    assert ENDPOINT_SCOPE == "https://www.trilogycares.com"
    assert PAYER_ORG_ID == "trilogy-payer"
    assert REQUIRES_PROXY is False
    assert RESOURCE_TYPES == (
        "Location",
        "Organization",
        "OrganizationAffiliation",
        "Practitioner",
        "PractitionerRole",
    )

    network_tuples = [
        (spec.owner_id, spec.network_org_id, spec.code_identifier, spec.display_name) for spec in NETWORK_SPECS
    ]
    assert network_tuples == [
        ("1", "trilogy-network-health", "TRILOGY", "Trilogy Health Networks"),
        ("7", "trilogy-network-everpointe", "EVERPOINTE", "EverPointe"),
        ("8", "trilogy-network-upward", "UPWARD", "Upward"),
        ("6", "trilogy-network-works", "TRILWC", "Trilogy Works Network"),
    ]
    assert network_spec_for_owner("7").landing_path == "/search/owner/everpointe/"
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_owner_invalid"):
        network_spec_for_owner("999")


def test_validated_url_and_csrf_extraction():
    assert validated_url("https://www.trilogycares.com/search/owner/trilogy/") == (
        "https://www.trilogycares.com/search/owner/trilogy/"
    )
    for bad_url in (
        "",
        "http://www.trilogycares.com/search/owner/trilogy/",
        "https://example.org/search/owner/trilogy/",
        "https://user:pass@www.trilogycares.com/search/owner/trilogy/",
        "https://www.trilogycares.com/search/owner/trilogy/#frag",
    ):
        with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_url_invalid"):
            validated_url(bad_url)

    html_forward = '<html><head><meta name="csrf-token" content="abc123TOKEN"></head></html>'
    html_reversed = "<html><head><meta content='xyz987TOKEN' name='csrf-token' /></head></html>"
    assert extract_csrf_token(html_forward) == "abc123TOKEN"
    assert extract_csrf_token(html_reversed) == "xyz987TOKEN"
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_csrf_missing"):
        extract_csrf_token("<html><body>No token here</body></html>")


def test_field_normalizers():
    assert normalize_postal_code("53202-1234") == "53202-1234"
    assert normalize_postal_code("532021234") == "53202-1234"
    assert normalize_postal_code("53202") == "53202"
    assert format_phone("1-414-555-0199") == "(414) 555-0199"
    assert format_phone("4145550199") == "(414) 555-0199"
    assert sanitize_website_url("clinic.example.org/care") == "https://clinic.example.org/care"
    assert sanitize_website_url("bad url with spaces") == ""
    assert sanitize_website_url("https://[clinic.example.org") == ""
    assert sanitize_website_url("https://clinic.example.org:notaport/care") == ""
    assert sanitize_email("care@clinic.example.org") == "care@clinic.example.org"
    assert sanitize_email("not-an-email") == ""
    assert parse_accepting_flag("Y") is True
    assert parse_accepting_flag("No") is False
    assert parse_accepting_flag("") is None
    assert parse_coordinate("43.038902", min_bound=-90.0, max_bound=90.0) == 43.038902
    assert parse_coordinate("0", min_bound=-90.0, max_bound=90.0) is None
    assert parse_coordinate("190.5", min_bound=-90.0, max_bound=90.0) is None
    assert normalize_npi_digits("1234567893") == "1234567893"
    assert normalize_npi_digits("12345") == ""
    assert split_specialty_values("Cardiology; Internal Medicine", ["Cardiology", "Heart Failure"]) == (
        "Cardiology",
        "Internal Medicine",
        "Heart Failure",
    )
    assert is_inactive_provider_status("Terminated") is True
    assert is_inactive_provider_status("Active") is False


def test_autocomplete_form_and_option_parsing():
    med_tab = SEARCH_TAB_SPECS[0]
    virtual_tab = SEARCH_TAB_SPECS[4]
    form_by_key = build_autocomplete_form(med_tab, "1")
    assert form_by_key == {
        "type": "physicians",
        "category": "Physicians",
        "to_element": "specialty-select",
        "output": "specialty",
        "tab": "Medical Provider",
        "owner": "1",
    }

    raw_ok = json.dumps(
        {
            "error": False,
            "result": {
                "options": [
                    {"label": "Cardiology", "value": "physicians"},
                    {"label": "Cardiology", "value": "physicians"},
                    {"label": "Internal Medicine", "value": "physicians"},
                    {"label": "", "value": "physicians"},
                ]
            },
        }
    ).encode("utf-8")
    slices = parse_autocomplete_options(raw_ok, med_tab, "1")
    assert len(slices) == 2
    assert slices[0].second_select == "Cardiology"
    assert slices[1].second_select == "Internal Medicine"

    # Optional tab empty or error=true degrades gracefully to empty tuple.
    assert parse_autocomplete_options(b'{"error": false, "result": []}', virtual_tab, "7") == ()
    assert parse_autocomplete_options(b'{"error": true, "result": {}}', virtual_tab, "7") == ()
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_autocomplete_error"):
        parse_autocomplete_options(b'{"error": true, "result": {}}', med_tab, "1")
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_nonfinite_json"):
        parse_autocomplete_options(b'{"error": false, "result": NaN}', med_tab, "1")


def _sample_provider_page_bytes() -> bytes:
    return json.dumps(
        {
            "draw": "2",
            "recordsTotal": "3",
            "recordsFiltered": 3,
            "data": [
                {
                    "P_ID": 1001,
                    "OWNER_ID": 1,
                    "PROVIDER_ID": "PRV-101",
                    "PROVIDER_FIRST_NAME": "Elena",
                    "PROVIDER_MIDDLE_NAME": "M",
                    "PROVIDER_LAST_NAME": "Vance",
                    "MEDICAL_TITLE": "MD",
                    "ADDRESS": "100 Main St",
                    "CITY": "Milwaukee",
                    "STATE": "WI",
                    "ZIPCODE": "532021001",
                    "COUNTY_NAME": "Milwaukee",
                    "PROVIDER_STATUS": "Active",
                    "PHONE_NUMBER": "4145550100",
                    "SPECIALTY": "Cardiology",
                    "SUBSPECIALTY": "Interventional Cardiology",
                    "ACCEPTING_YN": "Y",
                    "BOARD_CERTIFIED": "Y",
                    "GROUP_AFFILIATION": "Lakeside Heart Clinic",
                    "NPI_NUMBER": "1234567893",
                    "GENDER": "F",
                    "PRIMARY_LANGUAGE": "English",
                    "SECONDARY_LANGUAGE": "Spanish",
                    "EMAIL": "heart@lakeside.example.org",
                    "WEBSITE": "lakeside.example.org",
                    "Latitude": "43.0389",
                    "Longitude": "-87.9065",
                    "name_facility": "",
                    "SPECIALTIES": "Cardiology",
                    "name": "Elena Vance MD",
                },
                {
                    "P_ID": 2002,
                    "OWNER_ID": "1",
                    "PROVIDER_ID": "FAC-202",
                    "PROVIDER_FIRST_NAME": "",
                    "PROVIDER_LAST_NAME": "",
                    "ADDRESS": "200 Oak Ave",
                    "CITY": "Milwaukee",
                    "STATE": "WI",
                    "ZIPCODE": "53203",
                    "PHONE_NUMBER": "4145550200",
                    "name_facility": "Milwaukee General Hospital",
                    "NPI_NUMBER": "1245319599",
                },
            ],
        }
    ).encode("utf-8")


def test_provider_query_params_and_page_parsing():
    med_slice = TrilogySearchSlice(
        slice_key=make_slice_key("1", "medical-provider", "physicians", "Cardiology"),
        owner_id="1",
        query_type="medical-provider",
        first_select="physicians",
        second_select="Cardiology",
    )
    params_by_name = dict(build_provider_query_params(med_slice, draw=2, start=250, length=250))
    assert params_by_name["draw"] == "2"
    assert params_by_name["start"] == "250"
    assert params_by_name["length"] == "250"
    assert params_by_name["type"] == "medical-provider"
    assert params_by_name["owner"] == "1"
    assert params_by_name["first_select"] == "physicians"
    assert params_by_name["second_select"] == "Cardiology"

    page = parse_provider_data_page(_sample_provider_page_bytes(), med_slice)
    assert page.records_total == 3
    assert page.records_filtered == 3
    assert len(page.entries) == 2
    assert is_facility_entry(page.entries[0]) is False
    assert is_facility_entry(page.entries[1]) is True
    assert page.entries[0].accepting_new_patients is True
    assert page.entries[0].latitude == 43.0389
    assert page.entries[0].longitude == -87.9065

    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_page_invalid"):
        parse_provider_data_page(b'{"draw": "1", "data": "not-a-list"}', med_slice)
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_page_invalid"):
        parse_provider_data_page(b'{"draw": "1", "data": []}', med_slice)

    explicit_filtered = parse_provider_data_page(b'{"draw": "1", "recordsFiltered": 250, "data": []}', med_slice)
    assert explicit_filtered.records_filtered == 250
    assert explicit_filtered.records_total == 250

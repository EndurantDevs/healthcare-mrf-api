# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Preferred Health Professionals (PHP KC) contract and parsers."""

from __future__ import annotations

import json

import pytest

from process.phpkc_directory_contract import (
    ADAPTER_ID,
    ALLOWED_HOSTS,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    KC_ANCHOR,
    NETWORK_SPECS,
    ORG_NAME,
    OWNER_ID,
    PAYER_ORG_ID,
    PREFIX,
    PROVIDER_SEARCH_URL,
    SOURCE_ID,
    SPECIALTY_LIST_URL,
    TRANSPORT,
    URN,
    PhpkcDirectoryError,
    build_search_request_body,
    build_specialty_request_body,
    clean_optional_int_id,
    clean_scalar_text,
    extract_address_lines_and_nucc,
    format_phone,
    haversine_miles,
    is_nucc_taxonomy_code,
    normalize_postal_code,
    parse_provider_search_response,
    parse_search_entry,
    parse_specialty_list_response,
    sanitize_website_url,
    validated_url,
)


def _sample_row(**overrides):
    clinic_overrides = overrides.pop("clinic", {})
    provider_overrides = overrides.pop("providers", None)
    clinic_map = {
        "ClinicTaxID": "431639806",
        "Sys_Address_ID": 157987,
        "Clinic_Name": "METRO HEALTH CLINIC",
        "Latitude": 39.0997265,
        "Longitude": -94.5785667,
        "Address1": "100 Main St",
        "Address2": "Suite 200",
        "Address3": "",
        "City": "KANSAS CITY",
        "State": "MO",
        "Zip": "641163276",
        "Fax": "8165550199",
        "Phone": None,
        "WebURL": "www.metro-clinic.example.org",
    }
    clinic_map.update(clinic_overrides)
    providers = (
        [
            {
                "Last_Name": "PRIMARY",
                "First_Name": "ALICE",
                "Middle_Initial": "K",
                "Suffix": None,
                "Gender": "F",
                "Phone": "8165550100",
                "Sys_Provider_ID": 102551,
                "PrimarySpecialtyID": "ARNP",
                "PrimarySpecialty": "NURSE - ADVANCED PRACTICE",
                "NetworkName": "PHP PPO",
                "Degree": "APRN",
            }
        ]
        if provider_overrides is None
        else provider_overrides
    )
    row_map = {
        "PracticeNameReport": "Metro Health Clinic",
        "ProviderName": "Primary, Alice K\r\n",
        "ProviderSpecialty": "Nurse - Advanced Practice",
        "NetworkName": "PHP PPO",
        "SysProviderId": 102551,
        "Latitude": 39.0997265,
        "Longitude": -94.5785667,
        "SearchResult": {
            "ClinicData": clinic_map,
            "ProviderList": providers,
        },
    }
    row_map.update(overrides)
    return row_map


def test_identity_constants_and_five_official_networks():
    assert OWNER_ID == "phpkc"
    assert SOURCE_ID == "phpkc-directory"
    assert ENTRY_ID == "phpkc-provider-directory"
    assert ORG_NAME == "Preferred Health Professionals (PHP)"
    assert PREFIX == "phpkc_directory"
    assert URN == "phpkc"
    assert ADAPTER_ID == "phpkc-directory-json-v1"
    assert TRANSPORT == "phpkc_directory_json"
    assert ENDPOINT_SCOPE == "https://findprovider.phpkc.com"
    assert PAYER_ORG_ID == "phpkc-payer"
    assert [
        (spec.directory_id, spec.provider_type_id, spec.network_org_id, spec.display_name) for spec in NETWORK_SPECS
    ] == [
        ("PHP", "Z", "phpkc-network-php", "PHP PPO"),
        ("PHP-PO", "Z", "phpkc-network-php-po", "PHP Physician Only"),
        ("FN", "Z", "phpkc-network-fn", "Freedom Network"),
        ("FNS", "Z", "phpkc-network-fns", "Freedom Network Select"),
        ("DNTL", "D", "phpkc-network-dntl", "Freedom Network Dental"),
    ]


def test_validated_url_and_request_builders():
    assert validated_url(SPECIALTY_LIST_URL) == SPECIALTY_LIST_URL
    assert validated_url(PROVIDER_SEARCH_URL) == PROVIDER_SEARCH_URL
    for bad_url in (
        "",
        "http://findprovider.phpkc.com/Home/ProviderSearchX",
        "https://example.com/Home/ProviderSearchX",
        "https://user:pass@findprovider.phpkc.com/Home/ProviderSearchX",
        "https://findprovider.phpkc.com/Home/ProviderSearchX#frag",
    ):
        with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_url_invalid"):
            validated_url(bad_url, allowed_hosts=ALLOWED_HOSTS)

    assert build_specialty_request_body("Z") == {"ProviderTypeID": "Z"}
    assert build_specialty_request_body("D") == {"ProviderTypeID": "D"}
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_provider_type_invalid"):
        build_specialty_request_body("X")

    body = build_search_request_body("PHP", "Z", specialty_id="ARNP", last_or_facility_name="S", anchor=KC_ANCHOR)
    assert body == {
        "lat": 39.0997,
        "lng": -94.5786,
        "directoryID": "PHP",
        "networkName": "",
        "providerTypeID": "Z",
        "genderPreference": "",
        "specialtyIDs": "ARNP",
        "clinicName": "",
        "lastOrFacilityName": "S",
        "firstName": "",
        "maxDistance": 500,
        "zipCode": "64106",
        "showDistance": True,
        "ksJoWyOnly": False,
        "sortType": "",
    }


def test_nucc_in_address1_detection_and_street_fallback():
    assert is_nucc_taxonomy_code("363L00000X") is True
    assert is_nucc_taxonomy_code("207q00000x") is True
    assert is_nucc_taxonomy_code("1223G0001X") is True
    assert is_nucc_taxonomy_code("100 Main St") is False
    assert is_nucc_taxonomy_code("MIDWESTFAX") is False

    assert extract_address_lines_and_nucc("363L00000X", "", "") == ("", "", ("363L00000X",))
    assert extract_address_lines_and_nucc("363L00000X", "200 Oak Ave", "Ste 4") == (
        "200 Oak Ave",
        "Ste 4",
        ("363L00000X",),
    )
    assert extract_address_lines_and_nucc("100 Main St", "Ste 200", "") == ("100 Main St", "Ste 200", ())


def test_scalar_and_geo_helpers():
    assert clean_scalar_text("  Hello\r\n  World ") == "Hello World"
    assert clean_scalar_text(None) == ""
    assert clean_scalar_text(102551) == "102551"
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_text_invalid"):
        clean_scalar_text(["bad"])

    assert normalize_postal_code("641163276") == "64116-3276"
    assert normalize_postal_code("64106") == "64106"
    assert format_phone("8165550100") == "(816) 555-0100"
    assert format_phone("1-816-555-0100") == "(816) 555-0100"
    assert sanitize_website_url("www.example.org") == "https://www.example.org"
    assert sanitize_website_url("not a url") == ""
    assert sanitize_website_url("https://[broken") == ""
    assert clean_optional_int_id({"id": "002"}, "id") == "2"
    assert clean_optional_int_id({"id": "000"}, "id") == ""
    assert clean_optional_int_id({"id": "²"}, "id") == ""
    assert clean_optional_int_id({"id": "9" * 65}, "id") == ""
    assert 170.0 < haversine_miles(39.0997, -94.5786, 37.6872, -97.3301) < 200.0


def test_parse_specialty_list_and_search_responses():
    spec_bytes = json.dumps(
        [
            {"SpecialtyID": "FM", "SpecialtyName": "Family Medicine"},
            {"SpecialtyID": "ARNP", "SpecialtyName": "Nurse - Advanced Practice"},
            {"SpecialtyID": "FM", "SpecialtyName": "Family Medicine Duplicate"},
        ]
    ).encode("utf-8")
    specs = parse_specialty_list_response(spec_bytes)
    assert [(spec.specialty_id, spec.specialty_name) for spec in specs] == [
        ("ARNP", "Nurse - Advanced Practice"),
        ("FM", "Family Medicine"),
    ]

    wrapped_bytes = json.dumps({"d": [{"Value": "GD", "Text": "General Dentistry"}]}).encode("utf-8")
    assert [(spec.specialty_id, spec.specialty_name) for spec in parse_specialty_list_response(wrapped_bytes)] == [
        ("GD", "General Dentistry")
    ]

    comma_spec_bytes = json.dumps([{"SpecialtyID": "GD,ORTH", "SpecialtyName": "Invalid"}]).encode("utf-8")
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_specialty_entry_invalid"):
        parse_specialty_list_response(comma_spec_bytes)

    nucc_row = _sample_row(clinic={"Address1": "363L00000X", "Address2": "", "Address3": ""})
    parsed = parse_search_entry(nucc_row, directory_id="PHP")
    assert parsed.clinic.street_1 == ""
    assert parsed.clinic.extracted_nucc_codes == ("363L00000X",)
    assert parsed.clinic.postal_code == "64116-3276"
    assert parsed.clinic.website_url == "https://www.metro-clinic.example.org"
    assert parsed.providers[0].phone == "(816) 555-0100"

    raw_search = json.dumps([_sample_row(), nucc_row]).encode("utf-8")
    validated = parse_provider_search_response(raw_search, directory_id="PHP")
    assert len(validated) == 2

    for bad_bytes, match in (
        (b"", "phpkc_directory_response_empty"),
        (b"<html>error</html>", "phpkc_directory_response_not_json"),
        (b"[NaN]", "phpkc_directory_nonfinite_json"),
        (b"[1e400]", "phpkc_directory_nonfinite_json"),
        (b"{}", "phpkc_directory_response_shape_invalid"),
    ):
        with pytest.raises(PhpkcDirectoryError, match=match):
            parse_provider_search_response(bad_bytes, directory_id="PHP")

    valid_exp_row = _sample_row(Distance=1e2)
    assert len(parse_provider_search_response(json.dumps([valid_exp_row]).encode("utf-8"), directory_id="PHP")) == 1


def test_parse_search_entry_edge_cases_and_member_id_fallback():
    """Verify non-decimal IDs, malformed WebURLs, and single- vs multi-member ID attribution."""
    malformed_row = _sample_row(
        SysProviderId="00101",
        clinic={"Sys_Address_ID": "²", "WebURL": "https://[broken"},
        providers=[
            {
                "Last_Name": "PRIMARY",
                "First_Name": "ALICE",
                "Middle_Initial": "",
                "Suffix": None,
                "Gender": "F",
                "Phone": "8165550100",
                "Sys_Provider_ID": None,
                "PrimarySpecialtyID": "ARNP",
                "PrimarySpecialty": "NURSE - ADVANCED PRACTICE",
                "NetworkName": "PHP PPO",
                "Degree": "APRN",
            }
        ],
    )
    single_parsed = parse_search_entry(malformed_row, directory_id="PHP")
    assert single_parsed.clinic.sys_address_id == ""
    assert single_parsed.clinic.website_url == ""
    assert single_parsed.clinic.clinic_name == "METRO HEALTH CLINIC"
    assert single_parsed.providers[0].sys_provider_id == "101"

    multi_row = _sample_row(
        SysProviderId=101,
        providers=[
            {
                "Last_Name": "ONE",
                "First_Name": "ALICE",
                "Middle_Initial": "",
                "Suffix": None,
                "Gender": "F",
                "Phone": "8165550100",
                "Sys_Provider_ID": 101,
                "PrimarySpecialtyID": "ARNP",
                "PrimarySpecialty": "NURSE - ADVANCED PRACTICE",
                "NetworkName": "PHP PPO",
                "Degree": "APRN",
            },
            {
                "Last_Name": "TWO",
                "First_Name": "BOB",
                "Middle_Initial": "",
                "Suffix": None,
                "Gender": "M",
                "Phone": "8165550101",
                "Sys_Provider_ID": None,
                "PrimarySpecialtyID": "ARNP",
                "PrimarySpecialty": "NURSE - ADVANCED PRACTICE",
                "NetworkName": "PHP PPO",
                "Degree": "MD",
            },
        ],
    )
    multi_parsed = parse_search_entry(multi_row, directory_id="PHP")
    assert [member.sys_provider_id for member in multi_parsed.providers] == ["101", ""]


def test_parse_search_entry_requires_same_record_coordinates():
    """Select complete (latitude, longitude) pairs from one record and omit incomplete pairs."""
    partial_clinic_coords = _sample_row(
        Latitude=39.0997,
        Longitude=-94.5786,
        clinic={"Latitude": 38.6270, "Longitude": None},
    )
    fallback_pair = parse_search_entry(partial_clinic_coords, directory_id="PHP")
    assert (fallback_pair.clinic.latitude, fallback_pair.clinic.longitude) == (39.0997, -94.5786)

    both_incomplete = _sample_row(
        Latitude=None,
        Longitude=-94.5786,
        clinic={"Latitude": 38.6270, "Longitude": None},
    )
    omitted_pair = parse_search_entry(both_incomplete, directory_id="PHP")
    assert (omitted_pair.clinic.latitude, omitted_pair.clinic.longitude) == (None, None)

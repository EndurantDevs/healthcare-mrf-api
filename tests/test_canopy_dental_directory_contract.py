# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Canopy Insurance Dental contracts, URL builders, and strict validators."""

import pytest

from process.canopy_dental_directory_contract import (
    CanopyDentalDirectoryError,
    boundary_search_url,
    extract_publisher_npi,
    filters_request_url,
    network_spec_for_label,
    off_plan_zip_url,
    page_request_url,
    strip_provider_name_for_boundary_search,
    validate_filters_response,
    validate_search_page_response,
)


def _sample_raw_row(**overrides):
    base_by_field = {
        "ProviderId": "11111111-1111-1111-1111-111111111111",
        "ProviderType": 1,
        "ProviderAddressId": "22222222-2222-2222-2222-222222222222",
        "LocationId": 1001,
        "NPI": "DMLN00001234",
        "ProviderName": "SAMPLE, ALICE M DDS",
        "Specialty": "General Dentistry",
        "PracticeName": "OAK STREET DENTAL",
        "AddressLine1": "100 OAK ST",
        "AddressLine2": "STE 200",
        "City": "AUSTIN",
        "County": "TRAVIS",
        "State": "tx",
        "ZipCode": "78701",
        "PhoneNumber": "512-555-0100",
        "FaxNumber": "512-555-0101",
        "ServiceLevel": None,
        "Latitude": 30.2672,
        "Longitude": -97.7431,
        "Distance": 0.0,
        "Network": "DenteMax Plus",
    }
    base_by_field.update(overrides)
    return base_by_field


def test_request_url_builders_and_validation():
    """Verify exact query parameters and strict argument checks."""
    assert (
        filters_request_url() == "https://api.canopyinsurancecorp.com/api/v1/provider-search/filters?searchtype=dental"
    )
    assert (
        page_request_url(3, 5000) == "https://api.canopyinsurancecorp.com/api/v1/provider-search/search"
        "?SearchType=dental&SortBy=name&ResultsPerPage=5000&PageNumber=3"
    )
    assert (
        boundary_search_url("SAMPLE, ALICE", 2, 500)
        == "https://api.canopyinsurancecorp.com/api/v1/provider-search/search"
        "?SearchType=dental&Search=SAMPLE%2C+ALICE&SortBy=name&ResultsPerPage=500&PageNumber=2"
    )
    assert (
        off_plan_zip_url("78701", 5, 500, page_number=2)
        == "https://api.canopyinsurancecorp.com/api/v1/provider-search/search"
        "?SearchType=dental&ZipCode=78701&DistanceLimit=5&SortBy=distance&ResultsPerPage=500&PageNumber=2"
    )
    assert (
        off_plan_zip_url("78701", 5, 500) == "https://api.canopyinsurancecorp.com/api/v1/provider-search/search"
        "?SearchType=dental&ZipCode=78701&DistanceLimit=5&SortBy=distance&ResultsPerPage=500&PageNumber=1"
    )
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_page_number_invalid"):
        page_request_url(0, 5000)
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_page_size_invalid"):
        page_request_url(1, 5001)
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_search_term_invalid"):
        boundary_search_url("   ")
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_zip_invalid"):
        off_plan_zip_url("7870")


def test_boundary_name_stripping_and_publisher_npi_extraction():
    """Strip clinical credentials for boundary search and extract only valid Luhn NPIs."""
    assert strip_provider_name_for_boundary_search("SAMPLE, ALICE M DDS") == "SAMPLE, ALICE M"
    assert strip_provider_name_for_boundary_search("EXAMPLE, BENJAMIN DMD MS") == "EXAMPLE, BENJAMIN"
    assert strip_provider_name_for_boundary_search("TESTER, CARA") == "TESTER, CARA"
    assert strip_provider_name_for_boundary_search("CLINIC NAME DDS") == "CLINIC NAME"
    assert strip_provider_name_for_boundary_search("") == ""

    assert extract_publisher_npi("DMLN00001234") == ""
    assert extract_publisher_npi("DN1234567893") == "1234567893"
    assert extract_publisher_npi("dn1000000004") == "1000000004"
    assert extract_publisher_npi("1234567893") == "1234567893"
    assert extract_publisher_npi("DN1234567899") == ""


def test_network_specs_preserve_known_and_dynamic_networks():
    """Emit distinct network Organization identities for DenteMax Plus, Dentanet, and any new label."""
    assert network_spec_for_label("DenteMax Plus") == (
        "dentemax-plus",
        "canopy-dental-network-dentemax-plus",
        "Canopy Insurance DenteMax Plus",
        ("DenteMax Plus",),
    )
    assert network_spec_for_label("Dentanet") == (
        "dentanet",
        "canopy-dental-network-dentanet",
        "Canopy Insurance DentaNet",
        ("DentaNet", "Dentanet"),
    )
    assert network_spec_for_label("Regional Select Dental") == (
        "regional-select-dental",
        "canopy-dental-network-regional-select-dental",
        "Canopy Insurance Regional Select Dental",
        ("Regional Select Dental",),
    )
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_network_missing"):
        network_spec_for_label("  ")


def test_validate_filters_response():
    """Validate strict dental filter metadata extraction and empty-list rejection."""
    specialties = validate_filters_response(
        {"SpecialtyOptions": [{"Name": "Orthodontist"}, {"Name": "General Dentistry"}, {"Name": "Orthodontist"}]}
    )
    assert specialties == ("General Dentistry", "Orthodontist")
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_filters_invalid"):
        validate_filters_response({"SpecialtyOptions": []})


def test_validate_search_page_response_and_rejections():
    """Validate search page envelopes and reject malformed coordinates or pagination."""
    dentanet_by_field = _sample_raw_row(
        ProviderAddressId="33333333-3333-3333-3333-333333333333",
        NPI="DN1234567893",
        State="al",
        Network="Dentanet",
        Latitude=0.0,
        Longitude=0.0,
    )
    page = validate_search_page_response(
        {
            "ProviderSearchResults": {
                "PageNumber": 1,
                "RecordsPerPage": 5000,
                "TotalPages": 2,
                "TotalRecords": 2,
                "Results": [_sample_raw_row(), dentanet_by_field],
            }
        }
    )
    assert page.page_number == 1 and page.total_pages == 2 and len(page.entries) == 2
    assert page.entries[0]["state"] == "TX" and page.entries[0]["publisher_npi"] == ""
    assert page.entries[1]["state"] == "AL" and page.entries[1]["publisher_npi"] == "1234567893"
    assert page.entries[1]["latitude"] is None and page.entries[1]["longitude"] is None

    bad_coord_by_field = {
        "ProviderSearchResults": {
            "PageNumber": 1,
            "RecordsPerPage": 10,
            "TotalPages": 1,
            "TotalRecords": 1,
            "Results": [_sample_raw_row(Latitude=95.0)],
        }
    }
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_coordinates_invalid"):
        validate_search_page_response(bad_coord_by_field)

    bad_page_by_field = {
        "ProviderSearchResults": {
            "PageNumber": True,
            "RecordsPerPage": 10,
            "TotalPages": 1,
            "TotalRecords": 0,
            "Results": [],
        }
    }
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_pagination_invalid"):
        validate_search_page_response(bad_page_by_field)


def test_validate_empty_search_page_response():
    """Accept Canopy empty-search PageNumber=0 envelopes while rejecting PageNumber=0 with rows or totals."""
    empty_search_by_field = {
        "ProviderSearchResults": {
            "PageNumber": 0,
            "RecordsPerPage": 100,
            "TotalPages": 0,
            "TotalRecords": 0,
            "Results": [],
        }
    }
    empty_page = validate_search_page_response(empty_search_by_field)
    assert empty_page.page_number == 0
    assert empty_page.total_pages == 0
    assert empty_page.total_records == 0
    assert empty_page.entries == ()

    zero_page_nonempty_by_field = {
        "ProviderSearchResults": {
            "PageNumber": 0,
            "RecordsPerPage": 100,
            "TotalPages": 1,
            "TotalRecords": 1,
            "Results": [],
        }
    }
    with pytest.raises(CanopyDentalDirectoryError, match="canopy_dental_pagination_invalid"):
        validate_search_page_response(zero_page_nonempty_by_field)

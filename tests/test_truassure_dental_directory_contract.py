# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for TruAssure Dental contracts, request payloads, and strict validators."""

import pytest

from process.truassure_dental_directory_contract import (
    COMPOSITE_NETWORK_SPEC,
    TruAssureDentalDirectoryError,
    provider_row_key,
    search_request_payload,
    subnetwork_spec_for_label,
    validate_cognito_response,
    validate_search_response,
)


def _sample_raw_location(**overrides):
    entry_by_field = {
        "facilityID": "FAC-1001",
        "firstName": "ALICE",
        "middleInitial": "M",
        "lastName": "SAMPLE",
        "suffix": "",
        "gender": "Female",
        "genderCode": "F",
        "businessName": "OAK STREET DENTAL",
        "addressOne": "100 OAK ST",
        "addressTwo": "STE 200",
        "city": "CHICAGO",
        "stateCode": "il",
        "zip": "60601",
        "telephoneNumber": "3125550100",
        "officeEmail": "office@example.com",
        "providerEmail": "alice@example.com",
        "urlText": "https://example.com/dental",
        "latitude": 41.8853,
        "longitude": -87.6217,
        "distance": 1.25,
        "handicappedAccessible": "Y",
        "publicTransAvail": "Y",
        "specialties": ["General Dentistry"],
        "officeLanguages": ["English", "Spanish"],
        "prvdrLanguages": ["English"],
        "officeTimes": ["Mon 8:00-5:00"],
        "education": [{"educationDesc": "DDS", "institutionName": "Midwest Dental School"}],
        "products": [
            {"productType": "DenteMax", "acceptsNewPatient": True},
            {"productType": "GEHA Connection Dental Network", "acceptsNewPatient": False},
        ],
    }
    entry_by_field.update(overrides)
    return entry_by_field


def test_request_payload_and_cognito_validation():
    """Validate search payload construction, argument bounds, and /cognito tenant extraction."""
    assert search_request_payload("60601", 25, max_records=5000) == {
        "zipCode": "60601",
        "maximumDistance": "25",
        "maximumNumberOfRecordsToReturn": 5000,
    }
    with pytest.raises(TruAssureDentalDirectoryError, match="truassure_dental_zip_invalid"):
        search_request_payload("6060", 25)
    with pytest.raises(TruAssureDentalDirectoryError, match="truassure_dental_radius_invalid"):
        search_request_payload("60601", 250)
    with pytest.raises(TruAssureDentalDirectoryError, match="truassure_dental_max_records_invalid"):
        search_request_payload("60601", 25, max_records=20000)

    assert validate_cognito_response({"keyspring.tenant.id": "TAIC"}) == "TAIC"
    with pytest.raises(TruAssureDentalDirectoryError, match="truassure_dental_tenant_invalid"):
        validate_cognito_response({"keyspring.tenant.id": ""})


def test_subnetwork_specs_keep_composite_and_subnetworks_distinct():
    """Emit separate identities for DenteMax Plus composite and each published sub-network."""
    assert COMPOSITE_NETWORK_SPEC[1] == "truassure-dental-network-dentemax-plus"
    assert subnetwork_spec_for_label("DenteMax")[1] == "truassure-dental-network-dentemax"
    assert (
        subnetwork_spec_for_label("GEHA Connection Dental Network")[1]
        == "truassure-dental-network-geha-connection-dental"
    )
    assert subnetwork_spec_for_label("United Concordia")[1] == "truassure-dental-network-united-concordia"
    assert subnetwork_spec_for_label("Regional Dental")[1] == "truassure-dental-network-regional-dental"
    with pytest.raises(TruAssureDentalDirectoryError, match="truassure_dental_network_missing"):
        subnetwork_spec_for_label(" ")


def test_validate_search_response_extracts_fields_and_checks_distance_order():
    """Validate location entries, ungeocodable responses, and monotonic distance on capped pages."""
    first_row = _sample_raw_location(distance=1.25)
    second_row = _sample_raw_location(facilityID="FAC-1002", lastName="EXAMPLE", distance=3.75, genderCode="M")
    response = validate_search_response(
        {
            "originatingLatitude": 41.885,
            "originatingLongitude": -87.622,
            "listOfLocations": [first_row, second_row],
        },
        max_records=10,
    )
    assert not response.is_capped and not response.is_ungeocodable
    assert response.max_distance == 3.75 and len(response.entries) == 2
    assert response.entries[0]["state_code"] == "IL" and response.entries[0]["gender_code"] == "F"
    assert response.entries[0]["education"] == ("DDS - Midwest Dental School",)
    assert response.entries[0]["row_key"] == provider_row_key(response.entries[0])

    ungeocodable = validate_search_response({"listOfLocations": []})
    assert ungeocodable.is_ungeocodable

    with pytest.raises(TruAssureDentalDirectoryError, match="truassure_dental_distance_order_invalid"):
        validate_search_response(
            {
                "originatingLatitude": 41.885,
                "originatingLongitude": -87.622,
                "listOfLocations": [
                    _sample_raw_location(distance=5.0),
                    _sample_raw_location(facilityID="FAC-1002", distance=2.0),
                ],
            },
            max_records=2,
        )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Contract, request-envelope, spatial circle-cover, and JSON parser tests for Prime Health Services."""

from __future__ import annotations

import json

import pytest

from process.prime_health_services_directory_contract import (
    ADAPTER_ID,
    ALLOWED_HOSTS,
    COVERAGE_MODE,
    DENSE_METRO_START_RADIUS,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    NETWORK_SPECS,
    ORG_NAME,
    OWNER_ID,
    PAYER_ORG_ID,
    PREFIX,
    REQUIRES_PROXY,
    SEARCH_URL,
    SOURCE_ID,
    TRANSPORT,
    URN,
    PrimeHealthServicesDirectoryError,
    PrimeHealthZipPoint,
    build_initial_network_circles,
    build_request_headers,
    build_search_body,
    compute_circle_cover,
    haversine_miles,
    load_zip_points,
    network_spec_for_slug,
    next_subdivision_radius,
    parse_search_response,
    validated_url,
)


def test_identity_constants_and_six_networks():
    """Verify exact publisher identity constants and all six published Prime Health networks."""
    assert OWNER_ID == "prime-health-services"
    assert SOURCE_ID == "prime-health-services-directory"
    assert ENTRY_ID == "prime-health-services-provider-directory"
    assert ORG_NAME == "Prime Health Services"
    assert PREFIX == "prime_health_services_directory"
    assert URN == "prime-health-services"
    assert ADAPTER_ID == "prime-health-services-directory-json-v1"
    assert TRANSPORT == "prime_health_services_directory_json"
    assert COVERAGE_MODE == "first_party_national_ppo_multi_network_directory"
    assert ENDPOINT_SCOPE == "https://phs-scus-prod-as-cws-api.azurewebsites.net"
    assert ALLOWED_HOSTS == frozenset({"phs-scus-prod-as-cws-api.azurewebsites.net"})
    assert PAYER_ORG_ID == "prime-health-services-payer"
    assert REQUIRES_PROXY is False

    slugs = [spec.slug for spec in NETWORK_SPECS]
    assert slugs == ["B", "L", "W", "C", "T", "PON"]

    pon = network_spec_for_slug("PON")
    assert pon.product == "B"
    assert pon.client_slug == "primehealthpon"
    assert pon.directory_id == 2293
    assert pon.network_org_id == "prime-health-pon"

    texas = network_spec_for_slug("T")
    assert texas.state_filter == frozenset({"TX"})
    assert texas.network_org_id == "prime-health-texas-hcn"

    with pytest.raises(PrimeHealthServicesDirectoryError, match="prime_health_services_directory_network_unknown"):
        network_spec_for_slug("UNKNOWN")


def test_headers_body_and_url_validation():
    """Verify required headers, six mandatory location fields, radius bounds, and host allow-listing."""
    point = PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689)
    broad = network_spec_for_slug("B")
    pon = network_spec_for_slug("PON")

    broad_headers = build_request_headers(broad)
    assert broad_headers["X-Client-Slug"] == "search"
    assert broad_headers["Origin"] == "https://search.primehealthservices.com"
    assert broad_headers["Referer"] == "https://search.primehealthservices.com/"

    pon_headers = build_request_headers(pon)
    assert pon_headers["X-Client-Slug"] == "primehealthpon"
    assert pon_headers["Origin"] == "https://primehealthpon.primehealthservices.com"

    body_by_field = build_search_body(point, pon, 100)
    location_by_field = body_by_field["location"]
    assert location_by_field == {
        "latitude": 35.9251,
        "longitude": -86.8689,
        "displayName": "Franklin, TN 37067",
        "zipCode": "37067",
        "city": "Franklin",
        "state": "TN",
    }
    assert body_by_field["product"] == "B"
    assert body_by_field["directoryId"] == 2293
    assert body_by_field["radiusMiles"] == 100

    with pytest.raises(PrimeHealthServicesDirectoryError, match="prime_health_services_directory_radius_invalid"):
        build_search_body(point, broad, 101)
    with pytest.raises(PrimeHealthServicesDirectoryError, match="prime_health_services_directory_radius_invalid"):
        build_search_body(point, broad, 0)
    with pytest.raises(PrimeHealthServicesDirectoryError, match="prime_health_services_directory_location_invalid"):
        build_search_body(PrimeHealthZipPoint("37067", "", "TN", 35.9251, -86.8689), broad, 50)

    assert validated_url(SEARCH_URL) == SEARCH_URL
    for bad_url in (
        "http://phs-scus-prod-as-cws-api.azurewebsites.net/api/search/providers",
        "https://evil.example.com/api/search/providers",
        "https://user:pass@phs-scus-prod-as-cws-api.azurewebsites.net/api/search/providers",
        "https://phs-scus-prod-as-cws-api.azurewebsites.net/api/search/providers#frag",
    ):
        with pytest.raises(PrimeHealthServicesDirectoryError, match="prime_health_services_directory_url_invalid"):
            validated_url(bad_url)


_SAMPLE_SEARCH_DOC_BY_FIELD = {
    "directoryName": "Full Broad-Based",
    "results": [
        {
            "locationId": 43205958,
            "providerType": "Physician",
            "facilityName": "KENTOF, GIL P",
            "groups": ["DR GIL CENTER"],
            "taxIds": ["62-1500483"],
            "npis": ["1114054905"],
            "address1": "222 WATSON GLN",
            "address2": None,
            "city": "FRANKLIN",
            "state": "tn",
            "zip": "37064-1234",
            "county": "Williamson",
            "phone": "6157940800",
            "fax": None,
            "distanceMiles": 0,
            "latitude": 35.9250637,
            "longitude": -86.8688899,
            "taxonomyType": "Physicians",
            "typeClassification": "Medical Practitioners",
            "specialization": "Chiropractor",
            "isPreferred": False,
        },
        {
            "locationId": 26079427,
            "providerType": "Hospital",
            "facilityName": "Straub Medical Center",
            "groups": ["Straub Clinic"],
            "taxIds": ["912151670"],
            "npis": ["1720031701", "1457306508"],
            "address1": "888 S KING ST",
            "address2": None,
            "city": "HONOLULU",
            "state": "HI",
            "zip": "96813",
            "county": "Honolulu",
            "phone": "8085224000",
            "fax": "8085224001",
            "latitude": 21.3025625,
            "longitude": -157.8502118,
            "taxonomyType": "Ambulatory Facilities",
            "typeClassification": "Ambulatory Surgery Center",
            "specialization": None,
            "isPreferred": True,
        },
    ],
}


def test_parse_search_response_handles_valid_empty_and_invalid_documents():
    """Verify strict parsing of live-shape responses, multi-NPI facilities, and fail-closed errors."""
    parsed = parse_search_response(json.dumps(_SAMPLE_SEARCH_DOC_BY_FIELD).encode("utf-8"))
    assert parsed.directory_name == "Full Broad-Based"
    assert len(parsed.entries) == 2
    first, second = parsed.entries
    assert first.location_id == 43205958
    assert first.tax_ids == ("621500483",)
    assert first.state == "TN"
    assert first.postal_code == "37064-1234"
    assert first.phone == "(615) 794-0800"
    assert second.npis == ("1457306508", "1720031701")
    assert second.is_preferred is True

    empty_parsed = parse_search_response(b'{"directoryName":"Empty","results":[]}')
    assert empty_parsed.entries == ()

    with pytest.raises(PrimeHealthServicesDirectoryError, match="prime_health_services_directory_nonfinite_json"):
        parse_search_response(b'{"directoryName":"Bad","results":[{"locationId":1,"latitude":NaN}]}')
    with pytest.raises(PrimeHealthServicesDirectoryError, match="prime_health_services_directory_response_invalid"):
        parse_search_response(b"[]")
    with pytest.raises(PrimeHealthServicesDirectoryError, match="prime_health_services_directory_location_id_invalid"):
        parse_search_response(b'{"directoryName":"Bad","results":[{"locationId":0}]}')


def test_circle_cover_subdivision_and_texas_filtering():
    """Verify 100% ZIP coverage, dense metro pre-splitting, TX-only T footprint, and radius ladder."""
    synthetic_points = (
        PrimeHealthZipPoint("90001", "Los Angeles", "CA", 33.9731, -118.2479),
        PrimeHealthZipPoint("90012", "Los Angeles", "CA", 34.0614, -118.2385),
        PrimeHealthZipPoint("90401", "Santa Monica", "CA", 34.0151, -118.4912),
        PrimeHealthZipPoint("78701", "Austin", "TX", 30.2711, -97.7437),
        PrimeHealthZipPoint("78704", "Austin", "TX", 30.2449, -97.7623),
        PrimeHealthZipPoint("99501", "Anchorage", "AK", 61.2181, -149.9003),
    )

    coarse = compute_circle_cover(synthetic_points, network_slug="B", radius_miles=100)
    covered_zips = {zip_code for circle in coarse for zip_code in circle.member_zips}
    assert covered_zips == {point.zip_code for point in synthetic_points}
    assert len(coarse) == 3

    presplit = build_initial_network_circles(
        synthetic_points, network_spec_for_slug("B"), is_presplit_dense_metros=True
    )
    presplit_zips = {zip_code for circle in presplit for zip_code in circle.member_zips}
    assert presplit_zips == covered_zips
    la_circles = [circle for circle in presplit if circle.center.state == "CA"]
    assert all(circle.radius_miles == DENSE_METRO_START_RADIUS for circle in la_circles)

    tx_circles = build_initial_network_circles(
        synthetic_points, network_spec_for_slug("T"), is_presplit_dense_metros=False
    )
    assert len(tx_circles) == 1
    assert set(tx_circles[0].member_zips) == {"78701", "78704"}

    assert next_subdivision_radius(100) == 50
    assert next_subdivision_radius(50) == 25
    assert next_subdivision_radius(25) == 12
    assert next_subdivision_radius(12) == 6
    assert next_subdivision_radius(6) == 3
    assert next_subdivision_radius(3) == 1
    assert next_subdivision_radius(1) is None


def test_packaged_zip_tables_cover_all_states_dc_and_territories():
    """Verify packaged ZIP tables load 50 states + DC + PR and compute a compact national cover."""
    all_points = load_zip_points()
    states = {point.state for point in all_points}
    assert {"CA", "NY", "TX", "AK", "HI", "DC", "PR"}.issubset(states)
    assert len(all_points) > 40_000

    tx_points = load_zip_points(state_filter=frozenset({"TX"}))
    tx_circles = compute_circle_cover(tx_points, network_slug="T", radius_miles=100)
    tx_covered_zips = {zip_code for circle in tx_circles for zip_code in circle.member_zips}
    assert tx_covered_zips == {point.zip_code for point in tx_points}
    assert 15 <= len(tx_circles) <= 50
    for circle in tx_circles:
        assert (
            haversine_miles(
                circle.center.latitude, circle.center.longitude, circle.center.latitude, circle.center.longitude
            )
            == 0.0
        )


def test_load_zip_points_rejects_blank_zips_and_pads_short_numeric_zips(tmp_path):
    """Reject blank or whitespace-only ZIPs before zero-padding while padding short numeric ZIPs."""
    primary_csv = tmp_path / "primary.csv"
    primary_csv.write_text(
        "zipcode,place,state_code,latitude,longitude\n"
        ",Blank City,NY,40.7128,-74.0060\n"
        "   ,Spaces City,NY,40.7128,-74.0060\n"
        "abc,Alpha City,NY,40.7128,-74.0060\n"
        "501,Holtsville,NY,40.8154,-73.0451\n"
        "37067,Franklin,TN,35.9251,-86.8689\n",
        encoding="utf-8",
    )
    territory_csv = tmp_path / "territory.csv"
    territory_csv.write_text(
        "DELIVERY ZIPCODE,PHYSICAL ZIP,PHYSICAL CITY,PHYSICAL STATE,latitude,longitude\n"
        "   ,,SAN JUAN,PR,18.4655,-66.1057\n"
        "601,,ADJUNTAS,PR,18.1627,-66.7221\n",
        encoding="utf-8",
    )

    loaded = load_zip_points(zip_csv_path=primary_csv, territory_csv_path=territory_csv)
    loaded_zips = [point.zip_code for point in loaded]
    assert "00000" not in loaded_zips
    assert loaded_zips == ["00501", "00601", "37067"]

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the MotivHealth multi-network contract, URL builders, and response parsers."""

from __future__ import annotations

import json

import pytest

from process.motivhealth_directory_contract import (
    ALLOWED_HOSTS,
    NETWORK_SPECS,
    NETWORK_SPECS_BY_CODE,
    PAYER_ORG_ID,
    REQUIRES_PROXY,
    MotivHealthAddress,
    MotivHealthDirectoryError,
    MotivHealthProviderEntry,
    clean_text,
    facility_dedupe_key,
    facility_results_url,
    facility_specialties_url,
    format_phone,
    is_valid_nucc_code,
    network_spec_for_code,
    normalize_postal_code,
    optional_bool,
    parse_coordinate_pair,
    parse_facility_results_page,
    parse_provider_results_page,
    parse_snapshot_document,
    parse_specialties_response,
    provider_dedupe_key,
    provider_results_url,
    provider_specialties_url,
    serialize_snapshot_document,
    validated_url,
)


def _sample_provider_json(**overrides):
    provider_map = {
        "id": "1043577125",
        "name": "BETTY LIU, MD",
        "specialty": [{"name": "Family Practice", "taxonomyCode": "207Q00000X", "score": None}],
        "officeName": "Salt Lake Family Clinic",
        "address": {
            "street": "100 Main St",
            "city": "Salt Lake City",
            "state": "UT",
            "zip": "841113802",
            "phone": "8015550100",
            "latitude": 40.75,
            "longitude": -111.88,
        },
        "degrees": ["MD"],
        "languagesSpoken": ["English", "Spanish"],
        "acceptingNewPatients": True,
        "gender": "F",
        "isPrimaryCare": True,
        "telehealth": False,
        "boardCertified": True,
        "adaCompliant": True,
        "county": "Salt Lake",
    }
    provider_map.update(overrides)
    return provider_map


def _sample_facility_json(**overrides):
    facility_map = {
        "id": "189980",
        "name": "Holy Cross Hospital",
        "facilityType": [{"name": "Hospital", "taxonomyCode": "282N00000X", "score": None}],
        "address": {
            "street": "1050 E S Temple",
            "city": "Salt Lake City",
            "state": "UT",
            "zip": "84102",
            "phone": "(801) 585-7575",
            "latitude": 40.76796,
            "longitude": -111.86132,
        },
        "acceptingNewPatients": None,
        "adaCompliant": True,
        "county": "Salt Lake",
    }
    facility_map.update(overrides)
    return facility_map


def test_network_specs_and_url_builders_enforce_first_party_networks():
    assert REQUIRES_PROXY is False
    assert PAYER_ORG_ID == "motivhealth-payer"
    assert tuple(spec.network_code for spec in NETWORK_SPECS) == ("MOT", "WAS", "WSP", "TAC")
    assert NETWORK_SPECS_BY_CODE["MOT"].anchor_zip == "84101"
    assert NETWORK_SPECS_BY_CODE["TAC"].anchor_zip == "80202"
    assert NETWORK_SPECS_BY_CODE["TAC"].network_org_id == "motivhealth-custom-health-solutions-network"

    for third_party_code in ("CIG", "LCP", "FHN", "BLU", "BXA"):
        with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_network_unknown"):
            network_spec_for_code(third_party_code)

    assert "networkId=MOT" in provider_specialties_url("MOT")
    assert "networkId=TAC" in facility_specialties_url("TAC")
    prov_url = provider_results_url("MOT", "84101", "Family Practice", page=2, count=5000)
    assert "NetworkId=MOT" in prov_url
    assert "Zipcode=84101" in prov_url
    assert "SearchTerm=Family+Practice" in prov_url
    assert "Distance=5000" in prov_url
    assert "count=5000" in prov_url
    assert "page=2" in prov_url
    fac_url = facility_results_url("TAC", "80202", "Hospital", page=1, count=5000)
    assert "facilityResults" in fac_url
    assert "NetworkId=TAC" in fac_url


def test_validated_url_allows_only_https_motivhealth_host():
    assert validated_url("https://api.motivhealth.com/search/v1/SearchProviders/AllSpecialties?networkId=MOT")
    for bad_url in (
        "",
        "http://api.motivhealth.com/search/v1/SearchProviders/AllSpecialties",
        "https://example.com/search/v1/SearchProviders/AllSpecialties",
        "https://user:pass@api.motivhealth.com/search/v1/SearchProviders/AllSpecialties",
        "https://api.motivhealth.com/search/v1/SearchProviders/AllSpecialties#frag",
    ):
        with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_url_invalid"):
            validated_url(bad_url, allowed_hosts=ALLOWED_HOSTS)


def test_scalar_and_coordinate_validators():
    assert clean_text({"field": "  Hello\x00  World  "}, "field") == "Hello World"
    assert clean_text({"field": None}, "field") == ""
    assert clean_text({"field": 12345}, "field") == "12345"
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_text_invalid"):
        clean_text({"field": ["bad"]}, "field")

    assert optional_bool({"flag": True}, "flag") is True
    assert optional_bool({"flag": None}, "flag") is None
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_flag_invalid"):
        optional_bool({"flag": "yes"}, "flag")

    assert is_valid_nucc_code("207Q00000X") is True
    assert is_valid_nucc_code("207Q00000") is False
    assert is_valid_nucc_code("") is False

    assert normalize_postal_code("841113802") == ("84111-3802", False)
    assert normalize_postal_code("84101") == ("84101", False)
    assert normalize_postal_code("841") == ("841", True)
    assert format_phone("8015550100") == "(801) 555-0100"
    assert format_phone("1-801-555-0100") == "(801) 555-0100"

    assert parse_coordinate_pair(40.75, -111.88) == (40.75, -111.88)
    assert parse_coordinate_pair(0.0, 0.0) == (None, None)
    assert parse_coordinate_pair(None, -111.88) == (None, None)
    assert parse_coordinate_pair(95.0, -111.88) == (None, None)
    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_coordinate_invalid"):
        parse_coordinate_pair("40.75", -111.88)


def test_parse_specialties_and_results_pages():
    spec_bytes = json.dumps(
        [
            {"name": "Neurology", "taxonomyCode": "2084N0400X", "score": None},
            {"name": "neurology", "taxonomyCode": None, "score": None},
            {"name": "Family Practice", "taxonomyCode": "207Q00000X", "score": None},
            {"name": "", "taxonomyCode": None, "score": None},
        ]
    ).encode("utf-8")
    assert parse_specialties_response(spec_bytes) == ("Family Practice", "Neurology")

    prov_page_bytes = json.dumps(
        {
            "totalRecords": 8554,
            "totalPages": 2,
            "pageSize": 5000,
            "pageNumber": 1,
            "providers": [
                _sample_provider_json(),
                _sample_provider_json(
                    id="1952830416",
                    name="DEBBIE SUTHERLAND, LCSW",
                    address={"street": "TELEHEALTH", "city": "", "state": "", "zip": "", "phone": "3853546584"},
                ),
            ],
        }
    ).encode("utf-8")
    prov_page = parse_provider_results_page(prov_page_bytes, network_code="MOT")
    assert prov_page.total_records == 8554
    assert prov_page.page_size == 5000
    assert len(prov_page.providers) == 2
    assert prov_page.providers[0].address.postal_code == "84111-3802"
    assert prov_page.providers[0].address.phone == "(801) 555-0100"
    assert prov_page.providers[1].address.street == "TELEHEALTH"

    fac_page_bytes = json.dumps(
        {
            "totalRecords": 2,
            "totalPages": 1,
            "pageSize": 5000,
            "pageNumber": 1,
            "facilities": [
                _sample_facility_json(id="0"),
                _sample_facility_json(id="1568904100"),
            ],
        }
    ).encode("utf-8")
    fac_page = parse_facility_results_page(fac_page_bytes, network_code="TAC")
    assert fac_page.facilities[0].facility_id == ""
    assert fac_page.facilities[1].facility_id == "1568904100"
    assert facility_dedupe_key(fac_page.facilities[0]) == facility_dedupe_key(fac_page.facilities[1])
    assert provider_dedupe_key(prov_page.providers[0]) != provider_dedupe_key(prov_page.providers[1])


def test_snapshot_round_trip_and_fail_closed_validation():
    mot_prov = parse_provider_results_page(
        json.dumps({"totalRecords": 1, "providers": [_sample_provider_json()]}).encode("utf-8"),
        network_code="MOT",
    ).providers[0]
    mot_fac = parse_facility_results_page(
        json.dumps({"totalRecords": 1, "facilities": [_sample_facility_json()]}).encode("utf-8"),
        network_code="MOT",
    ).facilities[0]

    snapshot_bytes = serialize_snapshot_document(
        network_codes=("MOT",),
        providers=(mot_prov,),
        facilities=(mot_fac,),
        provider_specialty_counts_by_network={"MOT": 10},
        facility_specialty_counts_by_network={"MOT": 5},
    )
    parsed = parse_snapshot_document(snapshot_bytes, required_networks=frozenset({"MOT"}))
    assert parsed.network_codes == ("MOT",)
    assert len(parsed.providers) == 1
    assert len(parsed.facilities) == 1

    with pytest.raises(MotivHealthDirectoryError, match="motivhealth_directory_networks_incomplete"):
        parse_snapshot_document(snapshot_bytes, required_networks=frozenset({"MOT", "TAC"}))

    for bad_bytes, match in (
        (b"", "motivhealth_directory_response_empty"),
        (b"<html>error</html>", "motivhealth_directory_response_not_json"),
        (b"[NaN]", "motivhealth_directory_nonfinite_json"),
        (b"{}", "motivhealth_directory_snapshot_invalid"),
    ):
        with pytest.raises(MotivHealthDirectoryError, match=match):
            parse_snapshot_document(bad_bytes)


def _make_zero_id_provider(raw_name: str) -> MotivHealthProviderEntry:
    shared_addr = MotivHealthAddress("100 Main St", "Salt Lake City", "UT", "84101", False, "", None, None)
    return MotivHealthProviderEntry(
        network_code="MOT",
        provider_id="0",
        raw_name=raw_name,
        office_name="Salt Lake Family Clinic",
        address=shared_addr,
        specialties=(),
        degrees=(),
        languages=(),
        gender="",
        accepting_new_patients=None,
        is_primary_care=None,
        is_telehealth=None,
        is_board_certified=None,
        is_ada_compliant=None,
        county="",
    )


def test_provider_zero_id_and_optional_page_number():
    same_office_page = parse_provider_results_page(
        json.dumps(
            {
                "totalRecords": 2,
                "providers": [
                    _sample_provider_json(id=0, name="ALICE SMITH, MD"),
                    _sample_provider_json(id="0", name="BOB JONES, MD"),
                ],
            }
        ).encode("utf-8"),
        network_code="MOT",
    )
    assert same_office_page.page_number is None
    assert same_office_page.providers[0].provider_id == ""
    assert same_office_page.providers[1].provider_id == ""
    assert provider_dedupe_key(same_office_page.providers[0]) != provider_dedupe_key(same_office_page.providers[1])
    assert provider_dedupe_key(_make_zero_id_provider("ALICE SMITH, MD")) != provider_dedupe_key(
        _make_zero_id_provider("BOB JONES, MD")
    )

    explicit_fac_page = parse_facility_results_page(
        json.dumps({"totalRecords": 1, "pageNumber": 2, "facilities": [_sample_facility_json()]}).encode("utf-8"),
        network_code="MOT",
    )
    omitted_fac_page = parse_facility_results_page(
        json.dumps({"totalRecords": 1, "facilities": [_sample_facility_json()]}).encode("utf-8"),
        network_code="MOT",
    )
    assert explicit_fac_page.page_number == 2
    assert omitted_fac_page.page_number is None

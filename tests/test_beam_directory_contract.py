# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Beam Benefits directory contract and response parser."""

from __future__ import annotations

import pytest

from process.beam_directory_contract import (
    MAX_ACCESS_POINTS,
    SEARCH_URL,
    BeamDirectoryError,
    is_out_of_network,
    is_ungeocodable_response,
    parse_search_response,
    request_key,
    search_url,
    validated_url,
)


def _practice(practice_id, distance, *, ap_count=1, zip_code="02903"):
    return {
        "id": practice_id,
        "type": "practice",
        "attributes": {
            "practice_name": f"Practice {practice_id}",
            "distance_away": distance,
            "address": {
                "line_1": "100 Main St",
                "city": "Providence",
                "state": "RI",
                "zip": zip_code,
                "lat": "41.82",
                "lng": "-71.41",
            },
            "access_points": [
                {
                    "data": {
                        "id": f"ap-{practice_id}-{idx}",
                        "type": "access_point",
                        "attributes": {
                            "individual_npi": "1000000004",
                            "first_name": "Alex",
                            "last_name": "Dentist",
                            "network_id": 8,
                            "network_name": "DenteMax",
                            "network_source": "beam",
                        },
                    }
                }
                for idx in range(ap_count)
            ],
        },
    }


def test_search_url_and_request_key_are_canonical():
    url_a = search_url("02903", 12, {"gender": "F", "accepting_new_patients": "true"})
    url_b = search_url("02903", 12, {"accepting_new_patients": "true", "gender": "F"})
    assert url_a == url_b
    assert url_a.startswith(SEARCH_URL + "?physical_address_zip=02903&radius=12&")
    assert request_key(url_a) == request_key(url_b)


@pytest.mark.parametrize(
    "bad_url",
    [
        "http://api.beambenefits.com/providers/api/v1/practices/dentists_search?physical_address_zip=02903&radius=5",
        "https://example.test/providers/api/v1/practices/dentists_search?physical_address_zip=02903&radius=5",
        SEARCH_URL + "?physical_address_zip=0290&radius=5",
        SEARCH_URL + "?physical_address_zip=02903&radius=0",
        SEARCH_URL + "?physical_address_zip=02903&radius=51",
        SEARCH_URL + "?physical_address_zip=02903&radius=5&unknown=1",
        SEARCH_URL + "?physical_address_zip=02903&radius=5&gender=X",
        SEARCH_URL + "?physical_address_zip=02903&radius=5#frag",
    ],
)
def test_validated_url_rejects_unapproved_requests(bad_url):
    with pytest.raises(BeamDirectoryError):
        validated_url(bad_url)


def test_out_of_network_and_ungeocodable_classifiers():
    assert is_out_of_network(99, "Out-of-network")
    assert is_out_of_network("99", "")
    assert is_out_of_network(12, "OON")
    assert not is_out_of_network(8, "DenteMax")
    assert is_ungeocodable_response(
        422,
        {"errors": [{"status": "unprocessable_entity", "detail": "Geocoding 00000 returned no results"}]},
    )
    assert not is_ungeocodable_response(422, {"errors": [{"detail": "Something else"}]})
    assert not is_ungeocodable_response(400, {"errors": [{"detail": "Geocoding 00000 returned no results"}]})


def test_parse_search_response_detects_practice_and_access_point_caps():
    uncapped = parse_search_response(
        {"meta": {"total_practices": 2}, "data": [_practice("p1", 0.0, ap_count=2), _practice("p2", 1.5, ap_count=3)]}
    )
    assert not uncapped.is_capped
    assert uncapped.total_practices == 2
    assert uncapped.total_access_points == 5
    assert uncapped.max_distance == 1.5

    practice_capped = parse_search_response(
        {"meta": {"total_practices": 120}, "data": [_practice("p1", 0.0), _practice("p2", 0.75)]}
    )
    assert practice_capped.is_capped
    assert practice_capped.max_distance == 0.75

    ap_capped = parse_search_response(
        {"meta": {"total_practices": 2}, "data": [_practice("p1", 0.0, ap_count=MAX_ACCESS_POINTS)]}
    )
    assert ap_capped.is_capped

    empty = parse_search_response({"meta": None, "data": []})
    assert empty.total_practices == 0 and empty.practices == () and not empty.is_capped


def test_parse_search_response_rejects_unsorted_or_error_payloads():
    with pytest.raises(BeamDirectoryError, match="beam_search_sort_order_invalid"):
        parse_search_response({"meta": {"total_practices": 2}, "data": [_practice("p1", 2.0), _practice("p2", 1.0)]})
    with pytest.raises(BeamDirectoryError, match="beam_search_source_error"):
        parse_search_response({"errors": [{"detail": "boom"}], "data": []})
    with pytest.raises(BeamDirectoryError, match="beam_search_response_incomplete"):
        parse_search_response({"meta": {"total_practices": 3}, "data": []})

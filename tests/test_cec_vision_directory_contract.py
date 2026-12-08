# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Community Eye Care (CEC) contract and payload parser."""

from __future__ import annotations

import json

import pytest

from process.cec_vision_directory_contract import (
    ALLOWED_HOSTS,
    SEARCH_URL,
    CecVisionDirectoryError,
    clean_text,
    format_phone,
    is_enabled_flag,
    normalize_postal_code,
    parse_providersearch_document,
    sanitize_website_url,
    validated_url,
)


def _sample_practice(**overrides):
    practice_map = {
        "practiceName": "Sample Eye Care",
        "streetAddress1": "100 Main St",
        "streetAddress2": "Ste 200",
        "streetCity": "Charlotte",
        "streetState": "NC",
        "streetZip": "28202",
        "phone": "7045550100",
        "url": "www.example-eye.com",
        "optical": True,
        "distance": 0,
    }
    practice_map.update(overrides)
    return practice_map


def _sample_entries():
    return [
        {
            "firstName": "Alice",
            "middleName": "M.",
            "lastName": "Optom",
            "suffix": None,
            "degreeType": "OD",
            "retailChain": False,
            "limitedBenefit": False,
            "onlineProvider": False,
            "practices": [_sample_practice()],
        },
        {
            "firstName": "Retail Optical Chain",
            "middleName": "",
            "lastName": "Optical Only",
            "suffix": "",
            "degreeType": "",
            "retailChain": True,
            "limitedBenefit": True,
            "onlineProvider": False,
            "practices": [
                _sample_practice(
                    practiceName="Retail Optical Center",
                    streetAddress1="200 Market St",
                    streetAddress2=None,
                    streetCity="Austin",
                    streetState="TX",
                    streetZip="78701-1234",
                    phone="15125550199",
                    url=None,
                )
            ],
        },
        {
            "firstName": "Independent Optical",
            "middleName": None,
            "lastName": "Optical Only",
            "suffix": None,
            "degreeType": "",
            "retailChain": False,
            "limitedBenefit": False,
            "onlineProvider": True,
            "practices": [
                _sample_practice(
                    practiceName="Independent Optical Shop",
                    streetCity="Houston",
                    streetState="TX",
                    streetZip=" 7704",
                    phone="7135550101",
                    url="https://optical.example.com/store",
                )
            ],
        },
    ]


def test_validated_url_allows_only_https_cec_host():
    assert validated_url(SEARCH_URL) == SEARCH_URL
    for bad_url in (
        "",
        "http://secure.communityeyecare.net/api/providersearch",
        "https://example.com/api/providersearch",
        "https://user:pass@secure.communityeyecare.net/api/providersearch",
        "https://secure.communityeyecare.net/api/providersearch#frag",
    ):
        with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_url_invalid"):
            validated_url(bad_url, allowed_hosts=ALLOWED_HOSTS)


def test_scalar_helpers_clean_and_reject_invalid_types():
    assert clean_text({"a": "  Hello\x00  World  "}, "a") == "Hello World"
    assert clean_text({"a": None}, "a") == ""
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_text_invalid"):
        clean_text({"a": 123}, "a")

    assert is_enabled_flag({"flag": True}, "flag") is True
    assert is_enabled_flag({"flag": None}, "flag") is False
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_flag_invalid"):
        is_enabled_flag({"flag": "true"}, "flag")

    assert normalize_postal_code("28202") == ("28202", False)
    assert normalize_postal_code("28202-1234") == ("28202-1234", False)
    assert normalize_postal_code(" 7704") == ("7704", True)
    assert normalize_postal_code("") == ("", False)

    assert format_phone("7045550100") == "(704) 555-0100"
    assert format_phone("1-704-555-0100") == "(704) 555-0100"
    assert format_phone("555-0100") == "555-0100"

    assert sanitize_website_url("www.example.com") == "https://www.example.com"
    assert sanitize_website_url("https://example.com/a") == "https://example.com/a"
    assert sanitize_website_url("not a url") == ""
    assert sanitize_website_url("localhost") == ""


def test_parse_providersearch_document_validates_and_counts():
    raw_bytes = json.dumps(_sample_entries()).encode("utf-8")
    parsed = parse_providersearch_document(raw_bytes, min_jurisdictions=2)
    assert len(parsed.entries) == 3
    assert parsed.clinician_entry_count == 1
    assert parsed.retail_chain_entry_count == 1
    assert parsed.optical_only_entry_count == 1
    assert parsed.limited_benefit_entry_count == 1
    assert parsed.online_provider_entry_count == 1
    assert parsed.total_practice_count == 3
    assert parsed.malformed_postal_count == 1
    assert parsed.distinct_states == ("NC", "TX")
    assert parsed.entries[0].practices[0].website_url == "https://www.example-eye.com"
    assert parsed.entries[1].practices[0].phone == "(512) 555-0199"
    assert parsed.entries[2].practices[0].postal_code == "7704"


def test_parse_providersearch_document_fails_closed_on_invalid_shapes():
    for bad_bytes, match in (
        (b"", "cec_vision_directory_response_empty"),
        (b"<html>not found</html>", "cec_vision_directory_response_not_json"),
        (b"{}", "cec_vision_directory_response_empty"),
        (b"[]", "cec_vision_directory_response_empty"),
        (b"[NaN]", "cec_vision_directory_nonfinite_json"),
    ):
        with pytest.raises(CecVisionDirectoryError, match=match):
            parse_providersearch_document(bad_bytes, min_jurisdictions=1)

    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_jurisdictions_incomplete"):
        parse_providersearch_document(json.dumps(_sample_entries()).encode("utf-8"), min_jurisdictions=5)

    clinician_only_entries = [_sample_entries()[0]]
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_coverage_incomplete"):
        parse_providersearch_document(json.dumps(clinician_only_entries).encode("utf-8"), min_jurisdictions=1)

    bad_state = _sample_entries()
    bad_state[0]["practices"][0]["streetState"] = "North Carolina"
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_address_invalid"):
        parse_providersearch_document(json.dumps(bad_state).encode("utf-8"), min_jurisdictions=1)

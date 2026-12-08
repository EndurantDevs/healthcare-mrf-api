# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Zelis network catalog, URL encoding, headers, and payload parsing."""

from __future__ import annotations

import json

import pytest

from process.zelis_directory_contract import (
    ACCEPT_HEADER,
    ADAPTER_ID,
    BROWSER_USER_AGENT,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    NETWORK_SPECS,
    ORG_NAME,
    ORIGIN_URL,
    OWNER_ID,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
    PREFIX,
    REFERER_URL,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    ZelisDirectoryError,
    build_counties_url,
    build_network_info_url,
    build_search_url,
    build_specialties_url,
    build_states_url,
    network_spec_for_slug,
    parse_counties_response,
    parse_search_response,
    parse_states_response,
    validated_url,
    zelis_request_headers,
)


def test_constants_and_twelve_official_networks() -> None:
    """Verify exact Zelis adapter identity and all 12 official public networks."""
    assert OWNER_ID == "zelis"
    assert SOURCE_ID == "zelis-directory"
    assert ENTRY_ID == "zelis-provider-directory"
    assert ORG_NAME == "Zelis"
    assert PREFIX == "zelis_directory"
    assert URN == "zelis"
    assert ADAPTER_ID == "zelis-directory-json-v1"
    assert TRANSPORT == "zelis_directory_json"
    assert ENDPOINT_SCOPE == "https://providerdirectoryapi.ns.zelis.com"
    assert PAYER_ORG_ID == "zelis-payer"
    assert PAYER_ORG_NAME == "Zelis"
    assert RESOURCE_TYPES == (
        "Location",
        "Organization",
        "OrganizationAffiliation",
        "Practitioner",
        "PractitionerRole",
    )

    assert len(NETWORK_SPECS) == 12
    expected_entries = [
        (1, 8, "medical", "zelis-network-4most-medical", "Zelis 4MOST Medical Primary"),
        (3, 8, "dental", "zelis-network-4most-dental", "Zelis 4MOST Dental Primary"),
        (5, 8, "medical", "zelis-network-4most-workcomp", "Zelis 4MOST Workers Compensation"),
        (3006, 8, "medical", "zelis-network-hfn-20-ppo", "Zelis HFN 20 PPO"),
        (3009, 8, "medical", "zelis-network-hfn-platinum-ppo", "Zelis HFN Platinum PPO"),
        (3005, 8, "medical", "zelis-network-hfn-chc-work", "Zelis HFN CHC Work"),
        (3011, 8, "medical", "zelis-network-hfn20-chc-elite", "Zelis HFN20 CHC Elite"),
        (3012, 8, "medical", "zelis-network-hfn20-chc-premier", "Zelis HFN20 CHC Premier"),
        (3013, 8, "medical", "zelis-network-hfn-id-ppo", "Zelis HFN ID PPO"),
        (3007, 8, "medical", "zelis-network-ppoplus", "Zelis PPOPlus"),
        (6, 10, "dental", "zelis-network-maverest-dental", "Zelis Maverest Dental"),
        (11, 13, "dental", "zelis-network-qualident-dental", "Zelis Qualident Dental"),
    ]
    actual_entries = [
        (spec.network_id, spec.system_id, spec.kind, spec.network_org_id, spec.display_name) for spec in NETWORK_SPECS
    ]
    assert actual_entries == expected_entries


def test_search_url_encoding_x_placeholders_and_faciltitysearch_spelling() -> None:
    """Verify literal X placeholders, 0 mileage, URL encoding, and upstream faciltitysearch typo."""
    med_spec = network_spec_for_slug("4most-medical")
    dental_spec = network_spec_for_slug("4most-dental")

    assert build_states_url() == "https://providerdirectoryapi.ns.zelis.com/api/state/GetStateShortName/"
    assert build_counties_url(5) == "https://providerdirectoryapi.ns.zelis.com/api/state/GetCounties/5"
    assert (
        build_network_info_url(med_spec) == "https://providerdirectoryapi.ns.zelis.com/api/directory/getnetworkinfo/1/8"
    )
    assert (
        build_specialties_url(med_spec, "facility")
        == "https://providerdirectoryapi.ns.zelis.com/api/directory/getfacilitytypes/1/8"
    )
    assert (
        build_specialties_url(dental_spec, "dentist")
        == "https://providerdirectoryapi.ns.zelis.com/api/directory/getdentistspecialties/3/8"
    )

    physician_url = build_search_url(med_spec, "physician", "CA")
    assert physician_url == (
        "https://providerdirectoryapi.ns.zelis.com/api/directory/providersearch/location/1/8/CA/X/X/X/X/X/X/X/0"
    )

    facility_url = build_search_url(med_spec, "facility", "CA", county="LOS ANGELES", name_prefix="AB")
    assert "/api/directory/faciltitysearch/location/" in facility_url
    assert facility_url == (
        "https://providerdirectoryapi.ns.zelis.com/api/directory/faciltitysearch/location/"
        "1/8/CA/LOS%20ANGELES/X/X/AB/X/X/X/0"
    )

    hospital_url = build_search_url(med_spec, "hospital", "NY", county="NEW YORK", specialty="ACUTE CARE")
    assert hospital_url == (
        "https://providerdirectoryapi.ns.zelis.com/api/directory/hospitalsearch/location/"
        "1/8/NY/NEW%20YORK/X/X/X/X/ACUTE%20CARE/X/0"
    )

    dentist_url = build_search_url(dental_spec, "dentist", "TX", county="HARRIS", name_prefix="S")
    assert dentist_url == (
        "https://providerdirectoryapi.ns.zelis.com/api/directory/dentistsearch/location/3/8/TX/HARRIS/X/X/S/X/X/X/0"
    )

    with pytest.raises(ZelisDirectoryError, match="zelis_directory_search_kind_invalid"):
        build_search_url(dental_spec, "physician", "TX")
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_search_kind_invalid"):
        build_search_url(med_spec, "dentist", "TX")
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_url_invalid"):
        validated_url("https://example.invalid/api/state/GetStateShortName/")
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_url_invalid"):
        validated_url("http://providerdirectoryapi.ns.zelis.com/api/state/GetStateShortName/")


def test_required_request_headers() -> None:
    """Verify all mandatory browser and origin headers required to avoid HTTP 403."""
    headers_by_name = zelis_request_headers()
    assert headers_by_name["User-Agent"] == BROWSER_USER_AGENT
    assert headers_by_name["Origin"] == ORIGIN_URL
    assert headers_by_name["Referer"] == REFERER_URL
    assert headers_by_name["Accept"] == ACCEPT_HEADER


def test_parse_states_and_counties_responses() -> None:
    """Verify trailing-space trimming and deduplication for state and county endpoints."""
    states = parse_states_response(
        json.dumps(
            [{"stateID": "2", "states": "CA        "}, {"stateID": 2, "states": "CA"}, {"stateID": 1, "states": "AK"}]
        ).encode("utf-8")
    )
    assert [(st.state_id, st.state_code) for st in states] == [(1, "AK"), (2, "CA")]

    for invalid_id in (5.9, True, False, 0, -3, "5.9", "abc", None):
        with pytest.raises(ZelisDirectoryError, match="zelis_directory_state_id_invalid"):
            parse_states_response(json.dumps([{"stateID": invalid_id, "states": "CA"}]).encode("utf-8"))

    with pytest.raises(ZelisDirectoryError, match="zelis_directory_state_id_conflict"):
        parse_states_response(json.dumps([{"stateID": 5, "states": "CA"}, {"stateID": 5, "states": "NV"}]).encode())
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_state_id_conflict"):
        parse_states_response(json.dumps([{"stateID": 5, "states": "CA"}, {"stateID": 6, "states": "CA"}]).encode())

    counties_from_objs = parse_counties_response(
        json.dumps([{"county": "SAN DIEGO   "}, {"county": "ALAMEDA  "}, {"county": "alameda"}]).encode("utf-8")
    )
    assert counties_from_objs == ("ALAMEDA", "SAN DIEGO")

    counties_from_strs = parse_counties_response(json.dumps(["KING   ", "PIERCE  "]).encode("utf-8"))
    assert counties_from_strs == ("KING", "PIERCE")


def test_parse_trimmed_provider_search_entries() -> None:
    """Verify trailing-space trimming, live typo field extraction, and strict JSON checks."""
    raw_bytes = json.dumps(
        [
            {
                "providername": "JANE DOE, MD   ",
                "providerfirstname": "JANE   ",
                "providerlastname": "DOE  ",
                "provideraddress": "100 MAIN ST   ",
                "providercity": "AUSTIN  ",
                "providerstate": "tx ",
                "providerzip": "787011234 ",
                "providerphone": "5125550199  ",
                "providertype": "Family Medicine   ",
                "providergender": "Female ",
                "providerlanguages": "English, Spanish  ",
                "provideracceptnewpatients": "Y ",
                "providertelemedicine": "Yes ",
                "providerlicensenumber": "TX-12345  ",
                "providercertifications": "ABFM  ",
                "providergroupaffilications": "Austin Medical Group  ",
                "providerhospitalaffilications": "Central General Hospital  ",
                "providercounty": "TRAVIS  ",
                "providerlatitude": "30.2672  ",
                "providerlongitude": "-97.7431  ",
                "provideremail": "jane.doe@example.org  ",
            }
        ]
    ).encode("utf-8")
    parsed_entries = parse_search_response(raw_bytes)
    assert len(parsed_entries) == 1
    entry = parsed_entries[0]
    assert entry.provider_name == "JANE DOE, MD"
    assert entry.first_name == "JANE"
    assert entry.last_name == "DOE"
    assert entry.state == "TX"
    assert entry.zip_code == "78701-1234"
    assert entry.phone == "(512) 555-0199"
    assert entry.group_affiliations == "Austin Medical Group"
    assert entry.hospital_affiliations == "Central General Hospital"
    assert entry.county == "TRAVIS"
    assert entry.email == "jane.doe@example.org"
    assert parse_search_response(b"[]") == []
    assert parse_search_response(b"null") == []
    with pytest.raises(ZelisDirectoryError, match="zelis_directory_nonfinite_json"):
        parse_search_response(b'[{"providerlatitude": NaN}]')

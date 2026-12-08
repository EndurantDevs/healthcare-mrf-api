# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Mississippi Physicians Care Network (MPCN) contract and parsers."""

from __future__ import annotations

import json

import pytest

from process.mpcn_directory_contract import (
    ALLOWED_HOSTS,
    HPN_HOSPITAL_INDEX_URL,
    HPN_PHYSICIAN_INDEX_URL,
    NETWORK_ANCILLARY_ID,
    NETWORK_FULL_ID,
    NETWORK_HPN_ID,
    MpcnDirectoryError,
    clean_text_field,
    format_phone,
    mpcn_providers_url,
    normalize_postal_code,
    parse_hpn_hospital_links,
    parse_hpn_results_html,
    parse_hpn_select_options,
    parse_mpcn_json_slice,
    parse_mpcn_snapshot_bundle,
    validated_url,
)

_SAMPLE_PHYSICIAN_HTML = """
<html><body><table>
<tr>
  <td valign='top' width='5'><img src='/images_regular/not-affiliated.jpg'></td>
  <td valign='top' width='400'><font size=+1><B>Aja&nbsp;Abai, MD</B></font><BR>
    &nbsp;&nbsp;969 Lakeland Dr<br>&nbsp;&nbsp;Jackson, MS&nbsp;&nbsp;39216<br>
    <a href='directions.asp?adr=969+Lakeland+Dr%2C+Jackson%2C+MS&street=969+Lakeland+Dr&city=Jackson&state=MS&zip=39216&nam=Aja%26nbsp%3BAbai%2C+MD'>Driving Directions</a>
  </td>
  <td align='right' valign='top'>Ph: <B>601-200-4644</B><BR>Internal Medicine<br></td>
</tr>
</table></body></html>
"""

_SAMPLE_HOSPITAL_HTML = """
<html><body><table>
<tr>
  <td valign='top' width='5'></td>
  <td valign='top' width='400'><font size=+1><B>Choctaw Regional Medical Center</B></font><BR>
    &nbsp;&nbsp;8613 Highway 12<br>&nbsp;&nbsp;Ackerman, MS&nbsp;&nbsp;39735<br>
    <a href='directions.asp?adr=8613+Highway+12&street=8613+Highway+12&city=Ackerman&state=MS&zip=39735&nam=Choctaw Regional Medical Center'>Driving Directions</a>
  </td>
  <td align='right' valign='top'>Ph: <B>662-285-4400</B><BR></td>
</tr>
</table></body></html>
"""

_SAMPLE_OTHER_HTML = """
<html><body><table>
<tr>
  <td valign='top'><font size=+1><B>Alabama Orthotics & Prosthetics, Inc.</B></font><BR>
    &nbsp;&nbsp;1501 Cliff Gookin Blvd<br>&nbsp;&nbsp;Tupelo, MS&nbsp;&nbsp;38801<br>
    <a href='directions.asp?adr=1501+Cliff+Gookin+Blvd&street=1501+Cliff+Gookin+Blvd&city=Tupelo&state=MS&zip=38801&nam=Alabama Orthotics & Prosthetics, Inc.'>Driving Directions</a>
  </td>
  <td align='right' valign='top'>Ph: <B>662-841-9473</B><br><BR>Durable Medical Equipment</td>
</tr>
</table></body></html>
"""


def _sample_mpcn_practitioners() -> list[dict[str, object]]:
    return [
        {
            "id": 38336,
            "reference": "Abai, Aja , MD",
            "medicalGroup": "St. Dominic Medical Associates",
            "address": "969 Lakeland Dr ",
            "city": "Jackson",
            "state": "MS",
            "zip": "39216",
            "phone": "6012004644",
            "specialtyId": "Internal Medicine",
            "specialtyId2": "Internal Medicine",
            "pracCategory": "Physician (MD,DO)",
        },
        {
            "id": 40504,
            "reference": "Talton, Madison Cochie, AGACNP-BC",
            "medicalGroup": "Select Specialty - Cardiology",
            "address": "5903 Ridgewood Rd",
            "city": "Jackson",
            "state": "  ",
            "zip": "39211",
            "phone": "8888152005",
            "specialtyId": "Family Nurse Practitioner",
            "specialtyId2": None,
            "pracCategory": None,
        },
    ]


def _sample_mpcn_facilities() -> list[dict[str, object]]:
    return [
        {
            "id": 2321,
            "reference": "360 Total Rehab",
            "medicalGroup": "360 Total Rehab",
            "address": "78 Hospital Rd ",
            "city": "Macon",
            "state": "MS",
            "zip": "39341",
            "phone": "6627264231",
            "specialtyId": "Physical Therapy, Rehab Services",
            "specialtyId2": "Outpatient Therapy Services",
            "pracCategory": "ANCILLARY",
        },
        {
            "id": 9100,
            "reference": "Choctaw Regional Medical Center",
            "medicalGroup": "Choctaw Regional Medical Center",
            "address": "8613 Highway 12",
            "city": "Ackerman",
            "state": "MS",
            "zip": "39735",
            "phone": "6622854400",
            "specialtyId": "Hospital",
            "specialtyId2": None,
            "pracCategory": "HOSPITAL",
        },
    ]


def test_validated_url_allows_only_https_mpcn_and_hpn_hosts():
    assert validated_url(mpcn_providers_url(0, 0)) == mpcn_providers_url(0, 0)
    assert validated_url(HPN_PHYSICIAN_INDEX_URL) == HPN_PHYSICIAN_INDEX_URL
    assert validated_url(HPN_HOSPITAL_INDEX_URL) == HPN_HOSPITAL_INDEX_URL
    for bad_url in (
        "",
        "http://mpcn-ms.com/mpcn.php",
        "https://example.com/mpcn.php",
        "https://user:pass@mpcn-ms.com/mpcn.php",
        "https://www.firstchoicempcnhpn.com/other.asp#frag",
    ):
        with pytest.raises(MpcnDirectoryError, match="mpcn_directory_url_invalid"):
            validated_url(bad_url, allowed_hosts=ALLOWED_HOSTS)


def test_scalar_helpers_clean_and_reject_invalid_types():
    assert clean_text_field({"a": "  Hello\x00\xa0World  "}, "a") == "Hello World"
    assert clean_text_field({"a": None}, "a") == ""
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_text_invalid"):
        clean_text_field({"a": 42}, "a")

    assert normalize_postal_code("39216") == ("39216", False)
    assert normalize_postal_code("39216-1234") == ("39216-1234", False)
    assert normalize_postal_code(" 3921") == ("3921", True)
    assert normalize_postal_code("") == ("", False)

    assert format_phone("6012004644") == "(601) 200-4644"
    assert format_phone("1-601-200-4644") == "(601) 200-4644"
    assert format_phone("555-0100") == "555-0100"


def test_parse_mpcn_json_slice_handles_blank_state_and_dedupes_specialties():
    raw_bytes = json.dumps(_sample_mpcn_practitioners()).encode("utf-8")
    parsed = parse_mpcn_json_slice(raw_bytes, network_org_id=NETWORK_FULL_ID, search_type=0)
    assert len(parsed) == 2
    assert parsed[0].upstream_id == "38336"
    assert parsed[0].specialties == ("Internal Medicine",)
    assert parsed[0].phone == "(601) 200-4644"
    assert parsed[0].address == "969 Lakeland Dr"
    assert parsed[1].state == ""
    assert parsed[1].prac_category == ""


def test_parse_mpcn_json_slice_fails_closed_on_invalid_shapes():
    for bad_bytes, match in (
        (b"", "mpcn_directory_response_empty"),
        (b"<html>error</html>", "mpcn_directory_response_not_json"),
        (b"{}", "mpcn_directory_response_empty"),
        (b"[]", "mpcn_directory_response_empty"),
        (b"[NaN]", "mpcn_directory_nonfinite_json"),
    ):
        with pytest.raises(MpcnDirectoryError, match=match):
            parse_mpcn_json_slice(bad_bytes, network_org_id=NETWORK_FULL_ID, search_type=0)

    bad_state = _sample_mpcn_practitioners()
    bad_state[0]["state"] = "Mississippi"
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_state_invalid"):
        parse_mpcn_json_slice(json.dumps(bad_state).encode("utf-8"), network_org_id=NETWORK_FULL_ID, search_type=0)


def test_hpn_select_hospital_links_and_results_parsers():
    select_html = (
        "<select name = 'sp'><option>Internal Medicine</option>"
        "<option>Allergy &amp; Immunology</option><option selected>-- All --</option></select>"
    )
    assert parse_hpn_select_options(select_html, "sp") == ("Internal Medicine", "Allergy & Immunology")

    hosp_index_html = (
        "<a href='hospital.asp?db=fcub&t=ci&t2=y&complete=true&sr=Ackerman'>Ackerman</A> | "
        "<a href='hospital.asp?db=fcub&t=ci&t2=y&complete=true&sr=Bay+Springs'>Bay Springs</A>"
    )
    assert parse_hpn_hospital_links(hosp_index_html) == (
        "https://www.firstchoicempcnhpn.com/hospital.asp?db=fcub&t=ci&t2=y&complete=true&sr=Ackerman",
        "https://www.firstchoicempcnhpn.com/hospital.asp?db=fcub&t=ci&t2=y&complete=true&sr=Bay+Springs",
    )

    phys_entries = parse_hpn_results_html(_SAMPLE_PHYSICIAN_HTML, search_kind="practitioner")
    assert len(phys_entries) == 1
    assert phys_entries[0].network_org_id == NETWORK_HPN_ID
    assert phys_entries[0].raw_display_name == "Aja&nbsp;Abai, MD"
    assert phys_entries[0].reference_name == "Aja Abai, MD"
    assert phys_entries[0].phone == "(601) 200-4644"
    assert phys_entries[0].specialties == ("Internal Medicine",)

    hosp_entries = parse_hpn_results_html(_SAMPLE_HOSPITAL_HTML, search_kind="hospital")
    assert len(hosp_entries) == 1
    assert hosp_entries[0].prac_category == "HOSPITAL"
    assert hosp_entries[0].city == "Ackerman"

    other_entries = parse_hpn_results_html(_SAMPLE_OTHER_HTML, search_kind="other")
    assert len(other_entries) == 1
    assert other_entries[0].reference_name == "Alabama Orthotics & Prosthetics, Inc."
    assert other_entries[0].specialties == ("Durable Medical Equipment",)

    empty_entries = parse_hpn_results_html(
        "<html><body>No Providers were found using the search criteria.</body></html>",
        search_kind="other",
    )
    assert empty_entries == ()


def test_hpn_parsers_handle_unclosed_options_amp_hrefs_and_reject_unrecognized_pages():
    unclosed_select_html = (
        "<select name='sp'><option>Internal Medicine"
        "<option value='Cardiology'>Cardiology (Adult)"
        "<option>-- All --"
        "<option>Pediatrics</select>"
    )
    assert parse_hpn_select_options(unclosed_select_html, "sp") == (
        "Internal Medicine",
        "Cardiology",
        "Pediatrics",
    )

    amp_href_html = """
    <html><body><table>
    <tr>
      <td><font size=+1><B>Smith &amp; Associates Clinic</B></font><BR>
        <a href="directions.asp?adr=100+Main+St&amp;street=100+Main+St+Ste+%234&amp;city=Jackson&amp;state=MS&amp;zip=39216&amp;nam=Smith+%26+Associates+Clinic">Driving Directions</a>
      </td>
      <td>Ph: <B>601-555-0199</B><BR>Urgent Care<br></td>
    </tr>
    </table></body></html>
    """
    entries = parse_hpn_results_html(amp_href_html, search_kind="other")
    assert len(entries) == 1
    assert entries[0].address == "100 Main St Ste #4"
    assert entries[0].city == "Jackson"
    assert entries[0].state == "MS"
    assert entries[0].postal_code == "39216"
    assert entries[0].reference_name == "Smith & Associates Clinic"

    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_hpn_results_unrecognized"):
        parse_hpn_results_html("<html><body>Service Unavailable</body></html>", search_kind="practitioner")


def test_parse_mpcn_snapshot_bundle_enforces_completeness():
    snapshot_by_key = {
        "mpcn_slices": {
            "full_practitioners": json.dumps(_sample_mpcn_practitioners()),
            "full_facilities": json.dumps(_sample_mpcn_facilities()),
            "ancillary_practitioners": json.dumps(_sample_mpcn_practitioners()[:1]),
            "ancillary_facilities": json.dumps(_sample_mpcn_facilities()[:1]),
        },
        "hpn_physicians": [{"specialty": "Internal Medicine", "html": _SAMPLE_PHYSICIAN_HTML}],
        "hpn_hospitals": [{"url": HPN_HOSPITAL_INDEX_URL, "html": _SAMPLE_HOSPITAL_HTML}],
        "hpn_other": [{"city": "Tupelo", "html": _SAMPLE_OTHER_HTML}],
    }
    parsed = parse_mpcn_snapshot_bundle(
        snapshot_by_key, min_full_practitioners=2, min_full_facilities=2, min_hpn_entries=3
    )
    assert parsed.counts_by_slice["full_practitioners"] == 2
    assert parsed.counts_by_slice["ancillary_facilities"] == 1
    assert parsed.counts_by_slice["hpn_other"] == 1
    assert parsed.distinct_states == ("MS",)
    assert {entry.network_org_id for entry in parsed.entries} == {
        NETWORK_FULL_ID,
        NETWORK_ANCILLARY_ID,
        NETWORK_HPN_ID,
    }

    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_coverage_incomplete"):
        parse_mpcn_snapshot_bundle(snapshot_by_key, min_full_practitioners=10, min_full_facilities=1, min_hpn_entries=1)

    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_hpn_coverage_incomplete"):
        parse_mpcn_snapshot_bundle(snapshot_by_key, min_full_practitioners=1, min_full_facilities=1, min_hpn_entries=10)

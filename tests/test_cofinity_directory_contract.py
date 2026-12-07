# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Cofinity HTML parsers, query contracts, and strict fail-closed validation."""

import pytest

from process.cofinity_directory_contract import (
    CLIENT_SPECIFIC_CODE,
    LOCATION_TYPE_PHYSICAL,
    NETWORK_ID,
    CofinityDirectoryError,
    CofinitySearchSlice,
    CofinitySessionExpired,
    build_base_network_search,
    build_paging_body,
    build_slice_search_body,
    build_zip_probe_search_body,
    extract_forgery_value,
    make_slice_key,
    parse_composite_key,
    parse_detail_html,
    parse_search_result_html,
    split_comma_list,
    validate_counties_response,
    validate_states_response,
)

_SAMPLE_FORGERY = "alpha1234567890_header,beta1234567890_body"

_SAMPLE_SEARCH_HTML = f"""
<html><head><title>\r\nSearch results\r\n</title></head><body>
<input type="hidden" id="forgeryToken" value="{_SAMPLE_FORGERY}" />
<input id="SortField" name="SortField" type="hidden" value="LastName" />
<input id="PageCount" name="PageCount" type="hidden" value="1" />
<input id="PageSize" name="PageSize" type="hidden" value="20" />
<input id="CurrentPageIndex" name="CurrentPageIndex" type="hidden" value="0" />
<input id="ProviderCount" name="ProviderCount" type="hidden" value="3" />
<div class='panel  panelBodyStyle'>
  <div class='panel-heading'>
    <h3>
      <a onclick="ShowHideDetails('1000001_2000001_300000001','ExtendedProviderInfo','false','' );"
         aria-label="Details about Doe  Jane Marie " href="javascript:void(0);">Doe  Jane Marie </a>
    </h3>
  </div>
  <div id=1000001_2000001_300000001 class='panel-body resultProviderBody'>
    <div class="disclaimer col-md-3">
      <div style="font-weight:bold">Oak Clinic</div>
      <div style="font-weight:bold">100 Main St</div>
      <div style="font-weight:bold;white-space:pre-line;">Ste 200
SPRINGFIELD, MI 48101-1000</div>
    </div>
    <div class="disclaimer col-md-3">
      <div style="font-weight:bold">555-010-1000</div>
      <div style="font-weight:bold">Specialty Type : Internal Medicine, Family Medicine</div>
      <div style="font-weight:bold">Primary Care Provider: Yes</div>
    </div>
    <div class="disclaimer col-md-3">
      <input onchange="CompareProviders('1000001_2000001_300000001' , 'Doe  Jane Marie ' , '1' , '1');" />
    </div>
  </div>
</div>
<div class='panel  panelBodyStyle'>
  <div class='panel-heading'>
    <h3>
      <a onclick="ShowHideDetails('1000002_2000002_300000002','ExtendedProviderInfo','false','virtual' );"
         aria-label="Details about Roe  Alex " href="javascript:void(0);">Roe  Alex </a>
    </h3>
  </div>
  <div id=1000002_2000002_300000002 class='panel-body resultProviderBody'>
    <div class="disclaimer col-md-3">
      <div style="font-weight:bold">Telehealth Group</div>
      <div style="font-weight:bold">Virtual Office</div>
    </div>
    <div class="disclaimer col-md-3">
      <div style="font-weight:bold">555-010-2000</div>
      <div style="font-weight:bold">Specialty Type : Clinical Social Work</div>
      <div style="font-weight:bold">Focus Type : Telemedicine</div>
      <div style="font-weight:bold">Primary Care Provider: No</div>
      <div style="font-weight:bold">Virtual Care Type: Behavioral Health Services Telehealth</div>
    </div>
    <div class="disclaimer col-md-3">
      <input onchange="CompareProviders('1000002_2000002_300000002' , 'Roe  Alex ' , '1' , '1');" />
    </div>
  </div>
</div>
<div class='panel  panelBodyStyle'>
  <div class='panel-heading'>
    <h3>
      <a onclick="ShowHideDetails('1000003_2000003_300000003','ExtendedProviderInfo','false','' );"
         aria-label="Details about Pinewood General Hospital"
         href="javascript:void(0);">Pinewood General Hospital</a>
    </h3>
  </div>
  <div id=1000003_2000003_300000003 class='panel-body resultProviderBody'>
    <div class="disclaimer col-md-3">
      <div style="font-weight:bold">200 Pine Ave</div>
      <div style="font-weight:bold">LANSING, MI 48901</div>
    </div>
    <div class="disclaimer col-md-3">
      <div style="font-weight:bold">555-010-3000</div>
      <div style="font-weight:bold">Specialty Type : General Acute Care Hospital</div>
      <div style="font-weight:bold">Primary Care Provider: No</div>
    </div>
    <div class="disclaimer col-md-3">
      <input onchange="CompareProviders('1000003_2000003_300000003' , 'Pinewood General Hospital' , '2' , '2');" />
    </div>
  </div>
</div>
</body></html>
"""

_SAMPLE_DETAIL_HTML = """
<div id="showpanel1000001_2000001_300000001">
  <script>var ignored = "<h3>NOT ACCEPTING NEW PATIENTS</h3>";</script >
  <h3>ACCEPTING NEW PATIENTS</h3>
  <table>
    <tr><th><b>Provider Type</b></th><td>Physician</td></tr>
    <tr><th><b>Specialty Type/Service Type</b></th><td>Internal Medicine, Family Medicine</td></tr>
    <tr><th><b>Essential Community Providers</b></th><td>No</td></tr>
    <tr><th><b>Gender</b></th><td>Female</td></tr>
    <tr><th><b>Practice Name</b></th><td>Oak Clinic</td></tr>
    <tr><th><b>Board Certification</b></th><td>American Board of Internal Medicine</td></tr>
    <tr><th><b>Hospital Affiliations</b></th><td>Pinewood General Hospital</td></tr>
    <tr><th><b>Provider number</b></th><td>1000001</td></tr>
    <tr><th><b>National provider identifier (NPI) number:</b></th><td>1234567893</td></tr>
    <tr><th><b>Medical license number</b></th><td>LIC-998811</td></tr>
    <tr><th><b>Address</b></th><td>100 Main St,&nbsp;<br/>Ste 200,&nbsp;<br/>
      SPRINGFIELD,&nbsp;<br/>MI,&nbsp;<br/>48101-1000&nbsp;</td></tr>
    <tr><th><b>County</b></th><td>Washtenaw&nbsp;</td></tr>
    <tr><th><b>Phone</b></th><td>555-010-1000</td></tr>
    <tr><th><b>Fax</b></th><td>555-010-1001</td></tr>
    <tr><th><b>Email address</b></th><td>office@example.org</td></tr>
    <tr><th><b>ADA Accessible</b></th><td>Yes</td></tr>
    <tr><th><b>Other office locations 1</b></th><td></td></tr>
    <tr><th><b>Address</b></th><td>400 Elm St,&nbsp;<br/>ANN ARBOR,&nbsp;<br/>MI,&nbsp;<br/>48104&nbsp;</td></tr>
    <tr><th><b>County</b></th><td>Washtenaw&nbsp;</td></tr>
    <tr><th><b>Phone</b></th><td>555-010-1099</td></tr>
    <tr><th><b>Fax</b></th><td>555-010-1098</td></tr>
  </table>
</div>
"""


def test_query_builders_and_keys():
    """Construct exact Cofinity COFI search, county, paging, and ZIP probe payloads."""
    base_by_key = build_base_network_search()
    assert base_by_key["search"]["NetworkType"]["NetworkId"] == NETWORK_ID
    assert base_by_key["search"]["ClientSpecificCode"] == CLIENT_SPECIFIC_CODE

    search_slice = CofinitySearchSlice(
        slice_key=make_slice_key("mi", "Oakland", LOCATION_TYPE_PHYSICAL),
        state_code="MI",
        county_name="Oakland",
        location_type=LOCATION_TYPE_PHYSICAL,
    )
    assert search_slice.slice_key == "MI|OAKLAND|0"
    slice_body = build_slice_search_body(search_slice)
    assert slice_body["search"]["CountyCodes"] == ["Oakland"]
    assert slice_body["search"]["LocationType"] == LOCATION_TYPE_PHYSICAL
    assert build_paging_body(3, 120, 6)["sortingPagingInfo"]["CurrentPageIndex"] == "3"
    assert build_zip_probe_search_body("48201", 5)["search"]["Zipcode"] == "48201"
    assert parse_composite_key("1000001_2000001_300000001") == ("1000001", "2000001", "300000001")
    with pytest.raises(CofinityDirectoryError, match="cofinity_composite_key_invalid"):
        parse_composite_key("bad-key")


def test_extract_forgery_and_geography_validators():
    """Validate forgery header extraction and GetState/GetCountiesByState payloads."""
    assert extract_forgery_value(_SAMPLE_SEARCH_HTML) == _SAMPLE_FORGERY
    with pytest.raises(CofinityDirectoryError, match="cofinity_forgery_header_missing"):
        extract_forgery_value("<html></html>")

    states = validate_states_response([{"StateCode": "mi"}, {"StateCode": "CO"}, {"StateCode": "MI"}])
    assert states == ("CO", "MI")
    counties = validate_counties_response(
        [{"CountyName": "Wayne", "StateCode": "MI"}, {"CountyName": "Alcona", "StateCode": "MI"}],
        "MI",
    )
    assert counties == ("Alcona", "Wayne")
    with pytest.raises(CofinityDirectoryError, match="cofinity_counties_entry_invalid"):
        validate_counties_response([{"CountyName": "Cook", "StateCode": "IL"}], "MI")


def test_parse_search_result_html_physical_virtual_and_facility():
    """Parse physical clinicians, virtual offices, and facilities without losing fields."""
    page = parse_search_result_html(_SAMPLE_SEARCH_HTML, expected_state="MI")
    assert page.total_records == 3
    assert page.page_count == 1
    assert page.current_page_index == 0
    assert len(page.cards) == 3

    clinician = page.cards[0]
    assert clinician.provider_id == "1000001"
    assert clinician.provider_type_id == "1"
    assert clinician.raw_name == "Doe  Jane Marie "
    assert clinician.practice_name == "Oak Clinic"
    assert clinician.address_line1 == "100 Main St"
    assert clinician.address_line2 == "Ste 200"
    assert clinician.city == "SPRINGFIELD"
    assert clinician.address_state == "MI"
    assert clinician.zip_code == "48101-1000"
    assert clinician.is_pcp is True
    assert clinician.is_virtual is False

    virtual_card = page.cards[1]
    assert virtual_card.is_virtual is True
    assert virtual_card.virtual_check == "virtual"
    assert virtual_card.practice_name == "Telehealth Group"
    assert virtual_card.focus_types == ("Telemedicine",)

    hospital = page.cards[2]
    assert hospital.provider_type_id == "2"
    assert hospital.practice_name == ""
    assert hospital.address_line1 == "200 Pine Ave"
    assert hospital.city == "LANSING"


def test_parse_search_result_detects_session_redirect_and_empty_results():
    """Reject expired redirects, missing ProviderCount, and contradictory pagination; accept valid zero-match HTML."""
    with pytest.raises(CofinitySessionExpired):
        parse_search_result_html('<form id="formNetworkType"></form>', expected_state="MI")
    with pytest.raises(CofinityDirectoryError, match="cofinity_provider_count_missing"):
        parse_search_result_html("<div>0 Matches</div>", expected_state="PR")
    contradictory = _SAMPLE_SEARCH_HTML.replace(
        'id="PageCount" name="PageCount" type="hidden" value="1"',
        'id="PageCount" name="PageCount" type="hidden" value="2"',
    )
    with pytest.raises(CofinityDirectoryError, match="cofinity_pagination_mismatch"):
        parse_search_result_html(contradictory, expected_state="MI")
    empty_html = (
        '<input id="PageCount" type="hidden" value="0" />'
        '<input id="PageSize" type="hidden" value="20" />'
        '<input id="CurrentPageIndex" type="hidden" value="0" />'
        '<input id="ProviderCount" type="hidden" value="0" />'
        "<h2>0 Matches</h2>"
    )
    empty_page = parse_search_result_html(empty_html, expected_state="PR")
    assert empty_page.total_records == 0
    assert empty_page.cards == ()
    assert split_comma_list("Internal Medicine, Endocrinology, Diabetes and Metabolism") == (
        "Internal Medicine",
        "Endocrinology, Diabetes and Metabolism",
    )


def test_parse_detail_html_extracts_npi_and_multiple_locations():
    """Extract authoritative NPI, banner status, license, and both current and other office locations."""
    detail = parse_detail_html(_SAMPLE_DETAIL_HTML, expected_provider_id="1000001")
    assert detail.npi == "1234567893"
    assert detail.gender == "Female"
    assert detail.accepting_new_patients is True
    assert detail.medical_license == "LIC-998811"
    assert detail.board_certifications == ("American Board of Internal Medicine",)
    assert len(detail.locations) == 2
    assert detail.locations[0].county == "Washtenaw"
    assert detail.locations[0].fax == "555-010-1001"
    assert detail.locations[0].ada_accessible == "Yes"
    assert detail.locations[1].city == "ANN ARBOR"

    with pytest.raises(CofinityDirectoryError, match="cofinity_detail_provider_mismatch"):
        parse_detail_html(_SAMPLE_DETAIL_HTML, expected_provider_id="9999999")


def test_parse_detail_unescaped_angle_bracket():
    """Preserve unescaped < tokens before closing tags without swallowing the next table row."""
    from process.first_health_directory_contract import parse_detail_html as parse_first_health_detail

    malformed_html = """
    <h3>Accepting New Patients <clinic</h3>
    <table><tbody>
      <tr><th><b>Practice Name</b></th><td>River Bend Counseling &amp; Care <LLC\r\n</td></tr>
    </tbody></table>
    <table><tbody>
      <tr><th><b>Provider number</b></th><td>1000001</td></tr>
      <tr><th><b>Medical license number</b></th><td>LIC-1 <script\r\n</td></tr>
      <tr><th><b>National provider identifier (NPI) number:</b></th><td>1234567893</td></tr>
      <tr><th><b>Gender</b></th><td>Female<title\r\n</td></tr>
    </tbody></table>
    <script>var ignored = "<tr><th>Provider number</th><td>9999999</td></tr>";</script>
    """
    detail = parse_detail_html(malformed_html, expected_provider_id="1000001")
    assert detail.accepting_new_patients is True
    assert detail.practice_name == "River Bend Counseling & Care <LLC"
    assert detail.medical_license == "LIC-1 <script"
    assert detail.npi == "1234567893"
    assert detail.gender == "Female<title"
    fh_detail = parse_first_health_detail(malformed_html, expected_provider_id="1000001")
    assert fh_detail.provider_id == "1000001"
    assert fh_detail.practice_name == "River Bend Counseling & Care <LLC"


def test_parse_detail_implicit_cell_close():
    """Close th/td cells implicitly on enclosing table tags and at EOF when end tags are omitted."""
    implicit_html = """
    <table><tbody>
      <tr><th>Practice Name<td>North Valley Group <LLC\r\n</tr>
      <tr><th>Provider number</th><td>1000001</tr>
      <tr><th>National provider identifier (NPI) number:</th><td>1234567893
    """
    detail = parse_detail_html(implicit_html, expected_provider_id="1000001")
    assert detail.provider_id == "1000001"
    assert detail.practice_name == "North Valley Group <LLC"
    assert detail.npi == "1234567893"
    with pytest.raises(CofinitySessionExpired):
        parse_detail_html('"SelectNetworkType"', expected_provider_id="1000001")
    with pytest.raises(CofinitySessionExpired):
        parse_detail_html(
            '{"error":"An error occurred while processing your request."}', expected_provider_id="1000001"
        )

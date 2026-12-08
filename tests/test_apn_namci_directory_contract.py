# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for APN (NAMCI) HTML contract parsing, URL validation, and adaptive slicing."""

from __future__ import annotations

from urllib.parse import parse_qs, urlsplit

import pytest

from process.apn_namci_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    NETWORK_CODE,
    NETWORK_ORG_ID,
    ORG_NAME,
    OWNER_ID,
    PAYER_ORG_ID,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    ApnNamciDirectoryError,
    NamciSearchSlice,
    build_profile_url,
    build_search_url,
    child_slices_for,
    clean_html_text,
    format_phone,
    initial_slices_for_form,
    parse_city_state_zip,
    parse_profile_html,
    parse_search_form,
    parse_search_results_html,
    validated_url,
)

SAMPLE_PROVIDER_FORM_HTML = """
<html><body>
<form action="/find-provider" method="get">
  <select id="providersearch_search_specialty" name="providersearch_search_specialty">
    <option value=""></option>
    <option value="9">Emergency Medicine</option>
    <option value="11">Family Practice</option>
    <option value="9">Emergency Medicine</option>
  </select>
  <select id="providersearch_search_state" name="providersearch_search_state">
    <option value=""></option>
    <option value="AL">AL</option>
    <option value="TN">TN</option>
  </select>
  <select id="providersearch_search_county" name="providersearch_search_county">
    <option value=""></option>
    <option value="Madison">Madison</option>
    <option value="Jefferson">Jefferson</option>
  </select>
  <input type="hidden" name="option" value="com_providersearch" />
  <input type="hidden" name="view" value="providersearchresults" />
  <input type="hidden" name="Itemid" value="167" />
</form>
</body></html>
"""

SAMPLE_FACILITY_FORM_HTML = """
<html><body>
<form action="/find-facility" method="get">
  <select id="facilitysearch_search_specialty" name="facilitysearch_search_specialty">
    <option value=""></option>
    <option value="47">Hospital</option>
    <option value="58">Anesthesiology</option>
  </select>
  <select id="facilitysearch_search_state" name="facilitysearch_search_state">
    <option value=""></option>
    <option value="AL">AL</option>
    <option value="GA">GA</option>
  </select>
  <select id="facilitysearch_search_county" name="facilitysearch_search_county">
    <option value=""></option>
    <option value="Madison">Madison</option>
  </select>
  <input type="hidden" name="option" value="com_providersearch" />
  <input type="hidden" name="view" value="facilitysearchresults" />
  <input type="hidden" name="Itemid" value="168" />
</form>
</body></html>
"""

SAMPLE_PROVIDER_RESULTS_HTML = """
<div class="providersearch_search_results com_providersearch">
<table id="com_providersearch_search_results_table" class="display">
  <thead><tr><th>Name</th><th>Practice Name</th><th>Location</th><th>Specialty</th></tr></thead>
  <tbody>
    <tr>
      <td><a href="/find-provider?view=providerprofile&amp;provider_id=1001">Jane A. Example, DO</a></td>
      <td>Valley Care Clinic LLC</td>
      <td>Huntsville,&nbspAL&nbsp35801<br />Madison,&nbspAL&nbsp35758</td>
      <td>Emergency Medicine</td>
    </tr>
    <tr>
      <td><a href="/find-provider?view=providerprofile&amp;provider_id=1002">Robert T. Sample, CRNP</a></td>
      <td>North Ridge Family Care</td>
      <td>Decatur,&nbspAL&nbsp35601</td>
      <td>CRNP/Family Practice</td>
    </tr>
  </tbody>
</table>
</div>
"""

SAMPLE_FACILITY_RESULTS_HTML = """
<div class="facilitysearch_search_results com_providersearch">
<table id="com_providersearch_search_results_table" class="display">
  <thead><tr><th>Facility Name</th><th>Location</th><th>Specialty</th></tr></thead>
  <tbody>
    <tr>
      <td><a href="/find-facility?view=facilityprofile&amp;provider_id=5001">North Valley Regional Hospital</a></td>
      <td>Huntsville,&nbspAL&nbsp35801</td>
      <td>Hospital</td>
    </tr>
    <tr>
      <td><a href="/find-facility?view=facilityprofile&amp;facility_id=5002">Riverbend Imaging Center</a></td>
      <td>Athens,&nbspAL&nbsp35611</td>
      <td>Diagnostic Radiology</td>
    </tr>
    <tr>
      <td>Inline Urgent Care Clinic</td>
      <td>Madison,&nbspAL&nbsp35758</td>
      <td>Urgent Care</td>
    </tr>
  </tbody>
</table>
</div>
"""

SAMPLE_PROVIDER_PROFILE_HTML = """
<div class="com_providersearch_profile com_providersearch">
  <div class="provider_profile_name">Jane A. Example, DO</div>
  <div class="provider_profile_blocks">
    <div class="provider_profile_block">
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Practice Name:</span>
        <span class="provider_profile_data">Valley Care Clinic LLC</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Location:</span>
        <span class="provider_profile_data">100 Main Street<br />Suite 200<br />Huntsville, AL 35801</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Phone:</span>
        <span class="provider_profile_data">(256) 555-0101</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Specialty:</span>
        <span class="provider_profile_data">Emergency Medicine</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">&nbsp;</span>
        <span class="provider_profile_data"><a href="https://maps.google.com?q=100+Main+Street">View map</a></span>
      </div>
    </div>
    <div class="provider_profile_block">
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Practice Name:</span>
        <span class="provider_profile_data">Madison Branch Clinic</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Location:</span>
        <span class="provider_profile_data">450 Oak Drive<br />Madison, AL 35758</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Phone:</span>
        <span class="provider_profile_data">2565550199</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Specialty:</span>
        <span class="provider_profile_data">Emergency Medicine</span>
      </div>
    </div>
  </div>
</div>
"""

SAMPLE_FACILITY_PROFILE_HTML = """
<div class="com_providersearch_profile com_providersearch">
  <div class="facility_profile_name">North Valley Regional Hospital</div>
  <div class="facility_profile_blocks">
    <div class="facility_profile_block">
      <div class="facility_profile_block_line">
        <span class="facility_profile_label">Location:</span>
        <span class="facility_profile_data">101 Hospital Way<br />Huntsville, AL 35801</span>
      </div>
      <div class="facility_profile_block_line">
        <span class="facility_profile_label">Phone:</span>
        <span class="facility_profile_data">(256) 555-0200</span>
      </div>
      <div class="facility_profile_block_line">
        <span class="facility_profile_label">Specialty:</span>
        <span class="facility_profile_data">Hospital</span>
      </div>
    </div>
  </div>
</div>
"""


def test_identity_constants_and_url_validation():
    assert OWNER_ID == "apn-namci"
    assert SOURCE_ID == "apn-namci-directory"
    assert ENTRY_ID == "apn-namci-provider-directory"
    assert ORG_NAME == "Alabama Premier Network (NAMCI)"
    assert PREFIX == "apn_namci_directory"
    assert URN == "apn-namci"
    assert ADAPTER_ID == "apn-namci-directory-html-v1"
    assert TRANSPORT == "apn_namci_directory_html"
    assert ENDPOINT_SCOPE == "https://namci.org"
    assert PAYER_ORG_ID == "apn-namci-payer"
    assert NETWORK_ORG_ID == "apn-namci-network-ppo"
    assert NETWORK_CODE == "APN-NAMCI"
    assert RESOURCE_TYPES == ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

    assert validated_url("https://namci.org/find-provider?view=providerprofile&provider_id=1")
    for bad_url in (
        "",
        "http://namci.org/find-provider",
        "https://evil.example/find-provider",
        "https://user:pass@namci.org/find-provider",
        "https://namci.org/find-provider#frag",
    ):
        with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_url_invalid"):
            validated_url(bad_url)


def test_text_phone_and_city_state_zip_helpers():
    assert clean_html_text("Talladega,&nbspAL&nbsp35160") == "Talladega, AL 35160"
    assert format_phone("1-256-555-0101") == "(256) 555-0101"
    assert parse_city_state_zip("Huntsville,&nbspAL&nbsp35801-1234") == ("Huntsville", "AL", "35801-1234")
    assert parse_city_state_zip("Madison, AL 35758") == ("Madison", "AL", "35758")


def test_parse_forms_and_build_search_urls():
    prov_form = parse_search_form(SAMPLE_PROVIDER_FORM_HTML, kind="provider")
    assert prov_form.action_path == "/find-provider"
    assert prov_form.hidden_fields_by_name == {
        "option": "com_providersearch",
        "view": "providersearchresults",
        "Itemid": "167",
    }
    assert prov_form.specialties == ("9", "11")
    assert prov_form.counties == ("Madison", "Jefferson")
    assert prov_form.states == ("AL", "TN")

    prov_slices = initial_slices_for_form(prov_form)
    # Providers enumerate specialties + counties + non-AL states (skipping redundant AL state root).
    assert len(prov_slices) == 5
    assert any(sl.state == "TN" for sl in prov_slices)
    assert not any(sl.state == "AL" for sl in prov_slices)

    url = build_search_url(prov_form, NamciSearchSlice("k", "provider", specialty="9", name_prefix="AB", depth=2))
    assert "option=com_providersearch" in url
    assert "view=providersearchresults" in url
    assert "Itemid=167" in url
    assert "providersearch_search_specialty=9" in url
    assert "providersearch_search_last_name=AB" in url

    lang_form = parse_search_form(
        SAMPLE_PROVIDER_FORM_HTML.replace('action="/find-provider"', 'action="/find-provider?lang=en"'),
        kind="provider",
    )
    lang_url = build_search_url(lang_form, NamciSearchSlice("k", "provider", specialty="9"))
    lang_qs = parse_qs(urlsplit(lang_url).query)
    assert lang_qs["lang"] == ["en"]
    assert lang_qs["option"] == ["com_providersearch"]
    assert lang_qs["providersearch_search_specialty"] == ["9"]

    fac_form = parse_search_form(SAMPLE_FACILITY_FORM_HTML, kind="facility")
    assert fac_form.hidden_fields_by_name["view"] == "facilitysearchresults"
    assert fac_form.hidden_fields_by_name["Itemid"] == "168"
    fac_slices = initial_slices_for_form(fac_form)
    assert len(fac_slices) == 5
    assert any(sl.state == "AL" for sl in fac_slices)
    fac_url = build_search_url(fac_form, fac_slices[0])
    assert "facilitysearch_search_specialty=47" in fac_url

    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_form_missing"):
        parse_search_form("<html><body>No form</body></html>", kind="provider")


def test_child_slice_subdivision_depth_bounds():
    root = NamciSearchSlice("provider|spec=9|county=|state=|prefix=", "provider", specialty="9", depth=0)
    level_1 = child_slices_for(root)
    assert len(level_1) == 26
    assert level_1[0].name_prefix == "A"
    assert level_1[0].depth == 1
    assert level_1[-1].name_prefix == "Z"

    level_2 = child_slices_for(level_1[0])
    assert len(level_2) == 26
    assert level_2[0].name_prefix == "AA"
    assert level_2[-1].name_prefix == "AZ"
    assert level_2[0].depth == 2

    assert child_slices_for(level_2[0]) == ()


def test_parse_search_results_providers_facilities_and_empty():
    prov_rows = parse_search_results_html(SAMPLE_PROVIDER_RESULTS_HTML, kind="provider")
    assert len(prov_rows) == 2
    assert prov_rows[0].record_id == "1001"
    assert prov_rows[0].display_name == "Jane A. Example, DO"
    assert prov_rows[0].practice_name == "Valley Care Clinic LLC"
    assert prov_rows[0].locations == ("Huntsville, AL 35801", "Madison, AL 35758")
    assert prov_rows[0].specialty == "Emergency Medicine"
    assert build_profile_url("provider", prov_rows[0].record_id, prov_rows[0].profile_path) == (
        "https://namci.org/find-provider?view=providerprofile&provider_id=1001"
    )

    fac_rows = parse_search_results_html(SAMPLE_FACILITY_RESULTS_HTML, kind="facility")
    assert len(fac_rows) == 3
    assert fac_rows[0].record_id == "5001"
    assert fac_rows[0].profile_path == "/find-facility?view=facilityprofile&provider_id=5001"
    assert fac_rows[1].record_id == "5002"
    assert fac_rows[1].profile_path == "/find-facility?view=facilityprofile&facility_id=5002"
    assert fac_rows[2].record_id.startswith("inline-")
    assert fac_rows[2].profile_path == ""

    empty_prov = '<div class="providersearch_no_results">Your search did not return any results.</div>'
    assert parse_search_results_html(empty_prov, kind="provider") == ()
    empty_fac = '<div class="facilitysearch_no_results">Your search did not return any results.</div>'
    assert parse_search_results_html(empty_fac, kind="facility") == ()

    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_results_html_invalid"):
        parse_search_results_html("<html><body>Access Denied</body></html>", kind="provider")


def test_parse_search_results_implicit_tbody_and_malformed_rows():
    """Parse implicit table body rows and fail closed on malformed or empty tables."""
    no_tbody_html = """
    <table id="com_providersearch_search_results_table">
      <thead><tr><th>Name</th><th>Practice</th><th>Location</th><th>Specialty</th></tr></thead>
      <tr>
        <td><a href="/find-provider?view=providerprofile&amp;provider_id=2001">Ana Do, MD</a></td>
        <td>River Clinic</td>
        <td>Huntsville,&nbspAL&nbsp35801</td>
        <td>Family Practice</td>
      </tr>
    </table>
    """
    implicit_rows = parse_search_results_html(no_tbody_html, kind="provider")
    assert len(implicit_rows) == 1
    assert implicit_rows[0].record_id == "2001"
    assert implicit_rows[0].display_name == "Ana Do, MD"

    malformed_row_html = """
    <table id="com_providersearch_search_results_table">
      <tbody>
        <tr>
          <td><a href="/find-provider?view=providerprofile&amp;provider_id=2001">Ana Do, MD</a></td>
          <td>River Clinic</td>
          <td>Huntsville,&nbspAL&nbsp35801</td>
          <td>Family Practice</td>
        </tr>
        <tr>
          <td><a href="/find-provider?view=providerprofile&amp;provider_id=2002">Short Row, MD</a></td>
          <td>River Clinic</td>
          <td>Huntsville,&nbspAL&nbsp35801</td>
        </tr>
      </tbody>
    </table>
    """
    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_provider_row_invalid"):
        parse_search_results_html(malformed_row_html, kind="provider")

    empty_table_html = '<table id="com_providersearch_search_results_table"><tbody></tbody></table>'
    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_results_html_invalid"):
        parse_search_results_html(empty_table_html, kind="provider")


def test_parse_provider_and_facility_profiles():
    prov_profile = parse_profile_html(SAMPLE_PROVIDER_PROFILE_HTML, kind="provider", record_id="1001")
    assert prov_profile.display_name == "Jane A. Example, DO"
    assert len(prov_profile.locations) == 2
    assert prov_profile.locations[0].practice_name == "Valley Care Clinic LLC"
    assert prov_profile.locations[0].street_1 == "100 Main Street"
    assert prov_profile.locations[0].street_2 == "Suite 200"
    assert prov_profile.locations[0].city == "Huntsville"
    assert prov_profile.locations[0].state == "AL"
    assert prov_profile.locations[0].postal_code == "35801"
    assert prov_profile.locations[0].phone == "(256) 555-0101"
    assert prov_profile.locations[1].phone == "(256) 555-0199"

    nested_span_profile_html = """
    <div class="com_providersearch_profile com_providersearch">
      <div class="provider_profile_name">Jane A. Example, DO</div>
      <div class="provider_profile_blocks">
        <div class="provider_profile_block">
          <div class="provider_profile_block_line">
            <span class="provider_profile_label"><span>Location</span>:</span>
            <span class="provider_profile_data"><span class="street">100 Main Street</span><br />Huntsville, AL 35801</span>
          </div>
        </div>
      </div>
    </div>
    """
    nested_profile = parse_profile_html(nested_span_profile_html, kind="provider", record_id="1001")
    assert len(nested_profile.locations) == 1
    assert nested_profile.locations[0].street_1 == "100 Main Street"
    assert nested_profile.locations[0].city == "Huntsville"
    assert nested_profile.locations[0].state == "AL"
    assert nested_profile.locations[0].postal_code == "35801"

    fac_profile = parse_profile_html(SAMPLE_FACILITY_PROFILE_HTML, kind="facility", record_id="5001")
    assert fac_profile.display_name == "North Valley Regional Hospital"
    assert len(fac_profile.locations) == 1
    assert fac_profile.locations[0].street_1 == "101 Hospital Way"
    assert fac_profile.locations[0].phone == "(256) 555-0200"
    assert fac_profile.locations[0].specialty == "Hospital"

    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_profile_html_invalid"):
        parse_profile_html("<html><body>Missing profile</body></html>", kind="provider", record_id="1001")

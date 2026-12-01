# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Contract and strict HTML parser tests for Principal Dental directory searches."""

from __future__ import annotations

import pytest

from process.principal_directory_contract import (
    DEFAULT_PAGE_LIMIT,
    PLAN_NUMBER_NATIONAL,
    SEARCH_URL,
    PrincipalDirectoryError,
    PrincipalNetworkFlags,
    decode_html_bytes,
    encoded_search_body,
    is_midway_fallback,
    parse_search_html,
    request_key,
    request_signature,
    search_form_fields,
)

_INDIVIDUAL_DEFAULTS_BY_FIELD = {
    "pfg_prov_id": "604722",
    "location_id": "145074",
    "detail_id": "513806",
    "name": "Jordan Avery DDS",
    "specialty": "General Dentist",
    "distance": "0.42",
    "accepting": "Accepting new patients",
    "street": "100 Main St Ste 200",
    "city_state_zip": "Des Moines, IA 50309-8014",
    "phone": "(515) 555-0100",
    "gender": "Female",
    "languages": "English, Spanish",
    "npi": "1000000004",
    "handicap": "Yes",
    "ppd_only": "0",
    "ppd_flag": "2",
    "fdh_epo_flag": "0",
    "pos_flag": "N",
    "premier_flag": "0",
    "div_flag": "0",
    "dentanet_flag": "0",
}

_DSO_DEFAULT_MEMBERS = (
    {
        "id": "97661",
        "name": "Rivera, Elena",
        "specialty": "General Dentist",
        "gender": "Female",
        "languages": "English, Spanish",
        "npi": "1000000012",
        "handicap": "Yes",
    },
    {
        "id": "97662",
        "name": "Patel, Dev",
        "specialty": "Oral Surgeon",
        "gender": "Male",
        "languages": "Unknown",
        "npi": "",
        "handicap": "No",
    },
)

_DSO_DEFAULTS_BY_FIELD = {
    "pfg_prov_id": "699504",
    "location_id": "200160",
    "list_id": "617402",
    "clinic_name": "Acme Dental Group",
    "distance": "3.75",
    "street": "500 Oak Ave",
    "city_state_zip": "Los Angeles, CA 90001-1111",
    "phone": "(213) 555-0199",
    "ppd_flag": "2",
    "fdh_epo_flag": "2",
    "pos_flag": "Y",
    "members": _DSO_DEFAULT_MEMBERS,
}

_PAGE_DEFAULTS_BY_FIELD = {
    "zip_code": "50392",
    "miles": 10,
    "pagenum": 1,
    "pagelimit": DEFAULT_PAGE_LIMIT,
    "total_pages": 1,
    "max_cards": None,
    "real_count": None,
    "lat": "41.5887029",
    "lng": "-93.6277964",
    "last_updated": "November 30, 2026",
}


def _flags_html(fields_by_name: dict) -> str:
    return (
        '<div style="font-size:10px; color:red; display:none;">'
        f"pfg_prov_id: {fields_by_name['pfg_prov_id']}<br>"
        f"location_id: {fields_by_name['location_id']}<br>"
        f"ppd_only: {fields_by_name.get('ppd_only', '0')}<br>"
        "clmsort: 2<br>withclaim: 1<br>"
        f"ppd_flag: {fields_by_name['ppd_flag']}<br>"
        f"fdh_epo_flag: {fields_by_name['fdh_epo_flag']}<br>"
        f"pos_flag: {fields_by_name['pos_flag']}<br>"
        f"premier_flag: {fields_by_name.get('premier_flag', '0')}<br>"
        f"div_flag: {fields_by_name.get('div_flag', '0')}<br>"
        f"dentanet_flag: {fields_by_name.get('dentanet_flag', '0')}</div>"
    )


def make_individual_card_html(**overrides) -> str:
    """Build a synthetic regular clinician listing box matching proxlist.cgi HTML."""
    fields_by_name = {**_INDIVIDUAL_DEFAULTS_BY_FIELD, **overrides}
    did = fields_by_name["detail_id"]
    return (
        '<!-- dentist listing box --><a id="prov1"></a><div class="border-gray"><div class="row">'
        f'<div class="col-6 dent-border"><p><b><span class="provname">{fields_by_name["name"]}</span></b><br>'
        f"{fields_by_name['specialty']}<br>{fields_by_name['distance']} miles away"
        f"{_flags_html(fields_by_name)}</p><p>{fields_by_name['accepting']}</p>"
        f'<ul id="ULID{did}" class="listprovul "></ul></div>'
        f'<div class="col-6"><div class="addrblock">{fields_by_name["street"]}<br>'
        f'{fields_by_name["city_state_zip"]}<br><a href="mapdir.cgi?q=x">Directions</a></div>'
        f'<p><a href="tel://{fields_by_name["phone"]}">{fields_by_name["phone"]}</a></p>'
        f'<a href="#" id="pdetail{did}">See more details</a>'
        f'<div id="divPDetail{did}" class="Hide"><p>Gender: {fields_by_name["gender"]}</p>'
        f"<p>Languages spoken: {fields_by_name['languages']}</p>"
        f"<p>NPI: {fields_by_name['npi']}</p>"
        f"<p>Handicap accessible: {fields_by_name['handicap']}</p></div></div>"
        "</div></div><!-- end dentist listing box -->"
    )


def _dso_member_html(member_by_field: dict) -> str:
    mid = member_by_field["id"]
    return (
        f'<a href="#" id="dsopdetail{mid}">'
        f'<span id="dsopdetail_txt{mid}">{member_by_field["name"]} '
        f'<span class="spec_disp">({member_by_field["specialty"]})</span></span>'
        f'<span id="dsopdetail_icon{mid}"></span></a><br>'
        f'<div id="divPDetail{mid}" class="Hide"><p>Gender: {member_by_field["gender"]}</p>'
        f"Languages spoken: {member_by_field['languages']}<br>"
        f"<p>NPI: {member_by_field['npi']}</p>"
        f"<p>Handicap accessible: {member_by_field['handicap']}</p></div>"
    )


def make_dso_card_html(**overrides) -> str:
    """Build a synthetic DSO rollup listing box matching proxlist.cgi HTML."""
    fields_by_name = {**_DSO_DEFAULTS_BY_FIELD, **overrides}
    members = fields_by_name["members"]
    member_blocks = "".join(_dso_member_html(member_by_field) for member_by_field in members)
    lid = fields_by_name["list_id"]
    return (
        '<!-- dentist listing box --><a id="prov2"></a><div class="border-gray"><div class="row">'
        f'<div class="col-6 dent-border"><p><b>{fields_by_name["clinic_name"]}</b><br>'
        f"{fields_by_name['distance']} miles away{_flags_html({**fields_by_name, 'ppd_only': '2'})}</p>"
        f'<p>Accepting new patients</p><a href="#" id="listprov{lid}"><span>Dentists ({len(members)})</span></a>'
        f'<ul id="ULID{lid}" class="listprovul Hide">{member_blocks}</ul></div>'
        f'<div class="col-6"><div class="addrblock">{fields_by_name["street"]}<br>'
        f'{fields_by_name["city_state_zip"]}<br><a href="mapdir.cgi?q=y">Directions</a></div>'
        f'<p><a href="tel://{fields_by_name["phone"]}">{fields_by_name["phone"]}</a></p></div>'
        "</div></div><!-- end dentist listing box -->"
    )


def make_search_page_html(cards_html: list[str], **overrides) -> str:
    """Wrap synthetic listing boxes in a valid proxlist.cgi HTML page."""
    fields_by_name = {**_PAGE_DEFAULTS_BY_FIELD, **overrides}
    resolved_max = len(cards_html) if fields_by_name["max_cards"] is None else fields_by_name["max_cards"]
    resolved_real = resolved_max if fields_by_name["real_count"] is None else fields_by_name["real_count"]
    return (
        f"<!doctype html><html><body><p>Our directory was last updated {fields_by_name['last_updated']}.</p>"
        '<form name="clickform">'
        f'<input type="hidden" name="zip" value="{fields_by_name["zip_code"]}">'
        f'<input type="hidden" name="miles" value="{fields_by_name["miles"]}">'
        f'<input type="hidden" name="plan_number" value="{PLAN_NUMBER_NATIONAL}">'
        f'<input type="hidden" name="pagenum" value="{fields_by_name["pagenum"]}">'
        f'<input type="hidden" name="pagelimit" value="{fields_by_name["pagelimit"]}">'
        f'<input type="hidden" name="totalpages" value="{fields_by_name["total_pages"]}">'
        f'<input type="hidden" name="max_g2dcnt" value="{resolved_max}">'
        f'<input type="hidden" name="real_g2dcnt" value="{resolved_real}">'
        f'<input type="hidden" name="lat" value="{fields_by_name["lat"]}">'
        f'<input type="hidden" name="lng" value="{fields_by_name["lng"]}">'
        f"</form>{''.join(cards_html)}</body></html>"
    )


def test_request_contract_and_signatures():
    """Validate canonical request fields, keys, and input bounds."""
    fields_by_name = search_form_fields("50392", 10, pagenum=2, pagelimit=500)
    assert fields_by_name["zip"] == "50392"
    assert fields_by_name["miles"] == "10"
    assert fields_by_name["pagenum"] == "2"
    assert fields_by_name["pagelimit"] == "500"
    assert fields_by_name["plan_number"] == PLAN_NUMBER_NATIONAL
    sig = request_signature("50392", 10, pagenum=2, pagelimit=500)
    assert sig.startswith(SEARCH_URL + "?")
    assert encoded_search_body("50392", 10, pagenum=2, pagelimit=500) in sig
    assert len(request_key(sig)) == 64

    with pytest.raises(PrincipalDirectoryError, match="principal_search_zip_invalid"):
        search_form_fields("5039", 10)
    with pytest.raises(PrincipalDirectoryError, match="principal_search_radius_invalid"):
        search_form_fields("50392", 0)
    with pytest.raises(PrincipalDirectoryError, match="principal_search_page_invalid"):
        search_form_fields("50392", 10, pagenum=0)


def test_network_flags_decode_all_five_networks():
    """Map embedded participation flags onto canonical Principal networks."""
    ca_flags = PrincipalNetworkFlags("0", "2", "1", "Y", "0", "0", "0")
    assert ca_flags.active_network_accepting() == {"ppo": True, "pos": True, "fdh-epo": False}

    al_dentanet_only = PrincipalNetworkFlags("0", "0", "0", "N", "0", "0", "2")
    assert al_dentanet_only.active_network_accepting() == {"ppo": True, "dentanet": True}

    nv_div_only = PrincipalNetworkFlags("0", "0", "0", "N", "0", "1", "0")
    assert nv_div_only.active_network_accepting() == {"ppo": False, "diversified": False}

    mn_premier_only = PrincipalNetworkFlags("0", "0", "0", "N", "2", "0", "0")
    assert mn_premier_only.active_network_accepting() == {"ppo": True}

    empty_flags = PrincipalNetworkFlags("0", "0", "0", "N", "0", "0", "0")
    assert empty_flags.active_network_accepting() == {}


def test_parse_search_html_handles_regular_and_dso_cards():
    """Parse both individual clinician and DSO rollup listing cards cleanly."""
    page_html = make_search_page_html(
        [
            make_individual_card_html(specialty="General Dentist, Endodontist"),
            make_dso_card_html(),
        ],
        zip_code="90001",
        miles=5,
        lat="33.9697897",
        lng="-118.2468148",
    )
    page = parse_search_html(page_html, expected_zip="90001", expected_miles=5, expected_pagenum=1)
    assert page.max_cards == 2
    assert page.last_updated == "November 30, 2026"
    assert len(page.cards) == 2

    reg = page.cards[0]
    assert reg.is_dso is False
    assert reg.pfg_prov_id == "604722"
    assert reg.specialties == ("General Dentist", "Endodontist")
    assert reg.npi == "1000000004"
    assert reg.languages == ("English", "Spanish")

    dso = page.cards[1]
    assert dso.is_dso is True
    assert dso.display_name == "Acme Dental Group"
    assert len(dso.dso_members) == 2
    assert dso.dso_members[0].npi == "1000000012"
    assert dso.dso_members[1].npi == ""


def test_parse_search_html_fails_closed_on_mismatches():
    """Reject pages with drifted ZIP, miles, card counts, or missing forms."""
    page_html = make_search_page_html([make_individual_card_html()], zip_code="50392", miles=10)
    with pytest.raises(PrincipalDirectoryError, match="principal_response_zip_mismatch"):
        parse_search_html(page_html, expected_zip="10001", expected_miles=10, expected_pagenum=1)
    with pytest.raises(PrincipalDirectoryError, match="principal_response_miles_mismatch"):
        parse_search_html(page_html, expected_zip="50392", expected_miles=5, expected_pagenum=1)
    bad_count_html = make_search_page_html([make_individual_card_html()], max_cards=5)
    with pytest.raises(PrincipalDirectoryError, match="principal_response_card_count_mismatch"):
        parse_search_html(bad_count_html, expected_zip="50392", expected_miles=10, expected_pagenum=1)
    with pytest.raises(PrincipalDirectoryError, match="principal_response_form_missing"):
        parse_search_html(
            "<html><body>" + "x" * 200 + "</body></html>", expected_zip="50392", expected_miles=10, expected_pagenum=1
        )


def test_midway_fallback_and_cp1252_decoding():
    """Identify unknown-ZIP fallback coordinates and decode CP1252 Spanish accents."""
    assert is_midway_fallback(25.799851, -170.244131) is True
    assert is_midway_fallback(None, -93.6) is True
    assert is_midway_fallback(41.5887, -93.6278) is False
    assert decode_html_bytes("Cl\xednica Dental".encode("cp1252")) == "Clínica Dental"

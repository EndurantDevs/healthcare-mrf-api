# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and anti-false-merge tests for V7 canonical address rules."""

from __future__ import annotations

import pytest

from process import network_fhir_typed_contract
from process.ext import address_canon as canon


def _id_key(
    line1: str, line2: str = "", city: str = "Austin", state: str = "TX", zip_code: str = "78701"
) -> str | None:
    return canon.identity_key_v1(line1, line2, city, state, zip_code, "US")


def _prem_key(
    line1: str, line2: str = "", city: str = "Austin", state: str = "TX", zip_code: str = "78701"
) -> str | None:
    return canon.premise_identity_key_v1(line1, line2, city, state, zip_code, "US")


@pytest.mark.parametrize(
    ("left", "right"),
    [
        # PO Box variants and hash sign normalization
        (("PO Box #10200", ""), ("PO Box 10200", "")),
        (("P.O. Box #10200", ""), ("Post Office Box 10200", "")),
        (("P.O.B. 10200", ""), ("PO Box 10200", "")),
        (("POB 10200", ""), ("PO Box 10200", "")),
        # Compound multi-unit extraction and canonical outer->inner ordering
        (("200 NE Pine St Fl 4", "Bldg 2"), ("200 NE Pine St Bldg 2 Flr 4", "")),
        (("100 Main St Ste 200 Bldg A", ""), ("100 Main St", "Bldg A, Ste 200")),
        (("100 Main St 3rd Fl Ste A", ""), ("100 Main St", "Fl 3 Ste A")),
        (("100 Main St 4th Floor Bldg C", ""), ("100 Main St Bldg C 4th Fl", "")),
        # Unit punctuation, No/Num/Number, glued hash, leading zeros, directional unit suffixes
        (("300 N Cedar Rd Suite: 141A", ""), ("300 N Cedar Rd", "Ste 141A")),
        (("100 Main St Ste-C", ""), ("100 Main St", "Ste C")),
        (("100 Main St (Suite 105)", ""), ("100 Main St", "Ste 105")),
        (("100 Main St", "Suite No. 700"), ("100 Main St", "Ste 700")),
        (("100 Main St", "Suite Number 700"), ("100 Main St", "Ste 700")),
        (("100 Main St", "Ste 0200"), ("100 Main St", "Ste 200")),
        (("100 Main St", "Ste D 310"), ("100 Main St", "Ste D310")),
        (("100 Main St", "Apt 14 K"), ("100 Main St", "Apt 14K")),
        (("100 Main St", "Suite East"), ("100 Main St", "Ste E")),
        (("100 Main St", "Suite 300 West"), ("100 Main St", "Ste 300W")),
        (("100 Main St", "Suite North"), ("100 Main St", "Ste N")),
        (("100 Main St", "Ste 331&332"), ("100 Main St", "Ste 331-332")),
        (("100 Main St", "Ste A/B"), ("100 Main St", "Ste A-B")),
        (("100 Main St#41", ""), ("100 Main St", "#41")),
        (("100 Main St", "Ground Floor"), ("100 Main St", "Fl G")),
        (("100 Main St", "Gnd Flr"), ("100 Main St", "Fl G")),
        # PMB removal on line 1 and line 2
        (("100 Main St PMB 204", ""), ("100 Main St", "")),
        (("100 Main St Ste 110 PMB 204", ""), ("100 Main St", "Ste 110")),
        # Latin-1 diacritics, Unicode dashes/quotes, route alias RT
        (("500 N La Cañada Dr", ""), ("500 N La Canada Dr", "")),
        (("100 Main St – Ste 200", ""), ("100 Main St - Ste 200", "")),
        (("400 Rt 100", "Ste 105"), ("400 Route 100", "Ste 105")),
        # Compound spelled ordinals, mile roads, glued direction+ordinal
        (("100 Twenty Second Ave", ""), ("100 22nd Ave", "")),
        (("100 Twenty One Mile Rd", ""), ("100 21 Mile Rd", "")),
        (("100 NW12TH AVE", ""), ("100 NW 12th Ave", "")),
        # Duplicate line1==line2 and repeated trailing directional
        (("100 Main St", "100 Main St"), ("100 Main St", "")),
        (("100 Main St North", "North"), ("100 Main St North", "")),
        # Word-boundary guard preventing false prefix split of business names
        (("100 Oak Rd", "PHARMACY"), ("100 Oak Rd", "")),
        (("100 Main St", "FLOYD CLINIC"), ("100 Main St", "")),
        (("100 Main St", "STERLING HEALTH"), ("100 Main St", "")),
        (("100 Main St", "PHILLIPS MEDICAL"), ("100 Main St", "")),
        (("100 Main St", "FLATBUSH CLINIC"), ("100 Main St", "")),
    ],
)
def test_canon_v7_unifies_equivalent_identities(left, right):
    assert _id_key(*left) == _id_key(*right)


@pytest.mark.parametrize(
    ("left", "right"),
    [
        # Leading-zero municipal grid house numbers remain distinct
        (("0100 SW Maple St", ""), ("100 SW Maple St", "")),
        # Rural route / HC / PSC boxes on line 1 must never be stripped
        (("RR 2 Box 100", ""), ("RR 2 Box 101", "")),
        (("HC 1 Box 100", ""), ("HC 1 Box 200", "")),
        (("PSC 2 Box 100", ""), ("PSC 2 Box 200", "")),
        # Farm To Market Road and Country Rd route numbers must not become inline premise units
        (("1200 Farm To Market Road 500", ""), ("1200 Farm To Market Road 600", "")),
        (("300 Country Rd 12a", ""), ("300 Country Rd 14a", "")),
        # Street names starting with unit prefixes must never split
        (("100 Florecita Way", ""), ("100 Florissant Way", "")),
        (("100 Flatbush Ave", ""), ("100 Main Ave", "")),
        (("100 Phillips Blvd", ""), ("100 Main Blvd", "")),
        # 4+ digit postal code after FL must not parse as a floor
        (("100 Main St", "FL 33101"), ("100 Main St", "FL 33102")),
        # Punctuated PO Box absorbs box number into premise key
        (("P.O. Box. #10200", ""), ("P.O. Box. #10201", "")),
    ],
)
def test_canon_v7_preserves_distinct_premises(left, right):
    assert _prem_key(*left) != _prem_key(*right)
    assert _id_key(*left) != _id_key(*right)


def test_canon_v7_review_edge_cases():
    assert canon.unit_norm("P.O. Box. #10200", "") == ""
    assert canon.street_norm("P.O. Box. #10200", "") == "pobox10200"
    assert canon.unit_norm("123 Main St #10200", "") == "ste10200"
    assert _prem_key("123 Main St 14D") == _prem_key("123 Main St", "Suite 14D")
    assert canon.street_norm("123 3D St", "") == "1233st"
    assert canon.unit_norm("123 Main St", "Suite 2 NE") == "ste2ne"
    assert canon.unit_norm("123 Main St", "Suite 2 Northeast") == "ste2ne"
    assert canon.unit_norm("123 Main St", "Ste2 NE") == "ste2ne"
    assert canon.unit_norm("123 Main St", "Floor 1000th") == ""
    assert canon.unit_norm("123 Main St", "Floor 0002nd") == "fl2"
    assert _prem_key("100 W 0th S 42") != _prem_key("100 W 0th S", "Ste 42")
    assert _prem_key("100 W 1st S 42") == _prem_key("100 W 1st S", "Ste 42")
    assert canon.unit_norm("123 Main St", "Clinic Apt No #5") == "apt5"
    assert canon.unit_norm("123 Main St", "Apt No #5") == "apt5"
    assert canon.unit_norm("123 Main St", "#5") == "ste5"
    assert canon.street_norm("123 \u212aing St", "") == "123ingst"


def test_canon_v7_distinct_ground_floor_vs_first_floor_and_penthouse():
    assert canon.unit_norm("100 Main St", "Ground Floor") == "flg"
    assert canon.unit_norm("100 Main St", "1st Floor") == "fl1"
    assert canon.unit_norm("100 Main St", "PH A") == "pha"
    assert len({canon.unit_norm("100 Main St", u) for u in ("Ground Floor", "1st Floor", "PH A")}) == 3


def test_canon_v7_numeric_grid_and_named_turnpike_inline_premise_units():
    assert _prem_key("2500 W 3000 S 200") == _prem_key("2500 W 3000 S", "Ste 200")
    assert _prem_key("100 Example Tpke 300") == _prem_key("100 Example Tpke", "Ste 300")
    assert _prem_key("100 Example Byp 205") == _prem_key("100 Example Byp", "Ste 205")


def test_canon_v7_city_norm_folds_diacritics():
    assert canon.city_norm("Cañon City") == "canoncity"
    assert canon.city_norm("San José") == "sanjose"


def test_network_capture_contract_recaptures_all_sources_under_v7():
    assert canon.CURRENT_ADDRESS_CANON_RULESET_VERSION == 7
    assert network_fhir_typed_contract.KEPT_ADDRESS_RULESET_SOURCE_IDS == frozenset()

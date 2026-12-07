# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for unlabelled inline trailing unit and mile-number word normalization."""

from __future__ import annotations

import pytest

from process.ext import address_canon as canon


@pytest.mark.parametrize(
    ("raw_line1", "raw_line2", "labeled_line1", "expected_unit", "expected_street"),
    [
        ("1521 GULL RD 146 E", None, "1521 GULL RD STE 146E", "146e", "1521gullrd"),
        ("1521 GULL RD 146-E", None, "1521 GULL RD STE 146E", "146e", "1521gullrd"),
        ("3711 ELMSLEY CT 101", None, "3711 ELMSLEY CT STE 101", "101", "3711elmsleyct"),
        ("3711 ELMSLEY CT", "101", "3711 ELMSLEY CT STE 101", "101", "3711elmsleyct"),
        ("5629 STADIUM DR A", None, "5629 STADIUM DR STE A", "a", "5629stadiumdr"),
        ("5629 STADIUM DR", "A", "5629 STADIUM DR STE A", "a", "5629stadiumdr"),
        ("658 N CHASE ST 301", None, "658 N CHASE ST STE 301", "301", "658nchasest"),
        ("100 M ST NW 400", None, "100 M ST NW STE 400", "400", "100mstnw"),
        ("1234 MAIN ST B 200", None, "1234 MAIN ST STE B200", "b200", "1234mainst"),
        ("1234 MAIN ST 2A", None, "1234 MAIN ST APT 2A", "2a", "1234mainst"),
        ("1234 MAIN ST A2", None, "1234 MAIN ST APT A2", "a2", "1234mainst"),
        ("27 DR MELLICHAMP DR 100", None, "27 DR MELLICHAMP DR STE 100", "100", "27drmellichampdr"),
    ],
)
def test_inline_trailing_units_collapse_premise_key(
    raw_line1, raw_line2, labeled_line1, expected_unit, expected_street
):
    assert canon._premise_unit_decision(raw_line1, raw_line2).unit == expected_unit
    assert canon.premise_street_norm(raw_line1, raw_line2) == expected_street
    assert canon.unit_norm(raw_line1, raw_line2) == ""
    assert canon.premise_identity_key_v1(raw_line1, raw_line2, "CITY", "MI", "49048") == (
        canon.premise_identity_key_v1(labeled_line1, None, "CITY", "MI", "49048")
    )


@pytest.mark.parametrize(
    "address",
    [
        "100 M 55",
        "100 US 131",
        "100 I 94",
        "100 SR 7",
        "100 SH 6",
        "100 CR 12",
        "100 FM 1960",
        "100 HWY 55",
        "100 US HWY 131",
        "100 RTE 66",
        "1234 COUNTY RD 12",
        "500 CO RD 45",
        "700 STATE RD 7",
        "800 ST RD 7",
        "900 TWP RD 42",
        "600 FARM RD 1960",
        "2965 W 3500 S",
        "12391 S 4000 W",
        "100 MAIN ST E",
        "100 MAIN ST W",
        "100 MAIN ST N",
        "100 MAIN ST S",
        "100 M ST NW",
        "100 MAIN ST 1ST",
        "100 MAIN ST SUITE",
    ],
)
def test_inline_unit_guards_routes_grids_and_directionals(address):
    assert canon.premise_street_norm(address, None) == canon.street_norm(address, None)
    assert canon.premise_identity_key_v1(address, None, "CITY", "MI", "48104") == (
        canon.identity_key_v1(address, None, "CITY", "MI", "48104")
    )


@pytest.mark.parametrize(
    ("spelled", "numeric", "expected_street"),
    [
        ("15000 FIVE MILE RD", "15000 5 MILE RD", "150005milerd"),
        ("29200 TWELVE MILE RD", "29200 12 MILE RD", "2920012milerd"),
        ("2345 EIGHT MILE RD", "2345 8 MILE RD", "23458milerd"),
        ("100 SIXTEEN MILE RD", "100 16 MILE RD", "10016milerd"),
        ("100 FIRST MILE RD", "100 1 MILE RD", "1001milerd"),
    ],
)
def test_spelled_mile_road_numbers_collapse_premise_key(spelled, numeric, expected_street):
    assert canon.street_norm(spelled, None) == expected_street
    assert canon.premise_identity_key_v1(spelled, None, "LIVONIA", "MI", "48154") == (
        canon.premise_identity_key_v1(numeric, None, "LIVONIA", "MI", "48154")
    )


def test_non_mile_cardinal_words_stay_untouched():
    assert canon.street_norm("100 TWO RIVERS DR", None) == "100tworiversdr"
    assert canon.street_norm("100 FOUR SEASONS BLVD", None) == "100fourseasonsblvd"
    assert canon.street_norm("100 SEVEN HILLS RD", None) == "100sevenhlsrd"
    assert canon.CURRENT_ADDRESS_CANON_RULESET_VERSION == 5

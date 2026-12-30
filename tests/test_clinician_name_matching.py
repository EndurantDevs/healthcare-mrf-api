# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic checks for names that can identify different people at one office."""

import pytest

from process.clinician_name_matching import (
    CLINICIAN_NAME_RULES,
    classify_clinician_name,
    is_given_sequence_compatible,
    is_sibling_middle_compatible,
    is_surname_group_compatible,
    parse_clinician_display_name,
    parse_clinician_search_name,
    prepare_clinician_name,
    select_office_clinician,
)


def test_do_is_preserved_in_surnames_and_removed_from_credentials():
    candidate_by_field = {"provider_last_name": "Do", "provider_first_name": "Aster"}
    name = parse_clinician_search_name("Do, Aster DO")
    assert name == prepare_clinician_name("Do", "Aster")
    assert classify_clinician_name(name, candidate_by_field, context="exact") == "exact"
    assert (
        classify_clinician_name(prepare_clinician_name("Bright-Do", "Aster"), candidate_by_field, context="zip")
        == "compound_last"
    )


@pytest.mark.parametrize(
    "raw",
    [
        "Aster Vale DO",
        "Aster Vale MD",
        "Aster Vale D.O.",
        "Aster Vale, M.D.",
        "Vale, Aster, D.D.S.",
        "Aster Vale M.D., Ph.D.",
    ],
)
def test_search_derives_surname_before_trailing_credentials(raw):
    assert parse_clinician_search_name(raw) == prepare_clinician_name("Vale", "Aster")


@pytest.mark.parametrize(
    ("raw", "middle"),
    [
        ("Aster Do", None),
        ("Aster DO", None),
        ("Aster May Do", "May"),
        ("ASTER MAY DO", "May"),
        ("Aster May Do, M.D.", "May"),
    ],
)
def test_terminal_surname_do_survives_without_credential_evidence(raw, middle):
    assert parse_clinician_search_name(raw) == prepare_clinician_name("Do", "Aster", middle)


def test_directory_surname_first_and_given_first_name_fields():
    assert parse_clinician_display_name("Do, Aster May DO") == prepare_clinician_name("Do", "Aster", "May")
    assert parse_clinician_display_name("Aster Vale DO") == prepare_clinician_name("Vale", "Aster")
    assert parse_clinician_search_name("Do, Aster D.O.") == prepare_clinician_name("Do", "Aster")


def test_v_is_a_given_or_middle_initial_unless_an_explicit_suffix():
    name = prepare_clinician_name("Vale", "Brin", "V")
    assert name.given_tokens == ["BRIN", "V"]
    assert prepare_clinician_name("Vale", "Brin V B").given_tokens == ["BRIN", "V", "B"]
    for parse in (parse_clinician_display_name, parse_clinician_search_name):
        assert parse("Vale, Brin V") == parse("Brin V Vale") == name
        assert parse("Vale, Brin, V") == parse("Brin Vale V") == prepare_clinician_name("Vale", "Brin")
    assert parse_clinician_search_name("Brin Vale V, MD") == prepare_clinician_name("Vale", "Brin")
    candidate_by_field = {"provider_last_name": "Vale", "provider_first_name": "Brin", "provider_middle_name": "V"}
    assert classify_clinician_name(name, candidate_by_field, context="exact") == "exact"
    assert (
        classify_clinician_name(prepare_clinician_name("Vale", "Brin", "B"), candidate_by_field, context="exact")
        is None
    )
    assert not is_sibling_middle_compatible(["BRIN", "B"], candidate_by_field)


def test_initial_typo_and_recorded_alias_matches():
    candidate_by_field = {
        "provider_last_name": "Pebble",
        "provider_first_name": "Aster",
        "provider_other_first_name": "Hollis",
    }
    for query in ("A", "Asteer"):
        name = prepare_clinician_name("Pebble", query)
        assert classify_clinician_name(name, candidate_by_field, context="office") == "relaxed_first"
        assert classify_clinician_name(name, candidate_by_field, context="zip") is None
    assert (
        classify_clinician_name(prepare_clinician_name("Pebble", "Hollis"), candidate_by_field, context="exact")
        == "exact"
    )
    assert (
        classify_clinician_name(prepare_clinician_name("Pebble", "Arthur"), candidate_by_field, context="office")
        is None
    )


def test_an_alternate_first_name_cannot_override_a_conflicting_middle_initial():
    candidate_by_field = {
        "provider_first_name": "Aster",
        "provider_middle_name": "Lee",
        "provider_other_first_name": "Hollis",
        "provider_other_middle_name": "Wren",
    }
    assert not is_sibling_middle_compatible(["ASTER", "W"], candidate_by_field)
    assert not is_sibling_middle_compatible(["ASTER", "W"], {**candidate_by_field, "provider_other_middle_name": ""})
    assert is_sibling_middle_compatible(["HOLLIS", "W"], candidate_by_field)


def test_unrelated_surnames_cannot_be_linked_through_a_compound_surname():
    left = ("BIRCH", ["BIRCH"], ["ASTER"])
    both = ("BIRCHGLEN", ["BIRCH", "GLEN"], ["ASTER"])
    right = ("GLEN", ["GLEN"], ["ASTER"])
    assert is_surname_group_compatible([both, left, left])
    assert not is_surname_group_compatible([left, both, right])


@pytest.mark.parametrize(
    ("last", "first", "middle", "office_rule", "zip_rule"),
    [
        ("Frost", "Aster", "Lake", "exact", "exact"),
        ("Frost", "Aster", "Dale", "mid_mismatch", None),
        ("Bright-Frost", "Aster", "Lake", "compound_last", "compound_last"),
        ("Frost", "Astor", "Lake", "relaxed_first", None),
        ("Forst", "Aster", "Lake", "surname_typo", None),
        ("Glen", "Robin", "Dale", None, None),
    ],
)
def test_name_evidence_depends_on_established_location(last, first, middle, office_rule, zip_rule):
    candidate_by_field = {
        "provider_last_name": "Frost",
        "provider_first_name": "Aster",
        "provider_middle_name": "Lake",
    }
    name = prepare_clinician_name(last, first, middle)
    assert classify_clinician_name(name, candidate_by_field, context="office") == office_rule
    assert classify_clinician_name(name, candidate_by_field, context="zip") == zip_rule
    assert classify_clinician_name(name, candidate_by_field, context="exact") == (
        "exact" if office_rule == "exact" else None
    )


def test_search_parses_both_orders_and_preserves_unicode_names():
    name = prepare_clinician_name("Élo", "黎", "Aster")
    assert parse_clinician_search_name("E\u0301lo, 黎 Aster") == name
    assert parse_clinician_search_name("黎 Aster Élo") == name
    candidate_by_field = {
        "provider_last_name": "Élo",
        "provider_first_name": "黎",
        "provider_middle_name": "Aster",
    }
    assert classify_clinician_name(name, candidate_by_field, context="exact") == "exact"
    assert classify_clinician_name(prepare_clinician_name("Lo", "Aster"), candidate_by_field, context="exact") is None
    assert classify_clinician_name(prepare_clinician_name("Lo", "黎"), candidate_by_field, context="exact") is None


@pytest.mark.parametrize(
    "raw",
    ["", "Aster", ", Aster", "Glen,", "DDS, Aster", "Glen, 12", "Glen, Aster, Lee"],
)
def test_search_rejects_incomplete_names(raw):
    assert parse_clinician_search_name(raw) is None


def test_office_pool_preserves_ambiguity_and_exact_only_scope():
    name = prepare_clinician_name("Birch", "Aster", "Lake")
    first_by_field = {
        "npi": 1,
        "provider_last_name": "Birch",
        "provider_first_name": "Aster",
        "provider_sex_code": "F",
    }
    second_by_field = {**first_by_field, "npi": 2, "provider_sex_code": "M"}
    relaxed_by_field = {**first_by_field, "npi": 3, "provider_first_name": "Astor"}
    assert select_office_clinician(name, [relaxed_by_field], exact_only=[first_by_field, second_by_field]) == (
        None,
        "exact",
        True,
    )
    assert select_office_clinician(name, [first_by_field], sex="M") == (first_by_field, "exact", False)
    assert select_office_clinician(name, [first_by_field, first_by_field], sex="F", exact_only=[second_by_field]) == (
        first_by_field,
        "exact",
        False,
    )
    assert select_office_clinician(name, [], exact_only=[relaxed_by_field]) == (
        None,
        None,
        False,
    )
    assert select_office_clinician(name, [relaxed_by_field]) == (relaxed_by_field, "relaxed_first", False)
    assert CLINICIAN_NAME_RULES == (
        "exact",
        "mid_mismatch",
        "compound_last",
        "relaxed_first",
        "surname_typo",
    )
    with pytest.raises(ValueError, match="context"):
        classify_clinician_name(name, first_by_field, context="unknown")


def test_initial_plus_full_middle_name_and_office_given_variants():
    """Match first-initial+middle names across tiers, and nicknames/prefixes/preferred middle only at verified offices."""
    initial_middle_cand = {
        "provider_last_name": "Alder",
        "provider_first_name": "Christopher",
        "provider_middle_name": "Cale",
    }
    initial_middle_query = prepare_clinician_name("Alder", "C. Cale")
    assert classify_clinician_name(initial_middle_query, initial_middle_cand, context="exact") == "exact"
    assert classify_clinician_name(initial_middle_query, initial_middle_cand, context="zip") == "exact"
    assert not is_given_sequence_compatible(["C", "CALE"], ["CHRISTOPHER"], ["CALE"])
    assert is_given_sequence_compatible(["C", "CALE"], ["CHRISTOPHER"], ["CALE"], allow_initial_middle=True)
    assert (
        classify_clinician_name(prepare_clinician_name("Alder", "D. Cale"), initial_middle_cand, context="exact")
        is None
    )

    prefix_cand = {"provider_last_name": "Benson", "provider_first_name": "Bradley", "provider_middle_name": ""}
    prefix_query = prepare_clinician_name("Benson", "Brad")
    assert classify_clinician_name(prefix_query, prefix_cand, context="office") == "relaxed_first"
    assert classify_clinician_name(prefix_query, prefix_cand, context="zip") is None

    nickname_cand = {"provider_last_name": "Mercer", "provider_first_name": "Michael", "provider_middle_name": "Scott"}
    nickname_query = prepare_clinician_name("Mercer", "Mike")
    assert classify_clinician_name(nickname_query, nickname_cand, context="office") == "relaxed_first"
    assert classify_clinician_name(nickname_query, nickname_cand, context="exact") is None

    middle_cand = {"provider_last_name": "Carter", "provider_first_name": "Raymond", "provider_middle_name": "Louis"}
    middle_query = prepare_clinician_name("Carter", "Louie")
    assert classify_clinician_name(middle_query, middle_cand, context="office") == "relaxed_first"
    assert classify_clinician_name(middle_query, middle_cand, context="zip") is None

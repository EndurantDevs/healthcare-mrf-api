# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Verify MA BORIM hospital privilege and reported language extraction."""

from __future__ import annotations

import copy

from process import massachusetts_profile_rows as rows
from tests.test_massachusetts_profile_portfolio import PORTFOLIO
from tests.test_massachusetts_profile_rows import parse


def test_privileges_and_languages_filter_placeholders_and_normalize_tokens():
    """Extract BORIM hospital affiliations and languages while skipping placeholders."""
    profile_by_field = {
        **PORTFOLIO,
        "hospitalAffiliations": (
            "Not Reported, Example General Hospital, Private Office, Retired from active practice, "
            "Example General Hospital, Out of State Hospital, Bay Medical Center"
        ),
        "availableTranslationServices": (
            "Translation service offered through hospital, Trans. Service, No, English Only, sPANISH, "
            "Chinese - Mandarin, Cape Verdian, Haitian, Creole, ASL, Sign Language, Upon Request"
        ),
    }
    source_record, parsed_facts = parse(copy.deepcopy(profile_by_field), categories=rows.PROFILE_CATEGORIES)
    assert source_record["normalized_payload"]["visibility"] == "public"
    privilege_facts = [fact for fact in parsed_facts if fact["category"] == "privileges"]
    language_facts = [fact for fact in parsed_facts if fact["category"] == "languages"]
    assert [fact["value_json"] for fact in privilege_facts] == [
        {"institution": "Example General Hospital"},
        {"institution": "Bay Medical Center"},
    ]
    assert [fact["fact_type"] for fact in privilege_facts] == ["staff_privilege", "staff_privilege"]
    assert [fact["value_json"] for fact in language_facts] == [
        {"language": "Spanish"},
        {"language": "Mandarin Chinese"},
        {"language": "Cape Verdean Creole"},
        {"language": "Haitian Creole"},
        {"language": "American Sign Language"},
    ]
    assert all(fact["fact_type"] == "language" for fact in language_facts)


def test_legacy_four_category_scope_skips_privileges_and_languages():
    """Preserve exact four-category BORIM portfolio extraction when requested."""
    profile_by_field = {
        **PORTFOLIO,
        "hospitalAffiliations": "Example General Hospital",
        "availableTranslationServices": "Spanish",
    }
    _, legacy_facts = parse(copy.deepcopy(profile_by_field), categories=rows.LEGACY_PORTFOLIO_CATEGORIES)
    assert {fact["category"] for fact in legacy_facts} == {"education", "training", "certifications", "specialties"}

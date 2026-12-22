# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Comprehensive tests for unified provider language canonicalization (v15)."""

from __future__ import annotations

from typing import Any

import pytest

from api.provider_language import expand_language_values, normalize_language_value
from api.provider_language_merge import expanded_evidence_value_keys
from api.provider_language_synonyms import (
    CODE_BY_ALIAS,
    DISPLAY_BY_CODE,
    LANGUAGE_BY_LABEL_KEY,
    NON_LANGUAGE_LABEL_KEYS,
    language_label_key,
)
from api.provider_profile import compose_provider_profile, compose_provider_profile_evidence
from process.new_jersey_profile_rows import _emit_nj_language_facts
from process.oregon_profile_rows import _emit_or_demographics_and_languages
from process.provider_directory_profile_fast_extract import extract_practitioner_facts

SYNTHETIC_NPI = 1000000004


def _fhir_language_fact(value_by_field: Any, *, source_id: str = "payer-a") -> dict[str, Any]:
    return {
        "value": value_by_field,
        "source_ids": [source_id],
        "source_count": 1,
        "independent_source_count": 1,
    }


def _state_language_projection(raw_languages: list[Any], *, source_key: str = "state-board") -> dict[str, Any]:
    return {
        "profile": {
            "npi": SYNTHETIC_NPI,
            "generation_id": "state-gen-1",
            "categories": {
                "languages": {
                    "availability": "available",
                    "items": [
                        {
                            "type": "language",
                            "display": str(raw_value),
                            "value": {"text": raw_value} if isinstance(raw_value, str) else raw_value,
                            "source_record_id": f"{source_key}:rec-{idx}",
                            "assertion_type": "self_reported",
                            "verification_status": "not_independently_verified",
                        }
                        for idx, raw_value in enumerate(raw_languages, start=1)
                    ],
                }
            },
        }
    }


def _compose_languages(
    *,
    fhir_values: list[tuple[Any, str]] | None = None,
    state_values: list[Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    fhir_items = [_fhir_language_fact(val, source_id=src) for val, src in (fhir_values or ())]
    source_ids = sorted({src for _val, src in (fhir_values or ())})
    fhir_profile_by_field: dict[str, Any] | None = (
        {
            "generation_id": "fhir-gen-1",
            "facts": {"language": {"items": fhir_items, "total": len(fhir_items)}},
            "sources": [{"source_id": src, "endpoint_id": f"ep-{src}"} for src in source_ids],
        }
        if fhir_values is not None
        else None
    )
    state_projection = _state_language_projection(state_values) if state_values is not None else None
    profile_by_field = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=state_projection,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["languages"],
    )
    assert profile_by_field is not None
    return profile_by_field, fhir_profile_by_field


def test_registry_guardrails_for_romany_and_stopwords():
    """Guardrails protect Romany from Romanian aliasing and keep English stopwords out of text lookup."""
    assert CODE_BY_ALIAS["rom"] == "rom"
    assert DISPLAY_BY_CODE["rom"] == "Romany"
    assert DISPLAY_BY_CODE["ro"] == "Romanian"
    assert LANGUAGE_BY_LABEL_KEY["rom"] == ("rom", "Romany")
    for stopword in ("no", "in", "or", "as", "it", "is", "am", "he", "hi", "my", "so"):
        assert stopword not in LANGUAGE_BY_LABEL_KEY
    assert "no" in NON_LANGUAGE_LABEL_KEYS
    assert "creole" not in NON_LANGUAGE_LABEL_KEYS


def test_chinese_family_subsumption_and_parent_fhir_evidence_retention():
    """Subsuming umbrella zh into spoken varieties leaves zero duplicates and retains parent FHIR evidence."""
    raw_fhir_values = [
        ({"text": "Chinese"}, "payer-a"),
        ({"text": "Chinese (zh)"}, "payer-b"),
        ({"text": "Chinese-Mandarin"}, "payer-a"),
        ({"text": "Mandarin (China-Traditional)"}, "payer-b"),
        ({"text": "Yue chinese"}, "payer-c"),
    ]
    profile_by_field, fhir_profile_by_field = _compose_languages(fhir_values=raw_fhir_values)
    language_items = profile_by_field["categories"]["languages"]["items"]
    assert [item["display"] for item in language_items] == ["Cantonese", "Mandarin Chinese"]
    mandarin_item = next(item for item in language_items if item["display"] == "Mandarin Chinese")
    assert mandarin_item["value"]["codes"][0]["code"] == "cmn"
    assert mandarin_item["value"]["codes"][0]["display"] == "Mandarin Chinese"

    evidence_by_field = compose_provider_profile_evidence(
        state_projection=None,
        fhir_evidence=fhir_profile_by_field,
        provider_profile=profile_by_field,
        page_category="languages",
    )
    assert evidence_by_field is not None
    raw_evidence_values = [
        item["value"] for item in evidence_by_field["sources"]["provider_directory_fhir"]["facts"]["language"]["items"]
    ]
    assert raw_evidence_values == [val for val, _src in raw_fhir_values]


def test_chinese_script_subsumption_and_hakka_taiwanese_shanghainese():
    """Spoken Chinese subsumes zh-Hans/zh-Hant; script Chinese subsumes zh when spoken is absent."""
    spoken_and_script, _ = _compose_languages(
        fhir_values=[
            ({"text": "Chinese"}, "payer-a"),
            ({"text": "Simplified Chinese"}, "payer-b"),
            ({"text": "Traditional Chinese"}, "payer-c"),
            ({"text": "Chinese (Hakka)"}, "payer-d"),
            ({"text": "Taiwanese"}, "payer-e"),
            ({"text": "Shanghainese"}, "payer-f"),
        ]
    )
    assert [item["display"] for item in spoken_and_script["categories"]["languages"]["items"]] == [
        "Hakka",
        "Shanghainese",
        "Taiwanese",
    ]
    script_only, _ = _compose_languages(
        fhir_values=[
            ({"text": "Chinese"}, "payer-a"),
            ({"text": "Simplified Chinese"}, "payer-b"),
        ]
    )
    assert [item["display"] for item in script_only["categories"]["languages"]["items"]] == ["Simplified Chinese"]
    assert script_only["categories"]["languages"]["items"][0]["value"]["codes"][0]["code"] == "zh-Hans"


def test_tagalog_filipino_unified_while_cebuano_and_ilocano_stay_distinct():
    """Tagalog, Filipino, Pilipino, tgl, and fil unify under tl while Cebuano and Ilocano remain separate."""
    profile_by_field, _ = _compose_languages(
        fhir_values=[
            ({"text": "Tagalog"}, "payer-a"),
            ({"text": "Filipino"}, "payer-b"),
            ({"text": "Pilipino"}, "payer-c"),
            ({"text": "Filipino-Tagalog"}, "payer-d"),
            ({"codes": [{"code": "fil"}]}, "payer-e"),
            ({"codes": [{"code": "tgl"}]}, "payer-f"),
            ({"text": "Visayan"}, "payer-a"),
            ({"text": "Ilokano"}, "payer-b"),
        ]
    )
    items = profile_by_field["categories"]["languages"]["items"]
    assert [item["display"] for item in items] == ["Cebuano", "Ilocano", "Tagalog"]
    assert [item["value"]["codes"][0]["code"] for item in items] == ["ceb", "ilo", "tl"]


@pytest.mark.parametrize(
    ("variants", "expected_code", "expected_display"),
    (
        (
            ["Bengali (Bangla)", "Bengali", "Bangla", {"codes": [{"code": "ben"}]}],
            "bn",
            "Bengali",
        ),
        (
            ["Persian", "Farsi", "Iranian Persian", "Farsi (Iran)", "pes", "per", "Fars", "Pers", "Dari"],
            "fa",
            "Persian",
        ),
        (
            ["Arabic", "Egyptian Arabic", "North Levantine Arabic", "arb", "arz", "apc"],
            "ar",
            "Arabic",
        ),
        (
            ["Swahili (macrolanguage)", "Kiswahili", "swh", "swa"],
            "sw",
            "Swahili",
        ),
        (
            ["Modern greek (1453-)", "Greek, Modern", "Greek"],
            "el",
            "Greek",
        ),
        (
            [
                {"codes": [{"code": "nb"}]},
                {"codes": [{"code": "nn"}]},
                {"text": "nob"},
                {"text": "Norwegian Bokmal"},
                {"text": "Norwegian"},
            ],
            "no",
            "Norwegian",
        ),
        (
            ["Malay", "Bahasa Malaysia", "Bahasa Melayu", {"codes": [{"code": "zsm"}]}],
            "ms",
            "Malay",
        ),
        (
            ["Indonesian", "Bahasa Indonesia", {"codes": [{"code": "in"}]}],
            "id",
            "Indonesian",
        ),
    ),
)
def test_audit_verified_synonym_families_collapse_cleanly(variants, expected_code, expected_display):
    """Audit-verified language synonyms collapse to one canonical BCP-47 item with clean display."""
    fhir_values = [
        (variant if isinstance(variant, dict) else {"text": variant}, f"payer-{idx}")
        for idx, variant in enumerate(variants, start=1)
    ]
    profile_by_field, _ = _compose_languages(fhir_values=fhir_values)
    items = profile_by_field["categories"]["languages"]["items"]
    assert len(items) == 1
    assert items[0]["display"] == expected_display
    assert items[0]["value"]["codes"][0]["code"] == expected_code


def test_sign_language_sgn_subsumption_without_mismatch_warning():
    """ASL resolves sgn+American Sign Language cleanly, subsumes sgn, and retains subsumed FHIR evidence."""
    raw_fhir_values = [
        ({"codes": [{"system": "urn:ietf:bcp:47", "code": "ase", "display": "American Sign Language"}]}, "payer-a"),
        ({"codes": [{"system": "urn:ietf:bcp:47", "code": "sgn", "display": "American Sign Language"}]}, "payer-b"),
        ({"text": "Sign-Language"}, "payer-c"),
        ({"text": "Sgn"}, "payer-d"),
    ]
    profile_by_field, fhir_profile_by_field = _compose_languages(fhir_values=raw_fhir_values)
    items = profile_by_field["categories"]["languages"]["items"]
    assert len(items) == 1
    assert items[0]["display"] == "American Sign Language"
    assert items[0]["value"]["codes"][0]["code"] == "ase"
    assert "normalization_warning" not in items[0]["value"]

    evidence_by_field = compose_provider_profile_evidence(
        state_projection=None,
        fhir_evidence=fhir_profile_by_field,
        provider_profile=profile_by_field,
        page_category="languages",
    )
    assert evidence_by_field is not None
    raw_evidence_values = [
        item["value"] for item in evidence_by_field["sources"]["provider_directory_fhir"]["facts"]["language"]["items"]
    ]
    assert raw_evidence_values == [val for val, _src in raw_fhir_values]


def test_serbo_croatian_subsumes_into_serbian_without_min_codes_bug():
    """Subsuming sh into sr emits sr (not lexicographically smaller sh) while sr/hr/bs remain distinct."""
    sh_and_sr, _ = _compose_languages(
        fhir_values=[
            ({"text": "Serbo-Croatian"}, "payer-a"),
            ({"text": "Serbian"}, "payer-b"),
        ]
    )
    items = sh_and_sr["categories"]["languages"]["items"]
    assert len(items) == 1
    assert items[0]["display"] == "Serbian"
    assert items[0]["value"]["codes"][0]["code"] == "sr"

    distinct_south_slavic, _ = _compose_languages(
        fhir_values=[
            ({"text": "Serbian"}, "payer-a"),
            ({"text": "Croatian"}, "payer-b"),
            ({"text": "Bosnian"}, "payer-c"),
        ]
    )
    assert [item["display"] for item in distinct_south_slavic["categories"]["languages"]["items"]] == [
        "Bosnian",
        "Croatian",
        "Serbian",
    ]


def test_compound_splitting_and_split_fhir_evidence_retention():
    """Compound multi-language strings split cleanly and keep raw FHIR evidence even on paginated pages."""
    raw_fhir_values = [
        ({"text": "Urdu/Hindi"}, "payer-a"),
        ({"text": "Hindi"}, "payer-b"),
        ({"text": "Urdu"}, "payer-c"),
        ({"text": "some French"}, "payer-a"),
        ({"text": "French"}, "payer-b"),
    ]
    profile_by_field, fhir_profile_by_field = _compose_languages(fhir_values=raw_fhir_values)
    language_items = profile_by_field["categories"]["languages"]["items"]
    assert [lang_item["display"] for lang_item in language_items] == ["French", "Hindi", "Urdu"]

    assert expanded_evidence_value_keys("language", {"text": "Urdu/Hindi"}) == {
        '["code","hi"]',
        '["code","ur"]',
    }
    paged_profile = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=None,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["languages"],
        page_category="languages",
        page_limit=1,
        page_offset=1,
    )
    assert paged_profile is not None
    assert [lang_item["display"] for lang_item in paged_profile["categories"]["languages"]["items"]] == ["Hindi"]
    paged_evidence = compose_provider_profile_evidence(
        state_projection=None,
        fhir_evidence=fhir_profile_by_field,
        provider_profile=paged_profile,
        page_category="languages",
    )
    assert paged_evidence is not None
    paged_raw_values = [
        lang_item["value"]
        for lang_item in paged_evidence["sources"]["provider_directory_fhir"]["facts"]["language"]["items"]
    ]
    assert {"text": "Urdu/Hindi"} in paged_raw_values
    assert {"text": "Hindi"} in paged_raw_values
    assert {"text": "French"} not in paged_raw_values


@pytest.mark.parametrize(
    ("raw_text", "expected_codes"),
    (
        ("Spanish/English Bilingual", ["es", "en"]),
        ("Spanish French", ["es", "fr"]),
        ("Tamil, Telugu", ["ta", "te"]),
        ("Polish and Spanish", ["pl", "es"]),
        ("English & Spanish", ["en", "es"]),
        ("English (Flexcare)", ["en"]),
        ("Chinese<br", ["zh"]),
        ("Medical Spanish", ["es"]),
        ("Medical Spanish (Mexico)", ["es"]),
    ),
)
def test_precleaning_qualifiers_and_compound_expansion(raw_text, expected_codes):
    """Pre-cleaning, proficiency/qualifier stripping, and compound splitting resolve expected codes."""
    expanded = expand_language_values({"text": raw_text})
    assert [identity[1] for identity, _canonical in expanded] == expected_codes


@pytest.mark.parametrize(
    ("raw_typo", "expected_code"),
    (
        ("Gujrati", "gu"),
        ("Gujurati", "gu"),
        ("Gujarathi", "gu"),
        ("Guajarati", "gu"),
        ("Guja", "gu"),
        ("Portugese", "pt"),
        ("Port", "pt"),
        ("Spainish", "es"),
        ("Spanich", "es"),
        ("Spannish", "es"),
        ("Spansih", "es"),
        ("Spanis", "es"),
        ("Spansh", "es"),
        ("TagalogFilipino", "tl"),
        ("Tagalo", "tl"),
        ("Hindhi", "hi"),
        ("Hndi", "hi"),
        ("Hindu", "hi"),
        ("Telgu", "te"),
        ("Telegu", "te"),
        ("Telagu", "te"),
        ("Pashtu", "ps"),
        ("Ordu", "ur"),
        ("Urdi", "ur"),
        ("Gujarti", "gu"),
        ("Gujrathi", "gu"),
        ("Cape Verde Creole", "kea"),
        ("Byelorussian", "be"),
        ("Russain", "ru"),
        ("Japanesee", "ja"),
        ("Ukranian", "uk"),
        ("Ibo", "ig"),
        ("Sindi", "sd"),
        ("rum", "ro"),
        ("hebr", "he"),
        ("mand", "cmn"),
        ("taiw", "nan"),
        ("afrika", "af"),
        ("grk", "el"),
    ),
)
def test_verified_typos_and_abbreviations_resolve(raw_typo, expected_code):
    """Audit-verified misspellings and payer abbreviations resolve to canonical BCP-47 codes."""
    normalized = normalize_language_value({"text": raw_typo})
    assert normalized is not None
    assert normalized[0] == ("code", expected_code)


@pytest.mark.parametrize(
    "junk_label",
    (
        "Medical interp vendor",
        "AT&T Services",
        "Language Line Interpretation Services",
        "Employees speak Spanish",
        "Employee speaks French",
        "Staff speak Spanish",
        "Office staff only",
        "Video or phone interpretation",
        "Remote service",
        "Online translation",
        "Hospital provided service",
        "Through a language service",
        "Hispanic",
        "Retired",
        "Non English",
        "To",
        "1453",
        "English based creoles and pidgins",
        "All available languages",
        "All languages offered",
        "All languages through service",
        "Access to multiple languages",
        "Undetermined",
        "Other",
        "All",
        "All Languages Available",
        "Multiple",
        "Yes",
        "No",
        "And",
        "Creoles",
        "Pidgins",
        "Creoles and Pidgins",
        "Modern",
        "Ancient",
        "Asian",
    ),
)
def test_non_language_and_interpreter_junk_suppressed(junk_label):
    """Non-language placeholders, interpreter vendors, and broken splits are suppressed."""
    assert normalize_language_value({"text": junk_label}) is None
    assert expand_language_values({"text": junk_label}) == []


def test_solo_junk_provider_flips_availability_to_not_reported():
    """When all reported languages are suppressed junk, category availability becomes not_reported."""
    profile_by_field, _ = _compose_languages(
        fhir_values=[
            ({"text": "Medical interp vendor"}, "payer-a"),
            ({"text": "Undetermined"}, "payer-b"),
            ({"text": "No"}, "payer-c"),
        ]
    )
    languages_group = profile_by_field["categories"]["languages"]
    assert languages_group["availability"] == "not_reported"
    assert languages_group["items"] == []


def test_guardrails_for_ambiguous_regional_labels_and_coded_no():
    """Ambiguous regional labels stay readable text and coded 'no' resolves to Norwegian."""
    for ambiguous_label in (
        "Indian",
        "Ghanaian",
        "Nigerian",
        "Jamaican",
        "Slavic",
        "Yugoslavian",
        "Formosan",
        "Cushite",
    ):
        normalized = normalize_language_value({"text": ambiguous_label})
        assert normalized is not None
        assert normalized[0] == ("text", language_label_key(ambiguous_label))
        assert normalized[1] == {"text": ambiguous_label}

    coded_norwegian = normalize_language_value({"codes": [{"system": "urn:ietf:bcp:47", "code": "no"}]})
    assert coded_norwegian is not None and coded_norwegian[0] == ("code", "no")
    assert normalize_language_value({"text": "No"}) is None


def test_text_subsumption_for_creole_and_philippine_labels():
    """Creole stays text standalone and subsumes into ht/kea; Philippine subsumes into Tagalog."""
    standalone_creole, _ = _compose_languages(fhir_values=[({"text": "Creole"}, "payer-a")])
    assert standalone_creole["categories"]["languages"]["items"][0]["value"] == {"text": "Creole"}

    subsumed_haitian, fhir_haitian = _compose_languages(
        fhir_values=[
            ({"text": "Creole"}, "payer-a"),
            ({"text": "French Creole"}, "payer-b"),
            ({"text": "Haitian Creole"}, "payer-c"),
        ]
    )
    assert [lang_item["display"] for lang_item in subsumed_haitian["categories"]["languages"]["items"]] == [
        "Haitian Creole"
    ]
    haitian_evidence = compose_provider_profile_evidence(
        state_projection=None,
        fhir_evidence=fhir_haitian,
        provider_profile=subsumed_haitian,
        page_category="languages",
    )
    assert haitian_evidence is not None
    assert len(haitian_evidence["sources"]["provider_directory_fhir"]["facts"]["language"]["items"]) == 3

    subsumed_cape_verdean, _ = _compose_languages(
        fhir_values=[
            ({"text": "Portuguese Creole"}, "payer-a"),
            ({"text": "Cape Verdean Creole"}, "payer-b"),
        ]
    )
    assert [lang_item["display"] for lang_item in subsumed_cape_verdean["categories"]["languages"]["items"]] == [
        "Cape Verdean Creole"
    ]
    assert subsumed_cape_verdean["categories"]["languages"]["items"][0]["value"]["codes"][0]["code"] == "kea"

    subsumed_philippine, _ = _compose_languages(
        fhir_values=[
            ({"text": "Philippine"}, "payer-a"),
            ({"text": "Tagalog"}, "payer-b"),
        ]
    )
    assert [lang_item["display"] for lang_item in subsumed_philippine["categories"]["languages"]["items"]] == [
        "Tagalog"
    ]


def test_deterministic_ui_language_ordering():
    """Languages sort preferred first, then English, then coded alphabetically, then unmapped text."""
    profile_by_field, _ = _compose_languages(
        fhir_values=[
            ({"text": "Nigerian"}, "payer-a"),
            ({"text": "Ghanaian"}, "payer-a"),
            ({"text": "Spanish"}, "payer-a"),
            ({"text": "Arabic"}, "payer-a"),
            ({"text": "English"}, "payer-a"),
            ({"text": "French", "preferred": True}, "payer-a"),
        ]
    )
    assert [item["display"] for item in profile_by_field["categories"]["languages"]["items"]] == [
        "French",
        "English",
        "Arabic",
        "Spanish",
        "Ghanaian",
        "Nigerian",
    ]


def test_write_time_expansion_in_fast_extract_nj_and_or():
    """Write-time extractors expand compound strings, deduplicate, and preserve preferred=True."""
    fhir_facts = extract_practitioner_facts(
        {
            "communications": [
                {"text": "Urdu/Hindi"},
                {"text": "Medical interp vendor"},
                {"text": "Urdu", "preferred": True},
            ]
        },
        profile_as_of="2026-12-22",
    )
    fhir_by_code = {
        fact_val["codes"][0]["code"]: fact_val for fact_type, _key, fact_val in fhir_facts if fact_type == "language"
    }
    assert sorted(fhir_by_code) == ["hi", "ur"]
    assert fhir_by_code["ur"].get("preferred") is True
    assert "preferred" not in fhir_by_code["hi"]

    source_record_by_field = {
        "record_id": "rec-1",
        "run_id": "run-1",
        "source_record_key": "state-test:rec-1",
        "matched_npi": SYNTHETIC_NPI,
        "source_key": "state-test",
    }
    evidence_by_field = {"run_id": "run-1", "artifact_id": "art-1", "source_url": "https://example.test/profile"}
    nj_facts = _emit_nj_language_facts(
        {"languages": ["Urdu/Hindi", "Urdu", "Farsi", "Persian", "Undetermined"]},
        source_record_by_field,
        evidence_by_field,
    )
    assert [fact["display"] for fact in nj_facts] == ["Urdu", "Hindi", "Persian"]

    or_facts = _emit_or_demographics_and_languages(
        {"header": {"gender": ""}, "languages": ["Spanish/English Bilingual", "Spanish", "AT&T Services"]},
        source_record_by_field,
        evidence_by_field,
    )
    assert [fact["display"] for fact in or_facts] == ["Spanish", "English"]


@pytest.mark.parametrize(
    ("raw_label", "expected_code"),
    (
        ("Serbian (Latin)", "sr"),
        ("Bosnian (Latin)", "bs"),
        ("Uzbek (Latin)", "uz"),
        ("Malay (Latin)", "ms"),
        ("Hausa (Latin)", "ha"),
        ("Taiwanese Mandarin", "cmn"),
        ("Mexican Spanish", "es"),
        ("Latin American Spanish", "es"),
        ("Canadian French", "fr"),
        ("Swiss French", "fr"),
        ("Belgian French", "fr"),
        ("Swiss German", "de"),
        ("Austrian German", "de"),
        ("European Portuguese", "pt"),
        ("American English", "en"),
        ("British English", "en"),
        ("Creole (Cape Verdean)", "kea"),
        ("Creole (Haitian)", "ht"),
        ("Spanish (Mexico, Puerto Rico)", "es"),
        ("Fluently Spanish", "es"),
        ("Spanish fluently", "es"),
        ("Moderate French", "fr"),
        ("A little German", "de"),
        ("Aramaic", "arc"),
        ("Neo-Aramaic", "arc"),
        ("International Sign", "ils"),
        ("Afar", "aa"),
        ("Chamorro", "ch"),
        ("Sango", "sg"),
        ("Tongan", "to"),
        ("Tonga", "to"),
        ("Vai", "vai"),
        ("Ido", "io"),
        ("Inupiaq", "ik"),
        ("Achinese", "ace"),
        ("zh-hans", "zh-Hans"),
        ("zh-hant", "zh-Hant"),
    ),
)
def test_clinical_script_regional_creole_and_extended_iso_mappings(raw_label, expected_code):
    """Script qualifiers, regional varieties, inverted creoles, and DEV ISO entries map accurately."""
    expanded = expand_language_values({"text": raw_label})
    assert [identity for identity, _canonical in expanded] == [("code", expected_code)]


def test_sign_language_guardrails_and_parenthetical_compound_children():
    """Sign languages never fabricate oral languages; Chinese parenthetical children split cleanly."""
    for sign_label in (
        "French Sign Language",
        "Spanish Sign Language",
        "Chinese Sign Language",
        "Sign Language (French)",
    ):
        expanded = expand_language_values({"text": sign_label})
        assert len(expanded) == 1
        identity, canonical_by_field = expanded[0]
        assert identity[0] == "text"
        assert "codes" not in canonical_by_field

    assert [identity[1] for identity, _c in expand_language_values({"text": "Chinese (Mandarin, Cantonese)"})] == [
        "cmn",
        "yue",
    ]
    assert [identity[1] for identity, _c in expand_language_values({"text": "Chinese (Mandarin/Cantonese)"})] == [
        "cmn",
        "yue",
    ]
    assert [identity[1] for identity, _c in expand_language_values({"text": "Marathi, Gujrathi"})] == ["mr", "gu"]
    repeated_compound = expand_language_values({"text": "Urdu/Hindi", "display": "URDU/HINDI"})
    assert [identity[1] for identity, _c in repeated_compound] == ["ur", "hi"]


def test_unmapped_text_casing_and_coded_tongan_vs_text_to():
    """Multi-word unmapped labels normalize casing cleanly and coded 'to' resolves to Tongan."""
    french_creole = normalize_language_value({"text": "French creole"})
    assert french_creole is not None and french_creole[1] == {"text": "French Creole"}
    portuguese_creole = normalize_language_value({"text": "Portuguese creole"})
    assert portuguese_creole is not None and portuguese_creole[1] == {"text": "Portuguese Creole"}

    coded_tongan = normalize_language_value({"codes": [{"system": "urn:ietf:bcp:47", "code": "to"}]})
    assert coded_tongan is not None and coded_tongan[0] == ("code", "to")
    assert normalize_language_value({"text": "to"}) is None


def test_generalized_umbrella_code_display_upgrade_without_mismatch():
    """Umbrella zh/sh/sgn codes upgrade to unambiguous child display codes without false warnings."""
    cantonese = normalize_language_value(
        {"codes": [{"system": "urn:ietf:bcp:47", "code": "zh", "display": "Cantonese"}]}
    )
    assert cantonese is not None
    assert cantonese[0] == ("code", "yue")
    assert "normalization_warning" not in cantonese[1]

    croatian = normalize_language_value({"codes": [{"system": "urn:ietf:bcp:47", "code": "sh", "display": "Croatian"}]})
    assert croatian is not None
    assert croatian[0] == ("code", "hr")
    assert "normalization_warning" not in croatian[1]

    zh_tw_mandarin = normalize_language_value(
        {"codes": [{"system": "urn:ietf:bcp:47", "code": "zh-TW", "display": "Mandarin"}]}
    )
    assert zh_tw_mandarin is not None
    assert zh_tw_mandarin[0] == ("code", "zh-TW")
    assert "normalization_warning" not in zh_tw_mandarin[1]


def test_multi_child_subsumption_preserves_source_attribution_and_evidence():
    """Source-matching parents fold into their sibling; ambiguous third-party parents never inflate counts."""
    raw_fhir_values = [
        ({"text": "Mandarin"}, "payer-a"),
        ({"text": "Cantonese"}, "payer-b"),
        ({"text": "Traditional Chinese"}, "payer-b"),
        ({"text": "Chinese"}, "payer-c"),
    ]
    profile_by_field, fhir_profile_by_field = _compose_languages(fhir_values=raw_fhir_values)
    language_items = profile_by_field["categories"]["languages"]["items"]
    assert [lang_item["display"] for lang_item in language_items] == ["Cantonese", "Mandarin Chinese"]

    cantonese_item = next(lang_item for lang_item in language_items if lang_item["display"] == "Cantonese")
    mandarin_item = next(lang_item for lang_item in language_items if lang_item["display"] == "Mandarin Chinese")
    assert cantonese_item["source_ids"] == ["payer-b"]
    assert cantonese_item["source_count"] == 1
    assert cantonese_item["independent_source_count"] == 1
    assert mandarin_item["source_ids"] == ["payer-a"]
    assert mandarin_item["source_count"] == 1
    assert mandarin_item["independent_source_count"] == 1
    assert mandarin_item["assertion_count"] == 1

    evidence_by_field = compose_provider_profile_evidence(
        state_projection=None,
        fhir_evidence=fhir_profile_by_field,
        provider_profile=profile_by_field,
        page_category="languages",
    )
    assert evidence_by_field is not None
    raw_evidence_values = [
        lang_item["value"]
        for lang_item in evidence_by_field["sources"]["provider_directory_fhir"]["facts"]["language"]["items"]
    ]
    assert raw_evidence_values == [val for val, _src in raw_fhir_values]


def test_sign_qualified_parenthetical_stays_unmapped_text():
    """Sign-qualified parentheticals must not fabricate spoken fluency while non-sign qualifiers still resolve."""
    sign_qualified = expand_language_values({"text": "Spanish (sign language only)"})
    assert len(sign_qualified) == 1
    assert sign_qualified[0][0][0] == "text"
    assert sign_qualified[0][1]["text"] == "Spanish (Sign Language Only)"

    plan_qualified = expand_language_values({"text": "English (Flexcare)"})
    assert [ident for ident, _canon in plan_qualified] == [("code", "en")]


def test_ambiguous_state_parent_retains_evidence_without_inflating_child_counts():
    """Unmatched state-parent records remain in evidence without inflating child support counts."""
    state_projection_by_field = _state_language_projection(["Chinese"], source_key="state-test")
    state_projection_by_field["evidence"] = {
        "source_key": "state-test",
        "records": [{"source_record_id": "state-test:rec-1", "raw": "Chinese"}],
    }
    raw_fhir_values = [
        ({"text": "Mandarin"}, "payer-a"),
        ({"text": "Cantonese"}, "payer-b"),
    ]
    fhir_profile_by_field = {
        "generation_id": "fhir-gen-state-parent",
        "facts": {
            "language": {
                "items": [_fhir_language_fact(val, source_id=src) for val, src in raw_fhir_values],
                "total": len(raw_fhir_values),
                "truncated": False,
            }
        },
        "sources": [{"source_id": src, "endpoint_id": f"ep-{src}"} for src in ("payer-a", "payer-b")],
    }
    profile_by_field = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=state_projection_by_field,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["languages"],
    )
    language_items = profile_by_field["categories"]["languages"]["items"]
    assert [lang_item["display"] for lang_item in language_items] == ["Cantonese", "Mandarin Chinese"]
    for lang_item in language_items:
        assert lang_item["source_count"] == 1
        assert lang_item["independent_source_count"] == 1
        assert lang_item["assertion_count"] == 1
        assert lang_item["source_kinds"] == ["provider_directory_fhir"]

    evidence_by_field = compose_provider_profile_evidence(
        state_projection=state_projection_by_field,
        fhir_evidence=fhir_profile_by_field,
        provider_profile=profile_by_field,
        page_category="languages",
    )
    assert evidence_by_field is not None
    state_records = evidence_by_field["sources"]["state_regulator"]["records"]
    assert [state_rec["source_record_id"] for state_rec in state_records] == ["state-test:rec-1"]


def test_fast_extract_merges_normalization_warning_independently_of_preferred():
    """Duplicate communications retain multiple_source_language_codes over source_code_display_mismatch."""
    from process.provider_directory_profile_fast_extract import _extract_practitioner_languages

    extracted = _extract_practitioner_languages(
        {
            "communications": [
                {"text": "English"},
                {"codes": [{"code": "en", "display": "Spanish"}]},
                {"codes": [{"code": "en"}, {"code": "es"}], "preferred": True},
            ]
        }
    )
    assert len(extracted) == 1
    _fact_type, _fact_key, language_by_field = extracted[0]
    assert language_by_field["preferred"] is True
    assert language_by_field["normalization_warning"] == "multiple_source_language_codes"

    clean_extracted = _extract_practitioner_languages({"communications": [{"text": "English"}, {"code": "en"}]})
    assert len(clean_extracted) == 1
    assert "normalization_warning" not in clean_extracted[0][2]

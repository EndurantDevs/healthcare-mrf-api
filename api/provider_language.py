# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Canonical provider-language values shared by profile composition and evidence."""

from __future__ import annotations

import html
import re
from collections.abc import Mapping
from typing import Any

from api.provider_language_synonyms import (
    CODE_BY_ALIAS,
    DISPLAY_BY_CODE,
    LANGUAGE_BY_LABEL_KEY,
    NON_LANGUAGE_LABEL_KEYS,
    NON_LANGUAGE_PATTERN_RE,
    PARENT_BY_CHILD_CODE,
    SPACE_SPLITTABLE_LANGUAGE_KEYS,
    UNKNOWN_CODE_KEYS,
    language_label_key,
)

BCP47_SYSTEM = "urn:ietf:bcp:47"

_HISTORICAL_FRENCH_CODES = frozenset({"fro", "frm"})
_UMBRELLA_PARENT_CODES = frozenset(PARENT_BY_CHILD_CODE.values())
_SCRIPT_QUALIFIER_KEYS = frozenset({"latin", "cyrillic", "arabic", "devanagari", "gurmukhi", "persian"})
_CREOLE_CHILD_CODES = frozenset({"ht", "kea"})
_SIGN_GUARD_TOKENS = frozenset({"sign", "signed"})
_LOWERCASE_CONNECTOR_WORDS = frozenset({"and", "in", "of", "or", "the"})

_WHITESPACE = re.compile(r"\s+")
_HTML_TAG_RE = re.compile(r"</?[a-zA-Z][^>]*>?")
_EDGE_PUNCT_RE = re.compile(r"^[\s.,;:|/\\\-_*]+|[\s.,;:|/\\\-_*]+$")
_NUMERIC_ONLY_LABEL = re.compile(r"^[0-9\s.,;/:+\-]+$")
_TRAILING_PAREN_RE = re.compile(r"^(?P<base>.+?)\s*\((?P<qualifier>[^()]+)\)\s*$")
_COMPOUND_DELIM_RE = re.compile(r"\s*(?:[/,;&+]|\band\b)\s*", re.IGNORECASE)
_BILINGUAL_WRAPPER_RE = re.compile(r"^(?:bilingual|multilingual)\s+|\s+(?:bilingual|multilingual)$", re.IGNORECASE)
_LEADING_PROFICIENCY_RE = re.compile(
    r"^(?:medical|clinical|conversational|basic|elementary|intermediate|advanced|limited|"
    r"moderate|a\s+little|some|minimal|working|fluent|fluently|functional|native|primary|"
    r"secondary|spoken|written|bilingual|multilingual|speaks)\b[\s:,-]*",
    re.IGNORECASE,
)
_TRAILING_PROFICIENCY_RE = re.compile(
    r"[\s:,-]*\b(?:only|bilingual|multilingual|fluent|fluently|proficiency|speaker|spoken|written|"
    r"conversational|basic|limited|medical|native|primary|secondary|intermediate|advanced|"
    r"elementary|working|functional)\b$",
    re.IGNORECASE,
)
_BCP47_TAG = re.compile(
    r"^(?P<primary>[A-Za-z]{2,8})"
    r"(?P<extlang>(?:-[A-Za-z]{3}){0,3})"
    r"(?P<script>-[A-Za-z]{4})?"
    r"(?P<region>-(?:[A-Za-z]{2}|[0-9]{3}))?"
    r"(?P<variants>(?:-(?:[A-Za-z0-9]{5,8}|[0-9][A-Za-z0-9]{3}))*)"
    r"(?P<extensions>(?:-[0-9A-WY-Za-wy-z](?:-[A-Za-z0-9]{2,8})+)*)"
    r"(?P<private>-(?:x|X)(?:-[A-Za-z0-9]{1,8})+)?$"
)


def _text(value: Any) -> str:
    if value in (None, "", [], {}) or isinstance(value, (Mapping, list, tuple, set)):
        return ""
    return _WHITESPACE.sub(" ", str(value)).strip()


def _clean_raw_label(raw_label: str) -> str:
    unescaped = html.unescape(raw_label)
    without_tags = _HTML_TAG_RE.sub(" ", unescaped)
    collapsed = _WHITESPACE.sub(" ", without_tags).strip()
    return _EDGE_PUNCT_RE.sub("", collapsed).strip()


def _label_key(value: Any) -> str:
    return language_label_key(_text(value))


def _is_non_language_label(cleaned_label: str) -> bool:
    if not cleaned_label:
        return True
    if _NUMERIC_ONLY_LABEL.fullmatch(cleaned_label):
        return True
    if NON_LANGUAGE_PATTERN_RE.search(cleaned_label):
        return True
    return language_label_key(cleaned_label) in NON_LANGUAGE_LABEL_KEYS


def _readable_unmapped_label(value: str) -> str:
    label = _clean_raw_label(value)
    if not label:
        return ""
    if label.isupper() or label.islower():
        return label.title()
    words = label.split(" ")
    normalized_words = [
        word.title() if word.islower() and (idx == 0 or word not in _LOWERCASE_CONNECTOR_WORDS) else word
        for idx, word in enumerate(words)
    ]
    return " ".join(normalized_words)


def _strip_proficiency_tokens(cleaned_label: str) -> str:
    trimmed = cleaned_label
    while True:
        updated = _LEADING_PROFICIENCY_RE.sub("", trimmed).strip()
        updated = _TRAILING_PROFICIENCY_RE.sub("", updated).strip()
        updated = _EDGE_PUNCT_RE.sub("", updated).strip()
        if updated == trimmed:
            return trimmed
        trimmed = updated


def _split_delimited_label(raw_text: str) -> list[tuple[str, str]]:
    segments = [_clean_raw_label(part) for part in _COMPOUND_DELIM_RE.split(raw_text)]
    meaningful_segments = [part for part in segments if part and not _is_non_language_label(part)]
    if not meaningful_segments:
        return []
    resolved_pairs: list[tuple[str, str]] = []
    for segment in meaningful_segments:
        matched = _resolve_single_label(segment)
        if matched is None:
            return []
        resolved_pairs.append(matched)
    return list(dict.fromkeys(resolved_pairs))


def _resolve_direct_or_parenthetical(cleaned: str) -> tuple[str, str] | None:
    direct_match = LANGUAGE_BY_LABEL_KEY.get(language_label_key(cleaned))
    if direct_match is not None:
        return direct_match
    paren_match = _TRAILING_PAREN_RE.fullmatch(cleaned)
    if paren_match is None:
        return None
    outer_key = language_label_key(paren_match.group("base"))
    inner_raw = paren_match.group("qualifier")
    inner_key = language_label_key(inner_raw)
    outer_match = LANGUAGE_BY_LABEL_KEY.get(outer_key)
    inner_match = LANGUAGE_BY_LABEL_KEY.get(inner_key)
    if outer_key == "creole" and inner_match is not None and inner_match[0] in _CREOLE_CHILD_CODES:
        return inner_match
    if outer_match is None:
        return None
    if inner_key in _SCRIPT_QUALIFIER_KEYS:
        return outer_match
    if inner_match is None:
        if any(token in _SIGN_GUARD_TOKENS for token in inner_key.split()):
            return None
        if _COMPOUND_DELIM_RE.search(inner_raw) and len(_split_delimited_label(inner_raw)) >= 2:
            return None
        return outer_match
    if inner_match[0] == outer_match[0]:
        return outer_match
    if PARENT_BY_CHILD_CODE.get(inner_match[0]) == outer_match[0]:
        return inner_match
    return None


def _resolve_single_label(raw_label: str) -> tuple[str, str] | None:
    cleaned = _clean_raw_label(raw_label)
    if _is_non_language_label(cleaned):
        return None
    direct_or_paren = _resolve_direct_or_parenthetical(cleaned)
    if direct_or_paren is not None:
        return direct_or_paren
    stripped = _strip_proficiency_tokens(cleaned)
    if stripped and stripped != cleaned and not _is_non_language_label(stripped):
        return _resolve_direct_or_parenthetical(stripped)
    return None


def _split_parenthetical_children(unwrapped: str) -> list[tuple[str, str]]:
    paren_match = _TRAILING_PAREN_RE.fullmatch(unwrapped)
    if paren_match is None:
        return []
    base_match = LANGUAGE_BY_LABEL_KEY.get(language_label_key(paren_match.group("base")))
    inner_raw = paren_match.group("qualifier")
    if base_match is None or not _COMPOUND_DELIM_RE.search(inner_raw):
        return []
    split_children = _split_delimited_label(inner_raw)
    if len(split_children) < 2:
        return []
    if all(code == base_match[0] or PARENT_BY_CHILD_CODE.get(code) == base_match[0] for code, _disp in split_children):
        return split_children
    return []


def _split_compound_label(cleaned_label: str) -> list[tuple[str, str]]:
    unwrapped = _BILINGUAL_WRAPPER_RE.sub("", cleaned_label).strip()
    unwrapped = _EDGE_PUNCT_RE.sub("", unwrapped).strip()
    if not unwrapped or _is_non_language_label(unwrapped):
        return []
    parenthetical_children = _split_parenthetical_children(unwrapped)
    if parenthetical_children:
        return parenthetical_children
    if _TRAILING_PAREN_RE.fullmatch(unwrapped) is not None:
        return []
    if _COMPOUND_DELIM_RE.search(unwrapped):
        return _split_delimited_label(unwrapped)
    if "(" in unwrapped or ")" in unwrapped:
        return []
    key_tokens = language_label_key(unwrapped).split()
    if any(token in _SIGN_GUARD_TOKENS for token in key_tokens):
        return []
    tokens = unwrapped.split()
    if len(tokens) == 2:
        left_key = language_label_key(tokens[0])
        right_key = language_label_key(tokens[1])
        if left_key in SPACE_SPLITTABLE_LANGUAGE_KEYS and right_key in SPACE_SPLITTABLE_LANGUAGE_KEYS:
            left_match = LANGUAGE_BY_LABEL_KEY.get(left_key)
            right_match = LANGUAGE_BY_LABEL_KEY.get(right_key)
            if left_match is not None and right_match is not None:
                return list(dict.fromkeys((left_match, right_match)))
    return []


def _has_valid_subtag_relationships(match: re.Match[str]) -> bool:
    primary = match.group("primary")
    if match.group("extlang") and len(primary) > 3:
        return False
    variants = [part.casefold() for part in (match.group("variants") or "").split("-") if part]
    if len(variants) != len(set(variants)):
        return False
    extension_tokens = [part.casefold() for part in (match.group("extensions") or "").split("-") if part]
    singletons = [token for token in extension_tokens if len(token) == 1]
    return len(singletons) == len(set(singletons))


def _code_from_candidate(code: str, system: str = "") -> str | None:
    normalized = code.strip().replace("_", "-")
    if _label_key(normalized) in UNKNOWN_CODE_KEYS:
        return None
    label_match = LANGUAGE_BY_LABEL_KEY.get(_label_key(normalized))
    if label_match:
        return label_match[0]
    alias = CODE_BY_ALIAS.get(normalized.casefold())
    if alias:
        return alias
    match = _BCP47_TAG.fullmatch(normalized)
    if match is None or not _has_valid_subtag_relationships(match):
        return None
    primary = match.group("primary").casefold()
    system_key = system.casefold()
    if "bcp" not in system_key and "ietf" not in system_key and primary not in DISPLAY_BY_CODE:
        return None
    canonical_parts = [CODE_BY_ALIAS.get(primary, primary)]
    canonical_parts.extend(part.casefold() for part in match.group("extlang").split("-") if part)
    if match.group("script"):
        canonical_parts.append(match.group("script")[1:].title())
    if match.group("region"):
        canonical_parts.append(match.group("region")[1:].upper())
    canonical_parts.extend(
        part.casefold()
        for group_name in ("variants", "extensions", "private")
        for part in (match.group(group_name) or "").split("-")
        if part
    )
    return "-".join(canonical_parts)


def _coding_items(value: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    raw_codes = value.get("codes")
    if raw_codes is None:
        raw_codes = value.get("coding")
    if isinstance(raw_codes, Mapping):
        return [raw_codes]
    if isinstance(raw_codes, list):
        return [entry for entry in raw_codes if isinstance(entry, Mapping)]
    if value.get("code") is not None:
        return [value]
    return []


def _labels(value: Any) -> list[str]:
    if isinstance(value, str):
        return [_text(value)] if _text(value) else []
    if not isinstance(value, Mapping):
        return []
    candidates: list[str] = []
    for field_name in ("language", "text", "display", "name", "label"):
        field_value = _text(value.get(field_name))
        if field_value:
            candidates.append(field_value)
    for coding in _coding_items(value):
        for field_name in ("display", "text"):
            field_value = _text(coding.get(field_name))
            if field_value:
                candidates.append(field_value)
    return list(dict.fromkeys(candidates))


def _matched_labels(labels: list[str]) -> list[tuple[str, str]]:
    matched_languages: list[tuple[str, str]] = []
    for label in labels:
        resolved = _resolve_single_label(label)
        if resolved is not None:
            matched_languages.append(resolved)
    return matched_languages


def _umbrella_child_upgrade(
    code: str,
    coding: Mapping[str, Any],
    fallback_label_matches: list[tuple[str, str]],
) -> str:
    if code not in _UMBRELLA_PARENT_CODES:
        return code
    coding_labels = [text for field_name in ("display", "text") if (text := _text(coding.get(field_name)))]
    coding_matches = _matched_labels(coding_labels)
    candidate_matches = coding_matches if coding_matches else fallback_label_matches
    child_codes = {
        matched_code for matched_code, _disp in candidate_matches if PARENT_BY_CHILD_CODE.get(matched_code) == code
    }
    if len(child_codes) == 1:
        return next(iter(child_codes))
    return code


def _matched_codes(
    raw_language: Any,
    label_matches: list[tuple[str, str]] | None = None,
) -> list[str]:
    if not isinstance(raw_language, Mapping):
        return []
    resolved_labels = label_matches or []
    label_primaries = {code.split("-", 1)[0] for code, _display in resolved_labels}
    matched_codes: list[str] = []
    for coding in _coding_items(raw_language):
        raw_code = _text(coding.get("code"))
        lowered_code = raw_code.casefold()
        if lowered_code in _HISTORICAL_FRENCH_CODES and "fr" in label_primaries:
            matched_codes.append("fr")
            continue
        code = _code_from_candidate(raw_code, _text(coding.get("system")))
        if code:
            matched_codes.append(_umbrella_child_upgrade(code, coding, resolved_labels))
    return matched_codes


def _is_compatible_code_and_label(primary_code: str, label_code: str | None) -> bool:
    if not label_code:
        return True
    label_primary = label_code.split("-", 1)[0]
    if label_primary == primary_code:
        return True
    return PARENT_BY_CHILD_CODE.get(label_code) == primary_code or PARENT_BY_CHILD_CODE.get(primary_code) == label_code


def _coded_language_by_field(
    code: str,
    labels: list[str],
    label_matches: list[tuple[str, str]],
    preferred: bool,
    has_multiple_matches: bool,
) -> dict[str, Any]:
    primary_code = code.split("-", 1)[0]
    display = DISPLAY_BY_CODE.get(code) or DISPLAY_BY_CODE.get(primary_code)
    if not display:
        display = _readable_unmapped_label(labels[0]) if labels else code
    language_by_field: dict[str, Any] = {
        "codes": [
            {
                "system": BCP47_SYSTEM,
                "code": code,
                "display": display,
            }
        ]
    }
    if preferred:
        language_by_field["preferred"] = True
    label_code = label_matches[0][0] if label_matches else None
    if has_multiple_matches:
        language_by_field["normalization_warning"] = "multiple_source_language_codes"
    elif not _is_compatible_code_and_label(primary_code, label_code):
        language_by_field["normalization_warning"] = "source_code_display_mismatch"
    return language_by_field


def _text_language_result(
    cleaned_display: str,
    preferred: bool,
) -> tuple[tuple[str, str], dict[str, Any]] | None:
    display = _readable_unmapped_label(cleaned_display)
    text_key = language_label_key(display)
    if not display or not text_key or _is_non_language_label(display):
        return None
    canonical_language_by_field: dict[str, Any] = {"text": display}
    if preferred:
        canonical_language_by_field["preferred"] = True
    return ("text", text_key), canonical_language_by_field


def normalize_language_value(
    raw_language: Any,
) -> tuple[tuple[str, str], dict[str, Any]] | None:
    """Return the provider-level language identity and canonical public value.

    Valid regional and script subtags are preserved. The unmodified source
    coding remains available through opt-in evidence.
    """
    labels = _labels(raw_language)
    label_matches = _matched_labels(labels)
    coded_matches = _matched_codes(raw_language, label_matches)
    coded_identities = set(coded_matches)
    label_identities = {matched_code for matched_code, _display in label_matches}
    has_multiple_matches = len(coded_identities) > 1 or len(label_identities) > 1
    code = coded_matches[0] if coded_matches else (label_matches[0][0] if label_matches else None)
    preferred = bool(isinstance(raw_language, Mapping) and raw_language.get("preferred") is True)
    if code:
        return (
            ("code", code),
            _coded_language_by_field(code, labels, label_matches, preferred, has_multiple_matches),
        )
    if not labels:
        return None
    meaningful_labels = [cleaned for label in labels if not _is_non_language_label(cleaned := _clean_raw_label(label))]
    if not meaningful_labels:
        return None
    return _text_language_result(meaningful_labels[0], preferred)


def expand_language_values(
    raw_language: Any,
) -> list[tuple[tuple[str, str], dict[str, Any]]]:
    """Expand single-label compound strings into multiple canonical languages when unambiguous."""
    labels = _labels(raw_language)
    label_matches = _matched_labels(labels)
    coded_matches = _matched_codes(raw_language, label_matches)
    distinct_label_keys = {key for label in labels if (key := language_label_key(label))}
    if coded_matches or len(distinct_label_keys) != 1 or label_matches:
        normalized = normalize_language_value(raw_language)
        return [normalized] if normalized is not None else []
    cleaned = _clean_raw_label(labels[0])
    if _is_non_language_label(cleaned):
        return []
    preferred = bool(isinstance(raw_language, Mapping) and raw_language.get("preferred") is True)
    split_pairs = _split_compound_label(cleaned)
    if split_pairs:
        expanded_results: list[tuple[tuple[str, str], dict[str, Any]]] = []
        for code, display in split_pairs:
            language_by_field: dict[str, Any] = {"codes": [{"system": BCP47_SYSTEM, "code": code, "display": display}]}
            if preferred:
                language_by_field["preferred"] = True
            expanded_results.append((("code", code), language_by_field))
        return expanded_results
    text_result = _text_language_result(cleaned, preferred)
    return [text_result] if text_result is not None else []


def language_identity(raw_language: Any) -> tuple[str, str] | None:
    """Return only the stable semantic identity for a language value."""
    normalized = normalize_language_value(raw_language)
    return normalized[0] if normalized else None


def fold_language_region_identity(identity: tuple[str, str] | None) -> tuple[str, str] | None:
    """Fold BCP-47 region subtags (e.g. en-US -> en, zh-Hant-TW -> zh-Hant) while preserving script subtags."""
    if identity is None or identity[0] != "code" or "-" not in identity[1]:
        return identity
    match = _BCP47_TAG.fullmatch(identity[1])
    if match is None or not match.group("region"):
        return identity
    if match.group("variants") or match.group("extensions") or match.group("private"):
        return identity
    folded_parts = [match.group("primary").casefold()]
    folded_parts.extend(part.casefold() for part in match.group("extlang").split("-") if part)
    if match.group("script"):
        folded_parts.append(match.group("script")[1:].title())
    return "code", "-".join(folded_parts)


def display_for_language_code(code: str) -> str | None:
    """Return the canonical English display label for a normalized BCP-47 code if known."""
    primary_code = code.split("-", 1)[0]
    return DISPLAY_BY_CODE.get(code) or DISPLAY_BY_CODE.get(primary_code)

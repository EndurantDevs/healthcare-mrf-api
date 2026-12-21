# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Extract hospital privileges and reported languages from retained BORIM profiles."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

_HOSPITAL_PLACEHOLDERS = frozenset(
    {
        "not reported",
        "none reported",
        "none",
        "n/a",
        "na",
        "other",
        "private office",
        "out of state hospital",
        "no hospital affiliation",
        "no hospital affiliations",
        "none at this time",
    }
)
_LANGUAGE_PLACEHOLDERS = frozenset(
    {
        "not reported",
        "none reported",
        "none",
        "n/a",
        "na",
        "other",
        "upon request",
        "trans. service",
        "trans service",
        "translation service",
        "translation services",
        "translation service offered through hospital",
        "available upon request",
        "interpreter",
        "interpreter service",
        "interpreter services",
    }
)
_LANGUAGE_NON_NAME_SUBSTRINGS = (
    "translation service",
    "trans. service",
    "trans service",
    "interpreter",
    "upon request",
    "through hospital",
    "please call",
    "contact office",
    "not reported",
    "none reported",
)
_LANGUAGE_TOKEN_ALIASES = {
    "chinese - mandarin": "Mandarin Chinese",
    "chinese - cantonese": "Cantonese",
    "cape verdian": "Cape Verdean Creole",
    "creole": "Haitian Creole",
    "haitian": "Haitian Creole",
    "cambodian": "Khmer",
    "sign language": "American Sign Language",
}


def _split_reported_tokens(raw_value: Any, *, error_code: str) -> list[str]:
    """Validate and split a comma-delimited BORIM text field while preserving order."""
    if raw_value is None:
        return []
    if not isinstance(raw_value, str):
        raise ValueError(error_code)
    seen_keys: set[str] = set()
    cleaned_tokens: list[str] = []
    for raw_token in raw_value.split(","):
        cleaned = " ".join(raw_token.split())
        folded = cleaned.casefold()
        if not cleaned or folded in seen_keys:
            continue
        seen_keys.add(folded)
        cleaned_tokens.append(cleaned)
    return cleaned_tokens


def _normalize_language_token(token: str) -> str | None:
    folded = token.casefold()
    if len(folded) < 2 or folded in _LANGUAGE_PLACEHOLDERS:
        return None
    if any(marker in folded for marker in _LANGUAGE_NON_NAME_SUBSTRINGS):
        return None
    return _LANGUAGE_TOKEN_ALIASES.get(folded, token)


def extract_privilege_facts(
    profile: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    build_fact: Callable[..., dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return normalized staff-privilege facts from BORIM hospitalAffiliations."""
    raw_value = profile.get("hospitalAffiliations")
    tokens = _split_reported_tokens(raw_value, error_code="massachusetts_profile_privileges_schema_invalid")
    hospitals = [token for token in tokens if len(token) >= 2 and token.casefold() not in _HOSPITAL_PLACEHOLDERS]
    return [
        build_fact(
            source_record,
            evidence,
            "privileges",
            {"institution": hospital_name},
            raw_value,
            index,
            [],
        )
        for index, hospital_name in enumerate(hospitals)
    ]


def extract_language_facts(
    profile: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    build_fact: Callable[..., dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return normalized language facts from BORIM availableTranslationServices."""
    raw_value = profile.get("availableTranslationServices")
    tokens = _split_reported_tokens(raw_value, error_code="massachusetts_profile_languages_schema_invalid")
    seen_languages: set[str] = set()
    languages: list[str] = []
    for token in tokens:
        normalized = _normalize_language_token(token)
        if not normalized:
            continue
        folded = normalized.casefold()
        if folded in seen_languages:
            continue
        seen_languages.add(folded)
        languages.append(normalized)
    return [
        build_fact(
            source_record,
            evidence,
            "languages",
            {"language": language_label},
            raw_value,
            index,
            [],
        )
        for index, language_label in enumerate(languages)
    ]

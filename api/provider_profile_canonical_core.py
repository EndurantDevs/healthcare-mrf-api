# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shared closed-clique canonicalization engine and text helpers for composed profiles."""

from __future__ import annotations

import copy
import hashlib
import json
import re
import unicodedata
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, MutableMapping
from dataclasses import dataclass
from datetime import date
from typing import Any

from api.provider_language_merge import _apply_provenance, _provenance_sets, fhir_support_count

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_ZERO_WIDTH_RE = re.compile(r"[\u200b\u200c\u200d\ufeff]")
_POSSESSIVE_RE = re.compile(r"(?:'|\u2019)s\b")
_TRAILING_THE_RE = re.compile(r"(?:,\s*the|\(\s*the\s*\))\s*$", re.IGNORECASE)
_TRAILING_DANGLING_PUNCT_RE = re.compile(r"[\s\-–—,:;/]+$")
_LEADING_BILLING_DIGITS_RE = re.compile(r"^[0-9]+(?=[a-z]{3})")
_ISO_DATE_RE = re.compile(r"^([0-9]{4})-([0-9]{2})-([0-9]{2})(?:[T ].*)?$")
_ISO_YEAR_MONTH_RE = re.compile(r"^([0-9]{4})-([0-9]{2})$")
_US_DATE_RE = re.compile(r"^([0-9]{2})/([0-9]{2})/([0-9]{4})$")
_US_MONTH_YEAR_RE = re.compile(r"^([0-9]{2})/([0-9]{4})$")
_CITY_STATE_RE = re.compile(r"^(?P<city>.+?),\s*(?P<state>[A-Za-z]{2})(?:\s+[0-9]{5}(?:-[0-9]{4})?)?$")

_PLACEHOLDER_TEXTS = frozenset(
    {
        "",
        "other",
        "unknown",
        "unspecified",
        "n a",
        "na",
        "none",
        "none reported",
        "none on file",
        "not reported",
        "not applicable",
        "not available",
        "no hospital affiliation",
        "no hospital affiliations",
        "no current hospital affiliation",
        "no current hospital affiliations",
        "no hospital privileges",
        "no privileges",
        "private office",
        "retired",
    }
)
_CORPORATE_SUFFIXES = frozenset(
    {
        "inc",
        "incorporated",
        "llc",
        "llp",
        "lp",
        "corp",
        "corporation",
        "ltd",
        "limited",
        "co",
        "pc",
        "pa",
        "pllc",
        "sc",
        "pl",
    }
)
_CLINICAL_DEGREE_ORG_SUFFIXES = frozenset({"md", "do", "dds", "dmd", "dpm"})
_FACILITY_TOKEN_EXPANSIONS_BY_TOKEN: dict[str, str] = {
    "hosp": "hospital",
    "hsp": "hospital",
    "med": "medical",
    "ctr": "center",
    "cntr": "center",
    "hlth": "health",
    "univ": "university",
    "mt": "mount",
    "mem": "memorial",
    "reg": "regional",
    "regl": "regional",
    "sys": "system",
    "inst": "institute",
    "gen": "general",
    "sch": "school",
    "schl": "school",
    "coll": "college",
    "dept": "department",
    "orthopaedic": "orthopedic",
    "orthopaedics": "orthopedics",
    "paediatric": "pediatric",
    "paediatrics": "pediatrics",
    "anaesthesia": "anesthesia",
    "specialsts": "specialists",
    "neurosurgical": "neurosurgery",
    "org": "organization",
    "assoc": "associates",
    "assocs": "associates",
    "grp": "group",
    "phy": "physicians",
    "phys": "physicians",
    "physician": "physicians",
    "svcs": "services",
    "svc": "services",
    "clnc": "clinic",
    "clin": "clinic",
    "prac": "practice",
    "fdn": "foundation",
}
_CT_CENTER_PRECEDING_TOKENS = frozenset({"health", "medical", "community", "care", "rehabilitation", "cancer", "heart"})
_PCP_SUFFIX_PRECEDING_TOKENS = frozenset({"center", "clinic", "group", "associates", "medicine", "practice", "health"})
_UNAMBIGUOUS_ORG_STATE_ABBREVS = frozenset(
    {"az", "ca", "ct", "fl", "il", "ks", "ky", "nj", "nv", "ny", "tn", "tx", "vt", "wi", "wv", "wy"}
)
_PREPOSITION_STATE_PREFIXES = frozenset({"of", "in"})
_TITLE_CASE_ACRONYMS = frozenset(
    {
        "MD",
        "DO",
        "DPM",
        "DDS",
        "DMD",
        "DC",
        "OD",
        "NP",
        "PA",
        "RN",
        "PHD",
        "MPH",
        "MBA",
        "FACS",
        "FACP",
        "FAAP",
        "PC",
        "SC",
        "LP",
        "LLP",
        "LLC",
        "PLLC",
        "INC",
        "CORP",
        "LTD",
        "ENT",
        "PCP",
        "OB",
        "GYN",
        "ICU",
        "NICU",
        "PICU",
        "ER",
        "ED",
        "OR",
        "GI",
        "CV",
        "PMR",
        "ABMS",
        "AOA",
        "ABIM",
        "ABS",
        "ABP",
        "ABOG",
        "ABFM",
        "ABPMR",
        "HCA",
        "CMS",
        "NPI",
        "CCN",
        "FFS",
        "HMO",
        "PPO",
        "EPO",
        "POS",
        "NYU",
        "UCLA",
        "UCSF",
        "UCSD",
        "USC",
        "UNC",
        "UVA",
        "UF",
        "OSU",
        "UT",
        "UPMC",
        "SUNY",
        "CUNY",
        "MUSC",
        "LSU",
        "PCOM",
        "LECOM",
        "VCOM",
        "NYIT",
        "NYMC",
        "TCOM",
        "AMC",
        "VA",
        "NIH",
        "US",
        "USA",
        "UK",
        "LIJ",
        "UTSW",
        "OHSU",
        "II",
        "III",
        "IV",
        "VI",
        "VII",
        "VIII",
    }
)
_TITLE_CASE_MINOR_WORDS = frozenset(
    {"of", "and", "the", "in", "at", "for", "on", "to", "by", "de", "la", "del", "van", "von"}
)
_MIXED_MINOR_FIX_RE = re.compile(r"(?<=\s)(Of|And|For|At|In|The)(?=\s)")
_VERIFIED_STATUSES = frozenset(
    {
        "abms_verified",
        "aoa_verified",
        "government_source",
        "primary_source_verified",
        "regulator_published",
        "regulator_verified",
        "verified_at_initial_licensure",
    }
)
_VERIFIED_ASSERTION_TYPES = frozenset(
    {
        "regulator_published_board_data",
        "regulator_record",
        "state_reported",
    }
)
_CMS_ADMIN_SOURCE_KINDS = frozenset(
    {
        "cms_doctors",
        "cms_facility_affiliation",
        "cms_pecos_enrollment",
    }
)
_METADATA_VALUE_FIELDS = frozenset({"jurisdiction", "as_of", "scope", "source_path", "certification_source"})
_US_STATE_BY_NAME: dict[str, str] = {
    "alabama": "AL",
    "alaska": "AK",
    "arizona": "AZ",
    "arkansas": "AR",
    "california": "CA",
    "colorado": "CO",
    "connecticut": "CT",
    "delaware": "DE",
    "district of columbia": "DC",
    "florida": "FL",
    "georgia": "GA",
    "hawaii": "HI",
    "idaho": "ID",
    "illinois": "IL",
    "indiana": "IN",
    "iowa": "IA",
    "kansas": "KS",
    "kentucky": "KY",
    "louisiana": "LA",
    "maine": "ME",
    "maryland": "MD",
    "massachusetts": "MA",
    "michigan": "MI",
    "minnesota": "MN",
    "mississippi": "MS",
    "missouri": "MO",
    "montana": "MT",
    "nebraska": "NE",
    "nevada": "NV",
    "new hampshire": "NH",
    "new jersey": "NJ",
    "new mexico": "NM",
    "new york": "NY",
    "north carolina": "NC",
    "north dakota": "ND",
    "ohio": "OH",
    "oklahoma": "OK",
    "oregon": "OR",
    "pennsylvania": "PA",
    "puerto rico": "PR",
    "rhode island": "RI",
    "south carolina": "SC",
    "south dakota": "SD",
    "tennessee": "TN",
    "texas": "TX",
    "utah": "UT",
    "vermont": "VT",
    "virginia": "VA",
    "washington": "WA",
    "west virginia": "WV",
    "wisconsin": "WI",
    "wyoming": "WY",
}
_VALID_STATE_CODES = frozenset(_US_STATE_BY_NAME.values())
_STATE_NAME_BY_LOWER_CODE: dict[str, str] = {code.lower(): name for name, code in _US_STATE_BY_NAME.items()}


@dataclass(frozen=True)
class CanonicalPolicy:
    """Declarative hooks defining one category's lossless canonicalization rules."""

    domain_tag: str
    eligible_types: frozenset[str]
    is_compatible: Callable[[Mapping[str, Any], Mapping[str, Any]], bool]
    core_identity: Callable[[Mapping[str, Any]], Any]
    corroborated_fields: Callable[[list[dict[str, Any]]], list[str]]
    prefer_key: Callable[[Mapping[str, Any]], tuple[Any, ...]] | None = None
    post_merge: Callable[[dict[str, Any], list[dict[str, Any]]], None] | None = None
    partition_key: Callable[[Mapping[str, Any]], Any] | None = None
    allow_same_source_merge: bool = False
    collapse_other_exact: bool = True
    allow_scalar_values: bool = False


def compact_text(raw_input: Any) -> str:
    """Collapse Unicode-normalized whitespace and strip zero-width characters."""
    if not isinstance(raw_input, str):
        return ""
    stripped = _ZERO_WIDTH_RE.sub("", unicodedata.normalize("NFKC", raw_input))
    return " ".join(stripped.split())


_NUCC_TOKEN_RE = re.compile(r"^[0-9]{3}[0-9A-Z]{6}X$")
_NOVA_SE_RE = re.compile(r"\bNova\s+Se\b", re.IGNORECASE)


def _title_case_word(word: str, *, is_first: bool) -> str:
    if not word:
        return word
    lead_punct = ""
    trail_punct = ""
    core = word
    while core and not core[0].isalnum():
        lead_punct += core[0]
        core = core[1:]
    while core and not core[-1].isalnum():
        trail_punct = core[-1] + trail_punct
        core = core[:-1]
    if not core:
        return word
    upper_core = core.upper()
    if upper_core in _TITLE_CASE_ACRONYMS or upper_core in _VALID_STATE_CODES or _NUCC_TOKEN_RE.fullmatch(upper_core):
        return f"{lead_punct}{upper_core}{trail_punct}"
    if upper_core in {"PM&R", "OB/GYN", "A&M"}:
        return f"{lead_punct}{upper_core}{trail_punct}"
    if "/" in core or "-" in core:
        sep = "/" if "/" in core else "-"
        pieces = [_title_case_word(part, is_first=(is_first and idx == 0)) for idx, part in enumerate(core.split(sep))]
        return f"{lead_punct}{sep.join(pieces)}{trail_punct}"
    lower_core = core.lower()
    if not is_first and lower_core in _TITLE_CASE_MINOR_WORDS:
        return f"{lead_punct}{lower_core}{trail_punct}"
    if lower_core.startswith("mc") and len(lower_core) >= 4 and lower_core[2].isalpha():
        cased = "Mc" + lower_core[2].upper() + lower_core[3:]
    elif lower_core.startswith("o'") and len(lower_core) >= 4 and lower_core[2].isalpha():
        cased = "O'" + lower_core[2].upper() + lower_core[3:]
    else:
        cased = lower_core[:1].upper() + lower_core[1:]
    return f"{lead_punct}{cased}{trail_punct}"


def _is_shouted_word(word: str) -> bool:
    core = word.strip(".,;:()[]{}-/\"'")
    if len(core) < 3 or not any(ch.isalpha() for ch in core):
        return False
    upper_core = core.upper()
    if upper_core in _TITLE_CASE_ACRONYMS or upper_core in _VALID_STATE_CODES or _NUCC_TOKEN_RE.fullmatch(upper_core):
        return False
    return core.isupper()


def clean_entity_display_case(raw_input: Any) -> str:
    """Normalize ALL-CAPS entity names/spans and strip trailing hyphens/(The) without mangling acronyms."""
    cleaned = compact_text(raw_input)
    if not cleaned:
        return ""
    cleaned = _TRAILING_THE_RE.sub("", cleaned).strip()
    cleaned = _TRAILING_DANGLING_PUNCT_RE.sub("", cleaned).strip()
    if not cleaned:
        return ""
    alpha_chars = [ch for ch in cleaned if ch.isalpha()]
    if not alpha_chars:
        return cleaned
    tokens = cleaned.split(" ")
    upper_ratio = sum(1 for ch in alpha_chars if ch.isupper()) / len(alpha_chars)
    if upper_ratio >= 0.85:
        result = " ".join(_title_case_word(tok, is_first=(idx == 0)) for idx, tok in enumerate(tokens))
        return _NOVA_SE_RE.sub("Nova Southeastern", result)
    shouted_count = sum(1 for tok in tokens if _is_shouted_word(tok))
    if shouted_count >= 2:
        fixed_tokens = [
            _title_case_word(tok, is_first=(idx == 0)) if _is_shouted_word(tok) else tok
            for idx, tok in enumerate(tokens)
        ]
        result = _MIXED_MINOR_FIX_RE.sub(lambda m: m.group(1).lower(), " ".join(fixed_tokens))
        return _NOVA_SE_RE.sub("Nova Southeastern", result)
    result = _MIXED_MINOR_FIX_RE.sub(lambda m: m.group(1).lower(), cleaned)
    return _NOVA_SE_RE.sub("Nova Southeastern", result)


def folded_alnum_text(raw_input: Any) -> str:
    """Fold case, strip accents and punctuation, and normalize ampersands."""
    cleaned = compact_text(raw_input)
    if not cleaned:
        return ""
    decomposed = unicodedata.normalize("NFKD", cleaned.casefold())
    without_marks = "".join(char for char in decomposed if not unicodedata.combining(char))
    with_and = without_marks.replace("&", " and ")
    return _NON_ALNUM_RE.sub(" ", with_and).strip()


def is_placeholder_text(raw_input: Any) -> bool:
    """Return True when the normalized string carries no real entity value."""
    return folded_alnum_text(raw_input) in _PLACEHOLDER_TEXTS


def normalize_state_code(raw_state: Any) -> str | None:
    """Normalize a 2-letter US state/territory code or full state name."""
    cleaned = compact_text(raw_state)
    if not cleaned:
        return None
    upper_code = cleaned.upper()
    if upper_code in _VALID_STATE_CODES:
        return upper_code
    return _US_STATE_BY_NAME.get(folded_alnum_text(cleaned))


def extract_location_parts(fact_value: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """Extract explicit normalized (city, state) from structured or composite location fields."""
    city = folded_alnum_text(fact_value.get("city")) or None
    state = normalize_state_code(fact_value.get("state") or fact_value.get("state_code"))
    if state is None or city is None:
        raw_location = compact_text(fact_value.get("location"))
        matched = _CITY_STATE_RE.fullmatch(raw_location) if raw_location else None
        if matched is not None:
            city = city or (folded_alnum_text(matched.group("city")) or None)
            state = state or normalize_state_code(matched.group("state"))
    return city, state


def _strip_org_suffix_tokens(tokens: list[str]) -> list[str]:
    stripped_tokens = list(tokens)
    if len(stripped_tokens) >= 3 and stripped_tokens[-1] == "sg" and stripped_tokens[-2] in _CORPORATE_SUFFIXES:
        stripped_tokens.pop()
    has_corp_suffix = False
    while len(stripped_tokens) > 1 and stripped_tokens[-1] in _CORPORATE_SUFFIXES:
        stripped_tokens.pop()
        has_corp_suffix = True
    if has_corp_suffix and len(stripped_tokens) > 2 and stripped_tokens[-1] in _CLINICAL_DEGREE_ORG_SUFFIXES:
        stripped_tokens.pop()
    if (
        len(stripped_tokens) > 2
        and stripped_tokens[-1] == "pcp"
        and stripped_tokens[-2] in _PCP_SUFFIX_PRECEDING_TOKENS
    ):
        stripped_tokens.pop()
    return stripped_tokens


def _expand_single_facility_token(
    token: str,
    token_idx: int,
    raw_tokens: list[str],
    prev_token: str,
) -> list[str]:
    token_count = len(raw_tokens)
    if token == "st" and token_idx < token_count - 1 and (token_idx == 0 or not raw_tokens[token_idx - 1].isdigit()):
        return ["saint"]
    if token == "ct" and token_idx == token_count - 1 and prev_token in _CT_CENTER_PRECEDING_TOKENS:
        return ["center"]
    if token_idx > 0 and token in _UNAMBIGUOUS_ORG_STATE_ABBREVS and token in _STATE_NAME_BY_LOWER_CODE:
        return _STATE_NAME_BY_LOWER_CODE[token].split()
    if token in _STATE_NAME_BY_LOWER_CODE and prev_token in _PREPOSITION_STATE_PREFIXES:
        return _STATE_NAME_BY_LOWER_CODE[token].split()
    return [_FACILITY_TOKEN_EXPANSIONS_BY_TOKEN.get(token, token)]


def _expand_facility_tokens(raw_tokens: list[str]) -> list[str]:
    expanded_tokens: list[str] = []
    for token_idx, token in enumerate(raw_tokens):
        prev_token = expanded_tokens[-1] if expanded_tokens else ""
        expanded_tokens.extend(_expand_single_facility_token(token, token_idx, raw_tokens, prev_token))
    return expanded_tokens


def normalize_facility_name(raw_name: Any) -> str | None:
    """Normalize a hospital, clinic, or school name while preserving campus/population qualifiers."""
    cleaned = compact_text(raw_name)
    if not cleaned:
        return None
    cleaned = _TRAILING_THE_RE.sub("", cleaned).strip()
    decomposed = unicodedata.normalize("NFKD", cleaned.casefold())
    without_marks = "".join(char for char in decomposed if not unicodedata.combining(char))
    without_possessive = _POSSESSIVE_RE.sub("", without_marks).replace("&", " and ")
    raw_tokens = _NON_ALNUM_RE.sub(" ", without_possessive).split()
    if not raw_tokens or " ".join(raw_tokens) in _PLACEHOLDER_TEXTS:
        return None
    raw_tokens[0] = _LEADING_BILLING_DIGITS_RE.sub("", raw_tokens[0]) or raw_tokens[0]
    if len(raw_tokens) > 1 and raw_tokens[0] == "the":
        raw_tokens = raw_tokens[1:]
    stripped_tokens = _strip_org_suffix_tokens(raw_tokens)
    expanded_tokens = _expand_facility_tokens(stripped_tokens)
    expanded_tokens = _strip_org_suffix_tokens(expanded_tokens)
    if len(expanded_tokens) > 2:
        non_and_tokens = [tok for tok in expanded_tokens if tok != "and"]
        if len(non_and_tokens) >= 2:
            expanded_tokens = non_and_tokens
    normalized = " ".join(expanded_tokens).strip()
    return None if normalized in _PLACEHOLDER_TEXTS else normalized


def extract_year(raw_date: Any, *, precision: Any = None) -> int | None:
    """Extract a validated 4-digit calendar year without guessing unparsed formats."""
    if precision == "source" or raw_date in (None, "") or isinstance(raw_date, bool):
        return None
    if isinstance(raw_date, int):
        return raw_date if 1800 <= raw_date <= 9999 else None
    text_value = compact_text(str(raw_date))
    if not text_value:
        return None
    if len(text_value) == 4 and text_value.isascii() and text_value.isdigit():
        year_num = int(text_value)
        return year_num if 1800 <= year_num <= 9999 else None
    parsed_year = _parsed_calendar_year(text_value)
    return parsed_year if parsed_year is not None and 1800 <= parsed_year <= 9999 else None


def _parsed_calendar_year(text_value: str) -> int | None:
    iso_match = _ISO_DATE_RE.fullmatch(text_value)
    if iso_match is not None:
        year_num, month_num, day_num = map(int, iso_match.groups())
        try:
            return date(year_num, month_num, day_num).year
        except ValueError:
            return None
    ym_match = _ISO_YEAR_MONTH_RE.fullmatch(text_value)
    if ym_match is not None:
        year_num, month_num = map(int, ym_match.groups())
        return year_num if 1 <= month_num <= 12 else None
    us_match = _US_DATE_RE.fullmatch(text_value)
    if us_match is not None:
        month_num, day_num, year_num = map(int, us_match.groups())
        try:
            return date(year_num, month_num, day_num).year
        except ValueError:
            return None
    us_my_match = _US_MONTH_YEAR_RE.fullmatch(text_value)
    if us_my_match is not None:
        month_num, year_num = map(int, us_my_match.groups())
        return year_num if 1 <= month_num <= 12 else None
    return None


def visibility_key(fact: Mapping[str, Any]) -> tuple[bool, bool]:
    """Return the immutable visibility boundary tuple for one profile fact."""
    return bool(fact.get("sensitive")), bool(fact.get("public_default"))


def _string_set(raw_collection: Any) -> set[str]:
    if not isinstance(raw_collection, list):
        return set()
    return {str(entry) for entry in raw_collection if entry}


def _enrich_source_assertions(fact: Mapping[str, Any]) -> dict[str, Any]:
    """Preserve original values, displays, and record identities on each assertion."""
    enriched = copy.deepcopy(dict(fact))
    source_kinds, source_ids, record_ids = _provenance_sets([fact])
    if record_ids and not source_kinds:
        enriched["source_kinds"] = ["state_regulator"]
        source_kinds = {"state_regulator"}
    assertions = enriched.get("assertions") or [
        {
            "source_kind": source_kind,
            "assertion_type": fact.get("assertion_type"),
            "verification_status": fact.get("verification_status"),
        }
        for source_kind in enriched.get("source_kinds", [])
    ]
    existing_non_fhir_ids = {
        source_id
        for assertion in assertions
        if isinstance(assertion, Mapping) and assertion.get("source_kind") != "provider_directory_fhir"
        for source_id in _string_set(assertion.get("source_ids"))
    }
    for assertion in assertions:
        if not isinstance(assertion, dict) or "value" in assertion:
            continue
        is_fhir_assertion = assertion.get("source_kind") == "provider_directory_fhir"
        if "quality_flags" in fact and not is_fhir_assertion:
            assertion.setdefault("quality_flags", copy.deepcopy(fact["quality_flags"]))
        assertion.setdefault("value", copy.deepcopy(fact["value"]))
        if fact.get("display") is not None:
            assertion.setdefault("display", fact["display"])
        if record_ids and not is_fhir_assertion:
            assertion.setdefault("source_record_ids", sorted(record_ids))
        elif not is_fhir_assertion and not source_ids:
            assertion.setdefault("source_record_ids", [])
        assertion_source_ids = sorted(source_ids - existing_non_fhir_ids) if is_fhir_assertion else sorted(source_ids)
        if assertion_source_ids:
            assertion.setdefault("source_ids", assertion_source_ids)
    enriched["assertions"] = assertions
    return enriched


def _fallback_source_id(source_kind: str) -> str:
    if source_kind == "state_regulator":
        return "florida-mqa"
    return f"kind:{source_kind}"


def _assertion_non_fhir_ids(assertion: Mapping[str, Any]) -> set[str]:
    source_kind = str(assertion.get("source_kind") or "")
    if source_kind == "provider_directory_fhir":
        return set()
    explicit_ids = _string_set(assertion.get("source_ids"))
    if explicit_ids:
        return explicit_ids
    return {_fallback_source_id(source_kind)} if source_kind else set()


def non_fhir_source_ids(facts: Iterable[Mapping[str, Any]]) -> set[str]:
    """Collect explicit or deterministic fallback non-FHIR source identities."""
    collected_ids: set[str] = set()
    for fact in facts:
        assertions = fact.get("assertions")
        if isinstance(assertions, list) and assertions:
            for assertion in assertions:
                if isinstance(assertion, Mapping):
                    collected_ids.update(_assertion_non_fhir_ids(assertion))
            continue
        non_fhir_kinds = _string_set(fact.get("source_kinds")) - {"provider_directory_fhir"}
        explicit_ids = _string_set(fact.get("source_ids")) if non_fhir_kinds else set()
        if explicit_ids:
            collected_ids.update(explicit_ids)
        else:
            collected_ids.update(_fallback_source_id(kind) for kind in non_fhir_kinds)
    return collected_ids


def has_overlapping_non_fhir_sources(left_group: list[dict[str, Any]], right_group: list[dict[str, Any]]) -> bool:
    """Prevent non-identical assertions from the same non-FHIR source from merging."""
    left_ids = non_fhir_source_ids(left_group)
    right_ids = non_fhir_source_ids(right_group)
    return bool(left_ids and right_ids and (left_ids & right_ids))


def authority_tier(fact: Mapping[str, Any]) -> int:
    """Rank source authority without ever promoting self-reported assertions."""
    verification_status = str(fact.get("verification_status") or "").strip().casefold()
    assertion_type = str(fact.get("assertion_type") or "").strip().casefold()
    if verification_status in _VERIFIED_STATUSES or assertion_type in _VERIFIED_ASSERTION_TYPES:
        return 0
    source_kinds = _string_set(fact.get("source_kinds"))
    if source_kinds & _CMS_ADMIN_SOURCE_KINDS:
        return 1
    if "state_regulator" in source_kinds:
        return 2
    return 3


def meaningful_field_count(fact_value: Any) -> int:
    """Count populated semantic fields, excluding transient source metadata keys."""
    if not isinstance(fact_value, Mapping):
        return 0 if fact_value in (None, "") else 1
    return sum(
        1
        for field_name, field_val in fact_value.items()
        if field_name not in _METADATA_VALUE_FIELDS and field_val not in (None, "", [], {})
    )


def default_preference_key(fact: Mapping[str, Any]) -> tuple[Any, ...]:
    """Deterministic winner priority: authority tier, richness, readable casing, JSON."""
    display_text = str(fact.get("display") or "").strip()
    is_empty_display = not display_text
    is_all_caps = bool(display_text) and display_text.isupper()
    return (
        authority_tier(fact),
        -meaningful_field_count(fact.get("value")),
        is_empty_display,
        is_all_caps,
        json.dumps(fact, sort_keys=True, default=str, separators=(",", ":")),
    )


def _endpoint_by_source_id(fhir_source_rows: Iterable[Mapping[str, Any]]) -> dict[str, str]:
    return {
        str(fhir_source.get("source_id")): str(fhir_source.get("endpoint_id"))
        for fhir_source in fhir_source_rows
        if fhir_source.get("source_id") and fhir_source.get("endpoint_id")
    }


def _non_fhir_source_count(facts: list[dict[str, Any]], assertions: list[dict[str, Any]]) -> int:
    distinct_identities: set[tuple[str, str]] = set()
    for assertion in assertions:
        source_kind = str(assertion.get("source_kind") or "")
        if source_kind == "provider_directory_fhir":
            continue
        assertion_source_ids = _string_set(assertion.get("source_ids"))
        if assertion_source_ids:
            for source_id in assertion_source_ids:
                distinct_identities.add((source_kind, source_id))
        else:
            distinct_identities.add((source_kind, ""))
    if distinct_identities:
        return len(distinct_identities)
    return len({kind for fact in facts for kind in _string_set(fact.get("source_kinds")) - {"provider_directory_fhir"}})


def _apply_support_counts(
    merged_fact: dict[str, Any],
    facts: list[dict[str, Any]],
    record_ids: set[str],
    endpoint_by_source_id: Mapping[str, str],
) -> None:
    assertions = merged_fact.get("assertions") or []
    if len(facts) <= 1:
        merged_fact.setdefault("assertion_count", max(len(record_ids), len(assertions), 1))
        return
    fhir_facts = [fact for fact in facts if "provider_directory_fhir" in _string_set(fact.get("source_kinds"))]
    if not fhir_facts:
        merged_fact["assertion_count"] = max(
            len(record_ids),
            len(assertions),
            *(int(fact.get("assertion_count") or 1) for fact in facts),
        )
        return
    pure_fhir_facts = [
        fact for fact in fhir_facts if _string_set(fact.get("source_kinds")) == {"provider_directory_fhir"}
    ]
    mixed_facts = [fact for fact in fhir_facts if _string_set(fact.get("source_kinds")) != {"provider_directory_fhir"}]
    non_fhir_assertions = [
        assertion for assertion in assertions if assertion.get("source_kind") != "provider_directory_fhir"
    ]
    non_fhir_ids = non_fhir_source_ids(facts)
    fhir_ids = {
        source_id
        for fact in fhir_facts
        for source_id in _string_set(fact.get("source_ids"))
        if source_id not in non_fhir_ids
    }
    non_fhir_support = max(len(record_ids), len(non_fhir_assertions))
    pure_fhir_floor = max((fhir_support_count(fact) for fact in pure_fhir_facts), default=0)
    fhir_support = max(len(fhir_ids), pure_fhir_floor, 1)
    merged_fact["assertion_count"] = max(
        non_fhir_support + fhir_support,
        *(int(fact.get("assertion_count") or 1) for fact in facts),
    )
    non_fhir_sources = _non_fhir_source_count(facts, assertions)
    if any(fact.get("source_count") is not None for fact in facts):
        pure_count_floor = max((int(fact.get("source_count") or 0) for fact in pure_fhir_facts), default=0)
        mixed_count_floor = max((int(fact.get("source_count") or 0) for fact in mixed_facts), default=0)
        merged_fact["source_count"] = max(
            mixed_count_floor,
            non_fhir_sources + max(len(fhir_ids), pure_count_floor, 1),
        )
    if any(fact.get("independent_source_count") is not None for fact in facts):
        fhir_endpoints = {endpoint_by_source_id[sid] for sid in fhir_ids if sid in endpoint_by_source_id}
        pure_indep_floor = max((int(fact.get("independent_source_count") or 0) for fact in pure_fhir_facts), default=0)
        mixed_indep_floor = max((int(fact.get("independent_source_count") or 0) for fact in mixed_facts), default=0)
        merged_fact["independent_source_count"] = max(
            mixed_indep_floor,
            non_fhir_sources + max(len(fhir_endpoints), pure_indep_floor, 1),
        )


def strip_cross_jurisdiction_metadata(merged_fact: dict[str, Any], facts: list[dict[str, Any]]) -> None:
    """Drop state-specific jurisdiction/as_of from top-level value when merged across jurisdictions."""
    if len(facts) <= 1 or not isinstance(merged_fact.get("value"), dict):
        return
    distinct_jurisdictions = {
        compact_text(fact["value"].get("jurisdiction"))
        for fact in facts
        if isinstance(fact.get("value"), Mapping) and compact_text(fact["value"].get("jurisdiction"))
    }
    distinct_as_of_dates = {
        compact_text(fact["value"].get("as_of"))
        for fact in facts
        if isinstance(fact.get("value"), Mapping) and compact_text(fact["value"].get("as_of"))
    }
    distinct_scopes = {
        compact_text(fact["value"].get("scope"))
        for fact in facts
        if isinstance(fact.get("value"), Mapping) and compact_text(fact["value"].get("scope"))
    }
    if len(distinct_jurisdictions) > 1:
        merged_fact["value"].pop("jurisdiction", None)
        merged_fact["value"].pop("as_of", None)
        if len(distinct_scopes) > 1:
            merged_fact["value"].pop("scope", None)
    elif len(distinct_as_of_dates) > 1:
        merged_fact["value"].pop("as_of", None)
    elif len(distinct_scopes) > 1:
        merged_fact["value"].pop("scope", None)


def _exact_groups(facts: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    groups_by_key: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for fact in facts:
        exact_key = (
            fact.get("type"),
            visibility_key(fact),
            json.dumps(fact.get("value"), sort_keys=True, default=str, separators=(",", ":")),
        )
        groups_by_key.setdefault(exact_key, []).append(fact)
    return list(groups_by_key.values())


def _is_bridge_node(node_idx: int, candidates_by_index: Mapping[int, set[int]]) -> bool:
    neighbors = sorted(candidates_by_index[node_idx])
    for pos, left_neighbor in enumerate(neighbors):
        for right_neighbor in neighbors[pos + 1 :]:
            if right_neighbor not in candidates_by_index[left_neighbor]:
                return True
    return False


def _build_compatibility_graph(
    phase1_groups: list[list[dict[str, Any]]],
    is_compatible: Callable[[Mapping[str, Any], Mapping[str, Any]], bool],
    *,
    allow_same_source_merge: bool,
) -> tuple[dict[int, set[str]], dict[int, set[int]]]:
    group_count = len(phase1_groups)
    source_ids_by_index = {idx: non_fhir_source_ids(group) for idx, group in enumerate(phase1_groups)}
    candidates_by_index: dict[int, set[int]] = {idx: set() for idx in range(group_count)}
    for left_idx in range(group_count):
        left_ids = source_ids_by_index[left_idx]
        left_fact = phase1_groups[left_idx][0]
        for right_idx in range(left_idx + 1, group_count):
            right_ids = source_ids_by_index[right_idx]
            if not allow_same_source_merge and left_ids and right_ids and (left_ids & right_ids):
                continue
            if is_compatible(left_fact, phase1_groups[right_idx][0]):
                candidates_by_index[left_idx].add(right_idx)
                candidates_by_index[right_idx].add(left_idx)
    return source_ids_by_index, candidates_by_index


def _cluster_anchored_groups(
    group_count: int,
    bridge_indices: set[int],
    candidates_by_index: Mapping[int, set[int]],
) -> list[set[int]]:
    anchored_candidates_by_index = {
        idx: candidates_by_index[idx] - bridge_indices for idx in range(group_count) if idx not in bridge_indices
    }
    consumed_indices: set[int] = set()
    clusters: list[set[int]] = []
    for group_idx in range(group_count):
        if group_idx in bridge_indices or group_idx in consumed_indices:
            continue
        member_indices = {group_idx, *anchored_candidates_by_index[group_idx]}
        if all(anchored_candidates_by_index[member] == member_indices - {member} for member in member_indices):
            consumed_indices.update(member_indices)
            clusters.append(member_indices)
        else:
            clusters.append({group_idx})
            consumed_indices.add(group_idx)
    return clusters


def _absorb_and_cluster_bridges(
    stage1_clusters: list[set[int]],
    bridge_indices: set[int],
    candidates_by_index: Mapping[int, set[int]],
    source_ids_by_index: Mapping[int, set[str]],
    *,
    allow_same_source_merge: bool,
) -> None:
    unabsorbed_bridges: set[int] = set()
    for bridge_idx in sorted(bridge_indices):
        bridge_sources = source_ids_by_index[bridge_idx]
        matching_clusters = [
            cluster
            for cluster in stage1_clusters
            if all(member in candidates_by_index[bridge_idx] for member in cluster)
            and (allow_same_source_merge or not any(bridge_sources & source_ids_by_index[member] for member in cluster))
        ]
        if len(matching_clusters) == 1:
            matching_clusters[0].add(bridge_idx)
        else:
            unabsorbed_bridges.add(bridge_idx)

    consumed_bridge_indices: set[int] = set()
    for bridge_idx in sorted(unabsorbed_bridges):
        if bridge_idx in consumed_bridge_indices:
            continue
        bridge_neighbors = candidates_by_index[bridge_idx] & unabsorbed_bridges
        member_indices = {bridge_idx, *bridge_neighbors}
        is_bridge_clique = all(
            (candidates_by_index[member] & unabsorbed_bridges) == member_indices - {member} for member in member_indices
        )
        if is_bridge_clique:
            consumed_bridge_indices.update(member_indices)
            stage1_clusters.append(member_indices)
        else:
            consumed_bridge_indices.add(bridge_idx)
            stage1_clusters.append({bridge_idx})


def _closed_clique_groups(
    facts: list[dict[str, Any]],
    is_compatible: Callable[[Mapping[str, Any], Mapping[str, Any]], bool],
    *,
    allow_same_source_merge: bool = False,
) -> list[list[dict[str, Any]]]:
    """Two-stage anchored closed-clique merge with unambiguous wildcard absorption."""
    phase1_groups = _exact_groups(facts)
    source_ids_by_index, candidates_by_index = _build_compatibility_graph(
        phase1_groups,
        is_compatible,
        allow_same_source_merge=allow_same_source_merge,
    )
    group_count = len(phase1_groups)
    bridge_indices = {idx for idx in range(group_count) if _is_bridge_node(idx, candidates_by_index)}
    stage1_clusters = _cluster_anchored_groups(group_count, bridge_indices, candidates_by_index)
    _absorb_and_cluster_bridges(
        stage1_clusters,
        bridge_indices,
        candidates_by_index,
        source_ids_by_index,
        allow_same_source_merge=allow_same_source_merge,
    )
    return [
        [member_fact for member in sorted(cluster) for member_fact in phase1_groups[member]]
        for cluster in sorted(stage1_clusters, key=lambda cluster: min(cluster))
    ]


def _partition_groups(
    facts: list[dict[str, Any]],
    partition_key: Callable[[Mapping[str, Any]], Any],
) -> list[list[dict[str, Any]]]:
    """Deterministic O(N) partition-by-key grouping for single-entity categories."""
    groups_by_key: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    unkeyed_groups: list[list[dict[str, Any]]] = []
    for fact in facts:
        raw_key = partition_key(fact)
        if raw_key is None:
            unkeyed_groups.append([fact])
            continue
        bucket_key = (visibility_key(fact), raw_key)
        groups_by_key.setdefault(bucket_key, []).append(fact)
    return [*groups_by_key.values(), *unkeyed_groups]


def _merge_exact_only(facts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged_items: list[dict[str, Any]] = []
    for group_facts in _exact_groups(facts):
        merged_fact = copy.deepcopy(group_facts[0])
        source_kinds, source_ids, record_ids = _provenance_sets(group_facts)
        provenance_facts: list[Mapping[str, Any]] = list(group_facts)
        _apply_provenance(merged_fact, provenance_facts, source_kinds, source_ids, record_ids)
        merged_fact["assertion_count"] = max(
            len(record_ids), *(int(fact.get("assertion_count") or 1) for fact in group_facts)
        )
        merged_fact["quality_flags"] = sorted({flag for fact in group_facts for flag in fact.get("quality_flags", [])})
        merged_items.append(merged_fact)
    return merged_items


def _should_sort_assertions(facts: list[dict[str, Any]]) -> bool:
    if len(facts) <= 1:
        return False
    distinct_exact_keys = {
        (
            fact.get("type"),
            json.dumps(fact.get("value"), sort_keys=True, default=str, separators=(",", ":")),
        )
        for fact in facts
    }
    if len(distinct_exact_keys) > 1:
        return True
    source_id_sets = {tuple(sorted(_string_set(fact.get("source_ids")))) for fact in facts}
    if len(source_id_sets) > 1:
        return True
    single_source_ids = next(iter(source_id_sets))
    return not single_source_ids


def _build_merged_fact(
    group_facts: list[dict[str, Any]],
    core_count: int,
    policy: CanonicalPolicy,
    endpoint_by_source_id: Mapping[str, str],
) -> dict[str, Any]:
    prefer_fn = policy.prefer_key or default_preference_key
    preferred_fact = min(group_facts, key=prefer_fn)
    merged_fact = copy.deepcopy(preferred_fact)
    source_kinds, source_ids, record_ids = _provenance_sets(group_facts)
    provenance_facts: list[Mapping[str, Any]] = list(group_facts)
    _apply_provenance(merged_fact, provenance_facts, source_kinds, source_ids, record_ids)
    if merged_fact.get("assertions") and _should_sort_assertions(group_facts):
        merged_fact["assertions"].sort(key=lambda assertion: json.dumps(assertion, sort_keys=True, default=str))
    _apply_support_counts(merged_fact, group_facts, record_ids, endpoint_by_source_id)
    merged_fact["quality_flags"] = sorted({flag for fact in group_facts for flag in fact.get("quality_flags", [])})
    strip_cross_jurisdiction_metadata(merged_fact, group_facts)
    if policy.post_merge is not None and len(group_facts) > 1:
        policy.post_merge(merged_fact, group_facts)
    if len(group_facts) > 1 and len(merged_fact.get("assertions") or []) > 1:
        corroborated = policy.corroborated_fields(group_facts)
        if corroborated:
            merged_fact["corroborated_fields"] = corroborated
    core = policy.core_identity(preferred_fact)
    identity = (
        core
        if core is not None and core_count == 1
        else json.dumps(preferred_fact.get("value"), sort_keys=True, default=str, separators=(",", ":"))
    )
    merged_fact["logical_fact_key"] = hashlib.sha256(
        json.dumps([policy.domain_tag, visibility_key(preferred_fact), identity], sort_keys=True, default=str).encode()
    ).hexdigest()
    return merged_fact


def absorb_subsumed_facts(
    target_fact: dict[str, Any],
    subsumed_facts: list[dict[str, Any]],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Attach provenance and raw assertions from subsumed facts onto an already-kept target fact."""
    if not subsumed_facts:
        return
    endpoint_by_source_id = _endpoint_by_source_id(fhir_source_rows)
    combined_facts = [target_fact, *subsumed_facts]
    source_kinds, source_ids, record_ids = _provenance_sets(combined_facts)
    provenance_facts: list[Mapping[str, Any]] = list(combined_facts)
    _apply_provenance(target_fact, provenance_facts, source_kinds, source_ids, record_ids)
    if target_fact.get("assertions"):
        target_fact["assertions"].sort(key=lambda assertion: json.dumps(assertion, sort_keys=True, default=str))
    _apply_support_counts(target_fact, combined_facts, record_ids, endpoint_by_source_id)
    target_fact["quality_flags"] = sorted({flag for fact in combined_facts for flag in fact.get("quality_flags", [])})


def canonicalize_semantic_category(
    category_group: MutableMapping[str, Any],
    policy: CanonicalPolicy,
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Apply lossless two-phase closed-clique canonicalization to one profile category."""
    eligible_facts: list[dict[str, Any]] = []
    other_facts: list[dict[str, Any]] = []
    for raw_fact in category_group.get("items", []):
        if not isinstance(raw_fact, Mapping):
            continue
        is_eligible_value = isinstance(raw_fact.get("value"), Mapping) or (
            policy.allow_scalar_values and isinstance(raw_fact.get("value"), str)
        )
        if raw_fact.get("type") in policy.eligible_types and is_eligible_value:
            eligible_facts.append(_enrich_source_assertions(raw_fact))
        elif policy.collapse_other_exact:
            other_facts.append(_enrich_source_assertions(raw_fact))
        else:
            other_facts.append(copy.deepcopy(dict(raw_fact)))
    endpoint_by_id = _endpoint_by_source_id(fhir_source_rows)
    if policy.partition_key is not None:
        merged_groups = _partition_groups(eligible_facts, policy.partition_key)
    else:
        merged_groups = _closed_clique_groups(
            eligible_facts,
            policy.is_compatible,
            allow_same_source_merge=policy.allow_same_source_merge,
        )
    counts_by_core = Counter(
        (visibility_key(group_facts[0]), policy.core_identity(group_facts[0])) for group_facts in merged_groups
    )
    retained_other_facts = _merge_exact_only(other_facts) if policy.collapse_other_exact else other_facts
    canonical_eligible_facts = [
        _build_merged_fact(
            group_facts,
            counts_by_core[(visibility_key(group_facts[0]), policy.core_identity(group_facts[0]))],
            policy,
            endpoint_by_id,
        )
        for group_facts in merged_groups
    ]
    category_group["items"] = [*retained_other_facts, *canonical_eligible_facts]

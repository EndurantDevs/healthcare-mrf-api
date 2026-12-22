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
_POSSESSIVE_RE = re.compile(r"(?:'|\u2019)s\b")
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
    }
)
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
}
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


@dataclass(frozen=True)
class CanonicalPolicy:
    """Declarative hooks defining one category's lossless closed-clique merge rules."""

    domain_tag: str
    eligible_types: frozenset[str]
    is_compatible: Callable[[Mapping[str, Any], Mapping[str, Any]], bool]
    core_identity: Callable[[Mapping[str, Any]], Any]
    corroborated_fields: Callable[[list[dict[str, Any]]], list[str]]
    prefer_key: Callable[[Mapping[str, Any]], tuple[Any, ...]] | None = None
    post_merge: Callable[[dict[str, Any], list[dict[str, Any]]], None] | None = None
    collapse_other_exact: bool = True
    allow_scalar_values: bool = False


def compact_text(raw_input: Any) -> str:
    """Collapse Unicode-normalized whitespace for string inputs."""
    if not isinstance(raw_input, str):
        return ""
    return " ".join(unicodedata.normalize("NFKC", raw_input).split())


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


def normalize_facility_name(raw_name: Any) -> str | None:
    """Normalize a hospital, clinic, or school name while preserving campus/population qualifiers."""
    cleaned = compact_text(raw_name)
    if not cleaned:
        return None
    decomposed = unicodedata.normalize("NFKD", cleaned.casefold())
    without_marks = "".join(char for char in decomposed if not unicodedata.combining(char))
    without_possessive = _POSSESSIVE_RE.sub("", without_marks).replace("&", " and ")
    raw_tokens = _NON_ALNUM_RE.sub(" ", without_possessive).split()
    if not raw_tokens or " ".join(raw_tokens) in _PLACEHOLDER_TEXTS:
        return None
    if len(raw_tokens) > 1 and raw_tokens[0] == "the":
        raw_tokens = raw_tokens[1:]
    while len(raw_tokens) > 1 and raw_tokens[-1] in _CORPORATE_SUFFIXES:
        raw_tokens.pop()
    expanded_tokens: list[str] = []
    token_count = len(raw_tokens)
    for token_idx, token in enumerate(raw_tokens):
        if (
            token == "st"
            and token_idx < token_count - 1
            and (token_idx == 0 or not raw_tokens[token_idx - 1].isdigit())
        ):
            expanded_tokens.append("saint")
        else:
            expanded_tokens.append(_FACILITY_TOKEN_EXPANSIONS_BY_TOKEN.get(token, token))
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


def _closed_clique_groups(
    facts: list[dict[str, Any]],
    is_compatible: Callable[[Mapping[str, Any], Mapping[str, Any]], bool],
) -> list[list[dict[str, Any]]]:
    """Phase 1 exact collapse, followed by Phase 2 closed-clique semantic merge."""
    phase1_groups = _exact_groups(facts)
    group_count = len(phase1_groups)
    source_ids_by_index = {idx: non_fhir_source_ids(group) for idx, group in enumerate(phase1_groups)}
    candidates_by_index: dict[int, set[int]] = {idx: set() for idx in range(group_count)}
    for left_idx in range(group_count):
        left_ids = source_ids_by_index[left_idx]
        left_fact = phase1_groups[left_idx][0]
        for right_idx in range(left_idx + 1, group_count):
            right_ids = source_ids_by_index[right_idx]
            if left_ids and right_ids and (left_ids & right_ids):
                continue
            if is_compatible(left_fact, phase1_groups[right_idx][0]):
                candidates_by_index[left_idx].add(right_idx)
                candidates_by_index[right_idx].add(left_idx)
    consumed_indices: set[int] = set()
    merged_groups: list[list[dict[str, Any]]] = []
    for group_idx, phase1_group in enumerate(phase1_groups):
        if group_idx in consumed_indices:
            continue
        member_indices = {group_idx, *candidates_by_index[group_idx]}
        if all(candidates_by_index[member] == member_indices - {member} for member in member_indices):
            consumed_indices.update(member_indices)
            merged_groups.append(
                [member_fact for member in sorted(member_indices) for member_fact in phase1_groups[member]]
            )
        else:
            merged_groups.append(phase1_group)
        consumed_indices.add(group_idx)
    return merged_groups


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
    merged_groups = _closed_clique_groups(eligible_facts, policy.is_compatible)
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

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Conservatively corroborate education assertions without changing source facts."""

from __future__ import annotations

import copy
import hashlib
import json
import re
import unicodedata
from collections import Counter
from collections.abc import Mapping, MutableMapping
from datetime import date
from typing import Any

from api.provider_language_merge import _apply_provenance, _provenance_sets
from api.provider_profile_canonical_core import clean_entity_display_case, normalize_state_code

_INSTITUTION_ALIASES = {"eastern va med schl": "eastern virginia medical school"}
_TRAILING_LOCATION_RE = re.compile(
    r"(?:,\s*|\s+-\s+)([A-Za-z][A-Za-z .'-]{1,40}?)(?:,\s*|\s+)([A-Za-z]{2})\s*$",
    re.IGNORECASE,
)
_POSSESSIVE_RE = re.compile(r"(?:'|\u2019)s\b")
_PUNCTUATION_RE = re.compile(r"[.,\-/]+")
_PARENT_UNIVERSITY_ELLIPSIS_RE = re.compile(
    r"^(.+?)\s+university\s+(college|school)\s+of\s+((?:osteopathic\s+|podiatric\s+|dental\s+)?medicine)$"
)
_US_STATE_NAME_BY_CODE: dict[str, str] = {
    "AL": "alabama",
    "AK": "alaska",
    "AZ": "arizona",
    "AR": "arkansas",
    "CA": "california",
    "CO": "colorado",
    "CT": "connecticut",
    "DE": "delaware",
    "DC": "district of columbia",
    "FL": "florida",
    "GA": "georgia",
    "HI": "hawaii",
    "ID": "idaho",
    "IL": "illinois",
    "IN": "indiana",
    "IA": "iowa",
    "KS": "kansas",
    "KY": "kentucky",
    "LA": "louisiana",
    "ME": "maine",
    "MD": "maryland",
    "MA": "massachusetts",
    "MI": "michigan",
    "MN": "minnesota",
    "MS": "mississippi",
    "MO": "missouri",
    "MT": "montana",
    "NE": "nebraska",
    "NV": "nevada",
    "NH": "new hampshire",
    "NJ": "new jersey",
    "NM": "new mexico",
    "NY": "new york",
    "NC": "north carolina",
    "ND": "north dakota",
    "OH": "ohio",
    "OK": "oklahoma",
    "OR": "oregon",
    "PA": "pennsylvania",
    "PR": "puerto rico",
    "RI": "rhode island",
    "SC": "south carolina",
    "SD": "south dakota",
    "TN": "tennessee",
    "TX": "texas",
    "UT": "utah",
    "VT": "vermont",
    "VA": "virginia",
    "WA": "washington",
    "WV": "west virginia",
    "WI": "wisconsin",
    "WY": "wyoming",
}
_ELLIPSIS_BLOCKED_PREFIXES = frozenset(
    {
        "the",
        *_US_STATE_NAME_BY_CODE.values(),
        "albany",
        "atlanta",
        "austin",
        "baltimore",
        "boston",
        "buffalo",
        "charleston",
        "chicago",
        "cincinnati",
        "cleveland",
        "columbus",
        "dallas",
        "denver",
        "detroit",
        "houston",
        "los angeles",
        "louisville",
        "memphis",
        "miami",
        "minneapolis",
        "nashville",
        "new orleans",
        "norfolk",
        "philadelphia",
        "pittsburgh",
        "portland",
        "richmond",
        "san diego",
        "san francisco",
        "seattle",
        "stony brook",
    }
)
_SCHOOL_TOKEN_BY_ABBREV: dict[str, str] = {
    "univ": "university",
    "univer": "university",
    "coll": "college",
    "col": "college",
    "sch": "school",
    "schl": "school",
    "osteo": "osteopathic",
    "pod": "podiatric",
    "hlth": "health",
    "sci": "sciences",
    "scis": "sciences",
    "ctr": "center",
    "cntr": "center",
}
_MEDICINE_PRECEDING_TOKENS = frozenset({"of", "osteopathic", "podiatric", "dental", "veterinary", "clinical"})
_STATE_EXPANSION_PRECEDING_TOKENS = frozenset({"of", "eastern", "western", "northern", "southern", "central"})
_PLACEHOLDER_SCHOOLS = frozenset({"", "other", "unknown", "n/a", "n a", "na", "not reported"})


def _text_key(value: object) -> str:
    return " ".join(unicodedata.normalize("NFKC", str(value)).casefold().split())


def _expand_school_tokens(raw_tokens: list[str]) -> list[str]:
    expanded_tokens: list[str] = []
    for token in raw_tokens:
        prev_token = expanded_tokens[-1] if expanded_tokens else ""
        if prev_token == "nova" and token == "se":
            expanded_tokens.append("southeastern")
            continue
        if token == "med":
            expanded_tokens.append("medicine" if prev_token in _MEDICINE_PRECEDING_TOKENS else "medical")
            continue
        upper_token = token.upper()
        if prev_token in _STATE_EXPANSION_PRECEDING_TOKENS and upper_token in _US_STATE_NAME_BY_CODE:
            expanded_tokens.extend(_US_STATE_NAME_BY_CODE[upper_token].split())
            continue
        expanded_tokens.append(_SCHOOL_TOKEN_BY_ABBREV.get(token, token))
    return expanded_tokens


def _normalize_school(raw_school: object) -> tuple[str | None, str | None]:
    """Normalize a medical school name and return (normalized_name, extracted_state_code)."""
    if not isinstance(raw_school, str):
        return None, None
    cleaned = unicodedata.normalize("NFKC", raw_school).strip()
    if not cleaned:
        return None, None
    extracted_state: str | None = None
    location_match = _TRAILING_LOCATION_RE.search(cleaned)
    if location_match is not None:
        candidate_state = location_match.group(2).upper()
        if candidate_state in _US_STATE_NAME_BY_CODE:
            extracted_state = candidate_state
            cleaned = cleaned[: location_match.start()].strip()
    if _text_key(cleaned) in _PLACEHOLDER_SCHOOLS:
        return None, extracted_state
    decomposed = unicodedata.normalize("NFKD", cleaned.casefold())
    without_marks = "".join(char for char in decomposed if not unicodedata.combining(char))
    without_possessive = _POSSESSIVE_RE.sub("", without_marks).replace("&", " and ")
    spaced = " ".join(_PUNCTUATION_RE.sub(" ", without_possessive).split())
    if spaced in _PLACEHOLDER_SCHOOLS:
        return None, extracted_state
    aliased = _INSTITUTION_ALIASES.get(spaced, spaced)
    normalized = " ".join(_expand_school_tokens(aliased.split()))
    if normalized in _PLACEHOLDER_SCHOOLS:
        return None, extracted_state
    ellipsis_match = _PARENT_UNIVERSITY_ELLIPSIS_RE.fullmatch(normalized)
    if ellipsis_match is not None:
        prefix_name = ellipsis_match.group(1).strip()
        if prefix_name and prefix_name not in _ELLIPSIS_BLOCKED_PREFIXES:
            normalized = f"{prefix_name} {ellipsis_match.group(2)} of {ellipsis_match.group(3)}"
    return normalized, extracted_state


def _institution_key(value: object) -> str | None:
    normalized_school, _extracted_state = _normalize_school(value)
    return normalized_school


def _raw_institution(value: Mapping) -> Any:
    return value.get("institution") or value.get("school_name") or value.get("reported_school_location")


def _school_state(fact_value: Mapping) -> str | None:
    _normalized_school, extracted_state = _normalize_school(_raw_institution(fact_value))
    if extracted_state is not None:
        return extracted_state
    return normalize_state_code(
        fact_value.get("state") or fact_value.get("school_state") or fact_value.get("institution_state")
    )


def _date_year(value: Mapping) -> int | None:
    reported_date = value["graduation_date"]
    precision = value.get("graduation_date_precision")
    try:
        if precision == "year" and len(str(reported_date)) == 4:
            return date.fromisoformat(f"{reported_date}-01-01").year
        if precision not in (None, "day"):
            return None
        parsed_date = date.fromisoformat(str(reported_date))
        return parsed_date.year if parsed_date.isoformat() == reported_date else None
    except ValueError:
        return None


def _graduation_year(value: Mapping) -> int | None:
    """Accept normalized source dates and years, never guessed date prefixes."""
    reported_year = value.get("graduation_year")
    year = None
    if reported_year not in (None, ""):
        year_text = str(reported_year)
        if len(year_text) != 4 or not year_text.isascii() or not year_text.isdigit():
            return None
        year = int(year_text)
    reported_date = value.get("graduation_date")
    if reported_date not in (None, ""):
        date_year = _date_year(value)
        if date_year is None or (year is not None and year != date_year):
            return None
        year = date_year
    return year if year is not None and 1800 <= year <= 9999 else None


def _education_core(value: Mapping) -> tuple[str, int] | None:
    institution = _institution_key(_raw_institution(value))
    year = _graduation_year(value)
    return (institution, year) if institution and year is not None else None


def _visibility(fact: Mapping) -> tuple[bool, bool]:
    return bool(fact.get("sensitive")), bool(fact.get("public_default"))


def _value_key(value: Mapping) -> str:
    comparable_value_by_field = {
        field: field_value
        for field, field_value in value.items()
        if field not in {"jurisdiction", "as_of", "source_path", "school_name"}
    }
    institution, extracted_state = _normalize_school(_raw_institution(value))
    if institution:
        comparable_value_by_field["institution"] = institution
    school_state = extracted_state or normalize_state_code(
        value.get("state") or value.get("school_state") or value.get("institution_state")
    )
    if school_state is not None:
        comparable_value_by_field["_school_state"] = school_state
    return json.dumps(comparable_value_by_field, sort_keys=True, default=str, separators=(",", ":"))


def _is_compatible(left: Mapping, right: Mapping) -> bool:
    """Unknown details do not override conflicting known dates or programs."""
    if _visibility(left) != _visibility(right):
        return False
    left_value, right_value = left["value"], right["value"]
    core = _education_core(left_value)
    if core is None or core != _education_core(right_value):
        return False
    left_state, right_state = _school_state(left_value), _school_state(right_value)
    if left_state is not None and right_state is not None and left_state != right_state:
        return False
    left_date, right_date = left_value.get("graduation_date"), right_value.get("graduation_date")
    if (
        left_date
        and right_date
        and "year"
        not in (
            left_value.get("graduation_date_precision"),
            right_value.get("graduation_date_precision"),
        )
        and left_date != right_date
    ):
        return False
    for field in left_value.keys() & right_value.keys():
        if field in {
            "institution",
            "school_name",
            "graduation_year",
            "graduation_date",
            "graduation_date_precision",
            "jurisdiction",
            "as_of",
            "source_path",
        }:
            continue
        left_detail, right_detail = left_value[field], right_value[field]
        if left_detail in (None, "") or right_detail in (None, ""):
            continue
        if _text_key(left_detail) != _text_key(right_detail):
            return False
    return True


def _source_assertions(fact: Mapping) -> dict:
    """Keep original values, displays and supporting identities on each assertion."""
    enriched_fact = copy.deepcopy(dict(fact))
    _kinds, source_ids, record_ids = _provenance_sets([fact])
    if record_ids and not _kinds:
        enriched_fact["source_kinds"] = ["state_regulator"]
    assertions = enriched_fact.get("assertions") or [
        {
            "source_kind": source_kind,
            "assertion_type": fact.get("assertion_type"),
            "verification_status": fact.get("verification_status"),
        }
        for source_kind in enriched_fact.get("source_kinds", [])
    ]
    for assertion in assertions:
        if "value" in assertion:
            continue
        if "quality_flags" in fact:
            assertion.setdefault("quality_flags", copy.deepcopy(fact["quality_flags"]))
        assertion.setdefault("value", copy.deepcopy(fact["value"]))
        if fact.get("display") is not None:
            assertion.setdefault("display", fact["display"])
        assertion.setdefault("source_record_ids", sorted(record_ids))
        if source_ids:
            assertion.setdefault("source_ids", sorted(source_ids))
    enriched_fact["assertions"] = assertions
    return enriched_fact


def _matching_groups(facts: list[dict]) -> list[list[dict]]:
    """Merge exact events and closed groups of mutually compatible candidates."""
    exact_groups_by_key: dict[tuple, list[dict]] = {}
    for fact in facts:
        exact_key = (_visibility(fact), _value_key(fact["value"]))
        exact_groups_by_key.setdefault(exact_key, []).append(fact)
    groups = list(exact_groups_by_key.values())
    # ponytail: Pairwise matching is per provider; index school/year if large histories emerge.
    candidates_by_index = {
        index: {
            other_index
            for other_index, other in enumerate(groups)
            if other_index != index and _is_compatible(group[0], other[0])
        }
        for index, group in enumerate(groups)
    }
    consumed_indices: set[int] = set()
    matched_groups = []
    for index, group in enumerate(groups):
        if index in consumed_indices:
            continue
        member_indices = {index, *candidates_by_index[index]}
        if all(candidates_by_index[member] == member_indices - {member} for member in member_indices):
            consumed_indices.update(member_indices)
            matched_groups.append([fact for member in sorted(member_indices) for fact in groups[member]])
        else:
            matched_groups.append(group)
        consumed_indices.add(index)
    return matched_groups


def _preferred_fact(facts: list[dict]) -> dict:
    return min(
        facts,
        key=lambda fact: (
            -sum(value not in (None, "") for value in fact["value"].values()),
            "state_regulator" not in fact.get("source_kinds", []),
            json.dumps(fact, sort_keys=True, default=str),
        ),
    )


def _corroborated_fields(facts: list[dict]) -> list[str]:
    """Identify shared claims, without promoting source agreement to verification."""
    institutions = {_institution_key(_raw_institution(fact["value"])) for fact in facts}
    years = {_graduation_year(fact["value"]) for fact in facts}
    fields = []
    if None not in institutions and len(institutions) == 1:
        fields.append("institution")
    if None not in years and len(years) == 1:
        fields.append("graduation_year")
    return fields


def _merged_fact(facts: list[dict], core_count: int) -> dict:
    preferred = _preferred_fact(facts)
    merged = copy.deepcopy(preferred)
    source_kinds, source_ids, record_ids = _provenance_sets(facts)
    provenance_facts: list[Mapping[str, Any]] = list(facts)
    _apply_provenance(merged, provenance_facts, source_kinds, source_ids, record_ids)
    if merged.get("assertions"):
        merged["assertions"].sort(key=lambda assertion: json.dumps(assertion, sort_keys=True))
    merged["assertion_count"] = max(
        len(record_ids),
        *(int(fact.get("assertion_count") or 1) for fact in facts),
    )
    merged["quality_flags"] = sorted({flag for fact in facts for flag in fact.get("quality_flags", [])})
    if len(facts) > 1 and isinstance(merged.get("value"), dict):
        distinct_jurisdictions = {
            _text_key(fact["value"]["jurisdiction"])
            for fact in facts
            if fact["value"].get("jurisdiction") not in (None, "")
        }
        if len(distinct_jurisdictions) > 1:
            merged["value"].pop("jurisdiction", None)
            merged["value"].pop("as_of", None)
    if len(facts) > 1 and len(merged.get("assertions", [])) > 1:
        merged["corroborated_fields"] = _corroborated_fields(facts)
    core = _education_core(preferred["value"])
    identity = core if core is not None and core_count == 1 else _value_key(preferred["value"])
    merged["logical_fact_key"] = hashlib.sha256(
        json.dumps(["education/v1", _visibility(preferred), identity], sort_keys=True).encode()
    ).hexdigest()
    return merged


def _absorb_year_only_groups(groups: list[list[dict]]) -> list[list[dict]]:
    """Absorb CMS year-only rows into a unique anchored school row with the exact same year."""
    anchored_by_vis_year: dict[tuple[tuple[bool, bool], int], list[int]] = {}
    for idx, group_facts in enumerate(groups):
        sample = group_facts[0]
        core = _education_core(sample["value"])
        if core is not None:
            anchored_by_vis_year.setdefault((_visibility(sample), core[1]), []).append(idx)
    absorbed_indices: set[int] = set()
    for idx, group_facts in enumerate(groups):
        sample = group_facts[0]
        if "cms_doctors" not in (sample.get("source_kinds") or ()):
            continue
        val = sample["value"]
        inst = _institution_key(_raw_institution(val))
        year = _graduation_year(val)
        if inst is not None or year is None or val.get("degree") or val.get("graduation_date"):
            continue
        targets = anchored_by_vis_year.get((_visibility(sample), year), [])
        if len(targets) == 1:
            groups[targets[0]].extend(group_facts)
            absorbed_indices.add(idx)
    return [group_facts for idx, group_facts in enumerate(groups) if idx not in absorbed_indices]


def _clean_education_display(fact: dict) -> None:
    raw_display = str(fact.get("display") or "").strip()
    if "graduation_year_in_future" in (fact.get("quality_flags") or ()):
        return
    val = fact.get("value")
    if not isinstance(val, Mapping):
        return
    raw_inst = _raw_institution(val)
    inst_str = str(raw_inst).strip() if isinstance(raw_inst, str) else ""
    inst_clean = None if not inst_str or _institution_key(inst_str) is None else clean_entity_display_case(inst_str)
    year = _graduation_year(val)
    alpha_chars = [ch for ch in raw_display if ch.isalpha()]
    disp_is_all_caps = bool(alpha_chars) and (sum(1 for ch in alpha_chars if ch.isupper()) / len(alpha_chars)) >= 0.85
    if inst_clean and (raw_display.startswith("Reported medical school:") or disp_is_all_caps):
        fact["display"] = f"{inst_clean} ({year})" if year is not None else inst_clean
    elif inst_clean is None and year is not None and raw_display.startswith("Reported graduation year:"):
        fact["display"] = f"Graduation year: {year}"


def canonicalize_education_category(group: MutableMapping) -> None:
    """Merge compatible school/year facts only in the composed public profile."""
    education_facts = []
    other_facts = []
    for fact in group.get("items", []):
        if fact.get("type") == "education_history" and isinstance(fact.get("value"), Mapping):
            education_facts.append(_source_assertions(fact))
        else:
            other_facts.append(fact)
    groups = _absorb_year_only_groups(_matching_groups(education_facts))
    core_counts = Counter(
        (_visibility(group_facts[0]), _education_core(group_facts[0]["value"])) for group_facts in groups
    )
    merged_items = [
        _merged_fact(group_facts, core_counts[(_visibility(group_facts[0]), _education_core(group_facts[0]["value"]))])
        for group_facts in groups
    ]
    for item in merged_items:
        _clean_education_display(item)
    group["items"] = [*other_facts, *merged_items]

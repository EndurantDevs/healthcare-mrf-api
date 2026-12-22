# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Merge normalized provider-language facts without losing source provenance."""

from __future__ import annotations

import copy
import json
from collections.abc import Iterable, Mapping, MutableMapping
from typing import Any

from api.provider_language import (
    BCP47_SYSTEM,
    display_for_language_code,
    expand_language_values,
    fold_language_region_identity,
    language_identity,
)
from api.provider_language_synonyms import TEXT_SUBSUMPTION_PARENTS_BY_KEY
from api.provider_profile_display import canonical_acceptance_value, display_value

LanguageEntry = tuple[Mapping[str, Any], dict[str, Any]]

_SPOKEN_CHINESE_CODES = ("cmn", "yue", "nan", "wuu", "hak")
_SCRIPT_CHINESE_CODES = ("zh-Hans", "zh-Hant")
_SERBO_CROATIAN_CHILD_CODES = ("sr", "hr", "bs")


def fhir_support_count(fhir_fact: Mapping[str, Any]) -> int:
    """Return the strongest compact count of supporting FHIR resources."""
    source_ids = fhir_fact.get("source_ids")
    source_id_count = len(source_ids) if isinstance(source_ids, list) else 0
    return max(
        int(fhir_fact.get("evidence_count") or 0),
        int(fhir_fact.get("source_count") or 0),
        source_id_count,
        1,
    )


def evidence_value_key(fact_type: str, fact_value: Any) -> str:
    """Return an evidence filter key aligned with public language and acceptance identity."""
    if fact_type == "language":
        comparable_value: Any = fold_language_region_identity(language_identity(fact_value))
    elif fact_type == "new_patient_acceptance":
        comparable_value = canonical_acceptance_value(fact_value)
    else:
        comparable_value = fact_value
    return json.dumps(
        comparable_value,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    )


def expanded_evidence_value_keys(fact_type: str, fact_value: Any) -> set[str]:
    """Return all canonical evidence filter keys represented by one raw fact value."""
    if fact_type == "language":
        expanded_languages = expand_language_values(fact_value)
        if expanded_languages:
            return {
                json.dumps(
                    fold_language_region_identity(identity) or identity,
                    sort_keys=True,
                    default=str,
                    separators=(",", ":"),
                )
                for identity, _canonical in expanded_languages
            }
    return {evidence_value_key(fact_type, fact_value)}


def _string_values(raw_collection: Any) -> set[str]:
    if not isinstance(raw_collection, list):
        return set()
    return {str(member) for member in raw_collection if member}


def _entries_by_identity(
    language_facts: Iterable[Mapping[str, Any]],
) -> dict[tuple[str, str], list[LanguageEntry]]:
    entries_by_identity: dict[tuple[str, str], list[LanguageEntry]] = {}
    for language_fact in language_facts:
        for identity, canonical_language_by_field in expand_language_values(language_fact.get("value")):
            merged_identity = fold_language_region_identity(identity) or identity
            entries_by_identity.setdefault(merged_identity, []).append((language_fact, canonical_language_by_field))
    return entries_by_identity


def _group_support_score(entries: list[LanguageEntry]) -> int:
    total_support = 0
    for language_fact, _canonical in entries:
        source_kinds = _string_values(language_fact.get("source_kinds"))
        if "provider_directory_fhir" in source_kinds:
            total_support += max(int(language_fact.get("assertion_count") or 0), fhir_support_count(language_fact))
        else:
            total_support += max(int(language_fact.get("assertion_count") or 1), 1)
    return total_support


def _select_best_child(
    child_identities: list[tuple[str, str]],
    entries_by_identity: Mapping[tuple[str, str], list[LanguageEntry]],
) -> tuple[str, str]:
    return min(
        child_identities,
        key=lambda identity: (-_group_support_score(entries_by_identity[identity]), identity[1]),
    )


def _fhir_evidence_assertion(parent_canonical: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "source_kind": "provider_directory_fhir",
        "assertion_type": "provider_directory_reported",
        "verification_status": "payer_directory_source",
        "value": copy.deepcopy(dict(parent_canonical)),
    }


def _state_evidence_assertions(
    parent_fact: Mapping[str, Any],
    parent_canonical: Mapping[str, Any],
) -> list[dict[str, Any]]:
    record_ids = sorted(_fact_record_ids(parent_fact))
    raw_assertions = parent_fact.get("assertions")
    collected_assertions: list[dict[str, Any]] = []
    if isinstance(raw_assertions, list):
        for assertion in raw_assertions:
            if not isinstance(assertion, Mapping) or assertion.get("source_kind") == "provider_directory_fhir":
                continue
            copied_by_field = copy.deepcopy(dict(assertion))
            copied_by_field["value"] = copy.deepcopy(dict(parent_canonical))
            if record_ids:
                copied_by_field["source_record_ids"] = record_ids
            collected_assertions.append(copied_by_field)
    if collected_assertions or not record_ids:
        return collected_assertions
    fallback_kinds = sorted(
        kind for kind in _string_values(parent_fact.get("source_kinds")) if kind != "provider_directory_fhir"
    )
    return [
        {
            "source_kind": fallback_kinds[0] if fallback_kinds else "state_regulator",
            "assertion_type": str(parent_fact.get("assertion_type") or "self_reported"),
            "verification_status": str(parent_fact.get("verification_status") or "not_independently_verified"),
            "value": copy.deepcopy(dict(parent_canonical)),
            "source_record_ids": record_ids,
        }
    ]


def _fact_record_ids(language_fact: Mapping[str, Any]) -> set[str]:
    source_record_ids = _string_values(language_fact.get("source_record_ids"))
    if language_fact.get("source_record_id"):
        source_record_ids.add(str(language_fact["source_record_id"]))
    return source_record_ids


def _fact_source_identities(language_fact: Mapping[str, Any]) -> set[str]:
    source_ids = _string_values(language_fact.get("source_ids"))
    if source_ids:
        return source_ids
    return _fact_record_ids(language_fact)


def _ambiguous_parent_evidence_assertions(
    parent_fact: Mapping[str, Any],
    parent_canonical: Mapping[str, Any],
) -> list[dict[str, Any]]:
    evidence_assertions: list[dict[str, Any]] = []
    if "provider_directory_fhir" in _string_values(parent_fact.get("source_kinds")):
        evidence_assertions.append(_fhir_evidence_assertion(parent_canonical))
    evidence_assertions.extend(_state_evidence_assertions(parent_fact, parent_canonical))
    return evidence_assertions


def _entries_source_identities(entries: Iterable[LanguageEntry]) -> set[str]:
    identities: set[str] = set()
    for language_fact, _canonical in entries:
        identities.update(_fact_source_identities(language_fact))
    return identities


def _attach_subsumed_parent_entry(
    target_entries: list[LanguageEntry],
    parent_fact: Mapping[str, Any],
    parent_canonical: dict[str, Any],
) -> None:
    if "provider_directory_fhir" in _string_values(parent_fact.get("source_kinds")):
        subsumed_fact = copy.deepcopy(dict(parent_fact))
        assertions = list(subsumed_fact.get("assertions") or [])
        assertions.append(_fhir_evidence_assertion(parent_canonical))
        subsumed_fact["assertions"] = assertions
        target_entries.append((subsumed_fact, parent_canonical))
    else:
        target_entries.append((parent_fact, parent_canonical))


def _subsume_into_best_child(
    entries_by_identity: dict[tuple[str, str], list[LanguageEntry]],
    evidence_assertions_by_identity: dict[tuple[str, str], list[dict[str, Any]]],
    parent_identities: Iterable[tuple[str, str]],
    child_codes: Iterable[str],
) -> None:
    child_identities = [("code", code) for code in child_codes if ("code", code) in entries_by_identity]
    if not child_identities:
        return
    best_child = _select_best_child(child_identities, entries_by_identity)
    sources_by_child = (
        {child_id: _entries_source_identities(entries_by_identity[child_id]) for child_id in child_identities}
        if len(child_identities) > 1
        else {}
    )
    for parent_identity in parent_identities:
        parent_entries = entries_by_identity.pop(parent_identity, None)
        if not parent_entries:
            continue
        for parent_fact, parent_canonical in parent_entries:
            if len(child_identities) == 1:
                _attach_subsumed_parent_entry(entries_by_identity[best_child], parent_fact, parent_canonical)
                continue
            parent_sources = _fact_source_identities(parent_fact)
            matching_child_identities = [
                child_id
                for child_id in child_identities
                if parent_sources and (parent_sources & sources_by_child[child_id])
            ]
            if len(matching_child_identities) == 1:
                _attach_subsumed_parent_entry(
                    entries_by_identity[matching_child_identities[0]], parent_fact, parent_canonical
                )
            else:
                ambiguous_assertions = _ambiguous_parent_evidence_assertions(parent_fact, parent_canonical)
                if ambiguous_assertions:
                    evidence_assertions_by_identity.setdefault(best_child, []).extend(ambiguous_assertions)


def _subsume_parent_identities(
    entries_by_identity: dict[tuple[str, str], list[LanguageEntry]],
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """Fold umbrella parent codes and ambiguous text labels into more specific child languages."""
    evidence_assertions_by_identity: dict[tuple[str, str], list[dict[str, Any]]] = {}
    spoken_chinese_identities = [
        ("code", code) for code in _SPOKEN_CHINESE_CODES if ("code", code) in entries_by_identity
    ]
    if spoken_chinese_identities:
        _subsume_into_best_child(
            entries_by_identity,
            evidence_assertions_by_identity,
            (("code", "zh"), ("code", "zh-Hans"), ("code", "zh-Hant")),
            _SPOKEN_CHINESE_CODES,
        )
    else:
        _subsume_into_best_child(
            entries_by_identity,
            evidence_assertions_by_identity,
            (("code", "zh"),),
            _SCRIPT_CHINESE_CODES,
        )
    _subsume_into_best_child(
        entries_by_identity,
        evidence_assertions_by_identity,
        (("code", "sgn"),),
        ("ase", "ils"),
    )
    _subsume_into_best_child(
        entries_by_identity,
        evidence_assertions_by_identity,
        (("code", "sh"),),
        _SERBO_CROATIAN_CHILD_CODES,
    )
    for text_key, candidate_codes in TEXT_SUBSUMPTION_PARENTS_BY_KEY.items():
        text_identity = ("text", text_key)
        if text_identity in entries_by_identity:
            _subsume_into_best_child(
                entries_by_identity,
                evidence_assertions_by_identity,
                (text_identity,),
                sorted(candidate_codes),
            )
    return evidence_assertions_by_identity


def _endpoint_by_source_id(
    fhir_source_rows: Iterable[Mapping[str, Any]],
) -> dict[str, str]:
    return {
        str(fhir_source.get("source_id")): str(fhir_source.get("endpoint_id"))
        for fhir_source in fhir_source_rows
        if fhir_source.get("source_id") and fhir_source.get("endpoint_id")
    }


def _canonical_language_by_field(
    target_identity: tuple[str, str],
    entries: list[LanguageEntry],
) -> dict[str, Any]:
    codes = {
        str(language_by_field["codes"][0]["code"])
        for _fact, language_by_field in entries
        if isinstance(language_by_field.get("codes"), list)
        and language_by_field["codes"]
        and isinstance(language_by_field["codes"][0], Mapping)
        and language_by_field["codes"][0].get("code")
    }
    if target_identity[0] == "code":
        single_code = next(iter(codes)) if len(codes) == 1 else None
        is_exact_single = (
            single_code is not None
            and (fold_language_region_identity(("code", single_code)) or ("code", single_code)) == target_identity
        )
        if is_exact_single:
            coded_entry = next(
                (lang for _fact, lang in entries if isinstance(lang.get("codes"), list) and lang["codes"]),
                entries[0][1],
            )
            canonical_language_by_field: dict[str, Any] = dict(coded_entry)
        else:
            canonical_code = target_identity[1]
            canonical_display = display_for_language_code(canonical_code) or canonical_code
            canonical_language_by_field = {
                "codes": [
                    {
                        "system": BCP47_SYSTEM,
                        "code": canonical_code,
                        "display": canonical_display,
                    }
                ]
            }
    else:
        canonical_language_by_field = dict(entries[0][1])
    if any(language_by_field.get("preferred") is True for _fact, language_by_field in entries):
        canonical_language_by_field["preferred"] = True
    warnings = {
        str(language_by_field.get("normalization_warning"))
        for _fact, language_by_field in entries
        if language_by_field.get("normalization_warning")
    }
    if "multiple_source_language_codes" in warnings:
        canonical_language_by_field["normalization_warning"] = "multiple_source_language_codes"
    elif warnings:
        canonical_language_by_field["normalization_warning"] = "source_code_display_mismatch"
    return canonical_language_by_field


def _base_language_fact(entries: list[LanguageEntry]) -> Mapping[str, Any]:
    language_facts = [language_fact for language_fact, _language in entries]
    return min(
        language_facts,
        key=lambda language_fact: (
            "state_regulator" not in _string_values(language_fact.get("source_kinds")),
            json.dumps(
                language_fact,
                sort_keys=True,
                default=str,
                separators=(",", ":"),
            ),
        ),
    )


def _unique_assertions(
    language_facts: Iterable[Mapping[str, Any]],
    extra_assertions: Iterable[Mapping[str, Any]] = (),
) -> list[dict[str, Any]]:
    assertions_by_key: dict[str, dict[str, Any]] = {}
    all_raw_assertions: list[Any] = []
    for language_fact in language_facts:
        raw_assertions = language_fact.get("assertions")
        if isinstance(raw_assertions, list):
            all_raw_assertions.extend(raw_assertions)
    all_raw_assertions.extend(extra_assertions)
    for assertion_by_field in all_raw_assertions:
        if not isinstance(assertion_by_field, Mapping):
            continue
        normalized_assertion_by_field = dict(assertion_by_field)
        assertion_key = json.dumps(
            normalized_assertion_by_field,
            sort_keys=True,
            default=str,
            separators=(",", ":"),
        )
        assertions_by_key.setdefault(
            assertion_key,
            normalized_assertion_by_field,
        )
    return list(assertions_by_key.values())


def _provenance_sets(
    language_facts: Iterable[Mapping[str, Any]],
) -> tuple[set[str], set[str], set[str]]:
    facts = list(language_facts)
    source_kinds = set().union(*(_string_values(fact.get("source_kinds")) for fact in facts))
    source_ids = set().union(*(_string_values(fact.get("source_ids")) for fact in facts))
    source_record_ids = set().union(*(_string_values(fact.get("source_record_ids")) for fact in facts))
    source_record_ids.update(str(fact.get("source_record_id")) for fact in facts if fact.get("source_record_id"))
    return source_kinds, source_ids, source_record_ids


def _apply_provenance(
    merged_fact_by_field: MutableMapping[str, Any],
    language_facts: list[Mapping[str, Any]],
    source_kinds: set[str],
    source_ids: set[str],
    source_record_ids: set[str],
    extra_evidence_assertions: Iterable[Mapping[str, Any]] = (),
) -> None:
    merged_fact_by_field["source_kinds"] = sorted(source_kinds)
    if source_ids:
        merged_fact_by_field["source_ids"] = sorted(source_ids)
    else:
        merged_fact_by_field.pop("source_ids", None)
    if source_record_ids:
        merged_fact_by_field["source_record_id"] = min(source_record_ids)
        merged_fact_by_field["source_record_ids"] = sorted(source_record_ids)
    else:
        merged_fact_by_field.pop("source_record_id", None)
        merged_fact_by_field.pop("source_record_ids", None)
    assertions = _unique_assertions(language_facts, extra_evidence_assertions)
    if assertions:
        merged_fact_by_field["assertions"] = assertions
    else:
        merged_fact_by_field.pop("assertions", None)


def _independent_source_count(
    fhir_facts: list[Mapping[str, Any]],
    source_ids: set[str],
    endpoint_by_source_id: Mapping[str, str],
    state_source_count: int,
) -> int:
    endpoint_ids = {endpoint_by_source_id[source_id] for source_id in source_ids if source_id in endpoint_by_source_id}
    fhir_independent_floor = max(
        (int(fact.get("independent_source_count") or 0) for fact in fhir_facts),
        default=0,
    )
    return state_source_count + (max(len(endpoint_ids), fhir_independent_floor, 1) if fhir_facts else 0)


def _support_counts(
    language_facts: list[Mapping[str, Any]],
    source_ids: set[str],
    source_record_ids: set[str],
    endpoint_by_source_id: Mapping[str, str],
) -> tuple[int, int, int]:
    """Count record support, logical feeds, and independent source systems."""
    state_facts = [fact for fact in language_facts if "state_regulator" in _string_values(fact.get("source_kinds"))]
    fhir_facts = [
        fact for fact in language_facts if "provider_directory_fhir" in _string_values(fact.get("source_kinds"))
    ]
    state_source_count = 1 if state_facts else 0
    state_support_floor = max(
        (int(fact.get("assertion_count") or 1) for fact in state_facts),
        default=0,
    )
    state_support = max(len(source_record_ids), state_support_floor) if state_facts else 0
    fhir_support_floor = max(
        (max(int(fact.get("assertion_count") or 0), fhir_support_count(fact)) for fact in fhir_facts),
        default=0,
    )
    assertion_count = max(
        state_support + (max(len(source_ids), fhir_support_floor) if fhir_facts else 0),
        1,
    )
    fhir_source_floor = max(
        (int(fact.get("source_count") or 0) for fact in fhir_facts),
        default=0,
    )
    source_count = state_source_count + (max(len(source_ids), fhir_source_floor, 1) if fhir_facts else 0)
    independent_source_count = _independent_source_count(
        fhir_facts,
        source_ids,
        endpoint_by_source_id,
        state_source_count,
    )
    return assertion_count, source_count, independent_source_count


def _merged_language_fact(
    target_identity: tuple[str, str],
    entries: list[LanguageEntry],
    endpoint_by_source_id: Mapping[str, str],
    extra_evidence_assertions: Iterable[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    language_facts = [language_fact for language_fact, _language in entries]
    canonical_language_by_field = _canonical_language_by_field(target_identity, entries)
    merged_fact_by_field = copy.deepcopy(dict(_base_language_fact(entries)))
    merged_fact_by_field.update(
        {
            "type": "language",
            "value": canonical_language_by_field,
            "display": display_value("language", canonical_language_by_field),
        }
    )
    source_kinds, source_ids, source_record_ids = _provenance_sets(language_facts)
    _apply_provenance(
        merged_fact_by_field,
        language_facts,
        source_kinds,
        source_ids,
        source_record_ids,
        extra_evidence_assertions,
    )
    assertion_count, source_count, independent_source_count = _support_counts(
        language_facts,
        source_ids,
        source_record_ids,
        endpoint_by_source_id,
    )
    merged_fact_by_field.update(
        {
            "assertion_count": assertion_count,
            "source_count": source_count,
            "independent_source_count": independent_source_count,
        }
    )
    return merged_fact_by_field


def canonical_language_items(
    language_facts: Iterable[Mapping[str, Any]],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Semantically merge state and FHIR representations of each language."""
    endpoint_index = _endpoint_by_source_id(fhir_source_rows)
    grouped_by_identity = _entries_by_identity(language_facts)
    evidence_assertions_by_identity = _subsume_parent_identities(grouped_by_identity)
    return [
        _merged_language_fact(
            target_identity,
            entries,
            endpoint_index,
            evidence_assertions_by_identity.get(target_identity, ()),
        )
        for target_identity, entries in grouped_by_identity.items()
    ]


def canonicalize_language_category(
    language_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]],
    fallback_availability: str,
) -> None:
    """Replace raw language facts with canonical items and preserve null state."""
    language_facts = [
        language_fact for language_fact in language_group.get("items", []) if isinstance(language_fact, Mapping)
    ]
    language_group["items"] = canonical_language_items(
        language_facts,
        fhir_source_rows=fhir_source_rows,
    )
    empty_availability = (
        "not_reported" if fallback_availability in {"available", "not_reported"} else fallback_availability
    )
    language_group["availability"] = "available" if language_group["items"] else empty_availability

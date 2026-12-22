# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Cross-source canonicalizers for privileges, affiliations, enrollment, and faculty."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, MutableMapping
from typing import Any

from api.provider_profile_canonical_core import (
    CanonicalPolicy,
    absorb_subsumed_facts,
    canonicalize_semantic_category,
    clean_entity_display_case,
    compact_text,
    default_preference_key,
    extract_location_parts,
    extract_year,
    folded_alnum_text,
    is_placeholder_text,
    normalize_facility_name,
    normalize_state_code,
    visibility_key,
)

_GENERIC_FACILITY_NAMES = frozenset(
    {
        "children hospital",
        "community hospital",
        "general hospital",
        "medical center",
        "memorial hospital",
        "mercy hospital",
        "methodist hospital",
        "regional medical center",
        "saint joseph hospital",
        "saint luke hospital",
        "saint mary hospital",
        "university hospital",
        "va hospital",
    }
)
_INACTIVE_ENROLLMENT_STATUSES = frozenset({"inactive", "revoked", "terminated", "opted_out"})
_YEAR_RANGE_RE = re.compile(r"^\s*([0-9]{4})\s*[-\u2013\u2014]\s*([0-9]{4})\s*$")


def _normalize_ccn(raw_ccn: Any) -> str | None:
    cleaned = compact_text(str(raw_ccn)) if raw_ccn not in (None, "") and not isinstance(raw_ccn, bool) else ""
    upper_ccn = cleaned.upper()
    if not upper_ccn or not upper_ccn.isalnum():
        return None
    if upper_ccn.isdigit() and len(upper_ccn) < 6:
        upper_ccn = upper_ccn.zfill(6)
    return upper_ccn


def _organization_label(fact_value: Mapping[str, Any]) -> Any:
    raw_org = fact_value.get("organization")
    if isinstance(raw_org, Mapping):
        return raw_org.get("name")
    if isinstance(raw_org, str):
        return raw_org
    return None


def _facility_profile(fact_value: Mapping[str, Any], *, is_affiliation: bool) -> dict[str, Any]:
    org_name = _organization_label(fact_value)
    raw_name = (
        fact_value.get("facility_name")
        or fact_value.get("affiliation")
        or fact_value.get("institution")
        or fact_value.get("hospital")
        or fact_value.get("hospital_name")
        or fact_value.get("organization_name")
        or org_name
        or fact_value.get("name")
        or fact_value.get("text")
        if is_affiliation
        else fact_value.get("institution")
        or fact_value.get("hospital")
        or fact_value.get("hospital_name")
        or fact_value.get("facility_name")
        or org_name
        or fact_value.get("name")
        or fact_value.get("text")
    )
    facility_name = normalize_facility_name(raw_name)
    city, state = extract_location_parts(fact_value)
    jurisdiction = normalize_state_code(fact_value.get("jurisdiction"))
    ccn = _normalize_ccn(fact_value.get("medicare_ccn") or fact_value.get("ccn")) if is_affiliation else None
    facility_type = folded_alnum_text(fact_value.get("facility_type")) or None if is_affiliation else None
    return {
        "name": facility_name,
        "city": city,
        "state": state,
        "jurisdiction": jurisdiction,
        "ccn": ccn,
        "facility_type": facility_type,
    }


def _is_generic_location_compatible(
    left_profile: Mapping[str, Any],
    right_profile: Mapping[str, Any],
) -> bool:
    left_state = left_profile["state"] or left_profile["jurisdiction"]
    right_state = right_profile["state"] or right_profile["jurisdiction"]
    if left_state is None or right_state is None or left_state != right_state:
        return False
    left_city, right_city = left_profile["city"], right_profile["city"]
    if left_city and right_city and left_city != right_city:
        return False
    return True


def _is_facility_compatible(
    left_fact: Mapping[str, Any],
    right_fact: Mapping[str, Any],
    *,
    is_affiliation: bool,
) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_profile = _facility_profile(left_fact["value"], is_affiliation=is_affiliation)
    right_profile = _facility_profile(right_fact["value"], is_affiliation=is_affiliation)
    if is_affiliation:
        if left_profile["ccn"] and right_profile["ccn"]:
            if left_profile["ccn"] != right_profile["ccn"]:
                return False
            if (
                left_profile["facility_type"]
                and right_profile["facility_type"]
                and left_profile["facility_type"] != right_profile["facility_type"]
            ):
                return False
            return True
        if (
            left_profile["facility_type"]
            and right_profile["facility_type"]
            and left_profile["facility_type"] != right_profile["facility_type"]
        ):
            return False
    if left_profile["name"] is None or left_profile["name"] != right_profile["name"]:
        return False
    if left_profile["state"] and right_profile["state"] and left_profile["state"] != right_profile["state"]:
        return False
    if left_profile["city"] and right_profile["city"] and left_profile["city"] != right_profile["city"]:
        return False
    if left_profile["name"] in _GENERIC_FACILITY_NAMES:
        return _is_generic_location_compatible(left_profile, right_profile)
    return True


def _is_privilege_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    return _is_facility_compatible(left_fact, right_fact, is_affiliation=False)


def _is_affiliation_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    return _is_facility_compatible(left_fact, right_fact, is_affiliation=True)


def _privilege_core(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _facility_profile(fact["value"], is_affiliation=False)
    if profile["name"] is None:
        return None
    if profile["name"] in _GENERIC_FACILITY_NAMES:
        return (profile["name"], profile["state"] or profile["jurisdiction"], profile["city"])
    return (profile["name"], profile["state"])


def _affiliation_core(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _facility_profile(fact["value"], is_affiliation=True)
    if profile["ccn"]:
        return ("ccn", profile["ccn"], profile["facility_type"])
    if profile["name"] is None:
        return None
    if profile["name"] in _GENERIC_FACILITY_NAMES:
        return ("name", profile["name"], profile["state"] or profile["jurisdiction"], profile["city"])
    return ("name", profile["name"], profile["state"])


def _facility_corroborated_fields(facts: list[dict[str, Any]], *, is_affiliation: bool) -> list[str]:
    profiles = [_facility_profile(fact["value"], is_affiliation=is_affiliation) for fact in facts]
    corroborated_fields: list[str] = []
    if is_affiliation:
        ccns = {profile["ccn"] for profile in profiles}
        if None not in ccns and len(ccns) == 1:
            corroborated_fields.append("medicare_ccn")
    names = {profile["name"] for profile in profiles}
    if None not in names and len(names) == 1:
        corroborated_fields.append("facility_name" if is_affiliation else "institution")
    states = {profile["state"] for profile in profiles}
    if None not in states and len(states) == 1:
        corroborated_fields.append("state")
    return corroborated_fields


def _privilege_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    return _facility_corroborated_fields(facts, is_affiliation=False)


def _affiliation_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    return _facility_corroborated_fields(facts, is_affiliation=True)


def _affiliation_preference_key(fact: Mapping[str, Any]) -> tuple[Any, ...]:
    source_kinds = set(fact.get("source_kinds") or ())
    is_not_cms_facility = "cms_facility_affiliation" not in source_kinds
    return (is_not_cms_facility, *default_preference_key(fact))


def _enrollment_profile(fact_value: Mapping[str, Any]) -> dict[str, Any] | None:
    if fact_value.get("enrolled") is not True:
        return None
    program = folded_alnum_text(fact_value.get("program")) or "medicare"
    if program != "medicare":
        return None
    status = folded_alnum_text(fact_value.get("status") or fact_value.get("enrollment_status"))
    if status in _INACTIVE_ENROLLMENT_STATUSES:
        return None
    reporting_year = extract_year(fact_value.get("reporting_year") or fact_value.get("year"))
    return {"program": program, "enrolled": True, "reporting_year": reporting_year}


def _is_enrollment_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_profile = _enrollment_profile(left_fact["value"])
    right_profile = _enrollment_profile(right_fact["value"])
    if left_profile is None or right_profile is None:
        return False
    if (
        left_profile["reporting_year"] is not None
        and right_profile["reporting_year"] is not None
        and left_profile["reporting_year"] != right_profile["reporting_year"]
    ):
        return False
    return True


def _enrollment_core(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _enrollment_profile(fact["value"])
    if profile is None:
        return None
    return ("medicare", True, profile["reporting_year"])


def _enrollment_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    profiles = [_enrollment_profile(fact["value"]) for fact in facts]
    if any(profile is None for profile in profiles):
        return []
    return ["enrolled"]


def _enrollment_preference_key(fact: Mapping[str, Any]) -> tuple[Any, ...]:
    is_not_pecos = fact.get("type") != "pecos_medicare_enrollment"
    return (is_not_pecos, *default_preference_key(fact))


def _extract_year_range(raw_years: Any) -> tuple[int | None, int | None]:
    cleaned = compact_text(raw_years)
    if not cleaned:
        return None, None
    matched = _YEAR_RANGE_RE.fullmatch(cleaned)
    if matched is None:
        return None, None
    start_val = extract_year(matched.group(1))
    end_val = extract_year(matched.group(2))
    if start_val is None or end_val is None or start_val > end_val:
        return None, None
    return start_val, end_val


def _academic_profile(fact_value: Mapping[str, Any]) -> dict[str, Any] | None:
    institution = normalize_facility_name(
        fact_value.get("institution") or fact_value.get("school") or fact_value.get("organization")
    )
    if institution is None:
        return None
    raw_title = fact_value.get("title") or fact_value.get("rank") or fact_value.get("faculty_title")
    title = None if is_placeholder_text(raw_title) else (folded_alnum_text(raw_title) or None)
    raw_dept = fact_value.get("department")
    department = None if is_placeholder_text(raw_dept) else (folded_alnum_text(raw_dept) or None)
    city, state = extract_location_parts(fact_value)
    range_start, range_end = _extract_year_range(fact_value.get("years"))
    start_year = extract_year(fact_value.get("start_year") or fact_value.get("start_date")) or range_start
    end_year = extract_year(fact_value.get("end_year") or fact_value.get("end_date")) or range_end
    year_val = extract_year(fact_value.get("year"))
    return {
        "institution": institution,
        "title": title,
        "department": department,
        "city": city,
        "state": state,
        "start_year": start_year,
        "end_year": end_year,
        "year": year_val,
    }


def _is_academic_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_profile = _academic_profile(left_fact["value"])
    right_profile = _academic_profile(right_fact["value"])
    if left_profile is None or right_profile is None:
        return False
    if left_profile["institution"] != right_profile["institution"]:
        return False
    for field_name in ("title", "department", "state", "city", "start_year", "end_year", "year"):
        left_val, right_val = left_profile[field_name], right_profile[field_name]
        if left_val is not None and right_val is not None and left_val != right_val:
            return False
    return True


def _academic_core(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _academic_profile(fact["value"])
    if profile is None:
        return None
    return (profile["institution"], profile["title"], profile["state"])


def _academic_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    profiles = [_academic_profile(fact["value"]) for fact in facts]
    if any(profile is None for profile in profiles):
        return []
    corroborated_fields = ["institution"]
    titles = {profile["title"] for profile in profiles if profile is not None}
    if None not in titles and len(titles) == 1:
        corroborated_fields.append("title")
    return corroborated_fields


def _organization_profile(fact_value: Mapping[str, Any]) -> dict[str, Any] | None:
    name = normalize_facility_name(
        fact_value.get("name") or fact_value.get("organization_name") or fact_value.get("text")
    )
    if name is None:
        return None
    raw_npi = fact_value.get("npi")
    npi = compact_text(str(raw_npi)) if raw_npi not in (None, "") and not isinstance(raw_npi, bool) else None
    raw_tax_id = fact_value.get("tax_id")
    tax_id = (
        compact_text(str(raw_tax_id)) if raw_tax_id not in (None, "") and not isinstance(raw_tax_id, bool) else None
    )
    tin_status = compact_text(fact_value.get("tin_status")) or None
    address_status = compact_text(fact_value.get("address_status")) or None
    city, state = extract_location_parts(fact_value)
    return {
        "name": name,
        "npi": npi,
        "tax_id": tax_id,
        "tin_status": tin_status,
        "address_status": address_status,
        "city": city,
        "state": state,
    }


def _has_uhc_record_lineage(fact_value: Mapping[str, Any]) -> bool:
    return fact_value.get("tin_status") == "unavailable_from_uhc_source" or "source_lineage" in fact_value


def _is_organization_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_profile = _organization_profile(left_fact["value"])
    right_profile = _organization_profile(right_fact["value"])
    if left_profile is None or right_profile is None:
        return False
    if left_profile["name"] != right_profile["name"]:
        return False
    if left_profile["tin_status"] != right_profile["tin_status"]:
        return False
    if left_profile["address_status"] != right_profile["address_status"]:
        return False
    if _has_uhc_record_lineage(left_fact["value"]) or _has_uhc_record_lineage(right_fact["value"]):
        if left_profile["npi"] != right_profile["npi"]:
            return False
    for field_name in ("tax_id", "city", "state"):
        left_val, right_val = left_profile[field_name], right_profile[field_name]
        if left_val is not None and right_val is not None and left_val != right_val:
            return False
    return True


def _organization_core(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _organization_profile(fact["value"])
    if profile is None:
        return None
    state_fence = profile["state"] if profile["name"] in _GENERIC_FACILITY_NAMES else None
    return (
        profile["name"],
        profile["tin_status"],
        profile["address_status"],
        profile["tax_id"],
        state_fence,
    )


def _organization_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    profiles = [_organization_profile(fact["value"]) for fact in facts]
    if any(profile is None for profile in profiles):
        return []
    corroborated_fields = ["name"]
    npis = {profile["npi"] for profile in profiles if profile is not None}
    if None not in npis and len(npis) == 1:
        corroborated_fields.append("npi")
    return corroborated_fields


def _copy_missing_organization_identifiers(merged_value: dict[str, Any], facts: list[dict[str, Any]]) -> None:
    if _has_uhc_record_lineage(merged_value):
        return
    distinct_npis = sorted(
        {
            compact_text(str(val["npi"]))
            for member in facts
            if isinstance((val := member.get("value")), Mapping)
            and val.get("npi") not in (None, "")
            and not isinstance(val.get("npi"), bool)
        }
    )
    if distinct_npis:
        if merged_value.get("npi") in (None, ""):
            merged_value["npi"] = distinct_npis[0]
        if len(distinct_npis) > 1:
            merged_value["npis"] = distinct_npis
    if merged_value.get("tax_id") in (None, ""):
        for member_fact in facts:
            member_value = member_fact.get("value")
            if isinstance(member_value, Mapping):
                candidate = member_value.get("tax_id")
                if candidate not in (None, "") and not isinstance(candidate, bool):
                    merged_value["tax_id"] = candidate
                    break


_ORG_ABBREV_DISPLAY_RE = re.compile(
    r"\b(?:hlth|ctr|cntr|med|hosp|hsp|phy|phys|specialsts|pcp|svcs|clnc)\b", re.IGNORECASE
)


def _best_organization_display(facts: list[dict[str, Any]], fallback: str) -> str:
    candidates = [compact_text(fact.get("display")) for fact in facts if compact_text(fact.get("display"))]
    if not candidates:
        return clean_entity_display_case(fallback)
    best = min(
        candidates,
        key=lambda disp: (
            bool(_ORG_ABBREV_DISPLAY_RE.search(disp)),
            disp.isupper(),
            -len(disp),
            disp,
        ),
    )
    return clean_entity_display_case(best)


def _finalize_merged_organization(merged_fact: dict[str, Any], facts: list[dict[str, Any]]) -> None:
    merged_value = merged_fact.get("value")
    if isinstance(merged_value, dict):
        _copy_missing_organization_identifiers(merged_value, facts)
    current_display = compact_text(merged_fact.get("display"))
    merged_fact["display"] = _best_organization_display(facts, current_display)


def _clean_facility_display(fact: dict[str, Any], *, is_affiliation: bool) -> None:
    val = fact.get("value")
    if is_affiliation and isinstance(val, Mapping) and val.get("facility_name"):
        name = clean_entity_display_case(val["facility_name"])
        city = clean_entity_display_case(val.get("city")) if val.get("city") else ""
        state = normalize_state_code(val.get("state")) or ""
        loc = ", ".join(part for part in (city, state) if part)
        fact["display"] = f"{name} ({loc})" if loc else name
        return
    raw_display = compact_text(fact.get("display"))
    if raw_display:
        parts = [clean_entity_display_case(part) for part in raw_display.split("—") if part.strip()]
        fact["display"] = " — ".join(parts) if parts else raw_display


_ACCEPTANCE_STATUS_BY_CODE: dict[str, tuple[str, str]] = {
    "newpt": ("newpt", "Accepting new patients"),
    "newpatient": ("newpt", "Accepting new patients"),
    "accepting": ("newpt", "Accepting new patients"),
    "existptonly": ("existptonly", "Existing patients only"),
    "existing": ("existptonly", "Existing patients only"),
    "existptfam": ("existptfam", "Existing patients and family only"),
    "nopt": ("nopt", "Not accepting new patients"),
    "notaccepting": ("nopt", "Not accepting new patients"),
}


def _acceptance_profile(fact: Mapping[str, Any]) -> tuple[str, str | None, str | None] | None:
    val = fact.get("value")
    if not isinstance(val, Mapping):
        return None
    raw_code = compact_text(val.get("code") or val.get("status") or val.get("display") or val.get("text"))
    folded_code = "".join(ch for ch in raw_code.casefold() if ch.isalnum())
    status_pair = _ACCEPTANCE_STATUS_BY_CODE.get(folded_code)
    if status_pair is None:
        return None
    raw_org = compact_text(val.get("organization_name"))
    norm_org = normalize_facility_name(raw_org) if raw_org else None
    clean_org = clean_entity_display_case(raw_org) if raw_org else None
    return status_pair[0], norm_org, clean_org


def _acceptance_partition_key(fact: Mapping[str, Any]) -> tuple[str, str | None] | None:
    prof = _acceptance_profile(fact)
    if prof is None:
        return None
    return prof[0], prof[1]


def _finalize_acceptance_display(merged_fact: dict[str, Any], _facts: list[dict[str, Any]]) -> None:
    prof = _acceptance_profile(merged_fact)
    if prof is None:
        return
    label = _ACCEPTANCE_STATUS_BY_CODE[prof[0]][1]
    merged_fact["display"] = f"{label} — {prof[2]}" if prof[2] else label


_ACCEPTANCE_POLICY = CanonicalPolicy(
    domain_tag="accepting_patients/v1",
    eligible_types=frozenset({"new_patient_acceptance"}),
    is_compatible=lambda left_fact, right_fact: (
        _acceptance_partition_key(left_fact) is not None
        and _acceptance_partition_key(left_fact) == _acceptance_partition_key(right_fact)
    ),
    core_identity=_acceptance_partition_key,
    corroborated_fields=lambda facts: ["new_patient_acceptance"],
    post_merge=_finalize_acceptance_display,
    partition_key=_acceptance_partition_key,
)


_PRIVILEGES_POLICY = CanonicalPolicy(
    domain_tag="privilege/v1",
    eligible_types=frozenset({"staff_privilege"}),
    is_compatible=_is_privilege_compatible,
    core_identity=_privilege_core,
    corroborated_fields=_privilege_corroborated_fields,
)
_AFFILIATIONS_POLICY = CanonicalPolicy(
    domain_tag="affiliation/v1",
    eligible_types=frozenset({"facility_affiliation", "professional_affiliation", "affiliation"}),
    is_compatible=_is_affiliation_compatible,
    core_identity=_affiliation_core,
    corroborated_fields=_affiliation_corroborated_fields,
    prefer_key=_affiliation_preference_key,
)
_ORGANIZATIONS_POLICY = CanonicalPolicy(
    domain_tag="organization/v1",
    eligible_types=frozenset({"organization"}),
    is_compatible=_is_organization_compatible,
    core_identity=_organization_core,
    corroborated_fields=_organization_corroborated_fields,
    post_merge=_finalize_merged_organization,
    allow_same_source_merge=True,
    collapse_other_exact=True,
)
_NETWORK_ENROLLMENT_POLICY = CanonicalPolicy(
    domain_tag="network_enrollment/v1",
    eligible_types=frozenset({"medicare_enrollment", "pecos_medicare_enrollment"}),
    is_compatible=_is_enrollment_compatible,
    core_identity=_enrollment_core,
    corroborated_fields=_enrollment_corroborated_fields,
    prefer_key=_enrollment_preference_key,
    collapse_other_exact=True,
)
_ACADEMIC_POLICY = CanonicalPolicy(
    domain_tag="academic_appointment/v1",
    eligible_types=frozenset({"faculty_appointment"}),
    is_compatible=_is_academic_compatible,
    core_identity=_academic_core,
    corroborated_fields=_academic_corroborated_fields,
    collapse_other_exact=True,
)


def canonicalize_privileges_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Semantically canonicalize hospital staff privileges with campus/state guards."""
    canonicalize_semantic_category(category_group, _PRIVILEGES_POLICY, fhir_source_rows=fhir_source_rows)
    for item in category_group.get("items", []):
        if isinstance(item, dict) and item.get("type") in _PRIVILEGES_POLICY.eligible_types:
            _clean_facility_display(item, is_affiliation=False)


def canonicalize_affiliations_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Semantically canonicalize facility and professional affiliations with CCN fences."""
    canonicalize_semantic_category(category_group, _AFFILIATIONS_POLICY, fhir_source_rows=fhir_source_rows)
    for item in category_group.get("items", []):
        if isinstance(item, dict) and item.get("type") in _AFFILIATIONS_POLICY.eligible_types:
            _clean_facility_display(item, is_affiliation=True)


def annotate_privilege_affiliation_overlap(
    privileges_group: Mapping[str, Any],
    affiliations_group: Mapping[str, Any],
) -> None:
    """Mark facility affiliations corroborated by a matching staff privilege record."""
    privilege_keys: set[tuple[str, str | None]] = set()
    privilege_names: set[str] = set()
    for privilege_fact in privileges_group.get("items", []):
        if (
            isinstance(privilege_fact, Mapping)
            and isinstance(privilege_fact.get("value"), Mapping)
            and privilege_fact.get("sensitive") is not True
            and privilege_fact.get("public_default") is not False
        ):
            prof = _facility_profile(privilege_fact["value"], is_affiliation=False)
            if prof["name"]:
                privilege_keys.add((prof["name"], prof["state"]))
                privilege_names.add(prof["name"])
    if not privilege_names:
        return
    for affiliation_fact in affiliations_group.get("items", []):
        if not isinstance(affiliation_fact, Mapping) or not isinstance(affiliation_fact.get("value"), dict):
            continue
        prof = _facility_profile(affiliation_fact["value"], is_affiliation=True)
        if not prof["name"]:
            continue
        is_matched = (prof["name"], prof["state"]) in privilege_keys or (
            prof["name"] not in _GENERIC_FACILITY_NAMES and prof["name"] in privilege_names
        )
        if is_matched:
            affiliation_fact["value"]["corroborated_by_staff_privileges"] = True


def canonicalize_organizations_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Canonicalize organizations across Type-2 NPIs while preserving UHC status and TIN fences."""
    canonicalize_semantic_category(category_group, _ORGANIZATIONS_POLICY, fhir_source_rows=fhir_source_rows)
    for item in category_group.get("items", []):
        if isinstance(item, dict) and item.get("type") == "organization":
            _finalize_merged_organization(item, [item])


def canonicalize_accepting_patients_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Deduplicate new-patient acceptance by normalized status and organization name."""
    fhir_rows = list(fhir_source_rows)
    canonicalize_semantic_category(category_group, _ACCEPTANCE_POLICY, fhir_source_rows=fhir_rows)
    acceptance_facts = list(category_group.get("items", []))
    for acceptance_fact in acceptance_facts:
        if isinstance(acceptance_fact, dict) and acceptance_fact.get("type") == "new_patient_acceptance":
            _finalize_acceptance_display(acceptance_fact, [acceptance_fact])
    scoped_fact_by_vis_status: dict[tuple[Any, str], dict[str, Any]] = {}
    for acceptance_fact in acceptance_facts:
        if (
            isinstance(acceptance_fact, dict)
            and (prof := _acceptance_profile(acceptance_fact)) is not None
            and prof[1] is not None
        ):
            scoped_fact_by_vis_status.setdefault((visibility_key(acceptance_fact), prof[0]), acceptance_fact)
    if not scoped_fact_by_vis_status:
        return
    subsumed_by_scoped_id: dict[int, list[dict[str, Any]]] = {}
    retained_facts: list[Any] = []
    for acceptance_fact in acceptance_facts:
        if (
            isinstance(acceptance_fact, dict)
            and (prof := _acceptance_profile(acceptance_fact)) is not None
            and prof[1] is None
            and (scoped_fact := scoped_fact_by_vis_status.get((visibility_key(acceptance_fact), prof[0]))) is not None
        ):
            subsumed_by_scoped_id.setdefault(id(scoped_fact), []).append(acceptance_fact)
            continue
        retained_facts.append(acceptance_fact)
    for scoped_fact in scoped_fact_by_vis_status.values():
        absorbed_facts = subsumed_by_scoped_id.get(id(scoped_fact))
        if absorbed_facts:
            absorb_subsumed_facts(scoped_fact, absorbed_facts, fhir_source_rows=fhir_rows)
    category_group["items"] = retained_facts


def canonicalize_network_participation_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Unify active Medicare enrollment assertions across CMS NPD and PECOS."""
    canonicalize_semantic_category(category_group, _NETWORK_ENROLLMENT_POLICY, fhir_source_rows=fhir_source_rows)


def canonicalize_academic_appointments_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Semantically canonicalize academic faculty appointments across states."""
    canonicalize_semantic_category(category_group, _ACADEMIC_POLICY, fhir_source_rows=fhir_source_rows)

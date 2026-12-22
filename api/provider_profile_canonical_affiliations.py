# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Cross-source canonicalizers for privileges, affiliations, enrollment, and faculty."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, MutableMapping
from typing import Any

from api.provider_profile_canonical_core import (
    CanonicalPolicy,
    canonicalize_semantic_category,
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
    for field_name in ("npi", "tax_id", "city", "state"):
        left_val, right_val = left_profile[field_name], right_profile[field_name]
        if left_val is not None and right_val is not None and left_val != right_val:
            return False
    return True


def _organization_core(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _organization_profile(fact["value"])
    if profile is None:
        return None
    return (
        profile["name"],
        profile["npi"],
        profile["tax_id"],
        profile["tin_status"],
        profile["address_status"],
        profile["city"],
        profile["state"],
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
    is_uhc_tin_unavailable = merged_value.get("tin_status") == "unavailable_from_uhc_source"
    for field_name in ("npi", "tax_id"):
        if (field_name == "tax_id" and is_uhc_tin_unavailable) or merged_value.get(field_name) not in (None, ""):
            continue
        for member_fact in facts:
            member_value = member_fact.get("value")
            if not isinstance(member_value, Mapping):
                continue
            candidate = member_value.get(field_name)
            if candidate not in (None, "") and not isinstance(candidate, bool):
                merged_value[field_name] = candidate
                break


def _finalize_merged_organization(merged_fact: dict[str, Any], facts: list[dict[str, Any]]) -> None:
    merged_value = merged_fact.get("value")
    if isinstance(merged_value, dict):
        _copy_missing_organization_identifiers(merged_value, facts)
    current_display = str(merged_fact.get("display") or "").strip()
    if not current_display or not current_display.isupper():
        return
    mixed_displays = sorted(
        {
            str(fact.get("display") or "").strip()
            for fact in facts
            if str(fact.get("display") or "").strip() and not str(fact.get("display") or "").strip().isupper()
        },
        key=lambda display_text: (len(display_text), display_text),
    )
    if mixed_displays:
        merged_fact["display"] = mixed_displays[0]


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


def canonicalize_affiliations_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Semantically canonicalize facility and professional affiliations with CCN fences."""
    canonicalize_semantic_category(category_group, _AFFILIATIONS_POLICY, fhir_source_rows=fhir_source_rows)


def canonicalize_organizations_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Case-insensitively canonicalize organizations while fencing NPI, TIN, and location status."""
    canonicalize_semantic_category(category_group, _ORGANIZATIONS_POLICY, fhir_source_rows=fhir_source_rows)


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

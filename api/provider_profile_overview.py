# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Build consumer-ready structured profile overview and natural professional summary."""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import date
from typing import Any

from api.provider_profile_canonical_core import (
    clean_entity_display_case,
    compact_text,
    extract_year,
    folded_alnum_text,
    normalize_facility_name,
    normalize_state_code,
)
from api.provider_profile_canonical_identity_contact import _license_profile
from api.provider_profile_display import license_number
from process.florida_mqa_profile import STANDARD_CATEGORIES

_BARE_NUCC_CODE_RE = re.compile(r"^[0-9]{3}[0-9A-Z]{6}X$")
_CREDENTIAL_ORDER = (
    "MD",
    "DO",
    "DPM",
    "DDS",
    "DMD",
    "OD",
    "DC",
    "NP",
    "PA-C",
    "PA",
    "APRN",
    "DNP",
    "PharmD",
    "PhD",
    "MPH",
)
_YEAR_RANGE_SUFFIX_RE = re.compile(r"\s*\([0-9]{4}(?:[–-][0-9]{4})?\)\s*$")
_SUMMARY_FACT_TYPES_BY_CATEGORY: dict[str, frozenset[str]] = {
    "identity": frozenset({"name"}),
    "specialties": frozenset({"specialty", "medicare_specialty", "taxonomy_qualification", "area_of_expertise"}),
    "certifications": frozenset({"board_certification", "specialty_certification", "credential"}),
    "education": frozenset({"education_history", "other_health_degree"}),
    "training": frozenset({"postgraduate_training", "other_training"}),
    "professional_experience": frozenset({"practice_start", "years_of_practice"}),
    "languages": frozenset({"language"}),
}


def _is_public_item(item: Any) -> bool:
    return (
        isinstance(item, Mapping)
        and bool(compact_text(item.get("display")))
        and item.get("sensitive") is not True
        and item.get("public_default") is not False
    )


def _public_items(categories: Mapping[str, Any], category: str) -> list[Mapping[str, Any]]:
    group = categories.get(category)
    if not isinstance(group, Mapping):
        return []
    return [item for item in group.get("items", []) if _is_public_item(item)]


def _extract_credentials(categories: Mapping[str, Any]) -> list[str]:
    found_credentials: list[str] = []
    for fact in _public_items(categories, "identity"):
        val = fact.get("value")
        if isinstance(val, Mapping) and isinstance(val.get("suffix"), list):
            for entry in val["suffix"]:
                cleaned = compact_text(entry)
                if cleaned:
                    found_credentials.append(cleaned)
    for fact in _public_items(categories, "certifications"):
        if fact.get("type") != "credential":
            continue
        disp = compact_text(fact.get("display"))
        matched = re.search(r"\(([A-Za-z0-9-]+)\)$", disp)
        if matched:
            found_credentials.append(matched.group(1))
    deduped_credentials = list(dict.fromkeys(found_credentials))
    rank_by_cred = {cred: idx for idx, cred in enumerate(_CREDENTIAL_ORDER)}
    return sorted(deduped_credentials, key=lambda cred: (rank_by_cred.get(cred, 999), cred))


def _extract_specialties(categories: Mapping[str, Any]) -> list[dict[str, str]]:
    specialties: list[dict[str, str]] = []
    seen_labels: set[str] = set()
    for item in _public_items(categories, "specialties"):
        label = compact_text(item.get("display"))
        if not label or _BARE_NUCC_CODE_RE.fullmatch(label.upper()):
            continue
        label_key = label.casefold()
        if label_key in seen_labels:
            continue
        seen_labels.add(label_key)
        entry_by_field: dict[str, str] = {"label": label}
        val = item.get("value")
        if isinstance(val, Mapping):
            raw_code = compact_text(
                val.get("code") or val.get("taxonomy_code") or (val.get("coding") or {}).get("code")
            ).upper()
            if _BARE_NUCC_CODE_RE.fullmatch(raw_code):
                entry_by_field["code"] = raw_code
                entry_by_field["system"] = "nucc"
        specialties.append(entry_by_field)
    return specialties


def _extract_board_certifications(categories: Mapping[str, Any]) -> list[str]:
    certs: list[str] = []
    for item in _public_items(categories, "certifications"):
        if item.get("type") not in {"board_certification", "specialty_certification"}:
            continue
        disp = compact_text(item.get("display"))
        if disp and not any(tok in disp.casefold() for tok in ("license", "licence")):
            certs.append(disp)
    return list(dict.fromkeys(certs))


def _extract_medical_school(categories: Mapping[str, Any]) -> dict[str, Any] | None:
    for item in _public_items(categories, "education"):
        if item.get("type") != "education_history":
            continue
        val = item.get("value")
        if not isinstance(val, Mapping):
            continue
        raw_inst = compact_text(val.get("institution") or val.get("school_name") or val.get("reported_school_location"))
        if not raw_inst or folded_alnum_text(raw_inst) in {"other", "unknown", "none", "na", "n a"}:
            continue
        year = extract_year(
            val.get("graduation_year") or val.get("graduation_date"), precision=val.get("graduation_date_precision")
        )
        cleaned_inst = re.sub(r",\s*(?:19|20)[0-9]{2}\s*$", "", raw_inst).strip() if year is not None else raw_inst
        entry_by_field: dict[str, Any] = {"institution": clean_entity_display_case(cleaned_inst)}
        if year is not None:
            entry_by_field["graduation_year"] = year
        return entry_by_field
    return None


def _extract_training(categories: Mapping[str, Any]) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for item in _public_items(categories, "training"):
        if item.get("type") not in {"postgraduate_training", "other_training"}:
            continue
        disp = compact_text(item.get("display"))
        if not disp:
            continue
        row_by_field: dict[str, Any] = {"display": disp}
        val = item.get("value")
        if isinstance(val, Mapping):
            inst = compact_text(val.get("institution"))
            if inst:
                row_by_field["institution"] = clean_entity_display_case(inst)
            prog_type = compact_text(val.get("program_type"))
            if prog_type:
                row_by_field["program_type"] = prog_type.capitalize() if prog_type.islower() else prog_type
            spec = compact_text(val.get("specialty") or val.get("program"))
            if spec and folded_alnum_text(spec) != folded_alnum_text(prog_type):
                row_by_field["specialty"] = clean_entity_display_case(spec)
            comp_year = extract_year(
                val.get("completion_year") or val.get("completion_date") or val.get("end_year"),
                precision=val.get("completion_date_precision"),
            )
            if comp_year is not None:
                row_by_field["completion_year"] = comp_year
        entries.append(row_by_field)
    return entries


def _extract_hospitals(categories: Mapping[str, Any]) -> list[dict[str, Any]]:
    hospitals_by_key: dict[str, dict[str, Any]] = {}
    for affiliation_fact in _public_items(categories, "affiliations"):
        val = affiliation_fact.get("value")
        if not isinstance(val, Mapping):
            continue
        raw_name = compact_text(
            val.get("facility_name") or val.get("institution") or val.get("hospital") or affiliation_fact.get("display")
        )
        norm_key = normalize_facility_name(raw_name)
        if not norm_key:
            continue
        entry_by_field: dict[str, Any] = {"name": clean_entity_display_case(raw_name)}
        city = compact_text(val.get("city"))
        state = normalize_state_code(val.get("state"))
        if city:
            entry_by_field["city"] = clean_entity_display_case(city)
        if state:
            entry_by_field["state"] = state
        star = val.get("overall_star_rating")
        if isinstance(star, (int, float)) and not isinstance(star, bool):
            entry_by_field["star_rating"] = float(star)
        if val.get("corroborated_by_staff_privileges") is True:
            entry_by_field["has_staff_privileges"] = True
        hospitals_by_key.setdefault(norm_key, entry_by_field)
    for privilege_fact in _public_items(categories, "privileges"):
        raw_name = compact_text(privilege_fact.get("display")).split("—", 1)[0].strip()
        if raw_name.casefold().startswith("part of "):
            continue
        norm_key = normalize_facility_name(raw_name)
        if not norm_key:
            continue
        if norm_key in hospitals_by_key:
            hospitals_by_key[norm_key]["has_staff_privileges"] = True
            continue
        hospitals_by_key[norm_key] = {"name": clean_entity_display_case(raw_name), "has_staff_privileges": True}
    return list(hospitals_by_key.values())


def _extract_accepting_status(categories: Mapping[str, Any]) -> str | None:
    statuses: set[str] = set()
    for item in _public_items(categories, "accepting_patients"):
        val = item.get("value")
        raw_code = compact_text(val.get("code") or val.get("status")) if isinstance(val, Mapping) else ""
        folded = "".join(ch for ch in raw_code.casefold() if ch.isalnum())
        if folded in {"newpt", "newpatient", "accepting"}:
            statuses.add("accepting")
        elif folded in {"existptonly", "existptfam", "existing"}:
            statuses.add("existing_only")
        elif folded in {"nopt", "notaccepting"}:
            statuses.add("not_accepting")
    if not statuses:
        return None
    return next(iter(statuses)) if len(statuses) == 1 else "mixed"


def _extract_primary_phone(categories: Mapping[str, Any]) -> str | None:
    for item in _public_items(categories, "contact"):
        if item.get("type") != "contact":
            continue
        val = item.get("value")
        if isinstance(val, Mapping) and compact_text(val.get("system")).casefold() == "phone":
            disp = compact_text(item.get("display"))
            return re.sub(r"^Phone:\s*", "", disp, flags=re.IGNORECASE).strip() or None
    return None


def _extract_licenses(categories: Mapping[str, Any]) -> list[dict[str, str]]:
    licenses: list[dict[str, str]] = []
    for item in _public_items(categories, "licenses"):
        if item.get("type") == "other_state_license_indicator":
            continue
        prof = _license_profile(item)
        if prof is None or not prof.get("display_num"):
            continue
        entry_by_field: dict[str, str] = {}
        if prof.get("state"):
            entry_by_field["state"] = prof["state"]
        entry_by_field["license_number"] = prof["display_num"]
        val = item.get("value")
        if isinstance(val, Mapping):
            status_raw = compact_text(val.get("status") or ("active" if val.get("currently_licensed") is True else ""))
            if status_raw:
                entry_by_field["status"] = status_raw.casefold()
        licenses.append(entry_by_field)
    return licenses


def _extract_years_in_practice(
    categories: Mapping[str, Any],
    grad_year: int | None,
    *,
    profile_as_of: Any = None,
) -> int | None:
    profile_year = extract_year(profile_as_of)
    for experience_fact in _public_items(categories, "professional_experience"):
        if experience_fact.get("type") != "years_of_practice":
            continue
        val = experience_fact.get("value")
        raw_years = val.get("years") if isinstance(val, Mapping) else None
        if isinstance(raw_years, int) and not isinstance(raw_years, bool) and 0 <= raw_years <= 80:
            reference_year = (
                extract_year(val.get("as_of") if isinstance(val, Mapping) else None)
                or profile_year
                or date.today().year
            )
            if grad_year is not None and raw_years > (reference_year - grad_year + 2):
                return None
            return raw_years
    return None


def _extract_gender(categories: Mapping[str, Any]) -> str | None:
    for demographic_fact in _public_items(categories, "demographics"):
        if demographic_fact.get("type") == "administrative_gender":
            gender_code = folded_alnum_text(demographic_fact.get("display"))
            if gender_code and gender_code != "unknown":
                return gender_code
    return None


def _is_medicare_enrolled(categories: Mapping[str, Any]) -> bool:
    for network_fact in _public_items(categories, "network_participation"):
        if network_fact.get("type") in {"pecos_medicare_enrollment", "medicare_enrollment"}:
            val = network_fact.get("value")
            if isinstance(val, Mapping) and val.get("enrolled") is True:
                return True
    return False


def _extract_languages(categories: Mapping[str, Any]) -> list[str]:
    return [
        compact_text(lang_fact.get("display"))
        for lang_fact in _public_items(categories, "languages")
        if compact_text(lang_fact.get("display"))
    ]


def build_provider_profile_overview(
    profile: Mapping[str, Any],
    page_category: str | None,
) -> dict[str, Any] | None:
    """Build a compact, consumer-ready overview card for complete unpaged profiles."""
    categories = profile.get("categories")
    if page_category is not None or not isinstance(categories, Mapping) or set(categories) != set(STANDARD_CATEGORIES):
        return None
    overview_by_field: dict[str, Any] = {}
    identity_facts = _public_items(categories, "identity")
    if identity_facts:
        overview_by_field["display_name"] = compact_text(identity_facts[0].get("display"))
    for field_name, field_value in (
        ("credentials", _extract_credentials(categories)),
        ("gender", _extract_gender(categories)),
        ("training", _extract_training(categories)),
        ("hospitals", _extract_hospitals(categories)),
        ("languages", _extract_languages(categories)),
        ("accepting_new_patients", _extract_accepting_status(categories)),
        ("primary_phone", _extract_primary_phone(categories)),
        ("licenses", _extract_licenses(categories)),
    ):
        if field_value:
            overview_by_field[field_name] = field_value
    specialties = _extract_specialties(categories)
    if specialties:
        overview_by_field["primary_specialty"] = specialties[0]
        if len(specialties) > 1:
            overview_by_field["additional_specialties"] = specialties[1:]
    board_certs = _extract_board_certifications(categories)
    if board_certs:
        overview_by_field["board_certified"] = True
        overview_by_field["board_certifications"] = board_certs
    medical_school = _extract_medical_school(categories)
    if medical_school is not None:
        overview_by_field["medical_school"] = medical_school
    if _is_medicare_enrolled(categories):
        overview_by_field["medicare_enrolled"] = True
    grad_year = medical_school.get("graduation_year") if isinstance(medical_school, Mapping) else None
    years_in_practice = _extract_years_in_practice(
        categories,
        grad_year,
        profile_as_of=profile.get("profile_as_of"),
    )
    if years_in_practice is not None:
        overview_by_field["years_in_practice"] = years_in_practice
    return overview_by_field or None


def _summary_item_for_category(category: str, categories: Mapping[str, Any]) -> Mapping[str, Any] | None:
    allowed_types = _SUMMARY_FACT_TYPES_BY_CATEGORY[category]
    for item in _public_items(categories, category):
        fact_type = str(item.get("type") or "")
        display = compact_text(item.get("display"))
        fact_value = item.get("value")
        if (
            not item.get("item_id")
            or fact_type not in allowed_types
            or any(word in f"{fact_type} {display}".casefold() for word in ("license", "licence"))
            or (category == "specialties" and _BARE_NUCC_CODE_RE.fullmatch(display.upper()) is not None)
            or (isinstance(fact_value, Mapping) and license_number(fact_value) is not None)
        ):
            continue
        return item
    return None


def _build_summary_clauses(
    selected_by_category: Mapping[str, Mapping[str, Any]],
    categories: Mapping[str, Any],
    *,
    profile_as_of: Any = None,
) -> list[str]:
    clauses: list[str] = []
    if "specialties" in selected_by_category:
        spec_labels = [entry["label"] for entry in _extract_specialties(categories)[:4]]
        if spec_labels:
            extra = f" (also {', '.join(spec_labels[1:])})" if len(spec_labels) > 1 else ""
            clauses.append(f"practices {spec_labels[0]}{extra}")
    if "certifications" in selected_by_category:
        cert_fact = selected_by_category["certifications"]
        cert_disp = compact_text(cert_fact.get("display"))
        if cert_fact.get("type") in {"board_certification", "specialty_certification"}:
            clean_cert = _YEAR_RANGE_SUFFIX_RE.sub("", cert_disp).strip()
            clauses.append(f"holds board certification in {clean_cert}")
        else:
            clauses.append(f"holds {cert_disp}")
    if "education" in selected_by_category:
        edu_disp = compact_text(selected_by_category["education"].get("display"))
        edu_disp = re.sub(r"^Education:\s*", "", edu_disp, flags=re.IGNORECASE).strip()
        if edu_disp.casefold().startswith("graduation year:"):
            clauses.append(f"reported {edu_disp.lower()}")
        else:
            clauses.append(f"attended {edu_disp}")
    if "professional_experience" in selected_by_category:
        medical_school = _extract_medical_school(categories)
        grad_year = medical_school.get("graduation_year") if isinstance(medical_school, Mapping) else None
        years_count = _extract_years_in_practice(categories, grad_year, profile_as_of=profile_as_of)
        if years_count is not None:
            clauses.append(f"has {years_count} years in practice")
    if "languages" in selected_by_category:
        langs = [
            compact_text(lang_fact.get("display"))
            for lang_fact in _public_items(categories, "languages")[:4]
            if compact_text(lang_fact.get("display"))
        ]
        if langs:
            clauses.append(f"speaks {', '.join(langs)}")
    return clauses


def build_professional_summary(
    profile: Mapping[str, Any],
    page_category: str | None,
) -> dict[str, Any] | None:
    """Generate concise, natural prose from canonicalized public facts with basis IDs."""
    categories = profile.get("categories")
    if page_category is not None or not isinstance(categories, Mapping) or set(categories) != set(STANDARD_CATEGORIES):
        return None
    selected_by_category: dict[str, Mapping[str, Any]] = {}
    for category in _SUMMARY_FACT_TYPES_BY_CATEGORY:
        picked = _summary_item_for_category(category, categories)
        if picked is not None:
            selected_by_category[category] = picked
    non_identity_categories = [cat for cat in selected_by_category if cat != "identity"]
    if not non_identity_categories:
        return None
    identity_fact = selected_by_category.get("identity")
    subject = compact_text(identity_fact.get("display")) if identity_fact is not None else "This provider"
    clauses = _build_summary_clauses(
        selected_by_category,
        categories,
        profile_as_of=profile.get("profile_as_of"),
    )
    if not clauses:
        return None
    if len(clauses) == 1:
        sentence = f"{subject} {clauses[0]}."
    else:
        sentence = f"{subject} {', '.join(clauses[:-1])}, and {clauses[-1]}."
    basis_categories = (
        "identity",
        "certifications",
        "specialties",
        "education",
        "professional_experience",
        "languages",
    )
    basis = [
        {"category": cat, "item_id": str(selected_by_category[cat]["item_id"])}
        for cat in basis_categories
        if cat in selected_by_category
    ]
    return {
        "label": "Generated professional summary",
        "text": sentence,
        "authorship": "generated_from_structured_source_data",
        "basis": basis,
    }

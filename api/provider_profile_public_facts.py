# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Classify and summarize public Provider Profile facts."""

from __future__ import annotations

import re
from typing import Any, Mapping

from api.provider_profile_canonical_core import compact_text, folded_alnum_text, is_placeholder_text
from api.provider_profile_canonical_identity_contact import extract_qualification_license
from api.provider_profile_display import license_number
from api.provider_profile_overview import build_professional_summary
from process.florida_mqa_profile import STANDARD_CATEGORIES

_BARE_NUCC_CODE_RE = re.compile(r"^[0-9]{3}[0-9A-Z]{6}X$")
_GENERIC_NUCC_GROUP_CODES = frozenset({"193200000X", "193400000X"})
_BOARD_TEXT_RE = re.compile(
    r"\b(?:american\s+(?:osteopathic\s+)?board\s+of|am(?:er)?\.?\s+b(?:(?:oa)?r)?d\.?\s+of|aoa\s+b(?:(?:oa)?r)?d\.?\s+of|abms\b)\b",
    re.IGNORECASE,
)
_NUMBERLESS_LICENSE_LABELS = frozenset(
    {
        "license",
        "license lic",
        "lic",
        "registration",
        "registration reg",
        "reg",
        "medical license number",
        "state license",
        "license number",
        "cultural competence",
        "cultcomp",
    }
)
_NUMBERLESS_LICENSE_CODES = frozenset({"", "LIC", "REG", "LN", "SL", "MD", "DO", "NP", "PA", "RN", "CULTCOMP"})
_GENERIC_ROLE_KEYS = frozenset(
    {
        "doctor",
        "md",
        "do",
        "physician",
        "ph",
        "a qualified registered medical practitioner",
        "physician medical doctor",
        "other service provider",
        "os",
        "provider",
        "practitioner",
        "healthcare provider",
        "specialist",
    }
)

_FHIR_CATEGORY_BY_FACT = {
    "name": "identity",
    "administrative_gender": "demographics",
    "age": "demographics",
    "contact": "contact",
    "endpoint": "contact",
    "language": "languages",
    "years_of_practice": "professional_experience",
    "taxonomy_qualification": "specialties",
    "qualification": "certifications",
    "qualification_detail": "certifications",
    "credential": "certifications",
    "license": "licenses",
    "specialty": "specialties",
    "medicare_specialty": "specialties",
    "role": "services",
    "role_identifier": "services",
    "role_context": "services",
    "service": "services",
    "medicare_part_b_procedure": "services",
    "cms_procedure_utilization": "services",
    "cms_order_and_referring_eligibility": "prescribing_authorizations",
    "clinical_trial_investigator": "clinical_trials",
    "organization": "organizations",
    "affiliation": "affiliations",
    "facility_affiliation": "affiliations",
    "plan_membership": "network_participation",
    "medicare_enrollment": "network_participation",
    "pecos_medicare_enrollment": "network_participation",
    "new_patient_acceptance": "accepting_patients",
    "telehealth": "telehealth",
    "accepting_medicaid": "network_participation",
    "medicare_part_b_summary": "program_reports",
    "medicare_part_d_prescriber": "program_reports",
    "cms_qpp_performance": "program_reports",
    "cms_care_compare_rating": "program_reports",
    "clinical_trial_investigator": "clinical_trials",
    "clinical_trial_leadership": "clinical_trials",
}
_PROFESSIONAL_SUMMARY_FACT_TYPES = {
    "identity": frozenset({"name"}),
    "certifications": frozenset(
        {
            "board_certification",
            "credential",
            "specialty_certification",
        }
    ),
    "specialties": frozenset({"area_of_expertise", "specialty", "taxonomy_qualification"}),
    "education": frozenset({"education_history", "other_health_degree"}),
    "professional_experience": frozenset({"practice_start", "years_of_practice"}),
    "languages": frozenset({"language"}),
}


def _extract_nucc_code_from_qualification(value: Mapping[str, Any]) -> str | None:
    entries: list[Mapping[str, Any]] = []
    coding = value.get("coding")
    if isinstance(coding, Mapping):
        entries.append(coding)
    code_codes = value.get("code_codes")
    if isinstance(code_codes, list):
        entries.extend(entry for entry in code_codes if isinstance(entry, Mapping))
    for entry in entries:
        code = compact_text(entry.get("code")).upper()
        if _BARE_NUCC_CODE_RE.fullmatch(code) and code.endswith("X") and code[:3].isdigit():
            return code
        label = compact_text(entry.get("display") or entry.get("text"))
        matched = re.search(r"\(([0-9]{3}[0-9A-Z]{6}X)\)\s*$", label.upper())
        if matched:
            return matched.group(1)
    return None


def _is_suppressed_qualification_noise(value: Mapping[str, Any]) -> bool:
    if value.get("issuer_display"):
        return False
    entries: list[Mapping[str, Any]] = []
    coding = value.get("coding")
    if isinstance(coding, Mapping):
        entries.append(coding)
    code_codes = value.get("code_codes")
    if isinstance(code_codes, list):
        entries.extend(entry for entry in code_codes if isinstance(entry, Mapping))
    if not entries:
        code_text = compact_text(value.get("code_text"))
        return bool(code_text) and (
            is_placeholder_text(code_text) or folded_alnum_text(code_text) in _NUMBERLESS_LICENSE_LABELS
        )
    for entry in entries:
        code = compact_text(entry.get("code")).upper()
        label = compact_text(entry.get("display") or entry.get("text"))
        folded_label = folded_alnum_text(label)
        if not folded_label and not code:
            continue
        if is_placeholder_text(label or code):
            continue
        if folded_label in _NUMBERLESS_LICENSE_LABELS and code in _NUMBERLESS_LICENSE_CODES:
            continue
        return False
    return True


def _is_board_qualification(value: Mapping[str, Any]) -> bool:
    if folded_alnum_text(value.get("issuer_display") or value.get("issuer")) in {"abms", "aoa"}:
        return True
    entries: list[Mapping[str, Any]] = []
    coding = value.get("coding")
    if isinstance(coding, Mapping):
        entries.append(coding)
    code_codes = value.get("code_codes")
    if isinstance(code_codes, list):
        entries.extend(entry for entry in code_codes if isinstance(entry, Mapping))
    for entry in entries:
        c_text = compact_text(entry.get("text"))
        c_disp = compact_text(entry.get("display"))
        if c_text.casefold() == "board certified" or _BOARD_TEXT_RE.search(f"{c_text} {c_disp}"):
            return True
    return False


def _is_specialty_qualification_text(value: Mapping[str, Any]) -> bool:
    coding = value.get("coding")
    if isinstance(coding, Mapping):
        label = compact_text(coding.get("display") or coding.get("text"))
        if label.casefold().endswith(" - physician"):
            return True
    return False


def _public_fhir_fact(fact_type: str, fact_value: Any) -> tuple[str, str] | None:
    """Classify exact source-backed qualification/role meanings for public display; None suppresses noise."""
    category = _FHIR_CATEGORY_BY_FACT.get(fact_type, "services")
    if not isinstance(fact_value, Mapping):
        return fact_type, category
    if fact_type == "role":
        if fact_value.get("role_type"):
            return fact_type, category
        code = compact_text(fact_value.get("code")).upper()
        if (
            _BARE_NUCC_CODE_RE.fullmatch(code)
            and code.endswith("X")
            and code[:3].isdigit()
            and code not in _GENERIC_NUCC_GROUP_CODES
        ):
            return "specialty", "specialties"
        label_key = folded_alnum_text(fact_value.get("display") or fact_value.get("text"))
        code_key = folded_alnum_text(code)
        if (label_key in _GENERIC_ROLE_KEYS or not label_key) and (code_key in _GENERIC_ROLE_KEYS or not code_key):
            if label_key or code_key:
                return None
        return fact_type, category
    coding = fact_value.get("coding")
    if fact_type == "qualification" and isinstance(coding, Mapping) and coding.get("text") == "Expertise":
        return "area_of_expertise", "specialties"
    if (
        fact_type == "taxonomy_qualification"
        and isinstance(coding, Mapping)
        and coding.get("system") == "http://nucc.org/provider-taxonomy"
        and coding.get("code") == "Certification"
    ):
        return "board_certification", "certifications"
    if fact_type in {"qualification", "qualification_detail"} and extract_qualification_license(fact_value) is not None:
        return "license", "licenses"
    if fact_type in {"qualification", "qualification_detail", "credential"} and _is_suppressed_qualification_noise(
        fact_value
    ):
        return None
    if fact_type in {"qualification", "qualification_detail"} and _is_board_qualification(fact_value):
        return "board_certification", "certifications"
    if fact_type in {"qualification", "qualification_detail"}:
        nucc_code = _extract_nucc_code_from_qualification(fact_value)
        if nucc_code is not None or _is_specialty_qualification_text(fact_value):
            return "taxonomy_qualification", "specialties"
    return fact_type, category


def _professional_summary(
    profile: Mapping[str, Any],
    page_category: str | None,
) -> dict[str, Any] | None:
    """Generate concise prose from canonicalized public facts for a complete, unpaged profile."""
    return build_professional_summary(profile, page_category)

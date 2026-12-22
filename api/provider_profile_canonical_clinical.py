# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Cross-source canonicalizers for specialties, board certifications, and training."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, MutableMapping
from typing import Any

from api.provider_profile_canonical_core import (
    CanonicalPolicy,
    canonicalize_semantic_category,
    compact_text,
    default_preference_key,
    extract_year,
    folded_alnum_text,
    is_placeholder_text,
    normalize_facility_name,
    visibility_key,
)
from api.provider_specialty_cache_entries import nucc_label_for_code

_PRACTITIONER_PREFIX_RE = re.compile(r"^\s*practitioner\s*[-:\u2013\u2014]\s*", re.IGNORECASE)
_NUCC_CODE_RE = re.compile(r"^[0-9A-Z]{10}$")
_PECOS_CODE_RE = re.compile(r"^[0-9A-Z]{2}(?:-[0-9A-Z]{2})?$")
_LEADING_STAR_RE = re.compile(r"^\*+\s*")
_DISPLAY_ABMS_ABBREV_RE = re.compile(
    r"^(?:am(?:er)?\.?\s+b(?:(?:oa)?r)?d\.?\s+of|american\s+b(?:r|o)?d\.?\s+of)\s+",
    re.IGNORECASE,
)
_DISPLAY_AOA_ABBREV_RE = re.compile(
    r"^(?:am(?:er(?:ican)?)?\.?\s+osteo(?:pathic)?\.?\s+b(?:(?:oa)?r)?d\.?\s+of|aoa\s+b(?:(?:oa)?r)?d\.?\s+of|aob\s+of)\s+",
    re.IGNORECASE,
)
_TRAILING_PAREN_CODE_RE = re.compile(r"^(?P<label>.+?)\s*\((?P<code>[^()]+)\)\s*$")
_ABMS_BOARD_PREFIX_RE = re.compile(
    r"^\s*(?:abms\s*[-:/]?\s*)?am(?:er(?:ican)?)?\.?\s+b(?:(?:oa)?r)?d\.?\s+of\s+",
    re.IGNORECASE,
)
_AOA_BOARD_PREFIX_RE = re.compile(
    r"^\s*(?:aoa\s*[-:/]?\s*)?(?:am(?:er(?:ican)?)?\.?\s+osteo(?:pathic)?\.?\s+b(?:(?:oa)?r)?d\.?\s+of|aoa\s+b(?:(?:oa)?r)?d\.?\s+of)\s+",
    re.IGNORECASE,
)
_ABMS_LEAD_RE = re.compile(r"^\s*abms\b\s*[-:/]?\s*", re.IGNORECASE)
_AOA_LEAD_RE = re.compile(r"^\s*aoa\b\s*[-:/]?\s*", re.IGNORECASE)
_BOARD_SPLIT_RE = re.compile(r"\s*(?:-|\u2013|\u2014|:|/)\s*")

_ORTHOGRAPHIC_SPECIALTY_BY_KEY: dict[str, str] = {
    "orthopaedic": "orthopedic",
    "orthopaedics": "orthopedics",
    "anaesthesiology": "anesthesiology",
    "paediatrics": "pediatrics",
    "paediatric": "pediatric",
    "haematology": "hematology",
    "gynaecology": "gynecology",
}
_SPECIALTY_SYNONYM_BY_LABEL: dict[str, str] = {
    "ob gyn": "obstetrics and gynecology",
    "obgyn": "obstetrics and gynecology",
    "obstetrics gynecology": "obstetrics and gynecology",
}
_PROGRAM_TYPE_BY_KEY: dict[str, str] = {
    "intern": "internship",
    "internship": "internship",
    "intern program": "internship",
    "resident": "residency",
    "residency": "residency",
    "residency program": "residency",
    "resident program": "residency",
    "fellow": "fellowship",
    "fellowship": "fellowship",
    "fellowship program": "fellowship",
}
_CERT_STATUS_BY_KEY: dict[str, str] = {
    "active": "active",
    "a": "active",
    "certified": "active",
    "current": "active",
    "expired": "expired",
    "e": "expired",
    "inactive": "inactive",
    "i": "inactive",
    "revoked": "revoked",
    "lapsed": "expired",
}
_DEGREE_BY_KEY: dict[str, tuple[str, str]] = {
    "md": ("MD", "Doctor of Medicine"),
    "doctor of medicine": ("MD", "Doctor of Medicine"),
    "medical doctor": ("MD", "Doctor of Medicine"),
    "do": ("DO", "Doctor of Osteopathic Medicine"),
    "doctor of osteopathic medicine": ("DO", "Doctor of Osteopathic Medicine"),
    "osteopathic physician": ("DO", "Doctor of Osteopathic Medicine"),
    "np": ("NP", "Nurse Practitioner"),
    "nurse practitioner": ("NP", "Nurse Practitioner"),
    "pa": ("PA", "Physician Assistant"),
    "pa c": ("PA-C", "Physician Assistant"),
    "pac": ("PA-C", "Physician Assistant"),
    "physician assistant": ("PA", "Physician Assistant"),
    "aprn": ("APRN", "Advanced Practice Registered Nurse"),
    "advanced practice registered nurse": ("APRN", "Advanced Practice Registered Nurse"),
    "dnp": ("DNP", "Doctor of Nursing Practice"),
    "doctor of nursing practice": ("DNP", "Doctor of Nursing Practice"),
    "dpm": ("DPM", "Doctor of Podiatric Medicine"),
    "doctor of podiatric medicine": ("DPM", "Doctor of Podiatric Medicine"),
    "dds": ("DDS", "Doctor of Dental Surgery"),
    "doctor of dental surgery": ("DDS", "Doctor of Dental Surgery"),
    "dmd": ("DMD", "Doctor of Dental Medicine"),
    "doctor of dental medicine": ("DMD", "Doctor of Dental Medicine"),
    "od": ("OD", "Doctor of Optometry"),
    "doctor of optometry": ("OD", "Doctor of Optometry"),
    "dc": ("DC", "Doctor of Chiropractic"),
    "doctor of chiropractic": ("DC", "Doctor of Chiropractic"),
    "pharmd": ("PharmD", "Doctor of Pharmacy"),
    "pharm d": ("PharmD", "Doctor of Pharmacy"),
    "doctor of pharmacy": ("PharmD", "Doctor of Pharmacy"),
    "phd": ("PhD", "Doctor of Philosophy"),
    "ph d": ("PhD", "Doctor of Philosophy"),
    "doctor of philosophy": ("PhD", "Doctor of Philosophy"),
    "psyd": ("PsyD", "Doctor of Psychology"),
    "psy d": ("PsyD", "Doctor of Psychology"),
    "doctor of psychology": ("PsyD", "Doctor of Psychology"),
    "dpt": ("DPT", "Doctor of Physical Therapy"),
    "doctor of physical therapy": ("DPT", "Doctor of Physical Therapy"),
    "crna": ("CRNA", "Certified Registered Nurse Anesthetist"),
    "cnm": ("CNM", "Certified Nurse Midwife"),
    "lcsw": ("LCSW", "Licensed Clinical Social Worker"),
    "lmft": ("LMFT", "Licensed Marriage and Family Therapist"),
    "lpc": ("LPC", "Licensed Professional Counselor"),
    "mph": ("MPH", "Master of Public Health"),
    "mbbs": ("MBBS", "Bachelor of Medicine, Bachelor of Surgery"),
}
_GENDER_CANONICAL_BY_KEY: dict[str, str] = {
    "m": "male",
    "male": "male",
    "f": "female",
    "female": "female",
    "o": "other",
    "other": "other",
    "nonbinary": "other",
    "non binary": "other",
    "u": "unknown",
    "unk": "unknown",
    "unknown": "unknown",
    "unspecified": "unknown",
    "not reported": "unknown",
}
_GENDER_DISPLAY_BY_CODE: dict[str, str] = {
    "male": "Male",
    "female": "Female",
    "other": "Other",
    "unknown": "Unknown",
}
_CONCRETE_GENDERS = frozenset({"male", "female", "other"})


def normalize_specialty_label(raw_label: Any) -> str | None:
    """Normalize a specialty label with orthographic folding and exact full-label scope."""
    cleaned = compact_text(raw_label).lstrip("*").strip()
    if not cleaned:
        return None
    without_prefix = _PRACTITIONER_PREFIX_RE.sub("", cleaned)
    folded = folded_alnum_text(without_prefix)
    if not folded or is_placeholder_text(folded):
        return None
    mapped_tokens = [_ORTHOGRAPHIC_SPECIALTY_BY_KEY.get(token, token) for token in folded.split()]
    normalized = " ".join(mapped_tokens)
    return _SPECIALTY_SYNONYM_BY_LABEL.get(normalized, normalized)


def _specialty_label_and_codes(fact_value: Mapping[str, Any]) -> tuple[str | None, str | None, str | None]:
    raw_coding = fact_value.get("coding")
    coding_map: Mapping[str, Any] = raw_coding if isinstance(raw_coding, Mapping) else {}
    raw_label = (
        fact_value.get("text")
        or fact_value.get("specialty")
        or fact_value.get("practice_area")
        or fact_value.get("name")
        or fact_value.get("display")
        or coding_map.get("display")
        or coding_map.get("text")
    )
    label = normalize_specialty_label(raw_label)
    raw_code = compact_text(
        fact_value.get("code")
        or fact_value.get("taxonomy_code")
        or fact_value.get("specialty_code")
        or coding_map.get("code")
    ).upper()
    system = compact_text(fact_value.get("system") or coding_map.get("system")).casefold()
    nucc_code: str | None = None
    pecos_code: str | None = None
    if raw_code:
        if "nucc" in system or "taxonomy" in system or _NUCC_CODE_RE.fullmatch(raw_code):
            nucc_code = raw_code
        elif "pecos" in system or "medicare" in system or _PECOS_CODE_RE.fullmatch(raw_code):
            pecos_code = raw_code
    if nucc_code and (label is None or label.upper() == nucc_code):
        resolved_nucc_label = nucc_label_for_code(nucc_code)
        if resolved_nucc_label:
            label = normalize_specialty_label(resolved_nucc_label)
    return label, nucc_code, pecos_code


def _is_specialty_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_label, left_nucc, left_pecos = _specialty_label_and_codes(left_fact["value"])
    right_label, right_nucc, right_pecos = _specialty_label_and_codes(right_fact["value"])
    if left_label is None or left_label != right_label:
        return False
    if left_nucc and right_nucc and left_nucc != right_nucc:
        return False
    if left_pecos and right_pecos and left_pecos != right_pecos:
        return False
    return True


def _specialty_core(fact: Mapping[str, Any]) -> str | None:
    label, _nucc, _pecos = _specialty_label_and_codes(fact["value"])
    return label


def _specialty_primary_flag(fact_value: Mapping[str, Any]) -> bool | None:
    if isinstance(fact_value.get("primary"), bool):
        return fact_value["primary"]
    role = folded_alnum_text(fact_value.get("role"))
    if role == "primary":
        return True
    if role == "secondary":
        return False
    return None


def _specialty_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    labels = {_specialty_core(fact) for fact in facts}
    corroborated_fields = ["specialty"] if None not in labels and len(labels) == 1 else []
    primaries = [
        primary_flag
        for fact in facts
        if isinstance(fact.get("value"), Mapping)
        and (primary_flag := _specialty_primary_flag(fact["value"])) is not None
    ]
    if len(primaries) > 1 and len(set(primaries)) == 1:
        corroborated_fields.append("primary")
    return corroborated_fields


def _preserve_specialty_primary(merged_fact: dict[str, Any], facts: list[dict[str, Any]]) -> None:
    if not isinstance(merged_fact.get("value"), dict):
        return
    if _specialty_primary_flag(merged_fact["value"]) is not None:
        return
    if any(isinstance(fact.get("value"), Mapping) and _specialty_primary_flag(fact["value"]) is True for fact in facts):
        merged_fact["value"]["primary"] = True


def _normalize_board_text(raw_board: Any) -> tuple[str | None, str | None, str | None]:
    """Return (canonical_board, board_family, extracted_subspecialty_from_board)."""
    cleaned = compact_text(raw_board).lstrip("*").strip()
    if not cleaned or is_placeholder_text(cleaned):
        return None, None, None
    family: str | None = None
    expanded = cleaned
    if _AOA_BOARD_PREFIX_RE.match(cleaned):
        family = "aoa"
        expanded = _AOA_BOARD_PREFIX_RE.sub("american osteopathic board of ", cleaned)
    elif _ABMS_BOARD_PREFIX_RE.match(cleaned):
        family = "abms"
        expanded = _ABMS_BOARD_PREFIX_RE.sub("american board of ", cleaned)
    elif _AOA_LEAD_RE.match(cleaned):
        family = "aoa"
        expanded = _AOA_LEAD_RE.sub("", cleaned)
    elif _ABMS_LEAD_RE.match(cleaned):
        family = "abms"
        expanded = _ABMS_LEAD_RE.sub("", cleaned)
    parts = _BOARD_SPLIT_RE.split(expanded, maxsplit=1)
    board_part = parts[0]
    subcert_part = parts[1] if len(parts) > 1 else None
    board_norm = normalize_specialty_label(board_part)
    if board_norm is None:
        return None, family, None
    if board_norm.startswith("american osteopathic board of "):
        family = "aoa"
    elif board_norm.startswith("american board of "):
        family = "abms"
    if subcert_part is not None and not (
        board_norm.startswith("american board of ") or board_norm.startswith("american osteopathic board of ")
    ):
        return normalize_specialty_label(expanded), family, None
    return board_norm, family, normalize_specialty_label(subcert_part) if subcert_part else None


def _board_namesake(canonical_board: str | None) -> str | None:
    if not canonical_board:
        return None
    for prefix in ("american osteopathic board of ", "american board of "):
        if canonical_board.startswith(prefix):
            return canonical_board[len(prefix) :].strip() or None
    return None


def _cert_family_from_value(fact_value: Mapping[str, Any], implied_family: str | None) -> str | None:
    raw_family = folded_alnum_text(fact_value.get("board_family"))
    if raw_family in {"abms", "aoa"}:
        return raw_family
    if implied_family is None and fact_value.get("abms_member_marker") is True:
        return "abms"
    return implied_family


def _cert_specialties_from_value(
    fact_value: Mapping[str, Any],
    split_subcert: str | None,
) -> tuple[frozenset[str], frozenset[str]]:
    specialties: set[str] = set()
    subspecialties: set[str] = set()
    if split_subcert:
        specialties.add(split_subcert)
    for field_name in ("specialty", "certification"):
        normalized = normalize_specialty_label(fact_value.get(field_name))
        if normalized:
            specialties.add(normalized)
    raw_specialties = fact_value.get("specialties")
    if isinstance(raw_specialties, list):
        for entry in raw_specialties:
            normalized = normalize_specialty_label(entry)
            if normalized:
                specialties.add(normalized)
    raw_subspecialties = fact_value.get("subspecialties")
    if isinstance(raw_subspecialties, list):
        for entry in raw_subspecialties:
            normalized = normalize_specialty_label(entry)
            if normalized:
                subspecialties.add(normalized)
    raw_single_sub = normalize_specialty_label(fact_value.get("subspecialty"))
    if raw_single_sub:
        subspecialties.add(raw_single_sub)
    return frozenset(specialties), frozenset(subspecialties)


def _certification_profile(fact_value: Mapping[str, Any]) -> dict[str, Any] | None:
    raw_coding = fact_value.get("coding")
    coding_map: Mapping[str, Any] = raw_coding if isinstance(raw_coding, Mapping) else {}
    raw_board = (
        fact_value.get("certifying_board")
        or fact_value.get("board_name")
        or fact_value.get("board")
        or fact_value.get("name")
        or coding_map.get("display")
        or coding_map.get("text")
    )
    board_norm, implied_family, split_subcert = _normalize_board_text(raw_board)
    family = _cert_family_from_value(fact_value, implied_family)
    specialties, subspecialties = _cert_specialties_from_value(fact_value, split_subcert)
    if (
        board_norm
        and not specialties
        and not (board_norm.startswith("american board of ") or board_norm.startswith("american osteopathic board of "))
        and "board" not in board_norm.split()
    ):
        specialties = frozenset({board_norm})
        board_norm = None
    if board_norm is None and not specialties and not subspecialties:
        return None
    cert_year = extract_year(
        fact_value.get("initial_certification_year")
        or fact_value.get("initial_year")
        or fact_value.get("certification_year")
        or fact_value.get("certification_date"),
        precision=fact_value.get("certification_date_precision"),
    )
    exp_year = extract_year(
        fact_value.get("expiration_year") or fact_value.get("expiration_date") or fact_value.get("expiration"),
        precision=fact_value.get("expiration_date_precision"),
    )
    raw_status = folded_alnum_text(fact_value.get("status") or fact_value.get("status_code"))
    status = _CERT_STATUS_BY_KEY.get(raw_status) if raw_status else None
    is_subcert = (
        folded_alnum_text(fact_value.get("certification_level")) == "subcertification"
        or folded_alnum_text(fact_value.get("certification_source")) == "board subcertification"
    )
    return {
        "board": board_norm,
        "namesake": _board_namesake(board_norm),
        "family": family,
        "specialties": specialties,
        "subspecialties": subspecialties,
        "is_subcert": is_subcert,
        "cert_year": cert_year,
        "exp_year": exp_year,
        "status": status,
    }


def _is_cert_specialty_compatible(left_profile: Mapping[str, Any], right_profile: Mapping[str, Any]) -> bool:
    left_specs, right_specs = left_profile["specialties"], right_profile["specialties"]
    left_subs, right_subs = left_profile["subspecialties"], right_profile["subspecialties"]
    if left_subs or right_subs:
        return left_subs == right_subs and left_specs == right_specs and left_profile["board"] == right_profile["board"]
    if len(left_specs) > 1 or len(right_specs) > 1:
        return left_specs == right_specs and left_profile["board"] == right_profile["board"]
    left_spec = next(iter(left_specs), None)
    right_spec = next(iter(right_specs), None)
    if left_spec is not None and right_spec is not None:
        return left_spec == right_spec
    if left_spec is None and right_spec is None:
        return left_profile["board"] is not None and left_profile["board"] == right_profile["board"]
    bare_profile = left_profile if left_spec is None else right_profile
    named_profile = right_profile if left_spec is None else left_profile
    named_spec = right_spec if left_spec is None else left_spec
    if named_profile["is_subcert"]:
        return False
    return bare_profile["namesake"] is not None and bare_profile["namesake"] == named_spec


def _is_certification_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_profile = _certification_profile(left_fact["value"])
    right_profile = _certification_profile(right_fact["value"])
    if left_profile is None or right_profile is None:
        return False
    if left_profile["family"] and right_profile["family"] and left_profile["family"] != right_profile["family"]:
        return False
    if left_profile["board"] and right_profile["board"] and left_profile["board"] != right_profile["board"]:
        return False
    if not _is_cert_specialty_compatible(left_profile, right_profile):
        return False
    if (
        left_profile["cert_year"] is not None
        and right_profile["cert_year"] is not None
        and left_profile["cert_year"] != right_profile["cert_year"]
    ):
        return False
    if (
        left_profile["exp_year"] is not None
        and right_profile["exp_year"] is not None
        and left_profile["exp_year"] != right_profile["exp_year"]
    ):
        return False
    if left_profile["status"] and right_profile["status"] and left_profile["status"] != right_profile["status"]:
        return False
    return True


def _certification_core(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _certification_profile(fact["value"])
    if profile is None:
        return None
    primary_spec = (
        tuple(sorted(profile["specialties"]))
        if profile["specialties"]
        else ((profile["namesake"],) if profile["namesake"] else ())
    )
    return (
        profile["family"],
        profile["board"],
        primary_spec,
        tuple(sorted(profile["subspecialties"])),
        profile["cert_year"],
    )


def _certification_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    profiles = [_certification_profile(fact["value"]) for fact in facts]
    if any(profile is None for profile in profiles):
        return []
    corroborated_fields: list[str] = []
    boards = {profile["board"] for profile in profiles if profile is not None}
    if None not in boards and len(boards) == 1:
        corroborated_fields.append("certifying_board")
    effective_specs = {
        tuple(sorted(profile["specialties"])) or ((profile["namesake"],) if profile["namesake"] else ())
        for profile in profiles
        if profile is not None
    }
    if () not in effective_specs and len(effective_specs) == 1:
        corroborated_fields.append("specialty")
    years = {profile["cert_year"] for profile in profiles if profile is not None}
    if None not in years and len(years) == 1:
        corroborated_fields.append("certification_year")
    return corroborated_fields


def _normalize_program_type(raw_type: Any) -> str | None:
    folded = folded_alnum_text(raw_type)
    if not folded or is_placeholder_text(folded):
        return None
    return _PROGRAM_TYPE_BY_KEY.get(folded, folded)


def _training_completion_year(fact_value: Mapping[str, Any]) -> tuple[int | None, bool]:
    explicit_year = extract_year(fact_value.get("completion_year"))
    date_year = extract_year(
        fact_value.get("completion_date"),
        precision=fact_value.get("completion_date_precision"),
    )
    end_year = extract_year(
        fact_value.get("attendance_end") or fact_value.get("end_date") or fact_value.get("end_year"),
        precision=fact_value.get("attendance_end_precision"),
    )
    present_years = {year_val for year_val in (explicit_year, date_year, end_year) if year_val is not None}
    if len(present_years) > 1:
        return None, True
    return next(iter(present_years), None), False


def _training_profile(fact: Mapping[str, Any]) -> dict[str, Any] | None:
    fact_value = fact["value"]
    institution = normalize_facility_name(fact_value.get("institution"))
    if institution is None:
        return None
    completion_year, has_internal_conflict = _training_completion_year(fact_value)
    if has_internal_conflict:
        return None
    start_year = extract_year(
        fact_value.get("start_year") or fact_value.get("attendance_start") or fact_value.get("start_date"),
        precision=fact_value.get("attendance_start_precision"),
    )
    program_type = _normalize_program_type(fact_value.get("program_type"))
    specialty = normalize_specialty_label(
        fact_value.get("specialty") or fact_value.get("program") or fact_value.get("other_specialty")
    )
    quality_flags = set(fact.get("quality_flags") or ())
    has_missing_end_flag = "attendance_end_not_reported" in quality_flags or (
        "attendance_end" in fact_value and fact_value["attendance_end"] is None
    )
    return {
        "institution": institution,
        "program_type": program_type,
        "specialty": specialty,
        "completion_year": completion_year,
        "start_year": start_year,
        "has_missing_end_flag": has_missing_end_flag,
    }


def _is_training_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_profile = _training_profile(left_fact)
    right_profile = _training_profile(right_fact)
    if left_profile is None or right_profile is None:
        return False
    if left_profile["institution"] != right_profile["institution"]:
        return False
    if (
        left_profile["program_type"]
        and right_profile["program_type"]
        and left_profile["program_type"] != right_profile["program_type"]
    ):
        return False
    if (
        left_profile["specialty"]
        and right_profile["specialty"]
        and left_profile["specialty"] != right_profile["specialty"]
    ):
        return False
    if (
        left_profile["start_year"] is not None
        and right_profile["start_year"] is not None
        and left_profile["start_year"] != right_profile["start_year"]
    ):
        return False
    left_end, right_end = left_profile["completion_year"], right_profile["completion_year"]
    if left_end is not None and right_end is not None:
        return left_end == right_end
    if left_profile["has_missing_end_flag"] or right_profile["has_missing_end_flag"]:
        return False
    return left_profile["specialty"] is not None and left_profile["specialty"] == right_profile["specialty"]


def _training_core(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _training_profile(fact)
    if profile is None:
        return None
    return (profile["institution"], profile["program_type"], profile["specialty"], profile["completion_year"])


def _training_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    profiles = [_training_profile(fact) for fact in facts]
    if any(profile is None for profile in profiles):
        return []
    corroborated_fields: list[str] = []
    for field_name in ("institution", "program_type", "specialty", "completion_year"):
        distinct_values = {profile[field_name] for profile in profiles if profile is not None}
        if None not in distinct_values and len(distinct_values) == 1:
            corroborated_fields.append(field_name)
    return corroborated_fields


def _clean_board_display_text(raw_display: str) -> str:
    cleaned = _LEADING_STAR_RE.sub("", raw_display).strip()
    if _DISPLAY_AOA_ABBREV_RE.match(cleaned):
        return _DISPLAY_AOA_ABBREV_RE.sub("American Osteopathic Board of ", cleaned)
    if _DISPLAY_ABMS_ABBREV_RE.match(cleaned):
        return _DISPLAY_ABMS_ABBREV_RE.sub("American Board of ", cleaned)
    return cleaned


def _clean_certification_board_presentation(fact: dict[str, Any]) -> None:
    raw_display = fact.get("display")
    if isinstance(raw_display, str) and raw_display.strip():
        fact["display"] = _clean_board_display_text(raw_display)
    fact_value = fact.get("value")
    if not isinstance(fact_value, dict):
        return
    for field_name in ("certifying_board", "board_name", "board", "name"):
        field_val = fact_value.get(field_name)
        if isinstance(field_val, str) and field_val.lstrip().startswith("*"):
            fact_value[field_name] = _LEADING_STAR_RE.sub("", field_val).strip()


def _canonical_degree_pair(raw_text: Any) -> tuple[str, str] | None:
    cleaned = compact_text(raw_text)
    if not cleaned or is_placeholder_text(cleaned):
        return None
    paren_match = _TRAILING_PAREN_CODE_RE.fullmatch(cleaned)
    candidates = [cleaned]
    if paren_match is not None:
        candidates.extend([paren_match.group("code"), paren_match.group("label")])
    for candidate in candidates:
        folded = folded_alnum_text(candidate)
        if not folded:
            continue
        compact_key = folded.replace(" ", "")
        for lookup_key in (folded, compact_key):
            matched_degree = _DEGREE_BY_KEY.get(lookup_key)
            if matched_degree is not None:
                return matched_degree
    return None


def _credential_entry_tokens(raw_entry: Any) -> tuple[str | None, str | None] | None:
    if isinstance(raw_entry, str):
        degree_pair = _canonical_degree_pair(raw_entry)
        if degree_pair is not None:
            return degree_pair[0], degree_pair[1].casefold()
        folded = folded_alnum_text(raw_entry)
        return (None, folded) if folded and not is_placeholder_text(folded) else None
    if not isinstance(raw_entry, Mapping):
        return None
    raw_code = compact_text(raw_entry.get("code"))
    raw_label = compact_text(raw_entry.get("display") or raw_entry.get("text"))
    for candidate in (raw_code, raw_label):
        degree_pair = _canonical_degree_pair(candidate)
        if degree_pair is not None:
            return degree_pair[0], degree_pair[1].casefold()
    folded_code = folded_alnum_text(raw_code).replace(" ", "").upper() or None
    folded_label = folded_alnum_text(raw_label) or None
    if folded_code is None and folded_label is None:
        return None
    return folded_code, folded_label


def _credential_profile(fact_value: Any) -> dict[str, Any] | None:
    if isinstance(fact_value, str):
        token_pair = _credential_entry_tokens(fact_value)
        if token_pair is None:
            return None
        return {
            "code": token_pair[0],
            "label": token_pair[1],
            "issuer": None,
            "period_start": None,
            "period_end": None,
        }
    if not isinstance(fact_value, Mapping):
        return None
    raw_entries: list[Any] = []
    for field_name in ("coding", "code_codes"):
        raw_field = fact_value.get(field_name)
        if isinstance(raw_field, list):
            raw_entries.extend(raw_field)
        elif raw_field not in (None, ""):
            raw_entries.append(raw_field)
    if not raw_entries and fact_value.get("code_text"):
        raw_entries.append(fact_value["code_text"])
    if not raw_entries:
        return None
    parsed_pairs = [token_pair for entry in raw_entries if (token_pair := _credential_entry_tokens(entry)) is not None]
    distinct_pairs = list(dict.fromkeys(parsed_pairs))
    if len(distinct_pairs) != 1:
        return None
    issuer = folded_alnum_text(fact_value.get("issuer_display") or fact_value.get("issuer")) or None
    period_start = compact_text(fact_value.get("period_start")) or None
    period_end = compact_text(fact_value.get("period_end")) or None
    return {
        "code": distinct_pairs[0][0],
        "label": distinct_pairs[0][1],
        "issuer": issuer,
        "period_start": period_start,
        "period_end": period_end,
    }


def _is_credential_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_profile = _credential_profile(left_fact["value"])
    right_profile = _credential_profile(right_fact["value"])
    if left_profile is None or right_profile is None:
        return False
    if left_profile["code"] != right_profile["code"] or left_profile["label"] != right_profile["label"]:
        return False
    for field_name in ("issuer", "period_start", "period_end"):
        if left_profile[field_name] != right_profile[field_name]:
            return False
    return True


def _credential_core(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _credential_profile(fact["value"])
    if profile is None:
        return None
    return (profile["code"], profile["label"], profile["issuer"], profile["period_start"], profile["period_end"])


def _credential_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    profiles = [_credential_profile(fact["value"]) for fact in facts]
    if any(profile is None for profile in profiles):
        return []
    return ["credential"]


def _credential_preference_key(fact: Mapping[str, Any]) -> tuple[Any, ...]:
    display_text = str(fact.get("display") or "").strip()
    has_rich_mixed_display = (
        bool(display_text)
        and not display_text.isupper()
        and not display_text.startswith("Reported credential:")
        and "(" in display_text
    )
    is_not_credential_type = fact.get("type") != "credential"
    return (not has_rich_mixed_display, is_not_credential_type, *default_preference_key(fact))


def _canonical_gender(fact_value: Any) -> str | None:
    if isinstance(fact_value, str):
        return _GENDER_CANONICAL_BY_KEY.get(folded_alnum_text(fact_value))
    if not isinstance(fact_value, Mapping):
        return None
    for field_name in ("code", "gender", "sex", "value"):
        raw_val = fact_value.get(field_name)
        if isinstance(raw_val, str) and raw_val.strip():
            canonical = _GENDER_CANONICAL_BY_KEY.get(folded_alnum_text(raw_val))
            if canonical is not None:
                return canonical
    return None


def _is_gender_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_gender = _canonical_gender(left_fact["value"])
    right_gender = _canonical_gender(right_fact["value"])
    return left_gender is not None and left_gender == right_gender


def _gender_core(fact: Mapping[str, Any]) -> str | None:
    return _canonical_gender(fact["value"])


def _gender_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    genders = {_canonical_gender(fact["value"]) for fact in facts}
    if len(genders) == 1 and next(iter(genders)) in _CONCRETE_GENDERS:
        return ["gender"]
    return []


def _enrich_specialty_nucc_display(fact: dict[str, Any]) -> None:
    raw_display = str(fact.get("display") or "").strip()
    if raw_display and _NUCC_CODE_RE.fullmatch(raw_display.upper()) is None:
        return
    fact_value = fact.get("value")
    if not isinstance(fact_value, Mapping):
        return
    _label, nucc_code, _pecos = _specialty_label_and_codes(fact_value)
    if not nucc_code:
        return
    resolved_label = nucc_label_for_code(nucc_code)
    if resolved_label:
        fact["display"] = f"{resolved_label} ({nucc_code})"


_SPECIALTIES_POLICY = CanonicalPolicy(
    domain_tag="specialty/v1",
    eligible_types=frozenset({"specialty", "medicare_specialty"}),
    is_compatible=_is_specialty_compatible,
    core_identity=_specialty_core,
    corroborated_fields=_specialty_corroborated_fields,
    post_merge=_preserve_specialty_primary,
)
_CERTIFICATIONS_POLICY = CanonicalPolicy(
    domain_tag="certification/v1",
    eligible_types=frozenset({"board_certification", "specialty_certification"}),
    is_compatible=_is_certification_compatible,
    core_identity=_certification_core,
    corroborated_fields=_certification_corroborated_fields,
    collapse_other_exact=False,
)
_CREDENTIALS_POLICY = CanonicalPolicy(
    domain_tag="credential/v1",
    eligible_types=frozenset({"credential", "qualification", "qualification_detail"}),
    is_compatible=_is_credential_compatible,
    core_identity=_credential_core,
    corroborated_fields=_credential_corroborated_fields,
    prefer_key=_credential_preference_key,
    collapse_other_exact=False,
    allow_scalar_values=True,
)
_TRAINING_POLICY = CanonicalPolicy(
    domain_tag="training/v1",
    eligible_types=frozenset({"postgraduate_training", "other_training"}),
    is_compatible=_is_training_compatible,
    core_identity=_training_core,
    corroborated_fields=_training_corroborated_fields,
)
_DEMOGRAPHICS_POLICY = CanonicalPolicy(
    domain_tag="demographics/v1",
    eligible_types=frozenset({"administrative_gender"}),
    is_compatible=_is_gender_compatible,
    core_identity=_gender_core,
    corroborated_fields=_gender_corroborated_fields,
    collapse_other_exact=True,
    allow_scalar_values=True,
)


def canonicalize_specialties_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Semantically canonicalize specialties across state boards, PECOS, and FHIR."""
    canonicalize_semantic_category(category_group, _SPECIALTIES_POLICY, fhir_source_rows=fhir_source_rows)
    for profile_item in category_group.get("items", []):
        if isinstance(profile_item, dict):
            _enrich_specialty_nucc_display(profile_item)


def canonicalize_certifications_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Semantically canonicalize board certifications and degree credentials."""
    from api.provider_profile_states import canonicalize_exact_category

    fhir_rows = list(fhir_source_rows)
    board_items: list[Any] = []
    credential_items: list[Any] = []
    other_items: list[Any] = []
    for raw_fact in category_group.get("items", []):
        fact_type = raw_fact.get("type") if isinstance(raw_fact, Mapping) else None
        if fact_type in _CERTIFICATIONS_POLICY.eligible_types:
            board_items.append(raw_fact)
        elif fact_type in _CREDENTIALS_POLICY.eligible_types:
            credential_items.append(raw_fact)
        else:
            other_items.append(raw_fact)
    board_group_by_key: dict[str, Any] = {"items": board_items}
    credential_group_by_key: dict[str, Any] = {"items": credential_items}
    other_group_by_key: dict[str, Any] = {"items": other_items}
    canonicalize_semantic_category(board_group_by_key, _CERTIFICATIONS_POLICY, fhir_source_rows=fhir_rows)
    canonicalize_semantic_category(credential_group_by_key, _CREDENTIALS_POLICY, fhir_source_rows=fhir_rows)
    if other_group_by_key["items"]:
        canonicalize_exact_category(other_group_by_key)
    for board_fact in board_group_by_key["items"]:
        if isinstance(board_fact, dict):
            _clean_certification_board_presentation(board_fact)
    category_group["items"] = [
        *other_group_by_key["items"],
        *credential_group_by_key["items"],
        *board_group_by_key["items"],
    ]


def canonicalize_training_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Semantically canonicalize postgraduate training with closed-clique compatibility."""
    canonicalize_semantic_category(category_group, _TRAINING_POLICY, fhir_source_rows=fhir_source_rows)


def canonicalize_demographics_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Merge corroborated gender assertions, clean display labels, and suppress unknown when known."""
    raw_items = list(category_group.get("items", []))
    concrete_visibilities = {
        visibility_key(fact)
        for fact in raw_items
        if isinstance(fact, Mapping)
        and fact.get("type") == "administrative_gender"
        and _canonical_gender(fact.get("value")) in _CONCRETE_GENDERS
    }
    if concrete_visibilities:
        category_group["items"] = [
            fact
            for fact in raw_items
            if not (
                isinstance(fact, Mapping)
                and fact.get("type") == "administrative_gender"
                and _canonical_gender(fact.get("value")) == "unknown"
                and visibility_key(fact) in concrete_visibilities
            )
        ]
    canonicalize_semantic_category(category_group, _DEMOGRAPHICS_POLICY, fhir_source_rows=fhir_source_rows)
    for profile_item in category_group.get("items", []):
        if isinstance(profile_item, dict) and profile_item.get("type") == "administrative_gender":
            gender_code = _canonical_gender(profile_item.get("value"))
            if gender_code is not None:
                profile_item["display"] = _GENDER_DISPLAY_BY_CODE[gender_code]

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Parse, normalize, and bind Alabama ALBME physician roster records and facts."""

from __future__ import annotations

import copy
import re
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from api.provider_education import _institution_key
from process.massachusetts_profile_rows import _hash
from process.socrata_license_roster import (
    SocrataRosterConfig,
    clean_roster_text,
    decide_socrata_npi_binding,
    index_candidates_by_license,
    parse_iso_or_mdy_date,
    split_name_and_suffix,
)

SOURCE_KEY = "alabama-albme"
SCHEMA_VERSION = "al-albme-profile/v1"
AGENCY = "Alabama Board of Medical Examiners and Medical Licensure Commission"
ROSTER_URL = "https://dashboard.albme.gov/Verification/roster.aspx"
COVERAGE_SCOPE = "active_alabama_md_do_and_limited_physician_licenses"

FULL_LICENSE_TYPES = frozenset({"MD", "DO"})
LIMITED_LICENSE_TYPE = "L"
ELIGIBLE_LICENSE_TYPES = FULL_LICENSE_TYPES | frozenset({LIMITED_LICENSE_TYPE})
_CLEAN_ACTIVE_STATUSES = frozenset(
    {
        "ACTIVE",
        "ACTIVE - RETIREMENT WAIVER",
        "ACTIVE - NON RENEWAL BY REQUEST",
    }
)
_CONDITIONAL_ACTIVE_STATUSES = frozenset(
    {
        "ACTIVE - RESTRICTED",
        "ACTIVE - PROBATION",
    }
)
ELIGIBLE_STATUSES = _CLEAN_ACTIVE_STATUSES | _CONDITIONAL_ACTIVE_STATUSES
_NON_ACTION_MARKERS = frozenset({"", "NO", "N", "NONE", "FALSE", "0"})
_PLACEHOLDER_SCHOOLS = frozenset(
    {
        "",
        "other",
        "unknown",
        "none",
        "n/a",
        "na",
        "not available",
        "not applicable",
        "not reported",
        "unspecified",
    }
)
_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_LIMITED_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians", "Student, Health Care"})
_REQUIRED_ROSTER_COLUMNS = frozenset(
    {
        "LAST NAME",
        "FIRST NAME",
        "LICENSE TYPE",
        "LICENSE STATUS",
        "LICENSE NUMBER",
        "ISSUE DATE",
        "EXPIRATION DATE",
        "PUBLIC ACTIONS?",
        "MEDICAL SCHOOL",
        "MEDICAL SCHOOL ASSOCIATED DATE",
        "SPECIALTY/TYPE OF PRACTICE",
    }
)
_AL_TYPED_RE = re.compile(
    r"^(?:AL[\s.\-]*)?(MD|M\.D\.?|DO|D\.O\.?|L)[\s.\-]*0*([0-9]{1,6})([A-Z]{0,2})$",
    re.IGNORECASE,
)
_AL_BARE_DIGITS_RE = re.compile(r"^0*([0-9]{2,6})$")
_AL_LICENSE_SUFFIX_RE = re.compile(r"^[A-Z]{0,2}$")
_YEAR_ONLY_RE = re.compile(r"^([0-9]{4})$")
_YEAR_RANGE_RE = re.compile(r"^([0-9]{4})\s*-\s*([0-9]{4})$")
_MONTH_YEAR_END4_RE = re.compile(r"^[0-9]{1,2}/[0-9]{2,4}\s*-\s*[0-9]{1,2}/([0-9]{4})$")

ALABAMA_ROSTER_CONFIG = SocrataRosterConfig(
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="AL",
    agency=AGENCY,
    error_prefix="alabama_profile",
    dataset_url=ROSTER_URL,
    where_clause="",
    order_by="",
    required_columns=_REQUIRED_ROSTER_COLUMNS,
    page_size=100_000,
    max_rows=200_000,
    max_total_bytes=128 * 1024 * 1024,
)


@dataclass(frozen=True)
class AlabamaBindingContext:
    """Pre-indexed AL NPPES typed and bare-digit lookup tables plus unique roster digits."""

    candidates_by_typed_license: dict[str, list[dict[str, Any]]]
    candidates_by_bare_digits: dict[str, list[dict[str, Any]]]
    unique_bare_digits: frozenset[str]


@dataclass(frozen=True)
class _AlabamaFactSpec:
    category: str
    fact_type: str
    display: str
    value_by_field: dict[str, Any]
    source_path: str
    raw_fields_by_name: dict[str, Any]
    assertion_type: str = "regulator_record"
    verification_status: str = "regulator_published"
    effective_start: str | None = None
    effective_end: str | None = None
    sensitive: bool = False
    public_default: bool = True
    quality_flags: tuple[str, ...] = ()


def build_al_canonical_license(license_type: Any, license_number: Any, license_suffix: Any = "") -> str | None:
    """Compose a canonical Alabama license key such as MD.12345, DO.1234, or L.1234R."""
    cleaned_type = clean_roster_text(license_type).upper()
    if cleaned_type not in ELIGIBLE_LICENSE_TYPES:
        return None
    cleaned_number = clean_roster_text(license_number)
    if not cleaned_number.isascii() or not cleaned_number.isdigit():
        return None
    numeric_value = int(cleaned_number)
    if numeric_value <= 0 or numeric_value > 999_999:
        return None
    cleaned_suffix = clean_roster_text(license_suffix).upper()
    if not _AL_LICENSE_SUFFIX_RE.fullmatch(cleaned_suffix):
        return None
    return f"{cleaned_type}.{numeric_value}{cleaned_suffix}"


def normalize_al_typed_license(raw_value: Any) -> str | None:
    """Normalize a typed Alabama license string (MD.12345, DO-1234, L.1234R) into canonical form."""
    if not isinstance(raw_value, str):
        return None
    matched = _AL_TYPED_RE.fullmatch(clean_roster_text(raw_value).upper())
    if not matched:
        return None
    raw_prefix, digits, suffix = matched.group(1), matched.group(2), matched.group(3)
    numeric_value = int(digits)
    if numeric_value <= 0:
        return None
    if raw_prefix.startswith("M"):
        canonical_prefix = "MD"
    elif raw_prefix.startswith("D"):
        canonical_prefix = "DO"
    else:
        canonical_prefix = "L"
    return f"{canonical_prefix}.{numeric_value}{suffix.upper()}"


def normalize_al_bare_digits(raw_value: Any) -> str | None:
    """Normalize a bare 2-to-6 digit Alabama NPPES license number with leading zeros stripped."""
    if not isinstance(raw_value, str):
        return None
    matched = _AL_BARE_DIGITS_RE.fullmatch(clean_roster_text(raw_value))
    if not matched:
        return None
    numeric_value = int(matched.group(1))
    return str(numeric_value) if numeric_value > 0 else None


def _build_identity(
    raw_row: Mapping[str, Any],
    canonical_key: str,
    bare_digits: str,
    license_suffix: str,
    *,
    is_bare_unique_in_raw: bool = True,
) -> dict[str, Any]:
    raw_suffix = clean_roster_text(raw_row.get("SUFFIX"))
    first_name, suffix_from_first = split_name_and_suffix(
        raw_row.get("FIRST NAME"),
        existing_suffix=raw_suffix,
        is_first_name=True,
    )
    last_name, resolved_suffix = split_name_and_suffix(raw_row.get("LAST NAME"), existing_suffix=suffix_from_first)
    middle = clean_roster_text(raw_row.get("MIDDLE NAME"))
    license_type = clean_roster_text(raw_row.get("LICENSE TYPE")).upper()
    license_subtype = clean_roster_text(raw_row.get("LICENSE SUBTYPE"))
    display_parts = [part for part in (first_name, middle, last_name, resolved_suffix) if part]
    return {
        "license_number": canonical_key,
        "typed_license": canonical_key,
        "bare_digits": bare_digits,
        "bare_digits_unique_in_raw": is_bare_unique_in_raw,
        "license_type": license_type,
        "license_subtype": license_subtype,
        "license_suffix": license_suffix,
        "profession_code": license_type,
        "first_name": first_name,
        "middle": middle,
        "last_name": last_name,
        "suffix": resolved_suffix,
        "display_name": " ".join(display_parts),
    }


def _raw_licenses_by_bare_digits(raw_rows: list[dict[str, Any]]) -> dict[str, set[str]]:
    """Collect every eligible-type license key per bare number across all raw rows before status filtering."""
    licenses_by_bare: dict[str, set[str]] = defaultdict(set)
    for raw_row in raw_rows:
        license_type = clean_roster_text(raw_row.get("LICENSE TYPE")).upper()
        if license_type not in ELIGIBLE_LICENSE_TYPES:
            continue
        license_suffix = clean_roster_text(raw_row.get("LICENSE SUFFIX")).upper()
        canonical_key = build_al_canonical_license(license_type, raw_row.get("LICENSE NUMBER"), license_suffix)
        bare_digits = normalize_al_bare_digits(raw_row.get("LICENSE NUMBER"))
        if canonical_key and bare_digits:
            licenses_by_bare[bare_digits].add(canonical_key)
    return licenses_by_bare


def parse_alabama_roster(
    raw_rows: list[dict[str, Any]],
    *,
    evidence: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Filter active eligible Alabama MD/DO/Limited rows and reject empty statuses."""
    if not raw_rows:
        return []
    if not _REQUIRED_ROSTER_COLUMNS <= set(raw_rows[0].keys()):
        raise ValueError("alabama_profile_roster_columns_invalid")
    licenses_by_bare = _raw_licenses_by_bare_digits(raw_rows)
    merged_by_key: dict[str, dict[str, Any]] = {}
    for row_number, raw_row in enumerate(raw_rows, start=1):
        license_type = clean_roster_text(raw_row.get("LICENSE TYPE")).upper()
        raw_status = clean_roster_text(raw_row.get("LICENSE STATUS")).upper()
        if license_type not in ELIGIBLE_LICENSE_TYPES or not raw_status or raw_status not in ELIGIBLE_STATUSES:
            continue
        license_suffix = clean_roster_text(raw_row.get("LICENSE SUFFIX")).upper()
        canonical_key = build_al_canonical_license(license_type, raw_row.get("LICENSE NUMBER"), license_suffix)
        bare_digits = normalize_al_bare_digits(raw_row.get("LICENSE NUMBER"))
        if not canonical_key or not bare_digits:
            continue
        row_sha256 = _hash([canonical_key, raw_row])
        occurrence_by_field = {
            "row_number": row_number,
            "row_sha256": row_sha256,
            "source_url": evidence["source_url"],
            "raw_payload": dict(raw_row),
        }
        existing = merged_by_key.get(canonical_key)
        if existing is None:
            merged_by_key[canonical_key] = {
                "identity": _build_identity(
                    raw_row,
                    canonical_key,
                    bare_digits,
                    license_suffix,
                    is_bare_unique_in_raw=len(licenses_by_bare.get(bare_digits, ())) == 1,
                ),
                "row_sha256": row_sha256,
                "originals": [occurrence_by_field],
            }
        else:
            existing["originals"].append(occurrence_by_field)
    return [merged_by_key[key] for key in sorted(merged_by_key)]


def build_alabama_binding_context(
    snapshot: Mapping[str, Any],
    full_cohort_records: list[dict[str, Any]],
) -> AlabamaBindingContext:
    """Index AL NPPES candidates by typed license and bare digits plus unique roster digits."""
    candidates_by_typed = index_candidates_by_license(snapshot, normalize_al_typed_license)
    candidates_by_bare: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for registry_row in snapshot["registry_rows"]:
        bare = normalize_al_bare_digits(registry_row.get("license_number"))
        if bare:
            candidates_by_bare[bare].append(registry_row)
    digit_counts = Counter(entry["identity"]["bare_digits"] for entry in full_cohort_records)
    unique_bare = frozenset(
        entry["identity"]["bare_digits"]
        for entry in full_cohort_records
        if digit_counts[entry["identity"]["bare_digits"]] == 1
        and entry["identity"].get("bare_digits_unique_in_raw", True)
    )
    return AlabamaBindingContext(
        candidates_by_typed_license=candidates_by_typed,
        candidates_by_bare_digits=dict(candidates_by_bare),
        unique_bare_digits=unique_bare,
    )


def _build_fact(
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    spec: _AlabamaFactSpec,
) -> dict[str, Any]:
    logical_key = _hash([source_record["source_record_key"], spec.category, spec.source_path, spec.value_by_field])
    return {
        "fact_id": _hash([source_record["record_id"], logical_key]),
        "run_id": source_record["run_id"],
        "npi": source_record["matched_npi"],
        "source_record_id": source_record["record_id"],
        "logical_fact_key": logical_key,
        "category": spec.category,
        "fact_type": spec.fact_type,
        "display": spec.display,
        "value_json": spec.value_by_field,
        "availability": "available",
        "assertion_type": spec.assertion_type,
        "verification_status": spec.verification_status,
        "effective_start": spec.effective_start,
        "effective_end": spec.effective_end,
        "sensitive": spec.sensitive,
        "public_default": spec.public_default,
        "published_at": None,
        "source_json": {
            **copy.deepcopy(dict(evidence)),
            "source_key": SOURCE_KEY,
            "schema_version": SCHEMA_VERSION,
            "agency": AGENCY,
            "jurisdiction": "AL",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": list(spec.quality_flags),
        },
    }


def _sanitized_public_status(raw_status: str) -> str | None:
    if not raw_status:
        return None
    if raw_status in _CLEAN_ACTIVE_STATUSES:
        return raw_status
    if raw_status in _CONDITIONAL_ACTIVE_STATUSES:
        return "ACTIVE"
    return None


def _build_license_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    *,
    has_conditional_status: bool = False,
) -> dict[str, Any] | None:
    raw_status = clean_roster_text(raw_row.get("LICENSE STATUS")).upper()
    public_status = _sanitized_public_status(raw_status)
    if public_status is None:
        return None
    if has_conditional_status:
        public_status = "ACTIVE"
    canonical_key = str(source_record["license_number"])
    license_type = clean_roster_text(raw_row.get("LICENSE TYPE")).upper()
    license_subtype = clean_roster_text(raw_row.get("LICENSE SUBTYPE"))
    issue_date = parse_iso_or_mdy_date(raw_row.get("ISSUE DATE"))
    expiration_date = parse_iso_or_mdy_date(raw_row.get("EXPIRATION DATE"))
    value_by_field: dict[str, Any] = {
        "jurisdiction": "AL",
        "license_number": canonical_key,
        "license_type": license_type,
        "status": public_status,
        "currently_licensed": True,
    }
    if license_subtype:
        value_by_field["license_subtype"] = license_subtype
        if "compact" in license_subtype.casefold():
            value_by_field["compact_license"] = True
    if issue_date:
        value_by_field["issue_date"] = issue_date
    if expiration_date:
        value_by_field["expiration_date"] = expiration_date
    type_label = license_subtype or license_type
    quality_flags = ("conditional_status_sanitized",) if has_conditional_status else ()
    return _build_fact(
        source_record,
        evidence,
        _AlabamaFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=f"AL — {canonical_key} — {type_label} — {public_status}",
            value_by_field=value_by_field,
            source_path="roster:license",
            raw_fields_by_name={
                "LICENSE TYPE": license_type,
                "LICENSE SUBTYPE": license_subtype,
                "LICENSE NUMBER": canonical_key,
                "LICENSE STATUS": public_status,
                "ISSUE DATE": issue_date,
                "EXPIRATION DATE": expiration_date,
            },
            effective_start=issue_date,
            effective_end=expiration_date,
            quality_flags=quality_flags,
        ),
    )


def _parse_unambiguous_school_date(raw_date: str, observed_year: int) -> tuple[dict[str, Any], list[str]]:
    """Parse unambiguous 4-digit graduation dates/years without guessing 2-digit centuries."""
    cleaned = clean_roster_text(raw_date)
    if not cleaned:
        return {}, []
    parsed_mdy = parse_iso_or_mdy_date(cleaned)
    if parsed_mdy:
        grad_year = int(parsed_mdy[:4])
        flags = _graduation_year_flags(grad_year, observed_year)
        if flags:
            return {}, flags
        return {"graduation_date": parsed_mdy, "graduation_year": grad_year}, []
    for pattern, is_range in ((_YEAR_ONLY_RE, False), (_YEAR_RANGE_RE, True), (_MONTH_YEAR_END4_RE, True)):
        matched = pattern.fullmatch(cleaned)
        if not matched:
            continue
        grad_year = int(matched.group(matched.lastindex or 1))
        flags = _graduation_year_flags(grad_year, observed_year)
        if flags:
            return {}, flags
        fields_by_name: dict[str, Any] = {
            "graduation_year": grad_year,
            "graduation_date": str(grad_year),
            "graduation_date_precision": "year",
        }
        if is_range:
            fields_by_name["attendance_period"] = cleaned
        return fields_by_name, []
    return {}, []


def _graduation_year_flags(year: int, observed_year: int) -> list[str]:
    flags: list[str] = []
    if year < 1800:
        flags.append("graduation_year_before_1800")
    if year > observed_year + 2:
        flags.append("graduation_year_in_future")
    return flags


def _is_valid_school_name(school_name: str) -> bool:
    return school_name.casefold() not in _PLACEHOLDER_SCHOOLS and _institution_key(school_name) is not None


def _build_education_fact(
    occurrence_rows: list[Mapping[str, Any]],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    chosen_row = next(
        (occ for occ in occurrence_rows if _is_valid_school_name(clean_roster_text(occ.get("MEDICAL SCHOOL")))),
        None,
    )
    if chosen_row is None:
        return None
    school_name = clean_roster_text(chosen_row.get("MEDICAL SCHOOL"))
    raw_date = clean_roster_text(chosen_row.get("MEDICAL SCHOOL ASSOCIATED DATE"))
    observed_year = datetime.fromisoformat(str(evidence["downloaded_at"])).year
    date_fields_by_name, quality_flags = _parse_unambiguous_school_date(raw_date, observed_year)
    value_by_field: dict[str, Any] = {"institution": school_name, **date_fields_by_name}
    display_parts = [school_name]
    if date_fields_by_name.get("graduation_date"):
        display_parts.append(str(date_fields_by_name["graduation_date"]))
    return _build_fact(
        source_record,
        evidence,
        _AlabamaFactSpec(
            category="education",
            fact_type="education_history",
            display=" — ".join(display_parts),
            value_by_field=value_by_field,
            source_path="roster:education",
            raw_fields_by_name={
                "MEDICAL SCHOOL": school_name,
                "MEDICAL SCHOOL ASSOCIATED DATE": raw_date,
            },
            quality_flags=tuple(quality_flags),
        ),
    )


def _build_specialty_fact(
    occurrence_rows: list[Mapping[str, Any]],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    specialty = ""
    for occ in occurrence_rows:
        candidate = clean_roster_text(occ.get("SPECIALTY/TYPE OF PRACTICE"))
        if candidate and candidate.casefold() not in _PLACEHOLDER_SCHOOLS:
            specialty = candidate
            break
    if not specialty:
        return None
    return _build_fact(
        source_record,
        evidence,
        _AlabamaFactSpec(
            category="specialties",
            fact_type="specialty",
            display=f"Reported specialty: {specialty}",
            value_by_field={"text": specialty},
            source_path="roster:specialty",
            raw_fields_by_name={"SPECIALTY/TYPE OF PRACTICE": specialty},
            assertion_type="source_reported",
            verification_status="not_independently_verified",
        ),
    )


def _build_regulatory_action_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    raw_status = clean_roster_text(raw_row.get("LICENSE STATUS")).upper()
    public_actions = clean_roster_text(raw_row.get("PUBLIC ACTIONS?")).upper()
    has_conditional = raw_status in _CONDITIONAL_ACTIVE_STATUSES
    has_action = public_actions not in _NON_ACTION_MARKERS
    if not (has_conditional or has_action):
        return None
    parts = [
        part
        for part in (
            raw_status if has_conditional else "",
            f"PublicActions: {public_actions}" if has_action else "",
        )
        if part
    ]
    return _build_fact(
        source_record,
        evidence,
        _AlabamaFactSpec(
            category="regulatory_actions",
            fact_type="disciplinary_action",
            display=" — ".join(parts),
            value_by_field={
                "jurisdiction": "AL",
                "license_number": str(source_record["license_number"]),
                "status": raw_status,
                "public_actions": public_actions or None,
            },
            source_path="roster:disciplinary_action",
            raw_fields_by_name={
                "LICENSE STATUS": raw_status,
                "PUBLIC ACTIONS?": public_actions,
            },
            sensitive=True,
            public_default=False,
        ),
    )


def _build_alabama_source_record(
    roster_record: Mapping[str, Any],
    decision: Mapping[str, Any],
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> dict[str, Any]:
    identity = roster_record["identity"]
    canonical_key = identity["license_number"]
    record_key = f"{SOURCE_KEY}:{canonical_key}"
    return {
        "record_id": _hash([roster_evidence["run_id"], record_key]),
        "run_id": roster_evidence["run_id"],
        "artifact_id": roster_evidence["artifact_id"],
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": identity["profession_code"],
        "license_id": canonical_key,
        "license_number": canonical_key,
        "raw_payload": {"roster_occurrences": copy.deepcopy(roster_record["originals"])},
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": "public",
            "roster_identity": copy.deepcopy(identity),
            "quality_flags": [],
        },
        "matched_npi": decision["npi"],
        "match_status": decision["status"],
        "match_evidence": {"jurisdiction": "AL", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def _bind_al_prefixed_candidates(
    identity: Mapping[str, Any],
    prefixed_candidates: list[dict[str, Any]],
    eligible_prefixed_npis: set[int],
    *,
    binding_context: AlabamaBindingContext,
    allowed_groupings: frozenset[str],
    snapshot_sha256: str,
) -> dict[str, Any]:
    """Bind an explicit prefixed AL license while restricting bare rows to already-matched NPIs."""
    typed_license = identity["typed_license"]
    bare_digits = identity["bare_digits"]
    same_npi_bare = (
        [
            cand
            for cand in binding_context.candidates_by_bare_digits.get(bare_digits, ())
            if cand.get("npi") in eligible_prefixed_npis
        ]
        if identity["license_type"] in FULL_LICENSE_TYPES and not identity["license_suffix"]
        else []
    )
    combined_candidates = prefixed_candidates + same_npi_bare

    def _typed_or_same_npi_bare(raw_lic: Any) -> str | None:
        if normalize_al_typed_license(raw_lic) == typed_license:
            return typed_license
        return typed_license if normalize_al_bare_digits(raw_lic) == bare_digits else None

    return decide_socrata_npi_binding(
        identity,
        typed_license,
        combined_candidates,
        state_code="AL",
        normalize_license_fn=_typed_or_same_npi_bare,
        allowed_groupings=allowed_groupings,
        snapshot_sha256=snapshot_sha256,
    )


def _resolve_alabama_binding(
    identity: Mapping[str, Any],
    *,
    binding_context: AlabamaBindingContext,
    allowed_groupings: frozenset[str],
    snapshot_sha256: str,
) -> dict[str, Any]:
    """Resolve Tier-1 prefixed AL binding or Tier-2 unique raw-roster bare-digit fallback."""
    typed_license = identity["typed_license"]
    bare_digits = identity["bare_digits"]
    prefixed_candidates = list(binding_context.candidates_by_typed_license.get(typed_license, ()))
    eligible_prefixed_npis = {
        cand["npi"]
        for cand in prefixed_candidates
        if cand.get("license_state") == "AL"
        and cand.get("entity_type_code") == 1
        and cand.get("taxonomy_grouping") in allowed_groupings
    }
    if eligible_prefixed_npis:
        return _bind_al_prefixed_candidates(
            identity,
            prefixed_candidates,
            eligible_prefixed_npis,
            binding_context=binding_context,
            allowed_groupings=allowed_groupings,
            snapshot_sha256=snapshot_sha256,
        )
    can_try_bare = (
        identity["license_type"] in FULL_LICENSE_TYPES
        and not identity["license_suffix"]
        and bare_digits in binding_context.unique_bare_digits
    )
    if can_try_bare:
        bare_candidates = binding_context.candidates_by_bare_digits.get(bare_digits, [])
        if bare_candidates:
            return decide_socrata_npi_binding(
                identity,
                bare_digits,
                bare_candidates,
                state_code="AL",
                normalize_license_fn=normalize_al_bare_digits,
                allowed_groupings=allowed_groupings,
                snapshot_sha256=snapshot_sha256,
                method_name="al_bare_digit_unique_name",
            )
    return decide_socrata_npi_binding(
        identity,
        typed_license,
        prefixed_candidates,
        state_code="AL",
        normalize_license_fn=normalize_al_typed_license,
        allowed_groupings=allowed_groupings,
        snapshot_sha256=snapshot_sha256,
    )


def bind_alabama_provider(
    roster_record: Mapping[str, Any],
    *,
    binding_context: AlabamaBindingContext,
    snapshot_sha256: str,
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Bind one Alabama ALBME physician to NPPES (typed Tier-1, unique bare Tier-2) and emit facts."""
    identity = roster_record["identity"]
    allowed_groupings = _LIMITED_GROUPINGS if identity["license_type"] == LIMITED_LICENSE_TYPE else _PHYSICIAN_GROUPINGS
    decision = _resolve_alabama_binding(
        identity,
        binding_context=binding_context,
        allowed_groupings=allowed_groupings,
        snapshot_sha256=snapshot_sha256,
    )
    source_record_by_field = _build_alabama_source_record(roster_record, decision, roster_evidence, row_number)
    occurrence_rows = [occurrence["raw_payload"] for occurrence in roster_record["originals"]]
    has_conditional_status = any(
        clean_roster_text(occ_row.get("LICENSE STATUS")).upper() in _CONDITIONAL_ACTIVE_STATUSES
        for occ_row in occurrence_rows
    )
    facts: list[dict[str, Any]] = []
    license_fact = _build_license_fact(
        occurrence_rows[0],
        source_record_by_field,
        roster_evidence,
        has_conditional_status=has_conditional_status,
    )
    if license_fact is not None:
        facts.append(license_fact)
        education_fact = _build_education_fact(occurrence_rows, source_record_by_field, roster_evidence)
        if education_fact is not None:
            facts.append(education_fact)
        specialty_fact = _build_specialty_fact(occurrence_rows, source_record_by_field, roster_evidence)
        if specialty_fact is not None:
            facts.append(specialty_fact)
    for occ_row in occurrence_rows:
        action_fact = _build_regulatory_action_fact(occ_row, source_record_by_field, roster_evidence)
        if action_fact is not None:
            facts.append(action_fact)
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

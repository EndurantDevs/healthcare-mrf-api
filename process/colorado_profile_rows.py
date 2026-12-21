# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Parse, normalize, and bind Colorado DORA Socrata physician roster records and facts."""

from __future__ import annotations

import copy
import re
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from process.massachusetts_profile_rows import _hash
from process.socrata_license_roster import (
    SocrataRosterConfig,
    clean_roster_text,
    decide_socrata_npi_binding,
    index_candidates_by_license,
    parse_iso_or_mdy_date,
)

SOURCE_KEY = "colorado-dora"
SCHEMA_VERSION = "co-dora-profile/v1"
AGENCY = "Colorado Department of Regulatory Agencies"
ROSTER_URL = "https://data.colorado.gov/resource/7s5z-vewr.csv"
COVERAGE_SCOPE = "active_colorado_physicians_compact_and_training_licenses"

FULL_PHYSICIAN_LICENSE_TYPES = frozenset({"DR", "CDR", "DRP"})
TRAINING_LICENSE_TYPES = frozenset({"TL"})
ELIGIBLE_LICENSE_TYPES = FULL_PHYSICIAN_LICENSE_TYPES | TRAINING_LICENSE_TYPES
_LICENSE_TYPE_LABELS = {
    "DR": "Physician",
    "CDR": "Compact Physician",
    "DRP": "Pro Bono Physician",
    "TL": "Physician Training License",
}
_CLEAN_ACTIVE_STATUSES = frozenset(
    {
        "Active",
        "Active - Telehealth ONLY",
        "Active - Reentry License",
    }
)
_CONDITIONAL_ACTIVE_STATUSES = frozenset(
    {
        "Active - Restricted",
        "Active - With Conditions",
    }
)
ELIGIBLE_STATUSES = _CLEAN_ACTIVE_STATUSES | _CONDITIONAL_ACTIVE_STATUSES
_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_TRAINING_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians", "Student, Health Care"})
_REQUIRED_ROSTER_COLUMNS = frozenset(
    {
        "licensetype",
        "licensenumber",
        "licensestatusdescription",
        "lastname",
        "firstname",
    }
)
_CO_TYPED_RE = re.compile(
    r"^(?:CO[\s.\-]*)?(CDR|DRP|DR|TL)[\s.\-]*([0-9]{1,7})$",
    re.IGNORECASE,
)
_CO_BARE_DIGITS_RE = re.compile(r"^(?:CO[\s.\-]*)?([0-9]{3,7})$", re.IGNORECASE)
_LICENSE_TYPE_SQL = ", ".join(f"'{license_type}'" for license_type in sorted(ELIGIBLE_LICENSE_TYPES))
_STATUS_SQL = ", ".join(f"'{status_val}'" for status_val in sorted(ELIGIBLE_STATUSES))

COLORADO_SOCRATA_CONFIG = SocrataRosterConfig(
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="CO",
    agency=AGENCY,
    error_prefix="colorado_profile",
    dataset_url=ROSTER_URL,
    where_clause=f"licensetype in ({_LICENSE_TYPE_SQL}) AND licensestatusdescription in ({_STATUS_SQL})",
    order_by="licensetype, licensenumber, :id",
    required_columns=_REQUIRED_ROSTER_COLUMNS,
    page_size=50_000,
    max_rows=150_000,
    max_total_bytes=128 * 1024 * 1024,
)


@dataclass(frozen=True)
class ColoradoBindingContext:
    """Pre-indexed CO NPPES typed and bare-digit lookup tables plus unique roster bare digits."""

    candidates_by_typed_license: dict[str, list[dict[str, Any]]]
    candidates_by_bare_digits: dict[str, list[dict[str, Any]]]
    unique_bare_digits: frozenset[str]


@dataclass(frozen=True)
class _ColoradoFactSpec:
    category: str
    fact_type: str
    display: str
    value_by_field: dict[str, Any]
    source_path: str
    raw_fields_by_name: dict[str, Any]
    effective_start: str | None = None
    effective_end: str | None = None
    sensitive: bool = False
    public_default: bool = True


def normalize_co_typed_license(raw_value: Any) -> str | None:
    """Normalize a typed Colorado license (e.g. DR.0068878, CDR.0002251, TL 1234) into TYPE.NNNNNNN."""
    if not isinstance(raw_value, str):
        return None
    matched = _CO_TYPED_RE.fullmatch(clean_roster_text(raw_value).upper())
    if not matched:
        return None
    prefix, digits = matched.group(1), matched.group(2)
    number = int(digits)
    if number <= 0:
        return None
    return f"{prefix}.{number:07d}"


def normalize_co_bare_digits(raw_value: Any) -> str | None:
    """Normalize a bare 3-to-7 digit Colorado license number into zero-padded 7 digits."""
    if not isinstance(raw_value, str):
        return None
    matched = _CO_BARE_DIGITS_RE.fullmatch(clean_roster_text(raw_value))
    if not matched:
        return None
    number = int(matched.group(1))
    return f"{number:07d}" if number > 0 else None


def parse_co_degrees(raw_value: Any) -> list[str]:
    """Split Colorado DORA tilde-delimited degree strings while preserving order and uniqueness."""
    raw_text = str(raw_value or "")
    seen_keys: set[str] = set()
    degrees: list[str] = []
    for piece in raw_text.split("~"):
        cleaned = clean_roster_text(piece)
        key = cleaned.casefold()
        if cleaned and key not in seen_keys:
            seen_keys.add(key)
            degrees.append(cleaned)
    return degrees


def _profession_code(license_type: str, degrees: list[str]) -> str:
    if license_type == "TL":
        return "TL"
    if any("osteopath" in degree.casefold() for degree in degrees):
        return "DO"
    return "MD"


def _build_identity(raw_row: Mapping[str, Any], typed_license: str, bare_digits: str) -> dict[str, Any]:
    first_name = clean_roster_text(raw_row.get("firstname"))
    middle = clean_roster_text(raw_row.get("middlename"))
    last_name = clean_roster_text(raw_row.get("lastname"))
    suffix = clean_roster_text(raw_row.get("suffix"))
    license_type = clean_roster_text(raw_row.get("licensetype")).upper()
    degrees = parse_co_degrees(raw_row.get("degrees"))
    display_parts = [part for part in (first_name, middle, last_name, suffix) if part]
    return {
        "license_number": typed_license,
        "typed_license": typed_license,
        "bare_digits": bare_digits,
        "license_type": license_type,
        "credential_type": _LICENSE_TYPE_LABELS.get(license_type, license_type),
        "profession_code": _profession_code(license_type, degrees),
        "degrees": degrees,
        "first_name": first_name,
        "middle": middle,
        "last_name": last_name,
        "suffix": suffix,
        "display_name": " ".join(display_parts),
    }


def parse_colorado_roster(
    raw_rows: list[dict[str, Any]],
    *,
    evidence: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Filter active eligible Colorado physician rows and collapse duplicate disciplinary rows."""
    if not raw_rows:
        return []
    if not _REQUIRED_ROSTER_COLUMNS <= set(raw_rows[0].keys()):
        raise ValueError("colorado_profile_roster_columns_invalid")
    merged_by_key: dict[str, dict[str, Any]] = {}
    for row_number, raw_row in enumerate(raw_rows, start=1):
        license_type = clean_roster_text(raw_row.get("licensetype")).upper()
        raw_status = clean_roster_text(raw_row.get("licensestatusdescription"))
        if license_type not in ELIGIBLE_LICENSE_TYPES or raw_status not in ELIGIBLE_STATUSES:
            continue
        raw_number = clean_roster_text(raw_row.get("licensenumber"))
        typed_license = normalize_co_typed_license(f"{license_type}.{raw_number}")
        if not typed_license:
            continue
        bare_digits = typed_license.split(".", 1)[1]
        row_sha256 = _hash([typed_license, raw_row])
        occurrence_by_field = {
            "row_number": row_number,
            "row_sha256": row_sha256,
            "source_url": evidence["source_url"],
            "raw_payload": dict(raw_row),
        }
        existing = merged_by_key.get(typed_license)
        if existing is None:
            merged_by_key[typed_license] = {
                "identity": _build_identity(raw_row, typed_license, bare_digits),
                "row_sha256": row_sha256,
                "originals": [occurrence_by_field],
            }
        else:
            existing["originals"].append(occurrence_by_field)
    return [merged_by_key[key] for key in sorted(merged_by_key)]


def build_colorado_binding_context(
    snapshot: Mapping[str, Any],
    full_cohort_records: list[dict[str, Any]],
) -> ColoradoBindingContext:
    """Index CO NPPES candidates by typed license and bare digits plus unique roster bare digits."""
    candidates_by_typed = index_candidates_by_license(snapshot, normalize_co_typed_license)
    candidates_by_bare: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for registry_row in snapshot["registry_rows"]:
        bare = normalize_co_bare_digits(registry_row.get("license_number"))
        if bare:
            candidates_by_bare[bare].append(registry_row)
    digit_counts = Counter(entry["identity"]["bare_digits"] for entry in full_cohort_records)
    unique_bare = frozenset(digits for digits, count in digit_counts.items() if count == 1)
    return ColoradoBindingContext(
        candidates_by_typed_license=candidates_by_typed,
        candidates_by_bare_digits=dict(candidates_by_bare),
        unique_bare_digits=unique_bare,
    )


def _build_fact(
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    spec: _ColoradoFactSpec,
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
        "assertion_type": "regulator_record",
        "verification_status": "regulator_published",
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
            "jurisdiction": "CO",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": [],
        },
    }


def _reconcile_public_status(occurrence_rows: list[Mapping[str, Any]]) -> str:
    statuses = [clean_roster_text(row.get("licensestatusdescription")) for row in occurrence_rows]
    for status_val in statuses:
        if status_val == "Active - Telehealth ONLY":
            return "ACTIVE - TELEHEALTH ONLY"
        if status_val == "Active - Reentry License":
            return "ACTIVE - REENTRY LICENSE"
    return "ACTIVE"


def _co_license_value_by_field(
    identity: Mapping[str, Any],
    public_status: str,
    dates_by_name: Mapping[str, str | None],
    degrees: list[str],
) -> dict[str, Any]:
    value_by_field: dict[str, Any] = {
        "jurisdiction": "CO",
        "license_number": str(identity["license_number"]),
        "license_type": str(identity["license_type"]),
        "credential_type": str(identity["credential_type"]),
        "status": public_status,
        "currently_licensed": True,
    }
    if identity["license_type"] == "CDR":
        value_by_field["compact_license"] = True
    if degrees:
        value_by_field["degrees"] = degrees
    for field_name, field_value in dates_by_name.items():
        if field_value:
            value_by_field[field_name] = field_value
    return value_by_field


def _build_license_fact(
    occurrence_rows: list[Mapping[str, Any]],
    identity: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any]:
    """Build a sanitized public Colorado license fact without exposing disciplinary actions."""
    first_row = occurrence_rows[0]
    public_status = _reconcile_public_status(occurrence_rows)
    degrees = list(
        dict.fromkeys(degree for occ_row in occurrence_rows for degree in parse_co_degrees(occ_row.get("degrees")))
    )
    dates_by_name = {
        "first_issue_date": parse_iso_or_mdy_date(first_row.get("licensefirstissuedate")),
        "last_renewed_date": parse_iso_or_mdy_date(first_row.get("licenselastreneweddate")),
        "expiration_date": parse_iso_or_mdy_date(first_row.get("licenseexpirationdate")),
    }
    value_by_field = _co_license_value_by_field(identity, public_status, dates_by_name, degrees)
    raw_fields_by_name = {
        "licensetype": identity["license_type"],
        "licensenumber": identity["license_number"],
        "licensestatusdescription": public_status,
        "licensefirstissuedate": dates_by_name["first_issue_date"],
        "licenselastreneweddate": dates_by_name["last_renewed_date"],
        "licenseexpirationdate": dates_by_name["expiration_date"],
        "degrees": degrees,
    }
    return _build_fact(
        source_record,
        evidence,
        _ColoradoFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=f"CO — {identity['license_number']} — {identity['credential_type']} — {public_status}",
            value_by_field=value_by_field,
            source_path="roster:license",
            raw_fields_by_name=raw_fields_by_name,
            effective_start=dates_by_name["first_issue_date"] or dates_by_name["last_renewed_date"],
            effective_end=dates_by_name["expiration_date"],
        ),
    )


def _build_specialty_facts(
    occurrence_rows: list[Mapping[str, Any]],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> list[dict[str, Any]]:
    specialties = list(
        dict.fromkeys(
            cleaned for occ_row in occurrence_rows if (cleaned := clean_roster_text(occ_row.get("specialty")))
        )
    )
    return [
        _build_fact(
            source_record,
            evidence,
            _ColoradoFactSpec(
                category="specialties",
                fact_type="specialty",
                display=specialty_name,
                value_by_field={"text": specialty_name, "jurisdiction": "CO"},
                source_path="roster:specialty",
                raw_fields_by_name={"specialty": specialty_name},
            ),
        )
        for specialty_name in specialties
    ]


def _build_regulatory_action_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    raw_status = clean_roster_text(raw_row.get("licensestatusdescription"))
    case_number = clean_roster_text(raw_row.get("casenumber"))
    program_action = clean_roster_text(raw_row.get("programaction"))
    effective_date = parse_iso_or_mdy_date(raw_row.get("disciplineeffectivedate"))
    complete_date = parse_iso_or_mdy_date(raw_row.get("disciplinecompletedate"))
    has_conditional_status = raw_status in _CONDITIONAL_ACTIVE_STATUSES
    if not (has_conditional_status or case_number or program_action):
        return None
    parts = [
        part
        for part in (
            raw_status if has_conditional_status else "",
            program_action,
            f"Case {case_number}" if case_number else "",
        )
        if part
    ]
    value_by_field = {
        "jurisdiction": "CO",
        "license_number": str(source_record["license_number"]),
        "status": raw_status,
        "case_number": case_number or None,
        "program_action": program_action or None,
        "effective_date": effective_date,
        "complete_date": complete_date,
    }
    return _build_fact(
        source_record,
        evidence,
        _ColoradoFactSpec(
            category="regulatory_actions",
            fact_type="disciplinary_action",
            display=" — ".join(parts),
            value_by_field=value_by_field,
            source_path="roster:disciplinary_action",
            raw_fields_by_name={
                "licensestatusdescription": raw_status,
                "casenumber": case_number,
                "programaction": program_action,
                "disciplineeffectivedate": effective_date,
                "disciplinecompletedate": complete_date,
            },
            effective_start=effective_date,
            effective_end=complete_date,
            sensitive=True,
            public_default=False,
        ),
    )


def _build_colorado_source_record(
    roster_record: Mapping[str, Any],
    decision: Mapping[str, Any],
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> dict[str, Any]:
    identity = roster_record["identity"]
    typed_license = identity["license_number"]
    record_key = f"{SOURCE_KEY}:{typed_license}"
    return {
        "record_id": _hash([roster_evidence["run_id"], record_key]),
        "run_id": roster_evidence["run_id"],
        "artifact_id": roster_evidence["artifact_id"],
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": identity["profession_code"],
        "license_id": typed_license,
        "license_number": typed_license,
        "raw_payload": {"roster_occurrences": copy.deepcopy(roster_record["originals"])},
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": "public",
            "roster_identity": copy.deepcopy(identity),
            "quality_flags": [],
        },
        "matched_npi": decision["npi"],
        "match_status": decision["status"],
        "match_evidence": {"jurisdiction": "CO", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def bind_colorado_provider(
    roster_record: Mapping[str, Any],
    *,
    binding_context: ColoradoBindingContext,
    snapshot_sha256: str,
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Bind one Colorado DORA licensee to NPPES (typed Tier-1, unique bare-digit Tier-2) and emit facts."""
    identity = roster_record["identity"]
    typed_license = identity["typed_license"]
    bare_digits = identity["bare_digits"]
    allowed_groupings = (
        _TRAINING_GROUPINGS if identity["license_type"] in TRAINING_LICENSE_TYPES else _PHYSICIAN_GROUPINGS
    )
    decision = decide_socrata_npi_binding(
        identity,
        typed_license,
        binding_context.candidates_by_typed_license.get(typed_license, []),
        state_code="CO",
        normalize_license_fn=normalize_co_typed_license,
        allowed_groupings=allowed_groupings,
        snapshot_sha256=snapshot_sha256,
    )
    if decision["status"] == "unmatched" and bare_digits in binding_context.unique_bare_digits:
        bare_candidates = binding_context.candidates_by_bare_digits.get(bare_digits, [])
        if bare_candidates:
            decision = decide_socrata_npi_binding(
                identity,
                bare_digits,
                bare_candidates,
                state_code="CO",
                normalize_license_fn=normalize_co_bare_digits,
                allowed_groupings=allowed_groupings,
                snapshot_sha256=snapshot_sha256,
                method_name="co_bare_digit_unique_name",
            )
    source_record_by_field = _build_colorado_source_record(roster_record, decision, roster_evidence, row_number)
    occurrence_rows = [occurrence["raw_payload"] for occurrence in roster_record["originals"]]
    facts = [
        _build_license_fact(occurrence_rows, identity, source_record_by_field, roster_evidence),
        *_build_specialty_facts(occurrence_rows, source_record_by_field, roster_evidence),
    ]
    for occ_row in occurrence_rows:
        action_fact = _build_regulatory_action_fact(occ_row, source_record_by_field, roster_evidence)
        if action_fact is not None:
            facts.append(action_fact)
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

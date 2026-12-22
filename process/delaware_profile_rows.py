# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Parse, normalize, and bind Delaware DPR Socrata physician roster records and facts."""

from __future__ import annotations

import copy
import re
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
    split_name_and_suffix,
)

SOURCE_KEY = "delaware-dpr"
SCHEMA_VERSION = "de-dpr-profile/v1"
AGENCY = "Delaware Division of Professional Regulation"
ROSTER_URL = "https://data.delaware.gov/resource/pjnv-eaih.csv"
COVERAGE_SCOPE = "active_delaware_physicians_and_acgme_training_licenses"

FULL_PHYSICIAN_TYPES = frozenset(
    {
        "Physician M.D.",
        "Physician D.O.",
        "Medical Interstate Telehealth Registration-MD-DO",
        "Administrative Medical",
        "Physician - Limited",
        "Physician M.D.-Volunteer",
        "Temporary Physician",
    }
)
TRAINING_LICENSE_TYPE = "ACGME Training"
ELIGIBLE_LICENSE_TYPES = FULL_PHYSICIAN_TYPES | frozenset({TRAINING_LICENSE_TYPE})
ACTIVE_STATUS = "Active"
PROBATION_STATUS = "Probation"
ELIGIBLE_STATUSES = frozenset({ACTIVE_STATUS, PROBATION_STATUS})
_ELIGIBLE_STATUSES_UPPER = frozenset(status_val.upper() for status_val in ELIGIBLE_STATUSES)
_NON_ACTION_MARKERS = frozenset({"", "N", "NO", "NONE"})
_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_TRAINING_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians", "Student, Health Care"})
_REQUIRED_ROSTER_COLUMNS = frozenset(
    {
        "last_name",
        "first_name",
        "license_no",
        "profession_id",
        "license_type",
        "license_status",
    }
)
_DE_HYPHENATED_RE = re.compile(r"^(C12|C[127NVLT])-(0*[1-9][0-9]{0,6}|[0-9][A-Z][0-9]{5})$")
_DE_C12_COMPACT_RE = re.compile(r"^(C12)(?:(?=[0-9]{7}$)(0*[1-9][0-9]{0,6})|([0-9][A-Z][0-9]{5}))$")
_DE_COMPACT_RE = re.compile(r"^(C[127NVLT])(0*[1-9][0-9]{0,6}|[0-9][A-Z][0-9]{5})$")
_LICENSE_TYPE_SQL = ", ".join(f"'{lic_type}'" for lic_type in sorted(ELIGIBLE_LICENSE_TYPES))
_STATUS_SQL = ", ".join(f"'{status_val}'" for status_val in sorted(ELIGIBLE_STATUSES))

DELAWARE_SOCRATA_CONFIG = SocrataRosterConfig(
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="DE",
    agency=AGENCY,
    error_prefix="delaware_profile",
    dataset_url=ROSTER_URL,
    where_clause=(
        f"profession_id='Medical Practice' AND license_type in ({_LICENSE_TYPE_SQL}) "
        f"AND license_status in ({_STATUS_SQL})"
    ),
    order_by="license_no, :id",
    required_columns=_REQUIRED_ROSTER_COLUMNS,
    page_size=50_000,
    max_rows=100_000,
    max_total_bytes=128 * 1024 * 1024,
)


@dataclass(frozen=True)
class DelawareBindingContext:
    """Pre-indexed DE NPPES canonical license lookup table."""

    candidates_by_license: dict[str, list[dict[str, Any]]]


@dataclass(frozen=True)
class _DelawareFactSpec:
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


def _format_de_body(raw_body: str) -> str | None:
    if raw_body.isdigit():
        numeric_value = int(raw_body)
        return f"{numeric_value:07d}" if numeric_value > 0 else None
    return raw_body


def normalize_de_license(raw_value: Any) -> str | None:
    """Normalize Delaware physician license numbers across hyphenated and compact forms."""
    if not isinstance(raw_value, str):
        return None
    cleaned = clean_roster_text(raw_value).replace(" ", "").upper()
    if not cleaned:
        return None
    for pattern in (_DE_HYPHENATED_RE, _DE_C12_COMPACT_RE, _DE_COMPACT_RE):
        matched = pattern.fullmatch(cleaned)
        if not matched:
            continue
        raw_body = matched.group(2) or matched.group(3)
        formatted_body = _format_de_body(raw_body)
        return f"{matched.group(1)}-{formatted_body}" if formatted_body else None
    return None


def _profession_code(license_type: str) -> str:
    lowered = license_type.casefold()
    if license_type == TRAINING_LICENSE_TYPE:
        return "ACGME"
    if "d.o." in lowered:
        return "DO"
    if "telehealth" in lowered:
        return "TELEHEALTH"
    if "administrative" in lowered:
        return "ADMIN"
    return "MD"


def _build_identity(raw_row: Mapping[str, Any], canonical_license: str) -> dict[str, Any]:
    first_name, suffix_from_first = split_name_and_suffix(raw_row.get("first_name"), is_first_name=True)
    last_name, resolved_suffix = split_name_and_suffix(raw_row.get("last_name"), existing_suffix=suffix_from_first)
    license_type = clean_roster_text(raw_row.get("license_type"))
    display_parts = [part for part in (first_name, last_name, resolved_suffix) if part]
    return {
        "license_number": canonical_license,
        "license_type": license_type,
        "profession_code": _profession_code(license_type),
        "first_name": first_name,
        "middle": "",
        "last_name": last_name,
        "suffix": resolved_suffix,
        "display_name": " ".join(display_parts),
    }


def parse_delaware_roster(
    raw_rows: list[dict[str, Any]],
    *,
    evidence: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Filter eligible Delaware Medical Practice rows and reject empty statuses."""
    if not raw_rows:
        return []
    if not _REQUIRED_ROSTER_COLUMNS <= set(raw_rows[0].keys()):
        raise ValueError("delaware_profile_roster_columns_invalid")
    merged_by_license: dict[str, dict[str, Any]] = {}
    for row_number, raw_row in enumerate(raw_rows, start=1):
        profession_id = clean_roster_text(raw_row.get("profession_id"))
        license_type = clean_roster_text(raw_row.get("license_type"))
        raw_status = clean_roster_text(raw_row.get("license_status"))
        if (
            profession_id != "Medical Practice"
            or license_type not in ELIGIBLE_LICENSE_TYPES
            or not raw_status
            or raw_status.upper() not in _ELIGIBLE_STATUSES_UPPER
        ):
            continue
        canonical_license = normalize_de_license(raw_row.get("license_no"))
        if not canonical_license:
            continue
        row_sha256 = _hash([canonical_license, raw_row])
        occurrence_by_field = {
            "row_number": row_number,
            "row_sha256": row_sha256,
            "source_url": evidence["source_url"],
            "raw_payload": dict(raw_row),
        }
        existing = merged_by_license.get(canonical_license)
        if existing is None:
            merged_by_license[canonical_license] = {
                "identity": _build_identity(raw_row, canonical_license),
                "row_sha256": row_sha256,
                "originals": [occurrence_by_field],
            }
        else:
            existing["originals"].append(occurrence_by_field)
    return [merged_by_license[key] for key in sorted(merged_by_license)]


def build_delaware_binding_context(
    snapshot: Mapping[str, Any],
    full_cohort_records: list[dict[str, Any]],
) -> DelawareBindingContext:
    """Index Delaware NPPES candidates by canonical license number."""
    del full_cohort_records
    return DelawareBindingContext(
        candidates_by_license=index_candidates_by_license(snapshot, normalize_de_license),
    )


def _build_fact(
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    spec: _DelawareFactSpec,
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
            "jurisdiction": "DE",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": [],
        },
    }


def _build_license_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    raw_status = clean_roster_text(raw_row.get("license_status"))
    if raw_status.upper() != ACTIVE_STATUS.upper():
        return None
    canonical_license = str(source_record["license_number"])
    license_type = clean_roster_text(raw_row.get("license_type"))
    issue_date = parse_iso_or_mdy_date(raw_row.get("issue_date"))
    expiration_date = parse_iso_or_mdy_date(raw_row.get("expiration_date"))
    value_by_field: dict[str, Any] = {
        "jurisdiction": "DE",
        "license_number": canonical_license,
        "license_type": license_type,
        "status": "ACTIVE",
        "currently_licensed": True,
    }
    if issue_date:
        value_by_field["issue_date"] = issue_date
    if expiration_date:
        value_by_field["expiration_date"] = expiration_date
    return _build_fact(
        source_record,
        evidence,
        _DelawareFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=f"DE — {canonical_license} — {license_type} — ACTIVE",
            value_by_field=value_by_field,
            source_path="roster:license",
            raw_fields_by_name={
                "license_no": canonical_license,
                "license_type": license_type,
                "license_status": "ACTIVE",
                "issue_date": issue_date,
                "expiration_date": expiration_date,
            },
            effective_start=issue_date,
            effective_end=expiration_date,
        ),
    )


def _build_location_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    city = clean_roster_text(raw_row.get("city"))
    state = clean_roster_text(raw_row.get("state")).upper()
    postal = clean_roster_text(raw_row.get("zip_code"))
    country = clean_roster_text(raw_row.get("country"))
    if not city:
        return None
    city_state = ", ".join(part for part in (city, state) if part)
    display = " ".join(part for part in (city_state, postal) if part)
    value_by_field: dict[str, Any] = {
        "city": city,
        "state": state or None,
        "zip": postal or None,
    }
    if country:
        value_by_field["country"] = country
    return _build_fact(
        source_record,
        evidence,
        _DelawareFactSpec(
            category="locations",
            fact_type="provider_address",
            display=display,
            value_by_field=value_by_field,
            source_path="roster:location",
            raw_fields_by_name={
                "city": city,
                "state": state,
                "zip_code": postal,
                "country": country,
            },
        ),
    )


def _build_regulatory_action_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    raw_status = clean_roster_text(raw_row.get("license_status"))
    disciplinary_flag = clean_roster_text(raw_row.get("disciplinary_action")).upper()
    is_probation = raw_status.upper() == PROBATION_STATUS.upper()
    has_disciplinary_flag = disciplinary_flag not in _NON_ACTION_MARKERS
    if not (is_probation or has_disciplinary_flag):
        return None
    parts = [
        part
        for part in (
            raw_status if is_probation else "",
            f"DisciplinaryAction: {disciplinary_flag}" if has_disciplinary_flag else "",
        )
        if part
    ]
    return _build_fact(
        source_record,
        evidence,
        _DelawareFactSpec(
            category="regulatory_actions",
            fact_type="disciplinary_action",
            display=" — ".join(parts),
            value_by_field={
                "jurisdiction": "DE",
                "license_number": str(source_record["license_number"]),
                "status": raw_status,
                "disciplinary_action": disciplinary_flag or None,
            },
            source_path="roster:disciplinary_action",
            raw_fields_by_name={
                "license_status": raw_status,
                "disciplinary_action": disciplinary_flag,
            },
            sensitive=True,
            public_default=False,
        ),
    )


def _build_delaware_source_record(
    roster_record: Mapping[str, Any],
    decision: Mapping[str, Any],
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> dict[str, Any]:
    identity = roster_record["identity"]
    canonical_license = identity["license_number"]
    record_key = f"{SOURCE_KEY}:{canonical_license}"
    return {
        "record_id": _hash([roster_evidence["run_id"], record_key]),
        "run_id": roster_evidence["run_id"],
        "artifact_id": roster_evidence["artifact_id"],
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": identity["profession_code"],
        "license_id": canonical_license,
        "license_number": canonical_license,
        "raw_payload": {"roster_occurrences": copy.deepcopy(roster_record["originals"])},
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": "public",
            "roster_identity": copy.deepcopy(identity),
            "quality_flags": [],
        },
        "matched_npi": decision["npi"],
        "match_status": decision["status"],
        "match_evidence": {"jurisdiction": "DE", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def bind_delaware_provider(
    roster_record: Mapping[str, Any],
    *,
    binding_context: DelawareBindingContext,
    snapshot_sha256: str,
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Bind one Delaware DPR physician or trainee to NPPES and emit public/withheld facts."""
    identity = roster_record["identity"]
    canonical_license = identity["license_number"]
    allowed_groupings = (
        _TRAINING_GROUPINGS if identity["license_type"] == TRAINING_LICENSE_TYPE else _PHYSICIAN_GROUPINGS
    )
    decision = decide_socrata_npi_binding(
        identity,
        canonical_license,
        binding_context.candidates_by_license.get(canonical_license, []),
        state_code="DE",
        normalize_license_fn=normalize_de_license,
        allowed_groupings=allowed_groupings,
        snapshot_sha256=snapshot_sha256,
    )
    source_record_by_field = _build_delaware_source_record(roster_record, decision, roster_evidence, row_number)
    occurrence_rows = [occurrence["raw_payload"] for occurrence in roster_record["originals"]]
    has_non_active_status = any(
        clean_roster_text(occ_row.get("license_status")).upper() != ACTIVE_STATUS.upper() for occ_row in occurrence_rows
    )
    facts: list[dict[str, Any]] = []
    if not has_non_active_status:
        license_fact = _build_license_fact(occurrence_rows[0], source_record_by_field, roster_evidence)
        if license_fact is not None:
            facts.append(license_fact)
            location_fact = _build_location_fact(occurrence_rows[0], source_record_by_field, roster_evidence)
            if location_fact is not None:
                facts.append(location_fact)
    for occ_row in occurrence_rows:
        action_fact = _build_regulatory_action_fact(occ_row, source_record_by_field, roster_evidence)
        if action_fact is not None:
            facts.append(action_fact)
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

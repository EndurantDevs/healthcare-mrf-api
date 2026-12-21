# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Parse, normalize, and bind Washington State DOH Socrata physician roster records and facts."""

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

SOURCE_KEY = "washington-doh"
SCHEMA_VERSION = "wa-doh-profile/v1"
AGENCY = "Washington State Department of Health"
ROSTER_URL = "https://data.wa.gov/resource/qxh8-f4bd.csv"
COVERAGE_SCOPE = "active_washington_physicians_and_limited_training_licenses"

FULL_PHYSICIAN_CREDENTIAL_TYPES = frozenset(
    {
        "Physician And Surgeon License",
        "Physician and Surgeon License Interstate Medical Licensure Compact",
        "Osteopathic Physician & Surgeon License",
        "Osteopathic Physician and Surgeon License Interstate Medical Licensure Compact",
    }
)
TRAINING_LIMITED_CREDENTIAL_TYPES = frozenset(
    {
        "Physician And Surgeon Residency Limited License",
        "Osteopathic Physician & Surgeon Limited License",
        "Physician and Surgeon Clinical Experience License",
        "Physician And Surgeon Teaching Research Limited License",
        "Physician And Surgeon Fellowship Limited License",
        "Physician And Surgeon Institution License",
        "Osteopathic Physician & Surgeon Temporary Permit",
    }
)
ELIGIBLE_CREDENTIAL_TYPES = FULL_PHYSICIAN_CREDENTIAL_TYPES | TRAINING_LIMITED_CREDENTIAL_TYPES
_CLEAN_ACTIVE_STATUSES = frozenset({"Active", "Active Not Renewable"})
_CONDITIONAL_ACTIVE_STATUSES = frozenset(
    {
        "Active With Conditions",
        "Active With Restrictions",
        "Active On Probation",
    }
)
ELIGIBLE_STATUSES = _CLEAN_ACTIVE_STATUSES | _CONDITIONAL_ACTIVE_STATUSES
_ACTION_TAKEN_TRIGGERS = frozenset({"yes", "pending"})
_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_TRAINING_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians", "Student, Health Care"})
_REQUIRED_ROSTER_COLUMNS = frozenset(
    {
        "credentialnumber",
        "lastname",
        "firstname",
        "credentialtype",
        "status",
    }
)
_CREDENTIAL_KEY_RE = re.compile(r"[A-Z0-9.-]{5,32}")
_WA_TYPED_RE = re.compile(
    r"^(?:[A-Z]+\.)?(MD|OP|DO|ML|OL|TR|FE|TO)[\s.\-]*([0-9]{1,8})(?:-IMLC|\.PORTABLE)?$",
    re.IGNORECASE,
)
_WA_BARE_DIGITS_RE = re.compile(r"^([0-9]{4,8})$")
_CREDENTIAL_SQL = ", ".join(f"'{cred_type}'" for cred_type in sorted(ELIGIBLE_CREDENTIAL_TYPES))
_STATUS_SQL = ", ".join(f"'{status_val}'" for status_val in sorted(ELIGIBLE_STATUSES))

WASHINGTON_SOCRATA_CONFIG = SocrataRosterConfig(
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="WA",
    agency=AGENCY,
    error_prefix="washington_profile",
    dataset_url=ROSTER_URL,
    where_clause=f"credentialtype in ({_CREDENTIAL_SQL}) AND status in ({_STATUS_SQL})",
    order_by="credentialnumber",
    required_columns=_REQUIRED_ROSTER_COLUMNS,
    page_size=50_000,
    max_rows=150_000,
    max_total_bytes=128 * 1024 * 1024,
)


@dataclass(frozen=True)
class WashingtonBindingContext:
    """Pre-indexed WA NPPES typed and bare-digit lookup tables plus unique roster digits."""

    candidates_by_typed_license: dict[str, list[dict[str, Any]]]
    candidates_by_bare_digits: dict[str, list[dict[str, Any]]]
    unique_bare_digits: frozenset[str]


@dataclass(frozen=True)
class _WashingtonFactSpec:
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


def normalize_wa_credential_key(raw_value: Any) -> str | None:
    """Normalize a Washington credentialnumber into a canonical storage key preserving suffixes."""
    if not isinstance(raw_value, str):
        return None
    cleaned = clean_roster_text(raw_value).upper()
    return cleaned if _CREDENTIAL_KEY_RE.fullmatch(cleaned) else None


def normalize_wa_typed_license(raw_value: Any) -> str | None:
    """Normalize a typed Washington physician license (e.g. MD.MD.00012345 or MD 12345) to TYPE+8 digits."""
    if not isinstance(raw_value, str):
        return None
    matched = _WA_TYPED_RE.fullmatch(clean_roster_text(raw_value).upper())
    if not matched:
        return None
    prefix, digits = matched.group(1), matched.group(2)
    number = int(digits)
    if number <= 0:
        return None
    canonical_prefix = "OP" if prefix == "DO" else prefix
    return f"{canonical_prefix}{number:08d}"


def normalize_wa_bare_digits(raw_value: Any) -> str | None:
    """Normalize a bare 4-to-8 digit Washington NPPES license number into zero-padded 8 digits."""
    if not isinstance(raw_value, str):
        return None
    matched = _WA_BARE_DIGITS_RE.fullmatch(clean_roster_text(raw_value))
    if not matched:
        return None
    number = int(matched.group(1))
    return f"{number:08d}" if number > 0 else None


def _profession_code(credential_type: str) -> str:
    lowered = credential_type.casefold()
    if "osteopathic" in lowered:
        return "DO"
    if any(token in lowered for token in ("residency", "fellowship", "limited", "clinical experience")):
        return "LIMITED"
    return "MD"


def _build_identity(raw_row: Mapping[str, Any], credential_key: str, typed_license: str) -> dict[str, Any]:
    first_name = clean_roster_text(raw_row.get("firstname"))
    middle = clean_roster_text(raw_row.get("middlename"))
    last_name = clean_roster_text(raw_row.get("lastname"))
    credential_type = clean_roster_text(raw_row.get("credentialtype"))
    display_parts = [part for part in (first_name, middle, last_name) if part]
    return {
        "license_number": credential_key,
        "typed_license": typed_license,
        "bare_digits": typed_license[2:],
        "credential_type": credential_type,
        "profession_code": _profession_code(credential_type),
        "first_name": first_name,
        "middle": middle,
        "last_name": last_name,
        "suffix": "",
        "display_name": " ".join(display_parts),
    }


def parse_washington_roster(
    raw_rows: list[dict[str, Any]],
    *,
    evidence: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Filter active eligible Washington DOH physician/training rows and collapse duplicates."""
    if not raw_rows:
        return []
    if not _REQUIRED_ROSTER_COLUMNS <= set(raw_rows[0].keys()):
        raise ValueError("washington_profile_roster_columns_invalid")
    merged_by_key: dict[str, dict[str, Any]] = {}
    for row_number, raw_row in enumerate(raw_rows, start=1):
        credential_type = clean_roster_text(raw_row.get("credentialtype"))
        raw_status = clean_roster_text(raw_row.get("status"))
        if credential_type not in ELIGIBLE_CREDENTIAL_TYPES or raw_status not in ELIGIBLE_STATUSES:
            continue
        credential_key = normalize_wa_credential_key(raw_row.get("credentialnumber"))
        typed_license = normalize_wa_typed_license(raw_row.get("credentialnumber"))
        if not credential_key or not typed_license:
            continue
        row_sha256 = _hash([credential_key, raw_row])
        occurrence_by_field = {
            "row_number": row_number,
            "row_sha256": row_sha256,
            "source_url": evidence["source_url"],
            "raw_payload": dict(raw_row),
        }
        existing = merged_by_key.get(credential_key)
        if existing is None:
            merged_by_key[credential_key] = {
                "identity": _build_identity(raw_row, credential_key, typed_license),
                "row_sha256": row_sha256,
                "originals": [occurrence_by_field],
            }
        else:
            existing["originals"].append(occurrence_by_field)
    return [merged_by_key[key] for key in sorted(merged_by_key)]


def build_washington_binding_context(
    snapshot: Mapping[str, Any],
    full_cohort_records: list[dict[str, Any]],
) -> WashingtonBindingContext:
    """Index WA NPPES candidates by typed license and bare digits plus unique roster bare digits."""
    candidates_by_typed = index_candidates_by_license(snapshot, normalize_wa_typed_license)
    candidates_by_bare: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for registry_row in snapshot["registry_rows"]:
        bare = normalize_wa_bare_digits(registry_row.get("license_number"))
        if bare:
            candidates_by_bare[bare].append(registry_row)
    digit_counts = Counter(entry["identity"]["bare_digits"] for entry in full_cohort_records)
    unique_bare = frozenset(digits for digits, count in digit_counts.items() if count == 1)
    return WashingtonBindingContext(
        candidates_by_typed_license=candidates_by_typed,
        candidates_by_bare_digits=dict(candidates_by_bare),
        unique_bare_digits=unique_bare,
    )


def _build_fact(
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    spec: _WashingtonFactSpec,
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
            "jurisdiction": "WA",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": [],
        },
    }


def _wa_license_value_by_field(
    credential_key: str,
    credential_type: str,
    public_status: str,
    dates_by_name: Mapping[str, str | None],
) -> dict[str, Any]:
    is_compact = "interstate medical licensure compact" in credential_type.casefold() or credential_key.endswith(
        "-IMLC"
    )
    value_by_field: dict[str, Any] = {
        "jurisdiction": "WA",
        "license_number": credential_key,
        "credential_type": credential_type,
        "status": public_status,
        "currently_licensed": True,
    }
    if is_compact:
        value_by_field["compact_license"] = True
    if credential_key.endswith(".PORTABLE"):
        value_by_field["portable_license"] = True
    for field_name, field_value in dates_by_name.items():
        if field_value:
            value_by_field[field_name] = field_value
    return value_by_field


def _build_license_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any]:
    """Build a sanitized public Washington license fact without exposing birthyear or actions."""
    credential_key = str(source_record["license_number"])
    credential_type = clean_roster_text(raw_row.get("credentialtype"))
    raw_status = clean_roster_text(raw_row.get("status"))
    public_status = "ACTIVE NOT RENEWABLE" if raw_status == "Active Not Renewable" else "ACTIVE"
    dates_by_name = {
        "first_issue_date": parse_iso_or_mdy_date(raw_row.get("firstissuedate")),
        "last_issue_date": parse_iso_or_mdy_date(raw_row.get("lastissuedate")),
        "expiration_date": parse_iso_or_mdy_date(raw_row.get("expirationdate")),
        "ce_due_date": parse_iso_or_mdy_date(raw_row.get("ceduedate")),
    }
    value_by_field = _wa_license_value_by_field(credential_key, credential_type, public_status, dates_by_name)
    raw_fields_by_name = {
        "credentialnumber": credential_key,
        "credentialtype": credential_type,
        "status": public_status,
        "firstissuedate": dates_by_name["first_issue_date"],
        "lastissuedate": dates_by_name["last_issue_date"],
        "expirationdate": dates_by_name["expiration_date"],
        "ceduedate": dates_by_name["ce_due_date"],
    }
    return _build_fact(
        source_record,
        evidence,
        _WashingtonFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=f"WA — {credential_key} — {credential_type} — {public_status}",
            value_by_field=value_by_field,
            source_path="roster:license",
            raw_fields_by_name=raw_fields_by_name,
            effective_start=dates_by_name["first_issue_date"] or dates_by_name["last_issue_date"],
            effective_end=dates_by_name["expiration_date"],
        ),
    )


def _build_regulatory_action_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    raw_status = clean_roster_text(raw_row.get("status"))
    action_taken = clean_roster_text(raw_row.get("actiontaken"))
    has_conditional_status = raw_status in _CONDITIONAL_ACTIVE_STATUSES
    has_action = action_taken.casefold() in _ACTION_TAKEN_TRIGGERS
    if not (has_conditional_status or has_action):
        return None
    parts = [
        part
        for part in (raw_status if has_conditional_status else "", f"ActionTaken: {action_taken}" if has_action else "")
        if part
    ]
    value_by_field = {
        "jurisdiction": "WA",
        "license_number": str(source_record["license_number"]),
        "status": raw_status,
        "action_taken": action_taken or None,
    }
    return _build_fact(
        source_record,
        evidence,
        _WashingtonFactSpec(
            category="regulatory_actions",
            fact_type="disciplinary_action",
            display=" — ".join(parts),
            value_by_field=value_by_field,
            source_path="roster:disciplinary_action",
            raw_fields_by_name={"status": raw_status, "actiontaken": action_taken},
            sensitive=True,
            public_default=False,
        ),
    )


def _build_washington_source_record(
    roster_record: Mapping[str, Any],
    decision: Mapping[str, Any],
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> dict[str, Any]:
    identity = roster_record["identity"]
    credential_key = identity["license_number"]
    record_key = f"{SOURCE_KEY}:{credential_key}"
    return {
        "record_id": _hash([roster_evidence["run_id"], record_key]),
        "run_id": roster_evidence["run_id"],
        "artifact_id": roster_evidence["artifact_id"],
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": identity["profession_code"],
        "license_id": credential_key,
        "license_number": credential_key,
        "raw_payload": {"roster_occurrences": copy.deepcopy(roster_record["originals"])},
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": "public",
            "roster_identity": copy.deepcopy(identity),
            "quality_flags": [],
        },
        "matched_npi": decision["npi"],
        "match_status": decision["status"],
        "match_evidence": {"jurisdiction": "WA", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def bind_washington_provider(
    roster_record: Mapping[str, Any],
    *,
    binding_context: WashingtonBindingContext,
    snapshot_sha256: str,
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Bind one Washington DOH licensee to NPPES (typed Tier-1, unique bare-digit Tier-2) and emit facts."""
    identity = roster_record["identity"]
    typed_license = identity["typed_license"]
    bare_digits = identity["bare_digits"]
    allowed_groupings = (
        _TRAINING_GROUPINGS
        if identity["credential_type"] in TRAINING_LIMITED_CREDENTIAL_TYPES
        else _PHYSICIAN_GROUPINGS
    )
    decision = decide_socrata_npi_binding(
        identity,
        typed_license,
        binding_context.candidates_by_typed_license.get(typed_license, []),
        state_code="WA",
        normalize_license_fn=normalize_wa_typed_license,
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
                state_code="WA",
                normalize_license_fn=normalize_wa_bare_digits,
                allowed_groupings=allowed_groupings,
                snapshot_sha256=snapshot_sha256,
                method_name="wa_bare_digit_unique_name",
            )
    source_record_by_field = _build_washington_source_record(roster_record, decision, roster_evidence, row_number)
    occurrence_rows = [occurrence["raw_payload"] for occurrence in roster_record["originals"]]
    facts = [_build_license_fact(occurrence_rows[0], source_record_by_field, roster_evidence)]
    for occ_row in occurrence_rows:
        action_fact = _build_regulatory_action_fact(occ_row, source_record_by_field, roster_evidence)
        if action_fact is not None:
            facts.append(action_fact)
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

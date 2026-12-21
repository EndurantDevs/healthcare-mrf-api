# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Parse, normalize, and bind Connecticut State physician/resident Socrata roster records and facts."""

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
    parse_iso_or_mdy_date,
)

SOURCE_KEY = "connecticut-dcp"
SCHEMA_VERSION = "ct-dcp-profile/v1"
AGENCY = "Connecticut Department of Public Health"
ROSTER_URL = "https://data.ct.gov/resource/ngch-56tr.csv"
COVERAGE_SCOPE = "active_connecticut_physicians_and_resident_physicians"

ELIGIBLE_CREDENTIALS = frozenset({"Physician/Surgeon", "Resident Physician"})
RESIDENT_CREDENTIAL = "Resident Physician"
ELIGIBLE_STATUSES = frozenset({"ACTIVE", "ACTIVE IN RENEWAL", "APPROVED"})
SUSPENDED_STATUS_REASON = "SUSPENDED - MAY NOT PRACTICE"
_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_RESIDENT_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians", "Student, Health Care"})
_REQUIRED_ROSTER_COLUMNS = frozenset(
    {
        "credentialid",
        "name",
        "type",
        "fullcredentialcode",
        "credentialnumber",
        "credential",
        "status",
        "active",
    }
)
_FULL_CODE_RE = re.compile(r"[A-Z0-9.-]{3,32}")
_CT_LICENSE_RE = re.compile(r"^(?:CT[\s.\-]*)?(?:1\.)?([0-9]{1,6})(?:-(DO|RES))?$", re.IGNORECASE)
_NAME_SPLIT_RE = re.compile(r"[\s-]+")
_PO_BOX_RE = re.compile(r"\bP\.?\s*O\.?\s*BOX\b", re.IGNORECASE)
_DEPT_PREFIX_RE = re.compile(r"\b(?:DIVISION|DEPT|DEPARTMENT|HOSPITAL|CENTER|ATTN|C/O)\b", re.IGNORECASE)
_DEGREE_SUFFIXES = frozenset(
    {
        "MD",
        "DO",
        "MBBS",
        "MBBCH",
        "PHD",
        "MPH",
        "MBA",
        "MS",
        "PA",
        "FACP",
        "FACS",
        "FACC",
        "FACOG",
        "FAAP",
        "FACEP",
        "FACE",
        "FCCP",
        "FASN",
    }
)
_GENERATIONAL_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_CREDENTIAL_SQL = ", ".join(f"'{cred}'" for cred in sorted(ELIGIBLE_CREDENTIALS))
_STATUS_SQL = ", ".join(f"'{status_val}'" for status_val in sorted(ELIGIBLE_STATUSES))

CONNECTICUT_SOCRATA_CONFIG = SocrataRosterConfig(
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="CT",
    agency=AGENCY,
    error_prefix="connecticut_profile",
    dataset_url=ROSTER_URL,
    where_clause=f"active='1' AND type='INDIVIDUAL' AND credential in ({_CREDENTIAL_SQL}) AND status in ({_STATUS_SQL})",
    order_by="credentialid",
    required_columns=_REQUIRED_ROSTER_COLUMNS,
    page_size=50_000,
    max_rows=100_000,
    max_total_bytes=128 * 1024 * 1024,
)


@dataclass(frozen=True)
class ConnecticutBindingContext:
    """Pre-indexed CT NPPES 6-digit license candidates and unique active roster 6-digit keys."""

    candidates_by_digits6: dict[str, list[dict[str, Any]]]
    unique_digits6: frozenset[str]


@dataclass(frozen=True)
class _ConnecticutFactSpec:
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
    quality_flags: tuple[str, ...] = ()


def normalize_ct_full_code(raw_value: Any) -> str | None:
    """Normalize Connecticut fullcredentialcode into a canonical storage key."""
    if not isinstance(raw_value, str):
        return None
    cleaned = clean_roster_text(raw_value).upper()
    return cleaned if _FULL_CODE_RE.fullmatch(cleaned) else None


def normalize_ct_license_parts(raw_value: Any) -> tuple[str, str | None] | None:
    """Parse a CT license string into (zero-padded 6-digit number, optional DO/RES subcategory)."""
    if not isinstance(raw_value, str):
        return None
    matched = _CT_LICENSE_RE.fullmatch(clean_roster_text(raw_value).upper())
    if not matched:
        return None
    number = int(matched.group(1))
    if number <= 0:
        return None
    subcat = matched.group(2).upper() if matched.group(2) else None
    return f"{number:06d}", subcat


def parse_ct_full_name(raw_name: Any) -> tuple[list[str], str]:
    """Normalize a CT single-string name into (clean lowercase name tokens, optional generational suffix)."""
    cleaned = clean_roster_text(raw_name).replace(",", " ")
    raw_tokens = [tok.strip(".,") for tok in _NAME_SPLIT_RE.split(cleaned) if tok.strip(".,")]
    suffix = ""
    while len(raw_tokens) > 2:
        tail = raw_tokens[-1].upper()
        if tail in _DEGREE_SUFFIXES:
            raw_tokens.pop()
            continue
        if tail in _GENERATIONAL_SUFFIXES and not suffix:
            suffix = raw_tokens.pop().upper()
            continue
        break
    return [tok.casefold() for tok in raw_tokens], suffix


def _profession_code(credential: str, subcategory: str) -> str:
    if credential == RESIDENT_CREDENTIAL or subcategory == "RES":
        return "RES"
    if subcategory == "DO":
        return "DO"
    return "MD"


def _build_identity(
    raw_row: Mapping[str, Any],
    full_code: str,
    digits6: str,
    subcategory: str | None,
) -> dict[str, Any]:
    raw_name = clean_roster_text(raw_row.get("name"))
    name_tokens, suffix = parse_ct_full_name(raw_name)
    credential = clean_roster_text(raw_row.get("credential"))
    resolved_subcat = clean_roster_text(raw_row.get("credentialsubcategory")).upper() or (subcategory or "")
    return {
        "license_number": full_code,
        "digits6": digits6,
        "subcategory": resolved_subcat,
        "credential": credential,
        "profession_code": _profession_code(credential, resolved_subcat),
        "full_name_tokens": name_tokens,
        "suffix": suffix,
        "display_name": raw_name,
    }


def parse_connecticut_roster(
    raw_rows: list[dict[str, Any]],
    *,
    evidence: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Filter active eligible CT individual physician/resident rows and collapse duplicates."""
    if not raw_rows:
        return []
    if not _REQUIRED_ROSTER_COLUMNS <= set(raw_rows[0].keys()):
        raise ValueError("connecticut_profile_roster_columns_invalid")
    merged_by_code: dict[str, dict[str, Any]] = {}
    for row_number, raw_row in enumerate(raw_rows, start=1):
        if clean_roster_text(raw_row.get("active")) != "1":
            continue
        if clean_roster_text(raw_row.get("type")).upper() != "INDIVIDUAL":
            continue
        credential = clean_roster_text(raw_row.get("credential"))
        raw_status = clean_roster_text(raw_row.get("status")).upper()
        if credential not in ELIGIBLE_CREDENTIALS or raw_status not in ELIGIBLE_STATUSES:
            continue
        full_code = normalize_ct_full_code(raw_row.get("fullcredentialcode"))
        if not full_code:
            continue
        parsed_parts = normalize_ct_license_parts(full_code)
        if parsed_parts is None:
            continue
        digits6, subcategory = parsed_parts
        row_sha256 = _hash([full_code, raw_row])
        occurrence_by_field = {
            "row_number": row_number,
            "row_sha256": row_sha256,
            "source_url": evidence["source_url"],
            "raw_payload": dict(raw_row),
        }
        existing = merged_by_code.get(full_code)
        if existing is None:
            merged_by_code[full_code] = {
                "identity": _build_identity(raw_row, full_code, digits6, subcategory),
                "row_sha256": row_sha256,
                "originals": [occurrence_by_field],
            }
        else:
            existing["originals"].append(occurrence_by_field)
    return [merged_by_code[code] for code in sorted(merged_by_code)]


def build_connecticut_binding_context(
    snapshot: Mapping[str, Any],
    full_cohort_records: list[dict[str, Any]],
) -> ConnecticutBindingContext:
    """Index CT NPPES candidates by canonical 6-digit license number plus unique roster 6-digit keys."""
    candidates_by_digits6: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for registry_row in snapshot["registry_rows"]:
        parsed = normalize_ct_license_parts(registry_row.get("license_number"))
        if parsed is not None:
            candidates_by_digits6[parsed[0]].append(registry_row)
    digit_counts = Counter(entry["identity"]["digits6"] for entry in full_cohort_records)
    unique_digits6 = frozenset(digits for digits, count in digit_counts.items() if count == 1)
    return ConnecticutBindingContext(
        candidates_by_digits6=dict(candidates_by_digits6),
        unique_digits6=unique_digits6,
    )


def _ct_candidate_normalizer(expected_subcategory: str, *, allow_untyped_digits: bool):
    def _normalize(raw_value: Any) -> str | None:
        parsed = normalize_ct_license_parts(raw_value)
        if parsed is None:
            return None
        digits6, cand_subcat = parsed
        if cand_subcat is not None:
            return digits6 if cand_subcat == expected_subcategory else None
        return digits6 if allow_untyped_digits else None

    return _normalize


def _build_fact(
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    spec: _ConnecticutFactSpec,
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
            "jurisdiction": "CT",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": list(spec.quality_flags),
        },
    }


def _build_license_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any]:
    full_code = str(source_record["license_number"])
    credential = clean_roster_text(raw_row.get("credential"))
    subcategory = clean_roster_text(raw_row.get("credentialsubcategory")).upper()
    public_status = clean_roster_text(raw_row.get("status")).upper()
    issue_date = parse_iso_or_mdy_date(raw_row.get("issuedate"))
    effective_date = parse_iso_or_mdy_date(raw_row.get("effectivedate"))
    expiration_date = parse_iso_or_mdy_date(raw_row.get("expirationdate"))
    value_by_field: dict[str, Any] = {
        "jurisdiction": "CT",
        "license_number": full_code,
        "credential": credential,
        "status": public_status,
        "currently_licensed": True,
    }
    for field_name, field_value in (
        ("credential_subcategory", subcategory),
        ("issue_date", issue_date),
        ("effective_date", effective_date),
        ("expiration_date", expiration_date),
    ):
        if field_value:
            value_by_field[field_name] = field_value
    cred_label = f"{credential} ({subcategory})" if subcategory else credential
    display = f"CT — {full_code} — {cred_label} — {public_status}"
    raw_fields_by_name = {
        "fullcredentialcode": full_code,
        "credential": credential,
        "credentialsubcategory": subcategory,
        "status": public_status,
        "issuedate": issue_date,
        "effectivedate": effective_date,
        "expirationdate": expiration_date,
    }
    return _build_fact(
        source_record,
        evidence,
        _ConnecticutFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=display,
            value_by_field=value_by_field,
            source_path="roster:license",
            raw_fields_by_name=raw_fields_by_name,
            effective_start=issue_date or effective_date,
            effective_end=expiration_date,
        ),
    )


def _address_quality_flags(address_line: str) -> tuple[str, ...]:
    flags: list[str] = []
    if _PO_BOX_RE.search(address_line):
        flags.append("po_box")
    if address_line and not address_line[0].isdigit() and _DEPT_PREFIX_RE.search(address_line):
        flags.append("department_or_facility_prefix")
    return tuple(flags)


def _build_location_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    address_line = clean_roster_text(raw_row.get("address"))
    city = clean_roster_text(raw_row.get("city"))
    state = clean_roster_text(raw_row.get("state")).upper()
    postal = clean_roster_text(raw_row.get("zip"))
    if not (address_line or city):
        return None
    city_state = ", ".join(part for part in (city, state) if part)
    tail = " ".join(part for part in (city_state, postal) if part)
    display = ", ".join(part for part in (address_line, tail) if part)
    quality_flags = _address_quality_flags(address_line)
    value_by_field: dict[str, Any] = {
        "address": address_line or None,
        "city": city or None,
        "state": state or None,
        "zip": postal or None,
    }
    if quality_flags:
        value_by_field["address_quality_flags"] = list(quality_flags)
    raw_fields_by_name = {
        "address": address_line,
        "city": city,
        "state": state,
        "zip": postal,
    }
    return _build_fact(
        source_record,
        evidence,
        _ConnecticutFactSpec(
            category="locations",
            fact_type="provider_address",
            display=display,
            value_by_field=value_by_field,
            source_path="roster:location",
            raw_fields_by_name=raw_fields_by_name,
            quality_flags=quality_flags,
        ),
    )


def _build_regulatory_action_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    status_reason = clean_roster_text(raw_row.get("statusreason")).upper()
    if not status_reason or status_reason == "CURRENT":
        return None
    value_by_field = {
        "jurisdiction": "CT",
        "license_number": str(source_record["license_number"]),
        "status": clean_roster_text(raw_row.get("status")).upper(),
        "status_reason": status_reason,
    }
    return _build_fact(
        source_record,
        evidence,
        _ConnecticutFactSpec(
            category="regulatory_actions",
            fact_type="disciplinary_action",
            display=status_reason,
            value_by_field=value_by_field,
            source_path="roster:disciplinary_action",
            raw_fields_by_name={"status": value_by_field["status"], "statusreason": status_reason},
            sensitive=True,
            public_default=False,
        ),
    )


def _build_connecticut_source_record(
    roster_record: Mapping[str, Any],
    decision: Mapping[str, Any],
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> dict[str, Any]:
    identity = roster_record["identity"]
    full_code = identity["license_number"]
    record_key = f"{SOURCE_KEY}:{full_code}"
    return {
        "record_id": _hash([roster_evidence["run_id"], record_key]),
        "run_id": roster_evidence["run_id"],
        "artifact_id": roster_evidence["artifact_id"],
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": identity["profession_code"],
        "license_id": full_code,
        "license_number": full_code,
        "raw_payload": {"roster_occurrences": copy.deepcopy(roster_record["originals"])},
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": "public",
            "roster_identity": copy.deepcopy(identity),
            "quality_flags": [],
        },
        "matched_npi": decision["npi"],
        "match_status": decision["status"],
        "match_evidence": {"jurisdiction": "CT", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def bind_connecticut_provider(
    roster_record: Mapping[str, Any],
    *,
    binding_context: ConnecticutBindingContext,
    snapshot_sha256: str,
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Bind one Connecticut physician/resident to NPPES and emit public/withheld facts."""
    identity = roster_record["identity"]
    digits6 = identity["digits6"]
    allowed_groupings = _RESIDENT_GROUPINGS if identity["credential"] == RESIDENT_CREDENTIAL else _PHYSICIAN_GROUPINGS
    normalizer = _ct_candidate_normalizer(
        identity["subcategory"],
        allow_untyped_digits=digits6 in binding_context.unique_digits6,
    )
    decision = decide_socrata_npi_binding(
        identity,
        digits6,
        binding_context.candidates_by_digits6.get(digits6, []),
        state_code="CT",
        normalize_license_fn=normalizer,
        allowed_groupings=allowed_groupings,
        snapshot_sha256=snapshot_sha256,
    )
    source_record_by_field = _build_connecticut_source_record(roster_record, decision, roster_evidence, row_number)
    occurrence_rows = [occurrence["raw_payload"] for occurrence in roster_record["originals"]]
    primary_row = occurrence_rows[0]
    has_suspension = any(
        clean_roster_text(occ_row.get("statusreason")).upper() == SUSPENDED_STATUS_REASON for occ_row in occurrence_rows
    )
    facts: list[dict[str, Any]] = []
    if not has_suspension:
        facts.append(_build_license_fact(primary_row, source_record_by_field, roster_evidence))
        location_fact = _build_location_fact(primary_row, source_record_by_field, roster_evidence)
        if location_fact is not None:
            facts.append(location_fact)
    for occ_row in occurrence_rows:
        action_fact = _build_regulatory_action_fact(occ_row, source_record_by_field, roster_evidence)
        if action_fact is not None:
            facts.append(action_fact)
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

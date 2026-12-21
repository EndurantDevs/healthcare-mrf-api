# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Parse, normalize, and bind Texas Medical Board (TMB) Socrata roster records and facts."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from process.massachusetts_profile_rows import _hash
from process.socrata_license_roster import SocrataRosterConfig, decide_socrata_npi_binding

SOURCE_KEY = "texas-tmb"
SCHEMA_VERSION = "tx-tmb-profile/v1"
AGENCY = "Texas Medical Board"
ROSTER_URL = "https://data.texas.gov/resource/tm3v-pfq9.csv"
COVERAGE_SCOPE = "active_texas_physicians_and_pit_permits"
PHYSICIAN_LICENSE_TYPES = frozenset(
    {
        "Physician License",
        "Administrative Medicine Physician License",
        "Physician Full Temporary License",
        "Conceded Eminence Physician License",
        "Faculty Temporary License",
        "Physician-in-Training Permit",
    }
)
PIT_LICENSE_TYPE = "Physician-in-Training Permit"
_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_PIT_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians", "Student, Health Care"})
_REQUIRED_ROSTER_COLUMNS = frozenset(
    {
        "license_type",
        "first_name",
        "last_name",
        "license_number",
        "currently_licensed",
        "registration_status",
        "degree",
    }
)
_TX_LICENSE_CLEAN_RE = re.compile(r"[\s.-]+")
_TX_LICENSE_VALID_RE = re.compile(r"[A-Z0-9]{3,16}")
_ISO_PREFIX_RE = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2})")
_MDY_DATE_RE = re.compile(r"([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})")
_NONE_STATUS_VALUES = frozenset({"", "none", "n/a", "null"})
_LICENSE_TYPE_SQL = ", ".join(f"'{license_type}'" for license_type in sorted(PHYSICIAN_LICENSE_TYPES))

TEXAS_SOCRATA_CONFIG = SocrataRosterConfig(
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="TX",
    agency=AGENCY,
    error_prefix="texas_profile",
    dataset_url=ROSTER_URL,
    where_clause=f"currently_licensed='Y' AND license_type in ({_LICENSE_TYPE_SQL})",
    order_by="license_number",
    required_columns=_REQUIRED_ROSTER_COLUMNS,
    page_size=50_000,
    max_rows=300_000,
    max_total_bytes=256 * 1024 * 1024,
)


@dataclass(frozen=True)
class _TexasFactSpec:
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


def _clean_text(value: Any) -> str:
    return " ".join(str(value or "").split())


def normalize_tx_license(value: Any) -> str | None:
    """Normalize a Texas TMB license number to canonical uppercase alphanumeric form."""
    if not isinstance(value, str):
        return None
    cleaned = _TX_LICENSE_CLEAN_RE.sub("", value.strip()).upper()
    return cleaned if _TX_LICENSE_VALID_RE.fullmatch(cleaned) else None


def _iso_date(raw_value: Any) -> str | None:
    text_value = _clean_text(raw_value)
    if not text_value:
        return None
    iso_match = _ISO_PREFIX_RE.match(text_value)
    if iso_match:
        return iso_match.group(1)
    mdy_match = _MDY_DATE_RE.fullmatch(text_value)
    if mdy_match:
        month = int(mdy_match.group(1))
        day = int(mdy_match.group(2))
        year = int(mdy_match.group(3))
        try:
            return datetime(year, month, day).strftime("%Y-%m-%d")
        except ValueError:
            return None
    return None


def _split_first_and_middle(raw_first: str) -> tuple[str, str]:
    tokens = _clean_text(raw_first).split()
    if not tokens:
        return "", ""
    return tokens[0], " ".join(tokens[1:])


def _build_identity(raw_row: Mapping[str, Any], license_number: str) -> dict[str, Any]:
    first_name, middle = _split_first_and_middle(str(raw_row.get("first_name") or ""))
    last_name = _clean_text(raw_row.get("last_name"))
    suffix = _clean_text(raw_row.get("suffix"))
    display_parts = [part for part in (first_name, middle, last_name, suffix) if part]
    return {
        "license_number": license_number,
        "license_type": _clean_text(raw_row.get("license_type")),
        "degree": _clean_text(raw_row.get("degree")),
        "first_name": first_name,
        "middle": middle,
        "last_name": last_name,
        "suffix": suffix,
        "display_name": " ".join(display_parts),
    }


def parse_texas_roster(
    raw_rows: list[dict[str, Any]],
    *,
    evidence: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Filter active eligible Texas TMB physician/PIT rows and collapse duplicate licenses."""
    if not raw_rows:
        return []
    observed_columns = set(raw_rows[0].keys())
    if not _REQUIRED_ROSTER_COLUMNS <= observed_columns:
        raise ValueError("texas_profile_roster_columns_invalid")
    merged_by_license: dict[str, dict[str, Any]] = {}
    for row_number, raw_row in enumerate(raw_rows, start=1):
        if _clean_text(raw_row.get("currently_licensed")).upper() != "Y":
            continue
        license_type = _clean_text(raw_row.get("license_type"))
        if license_type not in PHYSICIAN_LICENSE_TYPES:
            continue
        license_number = normalize_tx_license(raw_row.get("license_number"))
        if not license_number:
            continue
        identity_by_field = _build_identity(raw_row, license_number)
        row_sha256 = _hash([license_number, raw_row])
        occurrence_by_field = {
            "row_number": row_number,
            "row_sha256": row_sha256,
            "source_url": evidence["source_url"],
            "raw_payload": dict(raw_row),
        }
        existing = merged_by_license.get(license_number)
        if existing is None:
            merged_by_license[license_number] = {
                "identity": identity_by_field,
                "row_sha256": row_sha256,
                "originals": [occurrence_by_field],
            }
        else:
            existing["originals"].append(occurrence_by_field)
    return [merged_by_license[lic] for lic in sorted(merged_by_license)]


def _build_fact(
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    spec: _TexasFactSpec,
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
            "jurisdiction": "TX",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": [],
        },
    }


def _license_value_by_field(
    raw_row: Mapping[str, Any],
    license_number: str,
    license_type: str,
    issue_date: str | None,
    expiration_date: str | None,
) -> dict[str, Any]:
    degree = _clean_text(raw_row.get("degree"))
    registration_status = _clean_text(raw_row.get("registration_status"))
    license_status = _clean_text(raw_row.get("license_status"))
    reg_status_date = _iso_date(raw_row.get("registration_status_date"))
    lic_status_date = _iso_date(raw_row.get("license_status_date"))
    value_by_field: dict[str, Any] = {
        "jurisdiction": "TX",
        "license_number": license_number,
        "license_type": license_type,
        "currently_licensed": True,
    }
    optional_fields = (
        ("degree", degree),
        ("registration_status", registration_status),
        ("registration_status_date", reg_status_date),
        ("license_status", license_status if license_status.casefold() not in _NONE_STATUS_VALUES else ""),
        ("license_status_date", lic_status_date),
        ("license_issue_date", issue_date),
        ("license_expiration_date", expiration_date),
    )
    for field_name, field_value in optional_fields:
        if field_value:
            value_by_field[field_name] = field_value
    return value_by_field


def _build_license_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any]:
    """Build a public Texas license fact from one active TMB roster row."""
    license_number = str(source_record["license_number"])
    license_type = _clean_text(raw_row.get("license_type"))
    degree = _clean_text(raw_row.get("degree"))
    registration_status = _clean_text(raw_row.get("registration_status"))
    issue_date = _iso_date(raw_row.get("license_issue_date"))
    expiration_date = _iso_date(raw_row.get("license_expiration_date"))
    value_by_field = _license_value_by_field(raw_row, license_number, license_type, issue_date, expiration_date)
    type_label = f"{license_type} ({degree})" if degree and degree not in license_type else license_type
    display = " — ".join(part for part in ("TX", license_number, type_label, registration_status) if part)
    raw_fields_by_name = {
        key: raw_row.get(key)
        for key in (
            "license_number",
            "license_type",
            "degree",
            "currently_licensed",
            "registration_status",
            "registration_status_date",
            "license_status",
            "license_status_date",
            "license_issue_date",
            "license_expiration_date",
        )
        if key in raw_row
    }
    return _build_fact(
        source_record,
        evidence,
        _TexasFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=display,
            value_by_field=value_by_field,
            source_path="roster:license",
            raw_fields_by_name=raw_fields_by_name,
            effective_start=issue_date,
            effective_end=expiration_date,
        ),
    )


def _build_location_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    address_line_1 = _clean_text(raw_row.get("practice_address"))
    city = _clean_text(raw_row.get("practice_city"))
    state = _clean_text(raw_row.get("practice_state")).upper()
    postal_code = _clean_text(raw_row.get("practice_zip"))
    if not address_line_1 and not city:
        return None
    value_by_field: dict[str, Any] = {"location_types": ["practice_primary"]}
    if address_line_1:
        value_by_field["address_line_1"] = address_line_1
    if city:
        value_by_field["city"] = city
    if state:
        value_by_field["state"] = state
    if postal_code:
        value_by_field["zip"] = postal_code
    city_state_zip = " ".join(part for part in (f"{city}," if city and state else city, state, postal_code) if part)
    display = ", ".join(part for part in (address_line_1, city_state_zip) if part)
    raw_fields_by_name = {
        key: raw_row.get(key)
        for key in ("practice_address", "practice_city", "practice_state", "practice_zip")
        if key in raw_row
    }
    return _build_fact(
        source_record,
        evidence,
        _TexasFactSpec(
            category="locations",
            fact_type="provider_address",
            display=display,
            value_by_field=value_by_field,
            source_path="roster:practice_location",
            raw_fields_by_name=raw_fields_by_name,
        ),
    )


def _build_regulatory_action_fact(
    raw_row: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any] | None:
    disciplinary_status = _clean_text(raw_row.get("disciplinary_status"))
    action_description = _clean_text(raw_row.get("current_board_action_description"))
    has_status = disciplinary_status.casefold() not in _NONE_STATUS_VALUES
    if not has_status and not action_description:
        return None
    status_date = _iso_date(raw_row.get("disciplinary_status_date"))
    action_date = _iso_date(raw_row.get("current_board_action_date"))
    value_by_field: dict[str, Any] = {"jurisdiction": "TX"}
    if has_status:
        value_by_field["disciplinary_status"] = disciplinary_status
    if status_date:
        value_by_field["disciplinary_status_date"] = status_date
    if action_date:
        value_by_field["current_board_action_date"] = action_date
    if action_description:
        value_by_field["current_board_action_description"] = action_description
    display = " — ".join(
        part for part in (disciplinary_status if has_status else "", action_date or "", action_description) if part
    )
    raw_fields_by_name = {
        key: raw_row.get(key)
        for key in (
            "disciplinary_status",
            "disciplinary_status_date",
            "current_board_action_date",
            "current_board_action_description",
        )
        if key in raw_row
    }
    return _build_fact(
        source_record,
        evidence,
        _TexasFactSpec(
            category="regulatory_actions",
            fact_type="disciplinary_action",
            display=display,
            value_by_field=value_by_field,
            source_path="roster:disciplinary_action",
            raw_fields_by_name=raw_fields_by_name,
            effective_start=action_date or status_date,
            sensitive=True,
            public_default=False,
        ),
    )


def bind_texas_provider(
    roster_record: Mapping[str, Any],
    *,
    candidates: list[dict[str, Any]],
    snapshot_sha256: str,
    roster_evidence: Mapping[str, Any],
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Bind one Texas TMB licensee to NPPES and emit license, location, and sensitive action facts."""
    identity = roster_record["identity"]
    license_number = identity["license_number"]
    allowed_groupings = _PIT_GROUPINGS if identity.get("license_type") == PIT_LICENSE_TYPE else _PHYSICIAN_GROUPINGS
    decision = decide_socrata_npi_binding(
        identity,
        license_number,
        candidates,
        state_code="TX",
        normalize_license_fn=normalize_tx_license,
        allowed_groupings=allowed_groupings,
        snapshot_sha256=snapshot_sha256,
    )
    record_key = f"{SOURCE_KEY}:{license_number}"
    source_record_by_field: dict[str, Any] = {
        "record_id": _hash([roster_evidence["run_id"], record_key]),
        "run_id": roster_evidence["run_id"],
        "artifact_id": roster_evidence["artifact_id"],
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": identity.get("degree")
        or ("PIT" if identity.get("license_type") == PIT_LICENSE_TYPE else "MD"),
        "license_id": license_number,
        "license_number": license_number,
        "raw_payload": {"roster_occurrences": copy.deepcopy(roster_record["originals"])},
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": "public",
            "roster_identity": copy.deepcopy(identity),
            "quality_flags": [],
        },
        "matched_npi": decision["npi"],
        "match_status": decision["status"],
        "match_evidence": {"jurisdiction": "TX", "registry_binding": decision},
        "row_number": row_number,
    }
    primary_row = roster_record["originals"][0]["raw_payload"]
    facts: list[dict[str, Any]] = [_build_license_fact(primary_row, source_record_by_field, roster_evidence)]
    location_fact = _build_location_fact(primary_row, source_record_by_field, roster_evidence)
    if location_fact is not None:
        facts.append(location_fact)
    action_fact = _build_regulatory_action_fact(primary_row, source_record_by_field, roster_evidence)
    if action_fact is not None:
        facts.append(action_fact)
    deduped_facts = list({fact["fact_id"]: fact for fact in facts}.values())
    return source_record_by_field, deduped_facts

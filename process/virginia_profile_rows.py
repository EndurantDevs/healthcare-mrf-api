# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Normalize, bind, and emit facts for Virginia Board of Medicine physician profiles."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from process.http_profile_acquisition import HttpProfileAcquisitionConfig
from process.massachusetts_profile_rows import _hash
from process.socrata_license_roster import clean_roster_text, decide_socrata_npi_binding
from process.virginia_profile_parser import parse_va_profile_html

SOURCE_KEY = "virginia-bom"
SCHEMA_VERSION = "va-bom-profile/v1"
RESPONSE_SCHEMA = "va-bom-print-report/v1"
AGENCY = "Virginia Board of Medicine"
SOURCE_URL = "https://www.vahealthprovider.com/print_report.asp"
COVERAGE_SCOPE = "nppes_va_md_do_physician_profiles"

_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_VA_LICENSE_RE = re.compile(r"^(?:VA[\s.\-]*)?(0?10[12][0-9]{6})$", re.IGNORECASE)
_DISCIPLINARY_STATUS_TOKENS = (
    "probation",
    "restrict",
    "condition",
    "suspend",
    "revok",
    "reprimand",
    "surrender",
    "summary",
)
_SUPPRESS_PUBLIC_STATUS_TOKENS = ("suspend", "revok", "surrender", "expired", "inactive", "lapsed", "deceased")

VIRGINIA_ACQUISITION_CONFIG = HttpProfileAcquisitionConfig(
    source_key=SOURCE_KEY,
    jurisdiction="VA",
    schema_version=SCHEMA_VERSION,
    response_schema=RESPONSE_SCHEMA,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="virginia_profile",
    allowed_groupings=_PHYSICIAN_GROUPINGS,
    concurrency=12,
    concurrency_env="HLTHPRT_VA_BOM_CONCURRENCY",
    request_interval_seconds=0.05,
    default_encoding="cp1252",
    use_cookie_jar=False,
)


@dataclass(frozen=True)
class _VirginiaFactSpec:
    category: str
    fact_type: str
    display: str
    value_by_field: dict[str, Any]
    source_path: str
    raw_fields_by_name: dict[str, Any]
    assertion_type: str = "self_reported_regulator_profile"
    verification_status: str = "source_reported"
    effective_start: str | None = None
    effective_end: str | None = None
    sensitive: bool = False
    public_default: bool = True


def normalize_va_physician_license(raw_value: Any) -> str | None:
    """Normalize a VA MD (0101*) or DO (0102*) license into its canonical 10-digit string."""
    if not isinstance(raw_value, str):
        return None
    cleaned = clean_roster_text(raw_value).replace("-", "").replace(" ", "").replace(".", "")
    matched = _VA_LICENSE_RE.fullmatch(cleaned)
    if not matched:
        return None
    return matched.group(1).zfill(10)


def build_va_profile_url(license_number: str) -> str:
    """Build the deterministic Virginia BOM printable profile URL for one 10-digit license."""
    return f"{SOURCE_URL}?License_no={license_number}"


def _credential_type(license_number: str) -> tuple[str, str]:
    if license_number.startswith("0102"):
        return "DO", "Osteopathic Medicine (DO)"
    return "MD", "Medicine & Surgery (MD)"


def _has_token(text_value: str, tokens: tuple[str, ...]) -> bool:
    lowered = text_value.casefold()
    return any(token in lowered for token in tokens)


def _build_fact(
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    spec: _VirginiaFactSpec,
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
            "jurisdiction": "VA",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": [],
        },
    }


def _build_va_license_fact(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    public_status: str,
) -> dict[str, Any]:
    license_number = str(source_record["license_number"])
    _, credential_label = _credential_type(license_number)
    value_by_field: dict[str, Any] = {
        "jurisdiction": "VA",
        "license_number": license_number,
        "credential_type": credential_label,
        "status": public_status,
        "currently_licensed": "active" in public_status.casefold() and "inactive" not in public_status.casefold(),
    }
    if header.get("issue_date"):
        value_by_field["issue_date"] = header["issue_date"]
    if header.get("expiration_date"):
        value_by_field["expiration_date"] = header["expiration_date"]
    return _build_fact(
        source_record,
        evidence_by_field,
        _VirginiaFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=f"VA — {license_number} — {credential_label} — {public_status}",
            value_by_field=value_by_field,
            source_path="profile:license",
            raw_fields_by_name={
                "license_number": license_number,
                "status": public_status,
                "issue_date": header.get("issue_date"),
                "expiration_date": header.get("expiration_date"),
            },
            assertion_type="regulator_record",
            verification_status="regulator_published",
            effective_start=header.get("issue_date"),
            effective_end=header.get("expiration_date"),
        ),
    )


def _emit_license_and_status_facts(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], bool]:
    """Emit Virginia license facts while suppressing suspended/expired public assertions."""
    license_number = str(source_record["license_number"])
    raw_status = clean_roster_text(header.get("status"))
    has_disciplinary = _has_token(raw_status, _DISCIPLINARY_STATUS_TOKENS)
    should_suppress_public = _has_token(raw_status, _SUPPRESS_PUBLIC_STATUS_TOKENS)
    facts: list[dict[str, Any]] = []
    if has_disciplinary:
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _VirginiaFactSpec(
                    category="regulatory_actions",
                    fact_type="disciplinary_action",
                    display=f"License status: {raw_status}",
                    value_by_field={"jurisdiction": "VA", "license_number": license_number, "status": raw_status},
                    source_path="profile:header_status",
                    raw_fields_by_name={"status": raw_status},
                    assertion_type="regulator_record",
                    verification_status="regulator_published",
                    sensitive=True,
                    public_default=False,
                ),
            )
        )
    if should_suppress_public or not raw_status:
        return facts, True
    public_status = "ACTIVE" if has_disciplinary else raw_status.upper()
    facts.append(_build_va_license_fact(header, source_record, evidence_by_field, public_status))
    return facts, False


def _emit_education_and_training_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    for edu in parsed["education"]:
        school = edu["school_name"]
        grad_year = edu.get("graduation_year")
        display = f"{school} ({grad_year})" if grad_year else school
        value_by_field = {"institution": school, "jurisdiction": "VA"}
        if grad_year is not None:
            value_by_field["graduation_year"] = grad_year
        if edu.get("as_of"):
            value_by_field["as_of"] = edu["as_of"]
        facts.append(
            _build_fact(
                source_record,
                evidence,
                _VirginiaFactSpec(
                    category="education",
                    fact_type="education_history",
                    display=display,
                    value_by_field=value_by_field,
                    source_path="profile:education",
                    raw_fields_by_name=edu,
                ),
            )
        )
    for training_entry in parsed["training"]:
        parts = [
            training_entry["program_type"].capitalize(),
            training_entry.get("specialty") or "",
            training_entry.get("institution") or "",
            f"({training_entry['completion_year']})" if training_entry.get("completion_year") else "",
        ]
        display = " — ".join(part for part in parts if part)
        value_by_field = {key: val for key, val in training_entry.items() if val is not None}
        value_by_field["jurisdiction"] = "VA"
        facts.append(
            _build_fact(
                source_record,
                evidence,
                _VirginiaFactSpec(
                    category="training",
                    fact_type="postgraduate_training",
                    display=display,
                    value_by_field=value_by_field,
                    source_path="profile:postgraduate_training",
                    raw_fields_by_name=training_entry,
                ),
            )
        )
    return facts


def _emit_certification_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Emit Virginia board certification facts preserving initial and expiration years."""
    facts: list[dict[str, Any]] = []
    for cert in parsed["certifications"]:
        years_label = "/".join(part for part in (cert.get("initial_year"), cert.get("expiration")) if part)
        display = f"{cert['name']} ({years_label})" if years_label else cert["name"]
        value_by_field = {key: val for key, val in cert.items() if val is not None}
        value_by_field["jurisdiction"] = "VA"
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _VirginiaFactSpec(
                    category="certifications",
                    fact_type="board_certification",
                    display=display,
                    value_by_field=value_by_field,
                    source_path="profile:board_certification",
                    raw_fields_by_name=cert,
                ),
            )
        )
    return facts


def _emit_privilege_and_specialty_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Emit Virginia hospital affiliation and self-designated specialty facts."""
    facts: list[dict[str, Any]] = []
    for priv in parsed["privileges"]:
        value_by_field = {"name": priv["facility_name"], "scope": priv["scope"], "jurisdiction": "VA"}
        if priv.get("as_of"):
            value_by_field["as_of"] = priv["as_of"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _VirginiaFactSpec(
                    category="privileges",
                    fact_type="staff_privilege",
                    display=priv["facility_name"],
                    value_by_field=value_by_field,
                    source_path="profile:hospital_affiliation",
                    raw_fields_by_name=priv,
                ),
            )
        )
    for area in parsed["specialties"]:
        value_by_field = {"text": area["text"], "jurisdiction": "VA"}
        if area.get("as_of"):
            value_by_field["as_of"] = area["as_of"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _VirginiaFactSpec(
                    category="specialties",
                    fact_type="specialty",
                    display=area["text"],
                    value_by_field=value_by_field,
                    source_path="profile:self_designated_specialty",
                    raw_fields_by_name=area,
                ),
            )
        )
    return facts


def _emit_experience_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Emit Virginia self-reported clinical experience facts dated to their section update."""
    facts: list[dict[str, Any]] = []
    for exp in parsed["professional_experience"]:
        scope_label = "Inside US/Canada" if exp["scope"] == "inside_us_canada" else "Outside US/Canada"
        as_of_suffix = f" (as of {exp['as_of']})" if exp.get("as_of") else ""
        value_by_field = {"years": exp["years"], "scope": exp["scope"], "jurisdiction": "VA"}
        if exp.get("as_of"):
            value_by_field["as_of"] = exp["as_of"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _VirginiaFactSpec(
                    category="professional_experience",
                    fact_type="years_of_practice",
                    display=f"Years in active clinical practice ({scope_label}): {exp['years']}{as_of_suffix}",
                    value_by_field=value_by_field,
                    source_path=f"profile:clinical_experience:{exp['scope']}",
                    raw_fields_by_name=exp,
                ),
            )
        )
    return facts


def _emit_academic_and_publication_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Emit Virginia academic appointment and publication facts."""
    facts: list[dict[str, Any]] = []
    for appt in parsed["academic_appointments"]:
        parts = [appt["institution"], appt.get("rank") or "", appt.get("years") or ""]
        value_by_field = {key: val for key, val in appt.items() if val is not None}
        value_by_field["jurisdiction"] = "VA"
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _VirginiaFactSpec(
                    category="academic_appointments",
                    fact_type="faculty_appointment",
                    display=" — ".join(part for part in parts if part),
                    value_by_field=value_by_field,
                    source_path="profile:academic_appointment",
                    raw_fields_by_name=appt,
                ),
            )
        )
    for pub in parsed["publications"]:
        value_by_field = {key: val for key, val in pub.items() if val is not None}
        value_by_field["jurisdiction"] = "VA"
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _VirginiaFactSpec(
                    category="publications",
                    fact_type="publication",
                    display=pub["text"],
                    value_by_field=value_by_field,
                    source_path="profile:publication",
                    raw_fields_by_name=pub,
                ),
            )
        )
    return facts


def _emit_sensitive_section_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return [
        _build_fact(
            source_record,
            evidence,
            _VirginiaFactSpec(
                category="regulatory_actions",
                fact_type="disciplinary_action",
                display=f"{entry['section']}: {entry['summary']}",
                value_by_field={
                    "jurisdiction": "VA",
                    "license_number": str(source_record["license_number"]),
                    **entry,
                },
                source_path="profile:regulatory_action",
                raw_fields_by_name=entry,
                assertion_type="regulator_record",
                verification_status="regulator_published",
                sensitive=True,
                public_default=False,
            ),
        )
        for entry in parsed["regulatory_actions"]
    ]


def _decide_va_binding(
    license_number: str,
    root: Mapping[str, Any],
    parsed: Mapping[str, Any],
    snapshot_sha256: str,
) -> tuple[str, dict[str, Any]]:
    if not parsed["found"]:
        return (
            "not_found",
            {
                "method": "exact_va_license_name_components",
                "status": "unmatched",
                "npi": None,
                "snapshot_sha256": snapshot_sha256,
                "exact_candidate_indexes": [],
                "reason": "va_profile_not_found",
            },
        )
    header = parsed["header"]
    if header.get("header_license") != license_number:
        return (
            "held",
            {
                "method": "exact_va_license_name_components",
                "status": "identity_conflict",
                "npi": None,
                "snapshot_sha256": snapshot_sha256,
                "exact_candidate_indexes": [],
                "reason": "header_license_mismatch",
            },
        )
    decision = decide_socrata_npi_binding(
        {"full_name_tokens": header["full_name_tokens"], "suffix": header.get("suffix", "")},
        license_number,
        root["candidates"],
        state_code="VA",
        normalize_license_fn=normalize_va_physician_license,
        allowed_groupings=_PHYSICIAN_GROUPINGS,
        snapshot_sha256=snapshot_sha256,
    )
    return "public", decision


def _build_virginia_source_record(
    license_number: str,
    response_envelope: Mapping[str, Any],
    parsed: Mapping[str, Any],
    *,
    visibility: str,
    decision: Mapping[str, Any],
    run_id: str,
    artifact_id: str,
    row_number: int,
) -> dict[str, Any]:
    profession_code, _ = _credential_type(license_number)
    record_key = f"{SOURCE_KEY}:{license_number}"
    return {
        "record_id": _hash([run_id, record_key]),
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": profession_code,
        "license_id": license_number,
        "license_number": license_number,
        "raw_payload": {
            "source_url": response_envelope["source_url"],
            "downloaded_at": response_envelope["downloaded_at"],
            "status": response_envelope["status"],
            "raw_bytes_sha256": response_envelope["raw_bytes_sha256"],
            "content_sha256": response_envelope["content_sha256"],
        },
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": visibility,
            "header": copy.deepcopy(parsed["header"]),
            "quality_flags": [],
        },
        "matched_npi": decision["npi"],
        "match_status": decision["status"],
        "match_evidence": {"jurisdiction": "VA", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def bind_virginia_provider(
    root: Mapping[str, Any],
    response_envelope: Mapping[str, Any],
    *,
    run_id: str,
    artifact_id: str,
    snapshot_sha256: str,
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Parse one fetched Virginia BOM profile HTML, bind to NPPES, and emit normalized facts."""
    license_number = str(root["license_number"])
    parsed = parse_va_profile_html(str(response_envelope["body_text"]))
    visibility, decision = _decide_va_binding(license_number, root, parsed, snapshot_sha256)
    source_record_by_field = _build_virginia_source_record(
        license_number,
        response_envelope,
        parsed,
        visibility=visibility,
        decision=decision,
        run_id=run_id,
        artifact_id=artifact_id,
        row_number=row_number,
    )
    if visibility != "public":
        return source_record_by_field, []
    evidence_by_field = {
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_url": response_envelope["source_url"],
        "downloaded_at": response_envelope["downloaded_at"],
        "content_sha256": response_envelope["content_sha256"],
    }
    license_facts, should_suppress_public = _emit_license_and_status_facts(
        parsed["header"], source_record_by_field, evidence_by_field
    )
    facts = [
        *license_facts,
        *_emit_sensitive_section_facts(parsed, source_record_by_field, evidence_by_field),
    ]
    if not should_suppress_public:
        facts.extend(_emit_education_and_training_facts(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_certification_facts(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_privilege_and_specialty_facts(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_experience_facts(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_academic_and_publication_facts(parsed, source_record_by_field, evidence_by_field))
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

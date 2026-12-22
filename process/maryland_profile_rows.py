# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Normalize, fetch, bind, and emit facts for Maryland MBP physician profiles."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import aiohttp

from process.http_profile_acquisition import (
    HttpProfileAcquisitionConfig,
    HttpProfileFetcher,
    _parse_retry_after,
    _TransientHttpProfileError,
    build_response_envelope,
    read_bounded_http_body,
)
from process.maryland_profile_parser import parse_md_profile_html
from process.massachusetts_profile_rows import _hash
from process.socrata_license_roster import clean_roster_text, decide_socrata_npi_binding

SOURCE_KEY = "maryland-mbp"
SCHEMA_VERSION = "md-mbp-profile/v1"
RESPONSE_SCHEMA = "md-mbp-profile-aspx/v1"
AGENCY = "Maryland Board of Physicians"
PORTAL_URL = "https://www.mbp.state.md.us/bpqapp/"
COVERAGE_SCOPE = "nppes_md_md_do_physician_profiles"

_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_MD_TYPED_RE = re.compile(r"^(?:MD[\s.\-]*)?([DHXT])[\s.\-]*([0-9]{1,7})$", re.IGNORECASE)
_TRANSIENT_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_DISCIPLINARY_STATUS_TOKENS = ("suspend", "revok", "probation", "restrict", "surrender", "condition", "summary")
_SUPPRESS_PUBLIC_STATUS_TOKENS = ("suspend", "revok", "surrender", "expired", "inactive", "deceased", "lapsed")
_PO_BOX_RE = re.compile(r"\bP\.?\s*O\.?\s*BOX\b", re.IGNORECASE)
_CITY_STATE_ZIP_RE = re.compile(r"^(.+?),\s*([A-Z]{2})\s+([0-9]{5}(?:-[0-9]{4})?)$")

MARYLAND_ACQUISITION_CONFIG = HttpProfileAcquisitionConfig(
    source_key=SOURCE_KEY,
    jurisdiction="MD",
    schema_version=SCHEMA_VERSION,
    response_schema=RESPONSE_SCHEMA,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="maryland_profile",
    allowed_groupings=_PHYSICIAN_GROUPINGS,
    concurrency=8,
    concurrency_env="HLTHPRT_MD_MBP_CONCURRENCY",
    request_interval_seconds=0.08,
    default_encoding="cp1252",
    use_cookie_jar=True,
    isolate_worker_sessions=True,
)


@dataclass(frozen=True)
class _MarylandFactSpec:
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
    quality_flags: tuple[str, ...] = ()
    sensitive: bool = False
    public_default: bool = True


def normalize_md_physician_license(raw_value: Any) -> str | None:
    """Normalize MD physician licenses ([DHXT] + 1..7 digits) into canonical [DHXT]0000000."""
    if not isinstance(raw_value, str):
        return None
    cleaned = clean_roster_text(raw_value).replace("-", "").replace(" ", "").replace(".", "").upper()
    matched = _MD_TYPED_RE.fullmatch(cleaned)
    if not matched:
        return None
    prefix, digits = matched.group(1), matched.group(2)
    number = int(digits)
    return f"{prefix}{number:07d}" if number > 0 else None


_INPUT_TAG_RE = re.compile(r"<input\b[^>]*>", re.IGNORECASE)
_VALUE_ATTR_RE = re.compile(r'\bvalue=["\']([^"\']*)["\']', re.IGNORECASE)
_CONTINUE_BTN_RE = re.compile(r'\bname=["\']btnLICNO2["\']', re.IGNORECASE)


def _extract_hidden_field(html_text: str, field_name: str) -> str:
    name_re = re.compile(rf'\bname=["\']{re.escape(field_name)}["\']', re.IGNORECASE)
    for tag_match in _INPUT_TAG_RE.finditer(html_text):
        tag_html = tag_match.group(0)
        if not name_re.search(tag_html):
            continue
        value_match = _VALUE_ATTR_RE.search(tag_html)
        return value_match.group(1) if value_match else ""
    return ""


async def _md_request(
    session: aiohttp.ClientSession,
    *,
    method: str,
    form_data: Mapping[str, str] | None = None,
    should_retry_404: bool = False,
) -> tuple[int, str, str | None, bytes]:
    request_ctx = session.post(PORTAL_URL, data=form_data) if method == "POST" else session.get(PORTAL_URL)
    async with request_ctx as response:
        if response.status in _TRANSIENT_STATUSES or (should_retry_404 and response.status == 404):
            raise _TransientHttpProfileError(
                f"maryland_profile_http_{response.status}",
                retry_after_seconds=_parse_retry_after(response.headers.get("Retry-After")),
            )
        if response.status != 200:
            raise RuntimeError(f"maryland_profile_http_failure:{response.status}")
        final_url = str(response.url)
        if "noaccess.aspx" in final_url.casefold():
            raise _TransientHttpProfileError("maryland_profile_no_access_redirect")
        return (
            response.status,
            final_url,
            response.headers.get("Content-Type"),
            await read_bounded_http_body(response, MARYLAND_ACQUISITION_CONFIG),
        )


def make_md_profile_fetcher() -> HttpProfileFetcher:
    """Create an isolated-session 2-step ASP.NET WebForms fetcher for Maryland MBP."""

    async def _fetch(session: aiohttp.ClientSession, root: Mapping[str, Any]) -> dict[str, Any]:
        license_number = str(root["license_number"])
        _, _, _, home_bytes = await _md_request(session, method="GET")
        home_html = home_bytes.decode(MARYLAND_ACQUISITION_CONFIG.default_encoding, errors="replace")
        _, _, _, step1_bytes = await _md_request(
            session,
            method="POST",
            form_data={
                "__EVENTTARGET": "",
                "__EVENTARGUMENT": "",
                "__VIEWSTATE": _extract_hidden_field(home_html, "__VIEWSTATE"),
                "__VIEWSTATEGENERATOR": _extract_hidden_field(home_html, "__VIEWSTATEGENERATOR"),
                "__EVENTVALIDATION": _extract_hidden_field(home_html, "__EVENTVALIDATION"),
                "LastName": "",
                "txtLicense": license_number,
                "btnLICENSE": "Submit",
            },
        )
        step1_html = step1_bytes.decode(MARYLAND_ACQUISITION_CONFIG.default_encoding, errors="replace")
        if not _CONTINUE_BTN_RE.search(step1_html):
            return build_response_envelope(
                config=MARYLAND_ACQUISITION_CONFIG,
                license_number=license_number,
                source_url=PORTAL_URL,
                status=200,
                content_type="text/html; charset=cp1252",
                raw_bytes=b"<html><body><!-- md_profile_not_found --></body></html>",
            )
        status, final_url, content_type, profile_bytes = await _md_request(
            session,
            method="POST",
            form_data={
                "__EVENTTARGET": "",
                "__EVENTARGUMENT": "",
                "__VIEWSTATE": _extract_hidden_field(step1_html, "__VIEWSTATE"),
                "__VIEWSTATEGENERATOR": _extract_hidden_field(step1_html, "__VIEWSTATEGENERATOR"),
                "__EVENTVALIDATION": _extract_hidden_field(step1_html, "__EVENTVALIDATION"),
                "btnLICNO2": "Yes, Continue",
            },
            should_retry_404=True,
        )
        return build_response_envelope(
            config=MARYLAND_ACQUISITION_CONFIG,
            license_number=license_number,
            source_url=final_url,
            status=status,
            content_type=content_type,
            raw_bytes=profile_bytes,
        )

    return _fetch


def _build_fact(
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    spec: _MarylandFactSpec,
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
            **copy.deepcopy(dict(evidence_by_field)),
            "source_key": SOURCE_KEY,
            "schema_version": SCHEMA_VERSION,
            "agency": AGENCY,
            "jurisdiction": "MD",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": list(spec.quality_flags),
        },
    }


def _build_md_license_fact(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    public_status: str,
) -> dict[str, Any]:
    license_number = str(source_record["license_number"])
    license_type = header.get("license_type") or "Physician"
    value_by_field: dict[str, Any] = {
        "jurisdiction": "MD",
        "license_number": license_number,
        "credential_type": license_type,
        "status": public_status,
        "currently_licensed": "active" in public_status.casefold() and "inactive" not in public_status.casefold(),
    }
    for field_name in ("issue_date", "expiration_date", "licensure_pathway"):
        if header.get(field_name):
            value_by_field[field_name] = header[field_name]
    return _build_fact(
        source_record,
        evidence_by_field,
        _MarylandFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=f"MD — {license_number} — {license_type} — {public_status}",
            value_by_field=value_by_field,
            source_path="profile:license",
            raw_fields_by_name=value_by_field,
            assertion_type="regulator_record",
            verification_status="regulator_published",
            effective_start=header.get("issue_date"),
            effective_end=header.get("expiration_date"),
        ),
    )


def _emit_md_license_facts(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], bool]:
    """Emit Maryland license facts while suppressing suspended/revoked/expired profiles."""
    license_number = str(source_record["license_number"])
    raw_status = clean_roster_text(header.get("status"))
    lowered = raw_status.casefold()
    has_disciplinary = any(tok in lowered for tok in _DISCIPLINARY_STATUS_TOKENS)
    should_suppress_public = any(tok in lowered for tok in _SUPPRESS_PUBLIC_STATUS_TOKENS)
    facts: list[dict[str, Any]] = []
    if has_disciplinary:
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _MarylandFactSpec(
                    category="regulatory_actions",
                    fact_type="disciplinary_action",
                    display=f"License status: {raw_status}",
                    value_by_field={"jurisdiction": "MD", "license_number": license_number, "status": raw_status},
                    source_path="profile:license_status",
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
    facts.append(_build_md_license_fact(header, source_record, evidence_by_field, public_status))
    return facts, False


def _emit_md_location_and_other_licenses(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    lines = list(parsed["primary_practice_lines"])
    joined = ", ".join(lines)
    if lines and not _PO_BOX_RE.search(joined):
        city_match = _CITY_STATE_ZIP_RE.match(lines[-1])
        value_by_field: dict[str, Any] = {"address_lines": lines, "formatted_address": joined, "jurisdiction": "MD"}
        if city_match:
            value_by_field.update(
                {
                    "city": city_match.group(1).strip(),
                    "state": city_match.group(2),
                    "postal_code": city_match.group(3),
                }
            )
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _MarylandFactSpec(
                    category="locations",
                    fact_type="provider_address",
                    display=joined,
                    value_by_field=value_by_field,
                    source_path="profile:primary_practice_setting",
                    raw_fields_by_name={"primary_practice_lines": lines},
                ),
            )
        )
    for state_name in parsed["other_state_licenses"]:
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _MarylandFactSpec(
                    category="licenses",
                    fact_type="other_state_license",
                    display=f"Other state medical license reported: {state_name}",
                    value_by_field={"state": state_name, "reported_by_jurisdiction": "MD"},
                    source_path="profile:other_state_license",
                    raw_fields_by_name={"state": state_name},
                ),
            )
        )
    return facts


def _emit_md_education_and_training(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    for edu in parsed["education"]:
        grad_year = edu.get("graduation_year")
        display = f"{edu['school_name']} ({grad_year})" if grad_year else edu["school_name"]
        value_by_field = {"institution": edu["school_name"], "jurisdiction": "MD"}
        if grad_year is not None:
            value_by_field["graduation_year"] = grad_year
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _MarylandFactSpec(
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
        parts = [training_entry.get("specialty") or "", training_entry.get("institution") or ""]
        value_by_field = {
            "institution": training_entry["institution"],
            "jurisdiction": "MD",
        }
        if training_entry.get("specialty"):
            value_by_field["specialty"] = training_entry["specialty"]
        flags = ("source_bracket_typo_repaired",) if training_entry.get("bracket_typo_repaired") else ()
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _MarylandFactSpec(
                    category="training",
                    fact_type="postgraduate_training",
                    display=" — ".join(part for part in parts if part),
                    value_by_field=value_by_field,
                    source_path="profile:postgraduate_training",
                    raw_fields_by_name=training_entry,
                    quality_flags=flags,
                ),
            )
        )
    return facts


def _emit_md_certs_specialties_and_privileges(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    for cert in parsed["certifications"]:
        flags = ("source_bracket_typo_repaired",) if cert.get("bracket_typo_repaired") else ()
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _MarylandFactSpec(
                    category="certifications",
                    fact_type="board_certification",
                    display=cert["name"],
                    value_by_field={"name": cert["name"], "jurisdiction": "MD"},
                    source_path="profile:board_certification",
                    raw_fields_by_name=cert,
                    quality_flags=flags,
                ),
            )
        )
    for area in parsed["specialties"]:
        flags = ("source_bracket_typo_repaired",) if area.get("bracket_typo_repaired") else ()
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _MarylandFactSpec(
                    category="specialties",
                    fact_type="specialty",
                    display=area["text"],
                    value_by_field={"text": area["text"], "jurisdiction": "MD"},
                    source_path="profile:self_designated_specialty",
                    raw_fields_by_name=area,
                    quality_flags=flags,
                ),
            )
        )
    for priv in parsed["privileges"]:
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _MarylandFactSpec(
                    category="privileges",
                    fact_type="staff_privilege",
                    display=priv["name"],
                    value_by_field={"name": priv["name"], "jurisdiction": "MD"},
                    source_path="profile:hospital_privilege",
                    raw_fields_by_name=priv,
                    assertion_type="self_reported",
                    verification_status="not_independently_verified",
                ),
            )
        )
    return facts


def _emit_md_sensitive_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return [
        _build_fact(
            source_record,
            evidence_by_field,
            _MarylandFactSpec(
                category="regulatory_actions",
                fact_type="disciplinary_action",
                display=f"{entry['section']}: {entry['summary']}",
                value_by_field={
                    "jurisdiction": "MD",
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


def _decide_md_binding(
    license_number: str,
    root: Mapping[str, Any],
    parsed: Mapping[str, Any],
    snapshot_sha256: str,
) -> tuple[str, dict[str, Any]]:
    if not parsed["found"]:
        return (
            "not_found",
            {
                "method": "exact_md_license_name_components",
                "status": "unmatched",
                "npi": None,
                "snapshot_sha256": snapshot_sha256,
                "exact_candidate_indexes": [],
                "reason": "md_profile_not_found",
            },
        )
    header = parsed["header"]
    if normalize_md_physician_license(header.get("license_number")) != license_number:
        return (
            "held",
            {
                "method": "exact_md_license_name_components",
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
        state_code="MD",
        normalize_license_fn=normalize_md_physician_license,
        allowed_groupings=_PHYSICIAN_GROUPINGS,
        snapshot_sha256=snapshot_sha256,
    )
    return "public", decision


def _build_md_source_record(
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
    record_key = f"{SOURCE_KEY}:{license_number}"
    return {
        "record_id": _hash([run_id, record_key]),
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": "DO" if license_number.startswith("H") else "MD",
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
        "match_evidence": {"jurisdiction": "MD", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def bind_maryland_provider(
    root: Mapping[str, Any],
    response_envelope: Mapping[str, Any],
    *,
    run_id: str,
    artifact_id: str,
    snapshot_sha256: str,
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Parse one fetched Maryland MBP profile HTML, bind to NPPES, and emit normalized facts."""
    license_number = str(root["license_number"])
    parsed = parse_md_profile_html(str(response_envelope["body_text"]))
    visibility, decision = _decide_md_binding(license_number, root, parsed, snapshot_sha256)
    source_record_by_field = _build_md_source_record(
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
    license_facts, should_suppress_public = _emit_md_license_facts(
        parsed["header"], source_record_by_field, evidence_by_field
    )
    facts = [
        *license_facts,
        *_emit_md_sensitive_facts(parsed, source_record_by_field, evidence_by_field),
    ]
    if not should_suppress_public:
        facts.extend(_emit_md_location_and_other_licenses(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_md_education_and_training(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_md_certs_specialties_and_privileges(parsed, source_record_by_field, evidence_by_field))
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

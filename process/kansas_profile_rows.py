# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Normalize, fetch, bind, and emit facts for Kansas KSBHA physician profiles."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urljoin

import aiohttp

from process.http_profile_acquisition import (
    HttpProfileAcquisitionConfig,
    HttpProfileFetcher,
    _TransientHttpProfileError,
    build_response_envelope,
    read_bounded_http_body,
)
from process.kansas_profile_parser import (
    is_ks_not_found_html,
    is_ks_results_page_html,
    parse_ks_profile_html,
    parse_ks_search_results,
)
from process.massachusetts_profile_rows import _hash
from process.socrata_license_roster import (
    clean_roster_text,
    decide_socrata_npi_binding,
    is_html_document_bytes,
)

SOURCE_KEY = "kansas-ksbha"
SCHEMA_VERSION = "kansas-ksbha/v1"
RESPONSE_SCHEMA = "kansas-ksbha-profile-html/v1"
AGENCY = "Kansas State Board of Healing Arts"
PORTAL_URL = "https://www.kansas.gov/ssrv-ksbhada/search.html"
COVERAGE_SCOPE = "nppes_ks_md_do_physician_profiles"

_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_KS_LICENSE_RE = re.compile(r"^(?:KS[\s.\-]*)?(0?[45])[\s.\-]*([0-9]{1,7})$", re.IGNORECASE)
_TRANSIENT_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_DISCIPLINARY_STATUS_TOKENS = (
    "suspend",
    "revok",
    "probation",
    "restrict",
    "surrender",
    "condition",
    "summary",
    "censure",
    "limit",
)
_SUPPRESS_PUBLIC_STATUS_TOKENS = (
    "previous",
    "cancel",
    "suspend",
    "revok",
    "surrender",
    "expired",
    "inactive",
    "deceased",
    "lapsed",
    "retired",
    "denied",
    "terminated",
    "relinquish",
)
_PO_BOX_RE = re.compile(r"\bP\.?\s*O\.?\s*BOX\b", re.IGNORECASE)
_CITY_STATE_ZIP_RE = re.compile(r"^(.+?),\s*([A-Z]{2})\s+([0-9]{5}(?:-[0-9]{4})?)$")

KANSAS_ACQUISITION_CONFIG = HttpProfileAcquisitionConfig(
    source_key=SOURCE_KEY,
    jurisdiction="KS",
    schema_version=SCHEMA_VERSION,
    response_schema=RESPONSE_SCHEMA,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="kansas_profile",
    allowed_groupings=_PHYSICIAN_GROUPINGS,
    max_response_bytes=1024 * 1024,
    concurrency=8,
    concurrency_env="HLTHPRT_KS_KSBHA_CONCURRENCY",
    request_interval_seconds=0.08,
    default_encoding="utf-8",
    use_cookie_jar=True,
    isolate_worker_sessions=True,
)


@dataclass(frozen=True)
class _KansasFactSpec:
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


def normalize_ks_physician_license(raw_value: Any) -> str | None:
    """Normalize Kansas MD (04-) and DO (05-) physician licenses into canonical 04/05-XXXXX+."""
    if not isinstance(raw_value, str):
        return None
    cleaned = clean_roster_text(raw_value).replace(" ", "").replace(".", "").upper()
    matched = _KS_LICENSE_RE.fullmatch(cleaned)
    if not matched:
        return None
    prefix_digits = matched.group(1)
    prefix = f"0{prefix_digits}" if len(prefix_digits) == 1 else prefix_digits
    number = int(matched.group(2))
    if number <= 0:
        return None
    return f"{prefix}-{number:05d}" if number < 100_000 else f"{prefix}-{number}"


def _ks_query_variants(license_number: str) -> list[str]:
    prefix, sep, digits = license_number.partition("-")
    if not sep:
        return [license_number]
    variants = [license_number]
    unpadded = f"{prefix}-{int(digits)}"
    if unpadded != license_number:
        variants.append(unpadded)
    return variants


def _retry_after_seconds(raw_header: str | None) -> float | None:
    if not raw_header or not raw_header.strip():
        return None
    header_text = raw_header.strip()
    try:
        parsed = float(header_text)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(header_text)
        except TypeError, ValueError:
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        parsed = (retry_at - datetime.now(timezone.utc)).total_seconds()
    return max(0.5, min(parsed, 60.0))


def _decode_ks_html_bytes(raw_bytes: bytes) -> tuple[str, str]:
    if b"\x00" in raw_bytes or not is_html_document_bytes(raw_bytes):
        raise ValueError("kansas_profile_unrecognized_document")
    try:
        return raw_bytes.decode("utf-8-sig"), "utf-8-sig"
    except UnicodeDecodeError:
        return raw_bytes.decode("cp1252"), "cp1252"


async def _ks_request(
    session: aiohttp.ClientSession,
    *,
    method: str,
    url: str = PORTAL_URL,
    form_data: Mapping[str, str] | None = None,
) -> tuple[int, str, bytes]:
    request_ctx = session.post(url, data=form_data) if method == "POST" else session.get(url)
    async with request_ctx as response:
        if response.status in _TRANSIENT_STATUSES:
            raise _TransientHttpProfileError(
                f"kansas_profile_http_{response.status}",
                retry_after_seconds=_retry_after_seconds(response.headers.get("Retry-After")),
            )
        if response.status != 200:
            raise RuntimeError(f"kansas_profile_http_failure:{response.status}")
        raw_bytes = await read_bounded_http_body(response, KANSAS_ACQUISITION_CONFIG)
        return response.status, str(response.url), raw_bytes


def _matching_detail_href(search_html: str, license_number: str) -> str | None:
    matched_hrefs: list[str] = []
    for search_row in parse_ks_search_results(search_html):
        if normalize_ks_physician_license(search_row["license_number"]) == license_number:
            matched_hrefs.append(search_row["href"])
    unique_hrefs = list(dict.fromkeys(matched_hrefs))
    return unique_hrefs[0] if len(unique_hrefs) == 1 else None


def make_ks_profile_fetcher() -> HttpProfileFetcher:
    """Create a polite 2-step search-and-detail HTTP fetcher for Kansas KSBHA."""

    async def _fetch(session: aiohttp.ClientSession, root: Mapping[str, Any]) -> dict[str, Any]:
        license_number = str(root["license_number"])
        for query_value in _ks_query_variants(license_number):
            _, search_url, search_bytes = await _ks_request(
                session,
                method="POST",
                form_data={"licenseNumber": query_value},
            )
            search_html, _ = _decode_ks_html_bytes(search_bytes)
            if is_ks_not_found_html(search_html):
                continue
            if not is_ks_results_page_html(search_html):
                raise ValueError("kansas_profile_unrecognized_document")
            detail_href = _matching_detail_href(search_html, license_number)
            if detail_href is None:
                continue
            detail_url = urljoin(search_url, detail_href)
            det_status, det_final_url, det_bytes = await _ks_request(session, method="GET", url=detail_url)
            _, det_encoding = _decode_ks_html_bytes(det_bytes)
            return build_response_envelope(
                config=KANSAS_ACQUISITION_CONFIG,
                license_number=license_number,
                source_url=det_final_url,
                status=det_status,
                content_type=f"text/html; charset={det_encoding}",
                raw_bytes=det_bytes,
            )
        return build_response_envelope(
            config=KANSAS_ACQUISITION_CONFIG,
            license_number=license_number,
            source_url=PORTAL_URL,
            status=200,
            content_type="text/html; charset=utf-8",
            raw_bytes=b"<html><body><!-- ks_profile_not_found --></body></html>",
        )

    return _fetch


def _build_fact(
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    spec: _KansasFactSpec,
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
            "jurisdiction": "KS",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": list(spec.quality_flags),
        },
    }


def _build_ks_license_fact(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    public_status: str,
) -> dict[str, Any]:
    license_number = str(source_record["license_number"])
    credential_type = header.get("profession") or header.get("license_type") or "Physician"
    lowered_status = public_status.casefold()
    is_currently_licensed = (
        "current" in lowered_status or "active" in lowered_status
    ) and "inactive" not in lowered_status
    value_by_field: dict[str, Any] = {
        "jurisdiction": "KS",
        "license_number": license_number,
        "credential_type": credential_type,
        "status": public_status,
        "currently_licensed": is_currently_licensed,
    }
    for field_name in ("license_type", "issue_date", "last_renewal_date", "status_date"):
        if header.get(field_name):
            value_by_field[field_name] = header[field_name]
    expiration_date = header.get("cancellation_date")
    if expiration_date:
        value_by_field["expiration_date"] = expiration_date
    return _build_fact(
        source_record,
        evidence_by_field,
        _KansasFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=f"KS — {license_number} — {credential_type} — {public_status}",
            value_by_field=value_by_field,
            source_path="profile:license",
            raw_fields_by_name=value_by_field,
            assertion_type="regulator_record",
            verification_status="regulator_published",
            effective_start=header.get("issue_date"),
            effective_end=expiration_date,
        ),
    )


def _emit_ks_license_facts(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], bool]:
    license_number = str(source_record["license_number"])
    raw_status = clean_roster_text(header.get("status"))
    raw_type = clean_roster_text(header.get("license_type"))
    lowered_status = raw_status.casefold()
    combined_lowered = f"{raw_status} {raw_type}".casefold()
    has_disciplinary = any(tok in combined_lowered for tok in _DISCIPLINARY_STATUS_TOKENS)
    is_active_status = ("current" in lowered_status or "active" in lowered_status) and "inactive" not in lowered_status
    should_suppress_public = (
        not raw_status or not is_active_status or any(tok in combined_lowered for tok in _SUPPRESS_PUBLIC_STATUS_TOKENS)
    )
    facts: list[dict[str, Any]] = []
    if has_disciplinary:
        disciplinary_by_field: dict[str, Any] = {
            "jurisdiction": "KS",
            "license_number": license_number,
            "status": raw_status,
            "license_type": raw_type,
        }
        if header.get("cancellation_date"):
            disciplinary_by_field["cancellation_date"] = header["cancellation_date"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _KansasFactSpec(
                    category="regulatory_actions",
                    fact_type="disciplinary_action",
                    display=f"License status: {raw_status or raw_type}",
                    value_by_field=disciplinary_by_field,
                    source_path="profile:license_status",
                    raw_fields_by_name=disciplinary_by_field,
                    assertion_type="regulator_record",
                    verification_status="regulator_published",
                    sensitive=True,
                    public_default=False,
                ),
            )
        )
    if should_suppress_public:
        return facts, True
    public_status = "CURRENT" if has_disciplinary else raw_status.upper()
    facts.append(_build_ks_license_fact(header, source_record, evidence_by_field, public_status))
    return facts, False


def _emit_ks_location_and_other_licenses(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    lines = list(parsed["address_lines"])
    joined = ", ".join(lines)
    if lines and not _PO_BOX_RE.search(joined):
        value_by_field: dict[str, Any] = {"address_lines": lines, "formatted_address": joined, "jurisdiction": "KS"}
        city_match = _CITY_STATE_ZIP_RE.match(lines[-1])
        if city_match:
            value_by_field.update(
                {
                    "city": city_match.group(1).strip(),
                    "state": city_match.group(2),
                    "postal_code": city_match.group(3),
                }
            )
        if parsed.get("phone"):
            value_by_field["phone"] = parsed["phone"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _KansasFactSpec(
                    category="locations",
                    fact_type="provider_address",
                    display=joined,
                    value_by_field=value_by_field,
                    source_path="profile:practice_address",
                    raw_fields_by_name={"address_lines": lines, "phone": parsed.get("phone")},
                ),
            )
        )
    for secondary in parsed["other_ksbha_licenses"]:
        summary = secondary["summary"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _KansasFactSpec(
                    category="licenses",
                    fact_type="secondary_state_license",
                    display=f"KS — Other KSBHA license: {summary}",
                    value_by_field={"summary": summary, "jurisdiction": "KS"},
                    source_path="profile:other_ksbha_license",
                    raw_fields_by_name=secondary,
                    assertion_type="regulator_record",
                    verification_status="regulator_published",
                ),
            )
        )
    return facts


def _emit_ks_education_and_specialties(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    for edu in parsed["education"]:
        institution = edu["institution"]
        grad_year = edu.get("graduation_year")
        display = f"{institution} ({grad_year})" if grad_year else institution
        value_by_field: dict[str, Any] = {"institution": institution, "jurisdiction": "KS"}
        if grad_year is not None:
            value_by_field["graduation_year"] = grad_year
        if edu.get("degree_date"):
            value_by_field["degree_date"] = edu["degree_date"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _KansasFactSpec(
                    category="education",
                    fact_type="education_history",
                    display=display,
                    value_by_field=value_by_field,
                    source_path="profile:education",
                    raw_fields_by_name=edu,
                    assertion_type="regulator_record",
                    verification_status="regulator_published",
                ),
            )
        )
    for area in parsed["specialties"]:
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _KansasFactSpec(
                    category="specialties",
                    fact_type="specialty",
                    display=area["text"],
                    value_by_field={"text": area["text"], "jurisdiction": "KS"},
                    source_path="profile:practice_specialty",
                    raw_fields_by_name=area,
                    assertion_type="self_reported",
                    verification_status="not_independently_verified",
                ),
            )
        )
    return facts


def _emit_ks_sensitive_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return [
        _build_fact(
            source_record,
            evidence_by_field,
            _KansasFactSpec(
                category="regulatory_actions",
                fact_type="disciplinary_action",
                display=f"{action['section']}: {action['summary']}",
                value_by_field={
                    "jurisdiction": "KS",
                    "license_number": str(source_record["license_number"]),
                    **action,
                },
                source_path="profile:regulatory_action",
                raw_fields_by_name=action,
                assertion_type="regulator_record",
                verification_status="regulator_published",
                sensitive=True,
                public_default=False,
            ),
        )
        for action in parsed["regulatory_actions"]
    ]


def _decide_ks_binding(
    license_number: str,
    root: Mapping[str, Any],
    parsed: Mapping[str, Any],
    snapshot_sha256: str,
) -> tuple[str, dict[str, Any]]:
    if not parsed["found"]:
        return (
            "not_found",
            {
                "method": "exact_ks_license_name_components",
                "status": "unmatched",
                "npi": None,
                "snapshot_sha256": snapshot_sha256,
                "exact_candidate_indexes": [],
                "reason": "ks_profile_not_found",
            },
        )
    header = parsed["header"]
    if normalize_ks_physician_license(header.get("license_number")) != license_number:
        return (
            "held",
            {
                "method": "exact_ks_license_name_components",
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
        state_code="KS",
        normalize_license_fn=normalize_ks_physician_license,
        allowed_groupings=_PHYSICIAN_GROUPINGS,
        snapshot_sha256=snapshot_sha256,
    )
    return "public", decision


def _build_ks_source_record(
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
        "profession_code": "DO" if license_number.startswith("05-") else "MD",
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
        "match_evidence": {"jurisdiction": "KS", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def bind_kansas_provider(
    root: Mapping[str, Any],
    response_envelope: Mapping[str, Any],
    *,
    run_id: str,
    artifact_id: str,
    snapshot_sha256: str,
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Parse one fetched Kansas KSBHA profile HTML, bind to NPPES, and emit normalized facts."""
    license_number = str(root["license_number"])
    parsed = parse_ks_profile_html(str(response_envelope["body_text"]))
    visibility, decision = _decide_ks_binding(license_number, root, parsed, snapshot_sha256)
    source_record_by_field = _build_ks_source_record(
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
    license_facts, should_suppress_public = _emit_ks_license_facts(
        parsed["header"], source_record_by_field, evidence_by_field
    )
    facts = [
        *license_facts,
        *_emit_ks_sensitive_facts(parsed, source_record_by_field, evidence_by_field),
    ]
    if not should_suppress_public:
        facts.extend(_emit_ks_location_and_other_licenses(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_ks_education_and_specialties(parsed, source_record_by_field, evidence_by_field))
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

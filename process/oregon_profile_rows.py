# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Normalize, fetch, bind, and emit facts for Oregon Medical Board (OMB) physician profiles."""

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

from api.provider_language import expand_language_values, fold_language_region_identity
from api.provider_profile_display import display_value
from process.http_profile_acquisition import (
    HttpProfileAcquisitionConfig,
    HttpProfileFetcher,
    _TransientHttpProfileError,
    build_response_envelope,
    read_bounded_http_body,
)
from process.massachusetts_profile_rows import _hash
from process.oregon_profile_parser import (
    extract_or_form_fields,
    extract_or_search_detail_links,
    is_or_not_found_html,
    parse_or_profile_html,
)
from process.socrata_license_roster import (
    clean_roster_text,
    decide_socrata_npi_binding,
    is_html_document_bytes,
)

SOURCE_KEY = "oregon-omb"
SCHEMA_VERSION = "oregon-omb/v1"
RESPONSE_SCHEMA = "oregon-omb-profile-aspx/v1"
AGENCY = "Oregon Medical Board"
PORTAL_URL = "https://omb.oregon.gov/Clients/ORMB/Public/Verification.aspx"
COVERAGE_SCOPE = "nppes_or_md_do_physician_profiles"

_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_OR_LICENSE_RE = re.compile(r"^(?:OR[\s.\-]*)?(MD|DO)[\s.\-]*0*([1-9][0-9]{0,7})$", re.IGNORECASE)
_TRANSIENT_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_DISCIPLINARY_STATUS_TOKENS = (
    "suspend",
    "revok",
    "probation",
    "restrict",
    "surrender",
    "condition",
    "summary",
    "limit",
    "stipulat",
)
_SUPPRESS_PUBLIC_STATUS_TOKENS = (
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

OREGON_ACQUISITION_CONFIG = HttpProfileAcquisitionConfig(
    source_key=SOURCE_KEY,
    jurisdiction="OR",
    schema_version=SCHEMA_VERSION,
    response_schema=RESPONSE_SCHEMA,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="oregon_profile",
    allowed_groupings=_PHYSICIAN_GROUPINGS,
    max_response_bytes=1024 * 1024,
    concurrency=4,
    concurrency_env="HLTHPRT_OR_OMB_CONCURRENCY",
    request_interval_seconds=0.35,
    max_attempts=5,
    retry_delays=(2.0, 6.0, 15.0, 30.0),
    default_encoding="utf-8",
    use_cookie_jar=True,
    isolate_worker_sessions=True,
)


@dataclass(frozen=True)
class _OregonFactSpec:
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


def normalize_or_physician_license(raw_value: Any) -> str | None:
    """Normalize Oregon MD/DO licenses (stripping NPPES zero-padding) while excluding bare numerics."""
    if not isinstance(raw_value, str):
        return None
    cleaned = clean_roster_text(raw_value).replace("-", "").replace(" ", "").replace(".", "").upper()
    matched = _OR_LICENSE_RE.fullmatch(cleaned)
    if not matched:
        return None
    return f"{matched.group(1)}{matched.group(2)}"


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


def _decode_or_html_bytes(raw_bytes: bytes) -> tuple[str, str]:
    if b"\x00" in raw_bytes or not is_html_document_bytes(raw_bytes):
        raise ValueError("oregon_profile_unrecognized_document")
    try:
        return raw_bytes.decode("utf-8-sig"), "utf-8-sig"
    except UnicodeDecodeError:
        return raw_bytes.decode("cp1252"), "cp1252"


async def _or_request(
    session: aiohttp.ClientSession,
    *,
    method: str,
    url: str = PORTAL_URL,
    form_data: Mapping[str, str] | None = None,
    should_retry_404: bool = False,
) -> tuple[int, str, str | None, bytes]:
    request_ctx = session.post(url, data=form_data) if method == "POST" else session.get(url)
    async with request_ctx as response:
        if response.status in _TRANSIENT_STATUSES or (should_retry_404 and response.status == 404):
            raise _TransientHttpProfileError(
                f"oregon_profile_http_{response.status}",
                retry_after_seconds=_retry_after_seconds(response.headers.get("Retry-After")),
            )
        if response.status != 200:
            raise RuntimeError(f"oregon_profile_http_failure:{response.status}")
        raw_bytes = await read_bounded_http_body(response, OREGON_ACQUISITION_CONFIG)
        return response.status, str(response.url), response.headers.get("Content-Type"), raw_bytes


async def _fetch_or_form_fields(session: aiohttp.ClientSession) -> dict[str, str]:
    _, _, _, home_bytes = await _or_request(session, method="GET")
    home_html, _ = _decode_or_html_bytes(home_bytes)
    try:
        return extract_or_form_fields(home_html)
    except ValueError as exc:
        raise _TransientHttpProfileError("oregon_profile_transient_form_shell") from exc


def make_or_profile_fetcher() -> HttpProfileFetcher:
    """Create an isolated-session ASP.NET WebForms fetcher for Oregon OMB verification pages."""

    async def _fetch(session: aiohttp.ClientSession, root: Mapping[str, Any]) -> dict[str, Any]:
        license_number = str(root["license_number"])
        hidden_by_name = await _fetch_or_form_fields(session)
        post_form_by_name = {
            **hidden_by_name,
            "optionsRadios": "lic",
            "tbLicense": license_number,
            "btnLicense": "Search",
        }
        status, final_url, _, step1_bytes = await _or_request(
            session,
            method="POST",
            form_data=post_form_by_name,
            should_retry_404=True,
        )
        step1_html, step1_encoding = _decode_or_html_bytes(step1_bytes)
        if "verificationdetails.aspx" in final_url.casefold():
            return build_response_envelope(
                config=OREGON_ACQUISITION_CONFIG,
                license_number=license_number,
                source_url=final_url,
                status=status,
                content_type=f"text/html; charset={step1_encoding}",
                raw_bytes=step1_bytes,
            )
        if is_or_not_found_html(step1_html):
            return build_response_envelope(
                config=OREGON_ACQUISITION_CONFIG,
                license_number=license_number,
                source_url=PORTAL_URL,
                status=200,
                content_type="text/html; charset=utf-8",
                raw_bytes=b"<html><body><!-- or_profile_not_found --></body></html>",
            )
        detail_links = extract_or_search_detail_links(step1_html, license_number)
        if len(detail_links) == 1:
            detail_url = urljoin(final_url, detail_links[0])
            det_status, det_url, _, det_bytes = await _or_request(
                session,
                method="GET",
                url=detail_url,
                should_retry_404=True,
            )
            _, det_encoding = _decode_or_html_bytes(det_bytes)
            return build_response_envelope(
                config=OREGON_ACQUISITION_CONFIG,
                license_number=license_number,
                source_url=det_url,
                status=det_status,
                content_type=f"text/html; charset={det_encoding}",
                raw_bytes=det_bytes,
            )
        raise ValueError("oregon_profile_unrecognized_document")

    return _fetch


def _build_fact(
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    spec: _OregonFactSpec,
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
            "jurisdiction": "OR",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": list(spec.quality_flags),
        },
    }


def _build_or_license_fact(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    public_status: str,
) -> dict[str, Any]:
    license_number = str(source_record["license_number"])
    license_type = header.get("license_type") or "Physician"
    value_by_field: dict[str, Any] = {
        "jurisdiction": "OR",
        "license_number": license_number,
        "credential_type": license_type,
        "status": public_status,
        "currently_licensed": "active" in public_status.casefold() and "inactive" not in public_status.casefold(),
    }
    for field_name in ("issue_date", "status_effective_date", "expiration_date", "licensure_basis"):
        if header.get(field_name):
            value_by_field[field_name] = header[field_name]
    return _build_fact(
        source_record,
        evidence_by_field,
        _OregonFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=f"OR — {license_number} — {license_type} — {public_status}",
            value_by_field=value_by_field,
            source_path="profile:license",
            raw_fields_by_name=value_by_field,
            assertion_type="regulator_record",
            verification_status="regulator_published",
            effective_start=header.get("issue_date"),
            effective_end=header.get("expiration_date"),
        ),
    )


def _emit_or_license_facts(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], bool]:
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
                _OregonFactSpec(
                    category="regulatory_actions",
                    fact_type="disciplinary_action",
                    display=f"License status: {raw_status}",
                    value_by_field={"jurisdiction": "OR", "license_number": license_number, "status": raw_status},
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
    facts.append(_build_or_license_fact(header, source_record, evidence_by_field, public_status))
    return facts, False


def _emit_or_demographics_and_languages(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    raw_gender = clean_roster_text(parsed["header"].get("gender"))
    if raw_gender:
        gender_code = raw_gender.casefold()
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _OregonFactSpec(
                    category="demographics",
                    fact_type="administrative_gender",
                    display=raw_gender.title(),
                    value_by_field={"gender": gender_code, "jurisdiction": "OR"},
                    source_path="profile:gender",
                    raw_fields_by_name={"gender": raw_gender},
                    assertion_type="regulator_record",
                    verification_status="regulator_published",
                ),
            )
        )
    seen_identities: set[tuple[str, str]] = set()
    for raw_lang in parsed["languages"]:
        for identity, canonical_by_field in expand_language_values(raw_lang):
            folded = fold_language_region_identity(identity) or identity
            if folded in seen_identities:
                continue
            seen_identities.add(folded)
            display = display_value("language", canonical_by_field)
            facts.append(
                _build_fact(
                    source_record,
                    evidence_by_field,
                    _OregonFactSpec(
                        category="languages",
                        fact_type="language",
                        display=display,
                        value_by_field=canonical_by_field,
                        source_path="profile:languages",
                        raw_fields_by_name={"language": raw_lang},
                        assertion_type="self_reported",
                        verification_status="not_independently_verified",
                    ),
                )
            )
    return facts


def _emit_or_locations_and_specialties(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    for loc in parsed["locations"]:
        lines = [part for part in (loc["street"], loc["city_state_zip"]) if part]
        joined = ", ".join(lines)
        if not lines or _PO_BOX_RE.search(joined):
            continue
        value_by_field: dict[str, Any] = {"address_lines": lines, "formatted_address": joined, "jurisdiction": "OR"}
        city_match = _CITY_STATE_ZIP_RE.match(loc["city_state_zip"])
        if city_match:
            value_by_field.update(
                {
                    "city": city_match.group(1).strip(),
                    "state": city_match.group(2),
                    "postal_code": city_match.group(3),
                }
            )
        if loc["county"]:
            value_by_field["county"] = loc["county"]
        if loc["phone"]:
            value_by_field["phone"] = loc["phone"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _OregonFactSpec(
                    category="locations",
                    fact_type="provider_address",
                    display=joined,
                    value_by_field=value_by_field,
                    source_path="profile:practice_location",
                    raw_fields_by_name=loc,
                ),
            )
        )
    for area in parsed["specialties"]:
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _OregonFactSpec(
                    category="specialties",
                    fact_type="specialty",
                    display=area["text"],
                    value_by_field={"text": area["text"], "jurisdiction": "OR"},
                    source_path="profile:specialty",
                    raw_fields_by_name=area,
                    assertion_type="self_reported",
                    verification_status="not_independently_verified",
                ),
            )
        )
    return facts


def _emit_or_education_and_training(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    for edu in parsed["education"]:
        institution = edu["institution"]
        grad_year = edu.get("graduation_year")
        display = f"{institution} ({grad_year})" if grad_year else institution
        value_by_field: dict[str, Any] = {"institution": institution, "jurisdiction": "OR"}
        for field_name in ("graduation_year", "degree", "degree_date", "location"):
            if edu.get(field_name) is not None:
                value_by_field[field_name] = edu[field_name]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _OregonFactSpec(
                    category="education",
                    fact_type="education_history",
                    display=display,
                    value_by_field=value_by_field,
                    source_path="profile:education",
                    raw_fields_by_name=edu,
                    assertion_type="regulator_record",
                    verification_status="primary_source_verified",
                ),
            )
        )
    for training_entry in parsed["training"]:
        parts = [
            training_entry["program_type"].capitalize(),
            training_entry.get("specialty") or "",
            training_entry["institution"],
            f"({training_entry['completion_year']})" if training_entry.get("completion_year") else "",
        ]
        value_by_field = {key: val for key, val in training_entry.items() if val is not None}
        value_by_field["jurisdiction"] = "OR"
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _OregonFactSpec(
                    category="training",
                    fact_type="postgraduate_training",
                    display=" — ".join(part for part in parts if part),
                    value_by_field=value_by_field,
                    source_path="profile:postgraduate_training",
                    raw_fields_by_name=training_entry,
                    assertion_type="regulator_record",
                    verification_status="primary_source_verified",
                    effective_start=training_entry.get("start_date"),
                    effective_end=training_entry.get("completion_date"),
                ),
            )
        )
    return facts


def _emit_or_sensitive_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return [
        _build_fact(
            source_record,
            evidence_by_field,
            _OregonFactSpec(
                category="regulatory_actions",
                fact_type="disciplinary_action",
                display=f"{action['section']}: {action['summary']}",
                value_by_field={
                    "jurisdiction": "OR",
                    "license_number": str(source_record["license_number"]),
                    **action,
                },
                source_path="profile:board_action",
                raw_fields_by_name=action,
                assertion_type="regulator_record",
                verification_status="regulator_published",
                sensitive=True,
                public_default=False,
            ),
        )
        for action in parsed["regulatory_actions"]
    ]


def _decide_or_binding(
    license_number: str,
    root: Mapping[str, Any],
    parsed: Mapping[str, Any],
    snapshot_sha256: str,
) -> tuple[str, dict[str, Any]]:
    if not parsed["found"]:
        return (
            "not_found",
            {
                "method": "exact_or_license_name_components",
                "status": "unmatched",
                "npi": None,
                "snapshot_sha256": snapshot_sha256,
                "exact_candidate_indexes": [],
                "reason": "or_profile_not_found",
            },
        )
    header = parsed["header"]
    if normalize_or_physician_license(header.get("license_number")) != license_number:
        return (
            "held",
            {
                "method": "exact_or_license_name_components",
                "status": "identity_conflict",
                "npi": None,
                "snapshot_sha256": snapshot_sha256,
                "exact_candidate_indexes": [],
                "reason": "header_license_mismatch",
            },
        )
    roster_identity_by_field: dict[str, Any] = (
        {
            "first_name": header["first_name"],
            "middle": header.get("middle", ""),
            "last_name": header["last_name"],
            "suffix": header.get("suffix", ""),
        }
        if header.get("first_name") and header.get("last_name")
        else {
            "full_name_tokens": header.get("full_name_tokens") or [],
            "suffix": header.get("suffix", ""),
        }
    )
    decision = decide_socrata_npi_binding(
        roster_identity_by_field,
        license_number,
        root["candidates"],
        state_code="OR",
        normalize_license_fn=normalize_or_physician_license,
        allowed_groupings=_PHYSICIAN_GROUPINGS,
        snapshot_sha256=snapshot_sha256,
    )
    return "public", decision


def _build_or_source_record(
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
        "profession_code": "DO" if license_number.startswith("DO") else "MD",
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
        "match_evidence": {"jurisdiction": "OR", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def bind_oregon_provider(
    root: Mapping[str, Any],
    response_envelope: Mapping[str, Any],
    *,
    run_id: str,
    artifact_id: str,
    snapshot_sha256: str,
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Parse one fetched Oregon OMB profile HTML, bind to NPPES, and emit normalized facts."""
    license_number = str(root["license_number"])
    parsed = parse_or_profile_html(str(response_envelope["body_text"]), target_license=license_number)
    visibility, decision = _decide_or_binding(license_number, root, parsed, snapshot_sha256)
    source_record_by_field = _build_or_source_record(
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
    license_facts, should_suppress_public = _emit_or_license_facts(
        parsed["header"], source_record_by_field, evidence_by_field
    )
    facts = [
        *license_facts,
        *_emit_or_sensitive_facts(parsed, source_record_by_field, evidence_by_field),
    ]
    if not should_suppress_public:
        facts.extend(_emit_or_demographics_and_languages(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_or_locations_and_specialties(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_or_education_and_training(parsed, source_record_by_field, evidence_by_field))
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

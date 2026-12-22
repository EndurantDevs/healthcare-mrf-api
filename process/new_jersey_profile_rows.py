# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Normalize, fetch, bind, and emit facts for New Jersey NJHCP physician profiles."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import aiohttp

from api.provider_language import expand_language_values, fold_language_region_identity
from api.provider_profile_display import display_value
from process.http_profile_acquisition import (
    HttpProfileAcquisitionConfig,
    HttpProfileFetcher,
    _parse_retry_after,
    _TransientHttpProfileError,
    build_response_envelope,
    read_bounded_http_body,
)
from process.massachusetts_profile_rows import _hash
from process.new_jersey_profile_parser import parse_nj_profile_html, parse_nj_search_results
from process.provider_directory_profile import is_valid_npi
from process.socrata_license_roster import clean_roster_text, decide_socrata_npi_binding

SOURCE_KEY = "new-jersey-njhcp"
SCHEMA_VERSION = "nj-njhcp-profile/v1"
RESPONSE_SCHEMA = "nj-njhcp-detail/v1"
AGENCY = "New Jersey Division of Consumer Affairs"
PORTAL_URL = "https://www.njdoctorlist.com/NJPublic/"
DISPATCH_URL = "https://www.njdoctorlist.com/NJPublic/dispatch"
COVERAGE_SCOPE = "nppes_nj_md_do_physician_profiles"

_PHYSICIAN_GROUPINGS = frozenset({"Allopathic & Osteopathic Physicians"})
_NJ_FULL_RE = re.compile(r"^(?:NJ[\s.\-]*)?(?:25)?(M[AB])[\s.\-]*([0-9]{8})$", re.IGNORECASE)
_NJ_SHORT_RE = re.compile(r"^(?:NJ[\s.\-]*)?(?:25)?(M[AB])[\s.\-]*([0-9]{5,6})$", re.IGNORECASE)
_TRANSIENT_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_NJ_SEARCH_ROW_ERROR_MARKER = "result set after last row"
_NJ_SEARCH_ROW_ERROR_ACTIONS = ("displayphysicianresultsaction", "retrievephysicainsearchresults")
_SEARCH_LAST_NAME_SUFFIX_RE = re.compile(
    r"(?:,\s*|\s+)(?:Jr\.?|Sr\.?|II|III|IV|V|M\.?D\.?|D\.?O\.?)\s*$",
    re.IGNORECASE,
)
_MAX_SEARCH_QUERIES = 4
_DISCIPLINARY_STATUS_TOKENS = ("suspend", "revok", "probation", "restrict", "surrender", "condition")
_SUPPRESS_PUBLIC_STATUS_TOKENS = ("suspend", "revok", "surrender", "expired", "inactive", "deceased", "terminated")

NEW_JERSEY_ACQUISITION_CONFIG = HttpProfileAcquisitionConfig(
    source_key=SOURCE_KEY,
    jurisdiction="NJ",
    schema_version=SCHEMA_VERSION,
    response_schema=RESPONSE_SCHEMA,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="new_jersey_profile",
    allowed_groupings=_PHYSICIAN_GROUPINGS,
    concurrency=8,
    concurrency_env="HLTHPRT_NJ_NJHCP_CONCURRENCY",
    request_interval_seconds=0.08,
    default_encoding="utf-8",
    use_cookie_jar=True,
    isolate_worker_sessions=True,
)


@dataclass(frozen=True)
class _NewJerseyFactSpec:
    category: str
    fact_type: str
    display: str
    value_by_field: dict[str, Any]
    source_path: str
    raw_fields_by_name: dict[str, Any]
    assertion_type: str = "self_reported_regulator_profile"
    verification_status: str = "source_reported"
    sensitive: bool = False
    public_default: bool = True


def normalize_nj_physician_license(raw_value: Any) -> str | None:
    """Normalize NJ MD (25MA) and DO (25MB) licenses into canonical 12-char 25M[AB]NNNNNN00."""
    if not isinstance(raw_value, str):
        return None
    cleaned = clean_roster_text(raw_value).replace("-", "").replace(" ", "").replace(".", "").upper()
    full_match = _NJ_FULL_RE.fullmatch(cleaned)
    if full_match:
        return f"25{full_match.group(1)}{full_match.group(2)}"
    short_match = _NJ_SHORT_RE.fullmatch(cleaned)
    if short_match:
        number = int(short_match.group(2))
        return f"25{short_match.group(1)}{number:06d}00" if number > 0 else None
    return None


class _NjPortalRowError(Exception):
    """Signal NJHCP's deterministic ProcessWelcome JDBC row-join HTTP 500 error."""


def _is_nj_portal_row_error(raw_bytes: bytes) -> bool:
    lowered_body = raw_bytes.decode("utf-8", errors="replace").casefold()
    return _NJ_SEARCH_ROW_ERROR_MARKER in lowered_body and any(
        marker in lowered_body for marker in _NJ_SEARCH_ROW_ERROR_ACTIONS
    )


def _strip_search_last_name_suffix(last_name: str) -> str:
    cleaned = clean_roster_text(last_name)
    while cleaned:
        matched = _SEARCH_LAST_NAME_SUFFIX_RE.search(cleaned)
        if not matched:
            break
        prefix = clean_roster_text(cleaned[: matched.start()]).rstrip(",").strip()
        if not prefix:
            break
        cleaned = prefix
    return cleaned


def _search_queries_for_root(root: Mapping[str, Any]) -> list[tuple[str, str]]:
    exact_queries: list[tuple[str, str]] = []
    seen_exact_pairs: set[tuple[str, str]] = set()
    for candidate in root.get("candidates") or []:
        first_name = clean_roster_text(candidate.get("first_name"))
        last_name = clean_roster_text(candidate.get("last_name"))
        if not first_name or not last_name:
            continue
        exact_pair = (first_name, last_name)
        if exact_pair not in seen_exact_pairs:
            seen_exact_pairs.add(exact_pair)
            exact_queries.append(exact_pair)
    fallback_queries: list[tuple[str, str]] = []
    seen_fallback_pairs: set[tuple[str, str]] = set()
    for first_name, last_name in exact_queries:
        stripped_last = _strip_search_last_name_suffix(last_name)
        if not stripped_last or stripped_last == last_name:
            continue
        fallback_pair = (first_name, stripped_last)
        if fallback_pair in seen_exact_pairs or fallback_pair in seen_fallback_pairs:
            continue
        seen_fallback_pairs.add(fallback_pair)
        fallback_queries.append(fallback_pair)
    return (exact_queries + fallback_queries)[:_MAX_SEARCH_QUERIES]


async def _post_nj(
    session: aiohttp.ClientSession,
    form_data: Mapping[str, str],
    *,
    can_ignore_row_error: bool = False,
) -> tuple[int, str, str | None, bytes]:
    async with session.post(DISPATCH_URL, data=form_data) as response:
        if response.status == 500 and can_ignore_row_error and form_data.get("action") == "ProcessWelcome":
            try:
                error_bytes = await read_bounded_http_body(response, NEW_JERSEY_ACQUISITION_CONFIG)
            except ValueError:
                error_bytes = b""
            if _is_nj_portal_row_error(error_bytes):
                raise _NjPortalRowError("result_set_after_last_row")
            raise _TransientHttpProfileError(
                "new_jersey_profile_http_500",
                retry_after_seconds=_parse_retry_after(response.headers.get("Retry-After")),
            )
        if response.status in _TRANSIENT_STATUSES:
            raise _TransientHttpProfileError(
                f"new_jersey_profile_http_{response.status}",
                retry_after_seconds=_parse_retry_after(response.headers.get("Retry-After")),
            )
        if response.status != 200:
            raise RuntimeError(f"new_jersey_profile_http_failure:{response.status}")
        return (
            response.status,
            str(response.url),
            response.headers.get("Content-Type"),
            await read_bounded_http_body(response, NEW_JERSEY_ACQUISITION_CONFIG),
        )


async def _find_nj_physician_id(
    session: aiohttp.ClientSession,
    license_number: str,
    queries: list[tuple[str, str]],
) -> tuple[str | None, bool]:
    has_portal_row_error = False
    for first_name, last_name in queries:
        try:
            _, _, _, raw_search = await _post_nj(
                session,
                {
                    "action": "ProcessWelcome",
                    "nextPage": "",
                    "advancedSearch": "N",
                    "PhysicianID": "",
                    "PageNumber": "1",
                    "PageLetter": "",
                    "AlphaList": "",
                    "clearSearch": "N",
                    "fname": first_name,
                    "lname": last_name,
                    "ltype": "lt1",
                },
                can_ignore_row_error=True,
            )
        except _NjPortalRowError:
            has_portal_row_error = True
            continue
        search_matches = parse_nj_search_results(raw_search.decode("utf-8", errors="replace"))
        matched_ids = [entry["physician_id"] for entry in search_matches if entry["license_number"] == license_number]
        if len(matched_ids) == 1:
            return matched_ids[0], False
    return None, has_portal_row_error


def make_nj_profile_fetcher() -> HttpProfileFetcher:
    """Create one isolated-session NJHCP lookup + DisplayPhysicianInfo fetcher."""

    async def _fetch(session: aiohttp.ClientSession, root: Mapping[str, Any]) -> dict[str, Any]:
        license_number = str(root["license_number"])
        async with session.get(PORTAL_URL) as home_resp:
            if home_resp.status in _TRANSIENT_STATUSES:
                raise _TransientHttpProfileError(
                    f"new_jersey_profile_http_{home_resp.status}",
                    retry_after_seconds=_parse_retry_after(home_resp.headers.get("Retry-After")),
                )
            if home_resp.status != 200:
                raise RuntimeError(f"new_jersey_profile_http_failure:{home_resp.status}")
            await read_bounded_http_body(home_resp, NEW_JERSEY_ACQUISITION_CONFIG)
        physician_id, has_portal_row_error = await _find_nj_physician_id(
            session,
            license_number,
            _search_queries_for_root(root),
        )
        if physician_id is None:
            diagnostic_comment = (
                b"<!-- nj_profile_portal_row_error:result_set_after_last_row -->" if has_portal_row_error else b""
            )
            return build_response_envelope(
                config=NEW_JERSEY_ACQUISITION_CONFIG,
                license_number=license_number,
                source_url=DISPATCH_URL,
                status=200,
                content_type="text/html; charset=utf-8",
                raw_bytes=b"<html><body><!-- nj_profile_not_found -->" + diagnostic_comment + b"</body></html>",
            )
        status, final_url, content_type, detail_bytes = await _post_nj(
            session,
            {
                "action": "ProcessSearchResults",
                "nextPage": "DisplayPhysicianInfo",
                "PhysicianID": physician_id,
            },
        )
        return build_response_envelope(
            config=NEW_JERSEY_ACQUISITION_CONFIG,
            license_number=license_number,
            source_url=final_url,
            status=status,
            content_type=content_type,
            raw_bytes=detail_bytes,
        )

    return _fetch


_GENERATIONAL_SUFFIX_RE = re.compile(r"(?:,\s*|\s+)(Jr\.?|Sr\.?|II|III|IV|V)\s*$", re.IGNORECASE)


def _strip_generational_suffix(name_text: str) -> tuple[str, str]:
    matched = _GENERATIONAL_SUFFIX_RE.search(name_text)
    if not matched:
        return name_text, ""
    suffix = matched.group(1).rstrip(".")
    return clean_roster_text(name_text[: matched.start()]), suffix


def _split_nj_name(cleaned_name: str) -> tuple[str, str, str]:
    base_name, suffix = _strip_generational_suffix(cleaned_name)
    if "," in base_name:
        last_part, rest = base_name.split(",", 1)
        last_clean, last_suffix = _strip_generational_suffix(clean_roster_text(last_part))
        rest_clean, rest_suffix = _strip_generational_suffix(clean_roster_text(rest))
        return rest_clean, last_clean, suffix or rest_suffix or last_suffix
    parts = base_name.split()
    return (" ".join(parts[:-1]), parts[-1], suffix) if len(parts) >= 2 else ("", base_name, suffix)


def _nj_binding_hold(snapshot_sha256: str, *, method: str, status: str, reason: str) -> dict[str, Any]:
    return {
        "method": method,
        "status": status,
        "npi": None,
        "snapshot_sha256": snapshot_sha256,
        "exact_candidate_indexes": [],
        "reason": reason,
    }


def _nj_roster_identity(header: Mapping[str, Any]) -> dict[str, str]:
    first_middle, last_name, suffix = _split_nj_name(header.get("cleaned_name") or "")
    first_parts = first_middle.split()
    return {
        "first_name": first_parts[0] if first_parts else "",
        "middle": " ".join(first_parts[1:]),
        "last_name": last_name,
        "suffix": suffix,
    }


def _decide_nj_binding(
    license_number: str,
    root: Mapping[str, Any],
    parsed: Mapping[str, Any],
    snapshot_sha256: str,
) -> tuple[str, dict[str, Any]]:
    """Bind one NJHCP profile via direct NPI (when valid) or NJ license+name fallback."""
    if not parsed["found"]:
        return (
            "not_found",
            _nj_binding_hold(
                snapshot_sha256,
                method="nj_direct_npi_or_license_name",
                status="unmatched",
                reason="nj_profile_not_found",
            ),
        )
    header = parsed["header"]
    if header.get("license_number") != license_number:
        return (
            "held",
            _nj_binding_hold(
                snapshot_sha256,
                method="nj_direct_npi_or_license_name",
                status="identity_conflict",
                reason="header_license_mismatch",
            ),
        )
    roster_identity_by_field = _nj_roster_identity(header)
    candidates = list(root["candidates"])
    source_npi = header.get("npi")
    method_name: str | None = None
    if isinstance(source_npi, int) and is_valid_npi(source_npi):
        candidates = [cand for cand in candidates if cand.get("npi") == source_npi]
        if not candidates:
            return (
                "held",
                _nj_binding_hold(
                    snapshot_sha256,
                    method="nj_direct_npi_verified_name",
                    status="identity_conflict",
                    reason="source_npi_outside_license_cohort",
                ),
            )
        method_name = "nj_direct_npi_verified_name"
    return "public", decide_socrata_npi_binding(
        roster_identity_by_field,
        license_number,
        candidates,
        state_code="NJ",
        normalize_license_fn=normalize_nj_physician_license,
        allowed_groupings=_PHYSICIAN_GROUPINGS,
        snapshot_sha256=snapshot_sha256,
        method_name=method_name,
    )


def _build_fact(
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    spec: _NewJerseyFactSpec,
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
        "effective_start": None,
        "effective_end": None,
        "sensitive": spec.sensitive,
        "public_default": spec.public_default,
        "published_at": None,
        "source_json": {
            **copy.deepcopy(dict(evidence_by_field)),
            "source_key": SOURCE_KEY,
            "schema_version": SCHEMA_VERSION,
            "agency": AGENCY,
            "jurisdiction": "NJ",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": [],
        },
    }


def _build_nj_license_fact(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
    public_status: str,
) -> dict[str, Any]:
    license_number = str(source_record["license_number"])
    credential_label = "Osteopathic Physician (DO)" if license_number.startswith("25MB") else "Medical Doctor (MD)"
    value_by_field: dict[str, Any] = {
        "jurisdiction": "NJ",
        "license_number": license_number,
        "credential_type": credential_label,
        "status": public_status,
        "currently_licensed": "active" in public_status.casefold() and "inactive" not in public_status.casefold(),
    }
    if header.get("initial_license_year"):
        value_by_field["initial_license_year"] = header["initial_license_year"]
    if header.get("first_nj_licensure_year"):
        value_by_field["first_nj_licensure_year"] = header["first_nj_licensure_year"]
    return _build_fact(
        source_record,
        evidence_by_field,
        _NewJerseyFactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=f"NJ — {license_number} — {credential_label} — {public_status}",
            value_by_field=value_by_field,
            source_path="profile:license",
            raw_fields_by_name=value_by_field,
            assertion_type="regulator_record",
            verification_status="regulator_published",
        ),
    )


def _emit_nj_license_facts(
    header: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], bool]:
    """Emit New Jersey license facts while suppressing suspended/revoked public profiles."""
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
                _NewJerseyFactSpec(
                    category="regulatory_actions",
                    fact_type="disciplinary_action",
                    display=f"License status: {raw_status}",
                    value_by_field={"jurisdiction": "NJ", "license_number": license_number, "status": raw_status},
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
    facts.append(_build_nj_license_fact(header, source_record, evidence_by_field, public_status))
    return facts, False


def _emit_nj_education_and_training(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    for edu in parsed["education"]:
        grad_year = edu.get("graduation_year")
        display = f"{edu['school_name']} ({grad_year})" if grad_year else edu["school_name"]
        value_by_field = {"institution": edu["school_name"], "jurisdiction": "NJ"}
        if grad_year is not None:
            value_by_field["graduation_year"] = grad_year
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _NewJerseyFactSpec(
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
            training_entry.get("specialty") or "",
            training_entry.get("institution") or "",
            f"({training_entry['completion_date']})" if training_entry.get("completion_date") else "",
        ]
        value_by_field = {key: val for key, val in training_entry.items() if val is not None}
        value_by_field["jurisdiction"] = "NJ"
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _NewJerseyFactSpec(
                    category="training",
                    fact_type="postgraduate_training",
                    display=" — ".join(part for part in parts if part),
                    value_by_field=value_by_field,
                    source_path="profile:gme",
                    raw_fields_by_name=training_entry,
                ),
            )
        )
    return facts


def _emit_nj_certs_and_specialties(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts: list[dict[str, Any]] = []
    for cert in parsed["certifications"]:
        is_self = cert["certification_source"] == "self_reported_board_certification"
        value_by_field = {key: val for key, val in cert.items() if val is not None}
        value_by_field["jurisdiction"] = "NJ"
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _NewJerseyFactSpec(
                    category="certifications",
                    fact_type="board_certification",
                    display=cert["name"],
                    value_by_field=value_by_field,
                    source_path=f"profile:{cert['certification_source']}",
                    raw_fields_by_name=cert,
                    assertion_type="self_reported" if is_self else "regulator_published_board_data",
                ),
            )
        )
    for area in parsed["specialties"]:
        value_by_field = {"text": area["text"], "jurisdiction": "NJ"}
        if area.get("as_of"):
            value_by_field["as_of"] = area["as_of"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _NewJerseyFactSpec(
                    category="specialties",
                    fact_type="specialty",
                    display=area["text"],
                    value_by_field=value_by_field,
                    source_path="profile:field_of_medicine",
                    raw_fields_by_name=area,
                ),
            )
        )
    return facts


def _emit_nj_language_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Emit canonicalized New Jersey practitioner-spoken language facts."""
    facts: list[dict[str, Any]] = []
    seen_identities: set[tuple[str, str]] = set()
    for raw_lang in parsed["languages"]:
        for identity, canonical_value in expand_language_values(raw_lang):
            folded = fold_language_region_identity(identity) or identity
            if folded in seen_identities:
                continue
            seen_identities.add(folded)
            display = display_value("language", canonical_value)
            facts.append(
                _build_fact(
                    source_record,
                    evidence_by_field,
                    _NewJerseyFactSpec(
                        category="languages",
                        fact_type="language",
                        display=display,
                        value_by_field=canonical_value,
                        source_path="profile:practitioner_language",
                        raw_fields_by_name={"language": raw_lang},
                    ),
                )
            )
    return facts


def _emit_nj_privileges_and_academic(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Emit New Jersey hospital privilege and medical-school faculty appointment facts."""
    facts: list[dict[str, Any]] = []
    for priv in parsed["privileges"]:
        value_by_field = {"name": priv["name"], "jurisdiction": "NJ"}
        if priv.get("as_of"):
            value_by_field["as_of"] = priv["as_of"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _NewJerseyFactSpec(
                    category="privileges",
                    fact_type="staff_privilege",
                    display=priv["name"],
                    value_by_field=value_by_field,
                    source_path="profile:hospital_privilege",
                    raw_fields_by_name=priv,
                ),
            )
        )
    for appt in parsed["academic_appointments"]:
        value_by_field = {"institution": appt["institution"], "jurisdiction": "NJ"}
        if appt.get("as_of"):
            value_by_field["as_of"] = appt["as_of"]
        facts.append(
            _build_fact(
                source_record,
                evidence_by_field,
                _NewJerseyFactSpec(
                    category="academic_appointments",
                    fact_type="faculty_appointment",
                    display=appt["institution"],
                    value_by_field=value_by_field,
                    source_path="profile:faculty_appointment",
                    raw_fields_by_name=appt,
                ),
            )
        )
    return facts


def _emit_nj_sensitive_facts(
    parsed: Mapping[str, Any],
    source_record: Mapping[str, Any],
    evidence_by_field: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return [
        _build_fact(
            source_record,
            evidence_by_field,
            _NewJerseyFactSpec(
                category="regulatory_actions",
                fact_type="disciplinary_action",
                display=f"{entry['section']}: {entry['summary']}",
                value_by_field={
                    "jurisdiction": "NJ",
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


def _build_nj_source_record(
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
        "profession_code": "DO" if license_number.startswith("25MB") else "MD",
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
        "match_evidence": {"jurisdiction": "NJ", "registry_binding": dict(decision)},
        "row_number": row_number,
    }


def bind_new_jersey_provider(
    root: Mapping[str, Any],
    response_envelope: Mapping[str, Any],
    *,
    run_id: str,
    artifact_id: str,
    snapshot_sha256: str,
    row_number: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Parse one fetched NJHCP HTML profile, verify NPI/license binding, and emit facts."""
    license_number = str(root["license_number"])
    parsed = parse_nj_profile_html(str(response_envelope["body_text"]))
    visibility, decision = _decide_nj_binding(license_number, root, parsed, snapshot_sha256)
    source_record_by_field = _build_nj_source_record(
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
    license_facts, should_suppress_public = _emit_nj_license_facts(
        parsed["header"], source_record_by_field, evidence_by_field
    )
    facts = [
        *license_facts,
        *_emit_nj_sensitive_facts(parsed, source_record_by_field, evidence_by_field),
    ]
    if not should_suppress_public:
        facts.extend(_emit_nj_education_and_training(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_nj_certs_and_specialties(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_nj_language_facts(parsed, source_record_by_field, evidence_by_field))
        facts.extend(_emit_nj_privileges_and_academic(parsed, source_record_by_field, evidence_by_field))
    return source_record_by_field, list({fact["fact_id"]: fact for fact in facts}.values())

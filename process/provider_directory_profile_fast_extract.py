# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Pure FHIR resource extraction and compact NPI profile assembly for fast profile rebuilds."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

try:
    import meteorjson as orjson
except ImportError:
    orjson = None

from api.provider_language import (
    BCP47_SYSTEM,
    display_for_language_code,
    expand_language_values,
    fold_language_region_identity,
)
from api.provider_profile_display import is_meaningful_contact_value
from process.provider_directory_profile import (
    PROFILE_FACT_EVIDENCE_LIMIT,
    PROFILE_FACT_LIMIT,
    PROFILE_SCHEMA_VERSION,
)
from process.provider_directory_projection_fhir_values import is_valid_npi

_ISO_DATE_PREFIX_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}")
_NUCC_TAXONOMY_CODE_RE = re.compile(r"^[0-9A-Z]{10}$")
_CONTACT_STRIP_RE = re.compile(r"[^0-9A-Za-z@.+]")
_HISTORY_SUFFIX_RE = re.compile(r"/_history/[^/]+$", re.IGNORECASE)
_QUERY_SUFFIX_RE = re.compile(r"\?.*$")
_TRAILING_FRAG_RE = re.compile(r"(?<!/)#.*$")

_CREDENTIAL_CODES = frozenset(
    {
        "MD",
        "DO",
        "DDS",
        "DMD",
        "DPM",
        "OD",
        "DC",
        "NP",
        "APRN",
        "APRN-CNP",
        "PA",
        "PA-C",
        "RN",
        "LPN",
        "CRNA",
        "CNM",
        "CNS",
        "FNP",
        "FNP-C",
        "MSN",
        "PHD",
        "PSYD",
        "LCSW",
        "LICSW",
        "LMFT",
        "LPC",
        "PT",
        "DPT",
        "OT",
        "OTR",
        "RD",
        "RDN",
        "RPH",
        "PHARMD",
    }
)
_QUALIFICATION_DETAIL_KEYS = frozenset({"issuer_ref", "issuer_display", "identifiers", "period_start", "period_end"})


@dataclass(frozen=True)
class SourceDescriptor:
    """Resolved public source metadata for one directory source alias."""

    source_id: str
    endpoint_id: str
    dataset_id: str
    api_base: str | None
    org_name: str | None
    plan_name: str | None

    def to_public_dict(self) -> dict[str, Any]:
        """Serialize source metadata fields expected by public profile consumers."""
        source_by_field: dict[str, Any] = {
            "source_id": self.source_id,
            "endpoint_id": self.endpoint_id,
            "dataset_id": self.dataset_id,
        }
        if self.api_base:
            source_by_field["api_base"] = self.api_base
        if self.org_name:
            source_by_field["org_name"] = self.org_name
        if self.plan_name:
            source_by_field["plan_name"] = self.plan_name
        return source_by_field


@dataclass(frozen=True)
class EditionMetadata:
    """One current published named directory edition scanned once per dataset."""

    edition_idx: int
    endpoint_id: str
    dataset_id: str
    schema_name: str
    source_ids: tuple[str, ...]
    sources: tuple[SourceDescriptor, ...]
    published_at: datetime | None
    is_compact_v2: bool


def fact_key_hex(text_value: str) -> str:
    """Return a deterministic SHA-256 prefix used for fact deduplication keys."""
    return hashlib.sha256(text_value.encode("utf-8")).hexdigest()[:32]


def fast_json_loads(raw_text: str | bytes) -> Any:
    """Decode JSON text with meteorjson when available, falling back to stdlib json."""
    if orjson is None:
        return json.loads(raw_text)
    try:
        return orjson.loads(raw_text)
    except ValueError, TypeError:
        return json.loads(raw_text)


def fast_json_dumps(json_value: Any) -> str:
    """Serialize a JSON value without key sorting using meteorjson when available."""
    if orjson is None:
        return json.dumps(json_value, default=str, separators=(",", ":"))
    try:
        return orjson.dumps(json_value, default=str).decode("utf-8")
    except TypeError, ValueError:
        return json.dumps(json_value, default=str, separators=(",", ":"))


def compact_json(json_value: Any) -> str:
    """Serialize a JSON value deterministically without whitespace."""
    if orjson is None:
        return json.dumps(json_value, sort_keys=True, default=str, separators=(",", ":"))
    try:
        return orjson.dumps(json_value, default=str, option=orjson.OPT_SORT_KEYS).decode("utf-8")
    except TypeError, ValueError:
        return json.dumps(json_value, sort_keys=True, default=str, separators=(",", ":"))


def clean_str(raw_value: Any) -> str | None:
    """Return a stripped non-empty string or None."""
    if not isinstance(raw_value, str):
        return None
    cleaned = raw_value.strip()
    return cleaned or None


def parse_valid_npi(raw_npi: Any) -> int | None:
    """Parse and Luhn-validate a 10-digit assignable NPI."""
    if raw_npi is None or isinstance(raw_npi, bool):
        return None
    if isinstance(raw_npi, int):
        return raw_npi if is_valid_npi(raw_npi) else None
    digits = str(raw_npi).strip()
    if len(digits) != 10 or not digits.isascii() or not digits.isdigit():
        return None
    npi = int(digits)
    return npi if is_valid_npi(npi) else None


def normalize_fhir_ref(raw_ref: Any, resource_type: str) -> str | None:
    """Extract a resource ID from bare, relative, absolute, or versioned FHIR references."""
    reference = clean_str(raw_ref)
    if not reference:
        return None
    reference = _QUERY_SUFFIX_RE.sub("", reference)
    reference = _TRAILING_FRAG_RE.sub("", reference).rstrip("/")
    reference = _HISTORY_SUFFIX_RE.sub("", reference).rstrip("/")
    if not reference:
        return None
    marker = f"/{resource_type.lower()}/"
    lowered = reference.lower()
    prefix = f"{resource_type.lower()}/"
    marker_idx = lowered.rfind(marker)
    if marker_idx != -1:
        extracted = reference[marker_idx + len(marker) :].strip()
    elif lowered.startswith(prefix):
        extracted = reference[len(prefix) :].strip()
    elif "/" not in reference:
        extracted = reference
    else:
        return None
    if not extracted or len(extracted) > 256:
        return None
    return extracted


def is_current_period(
    active: Any,
    period_start: Any,
    period_end: Any,
    profile_as_of: str,
) -> bool:
    """Apply the conservative profile currentness predicate."""
    if active is False:
        return False
    start = clean_str(period_start)
    if start and _ISO_DATE_PREFIX_RE.match(start) and start[:10] > profile_as_of:
        return False
    end = clean_str(period_end)
    if end and _ISO_DATE_PREFIX_RE.match(end) and end[:10] < profile_as_of:
        return False
    return True


def parse_fhir_observed_at(payload_by_field: Mapping[str, Any], fallback: datetime | None) -> datetime | None:
    """Parse fhir_meta.lastUpdated into naive UTC timestamp, falling back to dataset publication time."""
    meta_by_field = payload_by_field.get("fhir_meta")
    if isinstance(meta_by_field, Mapping):
        raw_timestamp = clean_str(meta_by_field.get("lastUpdated"))
        if raw_timestamp:
            try:
                parsed = datetime.fromisoformat(raw_timestamp.replace("Z", "+00:00"))
                return parsed.astimezone(timezone.utc).replace(tzinfo=None) if parsed.tzinfo is not None else parsed
            except ValueError:
                return _naive_utc(fallback)
    return _naive_utc(fallback)


def _naive_utc(timestamp: datetime | None) -> datetime | None:
    if timestamp is not None and timestamp.tzinfo is not None:
        return timestamp.astimezone(timezone.utc).replace(tzinfo=None)
    return timestamp


def _non_empty_coding(coding_by_field: Any) -> dict[str, Any] | None:
    if not isinstance(coding_by_field, Mapping):
        return None
    code = clean_str(coding_by_field.get("code"))
    display = clean_str(coding_by_field.get("display"))
    text_label = clean_str(coding_by_field.get("text"))
    if not (code or display or text_label):
        return None
    cleaned_by_field = {
        field_name: field_value for field_name, field_value in coding_by_field.items() if field_value is not None
    }
    return cleaned_by_field or None


def _clean_codings(raw_codings: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_codings, list):
        return []
    cleaned_codings: list[dict[str, Any]] = []
    for raw_coding in raw_codings:
        cleaned_by_field = _non_empty_coding(raw_coding)
        if cleaned_by_field is not None:
            cleaned_codings.append(cleaned_by_field)
    return cleaned_codings


def _canonical_language_facts(raw_language: Any) -> list[tuple[str, dict[str, Any]]]:
    """Normalize and expand a raw FHIR communication entry, folding region subtags for dedup."""
    canonical_facts: list[tuple[str, dict[str, Any]]] = []
    for identity, canonical_by_field in expand_language_values(raw_language):
        folded_identity = fold_language_region_identity(identity) or identity
        if folded_identity[0] == "code" and folded_identity != identity:
            code = folded_identity[1]
            display = display_for_language_code(code) or code
            folded_by_field: dict[str, Any] = {"codes": [{"system": BCP47_SYSTEM, "code": code, "display": display}]}
            if canonical_by_field.get("preferred") is True:
                folded_by_field["preferred"] = True
            if canonical_by_field.get("normalization_warning"):
                folded_by_field["normalization_warning"] = canonical_by_field["normalization_warning"]
            canonical_by_field = folded_by_field
        fact_key = fact_key_hex(f"{folded_identity[0]}:{folded_identity[1]}")
        canonical_facts.append((fact_key, canonical_by_field))
    return canonical_facts


def _classify_qualification_coding(coding_by_field: Mapping[str, Any]) -> str:
    system = str(coding_by_field.get("system") or "").lower()
    code = str(coding_by_field.get("code") or "").upper()
    if "nucc" in system or "taxonomy" in system or _NUCC_TAXONOMY_CODE_RE.fullmatch(code):
        return "taxonomy_qualification"
    if "v2-0360" in system or code in _CREDENTIAL_CODES:
        return "credential"
    return "qualification"


def _extract_practitioner_names(payload_by_field: Mapping[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    full_name = clean_str(payload_by_field.get("full_name"))
    family_name = clean_str(payload_by_field.get("family_name"))
    given_names = payload_by_field.get("given_names") if isinstance(payload_by_field.get("given_names"), list) else None
    raw_names = payload_by_field.get("names")
    name_entries = raw_names if isinstance(raw_names, list) and raw_names else [{}]
    extracted_facts: list[tuple[str, str, dict[str, Any]]] = []
    for name_entry in name_entries:
        if not isinstance(name_entry, Mapping):
            continue
        display_text = clean_str(name_entry.get("text")) or full_name
        if not display_text:
            continue
        name_by_field = {
            field_name: field_value for field_name, field_value in name_entry.items() if field_value is not None
        }
        name_by_field["text"] = display_text
        family = clean_str(name_entry.get("family")) or family_name
        if family:
            name_by_field["family"] = family
        given = name_entry.get("given") if name_entry.get("given") is not None else given_names
        if given is not None:
            name_by_field["given"] = given
        extracted_facts.append(("name", fact_key_hex(display_text.lower()), name_by_field))
    return extracted_facts


def _extract_practitioner_qualifications(
    payload_by_field: Mapping[str, Any],
    profile_as_of: str,
) -> list[tuple[str, str, dict[str, Any]]]:
    raw_qualifications = payload_by_field.get("qualifications")
    if isinstance(raw_qualifications, list) and raw_qualifications:
        qualifications = [qual for qual in raw_qualifications if isinstance(qual, Mapping)]
    else:
        legacy_codes = _clean_codings(payload_by_field.get("qualification_codes"))
        qualifications = [{"code_codes": [coding]} for coding in legacy_codes]
    extracted_facts: list[tuple[str, str, dict[str, Any]]] = []
    for qualification in qualifications:
        if not is_current_period(
            True, qualification.get("period_start"), qualification.get("period_end"), profile_as_of
        ):
            continue
        cleaned_codes = _clean_codings(qualification.get("code_codes"))
        code_text = clean_str(qualification.get("code_text"))
        codings = cleaned_codes or ([{"text": code_text}] if code_text else [])
        for coding_by_field in codings:
            qual_type = _classify_qualification_coding(coding_by_field)
            qual_key = fact_key_hex(
                "|".join(
                    str(coding_by_field.get(field_name) or "") for field_name in ("system", "code", "display", "text")
                ).lower()
            )
            extracted_facts.append((qual_type, qual_key, {"coding": coding_by_field, "classification": qual_type}))
        if _QUALIFICATION_DETAIL_KEYS.intersection(qualification.keys()):
            detail_by_field = {
                field_name: field_value for field_name, field_value in qualification.items() if field_value is not None
            }
            if cleaned_codes:
                detail_by_field["code_codes"] = cleaned_codes
            else:
                detail_by_field.pop("code_codes", None)
            if detail_by_field:
                extracted_facts.append(
                    ("qualification_detail", fact_key_hex(compact_json(detail_by_field)), detail_by_field)
                )
    return extracted_facts


def _merge_duplicate_language_fact(
    existing_by_field: dict[str, Any],
    incoming_by_field: Mapping[str, Any],
) -> None:
    if incoming_by_field.get("preferred") is True:
        existing_by_field["preferred"] = True
    incoming_warning = incoming_by_field.get("normalization_warning")
    if incoming_warning and (
        incoming_warning == "multiple_source_language_codes" or not existing_by_field.get("normalization_warning")
    ):
        existing_by_field["normalization_warning"] = incoming_warning


def _extract_practitioner_languages(payload_by_field: Mapping[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    raw_comms = payload_by_field.get("communications")
    if isinstance(raw_comms, list) and raw_comms:
        candidates = raw_comms
    else:
        candidates = [
            {"codes": [coding_by_field]}
            for coding_by_field in _clean_codings(payload_by_field.get("communication_codes"))
        ]
    facts_by_key: dict[str, dict[str, Any]] = {}
    for candidate in candidates:
        for fact_key, language_by_field in _canonical_language_facts(candidate):
            existing_by_field = facts_by_key.get(fact_key)
            if existing_by_field is None:
                facts_by_key[fact_key] = language_by_field
            else:
                _merge_duplicate_language_fact(existing_by_field, language_by_field)
    return [("language", fact_key, language_by_field) for fact_key, language_by_field in facts_by_key.items()]


def _extract_practitioner_demographics(payload_by_field: Mapping[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    extracted_facts: list[tuple[str, str, dict[str, Any]]] = []
    gender = clean_str(payload_by_field.get("administrative_gender"))
    if gender:
        extracted_facts.append(
            (
                "administrative_gender",
                fact_key_hex(gender.lower()),
                {"code": gender, "label": "FHIR administrative gender"},
            )
        )
    age_years = payload_by_field.get("age_years")
    age_as_of = clean_str(payload_by_field.get("age_as_of"))
    if isinstance(age_years, int) and not isinstance(age_years, bool) and 18 <= age_years <= 100 and age_as_of:
        extracted_facts.append(
            (
                "age",
                fact_key_hex(str(age_years)),
                {"years": age_years, "as_of": age_as_of, "derivation": "FHIR Practitioner.birthDate"},
            )
        )
    yop = payload_by_field.get("years_of_practice")
    yop_as_of = clean_str(payload_by_field.get("years_of_practice_as_of"))
    yop_basis = clean_str(payload_by_field.get("years_of_practice_basis"))
    if isinstance(yop, int) and not isinstance(yop, bool) and yop_as_of and yop_basis:
        yop_start = clean_str(payload_by_field.get("years_of_practice_start_date"))
        yop_by_field: dict[str, Any] = {"years": yop, "as_of": yop_as_of, "estimated": True, "basis": yop_basis}
        if yop_start:
            yop_by_field["basis_start_date"] = yop_start
        extracted_facts.append(
            ("years_of_practice", fact_key_hex(f"{yop}|{yop_basis}|{yop_start or ''}"), yop_by_field)
        )
    return extracted_facts


def _extract_practitioner_contacts(payload_by_field: Mapping[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    raw_telecom = payload_by_field.get("telecom")
    if not isinstance(raw_telecom, list):
        return []
    extracted_facts: list[tuple[str, str, dict[str, Any]]] = []
    for contact_entry in raw_telecom:
        if not isinstance(contact_entry, Mapping):
            continue
        contact_value = clean_str(contact_entry.get("value"))
        if not contact_value:
            continue
        contact_by_field = {
            field_name: field_value for field_name, field_value in contact_entry.items() if field_value is not None
        }
        if not is_meaningful_contact_value(contact_by_field):
            continue
        contact_key = fact_key_hex(
            "|".join(
                (
                    str(contact_by_field.get("system") or ""),
                    _CONTACT_STRIP_RE.sub("", contact_value),
                    str(contact_by_field.get("use") or ""),
                )
            ).lower()
        )
        extracted_facts.append(("contact", contact_key, contact_by_field))
    return extracted_facts


def extract_practitioner_facts(
    payload_by_field: Mapping[str, Any],
    profile_as_of: str,
) -> list[tuple[str, str, dict[str, Any]]]:
    """Extract all current Practitioner-level facts as (fact_type, fact_key, value_by_field)."""
    if payload_by_field.get("active") is False:
        return []
    return [
        *_extract_practitioner_names(payload_by_field),
        *_extract_practitioner_demographics(payload_by_field),
        *_extract_practitioner_qualifications(payload_by_field, profile_as_of),
        *_extract_practitioner_languages(payload_by_field),
        *_extract_practitioner_contacts(payload_by_field),
    ]


def _extract_mapping_list_facts(fact_type: str, raw_entries: Any) -> list[tuple[str, str, dict[str, Any]]]:
    if not isinstance(raw_entries, list):
        return []
    extracted_facts: list[tuple[str, str, dict[str, Any]]] = []
    should_strip_refs = fact_type == "new_patient_acceptance"
    for raw_entry in raw_entries:
        if not isinstance(raw_entry, Mapping) or not raw_entry:
            continue
        cleaned_by_field = {
            field_name: field_value
            for field_name, field_value in raw_entry.items()
            if field_value is not None and not (should_strip_refs and str(field_name).endswith(("_ref", "_refs")))
        }
        if not cleaned_by_field and should_strip_refs:
            cleaned_by_field = {
                field_name: field_value for field_name, field_value in raw_entry.items() if field_value is not None
            }
        if cleaned_by_field:
            extracted_facts.append((fact_type, fact_key_hex(compact_json(cleaned_by_field)), cleaned_by_field))
    return extracted_facts


def extract_role_facts(
    payload_by_field: Mapping[str, Any],
    org_by_id: Mapping[str, tuple[str, Any, Any]],
    profile_as_of: str,
) -> list[tuple[str, str, dict[str, Any]]]:
    """Extract deduplicable PractitionerRole facts without un-deduplicable role_context bloat."""
    if not is_current_period(
        payload_by_field.get("active"),
        payload_by_field.get("period_start"),
        payload_by_field.get("period_end"),
        profile_as_of,
    ):
        return []
    extracted_facts: list[tuple[str, str, dict[str, Any]]] = []
    for coding_by_field in _clean_codings(payload_by_field.get("specialty_codes")):
        extracted_facts.append(("specialty", fact_key_hex(compact_json(coding_by_field).lower()), coding_by_field))
    for coding_by_field in _clean_codings(payload_by_field.get("code_codes")):
        extracted_facts.append(("role", fact_key_hex(compact_json(coding_by_field).lower()), coding_by_field))
    acceptance_raw = payload_by_field.get("new_patient_acceptance")
    if not isinstance(acceptance_raw, list) or not acceptance_raw:
        acceptance_raw = payload_by_field.get("accepting_patients")
    extracted_facts.extend(_extract_mapping_list_facts("new_patient_acceptance", acceptance_raw))
    extracted_facts.extend(_extract_mapping_list_facts("telehealth", payload_by_field.get("telehealth")))
    accepting_medicaid = payload_by_field.get("accepting_medicaid")
    if isinstance(accepting_medicaid, bool):
        extracted_facts.append(
            ("accepting_medicaid", fact_key_hex(str(accepting_medicaid).lower()), {"accepted": accepting_medicaid})
        )
    org_id = normalize_fhir_ref(payload_by_field.get("organization_ref"), "Organization")
    if org_id and org_id in org_by_id:
        org_name, org_active, org_types = org_by_id[org_id]
        if org_name:
            org_by_field: dict[str, Any] = {"name": org_name}
            if org_active is not None:
                org_by_field["active"] = org_active
            if isinstance(org_types, list) and org_types:
                org_by_field["type_codes"] = org_types
            extracted_facts.append(("organization", fact_key_hex(org_name.lower()), org_by_field))
    return extracted_facts


def _evidence_entry_by_field(
    source_desc: SourceDescriptor,
    resource_type: str,
    resource_id: str,
    observed_iso: str | None,
) -> dict[str, Any]:
    evidence_by_field: dict[str, Any] = {
        "source_id": source_desc.source_id,
        "endpoint_id": source_desc.endpoint_id,
        "dataset_id": source_desc.dataset_id,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "active": True,
    }
    if source_desc.api_base:
        evidence_by_field["api_base"] = source_desc.api_base
    if source_desc.org_name:
        evidence_by_field["org_name"] = source_desc.org_name
    if source_desc.plan_name:
        evidence_by_field["plan_name"] = source_desc.plan_name
    if observed_iso:
        evidence_by_field["observed_at"] = observed_iso
    return evidence_by_field


def _group_npi_facts(
    fact_rows: Iterable[tuple[str, str, dict[str, Any], int, str, str, int, datetime | None]],
    editions_by_idx: Mapping[int, EditionMetadata],
) -> tuple[dict[str, dict[str, dict[str, Any]]], dict[str, SourceDescriptor], set[str], set[str]]:
    by_type_and_key: dict[str, dict[str, dict[str, Any]]] = {}
    sources_by_id: dict[str, SourceDescriptor] = {}
    endpoint_ids: set[str] = set()
    dataset_ids: set[str] = set()
    for fact_type, fact_key, value_by_field, edition_idx, res_type, res_id, ev_count, obs_at in fact_rows:
        edition = editions_by_idx.get(edition_idx)
        if edition is None:
            continue
        for source_desc in edition.sources:
            sources_by_id.setdefault(source_desc.source_id, source_desc)
        endpoint_ids.add(edition.endpoint_id)
        dataset_ids.add(edition.dataset_id)
        bucket_by_field = by_type_and_key.setdefault(fact_type, {}).setdefault(
            fact_key,
            {
                "value": value_by_field,
                "source_ids": set(),
                "endpoint_ids": set(),
                "evidence_count": 0,
                "evidence_by_source": {},
            },
        )
        bucket_by_field["evidence_count"] += max(int(ev_count or 1), 1)
        bucket_by_field["endpoint_ids"].add(edition.endpoint_id)
        obs_iso = obs_at.isoformat() if isinstance(obs_at, datetime) else None
        for source_desc in edition.sources:
            bucket_by_field["source_ids"].add(source_desc.source_id)
            prev_evidence = bucket_by_field["evidence_by_source"].get(source_desc.source_id)
            if prev_evidence is None or (obs_iso or "") > (prev_evidence.get("observed_at") or ""):
                bucket_by_field["evidence_by_source"][source_desc.source_id] = _evidence_entry_by_field(
                    source_desc, res_type, res_id, obs_iso
                )
    return by_type_and_key, sources_by_id, endpoint_ids, dataset_ids


def _format_fact_group(
    entries_by_key: Mapping[str, dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any], int]:
    ordered_pairs = sorted(
        entries_by_key.items(),
        key=lambda pair: (
            -len(pair[1]["endpoint_ids"]),
            -len(pair[1]["source_ids"]),
            -pair[1]["evidence_count"],
            pair[0],
        ),
    )
    total_items = len(ordered_pairs)
    is_truncated = total_items > PROFILE_FACT_LIMIT
    compact_items: list[dict[str, Any]] = []
    detailed_items: list[dict[str, Any]] = []
    for _fact_key, bucket_by_field in ordered_pairs[:PROFILE_FACT_LIMIT]:
        source_ids = sorted(bucket_by_field["source_ids"])
        source_count = len(source_ids)
        independent_count = len(bucket_by_field["endpoint_ids"])
        evidence_count = int(bucket_by_field["evidence_count"])
        compact_items.append(
            {
                "value": bucket_by_field["value"],
                "source_ids": source_ids,
                "source_count": source_count,
                "independent_source_count": independent_count,
                "evidence_count": evidence_count,
            }
        )
        evidence_items = sorted(
            bucket_by_field["evidence_by_source"].values(),
            key=lambda ev_by_field: (ev_by_field.get("observed_at") or "", ev_by_field["source_id"]),
            reverse=True,
        )[:PROFILE_FACT_EVIDENCE_LIMIT]
        detailed_items.append(
            {
                "value": bucket_by_field["value"],
                "source_ids": source_ids,
                "source_count": source_count,
                "independent_source_count": independent_count,
                "evidence_count": evidence_count,
                "evidence_truncated": evidence_count > len(evidence_items),
                "evidence": evidence_items,
            }
        )
    return (
        {"items": compact_items, "total": total_items, "truncated": is_truncated},
        {"items": detailed_items, "total": total_items, "truncated": is_truncated},
        total_items,
    )


def assemble_npi_profile_row(
    npi: int,
    fact_rows: Iterable[tuple[str, str, dict[str, Any], int, str, str, int, datetime | None]],
    editions_by_idx: Mapping[int, EditionMetadata],
    generation_id: str,
    published_at: datetime,
) -> tuple[Any, ...] | None:
    """Aggregate one NPI's sorted edition-collapsed facts into (profile_json, evidence_json, ...)."""
    by_type_and_key, sources_by_id, endpoint_ids, dataset_ids = _group_npi_facts(fact_rows, editions_by_idx)
    if not by_type_and_key or not sources_by_id:
        return None
    sorted_source_ids = sorted(sources_by_id)
    sorted_endpoint_ids = sorted(endpoint_ids)
    sorted_dataset_ids = sorted(dataset_ids)
    profile_facts_by_type: dict[str, Any] = {}
    evidence_facts_by_type: dict[str, Any] = {}
    total_fact_count = 0
    for fact_type in sorted(by_type_and_key):
        compact_group, detailed_group, type_count = _format_fact_group(by_type_and_key[fact_type])
        profile_facts_by_type[fact_type] = compact_group
        evidence_facts_by_type[fact_type] = detailed_group
        total_fact_count += type_count
    envelope_by_field = {
        "schema_version": PROFILE_SCHEMA_VERSION,
        "source_count": len(sorted_source_ids),
        "independent_source_count": len(sorted_endpoint_ids),
        "sources": [sources_by_id[source_id].to_public_dict() for source_id in sorted_source_ids],
    }
    return (
        npi,
        fast_json_dumps({**envelope_by_field, "facts": profile_facts_by_type}),
        fast_json_dumps({**envelope_by_field, "facts": evidence_facts_by_type}),
        sorted_source_ids,
        sorted_endpoint_ids,
        sorted_dataset_ids,
        len(sorted_source_ids),
        len(sorted_endpoint_ids),
        total_fact_count,
        generation_id,
        published_at,
    )

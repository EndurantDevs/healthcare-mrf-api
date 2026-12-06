# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Neighborhood Health Plan of Rhode Island (NHPRI) public FHIR Provider Directory helpers."""

from __future__ import annotations

import re
from typing import Any

ENTRY_ID = "nhpri"
SOURCE_ID = "pdfhir_c553227b00356a6dd15d3558"
API_BASE = "https://api-nhp-prd.safhir.io/v1/api/provider-directory"
DOC_URL = "https://www.nhpri.org/members/personal-health-information/"
SAFHIR_DOC_URL = "https://docs.safhir.io/client-nhpri.html"

EXPECTED_NONEMPTY_RESOURCES = (
    "Organization",
    "Location",
    "Practitioner",
    "PractitionerRole",
)
RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
    "Endpoint",
)
RESOURCE_FETCH_ORDER = (
    "Organization",
    "Location",
    "Practitioner",
    "PractitionerRole",
    "InsurancePlan",
    "HealthcareService",
    "OrganizationAffiliation",
    "Endpoint",
)

PAGE_COUNT = 500
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 4

NUCC_TAXONOMY_SYSTEM = "http://nucc.org/provider-taxonomy"
_NUMERIC_CODE_RE = re.compile(r"^[0-9]+$")
_NUCC_TAXONOMY_CODE_RE = re.compile(r"^[0-9A-Z]{9}X$")


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical NHPRI Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _normalize_qualification_coding(coding: Any) -> tuple[Any, bool]:
    if not isinstance(coding, dict):
        return coding, False
    system = str(coding.get("system") or "").strip().lower()
    if system != NUCC_TAXONOMY_SYSTEM:
        return coding, False
    raw_code = str(coding.get("code") or "").strip()
    raw_display = str(coding.get("display") or "").strip().upper()
    if not (_NUMERIC_CODE_RE.fullmatch(raw_code) and _NUCC_TAXONOMY_CODE_RE.fullmatch(raw_display)):
        return coding, False
    normalized_by_field = {key: value for key, value in coding.items() if key != "display"}
    normalized_by_field["code"] = raw_display
    return normalized_by_field, True


def _normalize_qualification_entry(entry: Any) -> tuple[Any, bool]:
    if not isinstance(entry, dict):
        return entry, False
    code_concept = entry.get("code")
    if not isinstance(code_concept, dict):
        return entry, False
    raw_codings = code_concept.get("coding")
    if not isinstance(raw_codings, list):
        return entry, False
    has_entry_changes = False
    normalized_codings: list[Any] = []
    for coding in raw_codings:
        normalized_coding, is_changed = _normalize_qualification_coding(coding)
        has_entry_changes = has_entry_changes or is_changed
        normalized_codings.append(normalized_coding)
    if not has_entry_changes:
        return entry, False
    return {**entry, "code": {**code_concept, "coding": normalized_codings}}, True


def _normalize_practitioner(resource: dict[str, Any]) -> dict[str, Any]:
    raw_qualifications = resource.get("qualification")
    if not isinstance(raw_qualifications, list):
        return resource
    has_changes = False
    normalized_qualifications: list[Any] = []
    for entry in raw_qualifications:
        normalized_entry, changed = _normalize_qualification_entry(entry)
        has_changes = has_changes or changed
        normalized_qualifications.append(normalized_entry)
    if not has_changes:
        return resource
    return {**resource, "qualification": normalized_qualifications}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Promote swapped NHPRI Practitioner qualification NUCC taxonomy codes out of display."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    if resource.get("resourceType") == "Practitioner":
        return _normalize_practitioner(resource), resource_url
    return resource, resource_url

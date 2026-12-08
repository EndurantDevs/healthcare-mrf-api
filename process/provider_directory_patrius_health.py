# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Patrius Health public FHIR Provider Directory helpers."""

from __future__ import annotations

from typing import Any

ENTRY_ID = "patrius-health"
SOURCE_ID = "pdfhir_e11f72c5884d9bfcb8c16a03"
API_BASE = "https://api-patrius-prd.safhir.io/v1/api/provider-directory"
DOC_URL = "https://docs.safhir.io/client-patrius.html"

EXPECTED_NONEMPTY_RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "HealthcareService",
    "OrganizationAffiliation",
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
    "PractitionerRole",
    "HealthcareService",
    "Location",
    "Practitioner",
    "Organization",
    "OrganizationAffiliation",
    "InsurancePlan",
    "Endpoint",
)

PAGE_COUNT = 500
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 4


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Patrius Health Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )

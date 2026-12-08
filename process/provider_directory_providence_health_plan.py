# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Providence Health Plan public PH TECH HAPI FHIR Provider Directory helpers."""

from __future__ import annotations

from typing import Any

ENTRY_ID = "providence-health-plan"
SOURCE_ID = "pdfhir_a34623fe8b4e8c49c0bb2029"
API_BASE = "https://fhir.phtech.com/php/provider/v1/fhir"
DOC_URL = "https://fhir.phtech.com/php/provider/v1/fhir/swagger-ui/"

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
EXPECTED_NONEMPTY_RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "OrganizationAffiliation",
    "Endpoint",
)
RESOURCE_FETCH_ORDER = (
    "PractitionerRole",
    "Location",
    "OrganizationAffiliation",
    "Practitioner",
    "Organization",
    "InsurancePlan",
    "Endpoint",
    "HealthcareService",
)

PAGE_COUNT = 1000
REQUEST_TIMEOUT_SECONDS = 90
REQUEST_INTERVAL_SECONDS = 0.05
RESOURCE_SCAN_CONCURRENCY = 4


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Providence Health Plan Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )

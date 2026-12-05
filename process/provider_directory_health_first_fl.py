# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Health First Health Plans (Florida) public 1upHealth FHIR Provider Directory identity."""

from __future__ import annotations

ENTRY_ID = "health-first-fl"
SOURCE_ID = "pdfhir_eca38d83f9d54f8bf03a73b9"
API_BASE = "https://api.healthfirstfhir.com/r4/public"
DOC_URL = "https://hf.org/node/4761"

# HealthcareService and Endpoint return empty search sets, so only the six populated collections are scanned.
RESOURCES = (
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "OrganizationAffiliation",
    "Location",
    "InsurancePlan",
)

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60

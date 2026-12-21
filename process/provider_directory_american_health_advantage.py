# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""American Health Advantage public Plan-Net directory acquisition settings."""

ENTRY_ID = "american-health-advantage"
SOURCE_ID = "pdfhir_a9544f5527af6bcb46e75f9c"
API_BASE = "https://api-ahp-prd.safhir.io/v1/api/provider-directory"
RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
PAGE_COUNT = 500
REQUEST_TIMEOUT_SECONDS = 60

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""MMM Healthcare public 1upHealth FHIR Provider Directory endpoint identity."""

from __future__ import annotations

MEDICARE_ADVANTAGE_API_BASE = "https://gateway.1up.health/v1/mmm/r4/public-ma"
MEDICAID_API_BASE = "https://gateway.1up.health/v1/mmm/r4/public-mh"
API_BASES = (MEDICARE_ADVANTAGE_API_BASE, MEDICAID_API_BASE)
PAGE_COUNT = 100

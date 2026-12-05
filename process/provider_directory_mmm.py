# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""MMM Healthcare public 1upHealth FHIR Provider Directory endpoint identity and transport."""

from __future__ import annotations

from typing import Any

MEDICARE_ADVANTAGE_API_BASE = "https://gateway.1up.health/v1/mmm/r4/public-ma"
MEDICAID_API_BASE = "https://gateway.1up.health/v1/mmm/r4/public-mh"
API_BASES = (MEDICARE_ADVANTAGE_API_BASE, MEDICAID_API_BASE)
PAGE_COUNT = 100


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical MMM Medicare Advantage and Medicaid directory bases."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) in API_BASES
    )

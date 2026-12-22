# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Store and atomic publication policy for Alabama ALBME physician profiles."""

from __future__ import annotations

from process.alabama_profile_rows import AGENCY, COVERAGE_SCOPE, ROSTER_URL, SCHEMA_VERSION, SOURCE_KEY
from process.socrata_profile_store import (
    SocrataFactRule,
    SocrataStoreConfig,
    build_socrata_store_and_completion,
)

IMPORTER = "alabama-albme-profile"
CATEGORIES = ("licenses", "education", "specialties", "regulatory_actions")

_CONFIG = SocrataStoreConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="AL",
    agency=AGENCY,
    roster_url=ROSTER_URL,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="alabama_profile",
    categories=CATEGORIES,
    fact_rules=(
        SocrataFactRule("licenses", "state_licensure_record", sensitive=False, public_default=True),
        SocrataFactRule("education", "education_history", sensitive=False, public_default=True),
        SocrataFactRule("specialties", "specialty", sensitive=False, public_default=True),
        SocrataFactRule("regulatory_actions", "disciplinary_action", sensitive=True, public_default=False),
    ),
    license_sql_pattern=r"^(?:MD|DO|L)\.[0-9]{1,6}[A-Z]{0,2}$",
    min_first_publish_records=20_000,
)

store, completion = build_socrata_store_and_completion(_CONFIG)

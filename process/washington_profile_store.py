# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Store and atomic publication policy for Washington State DOH physician profiles."""

from __future__ import annotations

from process.socrata_profile_store import (
    SocrataFactRule,
    SocrataStoreConfig,
    build_socrata_store_and_completion,
)
from process.washington_profile_rows import AGENCY, COVERAGE_SCOPE, ROSTER_URL, SCHEMA_VERSION, SOURCE_KEY

IMPORTER = "washington-doh-profile"
CATEGORIES = ("licenses", "regulatory_actions")

_CONFIG = SocrataStoreConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="WA",
    agency=AGENCY,
    roster_url=ROSTER_URL,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="washington_profile",
    categories=CATEGORIES,
    fact_rules=(
        SocrataFactRule("licenses", "state_licensure_record", sensitive=False, public_default=True),
        SocrataFactRule("regulatory_actions", "disciplinary_action", sensitive=True, public_default=False),
    ),
    license_sql_pattern=r"^[A-Z0-9.-]{5,32}$",
    min_first_publish_records=28_000,
)

store, completion = build_socrata_store_and_completion(_CONFIG)

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Persist, verify, and atomically publish Colorado DORA physician profile imports."""

from __future__ import annotations

from process.colorado_profile_rows import AGENCY, COVERAGE_SCOPE, ROSTER_URL, SCHEMA_VERSION, SOURCE_KEY
from process.socrata_profile_store import SocrataFactRule, SocrataStoreConfig, build_socrata_store_and_completion

IMPORTER = "colorado-dora-profile"
CATEGORIES = ("licenses", "specialties", "regulatory_actions")
MIN_FIRST_PUBLISH_RECORDS = 22_000

STORE_CONFIG = SocrataStoreConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="CO",
    agency=AGENCY,
    roster_url=ROSTER_URL,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="colorado_profile",
    categories=CATEGORIES,
    fact_rules=(
        SocrataFactRule("licenses", "state_licensure_record", False, True),
        SocrataFactRule("specialties", "specialty", False, True),
        SocrataFactRule("regulatory_actions", "disciplinary_action", True, False),
    ),
    license_sql_pattern=r"^(CDR|DRP|DR|TL)\.[0-9]{7}$",
    min_first_publish_records=MIN_FIRST_PUBLISH_RECORDS,
)

store, completion = build_socrata_store_and_completion(STORE_CONFIG)

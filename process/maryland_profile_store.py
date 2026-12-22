# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Persist, verify, and atomically publish Maryland MBP physician profile imports."""

from __future__ import annotations

from process.maryland_profile_rows import AGENCY, COVERAGE_SCOPE, PORTAL_URL, SCHEMA_VERSION, SOURCE_KEY
from process.socrata_profile_store import SocrataFactRule, SocrataStoreConfig, build_socrata_store_and_completion

IMPORTER = "maryland-mbp-profile"
CATEGORIES = (
    "licenses",
    "locations",
    "education",
    "training",
    "certifications",
    "specialties",
    "privileges",
    "regulatory_actions",
)
MIN_FIRST_PUBLISH_RECORDS = 18_000

STORE_CONFIG = SocrataStoreConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="MD",
    agency=AGENCY,
    roster_url=PORTAL_URL,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="maryland_profile",
    categories=CATEGORIES,
    fact_rules=(
        SocrataFactRule("licenses", "state_licensure_record", False, True),
        SocrataFactRule("licenses", "other_state_license", False, True),
        SocrataFactRule("locations", "provider_address", False, True),
        SocrataFactRule("education", "education_history", False, True),
        SocrataFactRule("training", "postgraduate_training", False, True),
        SocrataFactRule("certifications", "board_certification", False, True),
        SocrataFactRule("specialties", "specialty", False, True),
        SocrataFactRule("privileges", "staff_privilege", False, True),
        SocrataFactRule("regulatory_actions", "disciplinary_action", True, False),
    ),
    license_sql_pattern=r"^[DHXT][0-9]{7}$",
    min_first_publish_records=MIN_FIRST_PUBLISH_RECORDS,
    received_profile_sql="normalized_payload->>'visibility' = 'public'",
    guarded_public_sql="f.category = 'licenses' AND f.fact_type = 'state_licensure_record'",
)

store, completion = build_socrata_store_and_completion(STORE_CONFIG)

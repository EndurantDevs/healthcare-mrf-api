# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Persist, verify, and atomically publish Oregon Medical Board (OMB) profile imports."""

from __future__ import annotations

from process.oregon_profile_rows import AGENCY, COVERAGE_SCOPE, PORTAL_URL, SCHEMA_VERSION, SOURCE_KEY
from process.socrata_profile_store import SocrataFactRule, SocrataStoreConfig, build_socrata_store_and_completion

IMPORTER = "oregon-omb-profile"
CATEGORIES = (
    "licenses",
    "demographics",
    "locations",
    "education",
    "training",
    "specialties",
    "languages",
    "regulatory_actions",
)
MIN_FIRST_PUBLISH_RECORDS = 12_000

STORE_CONFIG = SocrataStoreConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="OR",
    agency=AGENCY,
    roster_url=PORTAL_URL,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="oregon_profile",
    categories=CATEGORIES,
    fact_rules=(
        SocrataFactRule("licenses", "state_licensure_record", False, True),
        SocrataFactRule("demographics", "administrative_gender", False, True),
        SocrataFactRule("locations", "provider_address", False, True),
        SocrataFactRule("education", "education_history", False, True),
        SocrataFactRule("training", "postgraduate_training", False, True),
        SocrataFactRule("specialties", "specialty", False, True),
        SocrataFactRule("languages", "language", False, True),
        SocrataFactRule("regulatory_actions", "disciplinary_action", True, False),
    ),
    license_sql_pattern=r"^(?:MD|DO)[1-9][0-9]{0,7}$",
    min_first_publish_records=MIN_FIRST_PUBLISH_RECORDS,
    received_profile_sql="normalized_payload->>'visibility' = 'public'",
    guarded_public_sql="f.category = 'licenses' AND f.fact_type = 'state_licensure_record'",
)

store, completion = build_socrata_store_and_completion(STORE_CONFIG)

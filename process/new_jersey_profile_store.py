# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Persist, verify, and atomically publish New Jersey NJHCP physician profile imports."""

from __future__ import annotations

from process.new_jersey_profile_rows import AGENCY, COVERAGE_SCOPE, DISPATCH_URL, SCHEMA_VERSION, SOURCE_KEY
from process.socrata_profile_store import SocrataFactRule, SocrataStoreConfig, build_socrata_store_and_completion

IMPORTER = "new-jersey-njhcp-profile"
CATEGORIES = (
    "licenses",
    "education",
    "training",
    "certifications",
    "specialties",
    "languages",
    "privileges",
    "academic_appointments",
    "regulatory_actions",
)
MIN_FIRST_PUBLISH_RECORDS = 22_000

STORE_CONFIG = SocrataStoreConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="NJ",
    agency=AGENCY,
    roster_url=DISPATCH_URL,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="new_jersey_profile",
    categories=CATEGORIES,
    fact_rules=(
        SocrataFactRule("licenses", "state_licensure_record", False, True),
        SocrataFactRule("education", "education_history", False, True),
        SocrataFactRule("training", "postgraduate_training", False, True),
        SocrataFactRule("certifications", "board_certification", False, True),
        SocrataFactRule("specialties", "specialty", False, True),
        SocrataFactRule("languages", "language", False, True),
        SocrataFactRule("privileges", "staff_privilege", False, True),
        SocrataFactRule("academic_appointments", "faculty_appointment", False, True),
        SocrataFactRule("regulatory_actions", "disciplinary_action", True, False),
    ),
    license_sql_pattern=r"^25M[AB][0-9]{8}$",
    min_first_publish_records=MIN_FIRST_PUBLISH_RECORDS,
    received_profile_sql="normalized_payload->>'visibility' = 'public'",
    guarded_public_sql="f.category = 'licenses' AND f.fact_type = 'state_licensure_record'",
)

store, completion = build_socrata_store_and_completion(STORE_CONFIG)

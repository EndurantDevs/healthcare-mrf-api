# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Persist, verify, and atomically publish Virginia Board of Medicine profile imports."""

from __future__ import annotations

from process.socrata_profile_store import SocrataFactRule, SocrataStoreConfig, build_socrata_store_and_completion
from process.virginia_profile_rows import AGENCY, COVERAGE_SCOPE, SCHEMA_VERSION, SOURCE_KEY, SOURCE_URL

IMPORTER = "virginia-bom-profile"
CATEGORIES = (
    "licenses",
    "education",
    "training",
    "certifications",
    "privileges",
    "specialties",
    "professional_experience",
    "academic_appointments",
    "publications",
    "regulatory_actions",
)
MIN_FIRST_PUBLISH_RECORDS = 25_000

STORE_CONFIG = SocrataStoreConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    schema_version=SCHEMA_VERSION,
    jurisdiction="VA",
    agency=AGENCY,
    roster_url=SOURCE_URL,
    coverage_scope=COVERAGE_SCOPE,
    error_prefix="virginia_profile",
    categories=CATEGORIES,
    fact_rules=(
        SocrataFactRule("licenses", "state_licensure_record", False, True),
        SocrataFactRule("education", "education_history", False, True),
        SocrataFactRule("training", "postgraduate_training", False, True),
        SocrataFactRule("certifications", "board_certification", False, True),
        SocrataFactRule("privileges", "staff_privilege", False, True),
        SocrataFactRule("specialties", "specialty", False, True),
        SocrataFactRule("professional_experience", "years_of_practice", False, True),
        SocrataFactRule("academic_appointments", "faculty_appointment", False, True),
        SocrataFactRule("publications", "publication", False, True),
        SocrataFactRule("regulatory_actions", "disciplinary_action", True, False),
    ),
    license_sql_pattern=r"^010[12][0-9]{6}$",
    min_first_publish_records=MIN_FIRST_PUBLISH_RECORDS,
    received_profile_sql="normalized_payload->>'visibility' = 'public'",
    guarded_public_sql="f.category = 'licenses' AND f.fact_type = 'state_licensure_record'",
)

store, completion = build_socrata_store_and_completion(STORE_CONFIG)

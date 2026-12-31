# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared constants, regexes, and error types for Florida MQA profile imports."""

from __future__ import annotations

import csv
import re
import sys

from db.models import ProviderProfileFact, ProviderProfileSourceRecord

PROFILE_SCHEMA_VERSION = "provider-profile/v1"
SOURCE_RECORD_IDENTITY_VERSION = "source-field-row-sha256/v1"
FL_MQA_SOURCE_KEY = "florida-mqa"
FL_MQA_AGENCY = "Florida Department of Health, Medical Quality Assurance"
DEFAULT_BASE_URL = "https://data-download.mqa.flhealthsource.gov"
DEFAULT_MIN_FIRST_PUBLISH_PROVIDERS = 100
DEFAULT_MIN_PUBLISH_RATIO = 0.80
DEFAULT_FAILED_RUN_RETENTION_DAYS = 7
DEFAULT_MAX_QUARANTINED_ROWS_PER_SOURCE = 100
DEFAULT_MAX_QUARANTINED_ROW_RATIO = 0.001
DEFAULT_COPY_UPSERT_ENABLED = True
DEFAULT_COPY_UPSERT_MIN_ROWS = 500
DEFAULT_COPY_UPSERT_BATCH_ROWS = 5_000
DEFAULT_FAILURE_STATUS_ATTEMPTS = 8
DEFAULT_FAILURE_STATUS_TIMEOUT_SECONDS = 10.0
DEFAULT_FAILURE_STATUS_WINDOW_SECONDS = 90.0
MAX_FAILURE_STATUS_RETRY_DELAY_SECONDS = 15.0

_POSTGRES_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_POSTGRES_IDENTIFIER_MAX_BYTES = 63
_COPY_UPSERT_TABLES = frozenset(
    {
        ProviderProfileSourceRecord.__tablename__,
        ProviderProfileFact.__tablename__,
    }
)
_TRANSIENT_DATABASE_ERROR_NAMES = frozenset(
    {
        "CannotConnectNowError",
        "ConnectionDoesNotExistError",
        "ConnectionRefusedError",
        "ConnectionResetError",
        "InterfaceError",
        "OperationalError",
    }
)


class _CopyUpsertUnavailable(RuntimeError):
    """Signal that the active database driver cannot perform binary COPY."""


def configure_csv_field_limit() -> int:
    """Raise the stdlib CSV field-size ceiling to the largest supported platform value."""
    field_limit = sys.maxsize
    while True:
        try:
            csv.field_size_limit(field_limit)
            return field_limit
        except OverflowError:
            field_limit //= 10


_csv_field_limit = configure_csv_field_limit()

STANDARD_CATEGORIES = (
    "identity",
    "demographics",
    "contact",
    "locations",
    "specialties",
    "services",
    "organizations",
    "network_participation",
    "accepting_patients",
    "telehealth",
    "licenses",
    "professional_experience",
    "education",
    "training",
    "certifications",
    "privileges",
    "academic_appointments",
    "affiliations",
    "memberships",
    "languages",
    "honors",
    "publications",
    "financial_responsibility",
    "criminal_disclosures",
    "regulatory_actions",
    "complaints",
    "liability_claims",
    "prescribing_authorizations",
    "pharmacy_relationships",
    "program_reports",
    "clinical_trials",
)

_PROFILE_MASTER_CATEGORIES = {
    "identity",
    "demographics",
    "locations",
    "licenses",
    "professional_experience",
    "program_reports",
}

_INTERNAL_PROFILE_FIELDS = frozenset({"pro_cde", "lic_id", "rec_id", "rec_key"})
_PROFILE_RAW_ONLY_FIELDS = frozenset({*_INTERNAL_PROFILE_FIELDS, "e_mail_addr"})

_NON_ALNUM = re.compile(r"[^A-Z0-9]+")
_NON_WORD = re.compile(r"[^a-z0-9]+")
_RUN_ID_RE = re.compile(r"(?:[a-f0-9]{32}|[a-f0-9]{64})")
_SETTINGS_RE = re.compile(r"\bvar\s+SETTINGS\s*=\s*(\{.*?\});", re.DOTALL)
_FORM_RE = re.compile(r"<form[^>]+action=[\"']([^\"']+)[\"'][^>]*>(.*?)</form>", re.I | re.S)
_INPUT_RE = re.compile(r"<input[^>]+name=[\"']([^\"']+)[\"'][^>]+value=[\"']([^\"']*)[\"'][^>]*>", re.I)

_PROFESSION_LICENSE_PREFIXES = {
    "501": ("CH",),
    "0501": ("CH",),
    "1501": ("ME",),
    "1701": ("RN",),
    "1702": ("PN",),
    "1711": ("APRN", "ARNP"),
    "1901": ("OS",),
    "2101": ("PO",),
    "2201": ("PS",),
    "2203": ("PU",),
    "4401": ("CNA",),
}
_PROFESSION_TAXONOMY_PREFIXES = {
    "501": ("111N",),
    "0501": ("111N",),
    "1501": ("20",),
    "1701": ("163W",),
    "1702": ("164W",),
    "1711": ("363L", "364S"),
    "1901": ("20",),
    "2101": ("213E",),
    "2201": ("1835",),
    "2203": ("1835",),
    "4401": ("376K",),
}
_PROFESSION_DETAILS_BY_NAME = {
    "medicaldoctor": ("1501", "ME"),
    "osteopathicphysician": ("1901", "OS"),
    "registerednurse": ("1701", "RN"),
    "licensedpracticalnurse": ("1702", "PN"),
    "pharmacist": ("2201", "PS"),
    "consultantpharmacist": ("2203", "PU"),
    "certifiednursingassistant": ("4401", "CNA"),
}

_SAFE_PROFILE_INDICATORS = (
    ("other_health_degree", "health_degree", "Other health degree"),
    ("graduate_medical_education", "grad_med_edu", "Graduate medical education"),
    ("professional_postgraduate_training", "prof_post_train", "Professional or postgraduate training"),
    ("faculty_appointments", "faculty_appoint", "Faculty appointments"),
    ("staff_privileges", "staff_priv", "Staff privileges"),
    ("certifications", "certification", "Certifications"),
)
_RESTRICTED_PROFILE_INDICATORS = (
    (
        "criminal_offense_disclosure",
        "criminal_offense",
        "criminal_disclosures",
        "criminal_offense_disclosure_indicator",
    ),
    (
        "medicaid_program_disclosure",
        "medicaid_prgrm",
        "regulatory_actions",
        "medicaid_program_disclosure_indicator",
    ),
)

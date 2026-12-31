# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Florida MQA source catalog definitions and source selection helpers."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode

from .compat import florida_override
from .source_schemas import (
    _ADMINISTRATIVE_COMPLAINT_FIELDS,
    _CANNABIS_REQUIRED_FIELDS,
    _LICENSE_STATUS_FIELDS,
    _LICENSURE_FIELDS,
    _PAIN_MANAGEMENT_FIELDS,
    _PHARMACY_PHARMACIST_FIELDS,
    _PROFILE_EXPECTED_FIELDS,
    _PROFILE_MASTER_REQUIRED_FIELDS,
)


@dataclass(frozen=True)
class FloridaSource:
    """Declarative specification for one downloadable Florida MQA dataset."""

    key: str
    path: str
    filename: str
    category: str
    fact_type: str
    title: str
    label_fields: tuple[str, ...]
    assertion_type: str = "self_reported"
    verification_status: str = "not_independently_verified"
    sensitive: bool = False
    public_default: bool = True
    required_fields: tuple[str, ...] = ()
    expected_fields: tuple[str, ...] = ()
    has_header: bool = True

    @property
    def url(self) -> str:
        """Return the authenticated portal URL for this source."""
        if "handler=" in self.path:
            return self.path
        separator = "&" if "?" in self.path else "?"
        return f"{self.path}{separator}{urlencode({'fileName': self.filename, 'handler': 'DownloadDataFile'})}"


def _profile_source(
    key: str,
    filename: str,
    category: str,
    fact_type: str,
    title: str,
    *label_fields: str,
    **kwargs: Any,
) -> FloridaSource:
    required_fields = tuple(kwargs.pop("required_fields", ("pro_cde", "lic_id")))
    expected_fields = tuple(kwargs.pop("expected_fields", _PROFILE_EXPECTED_FIELDS.get(key, ())))
    return FloridaSource(
        key,
        "/ProfileData",
        filename,
        category,
        fact_type,
        title,
        tuple(label_fields),
        required_fields=required_fields,
        expected_fields=expected_fields,
        **kwargs,
    )


FLORIDA_SOURCES: dict[str, FloridaSource] = {
    source.key: source
    for source in (
        _profile_source(
            "profile_master",
            "licensee_profile.txt",
            "licenses",
            "state_license_profile",
            "Florida practitioner license",
            "lic_nbr",
            "lic_sta_desc",
            "profession_name",
            required_fields=_PROFILE_MASTER_REQUIRED_FIELDS,
        ),
        _profile_source(
            "profile_indicators",
            "tp_lic_indicators.txt",
            "professional_experience",
            "profile_indicator",
            "Profile information coverage",
            "health_degree",
            "grad_med_edu",
            "prof_post_train",
        ),
        _profile_source(
            "counties",
            "rbdcty.txt",
            "professional_experience",
            "county_reference",
            "Florida county",
            "county_desc",
            "county_name",
            required_fields=("cnty", "cnty_desc"),
            expected_fields=("cnty", "cnty_desc"),
        ),
        _profile_source(
            "staff_privileges",
            "tp_staff_priv.txt",
            "privileges",
            "staff_privilege",
            "Staff privilege",
            "hospital_instit",
            "city",
            "state",
        ),
        _profile_source(
            "other_licensure",
            "tp_other_licensure.txt",
            "licenses",
            "other_state_license",
            "Other state license",
            "other_prof_lic",
            "other_lic_state",
        ),
        _profile_source(
            "education",
            "rbdled.txt",
            "education",
            "education_history",
            "Education",
            "inst_nme",
            "pgm_desc",
            "educ_mjr",
            "grad_dte",
            verification_status="verified_at_initial_licensure",
        ),
        _profile_source(
            "other_degrees",
            "tp_other_health_dg.txt",
            "education",
            "other_health_degree",
            "Other health-related degree",
            "school_name",
            "degree",
            "degree_title",
        ),
        _profile_source(
            "postgraduate_training",
            "tp_prof_post_grad.txt",
            "training",
            "postgraduate_training",
            "Professional or postgraduate training",
            "institute_name",
            "program_type",
            "program_spclty_ar",
            "other_spclty_ar",
        ),
        _profile_source(
            "faculty_appointments",
            "tp_faculty_appt.txt",
            "academic_appointments",
            "faculty_appointment",
            "Faculty appointment",
            "fclty_apt_inst",
            "faculty_title",
            "city",
            "state",
        ),
        _profile_source(
            "certifications",
            "tp_certifications.txt",
            "certifications",
            "specialty_certification",
            "Specialty certification",
            "specialty_brd",
            "specialty_cert",
            "specialty_dte",
        ),
        _profile_source(
            "financial_responsibility",
            "tp_financial_resp.txt",
            "financial_responsibility",
            "financial_responsibility",
            "Financial responsibility",
            "financial_resp",
            "financial_exempt",
            "insured",
            "insured_10_yr",
        ),
        _profile_source(
            "criminal_offenses",
            "tp_criminal_off.txt",
            "criminal_disclosures",
            "criminal_offense",
            "Reported criminal offense",
            "offense_desc",
            "jurisdiction",
            "offense_date",
            sensitive=True,
            public_default=False,
        ),
        _profile_source(
            "disciplinary_actions",
            "tp_disciplinary.txt",
            "regulatory_actions",
            "disciplinary_action",
            "Disciplinary action",
            "disc_body",
            "disc_action_desc",
            "disc_date",
            assertion_type="state_reported",
            verification_status="government_source",
            sensitive=True,
            public_default=False,
        ),
        _profile_source(
            "special_disciplinary_actions",
            "tp_spec_discipline.txt",
            "regulatory_actions",
            "special_disciplinary_action",
            "Special disciplinary action",
            "sp_disc_body",
            "sp_disc_action_desc",
            "sp_disc_date",
            assertion_type="state_reported",
            verification_status="government_source",
            sensitive=True,
            public_default=False,
        ),
        _profile_source(
            "final_disciplinary_actions",
            "tp_ahca_discip.txt",
            "regulatory_actions",
            "final_disciplinary_action",
            "Final disciplinary action",
            "cse_nbr",
            "action_desc",
            "close_date",
            assertion_type="state_reported",
            verification_status="government_source",
            sensitive=True,
            public_default=False,
        ),
        _profile_source(
            "closed_liability_claims",
            "tp_closed_claim.txt",
            "liability_claims",
            "closed_liability_claim",
            "Closed liability claim",
            "case_number",
            "incident_date",
            "settlement_date",
            "settlement_amt",
            assertion_type="state_reported",
            verification_status="government_source",
            sensitive=True,
            public_default=False,
        ),
        _profile_source(
            "memberships",
            "tp_memberships.txt",
            "memberships",
            "committee_or_membership",
            "Committee or membership",
            "comm_member",
        ),
        _profile_source(
            "honors",
            "tp_honors.txt",
            "honors",
            "professional_or_community_award",
            "Professional or community award",
            "honors_awards",
            "organization",
        ),
        _profile_source(
            "publications",
            "tp_publications.txt",
            "publications",
            "publication",
            "Publication",
            "article_title",
            "publication",
            "date_of_pub",
        ),
        _profile_source(
            "languages",
            "tp_languages.txt",
            "languages",
            "spoken_language",
            "Language",
            "language_used",
        ),
        _profile_source(
            "affiliations",
            "tp_affiliations.txt",
            "affiliations",
            "professional_affiliation",
            "Professional affiliation",
            "affiliation",
        ),
        FloridaSource(
            "license_status",
            "/LicenseStatus?handler=DownloadDataFile",
            "lic_status.zip",
            "licenses",
            "license_status",
            "Florida license status",
            ("profession_name", "license_number", "license_status"),
            assertion_type="state_reported",
            verification_status="government_source",
            required_fields=("pro_cde", "rank_cde", "lic_nbr", "lic_sta_desc"),
            expected_fields=_LICENSE_STATUS_FIELDS,
            has_header=False,
        ),
        FloridaSource(
            "licensure_current",
            "/LicensureData",
            "LIC_ALL.zip",
            "licenses",
            "state_licensure_record",
            "Florida current licensure",
            ("profession_name", "license_number", "license_status"),
            assertion_type="state_reported",
            verification_status="government_source",
            required_fields=(
                "pro_cde",
                "profession_name",
                "rank_code",
                "license_number",
                "license_status_description",
            ),
            expected_fields=_LICENSURE_FIELDS,
        ),
        FloridaSource(
            "licensure_all_statuses",
            "/LicensureData",
            "PROF_ALL.zip",
            "licenses",
            "state_licensure_history",
            "Florida licensure history",
            ("profession_name", "license_number", "license_status"),
            assertion_type="state_reported",
            verification_status="government_source",
            required_fields=(
                "pro_cde",
                "profession_name",
                "rank_code",
                "license_number",
                "license_status_description",
            ),
            expected_fields=_LICENSURE_FIELDS,
        ),
        FloridaSource(
            "medical_cannabis_authorization",
            "/AuthtoOrderMedicalandLowTHCCannabis?handler=DownloadDataFile",
            "compassionate_file.txt",
            "prescribing_authorizations",
            "medical_cannabis_authorization",
            "Florida medical cannabis authorization",
            ("course_type", "dte_compl", "specialties"),
            assertion_type="state_reported",
            verification_status="government_source",
            required_fields=_CANNABIS_REQUIRED_FIELDS,
            expected_fields=_CANNABIS_REQUIRED_FIELDS,
        ),
        FloridaSource(
            "administrative_complaints",
            "/AdminComplaint?handler=DownloadDataFile",
            "dxe004dd.txt",
            "complaints",
            "administrative_complaint",
            "Administrative complaint (allegation, not a final action)",
            ("case_number", "activity_description", "activity_date"),
            assertion_type="allegation",
            verification_status="government_source",
            sensitive=True,
            public_default=False,
            required_fields=_ADMINISTRATIVE_COMPLAINT_FIELDS,
            expected_fields=_ADMINISTRATIVE_COMPLAINT_FIELDS,
        ),
        FloridaSource(
            "pain_management_report",
            "/PainManagementReport?handler=DownloadDataFile",
            "pain_management_report.txt",
            "program_reports",
            "pain_management_clinic_report",
            "Pain management clinic report",
            ("clinic_name", "license_number", "status"),
            assertion_type="state_reported",
            verification_status="government_source",
            required_fields=_PAIN_MANAGEMENT_FIELDS,
            expected_fields=_PAIN_MANAGEMENT_FIELDS,
        ),
        FloridaSource(
            "pharmacy_pharmacist",
            "/PharmacyPharmacist?handler=DownloadDataFile",
            "pharmacy_pharmacist.txt",
            "pharmacy_relationships",
            "pharmacy_pharmacist_relationship",
            "Pharmacy or pharmacist relationship",
            ("pharmacy_name", "pharmacist_name", "license_number"),
            assertion_type="state_reported",
            verification_status="government_source",
            required_fields=_PHARMACY_PHARMACIST_FIELDS,
            expected_fields=_PHARMACY_PHARMACIST_FIELDS,
        ),
    )
}

# A scheduled control-plane run is complete by default. Callers may select a
# smaller research subset, but publication then requires an explicit override.
DEFAULT_SOURCE_KEYS = tuple(FLORIDA_SOURCES)


def _ordered_source_keys(source_keys: Iterable[str]) -> tuple[str, ...]:
    """Deduplicate requested sources while loading the identity master first."""
    requested_items = tuple(dict.fromkeys(source_keys))
    return (
        "profile_master",
        *(key for key in requested_items if key != "profile_master"),
    )


def _requested_source_keys(sources: str | Iterable[str] | None) -> list[str]:
    """Normalize the existing worker selector without widening supported source names."""
    if sources is None:
        return list(florida_override("DEFAULT_SOURCE_KEYS", DEFAULT_SOURCE_KEYS))
    if isinstance(sources, str):
        return [source_key.strip() for source_key in sources.split(",") if source_key.strip()]
    return [str(source_key).strip() for source_key in sources if str(source_key).strip()]

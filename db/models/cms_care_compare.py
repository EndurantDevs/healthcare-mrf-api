# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CMS Care Compare facility star ratings, clinical outcomes, and crosswalk models."""

from __future__ import annotations

import os

from sqlalchemy import (
    TEXT,
    TIMESTAMP,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    Float,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    String,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB

from db.connection import Base
from db.json_mixin import JSONOutputMixin

__all__ = (
    "CMSCareCompareFacility",
    "CMSCareCompareHospitalPriceLink",
    "CMSCareCompareMeasure",
    "CMSCareCompareNPILink",
    "CMSCareCompareSourceState",
)


def _schema() -> str:
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    return runtime_schema or legacy_schema or "mrf"


_SCHEMA = _schema()


def _table_args(*constraints):
    return (*constraints, {"schema": _SCHEMA, "extend_existing": True})


class CMSCareCompareSourceState(Base, JSONOutputMixin):
    """Last published CMS Provider Data catalog metadata per Care Compare dataset."""

    __tablename__ = "cms_care_compare_source_state"
    __main_table__ = __tablename__
    __table_args__ = _table_args(
        PrimaryKeyConstraint("dataset_key"),
        CheckConstraint("btrim(dataset_key) <> ''", name="cms_cc_source_state_key_check"),
        CheckConstraint("btrim(dataset_id) <> ''", name="cms_cc_source_state_id_check"),
        CheckConstraint("btrim(dataset_title) <> ''", name="cms_cc_source_state_title_check"),
        CheckConstraint("btrim(download_url) <> ''", name="cms_cc_source_state_url_check"),
        CheckConstraint("content_sha256 ~ '^[0-9a-f]{64}$'", name="cms_cc_source_state_sha256_check"),
        CheckConstraint("row_count >= 0", name="cms_cc_source_state_rows_check"),
        CheckConstraint("btrim(import_id) <> ''", name="cms_cc_source_state_import_id_check"),
    )
    __my_index_elements__ = ["dataset_key"]
    __my_additional_indexes__ = [
        {"index_elements": ("dataset_id",), "name": "dataset_id"},
    ]

    dataset_key = Column(String(64), nullable=False)
    dataset_id = Column(String(32), nullable=False)
    dataset_title = Column(String(255), nullable=False)
    catalog_modified = Column(String(64))
    download_url = Column(TEXT, nullable=False)
    http_etag = Column(String(255))
    http_last_modified = Column(String(128))
    content_sha256 = Column(String(64), nullable=False)
    row_count = Column(Integer, nullable=False, server_default=text("0"))
    import_id = Column(String(32), nullable=False)
    checked_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))
    published_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))


class CMSCareCompareFacility(Base, JSONOutputMixin):
    """Canonical CMS Care Compare facility profile and 1-5 star ratings."""

    __tablename__ = "cms_care_compare_facility"
    __main_table__ = __tablename__
    __table_args__ = _table_args(
        PrimaryKeyConstraint("facility_type", "medicare_ccn"),
        CheckConstraint(
            "facility_type IN ('hospital', 'nursing_home', 'home_health', 'dialysis', 'asc')",
            name="cms_cc_facility_type_check",
        ),
        CheckConstraint("btrim(medicare_ccn) <> ''", name="cms_cc_facility_ccn_check"),
        CheckConstraint("btrim(facility_name) <> ''", name="cms_cc_facility_name_check"),
        CheckConstraint(
            "overall_star_rating IS NULL OR (overall_star_rating >= 1.0 AND overall_star_rating <= 5.0)",
            name="cms_cc_facility_overall_stars_check",
        ),
        CheckConstraint(
            "patient_experience_star_rating IS NULL OR "
            "(patient_experience_star_rating >= 1.0 AND patient_experience_star_rating <= 5.0)",
            name="cms_cc_facility_pt_exp_stars_check",
        ),
        CheckConstraint(
            "health_inspection_star_rating IS NULL OR "
            "(health_inspection_star_rating >= 1.0 AND health_inspection_star_rating <= 5.0)",
            name="cms_cc_facility_health_insp_stars_check",
        ),
        CheckConstraint(
            "staffing_star_rating IS NULL OR (staffing_star_rating >= 1.0 AND staffing_star_rating <= 5.0)",
            name="cms_cc_facility_staffing_stars_check",
        ),
        CheckConstraint(
            "quality_measure_star_rating IS NULL OR "
            "(quality_measure_star_rating >= 1.0 AND quality_measure_star_rating <= 5.0)",
            name="cms_cc_facility_qm_stars_check",
        ),
        CheckConstraint(
            "long_stay_qm_star_rating IS NULL OR (long_stay_qm_star_rating >= 1.0 AND long_stay_qm_star_rating <= 5.0)",
            name="cms_cc_facility_ls_qm_stars_check",
        ),
        CheckConstraint(
            "short_stay_qm_star_rating IS NULL OR "
            "(short_stay_qm_star_rating >= 1.0 AND short_stay_qm_star_rating <= 5.0)",
            name="cms_cc_facility_ss_qm_stars_check",
        ),
        CheckConstraint(
            "measures_total >= 0 AND measures_better >= 0 AND measures_same >= 0 AND measures_worse >= 0",
            name="cms_cc_facility_measure_counts_check",
        ),
        CheckConstraint(
            "jsonb_typeof(rating_details) = 'object'",
            name="cms_cc_facility_rating_details_check",
        ),
    )
    __my_index_elements__ = ["facility_type", "medicare_ccn"]
    __my_additional_indexes__ = [
        {"index_elements": ("medicare_ccn",), "name": "medicare_ccn"},
        {"index_elements": ("state", "facility_type", "overall_star_rating"), "name": "state_type_stars"},
        {"index_elements": ("zip_code", "facility_type"), "name": "zip_type"},
        {"index_elements": ("facility_type", "overall_star_rating"), "name": "type_stars"},
        {"index_elements": ("source_npi",), "name": "source_npi"},
    ]

    facility_type = Column(String(32), nullable=False)
    medicare_ccn = Column(String(32), nullable=False)
    source_npi = Column(BigInteger)
    facility_name = Column(String(256), nullable=False)
    address_line1 = Column(String(256))
    address_line2 = Column(String(256))
    city = Column(String(128))
    state = Column(String(2))
    zip_code = Column(String(16))
    county_name = Column(String(128))
    telephone_number = Column(String(32))
    latitude = Column(Float)
    longitude = Column(Float)
    facility_subtype = Column(String(128))
    ownership_type = Column(String(128))
    emergency_services = Column(Boolean)
    birthing_friendly = Column(Boolean)
    chain_name = Column(String(256))
    certified_beds = Column(Integer)
    overall_star_rating = Column(Numeric(3, 1))
    overall_rating_footnote = Column(String(64))
    patient_experience_star_rating = Column(Numeric(3, 1))
    health_inspection_star_rating = Column(Numeric(3, 1))
    staffing_star_rating = Column(Numeric(3, 1))
    quality_measure_star_rating = Column(Numeric(3, 1))
    long_stay_qm_star_rating = Column(Numeric(3, 1))
    short_stay_qm_star_rating = Column(Numeric(3, 1))
    measures_total = Column(Integer, nullable=False, server_default=text("0"))
    measures_better = Column(Integer, nullable=False, server_default=text("0"))
    measures_same = Column(Integer, nullable=False, server_default=text("0"))
    measures_worse = Column(Integer, nullable=False, server_default=text("0"))
    survey_completed_count = Column(Integer)
    survey_response_rate_pct = Column(Numeric(5, 2))
    survey_start_date = Column(Date)
    survey_end_date = Column(Date)
    rating_details = Column(JSONB, nullable=False, server_default=text("'{}'::jsonb"))
    source_dataset_id = Column(String(32), nullable=False)
    source_modified = Column(String(64))
    import_id = Column(String(32), nullable=False)
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))


class CMSCareCompareMeasure(Base, JSONOutputMixin):
    """Facility-level clinical outcomes, readmissions, outpatient, ASC, and survey measures."""

    __tablename__ = "cms_care_compare_measure"
    __main_table__ = __tablename__
    __table_args__ = _table_args(
        PrimaryKeyConstraint("facility_type", "medicare_ccn", "measure_domain", "measure_id"),
        CheckConstraint(
            "facility_type IN ('hospital', 'nursing_home', 'home_health', 'dialysis', 'asc')",
            name="cms_cc_measure_facility_type_check",
        ),
        CheckConstraint(
            "measure_domain IN ("
            "'complications_deaths', 'unplanned_visits', 'timely_effective', "
            "'outpatient_imaging', 'asc_quality', 'patient_experience', "
            "'home_health_outcomes', 'dialysis_outcomes')",
            name="cms_cc_measure_domain_check",
        ),
        CheckConstraint(
            "performance_tier IN ('better', 'same', 'worse', 'unavailable')",
            name="cms_cc_measure_perf_tier_check",
        ),
        CheckConstraint("btrim(medicare_ccn) <> ''", name="cms_cc_measure_ccn_check"),
        CheckConstraint("btrim(measure_id) <> ''", name="cms_cc_measure_id_check"),
        CheckConstraint("btrim(measure_name) <> ''", name="cms_cc_measure_name_check"),
        CheckConstraint(
            "star_rating IS NULL OR (star_rating >= 1.0 AND star_rating <= 5.0)",
            name="cms_cc_measure_star_rating_check",
        ),
    )
    __my_index_elements__ = ["facility_type", "medicare_ccn", "measure_domain", "measure_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("measure_id", "performance_tier"), "name": "measure_tier"},
        {"index_elements": ("condition_group", "facility_type", "medicare_ccn"), "name": "condition_facility"},
        {"index_elements": ("facility_type", "medicare_ccn", "measure_domain"), "name": "facility_domain"},
    ]

    facility_type = Column(String(32), nullable=False)
    medicare_ccn = Column(String(32), nullable=False)
    measure_domain = Column(String(32), nullable=False)
    measure_id = Column(String(64), nullable=False)
    measure_name = Column(String(512), nullable=False)
    condition_group = Column(String(64))
    source_condition = Column(String(128))
    compared_to_national = Column(String(128))
    performance_tier = Column(String(16), nullable=False, server_default=text("'unavailable'"))
    score_numeric = Column(Float)
    score_text = Column(String(128))
    star_rating = Column(Numeric(3, 1))
    denominator = Column(Integer)
    lower_estimate = Column(Float)
    higher_estimate = Column(Float)
    patient_count = Column(Integer)
    patients_returned = Column(Integer)
    footnote = Column(String(128))
    start_date = Column(Date)
    end_date = Column(Date)
    reporting_year = Column(Integer)
    source_dataset_id = Column(String(32), nullable=False)
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))


class CMSCareCompareNPILink(Base, JSONOutputMixin):
    """Materialized Medicare CCN to Type-2 NPI bridge with match provenance."""

    __tablename__ = "cms_care_compare_npi_link"
    __main_table__ = __tablename__
    __table_args__ = _table_args(
        PrimaryKeyConstraint("facility_type", "medicare_ccn", "npi"),
        CheckConstraint(
            "facility_type IN ('hospital', 'nursing_home', 'home_health', 'dialysis', 'asc')",
            name="cms_cc_npi_link_type_check",
        ),
        CheckConstraint("btrim(medicare_ccn) <> ''", name="cms_cc_npi_link_ccn_check"),
        CheckConstraint("npi > 0", name="cms_cc_npi_link_npi_check"),
        CheckConstraint("btrim(match_method) <> ''", name="cms_cc_npi_link_method_check"),
        CheckConstraint(
            "match_confidence >= 0.0 AND match_confidence <= 1.0",
            name="cms_cc_npi_link_confidence_check",
        ),
        CheckConstraint(
            "jsonb_typeof(evidence) = 'object'",
            name="cms_cc_npi_link_evidence_check",
        ),
    )
    __my_index_elements__ = ["facility_type", "medicare_ccn", "npi"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi", "facility_type"), "name": "npi_type"},
        {"index_elements": ("medicare_ccn", "is_primary"), "name": "ccn_primary"},
    ]

    facility_type = Column(String(32), nullable=False)
    medicare_ccn = Column(String(32), nullable=False)
    npi = Column(BigInteger, nullable=False)
    match_method = Column(String(64), nullable=False)
    match_confidence = Column(Float, nullable=False)
    is_primary = Column(Boolean, nullable=False, server_default=text("false"))
    evidence = Column(JSONB, nullable=False, server_default=text("'{}'::jsonb"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))


class CMSCareCompareHospitalPriceLink(Base, JSONOutputMixin):
    """Materialized bridge from hospital_price_hospital.hospital_id to CMS Care Compare CCN."""

    __tablename__ = "cms_care_compare_hospital_price_link"
    __main_table__ = __tablename__
    __table_args__ = _table_args(
        PrimaryKeyConstraint("hospital_id", "medicare_ccn"),
        CheckConstraint("btrim(hospital_id) <> ''", name="cms_cc_hp_link_hospital_id_check"),
        CheckConstraint("btrim(medicare_ccn) <> ''", name="cms_cc_hp_link_ccn_check"),
        CheckConstraint(
            "facility_type IN ('hospital', 'asc')",
            name="cms_cc_hp_link_type_check",
        ),
        CheckConstraint("btrim(match_method) <> ''", name="cms_cc_hp_link_method_check"),
        CheckConstraint(
            "match_confidence >= 0.0 AND match_confidence <= 1.0",
            name="cms_cc_hp_link_confidence_check",
        ),
        CheckConstraint(
            "jsonb_typeof(evidence) = 'object'",
            name="cms_cc_hp_link_evidence_check",
        ),
    )
    __my_index_elements__ = ["hospital_id", "medicare_ccn"]
    __my_additional_indexes__ = [
        {"index_elements": ("hospital_id", "is_primary"), "name": "hospital_primary"},
        {"index_elements": ("medicare_ccn", "hospital_id"), "name": "ccn_hospital"},
    ]

    hospital_id = Column(String(64), nullable=False)
    medicare_ccn = Column(String(32), nullable=False)
    facility_type = Column(String(32), nullable=False, server_default=text("'hospital'"))
    match_method = Column(String(64), nullable=False)
    match_confidence = Column(Float, nullable=False)
    is_primary = Column(Boolean, nullable=False, server_default=text("true"))
    matched_npi = Column(BigInteger)
    evidence = Column(JSONB, nullable=False, server_default=text("'{}'::jsonb"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))

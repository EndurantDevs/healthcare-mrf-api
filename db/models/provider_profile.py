# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Source-neutral provider profile facts and materialized public projections."""

from __future__ import annotations

from sqlalchemy import (
    JSON,
    TEXT,
    TIMESTAMP,
    BigInteger,
    Boolean,
    Column,
    Index,
    Integer,
    PrimaryKeyConstraint,
    String,
    UniqueConstraint,
)

from db.connection import Base
from db.json_mixin import JSONOutputMixin
from db.schema import resolve_target_schema

__all__ = (
    "CMSDoctorEducation",
    "CMSDoctorGroupSite",
    "ProviderProfileArtifact",
    "ProviderProfileFact",
    "ProviderProfileImportRun",
    "ProviderProfileProjection",
    "ProviderProfileSourceRecord",
    "ProviderProfileSourcePublication",
    "ProviderProfileSourcePin",
)

_SCHEMA = resolve_target_schema(should_check_mismatch=False)


class CMSDoctorEducation(Base, JSONOutputMixin):
    """Distinct education assertions from one published CMS source file."""

    __runtime_schema_sync__ = False
    __tablename__ = "cms_doctor_education"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi", "education_key"),
        {
            "schema": resolve_target_schema(use_legacy_env=False, should_check_mismatch=False),
            "extend_existing": True,
            "info": {"managed_immutable_storage": True},
        },
    )
    __my_index_elements__ = ["npi", "education_key"]

    npi = Column(BigInteger, nullable=False)
    education_key = Column(String(64), nullable=False)
    medical_school = Column(TEXT)
    graduation_year = Column(Integer)
    generation_id = Column(String(64), nullable=False)
    source_json = Column(JSON, nullable=False)
    imported_at = Column(TIMESTAMP, nullable=False)


class CMSDoctorGroupSite(Base, JSONOutputMixin):
    """One source row at clinician, enrollment, group, and site grain."""

    __runtime_schema_sync__ = False
    __tablename__ = "cms_doctor_group_site"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("row_number"),
        {
            "schema": resolve_target_schema(use_legacy_env=False, should_check_mismatch=False),
            "extend_existing": True,
            "info": {"managed_immutable_storage": True},
        },
    )
    __my_additional_indexes__ = [
        {"index_elements": ("npi",), "name": "npi"},
        {"index_elements": ("org_pac_id",), "name": "org"},
        {"index_elements": ("adrs_id",), "name": "adrs"},
    ]

    row_number = Column(BigInteger, nullable=False, autoincrement=False)
    npi = Column(BigInteger, nullable=False)
    ind_enrl_id = Column(String(64))
    org_pac_id = Column(String(64))
    adrs_id = Column(TEXT)
    facility_name = Column(TEXT)
    num_org_mem = Column(Integer)
    address_checksum = Column(BigInteger)
    generation_id = Column(String(64), nullable=False)
    source_json = Column(JSON, nullable=False)
    observed_at = Column(TIMESTAMP, nullable=False)
    membership_start_at = Column(TIMESTAMP)
    membership_end_at = Column(TIMESTAMP)


class ProviderProfileImportRun(Base, JSONOutputMixin):
    __tablename__ = "provider_profile_import_run"
    __table_args__ = (
        PrimaryKeyConstraint("run_id"),
        {"schema": _SCHEMA, "extend_existing": True},
    )

    run_id = Column(String(64), nullable=False)
    source_key = Column(String(96), nullable=False)
    jurisdiction = Column(String(16), nullable=False)
    schema_version = Column(String(32), nullable=False)
    status = Column(String(32), nullable=False)
    source_manifest = Column(JSON)
    metrics = Column(JSON)
    error = Column(JSON)
    started_at = Column(TIMESTAMP)
    finished_at = Column(TIMESTAMP)


class ProviderProfileSourcePublication(Base, JSONOutputMixin):
    """Publish an additional source without replacing Florida's projection."""

    __tablename__ = "provider_profile_source_publication"
    __table_args__ = (
        PrimaryKeyConstraint("source_key"),
        {"schema": _SCHEMA, "extend_existing": True},
    )

    source_key = Column(String(96), nullable=False)
    current_run_id = Column(String(64), nullable=False)
    previous_run_id = Column(String(64))
    published_at = Column(TIMESTAMP, nullable=False)


class ProviderProfileSourcePin(Base, JSONOutputMixin):
    """Local archive/activation authority; never part of the portable result."""

    __tablename__ = "provider_profile_source_pin"
    __table_args__ = (
        PrimaryKeyConstraint("pin_id", "run_id"),
        Index("provider_profile_source_pin_run_idx", "run_id"),
        {"schema": _SCHEMA, "extend_existing": True},
    )

    pin_id = Column(String(36), nullable=False)
    source_key = Column(String(96), nullable=False)
    run_id = Column(String(64), nullable=False)
    purpose = Column(String(16), nullable=False)
    authority_json = Column(JSON, nullable=False)


class ProviderProfileArtifact(Base, JSONOutputMixin):
    __tablename__ = "provider_profile_artifact"
    __table_args__ = (
        PrimaryKeyConstraint("artifact_id"),
        UniqueConstraint("run_id", "source_key", name="provider_profile_artifact_run_source_uq"),
        {"schema": _SCHEMA, "extend_existing": True},
    )

    artifact_id = Column(String(64), nullable=False)
    run_id = Column(String(64), nullable=False)
    source_key = Column(String(96), nullable=False)
    file_name = Column(String(256), nullable=False)
    source_url = Column(TEXT, nullable=False)
    category = Column(String(64), nullable=False)
    content_sha256 = Column(String(64), nullable=False)
    content_bytes = Column(BigInteger, nullable=False)
    header = Column(JSON)
    downloaded_at = Column(TIMESTAMP)
    metadata_json = Column(JSON)


class ProviderProfileSourceRecord(Base, JSONOutputMixin):
    __tablename__ = "provider_profile_source_record"
    __table_args__ = (
        PrimaryKeyConstraint("record_id"),
        UniqueConstraint(
            "run_id",
            "source_key",
            "source_record_key",
            name="provider_profile_source_record_run_key_uq",
        ),
        Index(
            "provider_profile_source_record_npi_idx",
            "matched_npi",
            "match_status",
        ),
        {"schema": _SCHEMA, "extend_existing": True},
    )

    record_id = Column(String(64), nullable=False)
    run_id = Column(String(64), nullable=False)
    artifact_id = Column(String(64), nullable=False)
    source_key = Column(String(96), nullable=False)
    source_record_key = Column(String(256), nullable=False)
    profession_code = Column(String(32))
    license_id = Column(String(64))
    license_number = Column(String(96))
    raw_payload = Column(JSON, nullable=False)
    normalized_payload = Column(JSON)
    matched_npi = Column(BigInteger)
    match_status = Column(String(32), nullable=False, default="unmatched")
    match_evidence = Column(JSON)
    row_number = Column(Integer)


class ProviderProfileFact(Base, JSONOutputMixin):
    __tablename__ = "provider_profile_fact"
    __table_args__ = (
        PrimaryKeyConstraint("fact_id"),
        Index("provider_profile_fact_npi_category_idx", "npi", "category"),
        Index("provider_profile_fact_run_npi_idx", "run_id", "npi"),
        Index(
            "provider_profile_fact_logical_key_idx",
            "logical_fact_key",
            "npi",
        ),
        {"schema": _SCHEMA, "extend_existing": True},
    )

    fact_id = Column(String(64), nullable=False)
    run_id = Column(String(64), nullable=False)
    npi = Column(BigInteger)
    source_record_id = Column(String(64), nullable=False)
    logical_fact_key = Column(String(64), nullable=False)
    category = Column(String(64), nullable=False)
    fact_type = Column(String(96), nullable=False)
    display = Column(TEXT, nullable=False)
    value_json = Column(JSON, nullable=False)
    availability = Column(String(32), nullable=False, default="available")
    assertion_type = Column(String(32), nullable=False)
    verification_status = Column(String(32), nullable=False)
    effective_start = Column(String(32))
    effective_end = Column(String(32))
    source_json = Column(JSON, nullable=False)
    sensitive = Column(Boolean, nullable=False, default=False)
    public_default = Column(Boolean, nullable=False, default=True)
    published_at = Column(TIMESTAMP)


class ProviderProfileProjection(Base, JSONOutputMixin):
    __tablename__ = "provider_profile_projection"
    __table_args__ = (
        PrimaryKeyConstraint("npi"),
        {"schema": _SCHEMA, "extend_existing": True},
    )

    npi = Column(BigInteger, nullable=False, autoincrement=False)
    generation_id = Column(String(64), nullable=False)
    schema_version = Column(String(32), nullable=False)
    profile_json = Column(JSON, nullable=False)
    evidence_json = Column(JSON)
    source_keys = Column(JSON, nullable=False)
    published_at = Column(TIMESTAMP, nullable=False)

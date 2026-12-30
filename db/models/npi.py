# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for NPI providers, NUCC taxonomy, provider enrollments, and enrichment summaries."""

import os

from sqlalchemy import (
    ARRAY,
    DATE,
    TEXT,
    TIMESTAMP,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Integer,
    PrimaryKeyConstraint,
    String,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import declared_attr

from db.connection import Base
from db.json_mixin import JSONOutputMixin
from db.models.schema_helpers import move_address_key_column_to_end

__all__ = (
    "NAME_SEARCH_VECTOR",
    "NAME_SEARCH_VECTOR_WITH_OP",
    "NPIData",
    "NPIDataTaxonomy",
    "NPIDataOtherIdentifier",
    "NPIDataTaxonomyGroup",
    "NUCCTaxonomy",
    "NPIPhoneStaffing",
    "ProviderEnrollmentBase",
    "ProviderEnrollmentFFS",
    "ProviderEnrollmentFFSLinkedBase",
    "ProviderEnrollmentFFSAdditionalNPI",
    "ProviderEnrollmentFFSAddress",
    "ProviderEnrollmentFFSSecondarySpecialty",
    "ProviderEnrollmentFFSReassignment",
    "ProviderEnrollmentHospital",
    "ProviderEnrollmentHomeHealthAgency",
    "ProviderEnrollmentHospice",
    "ProviderEnrollmentFQHC",
    "ProviderEnrollmentRHC",
    "ProviderEnrollmentSNF",
    "ProviderEnrichmentSummary",
)


NAME_SEARCH_VECTOR = (
    "LOWER("
    "COALESCE(provider_first_name,'') || ' ' || "
    "COALESCE(provider_last_name,'') || ' ' || "
    "COALESCE(provider_organization_name,'') || ' ' || "
    "COALESCE(provider_other_organization_name,'') || ' ' || "
    "COALESCE(do_business_as_text,'')"
    ")"
)

NAME_SEARCH_VECTOR_WITH_OP = f"{NAME_SEARCH_VECTOR} gin_trgm_ops"


class NPIData(Base, JSONOutputMixin):
    __tablename__ = "npi"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi"]
    __my_additional_indexes__ = [
        {
            "index_elements": (NAME_SEARCH_VECTOR_WITH_OP,),
            "using": "gin",
            "name": "name_search_trgm",
        },
        {
            "index_elements": (
                "LOWER(COALESCE(provider_organization_name,'') || ' ' || "
                "COALESCE(provider_other_organization_name,'') || ' ' || "
                "COALESCE(do_business_as_text,'')) gin_trgm_ops",
            ),
            "using": "gin",
            "name": "organization_search_trgm",
        },
        {
            "index_elements": ("LOWER(COALESCE(provider_first_name,'')) gin_trgm_ops",),
            "using": "gin",
            "name": "first_name_trgm",
        },
        {
            "index_elements": ("LOWER(COALESCE(provider_last_name,'')) gin_trgm_ops",),
            "using": "gin",
            "name": "last_name_trgm",
        },
        {
            "index_elements": ("entity_type_code",),
            "name": "entity_type_code",
        },
        {
            "index_elements": ("search_taxonomy_codes",),
            "using": "gin",
            "name": "search_taxonomy_codes",
        },
        {
            "index_elements": ("npi", "provider_sex_code"),
            "where": "provider_sex_code IS NOT NULL",
            "name": "npi_idx_npi_provider_sex_code",
        },
    ]
    npi = Column(BigInteger, primary_key=True)
    employer_identification_number = Column(String)
    entity_type_code = Column(Integer)
    replacement_npi = Column(BigInteger)
    provider_organization_name = Column(String)
    provider_last_name = Column(String)
    provider_first_name = Column(String)
    provider_middle_name = Column(String)
    provider_name_prefix_text = Column(String)
    provider_name_suffix_text = Column(String)
    provider_sex_code = Column(String)
    provider_credential_text = Column(String)
    provider_other_organization_name = Column(String)
    provider_other_organization_name_type_code = Column(String)
    provider_other_last_name = Column(String)
    provider_other_first_name = Column(String)
    provider_other_middle_name = Column(String)
    provider_other_name_prefix_text = Column(String)
    provider_other_name_suffix_text = Column(String)
    provider_other_credential_text = Column(String)
    provider_other_last_name_type_code = Column(String)
    provider_enumeration_date = Column(DATE)
    last_update_date = Column(DATE)
    npi_deactivation_reason_code = Column(String)
    npi_deactivation_date = Column(DATE)
    npi_reactivation_date = Column(DATE)
    authorized_official_last_name = Column(String)
    authorized_official_first_name = Column(String)
    authorized_official_middle_name = Column(String)
    authorized_official_title_or_position = Column(String)
    authorized_official_telephone_number = Column(String)
    is_sole_proprietor = Column(String)
    is_organization_subpart = Column(String)
    parent_organization_lbn = Column(String)
    parent_organization_tin = Column(String)
    authorized_official_name_prefix_text = Column(String)
    authorized_official_name_suffix_text = Column(String)
    authorized_official_credential_text = Column(String)
    certification_date = Column(DATE)
    search_taxonomy_codes = Column(
        ARRAY(String),
        nullable=False,
        server_default=text("ARRAY[]::varchar[]"),
        default=list,
    )
    do_business_as = Column(
        ARRAY(String),
        nullable=False,
        server_default=text("ARRAY[]::varchar[]"),
        default=list,
    )
    do_business_as_text = Column(String, nullable=False, server_default=text("''"), default="")


class NPIDataTaxonomy(Base, JSONOutputMixin):
    __tablename__ = "npi_taxonomy"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi", "checksum"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "checksum"]
    __my_additional_indexes__ = [
        {"index_elements": ("healthcare_provider_taxonomy_code", "npi")},
        {
            "index_elements": ("npi", "healthcare_provider_taxonomy_code"),
            "name": "npi_taxonomy_npi_code_primary_idx",
            "where": "UPPER(COALESCE(healthcare_provider_primary_taxonomy_switch, '')) = 'Y'",
        },
    ]

    npi = Column(BigInteger)
    checksum = Column(Integer)
    healthcare_provider_taxonomy_code = Column(String)
    provider_license_number = Column(String)
    provider_license_number_state_code = Column(String)
    healthcare_provider_primary_taxonomy_switch = Column(String)


class NPIDataOtherIdentifier(Base, JSONOutputMixin):
    __tablename__ = "npi_other_identifier"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi", "checksum"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "checksum"]

    npi = Column(BigInteger, primary_key=True)
    checksum = Column(Integer, primary_key=True)
    other_provider_identifier = Column(String)
    other_provider_identifier_type_code = Column(String)
    other_provider_identifier_state = Column(String)
    other_provider_identifier_issuer = Column(String)


class NPIDataTaxonomyGroup(Base, JSONOutputMixin):
    __tablename__ = "npi_taxonomy_group"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi", "checksum"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "checksum"]

    npi = Column(BigInteger)
    checksum = Column(Integer)
    healthcare_provider_taxonomy_group = Column(String)


class NUCCTaxonomy(Base, JSONOutputMixin):
    __tablename__ = "nucc_taxonomy"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["code"]
    __my_additional_indexes__ = [
        {"index_elements": ("int_code",)},
        {"index_elements": ("display_name",)},
        {"index_elements": ("classification", "section"), "using": "gin"},
    ]

    int_code = Column(Integer)
    code = Column(String)
    grouping = Column(String)
    classification = Column(String)
    specialization = Column(String)
    definition = Column(TEXT)
    notes = Column(TEXT)
    display_name = Column(String)
    section = Column(String)


class NPIPhoneStaffing(Base, JSONOutputMixin):
    __tablename__ = "npi_phone_staffing"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("state_name", "telephone_number"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["state_name", "telephone_number"]

    state_name = Column(String, primary_key=True)
    telephone_number = Column(String, primary_key=True)
    pharmacist_count = Column(Integer, nullable=False, server_default="0")
    updated_at = Column(TIMESTAMP)


class ProviderEnrollmentBase(Base, JSONOutputMixin):
    __abstract__ = True

    @declared_attr
    def __table_args__(cls):
        return (
            PrimaryKeyConstraint("record_hash"),
            {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
        )

    __my_index_elements__ = ["record_hash"]
    __my_initial_indexes__ = []
    __my_additional_indexes__ = [
        {"index_elements": ("npi", "reporting_year"), "name": "npi_year"},
        {"index_elements": ("state", "reporting_year"), "name": "state_year"},
        {"index_elements": ("provider_type_code", "reporting_year"), "name": "provider_type_year"},
        {"index_elements": ("ccn",), "name": "ccn"},
        {"index_elements": ("enrollment_id",), "name": "enrollment_id"},
    ]

    record_hash = Column(Integer, nullable=False)
    npi = Column(BigInteger, nullable=False)
    reporting_period_start = Column(DATE)
    reporting_period_end = Column(DATE)
    reporting_year = Column(Integer)
    enrollment_id = Column(String(64))
    enrollment_state = Column(String(2))
    provider_type_code = Column(String(32))
    provider_type_text = Column(String)
    multiple_npi_flag = Column(String(16))
    ccn = Column(String(32))
    associate_id = Column(String(64))
    organization_name = Column(String)
    doing_business_as_name = Column(String)
    incorporation_date = Column(DATE)
    incorporation_state = Column(String(2))
    organization_type_structure = Column(String)
    organization_other_type_text = Column(String)
    proprietary_nonprofit = Column(String(64))
    address_line_1 = Column(String)
    address_line_2 = Column(String)
    city = Column(String)
    state = Column(String(2))
    zip_code = Column(String(12))
    source_dataset_title = Column(String(255))
    source_distribution_title = Column(String(255))
    source_url = Column(String)
    source_modified = Column(DateTime)
    source_temporal = Column(String(64))
    imported_at = Column(DateTime)


class ProviderEnrollmentFFS(ProviderEnrollmentBase):
    __tablename__ = "provider_enrollment_ffs"
    __main_table__ = __tablename__
    __my_additional_indexes__ = ProviderEnrollmentBase.__my_additional_indexes__ + [
        {"index_elements": ("pecos_asct_cntl_id",), "name": "pecos_asct_cntl_id"},
        {"index_elements": ("address_key",), "name": "address_key"},
    ]

    pecos_asct_cntl_id = Column(String(64))
    first_name = Column(String)
    middle_name = Column(String)
    last_name = Column(String)
    org_name = Column(String)
    address_key = Column(PG_UUID(as_uuid=True))


class ProviderEnrollmentFFSLinkedBase(Base, JSONOutputMixin):
    __abstract__ = True

    @declared_attr
    def __table_args__(cls):
        return (
            PrimaryKeyConstraint("record_hash"),
            {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
        )

    __my_index_elements__ = ["record_hash"]
    __my_initial_indexes__ = []
    __my_additional_indexes__ = [
        {"index_elements": ("enrollment_id",), "name": "enrollment_id"},
        {"index_elements": ("reporting_year", "enrollment_id"), "name": "year_enrollment"},
    ]

    record_hash = Column(Integer, nullable=False)
    enrollment_id = Column(String(64), nullable=False)
    reporting_period_start = Column(DATE)
    reporting_period_end = Column(DATE)
    reporting_year = Column(Integer)
    source_dataset_title = Column(String(255))
    source_distribution_title = Column(String(255))
    source_url = Column(String)
    source_modified = Column(DateTime)
    source_temporal = Column(String(64))
    imported_at = Column(DateTime)


class ProviderEnrollmentFFSAdditionalNPI(ProviderEnrollmentFFSLinkedBase):
    __tablename__ = "provider_enrollment_ffs_additional_npi"
    __main_table__ = __tablename__
    __my_additional_indexes__ = ProviderEnrollmentFFSLinkedBase.__my_additional_indexes__ + [
        {"index_elements": ("additional_npi",), "name": "additional_npi"},
    ]

    additional_npi = Column(BigInteger, nullable=False)


class ProviderEnrollmentFFSAddress(ProviderEnrollmentFFSLinkedBase):
    __tablename__ = "provider_enrollment_ffs_address"
    __main_table__ = __tablename__
    __my_additional_indexes__ = ProviderEnrollmentFFSLinkedBase.__my_additional_indexes__ + [
        {"index_elements": ("state", "zip_code"), "name": "state_zip"},
        {"index_elements": ("zip_code",), "name": "zip_code"},
        {"index_elements": ("address_key",), "name": "address_key"},
    ]

    city = Column(String)
    state = Column(String(2))
    zip_code = Column(String(12))
    address_key = Column(PG_UUID(as_uuid=True))


class ProviderEnrollmentFFSSecondarySpecialty(ProviderEnrollmentFFSLinkedBase):
    __tablename__ = "provider_enrollment_ffs_secondary_specialty"
    __main_table__ = __tablename__
    __my_additional_indexes__ = ProviderEnrollmentFFSLinkedBase.__my_additional_indexes__ + [
        {"index_elements": ("provider_type_code",), "name": "provider_type_code"},
    ]

    provider_type_code = Column(String(32), nullable=False)
    provider_type_text = Column(String)


class ProviderEnrollmentFFSReassignment(Base, JSONOutputMixin):
    __tablename__ = "provider_enrollment_ffs_reassignment"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("record_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["record_hash"]
    __my_initial_indexes__ = []
    __my_additional_indexes__ = [
        {"index_elements": ("reassigning_enrollment_id",), "name": "reassigning_enrollment_id"},
        {"index_elements": ("receiving_enrollment_id",), "name": "receiving_enrollment_id"},
        {"index_elements": ("reporting_year", "reassigning_enrollment_id"), "name": "year_reassigning"},
        {"index_elements": ("reporting_year", "receiving_enrollment_id"), "name": "year_receiving"},
    ]

    record_hash = Column(Integer, nullable=False)
    reassigning_enrollment_id = Column(String(64), nullable=False)
    receiving_enrollment_id = Column(String(64), nullable=False)
    reporting_period_start = Column(DATE)
    reporting_period_end = Column(DATE)
    reporting_year = Column(Integer)
    source_dataset_title = Column(String(255))
    source_distribution_title = Column(String(255))
    source_url = Column(String)
    source_modified = Column(DateTime)
    source_temporal = Column(String(64))
    imported_at = Column(DateTime)


class ProviderEnrollmentHospital(ProviderEnrollmentBase):
    __tablename__ = "provider_enrollment_hospital"
    __main_table__ = __tablename__

    practice_location_type = Column(String(128))
    location_other_type_text = Column(String)
    subgroup_general = Column(String(32))
    subgroup_acute_care = Column(String(32))
    subgroup_alcohol_drug = Column(String(32))
    subgroup_childrens = Column(String(32))
    subgroup_long_term = Column(String(32))
    subgroup_psychiatric = Column(String(32))
    subgroup_rehabilitation = Column(String(32))
    subgroup_short_term = Column(String(32))
    subgroup_swing_bed_approved = Column(String(32))
    subgroup_psychiatric_unit = Column(String(32))
    subgroup_rehabilitation_unit = Column(String(32))
    subgroup_specialty_hospital = Column(String(32))
    subgroup_other = Column(String(32))
    subgroup_other_text = Column(String)
    reh_conversion_flag = Column(String(32))
    reh_conversion_date = Column(DATE)
    cah_or_hospital_ccn = Column(String(32))


class ProviderEnrollmentHomeHealthAgency(ProviderEnrollmentBase):
    __tablename__ = "provider_enrollment_hha"
    __main_table__ = __tablename__

    practice_location_type = Column(String(128))
    location_other_type_text = Column(String)


class ProviderEnrollmentHospice(ProviderEnrollmentBase):
    __tablename__ = "provider_enrollment_hospice"
    __main_table__ = __tablename__


class ProviderEnrollmentFQHC(ProviderEnrollmentBase):
    __tablename__ = "provider_enrollment_fqhc"
    __main_table__ = __tablename__

    telephone_number = Column(String(32))


class ProviderEnrollmentRHC(ProviderEnrollmentBase):
    __tablename__ = "provider_enrollment_rhc"
    __main_table__ = __tablename__

    telephone_number = Column(String(32))


class ProviderEnrollmentSNF(ProviderEnrollmentBase):
    __tablename__ = "provider_enrollment_snf"
    __main_table__ = __tablename__

    nursing_home_provider_name = Column(String)
    affiliation_entity_name = Column(String)
    affiliation_entity_id = Column(String(64))


class ProviderEnrichmentSummary(Base, JSONOutputMixin):
    __tablename__ = "provider_enrichment_summary"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi"]
    __my_initial_indexes__ = [
        {"index_elements": ("latest_reporting_year",)},
        {"index_elements": ("status",)},
    ]
    __my_additional_indexes__ = [
        {"index_elements": ("primary_state", "latest_reporting_year"), "name": "state_year"},
        {"index_elements": ("has_any_enrollment", "latest_reporting_year"), "name": "has_any_year"},
        {"index_elements": ("has_medicare_claims", "latest_reporting_year"), "name": "has_claims_year"},
        {"index_elements": ("has_ffs_enrollment",), "name": "has_ffs"},
        {"index_elements": ("has_hospital_enrollment",), "name": "has_hospital"},
        {"index_elements": ("has_hha_enrollment",), "name": "has_hha"},
        {"index_elements": ("has_hospice_enrollment",), "name": "has_hospice"},
        {"index_elements": ("has_fqhc_enrollment",), "name": "has_fqhc"},
        {"index_elements": ("has_rhc_enrollment",), "name": "has_rhc"},
        {"index_elements": ("has_snf_enrollment",), "name": "has_snf"},
        {"index_elements": ("dataset_keys",), "using": "gin", "name": "dataset_keys_gin"},
        {"index_elements": ("states",), "using": "gin", "name": "states_gin"},
        {"index_elements": ("provider_type_codes",), "using": "gin", "name": "provider_type_codes_gin"},
    ]

    npi = Column(BigInteger, nullable=False)
    latest_reporting_year = Column(Integer)
    has_any_enrollment = Column(Boolean)
    has_ffs_enrollment = Column(Boolean)
    has_hospital_enrollment = Column(Boolean)
    has_hha_enrollment = Column(Boolean)
    has_hospice_enrollment = Column(Boolean)
    has_fqhc_enrollment = Column(Boolean)
    has_rhc_enrollment = Column(Boolean)
    has_snf_enrollment = Column(Boolean)
    has_medicare_claims = Column(Boolean)
    medicare_claim_year_min = Column(Integer)
    medicare_claim_year_max = Column(Integer)
    medicare_claim_rows = Column(Integer)
    total_enrollment_rows = Column(Integer)
    dataset_keys = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    states = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    provider_type_codes = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    provider_type_texts = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    ffs_enrollment_ids = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    ffs_pecos_asct_cntl_ids = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    ffs_secondary_provider_type_codes = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    ffs_secondary_provider_type_texts = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    ffs_practice_zip_codes = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    ffs_practice_cities = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    ffs_practice_states = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    ffs_related_npis = Column(ARRAY(BigInteger), nullable=False, server_default=text("ARRAY[]::bigint[]"))
    ffs_related_npi_count = Column(Integer)
    ffs_reassignment_in_count = Column(Integer)
    ffs_reassignment_out_count = Column(Integer)
    primary_state = Column(String(2))
    primary_provider_type_code = Column(String(32))
    primary_provider_type_text = Column(String)
    status = Column(String(32))
    nppes_unmapped_field_count = Column(Integer)
    nppes_medical_school_fields = Column(ARRAY(String), nullable=False, server_default=text("ARRAY[]::varchar[]"))
    updated_at = Column(DateTime)


for _address_key_model in (
    ProviderEnrollmentFFS,
    ProviderEnrollmentFFSAddress,
):
    move_address_key_column_to_end(_address_key_model)

del _address_key_model

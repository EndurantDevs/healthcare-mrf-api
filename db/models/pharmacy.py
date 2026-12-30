# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for Part D pharmacy activity, medication costs, and pharmacy licenses."""

import os

from sqlalchemy import (
    ARRAY,
    DATE,
    JSON,
    TEXT,
    TIMESTAMP,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    PrimaryKeyConstraint,
    String,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID

from db.connection import Base
from db.json_mixin import JSONOutputMixin
from db.models.schema_helpers import move_address_key_column_to_end

__all__ = (
    "PartDPharmacyActivity",
    "PartDMedicationCost",
    "PartDPharmacyActivityStage",
    "PartDMedicationCostStage",
    "PharmacyLicenseImportRun",
    "PharmacyLicenseSnapshot",
    "PharmacyLicenseStateCoverage",
    "PharmacyLicenseRecordStage",
    "PharmacyLicenseRecord",
    "PharmacyLicenseRecordHistory",
    "PharmacyEconomicsSummary",
)


class PartDPharmacyActivity(Base, JSONOutputMixin):
    __tablename__ = "partd_pharmacy_activity_v2"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("canonical_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["canonical_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("snapshot_id",), "name": "partd_pharm_act_v2_snapshot_idx"},
        {"index_elements": ("zip_code",), "name": "partd_pharm_act_v2_zip_idx"},
        {"index_elements": ("address_key",), "name": "partd_pharm_act_v2_address_key_idx"},
        {"index_elements": ("zip_code", "medicare_active", "npi"), "name": "partd_pharm_act_v2_zip_active_npi_idx"},
        {"index_elements": ("npi", "effective_from", "effective_to"), "name": "partd_pharm_act_v2_npi_effective_idx"},
        {"index_elements": ("npi", "medicare_active"), "name": "partd_pharm_act_v2_npi_active_idx"},
        {"index_elements": ("year",), "name": "partd_pharm_act_v2_year_idx"},
        {"index_elements": ("plan_ids",), "using": "gin", "name": "partd_pharm_act_v2_plan_ids_gin_idx"},
        {
            "index_elements": ("npi", "effective_from DESC", "effective_to"),
            "where": "medicare_active IS TRUE",
            "name": "partd_pharm_act_v2_npi_active_effective_idx",
        },
    ]

    canonical_id = Column(String(64), nullable=False)
    snapshot_id = Column(String(128), nullable=False)
    npi = Column(BigInteger, nullable=False)
    year = Column(Integer)
    medicare_active = Column(Boolean, nullable=False, default=True)
    pharmacy_name = Column(String(256))
    address_line1 = Column(String(256))
    address_line2 = Column(String(256))
    city = Column(String(128))
    state = Column(String(2))
    zip_code = Column(String(16))
    address_observed_in_source = Column(Boolean, nullable=False, default=False)
    pharmacy_type = Column(String(64))
    mail_order = Column(Boolean)
    dispensing_fee_brand_30 = Column(Float)
    dispensing_fee_brand_60 = Column(Float)
    dispensing_fee_brand_90 = Column(Float)
    dispensing_fee_generic_30 = Column(Float)
    dispensing_fee_generic_60 = Column(Float)
    dispensing_fee_generic_90 = Column(Float)
    dispensing_fee_selected_drug_30 = Column(Float)
    dispensing_fee_selected_drug_60 = Column(Float)
    dispensing_fee_selected_drug_90 = Column(Float)
    effective_from = Column(DATE, nullable=False)
    effective_to = Column(DATE)
    source_type = Column(String(16), nullable=False)
    plan_ids = Column(ARRAY(String), nullable=False)
    address_key = Column(PG_UUID(as_uuid=True))


class PartDMedicationCost(Base, JSONOutputMixin):
    __tablename__ = "partd_medication_cost_v2"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("canonical_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["canonical_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("snapshot_id",), "name": "partd_med_cost_v2_snapshot_idx"},
        {
            "index_elements": ("code_system", "code", "year", "effective_from"),
            "name": "partd_med_cost_v2_code_year_effective_idx",
        },
        {"index_elements": ("rxnorm_id", "year"), "name": "partd_med_cost_v2_rxnorm_year_idx"},
        {"index_elements": ("ndc11", "year"), "name": "partd_med_cost_v2_ndc11_year_idx"},
        {"index_elements": ("plan_ids",), "using": "gin", "name": "partd_med_cost_v2_plan_ids_gin_idx"},
        {
            "index_elements": ("effective_from", "effective_to"),
            "name": "partd_med_cost_v2_effective_idx",
        },
        {
            "index_elements": ("rxnorm_id",),
            "where": "rxnorm_id IS NOT NULL",
            "name": "partd_med_cost_v2_rxnorm_idx",
        },
        {
            "index_elements": ("ndc11",),
            "where": "ndc11 IS NOT NULL",
            "name": "partd_med_cost_v2_ndc11_idx",
        },
    ]

    canonical_id = Column(String(64), nullable=False)
    snapshot_id = Column(String(128), nullable=False)
    year = Column(Integer)
    code_system = Column(String(16), nullable=False)
    code = Column(String(64), nullable=False)
    normalized_code = Column(String(64))
    rxnorm_id = Column(String(32))
    ndc11 = Column(String(16))
    days_supply = Column(Integer, nullable=False, default=0)
    drug_name = Column(String(256))
    tier = Column(String(64))
    pharmacy_type = Column(String(64))
    mail_order = Column(Boolean)
    cost_type = Column(String(64), nullable=False)
    cost_amount = Column(Float)
    effective_from = Column(DATE, nullable=False)
    effective_to = Column(DATE)
    source_type = Column(String(16), nullable=False)
    plan_ids = Column(ARRAY(String), nullable=False)


class PartDPharmacyActivityStage(Base, JSONOutputMixin):
    __tablename__ = "partd_pharmacy_activity_stage_v2"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_additional_indexes__ = [
        {"index_elements": ("snapshot_id",), "name": "partd_pharm_act_stage_v2_snapshot_idx"},
        {"index_elements": ("address_key",), "name": "partd_pharm_act_stage_v2_address_key_idx"},
    ]
    id = Column(BigInteger, autoincrement=True)
    snapshot_id = Column(String(128), nullable=False)
    npi = Column(BigInteger, nullable=False)
    plan_ids = Column(ARRAY(String), nullable=False)
    year = Column(Integer)
    medicare_active = Column(Boolean, nullable=False, default=True)
    pharmacy_name = Column(String(256))
    address_line1 = Column(String(256))
    address_line2 = Column(String(256))
    city = Column(String(128))
    state = Column(String(2))
    zip_code = Column(String(16))
    address_observed_in_source = Column(Boolean, nullable=False, default=False)
    pharmacy_type = Column(String(64))
    mail_order = Column(Boolean)
    dispensing_fee_brand_30 = Column(Float)
    dispensing_fee_brand_60 = Column(Float)
    dispensing_fee_brand_90 = Column(Float)
    dispensing_fee_generic_30 = Column(Float)
    dispensing_fee_generic_60 = Column(Float)
    dispensing_fee_generic_90 = Column(Float)
    dispensing_fee_selected_drug_30 = Column(Float)
    dispensing_fee_selected_drug_60 = Column(Float)
    dispensing_fee_selected_drug_90 = Column(Float)
    effective_from = Column(DATE, nullable=False)
    effective_to = Column(DATE)
    source_type = Column(String(16), nullable=False)
    address_key = Column(PG_UUID(as_uuid=True))


class PartDMedicationCostStage(Base, JSONOutputMixin):
    __tablename__ = "partd_medication_cost_stage_v2"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_additional_indexes__ = [
        {"index_elements": ("snapshot_id",), "name": "partd_med_cost_stage_v2_snapshot_idx"},
    ]
    id = Column(BigInteger, autoincrement=True)
    snapshot_id = Column(String(128), nullable=False)
    plan_id = Column(String(32), nullable=False)
    year = Column(Integer)
    code_system = Column(String(16), nullable=False)
    code = Column(String(64), nullable=False)
    normalized_code = Column(String(64))
    rxnorm_id = Column(String(32))
    ndc11 = Column(String(16))
    days_supply = Column(Integer, nullable=False, default=0)
    drug_name = Column(String(256))
    tier = Column(String(64))
    pharmacy_type = Column(String(64))
    mail_order = Column(Boolean)
    cost_type = Column(String(64), nullable=False)
    cost_amount = Column(Float)
    effective_from = Column(DATE, nullable=False)
    effective_to = Column(DATE)
    source_type = Column(String(16), nullable=False)


class PharmacyLicenseImportRun(Base, JSONOutputMixin):
    __tablename__ = "pharmacy_license_import_run_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("run_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["run_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("status",), "name": "pharm_lic_import_run_v1_status_idx"},
        {"index_elements": ("started_at",), "name": "pharm_lic_import_run_v1_started_idx"},
    ]

    run_id = Column(String(64), nullable=False)
    import_id = Column(String(32), nullable=False)
    status = Column(String(32), nullable=False)
    started_at = Column(TIMESTAMP)
    finished_at = Column(TIMESTAMP)
    source_summary = Column(JSON)
    error_text = Column(TEXT)


class PharmacyLicenseSnapshot(Base, JSONOutputMixin):
    __tablename__ = "pharmacy_license_snapshot_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("snapshot_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["snapshot_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("run_id",), "name": "pharm_lic_snapshot_v1_run_idx"},
        {"index_elements": ("state_code", "status"), "name": "pharm_lic_snapshot_v1_state_status_idx"},
    ]

    snapshot_id = Column(String(128), nullable=False)
    run_id = Column(String(64), nullable=False)
    state_code = Column(String(2), nullable=False)
    state_name = Column(String(128), nullable=False)
    board_url = Column(String)
    source_url = Column(String)
    status = Column(String(32), nullable=False)
    row_count_parsed = Column(Integer, nullable=False, default=0)
    row_count_matched = Column(Integer, nullable=False, default=0)
    row_count_dropped = Column(Integer, nullable=False, default=0)
    row_count_inserted = Column(Integer, nullable=False, default=0)
    imported_at = Column(TIMESTAMP)
    error_text = Column(TEXT)
    metadata_json = Column(JSON)


class PharmacyLicenseStateCoverage(Base, JSONOutputMixin):
    __tablename__ = "pharmacy_license_state_coverage_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("state_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["state_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("supported",), "name": "pharm_lic_state_cov_v1_supported_idx"},
        {"index_elements": ("last_success_at",), "name": "pharm_lic_state_cov_v1_success_idx"},
        {"index_elements": ("last_run_id",), "name": "pharm_lic_state_cov_v1_run_idx"},
    ]

    state_code = Column(String(2), nullable=False)
    state_name = Column(String(128), nullable=False)
    board_url = Column(String)
    source_url = Column(String)
    supported = Column(Boolean, nullable=False, default=False)
    unsupported_reason = Column(String)
    status = Column(String(32), nullable=False, default="unknown")
    last_attempted_at = Column(TIMESTAMP)
    last_success_at = Column(TIMESTAMP)
    last_run_id = Column(String(64))
    records_parsed = Column(Integer, nullable=False, default=0)
    records_matched = Column(Integer, nullable=False, default=0)
    records_dropped = Column(Integer, nullable=False, default=0)
    records_inserted = Column(Integer, nullable=False, default=0)
    updated_at = Column(TIMESTAMP)


class PharmacyLicenseRecordStage(Base, JSONOutputMixin):
    __tablename__ = "pharmacy_license_record_stage_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_additional_indexes__ = [
        {"index_elements": ("snapshot_id",), "name": "pharm_lic_stage_v1_snapshot_idx"},
        {"index_elements": ("run_id",), "name": "pharm_lic_stage_v1_run_idx"},
        {"index_elements": ("npi", "state_code"), "name": "pharm_lic_stage_v1_npi_state_idx"},
        {"index_elements": ("address_key",), "name": "pharm_lic_stage_v1_address_key_idx"},
    ]

    id = Column(BigInteger, autoincrement=True)
    snapshot_id = Column(String(128), nullable=False)
    run_id = Column(String(64), nullable=False)
    state_code = Column(String(2), nullable=False)
    state_name = Column(String(128), nullable=False)
    board_url = Column(String)
    source_url = Column(String)
    npi = Column(BigInteger, nullable=False)
    license_number = Column(String(64), nullable=False)
    license_type = Column(String(128))
    license_status = Column(String(32), nullable=False)
    source_status_raw = Column(String(256))
    license_issue_date = Column(DATE)
    license_effective_date = Column(DATE)
    license_expiration_date = Column(DATE)
    last_renewal_date = Column(DATE)
    disciplinary_flag = Column(Boolean, nullable=False, default=False)
    disciplinary_summary = Column(TEXT)
    disciplinary_action_date = Column(DATE)
    entity_name = Column(String)
    dba_name = Column(String)
    address_line1 = Column(String)
    address_line2 = Column(String)
    city = Column(String(128))
    state = Column(String(2))
    zip_code = Column(String(16))
    phone_number = Column(String(32))
    source_record_id = Column(String(128))
    source_last_seen_at = Column(TIMESTAMP)
    imported_at = Column(TIMESTAMP)
    address_key = Column(PG_UUID(as_uuid=True))


class PharmacyLicenseRecord(Base, JSONOutputMixin):
    __tablename__ = "pharmacy_license_record_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("license_key"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["license_key"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi",), "name": "pharm_lic_record_v1_npi_idx"},
        {"index_elements": ("state_code", "license_status"), "name": "pharm_lic_record_v1_state_status_idx"},
        {"index_elements": ("license_expiration_date",), "name": "pharm_lic_record_v1_exp_idx"},
        {"index_elements": ("last_snapshot_id",), "name": "pharm_lic_record_v1_snapshot_idx"},
        {"index_elements": ("address_key",), "name": "pharm_lic_record_v1_address_key_idx"},
        {
            "index_elements": ("npi", "license_expiration_date"),
            "where": "license_status = 'active'",
            "name": "pharm_lic_record_v1_npi_active_idx",
        },
    ]

    license_key = Column(String(64), nullable=False)
    record_signature = Column(String(64), nullable=False)
    last_snapshot_id = Column(String(128), nullable=False)
    npi = Column(BigInteger, nullable=False)
    state_code = Column(String(2), nullable=False)
    state_name = Column(String(128), nullable=False)
    board_url = Column(String)
    source_url = Column(String)
    license_number = Column(String(64), nullable=False)
    license_type = Column(String(128))
    license_status = Column(String(32), nullable=False)
    source_status_raw = Column(String(256))
    license_issue_date = Column(DATE)
    license_effective_date = Column(DATE)
    license_expiration_date = Column(DATE)
    last_renewal_date = Column(DATE)
    disciplinary_flag = Column(Boolean, nullable=False, default=False)
    disciplinary_summary = Column(TEXT)
    disciplinary_action_date = Column(DATE)
    entity_name = Column(String)
    dba_name = Column(String)
    address_line1 = Column(String)
    address_line2 = Column(String)
    city = Column(String(128))
    state = Column(String(2))
    zip_code = Column(String(16))
    phone_number = Column(String(32))
    source_record_id = Column(String(128))
    first_seen_at = Column(TIMESTAMP)
    last_seen_at = Column(TIMESTAMP)
    last_verified_at = Column(TIMESTAMP)
    updated_at = Column(TIMESTAMP)
    address_key = Column(PG_UUID(as_uuid=True))


class PharmacyLicenseRecordHistory(Base, JSONOutputMixin):
    __tablename__ = "pharmacy_license_record_history_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("history_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_additional_indexes__ = [
        {"index_elements": ("snapshot_id",), "name": "pharm_lic_hist_v1_snapshot_idx"},
        {"index_elements": ("run_id",), "name": "pharm_lic_hist_v1_run_idx"},
        {"index_elements": ("npi", "state_code"), "name": "pharm_lic_hist_v1_npi_state_idx"},
        {"index_elements": ("license_key",), "name": "pharm_lic_hist_v1_license_key_idx"},
        {"index_elements": ("record_signature",), "name": "pharm_lic_hist_v1_sig_idx"},
        {"index_elements": ("address_key",), "name": "pharm_lic_hist_v1_address_key_idx"},
    ]

    history_id = Column(BigInteger, autoincrement=True)
    snapshot_id = Column(String(128), nullable=False)
    run_id = Column(String(64), nullable=False)
    license_key = Column(String(64), nullable=False)
    record_signature = Column(String(64), nullable=False)
    npi = Column(BigInteger, nullable=False)
    state_code = Column(String(2), nullable=False)
    state_name = Column(String(128), nullable=False)
    board_url = Column(String)
    source_url = Column(String)
    license_number = Column(String(64), nullable=False)
    license_type = Column(String(128))
    license_status = Column(String(32), nullable=False)
    source_status_raw = Column(String(256))
    license_issue_date = Column(DATE)
    license_effective_date = Column(DATE)
    license_expiration_date = Column(DATE)
    last_renewal_date = Column(DATE)
    disciplinary_flag = Column(Boolean, nullable=False, default=False)
    disciplinary_summary = Column(TEXT)
    disciplinary_action_date = Column(DATE)
    entity_name = Column(String)
    dba_name = Column(String)
    address_line1 = Column(String)
    address_line2 = Column(String)
    city = Column(String(128))
    state = Column(String(2))
    zip_code = Column(String(16))
    phone_number = Column(String(32))
    source_record_id = Column(String(128))
    source_last_seen_at = Column(TIMESTAMP)
    imported_at = Column(TIMESTAMP)
    address_key = Column(PG_UUID(as_uuid=True))


class PharmacyEconomicsSummary(Base, JSONOutputMixin):
    __tablename__ = "pharmacy_economics_summary"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("state", "ndc11"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["state", "ndc11"]
    __my_additional_indexes__ = [
        {"index_elements": ("state", "sdud_volume DESC"), "name": "state_sdud_volume_desc"},
        {
            "index_elements": ("state", "estimated_gross_margin"),
            "name": "state_margin",
            "where": "estimated_gross_margin IS NOT NULL",
        },
    ]

    state = Column(String(2), nullable=False)
    ndc11 = Column(String(16), nullable=False)
    drug_name = Column(String(256))
    sdud_volume = Column(Integer, nullable=False, default=0)
    nadac_per_unit = Column(Float)
    ful_per_unit = Column(Float)
    medicaid_dispensing_fee = Column(Float)
    estimated_gross_margin = Column(Float)
    updated_at = Column(DateTime)


for _address_key_model in (
    PharmacyLicenseRecordStage,
    PharmacyLicenseRecord,
    PharmacyLicenseRecordHistory,
    PartDPharmacyActivity,
    PartDPharmacyActivityStage,
):
    move_address_key_column_to_end(_address_key_model)

del _address_key_model

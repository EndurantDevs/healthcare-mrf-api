# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pre-aggregated hospital pricing analytics report and procedure summary models."""

from __future__ import annotations

import os

from sqlalchemy import (
    TEXT,
    TIMESTAMP,
    CheckConstraint,
    Column,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB

from db.connection import Base
from db.json_mixin import JSONOutputMixin

__all__ = (
    "HospitalPricingProcedureSummary",
    "HospitalPricingReportSummary",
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


class HospitalPricingReportSummary(Base, JSONOutputMixin):
    """Precomputed JSON summary document for one hospital pricing analytics report."""

    __tablename__ = "hospital_pricing_report_summary"
    __main_table__ = __tablename__
    __table_args__ = _table_args(
        PrimaryKeyConstraint("report_key"),
        CheckConstraint("btrim(report_key) <> ''", name="hospital_pricing_report_summary_key_check"),
        CheckConstraint("schema_version > 0", name="hospital_pricing_report_summary_version_check"),
        CheckConstraint("btrim(source_epoch) <> ''", name="hospital_pricing_report_summary_epoch_check"),
        CheckConstraint(
            "jsonb_typeof(payload_json) = 'object'",
            name="hospital_pricing_report_summary_payload_check",
        ),
    )
    __my_index_elements__ = ["report_key"]

    report_key = Column(TEXT, nullable=False)
    schema_version = Column(Integer, nullable=False)
    source_epoch = Column(TEXT, nullable=False)
    payload_json = Column(JSONB, nullable=False)
    computed_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))


class HospitalPricingProcedureSummary(Base, JSONOutputMixin):
    """Precomputed national or state distribution summary for one procedure code."""

    __tablename__ = "hospital_pricing_procedure_summary"
    __main_table__ = __tablename__
    __table_args__ = _table_args(
        PrimaryKeyConstraint("code_type", "code", "scope_type", "scope_code"),
        CheckConstraint(
            "code_type IN ('CPT', 'HCPCS')",
            name="hospital_pricing_procedure_summary_code_type_check",
        ),
        CheckConstraint("btrim(code) <> ''", name="hospital_pricing_procedure_summary_code_check"),
        CheckConstraint(
            "scope_type IN ('national', 'state')",
            name="hospital_pricing_procedure_summary_scope_type_check",
        ),
        CheckConstraint("btrim(scope_code) <> ''", name="hospital_pricing_procedure_summary_scope_code_check"),
        CheckConstraint("hospitals_priced >= 0", name="hospital_pricing_procedure_summary_count_check"),
        CheckConstraint("btrim(source_epoch) <> ''", name="hospital_pricing_procedure_summary_epoch_check"),
    )
    __my_index_elements__ = ["code_type", "code", "scope_type", "scope_code"]

    code_type = Column(TEXT, nullable=False)
    code = Column(TEXT, nullable=False)
    scope_type = Column(TEXT, nullable=False)
    scope_code = Column(TEXT, nullable=False)
    hospitals_priced = Column(Integer, nullable=False)
    gross_median = Column(Numeric(14, 2))
    gross_p10 = Column(Numeric(14, 2))
    gross_p90 = Column(Numeric(14, 2))
    cash_median = Column(Numeric(14, 2))
    cash_p10 = Column(Numeric(14, 2))
    cash_p90 = Column(Numeric(14, 2))
    min_negotiated_median = Column(Numeric(14, 2))
    max_negotiated_median = Column(Numeric(14, 2))
    cash_beats_max_share = Column(Numeric(6, 4))
    gross_to_cash_ratio = Column(Numeric(8, 2))
    source_epoch = Column(TEXT, nullable=False)
    computed_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("now()"))

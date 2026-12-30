# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for PTG legacy tables and PTG2 snapshot runs, pointers, sources, and artifacts."""

import os

from sqlalchemy import (
    ARRAY,
    DATE,
    JSON,
    TEXT,
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKeyConstraint,
    Index,
    Integer,
    LargeBinary,
    Numeric,
    PrimaryKeyConstraint,
    String,
    Table,
    text,
)

from db.connection import Base
from db.json_mixin import JSONOutputMixin
from db.models.schema_helpers import PTG2_DATABASE_SCHEMA
from db.ptg2_v4_attempt_schema import (
    ATTEMPT_FENCE_TABLE,
    ATTEMPT_STAGE_RUN_INDEX,
    ATTEMPT_STAGE_TABLE,
    fence_table_elements,
    stage_table_elements,
)

__all__ = (
    "PTGFile",
    "PTGProviderGroup",
    "PTGInNetworkItem",
    "PTGBillingCode",
    "PTGNegotiatedRate",
    "PTGNegotiatedPrice",
    "PTGAllowedItem",
    "PTGAllowedPayment",
    "PTGAllowedProviderPayment",
    "PTG2ImportRun",
    "PTG2Snapshot",
    "PTG2V4AttemptFence",
    "PTG2V4AttemptStage",
    "PTG2SnapshotPin",
    "PTG2PredecessorRetirementAudit",
    "PTG2AllowedAmountPlan",
    "PTG2AllowedAmountItem",
    "PTG2AllowedAmountPayment",
    "PTG2AllowedAmountProviderPayment",
    "PTG2CurrentSnapshot",
    "PTG2CurrentSourceSnapshot",
    "PTG2CurrentPlanSource",
    "PTG2SourceCatalog",
    "PTG2SourceIdentity",
    "PTG2SourceFileVersion",
    "PTG2ContentIdentity",
    "PTG2ImportJob",
    "PTG2ArtifactManifest",
    "PTG2ArtifactBlobChunk",
)


class PTGFile(Base, JSONOutputMixin):
    __tablename__ = "ptg_file"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("file_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["file_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("file_type",), "name": "ptg_file_type_idx"},
        {"index_elements": ("url",), "name": "ptg_file_url_idx"},
    ]

    file_id = Column(BigInteger)
    file_type = Column(String(64))
    url = Column(String)
    description = Column(String)
    reporting_entity_name = Column(String)
    reporting_entity_type = Column(String)
    last_updated_on = Column(DATE)
    version = Column(String(32))
    plan_name = Column(String)
    plan_id_type = Column(String(16))
    plan_id = Column(String(64))
    plan_market_type = Column(String(32))
    issuer_name = Column(String)
    plan_sponsor_name = Column(String)
    from_index_url = Column(String)


class PTGProviderGroup(Base, JSONOutputMixin):
    __tablename__ = "ptg_provider_group"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("provider_group_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_group_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("provider_group_ref",), "name": "ptg_provider_group_ref_idx"},
        {"index_elements": ("tin_value",), "name": "ptg_provider_group_tin_idx"},
    ]

    provider_group_hash = Column(BigInteger)
    provider_group_ref = Column(Integer)
    file_id = Column(BigInteger)
    network_names = Column(ARRAY(String))
    tin_type = Column(String(8))
    tin_value = Column(String(32))
    tin_business_name = Column(String)
    npi = Column(ARRAY(BigInteger))


class PTGInNetworkItem(Base, JSONOutputMixin):
    __tablename__ = "ptg_in_network_item"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("item_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["item_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("billing_code",), "name": "ptg_item_billing_code_idx"},
        {"index_elements": ("billing_code_type",), "name": "ptg_item_code_type_idx"},
    ]

    item_hash = Column(BigInteger)
    file_id = Column(BigInteger)
    negotiation_arrangement = Column(String(32))
    name = Column(String)
    billing_code_type = Column(String(32))
    billing_code_type_version = Column(String(32))
    billing_code = Column(String(64))
    description = Column(String)
    severity_of_illness = Column(String)
    plan_name = Column(String)
    plan_id_type = Column(String(16))
    plan_id = Column(String(64))
    plan_market_type = Column(String(32))
    issuer_name = Column(String)
    plan_sponsor_name = Column(String)


class PTGBillingCode(Base, JSONOutputMixin):
    __tablename__ = "ptg_billing_code"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("code_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["code_hash"]
    __my_additional_indexes__ = [{"index_elements": ("item_hash",), "name": "ptg_billing_code_item_idx"}]

    code_hash = Column(BigInteger)
    item_hash = Column(BigInteger)
    code_role = Column(String(16))  # bundle | covered
    billing_code_type = Column(String(32))
    billing_code_type_version = Column(String(32))
    billing_code = Column(String(64))
    description = Column(String)


class PTGNegotiatedRate(Base, JSONOutputMixin):
    __tablename__ = "ptg_negotiated_rate"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("rate_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["rate_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("item_hash",), "name": "ptg_negotiated_item_idx"},
        {"index_elements": ("provider_group_hash",), "name": "ptg_negotiated_group_idx"},
    ]

    rate_hash = Column(BigInteger)
    item_hash = Column(BigInteger)
    provider_group_ref = Column(Integer)
    provider_group_hash = Column(BigInteger)


class PTGNegotiatedPrice(Base, JSONOutputMixin):
    __tablename__ = "ptg_negotiated_price"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("price_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["price_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("rate_hash",), "name": "ptg_price_rate_idx"},
        {"index_elements": ("billing_class",), "name": "ptg_price_class_idx"},
    ]

    price_hash = Column(BigInteger)
    rate_hash = Column(BigInteger)
    negotiated_type = Column(String(32))
    negotiated_rate = Column(Numeric)
    expiration_date = Column(DATE)
    service_code = Column(ARRAY(String))
    billing_class = Column(String(32))
    setting = Column(String(32))
    billing_code_modifier = Column(ARRAY(String))
    additional_information = Column(String)


class PTGAllowedItem(Base, JSONOutputMixin):
    __tablename__ = "ptg_allowed_item"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("allowed_item_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["allowed_item_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("billing_code",), "name": "ptg_allowed_code_idx"},
        {"index_elements": ("plan_id", "plan_market_type", "billing_code"), "name": "ptg_allowed_plan_code_idx"},
    ]

    allowed_item_hash = Column(BigInteger)
    file_id = Column(BigInteger)
    name = Column(String)
    billing_code_type = Column(String(32))
    billing_code_type_version = Column(String(32))
    billing_code = Column(String(64))
    description = Column(String)
    plan_name = Column(String)
    plan_id_type = Column(String(16))
    plan_id = Column(String(64))
    plan_market_type = Column(String(32))
    issuer_name = Column(String)
    plan_sponsor_name = Column(String)


class PTGAllowedPayment(Base, JSONOutputMixin):
    __tablename__ = "ptg_allowed_payment"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("payment_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["payment_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("allowed_item_hash",), "name": "ptg_allowed_payment_item_idx"},
        {"index_elements": ("tin_value",), "name": "ptg_allowed_payment_tin_idx"},
        {"index_elements": ("allowed_item_hash", "tin_value"), "name": "ptg_allowed_payment_item_tin_idx"},
    ]

    payment_hash = Column(BigInteger)
    allowed_item_hash = Column(BigInteger)
    tin_type = Column(String(8))
    tin_value = Column(String(32))
    service_code = Column(ARRAY(String))
    billing_class = Column(String(32))
    setting = Column(String(32))
    allowed_amount = Column(Numeric)
    billing_code_modifier = Column(ARRAY(String))
    network_status = Column(String(64))
    network_semantics = Column(String(64))


class PTGAllowedProviderPayment(Base, JSONOutputMixin):
    __tablename__ = "ptg_allowed_provider_payment"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("provider_payment_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_payment_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("payment_hash",), "name": "ptg_allowed_provider_payment_idx"},
        {"index_elements": ("npi",), "name": "ptg_allowed_provider_payment_npi_gin_idx", "using": "gin"},
    ]

    provider_payment_hash = Column(BigInteger)
    payment_hash = Column(BigInteger)
    billed_charge = Column(Numeric)
    npi = Column(ARRAY(BigInteger))


class PTG2ImportRun(Base, JSONOutputMixin):
    __tablename__ = "ptg2_import_run"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("import_run_id"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["import_run_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("status",), "name": "ptg2_import_run_status_idx"},
        {"index_elements": ("import_month",), "name": "ptg2_import_run_month_idx"},
    ]

    import_run_id = Column(String(96))
    import_month = Column(DATE)
    status = Column(String(32))
    started_at = Column(DateTime)
    finished_at = Column(DateTime)
    heartbeat_at = Column(DateTime)
    options = Column(JSON)
    report = Column(JSON)
    error = Column(TEXT)


class PTG2Snapshot(Base, JSONOutputMixin):
    __tablename__ = "ptg2_snapshot"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("snapshot_id"),
        Index("ptg2_snapshot_attempt_run_idx", "import_run_id"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["snapshot_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("status",), "name": "ptg2_snapshot_status_idx"},
        {"index_elements": ("import_month",), "name": "ptg2_snapshot_month_idx"},
        {
            "index_elements": ("import_run_id",),
            "name": "ptg2_snapshot_attempt_run_idx",
        },
    ]

    snapshot_id = Column(String(96))
    import_run_id = Column(String(96))
    import_month = Column(DATE)
    status = Column(String(32))
    created_at = Column(DateTime)
    validated_at = Column(DateTime)
    published_at = Column(DateTime)
    previous_snapshot_id = Column(String(96))
    manifest = Column(JSON)


class PTG2V4AttemptFence(Base, JSONOutputMixin):
    """Immutable authority for one PTG V4 snapshot/import-run attempt."""

    __tablename__ = ATTEMPT_FENCE_TABLE
    __main_table__ = __tablename__
    __table__ = Table(
        __tablename__,
        Base.metadata,
        *fence_table_elements(PTG2_DATABASE_SCHEMA),
        schema=PTG2_DATABASE_SCHEMA,
        extend_existing=True,
    )
    __my_index_elements__ = ["snapshot_id"]


class PTG2V4AttemptStage(Base, JSONOutputMixin):
    """Exact registry of stage tables owned by one fenced attempt."""

    __tablename__ = ATTEMPT_STAGE_TABLE
    __main_table__ = __tablename__
    __table__ = Table(
        __tablename__,
        Base.metadata,
        *stage_table_elements(PTG2_DATABASE_SCHEMA),
        Index(ATTEMPT_STAGE_RUN_INDEX, "internal_run_id"),
        schema=PTG2_DATABASE_SCHEMA,
        extend_existing=True,
    )
    __my_index_elements__ = ["snapshot_id", "table_name"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("internal_run_id",),
            "name": ATTEMPT_STAGE_RUN_INDEX,
        },
    ]


class PTG2SnapshotPin(Base, JSONOutputMixin):
    """Owner-qualified retention pin for a published PTG2 snapshot."""

    __tablename__ = "ptg2_snapshot_pin"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("owner_type", "owner_id", "snapshot_id"),
        ForeignKeyConstraint(
            ["snapshot_id"],
            [f"{PTG2_DATABASE_SCHEMA}.ptg2_snapshot.snapshot_id"],
            name="ptg2_snapshot_pin_snapshot_fkey",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "btrim(owner_type) <> '' AND btrim(owner_id) <> ''",
            name="ptg2_snapshot_pin_owner_check",
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["owner_type", "owner_id", "snapshot_id"]
    __my_additional_indexes__ = [{"index_elements": ("snapshot_id",), "name": "ptg2_snapshot_pin_snapshot_idx"}]

    owner_type = Column(String(48), nullable=False)
    owner_id = Column(String(96), nullable=False)
    snapshot_id = Column(String(128), nullable=False)
    reason = Column(String(256))
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=text("transaction_timestamp()"))


class PTG2PredecessorRetirementAudit(Base, JSONOutputMixin):
    """Immutable operation record retained after predecessor deletion."""

    __tablename__ = "ptg2_predecessor_retirement_audit"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("idempotency_key"),
        CheckConstraint(
            "request_digest ~ '^[0-9a-f]{64}$'",
            name="ptg2_predecessor_retirement_audit_digest_check",
        ),
        CheckConstraint(
            "btrim(idempotency_key) <> '' "
            "AND btrim(source_key) <> '' "
            "AND btrim(current_snapshot_id) <> '' "
            "AND btrim(predecessor_snapshot_id) <> '' "
            "AND btrim(actor) <> '' "
            "AND btrim(reason) <> ''",
            name="ptg2_predecessor_retirement_audit_text_check",
        ),
        CheckConstraint(
            "current_snapshot_id <> predecessor_snapshot_id",
            name="ptg2_predecessor_retirement_audit_pair_check",
        ),
        CheckConstraint(
            "cleared_source_pointer_count = 1 "
            "AND cleared_plan_pointer_count > 0 "
            "AND cleared_global_pointer_count IN (0, 1) "
            "AND ((rollback_pin_mode = 'owned' "
            "AND rollback_owner_id IS NOT NULL "
            "AND btrim(rollback_owner_id) <> '' "
            "AND deleted_rollback_pin_count = 1) "
            "OR (rollback_pin_mode = 'absent' "
            "AND rollback_owner_id IS NULL "
            "AND deleted_rollback_pin_count = 0))",
            name="ptg2_predecessor_retirement_audit_counts_check",
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["idempotency_key"]

    idempotency_key = Column(String(160), nullable=False)
    request_digest = Column(String(64), nullable=False)
    source_key = Column(String(96), nullable=False)
    current_snapshot_id = Column(String(96), nullable=False)
    predecessor_snapshot_id = Column(String(96), nullable=False)
    rollback_pin_mode = Column(String(16), nullable=False)
    rollback_owner_id = Column(String(96))
    actor = Column(String(128), nullable=False)
    reason = Column(String(512), nullable=False)
    retired_at = Column(DateTime(timezone=True), nullable=False)
    cleared_source_pointer_count = Column(Integer, nullable=False)
    cleared_plan_pointer_count = Column(Integer, nullable=False)
    cleared_global_pointer_count = Column(Integer, nullable=False)
    deleted_rollback_pin_count = Column(Integer, nullable=False)


class PTG2AllowedAmountPlan(Base, JSONOutputMixin):
    __tablename__ = "ptg2_allowed_amount_plan"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("snapshot_id", "plan_hash"),
        ForeignKeyConstraint(
            ["snapshot_id"],
            [f"{PTG2_DATABASE_SCHEMA}.ptg2_snapshot.snapshot_id"],
            ondelete="CASCADE",
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["snapshot_id", "plan_hash"]
    __my_additional_indexes__ = [
        {
            "index_elements": (
                "snapshot_id",
                "plan_id",
                "plan_market_type",
                "file_id",
            ),
            "name": "ptg2_allowed_plan_snapshot_lookup_idx",
        },
        {
            "index_elements": ("snapshot_id", "file_id"),
            "name": "ptg2_allowed_plan_file_idx",
        },
    ]

    snapshot_id = Column(String(96), nullable=False)
    plan_hash = Column(BigInteger, nullable=False)
    source_file_version_id = Column(String(96))
    file_id = Column(BigInteger, nullable=False)
    plan_name = Column(String)
    plan_id_type = Column(String(16))
    plan_id = Column(String(64), nullable=False)
    plan_market_type = Column(String(32))
    issuer_name = Column(String)
    plan_sponsor_name = Column(String)


class PTG2AllowedAmountItem(Base, JSONOutputMixin):
    __tablename__ = "ptg2_allowed_amount_item"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("snapshot_id", "allowed_item_hash"),
        ForeignKeyConstraint(
            ["snapshot_id"],
            [f"{PTG2_DATABASE_SCHEMA}.ptg2_snapshot.snapshot_id"],
            ondelete="CASCADE",
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["snapshot_id", "allowed_item_hash"]
    __my_additional_indexes__ = [
        {
            "index_elements": (
                "snapshot_id",
                "billing_code",
                "plan_id",
                "file_id",
                "billing_code_type",
            ),
            "name": "ptg2_allowed_item_snapshot_code_plan_idx",
        },
    ]

    snapshot_id = Column(String(96), nullable=False)
    allowed_item_hash = Column(BigInteger, nullable=False)
    source_file_version_id = Column(String(96))
    file_id = Column(BigInteger, nullable=False)
    name = Column(String)
    billing_code_type = Column(String(32))
    billing_code_type_version = Column(String(32))
    billing_code = Column(String(64))
    description = Column(String)
    plan_name = Column(String)
    plan_id_type = Column(String(16))
    plan_id = Column(String(64))
    plan_market_type = Column(String(32))
    issuer_name = Column(String)
    plan_sponsor_name = Column(String)


class PTG2AllowedAmountPayment(Base, JSONOutputMixin):
    __tablename__ = "ptg2_allowed_amount_payment"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("snapshot_id", "payment_hash"),
        ForeignKeyConstraint(
            ["snapshot_id", "allowed_item_hash"],
            [
                f"{PTG2_DATABASE_SCHEMA}.ptg2_allowed_amount_item.snapshot_id",
                f"{PTG2_DATABASE_SCHEMA}.ptg2_allowed_amount_item.allowed_item_hash",
            ],
            ondelete="CASCADE",
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["snapshot_id", "payment_hash"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("snapshot_id", "allowed_item_hash"),
            "name": "ptg2_allowed_payment_item_idx",
        },
        {
            "index_elements": ("snapshot_id", "tin_value"),
            "name": "ptg2_allowed_payment_tin_idx",
        },
    ]

    snapshot_id = Column(String(96), nullable=False)
    payment_hash = Column(BigInteger, nullable=False)
    allowed_item_hash = Column(BigInteger, nullable=False)
    tin_type = Column(String(8))
    tin_value = Column(String(32))
    service_code = Column(ARRAY(String))
    billing_class = Column(String(32))
    setting = Column(String(32))
    allowed_amount = Column(Numeric)
    billing_code_modifier = Column(ARRAY(String))
    network_status = Column(String(64))
    network_semantics = Column(String(64))


class PTG2AllowedAmountProviderPayment(Base, JSONOutputMixin):
    __tablename__ = "ptg2_allowed_amount_provider_payment"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("snapshot_id", "provider_payment_hash"),
        ForeignKeyConstraint(
            ["snapshot_id", "payment_hash"],
            [
                f"{PTG2_DATABASE_SCHEMA}.ptg2_allowed_amount_payment.snapshot_id",
                f"{PTG2_DATABASE_SCHEMA}.ptg2_allowed_amount_payment.payment_hash",
            ],
            ondelete="CASCADE",
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["snapshot_id", "provider_payment_hash"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("snapshot_id", "payment_hash"),
            "name": "ptg2_allowed_provider_payment_idx",
        },
        {
            "index_elements": ("npi",),
            "name": "ptg2_allowed_provider_npi_gin_idx",
            "using": "gin",
        },
    ]

    snapshot_id = Column(String(96), nullable=False)
    provider_payment_hash = Column(BigInteger, nullable=False)
    payment_hash = Column(BigInteger, nullable=False)
    billed_charge = Column(Numeric)
    npi = Column(ARRAY(BigInteger), nullable=False)


class PTG2CurrentSnapshot(Base, JSONOutputMixin):
    __tablename__ = "ptg2_current_snapshot"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("slot"),
        Index(
            "ptg2_current_snapshot_attempt_previous_idx",
            "previous_snapshot_id",
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["slot"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("previous_snapshot_id",),
            "name": "ptg2_current_snapshot_attempt_previous_idx",
        },
    ]

    slot = Column(String(32))
    snapshot_id = Column(String(96))
    previous_snapshot_id = Column(String(96))
    updated_at = Column(DateTime)


class PTG2CurrentSourceSnapshot(Base, JSONOutputMixin):
    __tablename__ = "ptg2_current_source_snapshot"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("source_key"),
        Index(
            "ptg2_current_source_attempt_previous_idx",
            "previous_snapshot_id",
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["source_key"]
    __my_additional_indexes__ = [
        {"index_elements": ("snapshot_id",), "name": "ptg2_current_source_snapshot_idx"},
        {"index_elements": ("import_month",), "name": "ptg2_current_source_month_idx"},
        {
            "index_elements": ("previous_snapshot_id",),
            "name": "ptg2_current_source_attempt_previous_idx",
        },
    ]

    source_key = Column(String(96))
    snapshot_id = Column(String(96))
    previous_snapshot_id = Column(String(96))
    import_month = Column(DATE)
    updated_at = Column(DateTime)


class PTG2CurrentPlanSource(Base, JSONOutputMixin):
    __tablename__ = "ptg2_current_plan_source"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_source_key"),
        Index(
            "ptg2_current_plan_attempt_previous_idx",
            "previous_snapshot_id",
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["plan_source_key"]
    __my_additional_indexes__ = [
        {"index_elements": ("plan_id",), "name": "ptg2_current_plan_source_plan_idx"},
        {
            "index_elements": ("plan_id", "plan_market_type", "import_month"),
            "name": "ptg2_current_plan_source_lookup_idx",
        },
        {"index_elements": ("source_key",), "name": "ptg2_current_plan_source_source_idx"},
        {
            "index_elements": ("source_key", "snapshot_id"),
            "name": "ptg2_current_plan_source_source_snapshot_idx",
        },
        {"index_elements": ("snapshot_id",), "name": "ptg2_current_plan_source_snapshot_idx"},
        {
            "index_elements": ("previous_snapshot_id",),
            "name": "ptg2_current_plan_attempt_previous_idx",
        },
    ]

    plan_source_key = Column(String(96))
    plan_id = Column(String(64))
    plan_market_type = Column(String(32))
    import_month = Column(DATE)
    source_key = Column(String(96))
    snapshot_id = Column(String(96))
    previous_snapshot_id = Column(String(96))
    updated_at = Column(DateTime)


class PTG2SourceCatalog(Base, JSONOutputMixin):
    __tablename__ = "ptg2_source_catalog"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("source_catalog_id"),
        Index("ptg2_source_catalog_attempt_run_idx", "import_run_id"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["source_catalog_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("canonical_url",), "name": "ptg2_source_catalog_url_idx"},
        {"index_elements": ("source_type",), "name": "ptg2_source_catalog_type_idx"},
        {"index_elements": ("plan_id",), "name": "ptg2_source_catalog_plan_idx"},
        {
            "index_elements": ("import_run_id",),
            "name": "ptg2_source_catalog_attempt_run_idx",
        },
    ]

    source_catalog_id = Column(String(96))
    import_run_id = Column(String(96))
    source_type = Column(String(64))
    domain = Column(String(64))
    original_url = Column(String)
    canonical_url = Column(String)
    from_index_url = Column(String)
    description = Column(String)
    reporting_entity_name = Column(String)
    reporting_entity_type = Column(String)
    plan_name = Column(String)
    plan_id_type = Column(String(32))
    plan_id = Column(String(64))
    plan_market_type = Column(String(32))
    issuer_name = Column(String)
    plan_sponsor_name = Column(String)
    payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2SourceIdentity(Base, JSONOutputMixin):
    __tablename__ = "ptg2_source_identity"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("source_identity_hash"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["source_identity_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("hash_prefix",), "name": "ptg2_source_identity_prefix_idx"},
        {"index_elements": ("canonical_url",), "name": "ptg2_source_identity_url_idx"},
    ]

    source_identity_hash = Column(String(64))
    hash_prefix = Column(String(16))
    source_type = Column(String(64))
    canonical_url = Column(String)
    original_url = Column(String)
    payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2SourceFileVersion(Base, JSONOutputMixin):
    __tablename__ = "ptg2_source_file_version"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("source_file_version_id"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["source_file_version_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("source_identity_hash",), "name": "ptg2_source_file_identity_idx"},
        {"index_elements": ("raw_sha256",), "name": "ptg2_source_file_raw_sha_idx"},
        {"index_elements": ("etag",), "name": "ptg2_source_file_etag_idx"},
    ]

    source_file_version_id = Column(String(96))
    source_identity_hash = Column(String(64))
    content_hash = Column(String(64))
    raw_storage_uri = Column(String)
    raw_sha256 = Column(String(64))
    logical_sha256 = Column(String(64))
    content_length = Column(BigInteger)
    etag = Column(String)
    last_modified = Column(String)
    reuse_policy = Column(String(64))
    verification_mode = Column(String(64))
    reused_from_source_file_version_id = Column(String(96))
    verified_at = Column(DateTime)
    created_at = Column(DateTime)
    payload = Column(JSON)


class PTG2ContentIdentity(Base, JSONOutputMixin):
    __tablename__ = "ptg2_content_identity"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("content_hash"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["content_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("hash_prefix",), "name": "ptg2_content_identity_prefix_idx"},
        {"index_elements": ("domain",), "name": "ptg2_content_identity_domain_idx"},
    ]

    content_hash = Column(String(64))
    hash_prefix = Column(String(16))
    domain = Column(String(64))
    logical_sha256 = Column(String(64))
    canonical_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2ImportJob(Base, JSONOutputMixin):
    __tablename__ = "ptg2_import_job"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint(
            "import_job_id",
            name="ptg2_import_job_pkey",
        ),
        Index("ptg2_import_job_run_idx", "import_run_id"),
        Index("ptg2_import_job_status_idx", "status"),
        Index("ptg2_import_job_type_idx", "source_type"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["import_job_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("import_run_id",), "name": "ptg2_import_job_run_idx"},
        {"index_elements": ("status",), "name": "ptg2_import_job_status_idx"},
        {"index_elements": ("source_type",), "name": "ptg2_import_job_type_idx"},
    ]

    import_job_id = Column(String(96))
    import_run_id = Column(String(96))
    source_catalog_id = Column(String(96))
    source_type = Column(String(64))
    status = Column(String(32))
    attempts = Column(Integer)
    lease_owner = Column(String)
    lease_expires_at = Column(DateTime)
    heartbeat_at = Column(DateTime)
    error = Column(TEXT)
    payload = Column(JSON)
    created_at = Column(DateTime)
    updated_at = Column(DateTime)


class PTG2ArtifactManifest(Base, JSONOutputMixin):
    __tablename__ = "ptg2_artifact_manifest"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("artifact_id"),
        Index("ptg2_artifact_manifest_attempt_run_idx", "import_run_id"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["artifact_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("artifact_kind",), "name": "ptg2_artifact_kind_idx"},
        {"index_elements": ("snapshot_id",), "name": "ptg2_artifact_snapshot_idx"},
        {"index_elements": ("sha256",), "name": "ptg2_artifact_sha_idx"},
        {
            "index_elements": ("import_run_id",),
            "name": "ptg2_artifact_manifest_attempt_run_idx",
        },
    ]

    artifact_id = Column(String(96))
    snapshot_id = Column(String(96))
    import_run_id = Column(String(96))
    artifact_kind = Column(String(64))
    storage_uri = Column(String)
    sha256 = Column(String(64))
    byte_count = Column(BigInteger)
    payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2ArtifactBlobChunk(Base, JSONOutputMixin):
    __tablename__ = "ptg2_artifact_blob_chunk"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("artifact_id", "chunk_no"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["artifact_id", "chunk_no"]
    __my_additional_indexes__ = [
        {"index_elements": ("artifact_id",), "name": "ptg2_artifact_blob_artifact_idx"},
    ]

    artifact_id = Column(String(96))
    chunk_no = Column(Integer)
    compression = Column(String(32))
    payload = Column(LargeBinary)
    raw_byte_count = Column(Integer)
    byte_count = Column(Integer)
    created_at = Column(DateTime)

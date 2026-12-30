# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for PTG2 normalized plans, rate sets, provider groups, serving rates, and price sets."""

import os

from sqlalchemy import (
    ARRAY,
    DATE,
    JSON,
    TEXT,
    BigInteger,
    Column,
    DateTime,
    Float,
    Integer,
    PrimaryKeyConstraint,
    String,
)

from db.connection import Base
from db.json_mixin import JSONOutputMixin
from db.models.schema_helpers import PTG2_DATABASE_SCHEMA

__all__ = (
    "PTG2Plan",
    "PTG2PlanAlias",
    "PTG2PlanMonth",
    "PTG2PlanRateSet",
    "PTG2RateSetContext",
    "PTG2RateSet",
    "PTG2FactChunk",
    "PTG2RatePack",
    "PTG2ProviderGroup",
    "PTG2ProviderSet",
    "PTG2ProviderSetMember",
    "PTG2ProviderGroupMember",
    "PTG2ProviderSetComponent",
    "PTG2ProviderSetEntry",
    "PTG2ProviderEntryComponent",
    "PTG2ProviderLocation",
    "PTG2ServingRateCompact",
    "PTG2ServingRate",
    "PTG2LocationSet",
    "PTG2LocationSetMember",
    "PTG2Procedure",
    "PTG2RelatedCodeSet",
    "PTG2PriceCodeSet",
    "PTG2PriceAtom",
    "PTG2PriceSet",
    "PTG2PriceSetEntry",
    "PTG2SourceTrace",
    "PTG2SourceTraceSet",
    "PTG2Confidence",
    "PTG2Capability",
    "PTG2GCCandidate",
)


class PTG2Plan(Base, JSONOutputMixin):
    __tablename__ = "ptg2_plan"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_hash"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["plan_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("hash_prefix",), "name": "ptg2_plan_prefix_idx"},
        {"index_elements": ("plan_id",), "name": "ptg2_plan_id_idx"},
        {"index_elements": ("plan_name",), "name": "ptg2_plan_name_idx"},
    ]

    plan_hash = Column(String(64))
    hash_prefix = Column(String(16))
    plan_id = Column(String(64))
    plan_id_type = Column(String(32))
    plan_name = Column(String)
    plan_market_type = Column(String(32))
    issuer_name = Column(String)
    plan_sponsor_name = Column(String)
    canonical_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2PlanAlias(Base, JSONOutputMixin):
    __tablename__ = "ptg2_plan_alias"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("alias_hash"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["alias_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("plan_hash",), "name": "ptg2_plan_alias_plan_idx"},
        {"index_elements": ("alias_type", "alias_value"), "name": "ptg2_plan_alias_value_idx"},
    ]

    alias_hash = Column(String(64))
    plan_hash = Column(String(64))
    alias_type = Column(String(32))
    alias_value = Column(String)
    created_at = Column(DateTime)


class PTG2PlanMonth(Base, JSONOutputMixin):
    __tablename__ = "ptg2_plan_month"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_month_id"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["plan_month_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("snapshot_id",), "name": "ptg2_plan_month_snapshot_idx"},
        {"index_elements": ("plan_hash", "import_month"), "name": "ptg2_plan_month_plan_idx"},
    ]

    plan_month_id = Column(String(96))
    snapshot_id = Column(String(96))
    plan_hash = Column(String(64))
    import_month = Column(DATE)
    created_at = Column(DateTime)


class PTG2PlanRateSet(Base, JSONOutputMixin):
    __tablename__ = "ptg2_plan_rate_set"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_rate_set_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_rate_set_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("plan_month_id",), "name": "ptg2_plan_rate_set_month_idx"},
        {"index_elements": ("rate_set_hash",), "name": "ptg2_plan_rate_set_rate_idx"},
    ]

    plan_rate_set_id = Column(String(96))
    plan_month_id = Column(String(96))
    rate_set_hash = Column(String(64))
    domain = Column(String(64))
    created_at = Column(DateTime)


class PTG2RateSetContext(Base, JSONOutputMixin):
    __tablename__ = "ptg2_rate_set_context"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("context_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["context_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("hash_prefix",), "name": "ptg2_rate_context_prefix_idx"},
        {"index_elements": ("domain",), "name": "ptg2_rate_context_domain_idx"},
    ]

    context_hash = Column(String(64))
    hash_prefix = Column(String(16))
    domain = Column(String(64))
    canonical_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2RateSet(Base, JSONOutputMixin):
    __tablename__ = "ptg2_rate_set"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("rate_set_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["rate_set_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("hash_prefix",), "name": "ptg2_rate_set_prefix_idx"},
        {"index_elements": ("context_hash",), "name": "ptg2_rate_set_context_idx"},
    ]

    rate_set_hash = Column(String(64))
    hash_prefix = Column(String(16))
    context_hash = Column(String(64))
    chunk_hashes = Column(ARRAY(String))
    canonical_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2FactChunk(Base, JSONOutputMixin):
    __tablename__ = "ptg2_fact_chunk"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("fact_chunk_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["fact_chunk_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("hash_prefix",), "name": "ptg2_fact_chunk_prefix_idx"},
        {"index_elements": ("context_hash", "domain", "procedure_hash"), "name": "ptg2_fact_chunk_lookup_idx"},
        {"index_elements": ("provider_bucket",), "name": "ptg2_fact_chunk_bucket_idx"},
    ]

    fact_chunk_hash = Column(String(64))
    hash_prefix = Column(String(16))
    context_hash = Column(String(64))
    domain = Column(String(64))
    procedure_hash = Column(String(64))
    provider_bucket = Column(String(32))
    rate_pack_hashes = Column(ARRAY(String))
    canonical_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2RatePack(Base, JSONOutputMixin):
    __tablename__ = "ptg2_rate_pack"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("rate_pack_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["rate_pack_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("hash_prefix",), "name": "ptg2_rate_pack_prefix_idx"},
        {"index_elements": ("context_hash",), "name": "ptg2_rate_pack_context_idx"},
        {"index_elements": ("procedure_hash",), "name": "ptg2_rate_pack_procedure_idx"},
        {"index_elements": ("provider_set_hash",), "name": "ptg2_rate_pack_provider_idx"},
    ]

    rate_pack_hash = Column(String(64))
    hash_prefix = Column(String(16))
    context_hash = Column(String(64))
    domain = Column(String(64))
    procedure_hash = Column(String(64))
    provider_set_hash = Column(String(64))
    price_set_hash = Column(String(64))
    source_trace_set_hash = Column(String(64))
    canonical_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2ProviderGroup(Base, JSONOutputMixin):
    __tablename__ = "ptg2_provider_group"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("provider_group_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_group_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("hash_prefix",), "name": "ptg2_provider_group_prefix_idx"},
        {"index_elements": ("tin_value",), "name": "ptg2_provider_group_tin_idx"},
        {"index_elements": ("provider_count",), "name": "ptg2_provider_group_count_idx"},
    ]

    provider_group_hash = Column(BigInteger)
    hash_prefix = Column(String(16))
    provider_count = Column(Integer)
    npi = Column(ARRAY(BigInteger))
    tin_type = Column(String(16))
    tin_value = Column(String(64))
    tin_business_name = Column(String)
    canonical_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2ProviderSet(Base, JSONOutputMixin):
    __tablename__ = "ptg2_provider_set"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("provider_set_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_set_hash"]
    __my_additional_indexes__ = [{"index_elements": ("provider_count",), "name": "ptg2_provider_set_count_idx"}]

    provider_set_hash = Column(String(64))
    provider_count = Column(Integer)
    created_at = Column(DateTime)


class PTG2ProviderSetMember(Base, JSONOutputMixin):
    __tablename__ = "ptg2_provider_set_member"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("provider_set_hash", "npi"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_set_hash", "npi"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi",), "name": "ptg2_provider_set_member_npi_idx"},
    ]

    provider_set_hash = Column(String(64))
    npi = Column(BigInteger)


class PTG2ProviderGroupMember(Base, JSONOutputMixin):
    __tablename__ = "ptg2_provider_group_member"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("provider_group_hash", "npi"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_group_hash", "npi"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi", "provider_group_hash"), "name": "ptg2_provider_group_member_npi_idx"},
    ]

    provider_group_hash = Column(BigInteger)
    npi = Column(BigInteger)


class PTG2ProviderSetComponent(Base, JSONOutputMixin):
    __tablename__ = "ptg2_provider_set_component"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("provider_set_hash", "provider_group_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_set_hash", "provider_group_hash"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("provider_group_hash", "provider_set_hash"),
            "name": "ptg2_provider_set_component_group_idx",
        },
    ]

    provider_set_hash = Column(String(64))
    provider_group_hash = Column(BigInteger)


class PTG2ProviderSetEntry(Base, JSONOutputMixin):
    __tablename__ = "ptg2_provider_set_entry"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("provider_set_hash", "provider_entry_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_set_hash", "provider_entry_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("provider_entry_hash", "provider_set_hash"), "name": "ptg2_provider_set_entry_entry_idx"},
    ]

    provider_set_hash = Column(String(64))
    provider_entry_hash = Column(BigInteger)


class PTG2ProviderEntryComponent(Base, JSONOutputMixin):
    __tablename__ = "ptg2_provider_entry_component"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("provider_entry_hash", "provider_group_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_entry_hash", "provider_group_hash"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("provider_group_hash", "provider_entry_hash"),
            "name": "ptg2_provider_entry_component_group_idx",
        },
    ]

    provider_entry_hash = Column(BigInteger)
    provider_group_hash = Column(BigInteger)


class PTG2ProviderLocation(Base, JSONOutputMixin):
    __tablename__ = "ptg2_provider_location"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("location_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["location_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi",), "name": "ptg2_provider_location_npi_idx"},
        {"index_elements": ("zip5", "npi"), "name": "ptg2_provider_location_zip_npi_idx"},
        {"index_elements": ("state", "city_norm", "npi"), "name": "ptg2_provider_location_state_city_npi_idx"},
    ]

    location_hash = Column(String(64))
    npi = Column(BigInteger)
    state = Column(String(64))
    city = Column(String)
    city_norm = Column(String)
    zip5 = Column(String(5))
    lat = Column(Float)
    lon = Column(Float)
    location_source = Column(String(64))
    confidence_code = Column(String(64))
    address_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2ServingRateCompact(Base, JSONOutputMixin):
    __tablename__ = "ptg2_serving_rate_compact"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("serving_rate_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["serving_rate_id"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("snapshot_id", "plan_id", "reported_code"),
            "name": "ptg2_serving_rate_compact_reported_idx",
        },
        {"index_elements": ("snapshot_id", "plan_id", "procedure_code"), "name": "ptg2_serving_rate_compact_hp_idx"},
        {
            "index_elements": (
                "snapshot_id",
                "plan_id",
                "reported_code",
                "provider_count DESC",
                "serving_rate_id",
            ),
            "name": "ptg2_serving_rate_compact_reported_order_idx",
        },
        {
            "index_elements": (
                "snapshot_id",
                "plan_id",
                "procedure_code",
                "provider_count DESC",
                "serving_rate_id",
            ),
            "name": "ptg2_serving_rate_compact_hp_order_idx",
        },
        {"index_elements": ("provider_set_hash",), "name": "ptg2_serving_rate_compact_provider_idx"},
        {"index_elements": ("price_set_hash",), "name": "ptg2_serving_rate_compact_price_idx"},
    ]

    serving_rate_id = Column(String(64))
    snapshot_id = Column(String(96))
    plan_id = Column(String(64))
    procedure_hash = Column(String(64))
    procedure_code = Column(BigInteger)
    reported_code_system = Column(String(64))
    reported_code = Column(String(64))
    provider_set_hash = Column(String(64))
    provider_count = Column(Integer)
    price_set_hash = Column(String(64))
    source_trace_set_hash = Column(String(64))
    network_names = Column(ARRAY(String))
    created_at = Column(DateTime)


class PTG2ServingRate(Base, JSONOutputMixin):
    __tablename__ = "ptg2_serving_rate"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("serving_rate_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["serving_rate_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("snapshot_id", "plan_id", "billing_code"), "name": "ptg2_serving_rate_lookup_idx"},
        {"index_elements": ("snapshot_id", "plan_id", "procedure_code"), "name": "ptg2_serving_rate_hp_lookup_idx"},
        {
            "index_elements": (
                "snapshot_id",
                "plan_id",
                "billing_code",
                "provider_count DESC",
                "provider_set_count DESC",
                "serving_rate_id",
            ),
            "name": "ptg2_serving_rate_lookup_order_idx",
        },
        {
            "index_elements": (
                "snapshot_id",
                "plan_id",
                "procedure_code",
                "provider_count DESC",
                "provider_set_count DESC",
                "serving_rate_id",
            ),
            "name": "ptg2_serving_rate_hp_lookup_order_idx",
        },
        {"index_elements": ("snapshot_id", "plan_id"), "name": "ptg2_serving_rate_plan_idx"},
        {"index_elements": ("snapshot_id", "billing_code"), "name": "ptg2_serving_rate_code_idx"},
        {
            "index_elements": ("snapshot_id", "reported_code_system", "reported_code"),
            "name": "ptg2_serving_rate_reported_code_idx",
        },
        {
            "index_elements": (
                "snapshot_id",
                "plan_id",
                "reported_code_system",
                "reported_code",
                "provider_count DESC",
                "provider_set_count DESC",
                "serving_rate_id",
            ),
            "name": "ptg2_serving_rate_reported_order_idx",
        },
        {"index_elements": ("provider_set_hash",), "name": "ptg2_serving_rate_provider_idx"},
    ]

    serving_rate_id = Column(String(64))
    snapshot_id = Column(String(96))
    plan_id = Column(String(64))
    plan_name = Column(String)
    plan_id_type = Column(String(32))
    plan_market_type = Column(String(32))
    issuer_name = Column(String)
    plan_sponsor_name = Column(String)
    procedure_code = Column(BigInteger)
    reported_code_system = Column(String(64))
    reported_code = Column(String(64))
    billing_code = Column(String(64))
    billing_code_type = Column(String(64))
    procedure_name = Column(String)
    procedure_description = Column(String)
    procedure_display_name = Column(String)
    rate_pack_hash = Column(String(64))
    provider_set_hash = Column(String(64))
    provider_set_hashes = Column(ARRAY(String))
    provider_count = Column(Integer)
    provider_set_count = Column(Integer)
    price_set_hash = Column(String(64))
    source_trace_set_hash = Column(String(64))
    network_names = Column(ARRAY(String))
    confidence_code = Column(String(64))
    prices = Column(JSON)
    source_trace = Column(JSON)
    confidence = Column(JSON)
    created_at = Column(DateTime)


class PTG2LocationSet(Base, JSONOutputMixin):
    __tablename__ = "ptg2_location_set"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("location_set_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["location_set_hash"]
    __my_additional_indexes__ = [{"index_elements": ("hash_prefix",), "name": "ptg2_location_set_prefix_idx"}]

    location_set_hash = Column(String(64))
    hash_prefix = Column(String(16))
    location_count = Column(Integer)
    canonical_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2LocationSetMember(Base, JSONOutputMixin):
    __tablename__ = "ptg2_location_set_member"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("location_set_hash", "location_ordinal"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["location_set_hash", "location_ordinal"]

    location_set_hash = Column(String(64))
    location_ordinal = Column(Integer)
    npi = Column(BigInteger)
    address_payload = Column(JSON)


class PTG2Procedure(Base, JSONOutputMixin):
    __tablename__ = "ptg2_procedure"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("procedure_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["procedure_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("billing_code_type", "billing_code"), "name": "ptg2_procedure_code_idx"}
    ]

    procedure_hash = Column(String(64))
    billing_code_type = Column(String(64))
    billing_code_type_version = Column(String(64))
    billing_code = Column(String(64))
    name = Column(String)
    description = Column(String)
    created_at = Column(DateTime)


class PTG2RelatedCodeSet(Base, JSONOutputMixin):
    __tablename__ = "ptg2_related_code_set"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("related_code_set_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["related_code_set_hash"]
    __my_additional_indexes__ = [{"index_elements": ("hash_prefix",), "name": "ptg2_related_code_set_prefix_idx"}]

    related_code_set_hash = Column(String(64))
    hash_prefix = Column(String(16))
    bundled_codes = Column(JSON)
    covered_codes = Column(JSON)
    canonical_payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2PriceCodeSet(Base, JSONOutputMixin):
    __tablename__ = "ptg2_price_code_set"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("code_set_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["code_set_hash"]

    code_set_hash = Column(String(64))
    codes = Column(ARRAY(String))
    created_at = Column(DateTime)


class PTG2PriceAtom(Base, JSONOutputMixin):
    __tablename__ = "ptg2_price_atom"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("price_atom_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["price_atom_hash"]
    __my_additional_indexes__ = [{"index_elements": ("billing_class",), "name": "ptg2_price_atom_class_idx"}]

    price_atom_hash = Column(String(64))
    negotiated_type = Column(String(64))
    negotiated_rate = Column(String)
    expiration_date = Column(DATE)
    service_code_set_hash = Column(String(64))
    billing_class = Column(String(32))
    setting = Column(String(32))
    billing_code_modifier_set_hash = Column(String(64))
    additional_information = Column(String)
    created_at = Column(DateTime)


class PTG2PriceSet(Base, JSONOutputMixin):
    __tablename__ = "ptg2_price_set"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("price_set_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["price_set_hash"]

    price_set_hash = Column(String(64))
    created_at = Column(DateTime)


class PTG2PriceSetEntry(Base, JSONOutputMixin):
    __tablename__ = "ptg2_price_set_entry"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("price_set_hash", "price_atom_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["price_set_hash", "price_atom_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("price_atom_hash", "price_set_hash"), "name": "ptg2_price_set_entry_atom_idx"},
    ]

    price_set_hash = Column(String(64))
    price_atom_hash = Column(String(64))
    created_at = Column(DateTime)


class PTG2SourceTrace(Base, JSONOutputMixin):
    __tablename__ = "ptg2_source_trace"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("source_trace_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["source_trace_hash"]
    __my_additional_indexes__ = [{"index_elements": ("source_file_version_id",), "name": "ptg2_source_trace_file_idx"}]

    source_trace_hash = Column(String(64))
    source_file_version_id = Column(String(96))
    original_url = Column(String)
    canonical_url = Column(String)
    json_pointer = Column(String)
    line_number = Column(Integer)
    created_at = Column(DateTime)


class PTG2SourceTraceSet(Base, JSONOutputMixin):
    __tablename__ = "ptg2_source_trace_set"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("source_trace_set_hash"),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["source_trace_set_hash"]

    source_trace_set_hash = Column(String(64))
    source_trace_hashes = Column(ARRAY(String))
    created_at = Column(DateTime)


class PTG2Confidence(Base, JSONOutputMixin):
    __tablename__ = "ptg2_confidence"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("confidence_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["confidence_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("entity_type", "entity_hash"), "name": "ptg2_confidence_entity_idx"},
        {"index_elements": ("confidence_code",), "name": "ptg2_confidence_code_idx"},
    ]

    confidence_hash = Column(String(64))
    entity_type = Column(String(64))
    entity_hash = Column(String(64))
    confidence_code = Column(String(64))
    confidence_label = Column(String)
    confidence_score = Column(Float)
    acceptance_statement = Column(TEXT)
    payload = Column(JSON)
    created_at = Column(DateTime)


class PTG2Capability(Base, JSONOutputMixin):
    __tablename__ = "ptg2_capability"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("capability_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["capability_hash"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi",), "name": "ptg2_capability_npi_idx"},
        {"index_elements": ("procedure_hash",), "name": "ptg2_capability_procedure_idx"},
    ]

    capability_hash = Column(String(64))
    npi = Column(BigInteger)
    procedure_hash = Column(String(64))
    capability_family = Column(String(64))
    capability_score = Column(Float)
    evidence = Column(JSON)
    created_at = Column(DateTime)


class PTG2GCCandidate(Base, JSONOutputMixin):
    __tablename__ = "ptg2_gc_candidate"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("gc_candidate_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["gc_candidate_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("artifact_kind",), "name": "ptg2_gc_candidate_kind_idx"},
        {"index_elements": ("status",), "name": "ptg2_gc_candidate_status_idx"},
    ]

    gc_candidate_id = Column(String(96))
    artifact_kind = Column(String(64))
    storage_uri = Column(String)
    reason = Column(String)
    status = Column(String(32))
    checksum_verified_at = Column(DateTime)
    deleted_at = Column(DateTime)
    created_at = Column(DateTime)
    payload = Column(JSON)

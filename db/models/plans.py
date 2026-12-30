# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for issuers, health plans, benefits, formularies, and release revisions."""

import os

from sqlalchemy import (
    ARRAY,
    DATE,
    JSON,
    SMALLINT,
    TIMESTAMP,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    Float,
    Index,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    String,
    text,
)

from db.connection import Base
from db.json_mixin import JSONOutputMixin
from db.models.schema_helpers import PTG2_DATABASE_SCHEMA

__all__ = (
    "Issuer",
    "PlanFormulary",
    "PlanIndividual",
    "PlanFacility",
    "Plan",
    "PlanAttributes",
    "PlanBenefits",
    "PlanBenefitsMarketplace",
    "PlanRatingAreas",
    "PlanPrices",
    "PlanTransparency",
    "PlanNPIRaw",
    "PlanNetworkTierRaw",
    "PlanDrugRaw",
    "PlanDrugStats",
    "PlanDrugTierStats",
    "PlanSearchSummary",
    "PlanReleaseServingRevision",
)


class Issuer(Base, JSONOutputMixin):
    __tablename__ = "issuer"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("issuer_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["issuer_id"]
    state = Column(String(2))
    issuer_id = Column(Integer)
    issuer_name = Column(String)
    issuer_marketing_name = Column(String)
    mrf_url = Column(String)
    data_contact_email = Column(String)


class PlanFormulary(Base, JSONOutputMixin):
    __tablename__ = "plan_formulary"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "year", "drug_tier", "pharmacy_type"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "year", "drug_tier", "pharmacy_type"]
    plan_id = Column(String(14), nullable=False)
    year = Column(Integer)
    drug_tier = Column(String)
    mail_order = Column(Boolean)
    pharmacy_type = Column(String)
    copay_amount = Column(Float)
    copay_opt = Column(String)
    coinsurance_rate = Column(Float)
    coinsurance_opt = Column(String)


class PlanIndividual(Base, JSONOutputMixin):
    __tablename__ = "plan_individual"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "year", "drug_tier", "pharmacy_type"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "year", "drug_tier", "pharmacy_type"]
    __my_additional_indexes__ = [{"index_elements": ("int_code",)}, {"index_elements": ("display_name",)}]
    plan_id = Column(String(14), nullable=False)
    year = Column(Integer)
    drug_tier = Column(String)
    mail_order = Column(Boolean)
    pharmacy_type = Column(String)
    copay_amount = Column(Float)
    copay_opt = Column(String)
    coinsurance_rate = Column(Float)
    coinsurance_opt = Column(String)


class PlanFacility(Base, JSONOutputMixin):
    __tablename__ = "plan_facility"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "year", "drug_tier", "pharmacy_type"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "year", "drug_tier", "pharmacy_type"]
    __my_additional_indexes__ = [{"index_elements": ("int_code",)}, {"index_elements": ("display_name",)}]
    plan_id = Column(String(14), nullable=False)
    year = Column(Integer)
    drug_tier = Column(String)
    mail_order = Column(Boolean)
    pharmacy_type = Column(String)
    copay_amount = Column(Float)
    copay_opt = Column(String)
    coinsurance_rate = Column(Float)
    coinsurance_opt = Column(String)


class Plan(Base, JSONOutputMixin):
    __tablename__ = "plan"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "year"]
    __my_additional_indexes__ = [
        {"index_elements": ("state",), "name": "plan_lookup_by_state"},
        {"index_elements": ("issuer_id",), "name": "plan_lookup_by_issuer"},
        {"index_elements": ("year",), "name": "plan_lookup_by_year"},
        {"index_elements": ("issuer_id", "year"), "name": "plan_lookup_by_issuer_year"},
    ]
    plan_id = Column(String(14), nullable=False)  # len == 14
    year = Column(Integer)
    issuer_id = Column(Integer)
    state = Column(String(2))
    plan_id_type = Column(String)
    marketing_name = Column(String)
    summary_url = Column(String)
    marketing_url = Column(String)
    formulary_url = Column(String)
    plan_contact = Column(String)
    network = Column(ARRAY(String))
    benefits = Column(ARRAY(JSON))
    last_updated_on = Column(TIMESTAMP)
    checksum = Column(Integer)


class PlanAttributes(Base, JSONOutputMixin):
    __tablename__ = "plan_attributes"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("full_plan_id", "year", "attr_name"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["full_plan_id", "year", "attr_name"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("full_plan_id gin_trgm_ops", "year"),
            "using": "gin",
            "name": "find_all_variants",
        },
        {
            "index_elements": ("plan_id", "year", "attr_name"),
            "name": "plan_attributes_plan_year_attr_idx",
        },
        {
            "index_elements": ("plan_id", "year"),
            "name": "plan_attributes_plan_year_idx",
        },
    ]
    plan_id = Column(String(14))
    full_plan_id = Column(String(17), nullable=False)
    year = Column(Integer)
    attr_name = Column(String)
    attr_value = Column(String)


class PlanBenefits(Base, JSONOutputMixin):
    __tablename__ = "plan_benefits"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("full_plan_id", "year", "benefit_name"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["full_plan_id", "year", "benefit_name"]
    __my_additional_indexes__ = [
        {"index_elements": ("plan_id", "year", "benefit_name"), "name": "plan_benefits_plan_year_benefit_idx"},
        {"index_elements": ("plan_id", "year"), "name": "plan_benefits_plan_year_idx"},
        {
            "index_elements": ("full_plan_id varchar_pattern_ops", "year"),
            "name": "plan_benefits_full_plan_id_pattern_year_idx",
        },
    ]
    plan_id = Column(String(14), nullable=False)
    full_plan_id = Column(String(17), nullable=False)
    year = Column(Integer)
    benefit_name = Column(String)
    copay_inn_tier1 = Column(String)
    copay_inn_tier2 = Column(String)
    copay_outof_net = Column(String)
    coins_inn_tier1 = Column(String)
    coins_inn_tier2 = Column(String)
    coins_outof_net = Column(String)
    is_ehb = Column(Boolean)
    is_covered = Column(Boolean)
    quant_limit_on_svc = Column(Boolean)
    limit_qty = Column(Float)
    limit_unit = Column(String)
    exclusions = Column(String)
    explanation = Column(String)
    ehb_var_reason = Column(String)
    is_excl_from_inn_mo = Column(Boolean)
    is_excl_from_oon_mo = Column(Boolean)


class PlanBenefitsMarketplace(Base, JSONOutputMixin):
    __tablename__ = "plan_benefits_marketplace"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "year", "checksum"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "year", "checksum"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("plan_id", "year", "benefit_name"),
            "name": "plan_year_benefit",
        },
        {
            "index_elements": ("issuer_id", "year", "benefit_name"),
            "name": "issuer_year_benefit",
        },
        {
            "index_elements": ("benefit_name",),
            "name": "benefit_name",
        },
    ]

    plan_id = Column(String(14), nullable=False)
    year = Column(Integer, nullable=False)
    issuer_id = Column(Integer)
    benefit_position = Column(Integer, nullable=False, server_default="0")
    benefit_name = Column(String, nullable=False)
    benefit_label = Column(String)
    benefit_value_text = Column(String)
    benefit_value_bool = Column(Boolean)
    benefit_value_number = Column(Float)
    benefit_value_json = Column(JSON)
    benefit_item_json = Column(JSON)
    last_updated_on = Column(TIMESTAMP)
    checksum = Column(Integer, nullable=False)


class PlanRatingAreas(Base, JSONOutputMixin):
    __tablename__ = "plan_rating_areas"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("county", "zip3", "state", "market"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["county", "zip3", "state", "market"]

    state = Column(String(2))
    rating_area_id = Column(String)
    county = Column(String)
    zip3 = Column(String)
    market = Column(String)


class PlanPrices(Base, JSONOutputMixin):
    __tablename__ = "plan_prices"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "year", "checksum"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = [
        "plan_id",
        "year",
        "checksum",
    ]
    __my_additional_indexes__ = [
        {
            "index_elements": ("state", "year", "min_age", "max_age", "rating_area_id", "couple"),
            "using": "gin",
            "name": "find_plan",
        }
    ]

    plan_id = Column(String(14), nullable=False)
    year = Column(Integer)
    state = Column(String(2))
    checksum = Column(Integer)
    rate_effective_date = Column(DATE)
    rate_expiration_date = Column(DATE)
    rating_area_id = Column(String)
    tobacco = Column(String)
    min_age = Column(SMALLINT)
    max_age = Column(SMALLINT)
    individual_rate = Column(Numeric(scale=2, precision=8, asdecimal=False, decimal_return_scale=None))
    individual_tobacco_rate = Column(Numeric(scale=2, precision=8, asdecimal=False, decimal_return_scale=None))
    couple = Column(Numeric(scale=2, precision=8, asdecimal=False, decimal_return_scale=None))
    primary_subscriber_and_one_dependent = Column(
        Numeric(scale=2, precision=8, asdecimal=False, decimal_return_scale=None)
    )
    primary_subscriber_and_two_dependents = Column(
        Numeric(scale=2, precision=8, asdecimal=False, decimal_return_scale=None)
    )
    primary_subscriber_and_three_or_more_dependents = Column(
        Numeric(scale=2, precision=8, asdecimal=False, decimal_return_scale=None)
    )
    couple_and_one_dependent = Column(Numeric(scale=2, precision=8, asdecimal=False, decimal_return_scale=None))
    couple_and_two_dependents = Column(Numeric(scale=2, precision=8, asdecimal=False, decimal_return_scale=None))
    couple_and_three_or_more_dependents = Column(
        Numeric(scale=2, precision=8, asdecimal=False, decimal_return_scale=None)
    )


class PlanTransparency(Base, JSONOutputMixin):
    __tablename__ = "plan_transparency"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "year"]
    state = Column(String(2))
    issuer_name = Column(String)
    issuer_id = Column(Integer)
    new_issuer_to_exchange = Column(Boolean)
    sadp_only = Column(Boolean)
    plan_id = Column(String(14), nullable=False)  # len == 14
    year = Column(Integer)
    qhp_sadp = Column(String)
    plan_type = Column(String)
    metal = Column(String)
    claims_payment_policies_url = Column(String)


class PlanNPIRaw(Base, JSONOutputMixin):
    __tablename__ = "plan_npi_raw"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi", "checksum_network"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "checksum_network"]
    __my_additional_indexes__ = [
        {"index_elements": ("issuer_id", "network_tier", "year"), "using": "gin"},
        {"index_elements": ("issuer_id", "year", "checksum_network", "npi"), "name": "issuer_year_checksum_npi"},
    ]
    npi = Column(BigInteger)
    checksum_network = Column(BigInteger)
    type = Column(String)
    last_updated_on = Column(TIMESTAMP)
    network_tier = Column(String)
    issuer_id = Column(Integer)
    year = Column(Integer)
    name_or_facility_name = Column(String)
    prefix = Column(String)
    first_name = Column(String)
    middle_name = Column(String)
    last_name = Column(String)
    suffix = Column(String)
    addresses = Column(ARRAY(JSON))
    specialty_or_facility_type = Column(ARRAY(String))
    accepting = Column(String)
    gender = Column(String)
    languages = Column(ARRAY(String))


class PlanNetworkTierRaw(Base, JSONOutputMixin):
    __tablename__ = "plan_networktier"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "checksum_network"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "checksum_network"]
    __my_additional_indexes__ = [
        {"index_elements": ("issuer_id", "network_tier", "year"), "using": "gin"},
        {"index_elements": ("checksum_network",), "using": "gin"},
    ]

    plan_id = Column(String(14))
    network_tier = Column(String)
    issuer_id = Column(Integer)
    year = Column(Integer)
    checksum_network = Column(BigInteger)


class PlanDrugRaw(Base, JSONOutputMixin):
    __tablename__ = "plan_drug_raw"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "rxnorm_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "rxnorm_id"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("plan_id", "drug_tier"),
            "using": "gin",
            "name": "plan_drug_tier_lookup",
        },
        {
            "index_elements": ("rxnorm_id",),
            "name": "plan_drug_rxnorm_lookup",
        },
    ]

    plan_id = Column(String(14), nullable=False)
    plan_id_type = Column(String)
    rxnorm_id = Column(String, nullable=False)
    drug_name = Column(String)
    drug_tier = Column(String)
    prior_authorization = Column(Boolean)
    step_therapy = Column(Boolean)
    quantity_limit = Column(Boolean)
    last_updated_on = Column(TIMESTAMP)


class PlanDrugStats(Base, JSONOutputMixin):
    __tablename__ = "plan_drug_stats"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id"]
    plan_id = Column(String(14), nullable=False)
    total_drugs = Column(Integer, nullable=False, default=0)
    auth_required = Column(Integer, nullable=False, default=0)
    auth_not_required = Column(Integer, nullable=False, default=0)
    step_required = Column(Integer, nullable=False, default=0)
    step_not_required = Column(Integer, nullable=False, default=0)
    quantity_limit = Column(Integer, nullable=False, default=0)
    quantity_no_limit = Column(Integer, nullable=False, default=0)
    last_updated_on = Column(TIMESTAMP)


class PlanDrugTierStats(Base, JSONOutputMixin):
    __tablename__ = "plan_drug_tier_stats"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "drug_tier"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "drug_tier"]
    plan_id = Column(String(14), nullable=False)
    drug_tier = Column(String, nullable=False)
    drug_count = Column(Integer, nullable=False, default=0)


class PlanSearchSummary(Base, JSONOutputMixin):
    __tablename__ = "plan_search_summary"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("plan_id", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["plan_id", "year"]
    __my_additional_indexes__ = [
        {"index_elements": ("state", "year"), "name": "plan_search_summary_state_year_idx"},
        {"index_elements": ("issuer_id", "year"), "name": "plan_search_summary_issuer_year_idx"},
        {"index_elements": ("updated_at",), "name": "plan_search_summary_updated_at_idx"},
    ]
    plan_id = Column(String(14), nullable=False)
    year = Column(Integer, nullable=False)
    state = Column(String(2))
    issuer_id = Column(Integer)
    marketing_name = Column(String)
    market_coverage = Column(String)
    is_on_exchange = Column(Boolean)
    is_off_exchange = Column(Boolean)
    is_hsa = Column(Boolean)
    is_dental_only = Column(Boolean)
    is_catastrophic = Column(Boolean)
    has_adult_dental = Column(Boolean)
    has_child_dental = Column(Boolean)
    has_adult_vision = Column(Boolean)
    has_child_vision = Column(Boolean)
    telehealth_supported = Column(Boolean)
    deductible_inn_individual = Column(Float)
    moop_inn_individual = Column(Float)
    premium_min = Column(Float)
    premium_max = Column(Float)
    plan_type = Column(String)
    metal_level = Column(String)
    csr_variation = Column(String)
    attributes = Column(JSON)
    plan_benefits = Column(JSON)
    updated_at = Column(TIMESTAMP)


class PlanReleaseServingRevision(Base, JSONOutputMixin):
    """Engine-local projection of one immutable physical plan release."""

    __tablename__ = "plan_release_serving_revision"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("serving_revision_id"),
        CheckConstraint(
            "expected_binding_count > 0",
            name="plan_release_serving_binding_count_check",
        ),
        CheckConstraint(
            "NOT is_current OR (serving_status = 'published' AND release_status = 'published')",
            name="plan_release_serving_current_state_check",
        ),
        Index(
            "plan_release_serving_current_release_uidx",
            "plan_release_id",
            unique=True,
            postgresql_where=text("is_current"),
        ),
        Index(
            "plan_release_serving_current_plan_uidx",
            "healthporta_plan_id",
            unique=True,
            postgresql_where=text("is_current"),
        ),
        {"schema": PTG2_DATABASE_SCHEMA, "extend_existing": True},
    )
    __my_index_elements__ = ["serving_revision_id"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("healthporta_plan_id", "release_month"),
            "name": "plan_release_serving_plan_idx",
        },
    ]

    serving_revision_id = Column(String(64), nullable=False)
    plan_release_id = Column(String(64), nullable=False)
    healthporta_plan_id = Column(String(64), nullable=False)
    plan_version_id = Column(String(64))
    release_month = Column(String(7), nullable=False)
    release_status = Column(String(16), nullable=False)
    serving_status = Column(String(16), nullable=False)
    is_current = Column(Boolean, nullable=False, default=False)
    expected_binding_count = Column(Integer, nullable=False)
    binding_set_digest = Column(String(64), nullable=False)
    source_manifest = Column(JSON, nullable=False)
    created_at = Column(DateTime(timezone=True))
    published_at = Column(DateTime(timezone=True))
    retired_at = Column(DateTime(timezone=True))

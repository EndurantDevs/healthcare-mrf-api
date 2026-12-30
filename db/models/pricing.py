# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for claims pricing, provider procedures, peer benchmarks, and prescriptions."""

import os

from sqlalchemy import ARRAY, BigInteger, Column, DateTime, Float, Integer, Numeric, PrimaryKeyConstraint, String

from db.connection import Base
from db.json_mixin import JSONOutputMixin

__all__ = (
    "PricingProvider",
    "PricingProcedure",
    "PricingProviderProcedure",
    "PricingProviderProcedureLocation",
    "PricingProviderProcedureCostProfile",
    "PricingProcedurePeerStats",
    "PricingProcedureGeoBenchmark",
    "PricingPrescription",
    "PricingProviderPrescription",
    "PricingProviderPrescriptionAutocomplete",
    "PricingPlacesZcta",
    "PricingProcedureTaxonomySignal",
)


class PricingProvider(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("provider_key"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["provider_key"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi",), "name": "pricing_provider_npi_idx"},
        {"index_elements": ("year",), "name": "pricing_provider_year_idx"},
        {"index_elements": ("year", "npi"), "name": "pricing_provider_year_npi_idx"},
        {"index_elements": ("state", "city"), "name": "pricing_provider_state_city_idx"},
        {"index_elements": ("year", "state", "city"), "name": "pricing_provider_year_state_city_idx"},
        {
            "index_elements": ("year", "state", "city", "provider_type"),
            "name": "pricing_provider_year_state_city_type_idx",
        },
        {"index_elements": ("provider_type",), "name": "pricing_provider_type_idx"},
        {"index_elements": ("year", "lower(provider_type)"), "name": "pricing_provider_year_provider_type_lower_idx"},
        {"index_elements": ("year", "lower(provider_name)"), "name": "pricing_provider_year_provider_name_lower_idx"},
        {
            "index_elements": ("year", "total_allowed_amount DESC"),
            "name": "pricing_provider_year_total_allowed_amount_desc_idx",
        },
        {"index_elements": ("year", "total_services DESC"), "name": "pricing_provider_year_total_services_desc_idx"},
    ]

    provider_key = Column(BigInteger)
    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    provider_name = Column(String)
    first_name = Column(String)
    last_org_name = Column(String)
    credentials = Column(String)
    provider_type = Column(String)
    city = Column(String)
    state = Column(String(2))
    zip5 = Column(String(5))
    country = Column(String)
    total_services = Column(Float)
    total_distinct_hcpcs_codes = Column(Float)
    total_allowed_amount = Column(Numeric(scale=2, precision=16, asdecimal=False, decimal_return_scale=None))
    total_submitted_charges = Column(Float)
    total_beneficiaries = Column(Float)
    med_tot_benes = Column(Float)
    med_tot_srvcs = Column(Float)
    med_tot_allowed_amount = Column(Numeric(scale=2, precision=16, asdecimal=False, decimal_return_scale=None))
    med_tot_standardized_amount = Column(Numeric(scale=2, precision=16, asdecimal=False, decimal_return_scale=None))
    drug_tot_allowed_amount = Column(Numeric(scale=2, precision=16, asdecimal=False, decimal_return_scale=None))
    bene_avg_risk_score = Column(Float)
    bene_avg_age = Column(Float)
    bene_dual_count = Column(Float)
    bene_age_lt65_count = Column(Float)


class PricingProcedure(Base, JSONOutputMixin):
    __tablename__ = "pricing_procedure"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("procedure_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["procedure_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("service_description",), "name": "pricing_procedure_service_description_idx"},
        {"index_elements": ("reported_code",), "name": "pricing_procedure_reported_code_idx"},
        {"index_elements": ("lower(service_description)",), "name": "pricing_procedure_service_description_lower_idx"},
        {"index_elements": ("lower(reported_code)",), "name": "pricing_procedure_reported_code_lower_idx"},
        {
            "index_elements": ("source_year", "lower(service_description)"),
            "name": "pricing_procedure_year_service_description_lower_idx",
        },
    ]

    procedure_code = Column(BigInteger)
    service_description = Column(String)
    reported_code = Column(String)
    avg_submitted_charge = Column(Float)
    avg_allowed_amount = Column(Float)
    avg_payment_amount = Column(Float)
    avg_standardized_amount = Column(Float)
    total_allowed_amount = Column(Float)
    total_services = Column(Float)
    total_beneficiaries = Column(Float)
    source_year = Column(Integer)
    provider_count = Column(Integer, nullable=False, server_default="0")


class PricingProviderProcedure(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_procedure"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year", "procedure_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year", "procedure_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("year", "procedure_code"), "name": "pricing_provider_proc_year_idx"},
        {"index_elements": ("year", "procedure_code", "npi"), "name": "pricing_provider_proc_year_npi_idx"},
        {"index_elements": ("reported_code",), "name": "pricing_provider_proc_reported_code_idx"},
        {"index_elements": ("service_description",), "name": "pricing_provider_proc_service_description_idx"},
        {
            "index_elements": ("year", "lower(reported_code)"),
            "name": "pricing_provider_proc_year_reported_code_lower_idx",
        },
        {
            "index_elements": ("year", "lower(service_description)"),
            "name": "pricing_provider_proc_year_service_description_lower_idx",
        },
        {
            "index_elements": ("year", "npi", "total_allowed_amount DESC"),
            "name": "pricing_provider_proc_year_npi_total_allowed_amount_desc_idx",
        },
        {
            "index_elements": ("year", "procedure_code", "total_allowed_amount DESC", "npi"),
            "name": "pricing_provider_proc_amount_page_idx",
            "staging_name": "amt_page",
        },
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    procedure_code = Column(BigInteger, nullable=False)
    service_description = Column(String)
    reported_code = Column(String)
    total_services = Column(Float)
    total_beneficiary_day_services = Column(Float)
    total_submitted_charges = Column(Float)
    total_allowed_amount = Column(Numeric(scale=2, precision=16, asdecimal=False, decimal_return_scale=None))
    total_beneficiaries = Column(Float)
    ge65_total_services = Column(Float)
    ge65_total_allowed_amount = Column(Float)
    ge65_total_beneficiaries = Column(Float)


class PricingProviderProcedureLocation(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_procedure_location"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("location_key"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["location_key"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi", "year", "procedure_code"), "name": "pricing_provider_loc_lookup_idx"},
        {"index_elements": ("state", "city"), "name": "pricing_provider_loc_state_city_idx"},
        {"index_elements": ("year", "state", "city"), "name": "pricing_provider_loc_year_state_city_idx"},
        {"index_elements": ("year", "zip5"), "name": "pricing_provider_loc_year_zip5_idx"},
    ]

    location_key = Column(BigInteger)
    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    procedure_code = Column(BigInteger, nullable=False)
    place_of_service = Column(String(8))
    city = Column(String)
    state = Column(String(2))
    zip5 = Column(String(5))
    state_fips = Column(String(4))
    country = Column(String)
    reported_code = Column(String)
    drug_ind = Column(String(1))
    total_beneficiaries = Column(Float)
    total_services = Column(Float)
    total_beneficiary_day_services = Column(Float)
    total_allowed_amount = Column(Numeric(scale=2, precision=16, asdecimal=False, decimal_return_scale=None))
    total_standardized_amount = Column(Numeric(scale=2, precision=16, asdecimal=False, decimal_return_scale=None))
    total_submitted_charges = Column(Float)


class PricingProviderProcedureCostProfile(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_procedure_cost_profile"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint(
            "npi",
            "year",
            "procedure_code",
            "geography_scope",
            "geography_value",
            "specialty_key",
            "setting_key",
        ),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = [
        "npi",
        "year",
        "procedure_code",
        "geography_scope",
        "geography_value",
        "specialty_key",
        "setting_key",
    ]
    __my_additional_indexes__ = [
        {"index_elements": ("npi", "procedure_code", "year"), "name": "pricing_provider_proc_cost_npi_proc_year_idx"},
        {
            "index_elements": (
                "procedure_code",
                "setting_key",
                "specialty_key",
                "geography_scope",
                "geography_value",
                "year",
            ),
            "name": "pricing_provider_proc_cost_lookup_idx",
        },
        {
            "index_elements": (
                "geography_scope",
                "geography_value",
                "specialty_key",
                "setting_key",
                "year",
                "avg_submitted_charge",
            ),
            "name": "pricing_provider_proc_cost_geo_avg_idx",
        },
        {
            "index_elements": (
                "procedure_code",
                "setting_key",
                "specialty_key",
                "geography_value",
                "year",
                "claim_count",
                "avg_submitted_charge",
            ),
            "name": "pricing_provider_proc_cost_zip_dynamic_idx",
            "where": "geography_scope = 'zip5'",
        },
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    procedure_code = Column(BigInteger, nullable=False)
    geography_scope = Column(String(16), nullable=False)
    geography_value = Column(String(128), nullable=False)
    specialty_key = Column(String(128), nullable=False)
    setting_key = Column(String(64), nullable=False)
    claim_count = Column(Float)
    total_submitted_charge = Column(Numeric(scale=2, precision=18, asdecimal=False, decimal_return_scale=None))
    avg_submitted_charge = Column(Numeric(scale=4, precision=18, asdecimal=False, decimal_return_scale=None))
    updated_at = Column(DateTime)


class PricingProcedurePeerStats(Base, JSONOutputMixin):
    __tablename__ = "pricing_procedure_peer_stats"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint(
            "procedure_code",
            "year",
            "geography_scope",
            "geography_value",
            "specialty_key",
            "setting_key",
        ),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = [
        "procedure_code",
        "year",
        "geography_scope",
        "geography_value",
        "specialty_key",
        "setting_key",
    ]
    __my_additional_indexes__ = [
        {
            "index_elements": (
                "procedure_code",
                "setting_key",
                "specialty_key",
                "geography_scope",
                "geography_value",
                "year",
            ),
            "name": "pricing_proc_peer_stats_lookup_idx",
        },
        {
            "index_elements": (
                "geography_scope",
                "geography_value",
                "setting_key",
                "specialty_key",
                "year",
                "procedure_code",
            ),
            "name": "pricing_proc_peer_stats_geo_idx",
        },
    ]

    procedure_code = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    geography_scope = Column(String(16), nullable=False)
    geography_value = Column(String(128), nullable=False)
    specialty_key = Column(String(128), nullable=False)
    setting_key = Column(String(64), nullable=False)
    provider_count = Column(Integer)
    min_claim_count = Column(Float)
    max_claim_count = Column(Float)
    p10 = Column(Numeric(scale=4, precision=18, asdecimal=False, decimal_return_scale=None))
    p20 = Column(Numeric(scale=4, precision=18, asdecimal=False, decimal_return_scale=None))
    p40 = Column(Numeric(scale=4, precision=18, asdecimal=False, decimal_return_scale=None))
    p50 = Column(Numeric(scale=4, precision=18, asdecimal=False, decimal_return_scale=None))
    p60 = Column(Numeric(scale=4, precision=18, asdecimal=False, decimal_return_scale=None))
    p80 = Column(Numeric(scale=4, precision=18, asdecimal=False, decimal_return_scale=None))
    p90 = Column(Numeric(scale=4, precision=18, asdecimal=False, decimal_return_scale=None))
    updated_at = Column(DateTime)


class PricingProcedureGeoBenchmark(Base, JSONOutputMixin):
    __tablename__ = "pricing_procedure_geo_benchmark"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("procedure_code", "year", "geography_scope", "geography_value"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["procedure_code", "year", "geography_scope", "geography_value"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("year", "procedure_code", "geography_scope"),
            "name": "pricing_proc_geo_year_proc_scope_idx",
        },
        {
            "index_elements": ("year", "geography_scope", "geography_value"),
            "name": "pricing_proc_geo_year_scope_value_idx",
        },
    ]

    procedure_code = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    geography_scope = Column(String(16), nullable=False)  # national | state
    geography_value = Column(String(16), nullable=False)  # US or 2-char state
    total_services = Column(Float)
    avg_submitted_charge = Column(Float)
    avg_payment_amount = Column(Float)
    avg_standardized_amount = Column(Float)
    updated_at = Column(DateTime)


class PricingPrescription(Base, JSONOutputMixin):
    __tablename__ = "pricing_prescription"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("rx_code_system", "rx_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["rx_code_system", "rx_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("rx_name",), "name": "pricing_prescription_name_idx"},
        {"index_elements": ("generic_name",), "name": "pricing_prescription_generic_idx"},
        {"index_elements": ("brand_name",), "name": "pricing_prescription_brand_idx"},
        {"index_elements": ("source_year",), "name": "pricing_prescription_source_year_idx"},
        {"index_elements": ("lower(rx_name)",), "name": "pricing_prescription_name_lower_idx"},
        {"index_elements": ("lower(generic_name)",), "name": "pricing_prescription_generic_lower_idx"},
        {"index_elements": ("lower(brand_name)",), "name": "pricing_prescription_brand_lower_idx"},
        {"index_elements": ("source_year", "lower(rx_name)"), "name": "pricing_prescription_year_name_lower_idx"},
    ]

    rx_code_system = Column(String(32), nullable=False)
    rx_code = Column(String(64), nullable=False)
    rx_name = Column(String)
    generic_name = Column(String)
    brand_name = Column(String)
    total_claims = Column(Float)
    total_30day_fills = Column(Float)
    total_day_supply = Column(Float)
    total_drug_cost = Column(Numeric(scale=2, precision=16, asdecimal=False, decimal_return_scale=None))
    total_benes = Column(Float)
    source_year = Column(Integer)


class PricingProviderPrescription(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_prescription"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year", "rx_code_system", "rx_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year", "rx_code_system", "rx_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("year", "rx_code_system", "rx_code"), "name": "pricing_provider_rx_year_code_idx"},
        {
            "index_elements": ("year", "rx_code_system", "rx_code", "npi"),
            "name": "pricing_provider_rx_year_code_npi_idx",
        },
        {"index_elements": ("year", "state", "city"), "name": "pricing_provider_rx_year_state_city_idx"},
        {
            "index_elements": ("year", "state", "city", "provider_type"),
            "name": "pricing_provider_rx_year_state_city_type_idx",
        },
        {"index_elements": ("rx_name",), "name": "pricing_provider_rx_name_idx"},
        {"index_elements": ("generic_name",), "name": "pricing_provider_rx_generic_idx"},
        {"index_elements": ("brand_name",), "name": "pricing_provider_rx_brand_idx"},
        {"index_elements": ("year", "lower(rx_name)"), "name": "pricing_provider_rx_year_name_lower_idx"},
        {"index_elements": ("year", "lower(generic_name)"), "name": "pricing_provider_rx_year_generic_lower_idx"},
        {"index_elements": ("year", "lower(brand_name)"), "name": "pricing_provider_rx_year_brand_lower_idx"},
        {
            "index_elements": (
                "lower(COALESCE(rx_name, '')) gin_trgm_ops",
                "lower(COALESCE(generic_name, '')) gin_trgm_ops",
                "lower(COALESCE(brand_name, '')) gin_trgm_ops",
                "lower(COALESCE(rx_code, '')) gin_trgm_ops",
            ),
            "using": "gin",
            "where": "rx_code_system = 'HP_RX_CODE'",
            "name": "pricing_provider_rx_autocomplete_trgm_idx",
            "staging_name": "rx_ac_gin",
        },
        {
            "index_elements": ("year", "npi", "total_drug_cost DESC"),
            "name": "pricing_provider_rx_year_npi_total_drug_cost_desc_idx",
        },
        {
            "index_elements": ("year", "total_drug_cost DESC"),
            "name": "pricing_provider_rx_year_total_drug_cost_desc_idx",
        },
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    rx_code_system = Column(String(32), nullable=False)
    rx_code = Column(String(64), nullable=False)
    rx_name = Column(String)
    generic_name = Column(String)
    brand_name = Column(String)
    provider_name = Column(String)
    provider_type = Column(String)
    city = Column(String)
    state = Column(String(2))
    zip5 = Column(String(5))
    country = Column(String)
    total_claims = Column(Float)
    total_30day_fills = Column(Float)
    total_day_supply = Column(Float)
    total_drug_cost = Column(Numeric(scale=2, precision=16, asdecimal=False, decimal_return_scale=None))
    total_benes = Column(Float)
    ge65_total_claims = Column(Float)
    ge65_total_30day_fills = Column(Float)
    ge65_total_day_supply = Column(Float)
    ge65_total_drug_cost = Column(Float)
    ge65_total_benes = Column(Float)


class PricingProviderPrescriptionAutocomplete(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_rx_rollup"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint(
            "year",
            "rx_code_system",
            "rx_code",
            "variant_id",
        ),
        {
            "schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf",
            "extend_existing": True,
        },
    )
    __my_index_elements__ = [
        "year",
        "rx_code_system",
        "rx_code",
        "variant_id",
    ]

    year = Column(Integer, nullable=False)
    rx_code_system = Column(String(32), nullable=False)
    rx_code = Column(String(64), nullable=False)
    variant_id = Column(BigInteger, nullable=False)
    rx_name = Column(String)
    generic_name = Column(String)
    brand_name = Column(String)
    total_claims = Column(Float)
    total_drug_cost = Column(Numeric(asdecimal=False, decimal_return_scale=None))
    total_benes = Column(Float)
    source_relation_fingerprint = Column(String(128), nullable=False)


class PricingPlacesZcta(Base, JSONOutputMixin):
    __tablename__ = "pricing_places_zcta"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("zcta", "year", "measure_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["zcta", "year", "measure_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("year", "zcta"), "name": "pricing_places_year_zcta_idx"},
        {"index_elements": ("year", "measure_id"), "name": "pricing_places_year_measure_idx"},
        {"index_elements": ("zcta", "measure_id", "year"), "name": "pricing_places_zcta_measure_year_idx"},
    ]

    zcta = Column(String(5), nullable=False)
    year = Column(Integer, nullable=False)
    measure_id = Column(String(64), nullable=False)
    measure_name = Column(String(256))
    data_value = Column(Float)
    low_ci = Column(Float)
    high_ci = Column(Float)
    data_value_type = Column(String(128))
    source = Column(String(128))
    updated_at = Column(DateTime)


class PricingProcedureTaxonomySignal(Base, JSONOutputMixin):
    __tablename__ = "procedure_taxonomy_signal"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint(
            "procedure_code",
            "year",
            "setting_key",
            "evidence_source",
            "taxonomy_code",
        ),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = [
        "procedure_code",
        "year",
        "setting_key",
        "evidence_source",
        "taxonomy_code",
    ]
    __my_additional_indexes__ = [
        {
            "index_elements": (
                "year",
                "procedure_code",
                "setting_key",
                "evidence_source",
                "distinct_npis DESC",
                "total_services DESC",
                "taxonomy_code",
            ),
            "name": "procedure_taxonomy_signal_lookup_idx",
            "staging_name": "taxonomy_lookup",
        }
    ]

    procedure_code = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    setting_key = Column(String(64), nullable=False)
    evidence_source = Column(String(32), nullable=False)
    taxonomy_code = Column(String(32), nullable=False)
    classification = Column(String)
    specialization = Column(String)
    display_name = Column(String)
    distinct_npis = Column(Integer, nullable=False)
    total_services = Column(Float, nullable=False)
    total_beneficiaries = Column(Float, nullable=False)
    provider_types = Column(ARRAY(String), nullable=False)
    source_relation_fingerprint = Column(String(128), nullable=False)
    updated_at = Column(DateTime)

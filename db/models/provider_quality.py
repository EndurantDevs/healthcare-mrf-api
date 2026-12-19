# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM models for the provider quality scoring family."""

import os

from sqlalchemy import (
    TEXT,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    PrimaryKeyConstraint,
    String,
)

from db.connection import Base
from db.json_mixin import JSONOutputMixin


class PricingQppProvider(Base, JSONOutputMixin):
    __tablename__ = "pricing_qpp_provider"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year"]
    __my_additional_indexes__ = [
        {"index_elements": ("year", "npi"), "name": "pricing_qpp_year_npi_idx"},
        {"index_elements": ("year", "final_score DESC"), "name": "pricing_qpp_year_final_score_desc_idx"},
        {"index_elements": ("year", "quality_score DESC"), "name": "pricing_qpp_year_quality_score_desc_idx"},
        {"index_elements": ("year", "cost_score DESC"), "name": "pricing_qpp_year_cost_score_desc_idx"},
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    quality_score = Column(Float)
    cost_score = Column(Float)
    final_score = Column(Float)
    raw_json_text = Column(TEXT)
    source = Column(String(128))
    updated_at = Column(DateTime)
    attribution_type = Column(String(32))
    reporting_row_count = Column(Integer)
    reporting_org_count = Column(Integer)
    quality_score_spread = Column(Float)
    org_pac_id = Column(String(64))
    org_member_count = Column(Integer)


class PricingSviZcta(Base, JSONOutputMixin):
    __tablename__ = "pricing_svi_zcta"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("zcta", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["zcta", "year"]
    __my_additional_indexes__ = [
        {"index_elements": ("year", "zcta"), "name": "pricing_svi_year_zcta_idx"},
        {"index_elements": ("year", "svi_overall"), "name": "pricing_svi_year_overall_idx"},
    ]

    zcta = Column(String(5), nullable=False)
    year = Column(Integer, nullable=False)
    svi_overall = Column(Float)
    svi_socioeconomic = Column(Float)
    svi_household = Column(Float)
    svi_minority = Column(Float)
    svi_housing = Column(Float)
    source = Column(String(128))
    updated_at = Column(DateTime)
    release_year = Column(Integer)


class PricingProviderQualityFeature(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_quality_feature"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year"]
    __my_additional_indexes__ = [
        {"index_elements": ("year",), "name": "pricing_quality_feature_year_idx"},
        {"index_elements": ("year", "state"), "name": "pricing_quality_feature_year_state_idx"},
        {"index_elements": ("year", "zip5"), "name": "pricing_quality_feature_year_zip5_idx"},
        {"index_elements": ("year", "provider_class"), "name": "pricing_quality_feature_year_provider_class_idx"},
        {"index_elements": ("year", "specialty_key"), "name": "pricing_quality_feature_year_specialty_idx"},
        {"index_elements": ("year", "taxonomy_code"), "name": "pricing_quality_feature_year_taxonomy_code_idx"},
        {
            "index_elements": ("year", "taxonomy_classification"),
            "name": "pricing_quality_feature_year_taxonomy_class_idx",
        },
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    zip5 = Column(String(5))
    state = Column(String(2))
    provider_class = Column(String(32))
    location_source = Column(String(64))
    has_enrollment = Column(Boolean)
    has_medicare_claims = Column(Boolean)
    specialty_key = Column(String(128))
    taxonomy_code = Column(String(32))
    taxonomy_classification = Column(String)
    procedure_count = Column(Integer)
    updated_at = Column(DateTime)
    cost_proc_oe = Column(Float)
    cost_med_per_bene = Column(Float)
    cost_matched_allowed_share = Column(Float)
    cost_matched_service_share = Column(Float)
    cost_summary_coverage = Column(Float)
    utilization_day_rate = Column(Float)
    utilization_raw_day_rate = Column(Float)
    effective_bene_n = Column(Float)
    bene_avg_risk_score = Column(Float)
    facility_service_share = Column(Float)
    dual_eligible_share = Column(Float)
    cost_allowed_per_day = Column(Float)
    cost_effective_bene_n = Column(Float)
    is_prior_year_carry_forward = Column(Boolean)
    resolved_org_pac_id = Column(String(64))
    resolved_aco_id = Column(String(64))
    resolved_org_member_count = Column(Integer)
    org_link_source = Column(String(32))


class PricingProviderQualityProcedureLSH(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_quality_procedure_lsh"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year", "band_no"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year", "band_no"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("year", "band_no", "band_hash"),
            "name": "pricing_quality_proc_lsh_year_band_hash_idx",
        },
        {"index_elements": ("year", "npi"), "name": "pricing_quality_proc_lsh_year_npi_idx"},
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    band_no = Column(Integer, nullable=False)
    band_hash = Column(String(128))
    updated_at = Column(DateTime)


class PricingProviderQualityPeerTarget(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_quality_peer_target"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint(
            "year",
            "benchmark_mode",
            "geography_scope",
            "geography_value",
            "cohort_level",
            "specialty_key",
            "taxonomy_code",
            "procedure_bucket",
        ),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = [
        "year",
        "benchmark_mode",
        "geography_scope",
        "geography_value",
        "cohort_level",
        "specialty_key",
        "taxonomy_code",
        "procedure_bucket",
    ]
    __my_additional_indexes__ = [
        {
            "index_elements": ("year",),
            "name": "pricing_provider_quality_peer_target_est_year_idx",
            "where": "est_rr_point IS NOT NULL",
        },
    ]

    year = Column(Integer, nullable=False)
    benchmark_mode = Column(String(32), nullable=False)
    geography_scope = Column(String(16), nullable=False)
    geography_value = Column(String(128), nullable=False)
    cohort_level = Column(String(32), nullable=False)
    specialty_key = Column(String(128), nullable=False)
    taxonomy_code = Column(String(32), nullable=False)
    procedure_bucket = Column(String(64), nullable=False)
    peer_n = Column(Integer)
    target_appropriateness = Column(Float)
    target_effectiveness = Column(Float)
    target_cost = Column(Float)
    target_qpp_cost = Column(Float)
    target_rx_appropriateness = Column(Float)
    updated_at = Column(DateTime)
    provider_class = Column(String(32))
    selected_ring = Column(Integer)
    peer_n_appropriateness = Column(Integer)
    peer_n_cost = Column(Integer)
    peer_n_effectiveness = Column(Integer)
    target_log_appropriateness_sum = Column(Float)
    target_log_appropriateness_sq_sum = Column(Float)
    target_log_cost_sum = Column(Float)
    target_log_cost_sq_sum = Column(Float)
    target_effectiveness_iqr = Column(Float)
    cov_cost_approp = Column(Float)
    est_peer_n = Column(Integer)
    est_rr_point = Column(Float)
    est_rr_p10 = Column(Float)
    est_rr_p25 = Column(Float)
    est_rr_p75 = Column(Float)
    est_rr_p90 = Column(Float)
    est_score_0_100 = Column(Float)
    est_rr_cost = Column(Float)
    est_rr_approp = Column(Float)
    est_rr_effect = Column(Float)
    cost_p01 = Column(Float)
    cost_p99 = Column(Float)
    approp_p01 = Column(Float)
    approp_p99 = Column(Float)
    qpp_q25_0 = Column(Float)
    qpp_q25_1 = Column(Float)
    qpp_q25_2 = Column(Float)
    qpp_q50_0 = Column(Float)
    qpp_q50_1 = Column(Float)
    qpp_q50_2 = Column(Float)
    qpp_q75_0 = Column(Float)
    qpp_q75_1 = Column(Float)
    qpp_q75_2 = Column(Float)
    peer_n_qpp_cost = Column(Integer)
    target_qpp_cost_iqr = Column(Float)
    qpp_cost_q25_0 = Column(Float)
    qpp_cost_q25_1 = Column(Float)
    qpp_cost_q25_2 = Column(Float)
    qpp_cost_q50_0 = Column(Float)
    qpp_cost_q50_1 = Column(Float)
    qpp_cost_q50_2 = Column(Float)
    qpp_cost_q75_0 = Column(Float)
    qpp_cost_q75_1 = Column(Float)
    qpp_cost_q75_2 = Column(Float)


class PricingProviderQualityMeasure(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_quality_measure"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year", "benchmark_mode", "measure_id", "domain"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year", "benchmark_mode", "measure_id", "domain"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("year", "benchmark_mode", "domain", "measure_id"),
            "name": "pricing_quality_measure_year_mode_domain_measure_idx",
        },
        {
            "index_elements": ("year", "benchmark_mode", "npi", "domain"),
            "name": "pricing_quality_measure_year_mode_npi_domain_idx",
        },
        {
            "index_elements": ("year", "benchmark_mode", "peer_group", "domain"),
            "name": "pricing_quality_measure_year_mode_peer_domain_idx",
        },
        {
            "index_elements": ("year", "benchmark_mode", "domain", "risk_ratio"),
            "name": "pricing_quality_measure_year_mode_domain_rr_idx",
        },
        {
            "index_elements": (
                "year",
                "benchmark_mode",
                "cohort_level",
                "cohort_specialty_key",
                "cohort_taxonomy_code",
                "cohort_procedure_bucket",
            ),
            "name": "pricing_quality_measure_year_mode_cohort_idx",
        },
        {
            "index_elements": (
                "year",
                "benchmark_mode",
                "npi",
                "cohort_level",
                "cohort_specialty_key",
                "cohort_taxonomy_code",
                "cohort_procedure_bucket",
            ),
            "name": "pricing_quality_measure_year_mode_npi_cohort_idx",
        },
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    benchmark_mode = Column(String(32), nullable=False)
    measure_id = Column(String(128), nullable=False)
    domain = Column(String(32), nullable=False)
    observed = Column(Float)
    target = Column(Float)
    risk_ratio = Column(Float)
    ci75_low = Column(Float)
    ci75_high = Column(Float)
    ci90_low = Column(Float)
    ci90_high = Column(Float)
    evidence_n = Column(Integer)
    peer_group = Column(String(128))
    cohort_level = Column(String(32))
    cohort_geography_scope = Column(String(16))
    cohort_geography_value = Column(String(128))
    cohort_specialty_key = Column(String(128))
    cohort_taxonomy_code = Column(String(32))
    cohort_procedure_bucket = Column(String(64))
    cohort_peer_n = Column(Integer)
    direction = Column(String(16))
    source = Column(String(128))
    updated_at = Column(DateTime)
    log_risk_ratio = Column(Float)
    log_variance = Column(Float)
    shrinkage_reliability = Column(Float)
    measure_peer_n = Column(Integer)
    attribution_scope = Column(String(32))
    raw_cms_rate = Column(Float)


class PricingProviderQualityDomain(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_quality_domain"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year", "benchmark_mode", "domain"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year", "benchmark_mode", "domain"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("year", "benchmark_mode", "domain", "score_0_100 DESC"),
            "name": "pricing_quality_domain_year_mode_domain_score_desc_idx",
        },
        {
            "index_elements": ("year", "benchmark_mode", "domain", "risk_ratio"),
            "name": "pricing_quality_domain_year_mode_domain_rr_idx",
        },
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    benchmark_mode = Column(String(32), nullable=False)
    domain = Column(String(32), nullable=False)
    risk_ratio = Column(Float)
    score_0_100 = Column(Float)
    ci75_low = Column(Float)
    ci75_high = Column(Float)
    ci90_low = Column(Float)
    ci90_high = Column(Float)
    evidence_n = Column(Integer)
    measure_count = Column(Integer)
    updated_at = Column(DateTime)
    log_risk_ratio = Column(Float)
    log_variance = Column(Float)
    shrinkage_reliability = Column(Float)


class PricingProviderQualityScore(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_quality_score"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year", "benchmark_mode"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year", "benchmark_mode"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("year", "benchmark_mode", "tier", "score_0_100 DESC"),
            "name": "pricing_quality_score_year_mode_tier_score_desc_idx",
        },
        {
            "index_elements": ("year", "benchmark_mode", "risk_ratio_point"),
            "name": "pricing_quality_score_year_mode_rr_idx",
        },
        {
            "index_elements": ("year", "benchmark_mode", "borderline_status"),
            "name": "pricing_quality_score_year_mode_borderline_idx",
        },
        {"index_elements": ("run_id",), "name": "pricing_quality_score_run_id_idx"},
        {
            "index_elements": ("year", "benchmark_mode", "model_version"),
            "name": "pricing_quality_score_year_benchmark_model_idx",
        },
        {
            "index_elements": (
                "year",
                "benchmark_mode",
                "cohort_level",
                "cohort_specialty_key",
                "cohort_taxonomy_code",
                "cohort_procedure_bucket",
            ),
            "name": "pricing_quality_score_year_mode_cohort_idx",
        },
        {
            "index_elements": ("year", "benchmark_mode", "score_method", "confidence_band"),
            "name": "pricing_quality_score_year_mode_method_conf_idx",
        },
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    model_version = Column(String(32))
    benchmark_mode = Column(String(32), nullable=False)
    cohort_level = Column(String(32))
    cohort_specialty_key = Column(String(128))
    cohort_taxonomy_code = Column(String(32))
    cohort_procedure_bucket = Column(String(64))
    cohort_peer_n = Column(Integer)
    cohort_geography_scope = Column(String(16))
    cohort_geography_value = Column(String(128))
    risk_ratio_point = Column(Float)
    ci75_low = Column(Float)
    ci75_high = Column(Float)
    ci90_low = Column(Float)
    ci90_high = Column(Float)
    score_0_100 = Column(Float)
    tier = Column(String(32))
    borderline_status = Column(Boolean)
    low_score_threshold_failed = Column(Boolean)
    low_confidence_threshold_failed = Column(Boolean)
    high_score_threshold_passed = Column(Boolean)
    high_confidence_threshold_passed = Column(Boolean)
    estimated_cost_level = Column(String(5))
    score_method = Column(String(32))
    cost_source = Column(String(32))
    confidence_0_100 = Column(Float)
    confidence_band = Column(String(16))
    data_coverage_0_100 = Column(Float)
    provider_class = Column(String(32))
    location_source = Column(String(64))
    has_claims = Column(Boolean)
    has_qpp = Column(Boolean)
    has_rx = Column(Boolean)
    has_enrollment = Column(Boolean)
    has_medicare_claims = Column(Boolean)
    run_id = Column(String(64))
    updated_at = Column(DateTime)
    claims_only_score_0_100 = Column(Float)
    claims_only_rr_point = Column(Float)
    active_domain_count = Column(Integer)
    qpp_attribution_type = Column(String(32))
    qpp_conflict_flag = Column(Boolean)


class PricingCmsPublicMeasure(Base, JSONOutputMixin):
    __tablename__ = "pricing_cms_public_measure"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("entity_type", "entity_id", "measure_cd", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["entity_type", "entity_id", "measure_cd", "year"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("year", "entity_type", "measure_cd"),
            "name": "pricing_cms_public_measure_year_type_code_idx",
        },
        {
            "index_elements": ("year", "entity_type", "entity_id"),
            "name": "pricing_cms_public_measure_year_type_entity_idx",
        },
    ]

    entity_type = Column(String(16), nullable=False)
    entity_id = Column(String(64), nullable=False)
    measure_cd = Column(String(128), nullable=False)
    year = Column(Integer, nullable=False)
    collection_type = Column(String(32))
    prf_rate = Column(Float)
    patient_count = Column(Integer)
    invs_msr = Column(Boolean)
    aco_id = Column(String(64))
    count_display = Column(String(32))
    source = Column(String(128))
    updated_at = Column(DateTime)


class PricingProviderEpisodeProfile(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_episode_profile"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year", "episode_key"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year", "episode_key"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("year", "episode_key", "attribution_scope"),
            "name": "pricing_provider_episode_profile_year_ep_scope_idx",
        },
        {
            "index_elements": ("year", "npi"),
            "name": "pricing_provider_episode_profile_year_npi_idx",
        },
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    episode_key = Column(String(48), nullable=False)
    episode_label = Column(String(128))
    episode_category = Column(String(32))
    attribution_scope = Column(String(32), nullable=False)
    cost_score_0_100 = Column(Float)
    cost_level = Column(String(5))
    cost_risk_ratio = Column(Float)
    cost_patient_count = Column(Integer)
    complication_score_0_100 = Column(Float)
    complication_rate = Column(Float)
    complication_patient_count = Column(Integer)
    cms_volume_count_display = Column(String(32))
    cms_volume_percentile = Column(Float)
    partb_service_count = Column(Float)
    partb_non_facility_share = Column(Float)
    org_pac_id = Column(String(64))
    org_member_count = Column(Integer)
    performance_year = Column(Integer)
    updated_at = Column(DateTime)


class PricingProviderFacilityAffiliation(Base, JSONOutputMixin):
    __tablename__ = "pricing_provider_facility_affiliation"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("npi", "year", "medicare_ccn", "facility_type"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["npi", "year", "medicare_ccn", "facility_type"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("year", "npi", "affiliation_rank"),
            "name": "pricing_provider_facility_affil_year_npi_rank_idx",
        },
    ]

    npi = Column(BigInteger, nullable=False)
    year = Column(Integer, nullable=False)
    medicare_ccn = Column(String(16), nullable=False)
    facility_type = Column(String(32), nullable=False)
    affiliation_rank = Column(Integer, nullable=False)
    facility_name = Column(String(256))
    city = Column(String(128))
    state = Column(String(2))
    overall_star_rating = Column(Float)
    measures_better = Column(Integer)
    measures_same = Column(Integer)
    measures_worse = Column(Integer)
    source = Column(String(128))
    updated_at = Column(DateTime)


class PricingQualityRun(Base, JSONOutputMixin):
    __tablename__ = "pricing_quality_run"
    __main_table__ = __tablename__
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("run_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["run_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("year", "status"), "name": "pricing_quality_run_year_status_idx"},
        {"index_elements": ("created_at",), "name": "pricing_quality_run_created_at_idx"},
        {"index_elements": ("updated_at",), "name": "pricing_quality_run_updated_at_idx"},
    ]

    run_id = Column(String(64), nullable=False)
    import_id = Column(String(32))
    year = Column(Integer)
    qpp_source_version = Column(String(128))
    svi_source_version = Column(String(128))
    status = Column(String(32))
    qpp_rows = Column(Integer)
    svi_rows = Column(Integer)
    measure_rows = Column(Integer)
    domain_rows = Column(Integer)
    score_rows = Column(Integer)
    started_at = Column(DateTime)
    finished_at = Column(DateTime)
    created_at = Column(DateTime)
    updated_at = Column(DateTime)
    model_version = Column(String(32))
    published_years = Column(String(64))


PROVIDER_QUALITY_FAMILY_MODELS = (
    PricingQppProvider,
    PricingSviZcta,
    PricingCmsPublicMeasure,
    PricingProviderQualityMeasure,
    PricingProviderQualityDomain,
    PricingProviderQualityScore,
    PricingProviderQualityFeature,
    PricingProviderQualityProcedureLSH,
    PricingProviderQualityPeerTarget,
    PricingProviderEpisodeProfile,
    PricingProviderFacilityAffiliation,
)


__all__ = [
    "PROVIDER_QUALITY_FAMILY_MODELS",
    "PricingCmsPublicMeasure",
    "PricingProviderEpisodeProfile",
    "PricingProviderFacilityAffiliation",
    "PricingProviderQualityDomain",
    "PricingProviderQualityFeature",
    "PricingProviderQualityMeasure",
    "PricingProviderQualityPeerTarget",
    "PricingProviderQualityProcedureLSH",
    "PricingProviderQualityScore",
    "PricingQppProvider",
    "PricingQualityRun",
    "PricingSviZcta",
]

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cohort materialization context assembly for provider-quality imports."""

from __future__ import annotations

from typing import Any, Awaitable, Callable

from db.models import (
    CMSCareCompareFacility,
    DoctorClinicianAddress,
    EntityAddressUnified,
    GeoZipLookup,
    NPIAddress,
    NPIData,
    NPIDataTaxonomy,
    NUCCTaxonomy,
    PricingProvider,
    PricingProviderPrescription,
    PricingProviderProcedure,
    PricingProviderProcedureLocation,
    ProviderEnrichmentSummary,
)
from db.models.provider_profile import CMSDoctorGroupSite
from process.provider_quality_parts.cohort_sql_v50 import provider_quality_v50_signals_table
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_BENCHMARK_MODE,
    PROVIDER_QUALITY_MODEL_VERSION,
    _benchmark_modes_for_materialization,
    _validated_build_model_version,
)
from process.provider_quality_parts.model_helpers import (
    _first_existing_column,
    _model_columns,
    _optional_column_pairs,
)
from process.provider_quality_parts.scoring_math import (
    LOGISTIC_K,
    Z_75,
    Z_90,
)
from process.provider_quality_parts.table_helpers import (
    _is_table_available,
    _table_columns,
    _zip_ring_table_name,
)
from process.provider_quality_parts.v50_ingest import _provider_quality_facility_affil_raw_table


async def _build_cohort_materialization_context(
    classes: dict[str, type],
    schema: str,
    *,
    table_exists: Callable[[str, str], Awaitable[bool]] = _is_table_available,
    table_columns: Callable[[str, str], Awaitable[set[str]]] = _table_columns,
) -> dict[str, Any]:
    """Build table and column context for v3.0 cohort materialization."""
    qpp_table = classes["PricingQppProvider"].__tablename__
    svi_table = classes["PricingSviZcta"].__tablename__
    measure_table = classes["PricingProviderQualityMeasure"].__tablename__
    domain_table = classes["PricingProviderQualityDomain"].__tablename__
    score_table = classes["PricingProviderQualityScore"].__tablename__
    feature_table = classes["PricingProviderQualityFeature"].__tablename__
    lsh_table = classes["PricingProviderQualityProcedureLSH"].__tablename__
    peer_target_table = classes["PricingProviderQualityPeerTarget"].__tablename__
    cms_public_measure_cls = classes.get("PricingCmsPublicMeasure")
    episode_profile_cls = classes.get("PricingProviderEpisodeProfile")
    facility_affiliation_cls = classes.get("PricingProviderFacilityAffiliation")
    cms_public_measure_table = cms_public_measure_cls.__tablename__ if cms_public_measure_cls is not None else None
    episode_profile_table = episode_profile_cls.__tablename__ if episode_profile_cls is not None else None
    facility_affiliation_table = (
        facility_affiliation_cls.__tablename__ if facility_affiliation_cls is not None else None
    )
    v50_signals_table = provider_quality_v50_signals_table(classes)
    rx_table = PricingProviderPrescription.__tablename__
    rx_agg_table = qpp_table.replace("pricing_qpp_provider_", "pricing_provider_quality_rx_agg_", 1)
    facility_affil_raw_table = _provider_quality_facility_affil_raw_table(classes)

    rx_table_exists = await table_exists(schema, rx_table)
    rx_agg_table_exists = await table_exists(schema, rx_agg_table)
    v50_signals_table_exists = await table_exists(schema, v50_signals_table)
    facility_affil_raw_table_exists = await table_exists(schema, facility_affil_raw_table)
    npi_table_exists = await table_exists(schema, NPIData.__tablename__)
    npi_columns = await table_columns(schema, NPIData.__tablename__) if npi_table_exists else set()
    care_compare_facility_exists = await table_exists(schema, CMSCareCompareFacility.__tablename__)
    taxonomy_table_exists = await table_exists(schema, NPIDataTaxonomy.__tablename__)
    nucc_table_exists = await table_exists(schema, NUCCTaxonomy.__tablename__)
    provider_enrichment_exists = await table_exists(schema, ProviderEnrichmentSummary.__tablename__)
    doctor_clinician_exists = await table_exists(schema, DoctorClinicianAddress.__tablename__)
    unified_address_exists = await table_exists(schema, EntityAddressUnified.__tablename__)
    npi_address_exists = await table_exists(schema, NPIAddress.__tablename__)
    geo_zip_exists = await table_exists(schema, GeoZipLookup.__tablename__)
    procedure_table_exists = await table_exists(schema, PricingProviderProcedure.__tablename__)
    procedure_location_exists = await table_exists(schema, PricingProviderProcedureLocation.__tablename__)
    dac_group_site_exists = await table_exists(schema, CMSDoctorGroupSite.__tablename__)

    pricing_provider_columns = (
        await table_columns(schema, PricingProvider.__tablename__)
        if await table_exists(schema, PricingProvider.__tablename__)
        else set()
    )
    procedure_table_columns = (
        await table_columns(schema, PricingProviderProcedure.__tablename__) if procedure_table_exists else set()
    )
    procedure_location_columns = (
        await table_columns(schema, PricingProviderProcedureLocation.__tablename__)
        if procedure_location_exists
        else set()
    )
    unified_address_columns = (
        await table_columns(schema, EntityAddressUnified.__tablename__) if unified_address_exists else set()
    )
    nucc_columns = await table_columns(schema, NUCCTaxonomy.__tablename__) if nucc_table_exists else set()
    qpp_stage_columns = _model_columns(classes.get("PricingQppProvider"))

    feature_columns = _model_columns(classes.get("PricingProviderQualityFeature"))
    lsh_columns = _model_columns(classes.get("PricingProviderQualityProcedureLSH"))
    peer_target_columns = _model_columns(classes.get("PricingProviderQualityPeerTarget"))
    measure_columns = _model_columns(classes.get("PricingProviderQualityMeasure"))
    domain_columns = _model_columns(classes.get("PricingProviderQualityDomain"))
    score_columns = _model_columns(classes.get("PricingProviderQualityScore"))

    feature_npi_col = _first_existing_column(feature_columns, "npi")
    feature_year_col = _first_existing_column(feature_columns, "year")
    if not feature_npi_col or not feature_year_col:
        raise RuntimeError("cohort feature model must expose npi/year columns")

    lsh_npi_col = _first_existing_column(lsh_columns, "npi")
    lsh_year_col = _first_existing_column(lsh_columns, "year")
    lsh_band_no_col = _first_existing_column(lsh_columns, "band_no", "band_index")
    lsh_band_hash_col = _first_existing_column(lsh_columns, "band_hash", "hash_value")
    if not lsh_npi_col or not lsh_year_col or not lsh_band_no_col or not lsh_band_hash_col:
        raise RuntimeError("cohort LSH model must expose npi/year/band_no/band_hash columns")

    peer_target_year_col = _first_existing_column(peer_target_columns, "year")
    peer_target_benchmark_mode_col = _first_existing_column(peer_target_columns, "benchmark_mode")
    peer_target_geo_scope_col = _first_existing_column(peer_target_columns, "geography_scope", "geo_scope")
    peer_target_geo_value_col = _first_existing_column(peer_target_columns, "geography_value", "geo_value")
    peer_target_cohort_level_col = _first_existing_column(peer_target_columns, "cohort_level", "cohort_tier")
    peer_target_peer_n_col = _first_existing_column(peer_target_columns, "peer_n", "peer_count", "provider_count")
    peer_target_specialty_col = _first_existing_column(peer_target_columns, "specialty", "specialty_key")
    peer_target_taxonomy_col = _first_existing_column(peer_target_columns, "taxonomy", "taxonomy_code")
    peer_target_classification_col = _first_existing_column(peer_target_columns, "classification")
    peer_target_procedure_bucket_col = _first_existing_column(peer_target_columns, "procedure_bucket")
    peer_target_appropr_col = _first_existing_column(peer_target_columns, "target_appropriateness")
    peer_target_cost_col = _first_existing_column(peer_target_columns, "target_cost")
    peer_target_effect_col = _first_existing_column(peer_target_columns, "target_effectiveness")
    peer_target_qpp_cost_col = _first_existing_column(peer_target_columns, "target_qpp_cost")
    peer_target_rx_appropr_col = _first_existing_column(peer_target_columns, "target_rx_appropriateness")
    if (
        not peer_target_year_col
        or not peer_target_geo_scope_col
        or not peer_target_geo_value_col
        or not peer_target_cohort_level_col
        or not peer_target_peer_n_col
        or not peer_target_appropr_col
        or not peer_target_cost_col
        or not peer_target_effect_col
        or not peer_target_qpp_cost_col
        or not peer_target_rx_appropr_col
    ):
        raise RuntimeError("cohort peer-target model is missing required columns")

    feature_insert_pairs = _optional_column_pairs(
        feature_columns,
        (
            ("npi", "f.npi"),
            ("year", "f.year"),
            ("zip5", "f.zip5"),
            ("state", "f.state"),
            ("provider_class", "f.provider_class"),
            ("location_source", "f.location_source"),
            ("has_enrollment", "f.has_enrollment"),
            ("has_medicare_claims", "f.has_medicare_claims"),
            ("specialty", "f.specialty"),
            ("specialty_key", "f.specialty"),
            ("taxonomy", "f.taxonomy"),
            ("taxonomy_code", "f.taxonomy"),
            ("classification", "f.classification"),
            ("taxonomy_classification", "f.classification"),
            ("procedure_count", "f.procedure_count"),
            ("procedure_bucket", "f.procedure_bucket"),
            ("cost_proc_oe", "f.cost_proc_oe"),
            ("cost_med_per_bene", "f.cost_med_per_bene"),
            ("cost_allowed_per_day", "f.cost_allowed_per_day"),
            ("cost_matched_allowed_share", "f.cost_matched_allowed_share"),
            ("cost_matched_service_share", "f.cost_matched_service_share"),
            ("cost_summary_coverage", "f.cost_summary_coverage"),
            ("utilization_day_rate", "f.utilization_day_rate"),
            ("utilization_raw_day_rate", "f.utilization_raw_day_rate"),
            ("effective_bene_n", "f.effective_bene_n"),
            ("cost_effective_bene_n", "f.cost_effective_bene_n"),
            ("bene_avg_risk_score", "f.bene_avg_risk_score"),
            ("facility_service_share", "f.facility_service_share"),
            ("dual_eligible_share", "f.dual_eligible_share"),
            ("is_prior_year_carry_forward", "f.is_prior_year_carry_forward"),
            ("resolved_org_pac_id", "f.resolved_org_pac_id"),
            ("resolved_aco_id", "f.resolved_aco_id"),
            ("resolved_org_member_count", "f.resolved_org_member_count"),
            ("org_link_source", "f.org_link_source"),
            ("source", "f.source"),
            ("updated_at", "f.updated_at"),
        ),
    )
    lsh_insert_pairs = _optional_column_pairs(
        lsh_columns,
        (
            ("npi", "s.npi"),
            ("year", "s.year"),
            ("band_no", "s.band_no"),
            ("band_index", "s.band_no"),
            ("band_hash", "s.band_hash"),
            ("hash_value", "s.band_hash"),
            ("rows_in_band", "s.rows_in_band"),
            ("source", "s.source"),
            ("updated_at", "s.updated_at"),
        ),
    )
    peer_target_insert_pairs = _optional_column_pairs(
        peer_target_columns,
        (
            ("year", "t.year"),
            ("benchmark_mode", "t.benchmark_mode"),
            ("geography_scope", "t.geography_scope"),
            ("geo_scope", "t.geography_scope"),
            ("geography_value", "t.geography_value"),
            ("geo_value", "t.geography_value"),
            ("cohort_level", "t.cohort_level"),
            ("cohort_tier", "t.cohort_level"),
            ("specialty", "t.specialty"),
            ("specialty_key", "t.specialty"),
            ("taxonomy", "t.taxonomy"),
            ("taxonomy_code", "t.taxonomy"),
            ("classification", "t.classification"),
            ("procedure_bucket", "t.procedure_bucket"),
            ("provider_class", "t.provider_class"),
            ("selected_ring", "t.selected_ring"),
            ("peer_n", "t.peer_n"),
            ("peer_count", "t.peer_n"),
            ("provider_count", "t.peer_n"),
            ("peer_n_appropriateness", "t.peer_n_appropriateness"),
            ("peer_n_cost", "t.peer_n_cost"),
            ("peer_n_effectiveness", "t.peer_n_effectiveness"),
            ("target_appropriateness", "t.target_appropriateness"),
            ("target_cost", "t.target_cost"),
            ("target_effectiveness", "t.target_effectiveness"),
            ("target_qpp_cost", "t.target_qpp_cost"),
            ("target_rx_appropriateness", "t.target_rx_appropriateness"),
            ("target_log_appropriateness_sum", "t.target_log_appropriateness_sum"),
            ("target_log_appropriateness_sq_sum", "t.target_log_appropriateness_sq_sum"),
            ("target_log_cost_sum", "t.target_log_cost_sum"),
            ("target_log_cost_sq_sum", "t.target_log_cost_sq_sum"),
            ("target_effectiveness_iqr", "t.target_effectiveness_iqr"),
            ("cov_cost_approp", "t.cov_cost_approp"),
            ("cost_p01", "t.cost_p01"),
            ("cost_p99", "t.cost_p99"),
            ("approp_p01", "t.approp_p01"),
            ("approp_p99", "t.approp_p99"),
            ("qpp_q25_0", "t.qpp_q25_0"),
            ("qpp_q25_1", "t.qpp_q25_1"),
            ("qpp_q25_2", "t.qpp_q25_2"),
            ("qpp_q50_0", "t.qpp_q50_0"),
            ("qpp_q50_1", "t.qpp_q50_1"),
            ("qpp_q50_2", "t.qpp_q50_2"),
            ("qpp_q75_0", "t.qpp_q75_0"),
            ("qpp_q75_1", "t.qpp_q75_1"),
            ("qpp_q75_2", "t.qpp_q75_2"),
            ("peer_n_qpp_cost", "t.peer_n_qpp_cost"),
            ("target_qpp_cost_iqr", "t.target_qpp_cost_iqr"),
            ("qpp_cost_q25_0", "t.qpp_cost_q25_0"),
            ("qpp_cost_q25_1", "t.qpp_cost_q25_1"),
            ("qpp_cost_q25_2", "t.qpp_cost_q25_2"),
            ("qpp_cost_q50_0", "t.qpp_cost_q50_0"),
            ("qpp_cost_q50_1", "t.qpp_cost_q50_1"),
            ("qpp_cost_q50_2", "t.qpp_cost_q50_2"),
            ("qpp_cost_q75_0", "t.qpp_cost_q75_0"),
            ("qpp_cost_q75_1", "t.qpp_cost_q75_1"),
            ("qpp_cost_q75_2", "t.qpp_cost_q75_2"),
            ("source", "t.source"),
            ("updated_at", "t.updated_at"),
        ),
    )
    if not feature_insert_pairs or not lsh_insert_pairs or not peer_target_insert_pairs:
        raise RuntimeError("cohort models do not expose insertable columns")

    feature_insert_cols_sql = ",\n            ".join(column for column, _ in feature_insert_pairs)
    feature_select_cols_sql = ",\n            ".join(expr for _, expr in feature_insert_pairs)
    lsh_insert_cols_sql = ",\n            ".join(column for column, _ in lsh_insert_pairs)
    lsh_select_cols_sql = ",\n            ".join(expr for _, expr in lsh_insert_pairs)
    peer_target_insert_cols_sql = ",\n            ".join(column for column, _ in peer_target_insert_pairs)
    peer_target_select_cols_sql = ",\n            ".join(expr for _, expr in peer_target_insert_pairs)

    feature_specialty_col = _first_existing_column(feature_columns, "specialty", "specialty_key")
    feature_taxonomy_col = _first_existing_column(feature_columns, "taxonomy", "taxonomy_code")
    feature_classification_col = _first_existing_column(feature_columns, "taxonomy_classification", "classification")
    feature_procedure_bucket_col = _first_existing_column(feature_columns, "procedure_bucket")
    feature_state_col = _first_existing_column(feature_columns, "state")
    feature_zip_col = _first_existing_column(feature_columns, "zip5")
    feature_provider_class_col = _first_existing_column(feature_columns, "provider_class")
    feature_location_source_col = _first_existing_column(feature_columns, "location_source")
    feature_has_enrollment_col = _first_existing_column(feature_columns, "has_enrollment")
    feature_has_medicare_claims_col = _first_existing_column(feature_columns, "has_medicare_claims")

    feature_specialty_expr = (
        f"COALESCE(NULLIF(LOWER(BTRIM(COALESCE(f.{feature_specialty_col}, ''))), ''), 'unknown')"
        if feature_specialty_col
        else "'unknown'::varchar"
    )
    feature_taxonomy_expr = (
        f"COALESCE(NULLIF(LOWER(BTRIM(COALESCE(f.{feature_taxonomy_col}, ''))), ''), 'unknown')"
        if feature_taxonomy_col
        else "'unknown'::varchar"
    )
    feature_classification_expr = (
        f"COALESCE(NULLIF(LOWER(BTRIM(COALESCE(f.{feature_classification_col}, ''))), ''), 'unknown')"
        if feature_classification_col
        else "'unknown'::varchar"
    )
    feature_procedure_bucket_expr = (
        f"COALESCE(NULLIF(BTRIM(COALESCE(f.{feature_procedure_bucket_col}, '')), ''), 'bucket:none')"
        if feature_procedure_bucket_col
        else "'bucket:none'::varchar"
    )
    feature_state_expr = (
        f"NULLIF(UPPER(BTRIM(COALESCE(f.{feature_state_col}, ''))), '')" if feature_state_col else "NULL::varchar"
    )
    feature_zip_expr = f"NULLIF(BTRIM(COALESCE(f.{feature_zip_col}, '')), '')" if feature_zip_col else "NULL::varchar"
    feature_provider_class_expr = (
        f"COALESCE(NULLIF(LOWER(BTRIM(COALESCE(f.{feature_provider_class_col}, ''))), ''), 'unknown')"
        if feature_provider_class_col
        else "'unknown'::varchar"
    )
    feature_location_source_expr = (
        f"COALESCE(NULLIF(BTRIM(COALESCE(f.{feature_location_source_col}, '')), ''), 'claims_pricing')"
        if feature_location_source_col
        else "'claims_pricing'::varchar"
    )
    feature_has_enrollment_expr = (
        f"COALESCE(f.{feature_has_enrollment_col}, FALSE)" if feature_has_enrollment_col else "FALSE"
    )
    feature_has_medicare_claims_expr = (
        f"COALESCE(f.{feature_has_medicare_claims_col}, FALSE)" if feature_has_medicare_claims_col else "FALSE"
    )

    peer_scope_expr = f"t.{peer_target_geo_scope_col}"
    peer_benchmark_mode_expr = (
        f"t.{peer_target_benchmark_mode_col}" if peer_target_benchmark_mode_col else "'national'::varchar"
    )
    peer_geo_value_expr = f"t.{peer_target_geo_value_col}"
    peer_cohort_level_expr = f"t.{peer_target_cohort_level_col}"
    peer_peer_n_expr = f"t.{peer_target_peer_n_col}"
    peer_specialty_expr = f"t.{peer_target_specialty_col}" if peer_target_specialty_col else "'unknown'::varchar"
    peer_taxonomy_expr = f"t.{peer_target_taxonomy_col}" if peer_target_taxonomy_col else "'unknown'::varchar"
    peer_classification_expr = (
        f"t.{peer_target_classification_col}" if peer_target_classification_col else "'unknown'::varchar"
    )
    peer_procedure_bucket_expr = (
        f"t.{peer_target_procedure_bucket_col}" if peer_target_procedure_bucket_col else "'bucket:none'::varchar"
    )

    measure_optional_pairs = _optional_column_pairs(
        measure_columns,
        (
            ("cohort_level", "s.selected_cohort_level"),
            ("cohort_tier", "s.selected_cohort_level"),
            ("cohort_geography_scope", "s.selected_geography_scope"),
            ("cohort_geo_scope", "s.selected_geography_scope"),
            ("cohort_geography_value", "s.selected_geography_value"),
            ("cohort_geo_value", "s.selected_geography_value"),
            ("cohort_specialty", "s.selected_specialty"),
            ("cohort_specialty_key", "s.selected_specialty"),
            ("cohort_taxonomy", "s.selected_taxonomy"),
            ("cohort_taxonomy_code", "s.selected_taxonomy"),
            ("cohort_classification", "s.selected_classification"),
            ("cohort_procedure_bucket", "s.selected_procedure_bucket"),
            ("cohort_peer_n", "ROUND(s.selected_peer_n)::int"),
            ("log_risk_ratio", "s.log_risk_ratio::float8"),
            ("log_variance", "s.log_variance::float8"),
            ("shrinkage_reliability", "s.shrinkage_reliability::float8"),
            ("measure_peer_n", "ROUND(s.measure_peer_n)::int"),
            ("attribution_scope", "s.attribution_scope::varchar(32)"),
            ("raw_cms_rate", "s.raw_cms_rate::float8"),
        ),
    )
    measure_insert_columns = [
        "npi",
        "year",
        "benchmark_mode",
        "measure_id",
        "domain",
        "observed",
        "target",
        "risk_ratio",
        "ci75_low",
        "ci75_high",
        "ci90_low",
        "ci90_high",
        "evidence_n",
        "peer_group",
        "direction",
        "source",
        "updated_at",
    ]
    measure_select_columns = [
        "s.npi",
        "s.year",
        "s.benchmark_mode",
        "s.measure_id",
        "s.domain",
        "s.observed_value::float8",
        "s.target_value::float8",
        "EXP(s.log_risk_ratio)::float8 AS risk_ratio",
        f"EXP(s.log_risk_ratio - {Z_75} * SQRT(GREATEST(s.log_variance, 1e-6)))::float8 AS ci75_low",
        f"EXP(s.log_risk_ratio + {Z_75} * SQRT(GREATEST(s.log_variance, 1e-6)))::float8 AS ci75_high",
        f"EXP(s.log_risk_ratio - {Z_90} * SQRT(GREATEST(s.log_variance, 1e-6)))::float8 AS ci90_low",
        f"EXP(s.log_risk_ratio + {Z_90} * SQRT(GREATEST(s.log_variance, 1e-6)))::float8 AS ci90_high",
        "ROUND(GREATEST(COALESCE(s.evidence_n, 1.0), 1.0))::int",
        "s.peer_group",
        "s.direction",
        "s.source",
        "NOW() AS updated_at",
    ]
    measure_insert_columns.extend(column for column, _ in measure_optional_pairs)
    measure_select_columns.extend(expr for _, expr in measure_optional_pairs)
    measure_insert_cols_sql = ",\n            ".join(measure_insert_columns)
    measure_select_cols_sql = ",\n            ".join(measure_select_columns)

    domain_optional_pairs = _optional_column_pairs(
        domain_columns,
        (
            ("log_risk_ratio", "d.log_risk_ratio::float8"),
            ("log_variance", "d.log_variance::float8"),
            ("shrinkage_reliability", "d.shrinkage_reliability::float8"),
        ),
    )
    domain_insert_columns = [
        "npi",
        "year",
        "benchmark_mode",
        "domain",
        "risk_ratio",
        "score_0_100",
        "ci75_low",
        "ci75_high",
        "ci90_low",
        "ci90_high",
        "evidence_n",
        "measure_count",
        "updated_at",
    ]
    domain_select_columns = [
        "d.npi",
        "d.year",
        "d.benchmark_mode",
        "d.domain",
        "EXP(d.log_risk_ratio)::float8 AS risk_ratio",
        f"ROUND((100.0 / (1.0 + POWER(EXP(d.log_risk_ratio), {LOGISTIC_K})))::numeric, 2)::float8 AS score_0_100",
        f"EXP(d.log_risk_ratio - {Z_75} * SQRT(GREATEST(d.log_variance, 1e-6)))::float8 AS ci75_low",
        f"EXP(d.log_risk_ratio + {Z_75} * SQRT(GREATEST(d.log_variance, 1e-6)))::float8 AS ci75_high",
        f"EXP(d.log_risk_ratio - {Z_90} * SQRT(GREATEST(d.log_variance, 1e-6)))::float8 AS ci90_low",
        f"EXP(d.log_risk_ratio + {Z_90} * SQRT(GREATEST(d.log_variance, 1e-6)))::float8 AS ci90_high",
        "ROUND(GREATEST(COALESCE(d.evidence_n, 1.0), 1.0))::int AS evidence_n",
        "d.measure_count::int",
        "NOW() AS updated_at",
    ]
    domain_insert_columns.extend(column for column, _ in domain_optional_pairs)
    domain_select_columns.extend(expr for _, expr in domain_optional_pairs)
    domain_insert_cols_sql = ",\n            ".join(domain_insert_columns)
    domain_select_cols_sql = ",\n            ".join(domain_select_columns)

    measure_metadata_source_by_alias = {
        "selected_cohort_level": _first_existing_column(measure_columns, "cohort_level", "cohort_tier"),
        "selected_geography_scope": _first_existing_column(
            measure_columns, "cohort_geography_scope", "cohort_geo_scope"
        ),
        "selected_geography_value": _first_existing_column(
            measure_columns, "cohort_geography_value", "cohort_geo_value"
        ),
        "selected_specialty": _first_existing_column(measure_columns, "cohort_specialty", "cohort_specialty_key"),
        "selected_taxonomy": _first_existing_column(measure_columns, "cohort_taxonomy", "cohort_taxonomy_code"),
        "selected_classification": _first_existing_column(measure_columns, "cohort_classification"),
        "selected_procedure_bucket": _first_existing_column(measure_columns, "cohort_procedure_bucket"),
        "selected_peer_n": _first_existing_column(measure_columns, "cohort_peer_n"),
    }
    measure_metadata_source_by_alias = {
        alias: column for alias, column in measure_metadata_source_by_alias.items() if column
    }

    score_optional_candidates: list[tuple[str, str]] = []
    if "selected_cohort_level" in measure_metadata_source_by_alias:
        score_optional_candidates.extend(
            (
                ("cohort_level", "cm.selected_cohort_level"),
                ("cohort_tier", "cm.selected_cohort_level"),
            )
        )
    if "selected_geography_scope" in measure_metadata_source_by_alias:
        score_optional_candidates.extend(
            (
                ("cohort_geography_scope", "cm.selected_geography_scope"),
                ("cohort_geo_scope", "cm.selected_geography_scope"),
            )
        )
    if "selected_geography_value" in measure_metadata_source_by_alias:
        score_optional_candidates.extend(
            (
                ("cohort_geography_value", "cm.selected_geography_value"),
                ("cohort_geo_value", "cm.selected_geography_value"),
            )
        )
    if "selected_specialty" in measure_metadata_source_by_alias:
        score_optional_candidates.extend(
            (
                ("cohort_specialty", "cm.selected_specialty"),
                ("cohort_specialty_key", "cm.selected_specialty"),
            )
        )
    if "selected_taxonomy" in measure_metadata_source_by_alias:
        score_optional_candidates.extend(
            (
                ("cohort_taxonomy", "cm.selected_taxonomy"),
                ("cohort_taxonomy_code", "cm.selected_taxonomy"),
            )
        )
    if "selected_classification" in measure_metadata_source_by_alias:
        score_optional_candidates.append(("cohort_classification", "cm.selected_classification"))
    if "selected_procedure_bucket" in measure_metadata_source_by_alias:
        score_optional_candidates.append(("cohort_procedure_bucket", "cm.selected_procedure_bucket"))
    if "selected_peer_n" in measure_metadata_source_by_alias:
        score_optional_candidates.append(("cohort_peer_n", "ROUND(cm.selected_peer_n)::int"))
    score_optional_candidates.extend(
        (
            ("claims_only_score_0_100", "c.claims_only_score_0_100::float8"),
            ("claims_only_rr_point", "c.claims_only_rr_point::float8"),
            ("active_domain_count", "c.active_domain_count::int"),
            ("qpp_attribution_type", "c.qpp_attribution_type::varchar"),
            ("qpp_conflict_flag", "c.qpp_conflict_flag::boolean"),
        )
    )
    score_optional_pairs = _optional_column_pairs(score_columns, tuple(score_optional_candidates))

    score_insert_columns = [
        "npi",
        "year",
        "model_version",
        "benchmark_mode",
        "risk_ratio_point",
        "ci75_low",
        "ci75_high",
        "ci90_low",
        "ci90_high",
        "score_0_100",
        "tier",
        "borderline_status",
        "low_score_threshold_failed",
        "low_confidence_threshold_failed",
        "high_score_threshold_passed",
        "high_confidence_threshold_passed",
        "estimated_cost_level",
        "score_method",
        "cost_source",
        "confidence_0_100",
        "confidence_band",
        "data_coverage_0_100",
        "provider_class",
        "location_source",
        "has_claims",
        "has_qpp",
        "has_rx",
        "has_enrollment",
        "has_medicare_claims",
        "run_id",
        "updated_at",
    ]
    validated_model_version = _validated_build_model_version(PROVIDER_QUALITY_MODEL_VERSION)
    score_select_columns = [
        "c.npi",
        "c.year",
        f"'{validated_model_version}'::varchar AS model_version",
        "c.benchmark_mode::varchar AS benchmark_mode",
        "c.rr_overall::float8 AS risk_ratio_point",
        "c.ci75_low::float8",
        "c.ci75_high::float8",
        "c.ci90_low::float8",
        "c.ci90_high::float8",
        "c.score_0_100::float8",
        "c.final_tier::varchar AS tier",
        "c.borderline_status::boolean",
        "c.low_score_check::boolean",
        "c.low_confidence_check::boolean",
        "c.high_score_check::boolean",
        "c.high_confidence_check::boolean",
        "c.estimated_cost_level::varchar",
        "c.score_method::varchar",
        "c.cost_source::varchar",
        "c.confidence_0_100::float8",
        "c.confidence_band::varchar",
        "c.data_coverage_0_100::float8",
        "c.provider_class::varchar",
        "c.location_source::varchar",
        "c.has_claims::boolean",
        "c.has_qpp::boolean",
        "c.has_rx::boolean",
        "c.has_enrollment::boolean",
        "c.has_medicare_claims::boolean",
        "CAST(:run_id AS varchar) AS run_id",
        "NOW() AS updated_at",
    ]
    score_insert_columns.extend(column for column, _ in score_optional_pairs)
    score_select_columns.extend(expr for _, expr in score_optional_pairs)
    score_insert_cols_sql = ",\n            ".join(score_insert_columns)
    score_select_cols_sql = ",\n            ".join(score_select_columns)

    benchmark_modes = _benchmark_modes_for_materialization(PROVIDER_QUALITY_BENCHMARK_MODE)
    benchmark_mode_values = ",\n                ".join(f"('{mode}'::varchar)" for mode in benchmark_modes)
    benchmark_mode_list_sql = ", ".join(f"'{mode}'" for mode in benchmark_modes)

    if rx_agg_table_exists:
        provider_rx_cte = f"""
        provider_rx AS (
            SELECT
                r.npi,
                r.year,
                COALESCE(r.total_rx_claims, 0.0)::float8 AS total_rx_claims,
                COALESCE(r.total_rx_beneficiaries, 0.0)::float8 AS total_rx_beneficiaries
            FROM {schema}.{rx_agg_table} r
        ),
        """
    elif rx_table_exists:
        provider_rx_cte = f"""
        provider_rx AS (
            SELECT
                r.npi,
                r.year,
                COALESCE(SUM(COALESCE(r.total_claims, 0.0)), 0.0)::float8 AS total_rx_claims,
                COALESCE(SUM(COALESCE(r.total_benes, 0.0)), 0.0)::float8 AS total_rx_beneficiaries
            FROM {schema}.{rx_table} r
            GROUP BY r.npi, r.year
        ),
        """
    else:
        provider_rx_cte = """
        provider_rx AS (
            SELECT
                NULL::bigint AS npi,
                NULL::int AS year,
                0.0::float8 AS total_rx_claims,
                0.0::float8 AS total_rx_beneficiaries
            WHERE FALSE
        ),
        """

    return {
        "schema": schema,
        "qpp_table": qpp_table,
        "svi_table": svi_table,
        "measure_table": measure_table,
        "domain_table": domain_table,
        "score_table": score_table,
        "feature_table": feature_table,
        "lsh_table": lsh_table,
        "peer_target_table": peer_target_table,
        "cms_public_measure_table": cms_public_measure_table,
        "episode_profile_table": episode_profile_table,
        "facility_affiliation_table": facility_affiliation_table,
        "v50_signals_table": v50_signals_table,
        "v50_signals_table_exists": v50_signals_table_exists,
        "facility_affil_raw_table": facility_affil_raw_table,
        "facility_affil_raw_table_exists": facility_affil_raw_table_exists,
        "care_compare_facility_exists": care_compare_facility_exists,
        "zip_ring_table": _zip_ring_table_name(peer_target_table),
        "rx_agg_table": rx_agg_table,
        "rx_table": rx_table,
        "rx_agg_table_exists": rx_agg_table_exists,
        "rx_table_exists": rx_table_exists,
        "use_npi_range_shard": False,
        "feature_npi_col": feature_npi_col,
        "feature_year_col": feature_year_col,
        "feature_procedure_bucket_col": feature_procedure_bucket_col,
        "lsh_npi_col": lsh_npi_col,
        "lsh_year_col": lsh_year_col,
        "lsh_band_no_col": lsh_band_no_col,
        "lsh_band_hash_col": lsh_band_hash_col,
        "peer_target_year_col": peer_target_year_col,
        "peer_target_approp_col": peer_target_appropr_col,
        "peer_target_cost_col": peer_target_cost_col,
        "peer_target_effect_col": peer_target_effect_col,
        "peer_target_qpp_cost_col": peer_target_qpp_cost_col,
        "peer_target_rx_appropr_col": peer_target_rx_appropr_col,
        "peer_target_has_v3_cols": "target_log_cost_sum" in peer_target_columns,
        "peer_target_has_loo_bounds": {"cost_p01", "cost_p99", "approp_p01", "approp_p99"}.issubset(
            peer_target_columns
        ),
        "peer_target_has_qpp_order_cols": {"qpp_q50_0", "qpp_q50_1", "qpp_q50_2"}.issubset(peer_target_columns),
        "peer_target_has_qpp_cost_order_cols": {
            "peer_n_qpp_cost",
            "target_qpp_cost_iqr",
            "qpp_cost_q25_0",
            "qpp_cost_q25_1",
            "qpp_cost_q25_2",
            "qpp_cost_q50_0",
            "qpp_cost_q50_1",
            "qpp_cost_q50_2",
            "qpp_cost_q75_0",
            "qpp_cost_q75_1",
            "qpp_cost_q75_2",
        }.issubset(peer_target_columns),
        "peer_target_has_est_cols": "est_rr_point" in peer_target_columns,
        "feature_has_v3_cols": "cost_med_per_bene" in feature_columns,
        "feature_has_v31_cost_day": "cost_allowed_per_day" in feature_columns,
        "feature_has_v41_cost_bene": "cost_effective_bene_n" in feature_columns,
        "feature_has_carry_forward_col": "is_prior_year_carry_forward" in feature_columns,
        "feature_has_v50_org_cols": {
            "resolved_org_pac_id",
            "resolved_aco_id",
            "resolved_org_member_count",
            "org_link_source",
        }.issubset(feature_columns),
        "measure_has_v50_cols": {"attribution_scope", "raw_cms_rate"}.issubset(measure_columns),
        "npi_table_has_deactivation_date": "npi_deactivation_date" in npi_columns,
        "npi_table_has_reactivation_date": "npi_reactivation_date" in npi_columns,
        "qpp_has_attribution_cols": "attribution_type" in qpp_stage_columns,
        "qpp_has_org_cols": {"org_pac_id", "org_member_count"}.issubset(qpp_stage_columns),
        "dac_group_site_exists": dac_group_site_exists,
        "model_version": validated_model_version,
        "measure_has_v3_cols": "log_risk_ratio" in measure_columns,
        "domain_has_v3_cols": "log_risk_ratio" in domain_columns,
        "feature_insert_cols_sql": feature_insert_cols_sql,
        "feature_select_cols_sql": feature_select_cols_sql,
        "lsh_insert_cols_sql": lsh_insert_cols_sql,
        "lsh_select_cols_sql": lsh_select_cols_sql,
        "peer_target_insert_cols_sql": peer_target_insert_cols_sql,
        "peer_target_select_cols_sql": peer_target_select_cols_sql,
        "measure_insert_cols_sql": measure_insert_cols_sql,
        "measure_select_cols_sql": measure_select_cols_sql,
        "domain_insert_cols_sql": domain_insert_cols_sql,
        "domain_select_cols_sql": domain_select_cols_sql,
        "score_insert_cols_sql": score_insert_cols_sql,
        "score_select_cols_sql": score_select_cols_sql,
        "feature_specialty_expr": feature_specialty_expr,
        "feature_taxonomy_expr": feature_taxonomy_expr,
        "feature_classification_expr": feature_classification_expr,
        "feature_procedure_bucket_expr": feature_procedure_bucket_expr,
        "feature_state_expr": feature_state_expr,
        "feature_zip_expr": feature_zip_expr,
        "feature_provider_class_expr": feature_provider_class_expr,
        "feature_location_source_expr": feature_location_source_expr,
        "feature_has_enrollment_expr": feature_has_enrollment_expr,
        "feature_has_medicare_claims_expr": feature_has_medicare_claims_expr,
        "peer_scope_expr": peer_scope_expr,
        "peer_benchmark_mode_expr": peer_benchmark_mode_expr,
        "peer_geo_value_expr": peer_geo_value_expr,
        "peer_cohort_level_expr": peer_cohort_level_expr,
        "peer_peer_n_expr": peer_peer_n_expr,
        "peer_specialty_expr": peer_specialty_expr,
        "peer_taxonomy_expr": peer_taxonomy_expr,
        "peer_classification_expr": peer_classification_expr,
        "peer_procedure_bucket_expr": peer_procedure_bucket_expr,
        "provider_rx_cte": provider_rx_cte,
        "benchmark_modes": benchmark_modes,
        "benchmark_mode_values": benchmark_mode_values,
        "benchmark_mode_list_sql": benchmark_mode_list_sql,
        "measure_meta_sources": measure_metadata_source_by_alias,
        "score_optional_pairs": score_optional_pairs,
        "npi_table_exists": npi_table_exists,
        "taxonomy_table_exists": taxonomy_table_exists,
        "nucc_table_exists": nucc_table_exists,
        "provider_enrichment_exists": provider_enrichment_exists,
        "doctor_clinician_exists": doctor_clinician_exists,
        "unified_address_exists": unified_address_exists,
        "npi_address_exists": npi_address_exists,
        "geo_zip_exists": geo_zip_exists,
        "procedure_table_exists": procedure_table_exists,
        "procedure_table_has_reported_code": "reported_code" in procedure_table_columns,
        "procedure_location_exists": procedure_location_exists,
        "procedure_location_has_metrics": {
            "total_services",
            "total_allowed_amount",
            "total_beneficiary_day_services",
        }.issubset(procedure_location_columns),
        "procedure_location_has_drug_ind": "drug_ind" in procedure_location_columns,
        "procedure_location_has_reported_code": "reported_code" in procedure_location_columns,
        "procedure_location_has_std_col": "total_standardized_amount" in procedure_location_columns,
        "pricing_provider_has_med_cols": {
            "med_tot_benes",
            "med_tot_srvcs",
            "med_tot_allowed_amount",
            "bene_avg_risk_score",
        }.issubset(pricing_provider_columns),
        "pricing_provider_has_std_col": "med_tot_standardized_amount" in pricing_provider_columns,
        "pricing_provider_has_dual_col": "bene_dual_count" in pricing_provider_columns,
        "pricing_provider_has_age_lt65_col": "bene_age_lt65_count" in pricing_provider_columns,
        "pricing_provider_has_drug_col": "drug_tot_allowed_amount" in pricing_provider_columns,
        "pricing_provider_has_age_col": "bene_avg_age" in pricing_provider_columns,
        "unified_address_has_multi_source_confirmed": "multi_source_confirmed" in unified_address_columns,
        "unified_address_has_source_count": "source_count" in unified_address_columns,
        "unified_address_has_checksum": "checksum" in unified_address_columns,
        "nucc_has_classification": "classification" in nucc_columns,
    }

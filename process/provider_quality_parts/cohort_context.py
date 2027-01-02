# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cohort materialization context assembly for provider-quality imports."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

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

_FEATURE_INSERT_CANDIDATES: tuple[tuple[str, str], ...] = (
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
)

_LSH_INSERT_CANDIDATES: tuple[tuple[str, str], ...] = (
    ("npi", "s.npi"),
    ("year", "s.year"),
    ("band_no", "s.band_no"),
    ("band_index", "s.band_no"),
    ("band_hash", "s.band_hash"),
    ("hash_value", "s.band_hash"),
    ("rows_in_band", "s.rows_in_band"),
    ("source", "s.source"),
    ("updated_at", "s.updated_at"),
)

_PEER_TARGET_INSERT_CANDIDATES: tuple[tuple[str, str], ...] = (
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
)

_MEASURE_OPTIONAL_CANDIDATES: tuple[tuple[str, str], ...] = (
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
)

_MEASURE_BASE_INSERT_COLUMNS: tuple[str, ...] = (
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
)

_DOMAIN_OPTIONAL_CANDIDATES: tuple[tuple[str, str], ...] = (
    ("log_risk_ratio", "d.log_risk_ratio::float8"),
    ("log_variance", "d.log_variance::float8"),
    ("shrinkage_reliability", "d.shrinkage_reliability::float8"),
)

_DOMAIN_BASE_INSERT_COLUMNS: tuple[str, ...] = (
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
)

_SCORE_META_OPTIONAL_BY_ALIAS: dict[str, tuple[tuple[str, str], ...]] = {
    "selected_cohort_level": (
        ("cohort_level", "cm.selected_cohort_level"),
        ("cohort_tier", "cm.selected_cohort_level"),
    ),
    "selected_geography_scope": (
        ("cohort_geography_scope", "cm.selected_geography_scope"),
        ("cohort_geo_scope", "cm.selected_geography_scope"),
    ),
    "selected_geography_value": (
        ("cohort_geography_value", "cm.selected_geography_value"),
        ("cohort_geo_value", "cm.selected_geography_value"),
    ),
    "selected_specialty": (
        ("cohort_specialty", "cm.selected_specialty"),
        ("cohort_specialty_key", "cm.selected_specialty"),
    ),
    "selected_taxonomy": (
        ("cohort_taxonomy", "cm.selected_taxonomy"),
        ("cohort_taxonomy_code", "cm.selected_taxonomy"),
    ),
    "selected_classification": (("cohort_classification", "cm.selected_classification"),),
    "selected_procedure_bucket": (("cohort_procedure_bucket", "cm.selected_procedure_bucket"),),
    "selected_peer_n": (("cohort_peer_n", "ROUND(cm.selected_peer_n)::int"),),
}

_SCORE_EXTRA_OPTIONAL_CANDIDATES: tuple[tuple[str, str], ...] = (
    ("claims_only_score_0_100", "c.claims_only_score_0_100::float8"),
    ("claims_only_rr_point", "c.claims_only_rr_point::float8"),
    ("active_domain_count", "c.active_domain_count::int"),
    ("qpp_attribution_type", "c.qpp_attribution_type::varchar"),
    ("qpp_conflict_flag", "c.qpp_conflict_flag::boolean"),
)

_SCORE_BASE_INSERT_COLUMNS: tuple[str, ...] = (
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
)

_SCORE_BASE_SELECT_TAIL: tuple[str, ...] = (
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
)

_PEER_REQUIRED_COLUMN_SPECS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("peer_target_year_col", ("year",)),
    ("peer_target_geo_scope_col", ("geography_scope", "geo_scope")),
    ("peer_target_geo_value_col", ("geography_value", "geo_value")),
    ("peer_target_cohort_level_col", ("cohort_level", "cohort_tier")),
    ("peer_target_peer_n_col", ("peer_n", "peer_count", "provider_count")),
    ("peer_target_approp_col", ("target_appropriateness",)),
    ("peer_target_cost_col", ("target_cost",)),
    ("peer_target_effect_col", ("target_effectiveness",)),
    ("peer_target_qpp_cost_col", ("target_qpp_cost",)),
    ("peer_target_rx_appropr_col", ("target_rx_appropriateness",)),
)

_PEER_OPTIONAL_COLUMN_SPECS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("peer_target_benchmark_mode_col", ("benchmark_mode",)),
    ("peer_target_specialty_col", ("specialty", "specialty_key")),
    ("peer_target_taxonomy_col", ("taxonomy", "taxonomy_code")),
    ("peer_target_classification_col", ("classification",)),
    ("peer_target_procedure_bucket_col", ("procedure_bucket",)),
)


def _cohort_table_names(classes: dict[str, Any]) -> dict[str, Any]:
    """Resolve core, optional v5.0, and derived helper table names from staged models."""
    qpp_table = classes["PricingQppProvider"].__tablename__
    peer_target_table = classes["PricingProviderQualityPeerTarget"].__tablename__
    cms_public_cls = classes.get("PricingCmsPublicMeasure")
    episode_profile_cls = classes.get("PricingProviderEpisodeProfile")
    facility_affiliation_cls = classes.get("PricingProviderFacilityAffiliation")
    return {
        "qpp_table": qpp_table,
        "svi_table": classes["PricingSviZcta"].__tablename__,
        "measure_table": classes["PricingProviderQualityMeasure"].__tablename__,
        "domain_table": classes["PricingProviderQualityDomain"].__tablename__,
        "score_table": classes["PricingProviderQualityScore"].__tablename__,
        "feature_table": classes["PricingProviderQualityFeature"].__tablename__,
        "lsh_table": classes["PricingProviderQualityProcedureLSH"].__tablename__,
        "peer_target_table": peer_target_table,
        "cms_public_measure_table": cms_public_cls.__tablename__ if cms_public_cls is not None else None,
        "episode_profile_table": episode_profile_cls.__tablename__ if episode_profile_cls is not None else None,
        "facility_affiliation_table": (
            facility_affiliation_cls.__tablename__ if facility_affiliation_cls is not None else None
        ),
        "v50_signals_table": provider_quality_v50_signals_table(classes),
        "rx_table": PricingProviderPrescription.__tablename__,
        "rx_agg_table": qpp_table.replace("pricing_qpp_provider_", "pricing_provider_quality_rx_agg_", 1),
        "facility_affil_raw_table": _provider_quality_facility_affil_raw_table(classes),
        "zip_ring_table": _zip_ring_table_name(peer_target_table),
    }


async def _probe_source_availability(
    schema: str,
    tables_by_key: dict[str, Any],
    table_exists: Callable[[str, str], Awaitable[bool]],
) -> tuple[dict[str, bool], bool]:
    """Check availability of upstream and helper tables in the active schema."""
    table_checks: tuple[tuple[str, str], ...] = (
        ("rx_table_exists", tables_by_key["rx_table"]),
        ("rx_agg_table_exists", tables_by_key["rx_agg_table"]),
        ("v50_signals_table_exists", tables_by_key["v50_signals_table"]),
        ("facility_affil_raw_table_exists", tables_by_key["facility_affil_raw_table"]),
        ("npi_table_exists", NPIData.__tablename__),
        ("care_compare_facility_exists", CMSCareCompareFacility.__tablename__),
        ("taxonomy_table_exists", NPIDataTaxonomy.__tablename__),
        ("nucc_table_exists", NUCCTaxonomy.__tablename__),
        ("provider_enrichment_exists", ProviderEnrichmentSummary.__tablename__),
        ("doctor_clinician_exists", DoctorClinicianAddress.__tablename__),
        ("unified_address_exists", EntityAddressUnified.__tablename__),
        ("npi_address_exists", NPIAddress.__tablename__),
        ("geo_zip_exists", GeoZipLookup.__tablename__),
        ("procedure_table_exists", PricingProviderProcedure.__tablename__),
        ("procedure_location_exists", PricingProviderProcedureLocation.__tablename__),
        ("dac_group_site_exists", CMSDoctorGroupSite.__tablename__),
    )
    availability_by_key: dict[str, bool] = {}
    for flag_key, table_name in table_checks:
        availability_by_key[flag_key] = await table_exists(schema, table_name)
    has_pricing_provider = await table_exists(schema, PricingProvider.__tablename__)
    return availability_by_key, has_pricing_provider


async def _probe_source_column_flags(
    schema: str,
    availability_by_key: dict[str, bool],
    has_pricing_provider: bool,
    table_columns: Callable[[str, str], Awaitable[set[str]]],
) -> dict[str, bool]:
    """Inspect optional upstream source columns when their owning tables exist."""
    npi_columns = (
        await table_columns(schema, NPIData.__tablename__) if availability_by_key["npi_table_exists"] else set()
    )
    pricing_provider_columns = (
        await table_columns(schema, PricingProvider.__tablename__) if has_pricing_provider else set()
    )
    procedure_columns = (
        await table_columns(schema, PricingProviderProcedure.__tablename__)
        if availability_by_key["procedure_table_exists"]
        else set()
    )
    procedure_loc_columns = (
        await table_columns(schema, PricingProviderProcedureLocation.__tablename__)
        if availability_by_key["procedure_location_exists"]
        else set()
    )
    unified_addr_columns = (
        await table_columns(schema, EntityAddressUnified.__tablename__)
        if availability_by_key["unified_address_exists"]
        else set()
    )
    nucc_columns = (
        await table_columns(schema, NUCCTaxonomy.__tablename__) if availability_by_key["nucc_table_exists"] else set()
    )
    return {
        "npi_table_has_deactivation_date": "npi_deactivation_date" in npi_columns,
        "npi_table_has_reactivation_date": "npi_reactivation_date" in npi_columns,
        "procedure_table_has_reported_code": "reported_code" in procedure_columns,
        "procedure_location_has_metrics": {
            "total_services",
            "total_allowed_amount",
            "total_beneficiary_day_services",
        }.issubset(procedure_loc_columns),
        "procedure_location_has_drug_ind": "drug_ind" in procedure_loc_columns,
        "procedure_location_has_reported_code": "reported_code" in procedure_loc_columns,
        "procedure_location_has_std_col": "total_standardized_amount" in procedure_loc_columns,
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
        "unified_address_has_multi_source_confirmed": "multi_source_confirmed" in unified_addr_columns,
        "unified_address_has_source_count": "source_count" in unified_addr_columns,
        "unified_address_has_checksum": "checksum" in unified_addr_columns,
        "nucc_has_classification": "classification" in nucc_columns,
    }


def _cohort_model_columns(classes: dict[str, type]) -> dict[str, set[str]]:
    """Return available column sets for each staged cohort ORM model."""
    return {
        "qpp_stage": _model_columns(classes.get("PricingQppProvider")),
        "feature": _model_columns(classes.get("PricingProviderQualityFeature")),
        "lsh": _model_columns(classes.get("PricingProviderQualityProcedureLSH")),
        "peer_target": _model_columns(classes.get("PricingProviderQualityPeerTarget")),
        "measure": _model_columns(classes.get("PricingProviderQualityMeasure")),
        "domain": _model_columns(classes.get("PricingProviderQualityDomain")),
        "score": _model_columns(classes.get("PricingProviderQualityScore")),
    }


def _required_feature_lsh_columns(feature_columns: set[str], lsh_columns: set[str]) -> dict[str, str]:
    """Validate and resolve mandatory columns for feature and LSH staging models."""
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
    return {
        "feature_npi_col": feature_npi_col,
        "feature_year_col": feature_year_col,
        "lsh_npi_col": lsh_npi_col,
        "lsh_year_col": lsh_year_col,
        "lsh_band_no_col": lsh_band_no_col,
        "lsh_band_hash_col": lsh_band_hash_col,
    }


def _required_peer_columns(peer_target_columns: set[str]) -> dict[str, str | None]:
    """Validate required peer-target columns and resolve optional cohort dimension columns."""
    resolved_by_key: dict[str, str | None] = {}
    for key, candidates in _PEER_REQUIRED_COLUMN_SPECS:
        col_name = _first_existing_column(peer_target_columns, *candidates)
        if not col_name:
            raise RuntimeError("cohort peer-target model is missing required columns")
        resolved_by_key[key] = col_name
    for key, candidates in _PEER_OPTIONAL_COLUMN_SPECS:
        resolved_by_key[key] = _first_existing_column(peer_target_columns, *candidates)
    return resolved_by_key


def _core_insert_sql_map(model_columns_by_role: dict[str, set[str]]) -> dict[str, str]:
    """Build INSERT and SELECT column SQL lists for feature, LSH, and peer-target models."""
    feature_pairs = _optional_column_pairs(model_columns_by_role["feature"], _FEATURE_INSERT_CANDIDATES)
    lsh_pairs = _optional_column_pairs(model_columns_by_role["lsh"], _LSH_INSERT_CANDIDATES)
    peer_pairs = _optional_column_pairs(model_columns_by_role["peer_target"], _PEER_TARGET_INSERT_CANDIDATES)
    if not feature_pairs or not lsh_pairs or not peer_pairs:
        raise RuntimeError("cohort models do not expose insertable columns")
    return {
        "feature_insert_cols_sql": ",\n            ".join(column for column, _ in feature_pairs),
        "feature_select_cols_sql": ",\n            ".join(expr for _, expr in feature_pairs),
        "lsh_insert_cols_sql": ",\n            ".join(column for column, _ in lsh_pairs),
        "lsh_select_cols_sql": ",\n            ".join(expr for _, expr in lsh_pairs),
        "peer_target_insert_cols_sql": ",\n            ".join(column for column, _ in peer_pairs),
        "peer_target_select_cols_sql": ",\n            ".join(expr for _, expr in peer_pairs),
    }


def _lower_trim_feature_expr(col_name: str | None) -> str:
    if not col_name:
        return "'unknown'::varchar"
    return f"COALESCE(NULLIF(LOWER(BTRIM(COALESCE(f.{col_name}, ''))), ''), 'unknown')"


def _feature_sql_expressions(feature_columns: set[str]) -> dict[str, Any]:
    """Render normalized SQL expressions for cohort feature dimensions."""
    specialty_col = _first_existing_column(feature_columns, "specialty", "specialty_key")
    taxonomy_col = _first_existing_column(feature_columns, "taxonomy", "taxonomy_code")
    classification_col = _first_existing_column(feature_columns, "taxonomy_classification", "classification")
    bucket_col = _first_existing_column(feature_columns, "procedure_bucket")
    state_col = _first_existing_column(feature_columns, "state")
    zip_col = _first_existing_column(feature_columns, "zip5")
    provider_class_col = _first_existing_column(feature_columns, "provider_class")
    location_col = _first_existing_column(feature_columns, "location_source")
    enrollment_col = _first_existing_column(feature_columns, "has_enrollment")
    medicare_col = _first_existing_column(feature_columns, "has_medicare_claims")
    return {
        "feature_procedure_bucket_col": bucket_col,
        "feature_specialty_expr": _lower_trim_feature_expr(specialty_col),
        "feature_taxonomy_expr": _lower_trim_feature_expr(taxonomy_col),
        "feature_classification_expr": _lower_trim_feature_expr(classification_col),
        "feature_procedure_bucket_expr": (
            f"COALESCE(NULLIF(BTRIM(COALESCE(f.{bucket_col}, '')), ''), 'bucket:none')"
            if bucket_col
            else "'bucket:none'::varchar"
        ),
        "feature_state_expr": (
            f"NULLIF(UPPER(BTRIM(COALESCE(f.{state_col}, ''))), '')" if state_col else "NULL::varchar"
        ),
        "feature_zip_expr": f"NULLIF(BTRIM(COALESCE(f.{zip_col}, '')), '')" if zip_col else "NULL::varchar",
        "feature_provider_class_expr": _lower_trim_feature_expr(provider_class_col),
        "feature_location_source_expr": (
            f"COALESCE(NULLIF(BTRIM(COALESCE(f.{location_col}, '')), ''), 'claims_pricing')"
            if location_col
            else "'claims_pricing'::varchar"
        ),
        "feature_has_enrollment_expr": f"COALESCE(f.{enrollment_col}, FALSE)" if enrollment_col else "FALSE",
        "feature_has_medicare_claims_expr": f"COALESCE(f.{medicare_col}, FALSE)" if medicare_col else "FALSE",
    }


def _peer_sql_expressions(peer_cols: dict[str, str | None]) -> dict[str, str]:
    """Render peer-target lookup column expressions with schema-compatibility defaults."""
    benchmark_col = peer_cols["peer_target_benchmark_mode_col"]
    specialty_col = peer_cols["peer_target_specialty_col"]
    taxonomy_col = peer_cols["peer_target_taxonomy_col"]
    classification_col = peer_cols["peer_target_classification_col"]
    bucket_col = peer_cols["peer_target_procedure_bucket_col"]
    return {
        "peer_scope_expr": f"t.{peer_cols['peer_target_geo_scope_col']}",
        "peer_benchmark_mode_expr": f"t.{benchmark_col}" if benchmark_col else "'national'::varchar",
        "peer_geo_value_expr": f"t.{peer_cols['peer_target_geo_value_col']}",
        "peer_cohort_level_expr": f"t.{peer_cols['peer_target_cohort_level_col']}",
        "peer_peer_n_expr": f"t.{peer_cols['peer_target_peer_n_col']}",
        "peer_specialty_expr": f"t.{specialty_col}" if specialty_col else "'unknown'::varchar",
        "peer_taxonomy_expr": f"t.{taxonomy_col}" if taxonomy_col else "'unknown'::varchar",
        "peer_classification_expr": f"t.{classification_col}" if classification_col else "'unknown'::varchar",
        "peer_procedure_bucket_expr": f"t.{bucket_col}" if bucket_col else "'bucket:none'::varchar",
    }


def _measure_insert_sql_map(measure_columns: set[str]) -> dict[str, str]:
    """Build Phase 5 measure INSERT and SELECT projection SQL lists."""
    optional_pairs = _optional_column_pairs(measure_columns, _MEASURE_OPTIONAL_CANDIDATES)
    insert_columns = [*_MEASURE_BASE_INSERT_COLUMNS, *(column for column, _ in optional_pairs)]
    select_columns = [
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
        *(expr for _, expr in optional_pairs),
    ]
    return {
        "measure_insert_cols_sql": ",\n            ".join(insert_columns),
        "measure_select_cols_sql": ",\n            ".join(select_columns),
    }


def _domain_insert_sql_map(domain_columns: set[str]) -> dict[str, str]:
    """Build Phase 6 domain INSERT and SELECT projection SQL lists."""
    optional_pairs = _optional_column_pairs(domain_columns, _DOMAIN_OPTIONAL_CANDIDATES)
    insert_columns = [*_DOMAIN_BASE_INSERT_COLUMNS, *(column for column, _ in optional_pairs)]
    select_columns = [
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
        *(expr for _, expr in optional_pairs),
    ]
    return {
        "domain_insert_cols_sql": ",\n            ".join(insert_columns),
        "domain_select_cols_sql": ",\n            ".join(select_columns),
    }


def _measure_meta_sources(measure_columns: set[str]) -> dict[str, str]:
    """Map selected cohort metadata aliases to available columns on the measure model."""
    meta_candidates_by_alias = {
        "selected_cohort_level": ("cohort_level", "cohort_tier"),
        "selected_geography_scope": ("cohort_geography_scope", "cohort_geo_scope"),
        "selected_geography_value": ("cohort_geography_value", "cohort_geo_value"),
        "selected_specialty": ("cohort_specialty", "cohort_specialty_key"),
        "selected_taxonomy": ("cohort_taxonomy", "cohort_taxonomy_code"),
        "selected_classification": ("cohort_classification",),
        "selected_procedure_bucket": ("cohort_procedure_bucket",),
        "selected_peer_n": ("cohort_peer_n",),
    }
    resolved_by_alias: dict[str, str] = {}
    for alias, candidates in meta_candidates_by_alias.items():
        col_name = _first_existing_column(measure_columns, *candidates)
        if col_name:
            resolved_by_alias[alias] = col_name
    return resolved_by_alias


def _score_insert_sql_map(
    score_columns: set[str],
    measure_meta_sources: dict[str, str],
    validated_model_version: str,
) -> dict[str, Any]:
    """Build Phase 7 score INSERT and SELECT projection SQL lists and optional pairs."""
    optional_candidates: list[tuple[str, str]] = []
    for alias, pairs in _SCORE_META_OPTIONAL_BY_ALIAS.items():
        if alias in measure_meta_sources:
            optional_candidates.extend(pairs)
    optional_candidates.extend(_SCORE_EXTRA_OPTIONAL_CANDIDATES)
    score_optional_pairs = _optional_column_pairs(score_columns, tuple(optional_candidates))
    insert_columns = [*_SCORE_BASE_INSERT_COLUMNS, *(column for column, _ in score_optional_pairs)]
    select_columns = [
        "c.npi",
        "c.year",
        f"'{validated_model_version}'::varchar AS model_version",
        *_SCORE_BASE_SELECT_TAIL,
        *(expr for _, expr in score_optional_pairs),
    ]
    return {
        "score_insert_cols_sql": ",\n            ".join(insert_columns),
        "score_select_cols_sql": ",\n            ".join(select_columns),
        "score_optional_pairs": score_optional_pairs,
    }


def _provider_rx_cte_sql(
    schema: str,
    rx_agg_table: str,
    rx_table: str,
    *,
    is_rx_agg_available: bool,
    is_rx_available: bool,
) -> str:
    """Render the prescription-count CTE backed by pre-aggregated, raw, or empty source."""
    if is_rx_agg_available:
        return f"""
        provider_rx AS (
            SELECT
                r.npi,
                r.year,
                COALESCE(r.total_rx_claims, 0.0)::float8 AS total_rx_claims,
                COALESCE(r.total_rx_beneficiaries, 0.0)::float8 AS total_rx_beneficiaries
            FROM {schema}.{rx_agg_table} r
        ),
        """
    if is_rx_available:
        return f"""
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
    return """
        provider_rx AS (
            SELECT
                NULL::bigint AS npi,
                NULL::int AS year,
                0.0::float8 AS total_rx_claims,
                0.0::float8 AS total_rx_beneficiaries
            WHERE FALSE
        ),
        """


def _model_capability_flags(model_columns_by_role: dict[str, set[str]]) -> dict[str, bool]:
    """Compute schema-version capability flags across staged cohort models."""
    peer_cols = model_columns_by_role["peer_target"]
    feature_cols = model_columns_by_role["feature"]
    measure_cols = model_columns_by_role["measure"]
    domain_cols = model_columns_by_role["domain"]
    qpp_cols = model_columns_by_role["qpp_stage"]
    return {
        "peer_target_has_v3_cols": "target_log_cost_sum" in peer_cols,
        "peer_target_has_loo_bounds": {"cost_p01", "cost_p99", "approp_p01", "approp_p99"}.issubset(peer_cols),
        "peer_target_has_qpp_order_cols": {"qpp_q50_0", "qpp_q50_1", "qpp_q50_2"}.issubset(peer_cols),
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
        }.issubset(peer_cols),
        "peer_target_has_est_cols": "est_rr_point" in peer_cols,
        "feature_has_v3_cols": "cost_med_per_bene" in feature_cols,
        "feature_has_v31_cost_day": "cost_allowed_per_day" in feature_cols,
        "feature_has_v41_cost_bene": "cost_effective_bene_n" in feature_cols,
        "feature_has_carry_forward_col": "is_prior_year_carry_forward" in feature_cols,
        "feature_has_v50_org_cols": {
            "resolved_org_pac_id",
            "resolved_aco_id",
            "resolved_org_member_count",
            "org_link_source",
        }.issubset(feature_cols),
        "measure_has_v50_cols": {"attribution_scope", "raw_cms_rate"}.issubset(measure_cols),
        "qpp_has_attribution_cols": "attribution_type" in qpp_cols,
        "qpp_has_org_cols": {"org_pac_id", "org_member_count"}.issubset(qpp_cols),
        "measure_has_v3_cols": "log_risk_ratio" in measure_cols,
        "domain_has_v3_cols": "log_risk_ratio" in domain_cols,
    }


async def _build_cohort_materialization_context(
    classes: dict[str, Any],
    schema: str,
    *,
    table_exists: Callable[[str, str], Awaitable[bool]] = _is_table_available,
    table_columns: Callable[[str, str], Awaitable[set[str]]] = _table_columns,
) -> dict[str, Any]:
    """Build table and column context for v3.0 cohort materialization."""
    tables_by_key = _cohort_table_names(classes)
    availability_by_key, has_pricing_provider = await _probe_source_availability(schema, tables_by_key, table_exists)
    source_col_flags = await _probe_source_column_flags(
        schema, availability_by_key, has_pricing_provider, table_columns
    )
    model_cols_by_role = _cohort_model_columns(classes)
    feature_lsh_cols = _required_feature_lsh_columns(model_cols_by_role["feature"], model_cols_by_role["lsh"])
    peer_cols = _required_peer_columns(model_cols_by_role["peer_target"])
    measure_meta_sources = _measure_meta_sources(model_cols_by_role["measure"])
    validated_model_version = _validated_build_model_version(PROVIDER_QUALITY_MODEL_VERSION)
    benchmark_modes = _benchmark_modes_for_materialization(PROVIDER_QUALITY_BENCHMARK_MODE)
    peer_col_exports = {
        key: peer_cols[key]
        for key in (
            "peer_target_year_col",
            "peer_target_approp_col",
            "peer_target_cost_col",
            "peer_target_effect_col",
            "peer_target_qpp_cost_col",
            "peer_target_rx_appropr_col",
        )
    }
    return {
        "schema": schema,
        "use_npi_range_shard": False,
        "model_version": validated_model_version,
        "benchmark_modes": benchmark_modes,
        "benchmark_mode_values": ",\n                ".join(f"('{mode}'::varchar)" for mode in benchmark_modes),
        "benchmark_mode_list_sql": ", ".join(f"'{mode}'" for mode in benchmark_modes),
        "measure_meta_sources": measure_meta_sources,
        "provider_rx_cte": _provider_rx_cte_sql(
            schema,
            tables_by_key["rx_agg_table"],
            tables_by_key["rx_table"],
            is_rx_agg_available=availability_by_key["rx_agg_table_exists"],
            is_rx_available=availability_by_key["rx_table_exists"],
        ),
        **tables_by_key,
        **availability_by_key,
        **source_col_flags,
        **feature_lsh_cols,
        **peer_col_exports,
        **_model_capability_flags(model_cols_by_role),
        **_core_insert_sql_map(model_cols_by_role),
        **_measure_insert_sql_map(model_cols_by_role["measure"]),
        **_domain_insert_sql_map(model_cols_by_role["domain"]),
        **_score_insert_sql_map(model_cols_by_role["score"], measure_meta_sources, validated_model_version),
        **_feature_sql_expressions(model_cols_by_role["feature"]),
        **_peer_sql_expressions(peer_cols),
    }

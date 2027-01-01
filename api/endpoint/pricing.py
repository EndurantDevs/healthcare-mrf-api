# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import logging
import os
import time
from collections import OrderedDict
from collections.abc import Mapping
from copy import deepcopy
from functools import cache
from typing import Any

import sanic.exceptions
from sanic import Blueprint
from sanic.exceptions import InvalidUsage
from sqlalchemy import (
    Column,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    and_,
    func,
    select,
)

from api.address_source_filter import parse_min_address_sources
from api.billing_search_cursor import (
    BillingSearchCursorError as BillingSearchCursorError,
)
from api.billing_search_cursor import (
    BillingSearchCursorGenerationExpired as BillingSearchCursorGenerationExpired,
)
from api.billing_search_cursor_keys import (
    BillingSearchCursorKeyringError as BillingSearchCursorKeyringError,
)
from api.billing_search_http import serve_billing_search_get
from api.code_systems import INTERNAL_PROCEDURE_CODE_SYSTEM as INTERNAL_PROCEDURE_CODE_SYSTEM
from api.code_systems import INTERNAL_RX_CODE_SYSTEM as INTERNAL_RX_CODE_SYSTEM
from api.code_systems import reported_procedure_code_system
from api.control_auth import require_control_auth as require_control_auth
from api.custom_import_provider_service_sql import provider_service_native_args
from api.endpoint.pagination import parse_pagination
from api.http.openapi_contract import openapi_query_params
from api.network_address_scope import canonical_network_read
from api.plan_pricing_em_distance import is_em_distance_projection_ready
from api.plan_pricing_projection import (
    PlanPricingProjectionUnavailable as PlanPricingProjectionUnavailable,
)
from api.plan_pricing_projection import (
    PlanPricingProjectionUnsupported as PlanPricingProjectionUnsupported,
)
from api.plan_pricing_projection_contract import FACTOR_CONTRACT as FACTOR_CONTRACT
from api.plan_pricing_state_scan import (
    PlanPricingStateScanBudgetExceeded as PlanPricingStateScanBudgetExceeded,
)
from api.plan_pricing_state_scan import (
    is_plan_pricing_state_scan,
    search_plan_pricing_state_scan,
    validate_state_scan_transport,
)
from api.plan_release_serving import (
    PlanReleaseServingSelection,
    prepare_plan_release_bindings,
    resolve_plan_release_serving,
)
from api.plan_release_serving_resolution import (
    _release_market_type_for_guard as _release_market_type_for_guard,
)
from api.plan_release_serving_resolution import (
    resolve_plan_release_guard_selection,
)
from api.pricing import allowed_amount_sql as _pricing_allowed_sql
from api.pricing import allowed_amounts as _pricing_allowed_amounts
from api.pricing import autocomplete as _pricing_autocomplete
from api.pricing import cost_peers as _pricing_cost_peers
from api.pricing import parsing as _pricing_parsing
from api.pricing import prescriptions as _pricing_prescriptions
from api.pricing import provider_catalog as _pricing_provider_catalog
from api.pricing import provider_procedures as _pricing_provider_procedures
from api.pricing import quality_profiles as _pricing_quality_profiles
from api.pricing import quality_scoring as _pricing_quality_scoring
from api.pricing import responses as _pricing_responses
from api.pricing import taxonomy_evidence as _pricing_taxonomy
from api.pricing import terminology as _pricing_terminology
from api.pricing import zip_radius as _pricing_zip_radius
from api.pricing.allowed_amount_sql import (
    ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK as ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK,
)
from api.pricing.allowed_amount_sql import (
    ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED as ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED,
)
from api.pricing.allowed_amount_sql import (
    ALLOWED_AMOUNT_NETWORK_SEMANTICS_OUT_OF_NETWORK as ALLOWED_AMOUNT_NETWORK_SEMANTICS_OUT_OF_NETWORK,
)
from api.pricing.allowed_amount_sql import (
    ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK as ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK,
)
from api.pricing.allowed_amount_sql import (
    ALLOWED_AMOUNT_NETWORK_STATUS_MIXED as ALLOWED_AMOUNT_NETWORK_STATUS_MIXED,
)
from api.pricing.allowed_amount_sql import (
    ALLOWED_AMOUNT_NETWORK_STATUS_NOT_CONFIRMED as ALLOWED_AMOUNT_NETWORK_STATUS_NOT_CONFIRMED,
)
from api.pricing.allowed_amount_sql import (
    allowed_amount_query_params as _allowed_amount_query_params,
)
from api.pricing.allowed_amount_sql import (
    allowed_amount_scope_from_args as _allowed_amount_scope_from_args,
)
from api.pricing.allowed_amount_sql import (
    supports_allowed_amount_fallback as _supports_allowed_amount_fallback,
)
from api.pricing.allowed_amounts import AllowedAmountSearchDeps
from api.pricing.autocomplete import AutocompleteDeps, PrescriptionAutocompletePageQuery
from api.pricing.cost_peers import CostPeersDeps
from api.pricing.group_plans import GroupPlanDeps, execute_group_plan_providers
from api.pricing.parsing import (
    INTERNAL_CODE_SYSTEM,
    MAX_LIMIT,
    PROCEDURE_COST_PROFILE_MIN_CLAIMS,
    QUALITY_BENCHMARK_MODE_ORDER,
)
from api.pricing.parsing import (
    PROCEDURE_ZIP_MAX_RADIUS_MILES as PROCEDURE_ZIP_MAX_RADIUS_MILES,
)
from api.pricing.parsing import (
    RELEASE_SELECTION_UNSET as _RELEASE_SELECTION_UNSET,
)
from api.pricing.parsing import (
    as_float as _as_float,
)
from api.pricing.parsing import (
    as_int as _as_int,
)
from api.pricing.parsing import (
    geography_candidates as _geography_candidates,
)
from api.pricing.parsing import (
    get_session as _get_session,
)
from api.pricing.parsing import (
    is_boolean_arg_enabled as _is_boolean_arg_enabled,
)
from api.pricing.parsing import (
    parse_specialty_key as _parse_specialty_key,
)
from api.pricing.parsing import (
    row_to_dict as _row_to_dict,
)
from api.pricing.prescriptions import (
    PrescriptionProviderFilters as _PrescriptionProviderFilters,
)
from api.pricing.prescriptions import PrescriptionsDeps
from api.pricing.procedure_cost_level import ProcedureCostLevelDeps, execute_procedure_cost_level
from api.pricing.provider_catalog import ProviderCatalogDeps
from api.pricing.provider_procedures import ProviderProceduresDeps
from api.pricing.provider_scores import ProviderScoreDeps, execute_pricing_provider_score
from api.pricing.providers_by_procedure import (
    ProcedureSearchDeps,
    ProcedureSearchInput,
    execute_providers_by_procedure,
)
from api.pricing.quality_profiles import (
    build_quality_mode_payload as _build_quality_mode_payload,
)
from api.pricing.quality_profiles import (
    ci_payload as _ci_payload,
)
from api.pricing.quality_profiles import (
    cohort_context_from_score_row as _cohort_context_from_score_row,
)
from api.pricing.quality_profiles import (
    collect_peer_target_candidates as _collect_peer_target_candidates,
)
from api.pricing.quality_profiles import (
    collect_provider_scope_variant_candidates as _collect_provider_scope_variant_candidates,
)
from api.pricing.quality_profiles import (
    empty_domain_payloads_by_name as _empty_domain_payloads_by_name,
)
from api.pricing.quality_profiles import (
    estimated_data_coverage_score as _estimated_data_coverage_score,
)
from api.pricing.quality_profiles import (
    selected_geography_label as _selected_geography_label,
)
from api.pricing.quality_profiles import (
    variant_scope_inputs_from_mode as _variant_scope_inputs_from_mode_payload,
)
from api.pricing.quality_scoring import (
    QualityScoringDeps,
)
from api.pricing.quality_scoring import (
    build_live_mode_payload as _build_live_mode_payload,
)
from api.pricing.quality_scoring import (
    build_live_variant_payload as _build_live_variant_payload,
)
from api.pricing.taxonomy_evidence import (
    TaxonomyEvidenceDeps,
)
from api.pricing.taxonomy_evidence import (
    resolve_external_rx_codes_for_internal as _resolve_external_rx_codes_for_internal,
)
from api.pricing.taxonomy_evidence import (
    resolve_internal_rx_codes_for_request as _resolve_internal_rx_codes_for_request,
)
from api.pricing.terminology import TerminologyDeps
from api.pricing.zip_radius import ZipRadiusDeps
from api.pricing_response_aliases import (
    _add_legacy_provider_totals as _add_legacy_provider_totals,
)
from api.provider_group_plan_network_read import group_plan_arguments
from api.provider_quality_split import (
    FallbackSplitRequest as FallbackSplitRequest,
)
from api.provider_quality_split import (
    SplitEnrichmentContext,
    enrich_fallback_or_live_score_modes,
    enrich_materialized_score_modes,
    enrich_provider_list_split_pillars,
    load_materialized_quality_domains,
    resolve_active_quality_model_version,
)
from api.provider_quality_split import (
    finalize_provider_quality_response_payload as _finalize_provider_quality_response_payload,
)
from api.provider_quality_values import (
    as_bool as _provider_quality_as_bool,
)
from api.provider_quality_values import (
    estimated_benchmark_modes_for_profile as _provider_quality_estimated_modes,
)
from api.provider_quality_values import (
    is_live_mode_payload_available as _live_mode_available_helper,
)
from api.provider_quality_values import (
    normalize_cohort_level as _provider_quality_normalize_cohort_level,
)
from api.provider_quality_values import (
    provider_quality_unavailable_reasons as _quality_unavailable_reasons_helper,
)
from api.provider_service_scope import (
    _canonical_network_procedure_clause,
    _canonical_procedure_locations,
    _canonical_procedure_zip_anchor,
    _reject_resolver_only_procedure_search_params,
)
from api.provider_specialty_filters import (
    provider_specialty_taxonomy_exists_sql as provider_specialty_taxonomy_exists_sql,
)
from api.provider_specialty_filters import (
    resolve_provider_specialty_filter as resolve_provider_specialty_filter,
)
from api.provider_specialty_filters import (
    resolve_ptg_provider_specialty_filter,
)
from api.ptg2_address_policy import (
    PTG2_UNIFIED_ADDRESS_COLUMNS as PTG2_UNIFIED_ADDRESS_COLUMNS,
)
from api.ptg2_audit_occurrences import audit_occurrences_payload
from api.ptg2_candidate_audit import (
    attach_candidate_audit_access,
    candidate_audit_access_from_verified_request,
)
from api.ptg2_candidate_audit_batch import (
    audit_candidate_source_witness_batch,
)
from api.ptg2_candidate_audit_capacity import (
    PTG2_CANDIDATE_AUDIT_DEFAULT_PROCESS_BYTES,
    CandidateAuditProcessAdmission,
)
from api.ptg2_candidate_audit_partition import audit_candidate_partition
from api.ptg2_capacity_evidence import begin_capacity_evidence
from api.ptg2_geo_policy import is_provider_address_geo_capability_available
from api.ptg2_online_work import (
    PTG2OnlineWorkBudgetExceeded as PTG2OnlineWorkBudgetExceeded,
)
from api.ptg2_serving import (
    PTG2LocationScopeError as PTG2LocationScopeError,
)
from api.ptg2_serving import (
    PTG2ProviderFilterScopeError as PTG2ProviderFilterScopeError,
)
from api.ptg2_serving import (
    PTG2ProviderFilterUnsupportedError as PTG2ProviderFilterUnsupportedError,
)
from api.ptg2_serving import (
    _ptg2_address_serving_table,
    _ptg2_npi_scope_table,
    search_current_ptg2_index,
    search_ptg2_provider_procedures,
)
from api.ptg2_shared_blocks import (
    PTG2SharedBlockError as PTG2SharedBlockError,
)
from api.ptg2_shared_blocks import (
    shared_block_read_once_scope,
)
from api.ptg2_snapshot import current_network_snapshots_for_plan, current_source_snapshot_id_for_plan
from api.ptg2_tables import snapshot_serving_tables
from api.reader_metadata_cache import (
    clear_reader_metadata_cache,
    is_table_available_cached,
    load_table_columns_cached,
)
from api.reference_family_reads import _query_catalog_neighbors as _reference_query_catalog_neighbors
from api.reference_family_reads import claims_dictionary_tables
from api.signed_request_reader import is_owned_reader
from db.connection import db, gather_reader_calls
from db.models import (
    EntityAddressUnified,
    GeoZipLookup,
    NPIData,
    PricingPrescription,
    PricingProcedure,
    PricingProcedureGeoBenchmark,
    PricingProcedurePeerStats,
    PricingProvider,
    PricingProviderPrescription,
    PricingProviderPrescriptionAutocomplete,
    PricingProviderProcedure,
    PricingProviderProcedureCostProfile,
    PricingProviderProcedureLocation,
    ProviderEnrichmentSummary,
    TerminologySynonym,
)
from db.models import (
    NPIAddress as NPIAddress,
)
from db.models import (
    NPIDataTaxonomy as NPIDataTaxonomy,
)
from db.models import (
    NUCCTaxonomy as NUCCTaxonomy,
)
from db.prescription_autocomplete_rollup_sql import (
    prescription_autocomplete_source_fingerprint_sql,
)
from process.provider_quality_parts.scoring_math import resolve_configured_model_version
from process.ptg_parts.allowed_amounts import (
    PTG2_ALLOWED_AMOUNT_CONTRACT as PTG2_ALLOWED_AMOUNT_CONTRACT,
)
from process.ptg_parts.ptg2_manifest_artifacts import (
    PTG2ManifestArtifactError as PTG2ManifestArtifactError,
)

blueprint = Blueprint("pricing", url_prefix="/pricing", version=1)
logger = logging.getLogger(__name__)
_parse_bool = _is_boolean_arg_enabled
_cost_level_from_percentile = _pricing_parsing.cost_level_from_percentile
_has_no_ptg2_priced_items = _pricing_parsing.has_no_ptg2_priced_items
_is_broad_office_visit_cpt = _pricing_parsing.is_broad_office_visit_cpt
_aggregate_domain = _pricing_quality_profiles.aggregate_domain
_allowed_amount_geo_sql = _pricing_allowed_sql.allowed_amount_geo_sql
_allowed_amount_network_context = _pricing_allowed_amounts.allowed_amount_network_context
_allowed_amount_provider_item = _pricing_allowed_amounts.allowed_amount_provider_item
_allowed_amount_response_filters = _pricing_allowed_amounts.allowed_amount_response_filters
_allowed_amount_response_query = _pricing_allowed_amounts.allowed_amount_response_query
_allowed_amount_sources = _pricing_allowed_amounts.allowed_amount_sources
_allowed_amount_warning = _pricing_allowed_amounts.allowed_amount_warning
_allowed_evidence_coordinates = _pricing_allowed_amounts.allowed_evidence_coordinates
_allowed_release_query_scope = _pricing_allowed_amounts.allowed_release_query_scope
_annotate_ptg2_query_payload = _pricing_parsing.annotate_ptg2_query_payload
_annotate_ptg2_result_state = _pricing_parsing.annotate_ptg2_result_state
_as_bool = _provider_quality_as_bool
_distance_bucket = _pricing_parsing.distance_bucket
_estimated_benchmark_modes_for_profile = _provider_quality_estimated_modes
_estimated_confidence_score = _pricing_quality_profiles.estimated_confidence_score
_estimated_cost_level_from_risk_ratio = _pricing_quality_profiles.estimated_cost_level_from_rr
_estimated_quality_identity = _pricing_quality_scoring.estimated_quality_identity
_extract_peer_target_geography = _pricing_quality_profiles.extract_peer_target_geography
_geometric_mean = _pricing_quality_profiles.geometric_mean
_is_row_geography_match = _pricing_quality_profiles.is_row_geography_match
_live_candidate_context = _pricing_quality_scoring.live_candidate_context
_live_confidence_band = _pricing_quality_scoring.live_confidence_band
_live_score_method = _pricing_quality_scoring.live_score_method
_live_tier_evidence = _pricing_quality_scoring.live_tier_evidence
_normalize_cohort_level = _provider_quality_normalize_cohort_level
_normalize_provider_service_aggregate = _pricing_parsing.normalize_provider_service_aggregate
_normalize_service_payload = _pricing_parsing.normalize_service_payload
_parse_token_list = _pricing_quality_profiles.parse_token_list
_parse_zip_radius_miles = _pricing_parsing.parse_zip_radius_miles
_procedure_match_ratio = _pricing_quality_profiles.procedure_match_ratio
_provider_type_autocomplete_items = _pricing_autocomplete.provider_type_autocomplete_items
_query_catalog_neighbors = _reference_query_catalog_neighbors
_query_crosswalk_edges = _pricing_taxonomy.query_crosswalk_edges
_reported_procedure_code_system = reported_procedure_code_system
_resolved_rx_crosswalk_matches = _pricing_taxonomy.resolved_rx_crosswalk_matches
_select_peer_target_candidate = _pricing_quality_profiles.select_peer_target_candidate
_select_preferred_external_rx_code = _pricing_taxonomy.select_preferred_external_rx_code
_taxonomy_evidence_item = _pricing_taxonomy.taxonomy_evidence_item
_tier_from_quality_summary = _pricing_quality_profiles.tier_from_quality_summary
_validated_plan_release_id = _pricing_parsing.validated_plan_release_id


async def _expand_code_crosswalk(
    session,
    initial_code_pair: tuple[str, str],
    hops: int,
) -> tuple[set[tuple[str, str]], list[dict[str, Any]]]:
    return await _pricing_taxonomy.expand_code_crosswalk(
        session,
        initial_code_pair,
        hops,
        query_edges_fn=_query_crosswalk_edges,
    )


async def _resolve_code_context(
    session,
    code_system_raw: Any,
    code_raw: Any,
    expand_codes: bool = False,
) -> dict[str, Any]:
    return await _pricing_taxonomy.resolve_code_context(
        session,
        code_system_raw,
        code_raw,
        expand_codes=expand_codes,
        expand_crosswalk_fn=_expand_code_crosswalk,
        query_neighbors_fn=_query_catalog_neighbors,
    )


async def _current_source_snapshot_pairs_for_plan(
    session,
    plan_fields: dict[str, object],
) -> list[tuple[str, str]]:
    return await _pricing_allowed_sql.current_source_snapshot_pairs_for_plan(
        session,
        plan_fields,
        network_snapshots_fn=current_network_snapshots_for_plan,
        snapshot_id_fn=current_source_snapshot_id_for_plan,
    )


_apply_ordering = _pricing_parsing.apply_ordering
_cost_level_from_thresholds = _pricing_parsing.cost_level_from_thresholds
_dynamic_zip_peer_statistics = _pricing_parsing.dynamic_zip_peer_statistics
_json_response = _pricing_responses.json_response
_normalize_order = _pricing_parsing.normalize_order
_normalize_provider_payload = _pricing_parsing.normalize_provider_payload
_normalize_zip5 = _pricing_parsing.normalize_zip5
_parse_benchmark_mode = _pricing_parsing.parse_benchmark_mode
_parse_float = _pricing_parsing.parse_float
_parse_int = _pricing_parsing.parse_int
_raise_unresolved_specialty = _pricing_parsing.raise_unresolved_specialty
_trim_charge_rows_log_iqr = _pricing_parsing.trim_charge_rows_log_iqr
_parse_code_list_query_param = _pricing_parsing.parse_code_list_query_param
_parse_probability_clamped = _pricing_parsing.parse_probability_clamped
_percentile_cont = _pricing_parsing.percentile_cont
_reject_broad_group_plan_provider_expansion = _pricing_parsing.reject_broad_group_plan_expansion
_zip_ring_candidates = _pricing_parsing.zip_ring_candidates
_ptg_json_response = _pricing_responses.ptg_json_response
_projection_unavailable_response = _pricing_responses.projection_unavailable_response
_state_scan_generation_expired_response = _pricing_responses.state_scan_generation_expired_response
_suspend_gc_for_ptg2_response = _pricing_responses.suspend_gc_for_ptg2_response
_is_live_mode_payload_available = _live_mode_available_helper
_provider_quality_unavailable_reasons = _quality_unavailable_reasons_helper


provider_table = PricingProvider.__table__
procedure_table = PricingProcedure.__table__
procedure_geo_benchmark_table = PricingProcedureGeoBenchmark.__table__
provider_procedure_table = PricingProviderProcedure.__table__
location_table = PricingProviderProcedureLocation.__table__
provider_procedure_cost_profile_table = PricingProviderProcedureCostProfile.__table__
procedure_peer_stats_table = PricingProcedurePeerStats.__table__
prescription_table = PricingPrescription.__table__
provider_prescription_table = PricingProviderPrescription.__table__
provider_prescription_autocomplete_table = PricingProviderPrescriptionAutocomplete.__table__
terminology_synonym_table = TerminologySynonym.__table__
geo_zip_table = GeoZipLookup.__table__
provider_enrichment_summary_table = ProviderEnrichmentSummary.__table__
npi_data_table = NPIData.__table__
PTG2_SCHEMA = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")

QUALITY_SCORE_TABLE_NAME = _pricing_quality_profiles.QUALITY_SCORE_TABLE_NAME
QUALITY_DOMAIN_TABLE_NAME = _pricing_quality_profiles.QUALITY_DOMAIN_TABLE_NAME
QUALITY_FEATURE_TABLE_NAME = _pricing_quality_profiles.QUALITY_FEATURE_TABLE_NAME
PROCEDURE_TAXONOMY_SIGNAL_TABLE_NAME = _pricing_taxonomy.PROCEDURE_TAXONOMY_SIGNAL_TABLE_NAME
QUALITY_PEER_TARGET_TABLE_NAME = _pricing_quality_profiles.QUALITY_PEER_TARGET_TABLE_NAME
QUALITY_QPP_TABLE_NAME = _pricing_quality_profiles.QUALITY_QPP_TABLE_NAME
QUALITY_SVI_TABLE_NAME = _pricing_quality_profiles.QUALITY_SVI_TABLE_NAME


_PROCEDURE_AUTOCOMPLETE_STOPWORDS = frozenset({"a", "an", "the", "of", "for", "to"})
RX_EXTERNAL_CODE_PRIORITY = _pricing_taxonomy.RX_EXTERNAL_CODE_PRIORITY
MAX_CODE_EXPANSION_HOPS = _pricing_taxonomy.MAX_CODE_EXPANSION_HOPS
PROVIDER_QUALITY_MODEL_VERSION = resolve_configured_model_version()
PROVIDER_QUALITY_MIN_ZIP_PEER_N = max(int(os.getenv("HLTHPRT_PROVIDER_QUALITY_ZIP_MIN_PEER_N", "30")), 1)
PROVIDER_QUALITY_MIN_STATE_PEER_N = 30
PROVIDER_QUALITY_MIN_NATIONAL_PEER_N = 100
PROVIDER_QUALITY_SHRINKAGE_ALPHA = _pricing_quality_profiles.PROVIDER_QUALITY_SHRINKAGE_ALPHA
PROVIDER_QUALITY_DEFAULT_SVI = _pricing_quality_profiles.PROVIDER_QUALITY_DEFAULT_SVI
PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS = _pricing_taxonomy.PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS
PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES = (
    _pricing_taxonomy.PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES
)
PROCEDURE_TAXONOMY_MEDIUM_NPI_SHARE = _pricing_taxonomy.PROCEDURE_TAXONOMY_MEDIUM_NPI_SHARE
PROCEDURE_TAXONOMY_HIGH_NPI_SHARE = _pricing_taxonomy.PROCEDURE_TAXONOMY_HIGH_NPI_SHARE
PROCEDURE_TAXONOMY_HARD_FILTER_REQUIRES_ALLOW = _pricing_taxonomy.PROCEDURE_TAXONOMY_HARD_FILTER_REQUIRES_ALLOW
PROCEDURE_TAXONOMY_OFFICE_EM_CODES = _pricing_taxonomy.PROCEDURE_TAXONOMY_OFFICE_EM_CODES
PROCEDURE_TAXONOMY_KNOWN_YOUNG_SKEW_CODES = _pricing_taxonomy.PROCEDURE_TAXONOMY_KNOWN_YOUNG_SKEW_CODES
PROCEDURE_TAXONOMY_PRIMARY_CARE_INTENT_TERMS = _pricing_taxonomy.PROCEDURE_TAXONOMY_PRIMARY_CARE_INTENT_TERMS
PROCEDURE_TAXONOMY_ORTHOPAEDIC_INTENT_TERMS = _pricing_taxonomy.PROCEDURE_TAXONOMY_ORTHOPAEDIC_INTENT_TERMS


def _is_env_flag_enabled(*names: str, default: bool = False) -> bool:
    for name in names:
        raw = os.getenv(name)
        if raw is None:
            continue
        text_value = str(raw).strip()
        if not text_value:
            continue
        return text_value.lower() in {"1", "true", "yes", "on"}
    return default


_US_STATE_NAME_TO_CODE = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "CONNECTICUT": "CT",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "HAWAII": "HI",
    "IDAHO": "ID",
    "ILLINOIS": "IL",
    "INDIANA": "IN",
    "IOWA": "IA",
    "KANSAS": "KS",
    "KENTUCKY": "KY",
    "LOUISIANA": "LA",
    "MAINE": "ME",
    "MARYLAND": "MD",
    "MASSACHUSETTS": "MA",
    "MICHIGAN": "MI",
    "MINNESOTA": "MN",
    "MISSISSIPPI": "MS",
    "MISSOURI": "MO",
    "MONTANA": "MT",
    "NEBRASKA": "NE",
    "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ",
    "NEW MEXICO": "NM",
    "NEW YORK": "NY",
    "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "RHODE ISLAND": "RI",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
    "PUERTO RICO": "PR",
    "GUAM": "GU",
    "AMERICAN SAMOA": "AS",
    "NORTHERN MARIANA ISLANDS": "MP",
    "COMMONWEALTH OF THE NORTHERN MARIANA ISLANDS": "MP",
    "US VIRGIN ISLANDS": "VI",
    "U.S. VIRGIN ISLANDS": "VI",
    "VIRGIN ISLANDS": "VI",
}


def _state_code_sql(expr: str) -> str:
    normalized = f"UPPER(NULLIF(BTRIM(COALESCE({expr}, '')), ''))"
    mapping_cases = "\n".join(
        f"            WHEN {normalized} = '{name}' THEN '{code}'" for name, code in _US_STATE_NAME_TO_CODE.items()
    )
    return f"""
        CASE
            WHEN {normalized} IS NULL THEN NULL
            WHEN LENGTH({normalized}) = 2 THEN {normalized}
{mapping_cases}
            ELSE NULL
        END
    """


ENABLE_PRICING_SCHEMA_CACHE = False
_PRICING_SCHEMA_CACHE_TTL_SECONDS = 300.0
_PRICING_TABLE_EXISTS_CACHE: dict[str, tuple[float, bool]] = {}
_PRICING_TABLE_COLUMNS_CACHE: dict[str, tuple[float, tuple[str, ...]]] = {}


def clear_pricing_catalog_cache() -> None:
    """Clear pricing table/column and precomputed-estimate availability caches."""
    _PRICING_TABLE_EXISTS_CACHE.clear()
    _PRICING_TABLE_COLUMNS_CACHE.clear()
    _ZIP_CONTEXT_CACHE.clear()
    clear_reader_metadata_cache()


_ZIP_RADIUS_ROWS_CACHE_TTL_SECONDS = 86400.0
_ZIP_RADIUS_ROWS_CACHE_MAX_KEYS = 2048
_ZIP_RADIUS_ROWS_CACHE: OrderedDict[
    tuple[str, float, str, int],
    tuple[float, tuple[dict[str, Any], ...]],
] = OrderedDict()
_ZIP_CONTEXT_CACHE: OrderedDict[
    tuple[str, str],
    tuple[float, dict[str, Any]],
] = OrderedDict()
_PROCEDURE_TAXONOMY_EVIDENCE_CACHE_TTL_SECONDS = 300.0
_PROCEDURE_TAXONOMY_EVIDENCE_CACHE_MAX_KEYS = 512
_PROCEDURE_TAXONOMY_EVIDENCE_CACHE: OrderedDict[
    tuple[int, tuple[int, ...], int],
    tuple[float, list[dict[str, Any]]],
] = OrderedDict()


def _parse_pricing_default_year() -> int | None:
    raw = str(os.getenv("HLTHPRT_PRICING_DEFAULT_YEAR", "")).strip()
    if raw == "":
        return None
    try:
        year = int(raw)
    except ValueError as exc:
        raise RuntimeError("Invalid HLTHPRT_PRICING_DEFAULT_YEAR value") from exc
    if year < 2013:
        raise RuntimeError("HLTHPRT_PRICING_DEFAULT_YEAR must be >= 2013")
    return year


PRICING_DEFAULT_YEAR = _parse_pricing_default_year()
PRICING_SCHEMA = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
_PRESCRIPTION_AUTOCOMPLETE_FINGERPRINT_SQL = prescription_autocomplete_source_fingerprint_sql(
    schema=PRICING_SCHEMA,
    provider_table=PricingProviderPrescription.__tablename__,
)
ADDRESS_SERVING_SOURCE_ENV = "HLTHPRT_ADDRESS_SERVING_SOURCE"
ADDRESS_SERVING_SOURCE_UNIFIED = "entity_address_unified"
GROUP_PLAN_UNIFIED_BASE_ADDRESS_COLUMNS = {
    "npi",
    "type",
    "city_name",
    "state_name",
    "postal_code",
    "first_line",
    "second_line",
    "phone_number",
}
quality_score_table = Table(
    QUALITY_SCORE_TABLE_NAME,
    MetaData(),
    Column("npi", Integer),
    Column("year", Integer),
    Column("benchmark_mode", String),
    Column("tier", String),
    Column("score_0_100", Float),
    Column("confidence_0_100", Float),
    schema=PRICING_SCHEMA,
)
PROCEDURE_COST_DYNAMIC_MIN_PEER_CLAIMS = PROCEDURE_COST_PROFILE_MIN_CLAIMS
PROCEDURE_COST_DYNAMIC_MIN_PEER_PROVIDERS = 10
PROCEDURE_COST_DYNAMIC_IQR_FACTOR = 1.5


def _zip_radius_deps() -> ZipRadiusDeps:
    return ZipRadiusDeps(
        geo_zip_table=geo_zip_table,
        provider_procedure_cost_profile_table=provider_procedure_cost_profile_table,
        radius_cache=_ZIP_RADIUS_ROWS_CACHE,
        context_cache=_ZIP_CONTEXT_CACHE,
        cache_ttl_seconds=_ZIP_RADIUS_ROWS_CACHE_TTL_SECONDS,
        cache_max_keys=_ZIP_RADIUS_ROWS_CACHE_MAX_KEYS,
        min_peer_claims=PROCEDURE_COST_DYNAMIC_MIN_PEER_CLAIMS,
        min_peer_providers=PROCEDURE_COST_DYNAMIC_MIN_PEER_PROVIDERS,
        iqr_factor=PROCEDURE_COST_DYNAMIC_IQR_FACTOR,
        distance_miles_expression=_distance_miles_expression,
        zip_radius_cache_key=_zip_radius_cache_key,
        zip_radius_rows_cache_get=_zip_radius_rows_cache_get,
        zip_radius_rows_cache_put=_zip_radius_rows_cache_put,
        zip_context_cache_key=_zip_context_cache_key,
        zip_context_cache_get=_zip_context_cache_get,
        zip_context_cache_put=_zip_context_cache_put,
        lookup_zip_context=_lookup_zip_context,
        zip_radius_entries=_zip_radius_entries,
        query_zip_radius_rows=_query_zip_radius_rows,
        uncached_zip_radius_rows=_uncached_zip_radius_rows,
        normalize_zip5=_normalize_zip5,
        trim_charge_rows_log_iqr=_trim_charge_rows_log_iqr,
        dynamic_zip_peer_statistics=_dynamic_zip_peer_statistics,
    )


def _distance_miles_expression(anchor_lat: float, anchor_long: float):
    return _pricing_zip_radius.distance_miles_expression(anchor_lat, anchor_long, geo_zip_table=geo_zip_table)


_zip_radius_cache_key = _pricing_zip_radius.zip_radius_cache_key


def _zip_radius_rows_cache_get(key: tuple[str, float, str, int]) -> list[dict[str, Any]] | None:
    return _pricing_zip_radius.zip_radius_rows_cache_get(key, deps=_zip_radius_deps())


def _zip_radius_rows_cache_put(key: tuple[str, float, str, int], rows: list[dict[str, Any]]) -> None:
    _pricing_zip_radius.zip_radius_rows_cache_put(key, rows, deps=_zip_radius_deps())


_zip_context_cache_key = _pricing_zip_radius.zip_context_cache_key


def _zip_context_cache_get(key: tuple[str, str]) -> dict[str, Any] | None:
    return _pricing_zip_radius.zip_context_cache_get(key, deps=_zip_radius_deps())


def _zip_context_cache_put(key: tuple[str, str], payload: dict[str, Any]) -> None:
    _pricing_zip_radius.zip_context_cache_put(key, payload, deps=_zip_radius_deps())


async def _lookup_zip_context(session, zip5: str | None) -> dict[str, Any] | None:
    return await _pricing_zip_radius.lookup_zip_context(session, zip5, deps=_zip_radius_deps())


_zip_radius_entries = _pricing_zip_radius.zip_radius_entries


async def _query_zip_radius_rows(
    session,
    *,
    normalized_zip: str,
    radius_miles: float,
    state_filter: str | None,
    anchor: dict[str, Any],
    limit: int,
) -> list[dict[str, Any]]:
    return await _pricing_zip_radius.query_zip_radius_rows(
        session,
        normalized_zip=normalized_zip,
        radius_miles=radius_miles,
        state_filter=state_filter,
        anchor=anchor,
        limit=limit,
        deps=_zip_radius_deps(),
    )


async def _uncached_zip_radius_rows(
    session,
    *,
    normalized_zip: str,
    radius_miles: float,
    state_hint_normalized: str | None,
    anchor_context: dict[str, Any] | None,
    limit: int,
) -> list[dict[str, Any]]:
    return await _pricing_zip_radius.uncached_zip_radius_rows(
        session,
        normalized_zip=normalized_zip,
        radius_miles=radius_miles,
        state_hint_normalized=state_hint_normalized,
        anchor_context=anchor_context,
        limit=limit,
        deps=_zip_radius_deps(),
    )


async def _zip_radius_rows(
    session,
    *,
    zip5: str | None,
    radius_miles: float,
    state_hint: str | None = None,
    anchor_context: dict[str, Any] | None = None,
    limit: int = 512,
) -> list[dict[str, Any]]:
    return await _pricing_zip_radius.zip_radius_rows(
        session,
        zip5=zip5,
        radius_miles=radius_miles,
        state_hint=state_hint,
        anchor_context=anchor_context,
        limit=limit,
        deps=_zip_radius_deps(),
    )


async def _resolve_ptg_specialty_or_raise(session, args: Mapping[str, Any]):
    return await _pricing_zip_radius.resolve_ptg_specialty_or_raise(
        session,
        args,
        resolve_specialty_filter=resolve_ptg_provider_specialty_filter,
        raise_unresolved=_raise_unresolved_specialty,
    )


async def _build_dynamic_zip_peer_stats(
    session,
    *,
    year: int,
    procedure_code: int,
    setting_key: str,
    specialty_candidates: list[str],
    zip_candidates: list[str],
) -> tuple[dict[str, Any], str] | None:
    return await _pricing_zip_radius.build_dynamic_zip_peer_stats(
        session,
        year=year,
        procedure_code=procedure_code,
        setting_key=setting_key,
        specialty_candidates=specialty_candidates,
        zip_candidates=zip_candidates,
        deps=_zip_radius_deps(),
    )


def _cost_peers_deps() -> CostPeersDeps:
    return CostPeersDeps(
        provider_procedure_cost_profile_table=provider_procedure_cost_profile_table,
        procedure_peer_stats_table=procedure_peer_stats_table,
        is_table_available=_is_table_available,
        geography_scope=_provider_cost_geography_scope,
        geography_clauses=_provider_cost_geography_clauses,
        load_cost_profiles=_load_provider_cost_profiles,
        select_cost_profiles=_select_provider_cost_profiles,
        collect_peer_keys=_collect_provider_cost_peer_keys,
        load_cost_peers=_load_provider_cost_peers,
        peers_by_key=_provider_cost_peers_by_key,
        apply_cost_indices=_apply_provider_service_cost_indices,
    )


_ProviderCostPeerKey = _pricing_cost_peers.ProviderCostPeerKey


def _provider_cost_geography_scope(
    provider_service_rows: list[dict[str, Any]],
    fallback_state: str | None,
    fallback_city: str | None,
    fallback_zip5: str | None,
) -> tuple[dict[int, list[tuple[str, str]]], dict[str, set[str]]]:
    return _pricing_cost_peers.provider_cost_geography_scope(
        provider_service_rows,
        fallback_state,
        fallback_city,
        fallback_zip5,
        geography_candidates_fn=_geography_candidates,
    )


def _provider_cost_geography_clauses(geography_values_by_scope: Mapping[str, set[str]]) -> list[Any]:
    return _pricing_cost_peers.provider_cost_geography_clauses(
        geography_values_by_scope,
        profile_table=provider_procedure_cost_profile_table,
    )


async def _load_provider_cost_profiles(
    session,
    *,
    year: int,
    internal_codes: list[int],
    geography_candidates_by_npi: Mapping[int, list[tuple[str, str]]],
    geography_clauses: list[Any],
) -> list[dict[str, Any]]:
    return await _pricing_cost_peers.load_provider_cost_profiles(
        session,
        year=year,
        internal_codes=internal_codes,
        geography_candidates_by_npi=geography_candidates_by_npi,
        geography_clauses=geography_clauses,
        profile_table=provider_procedure_cost_profile_table,
    )


_select_provider_cost_profiles = _pricing_cost_peers.select_provider_cost_profiles
_provider_cost_peer_key = _pricing_cost_peers.provider_cost_peer_key


def _collect_provider_cost_peer_keys(
    selected_profile_by_npi: Mapping[int, dict[str, Any]],
) -> set[_ProviderCostPeerKey]:
    return _pricing_cost_peers.collect_provider_cost_peer_keys(
        selected_profile_by_npi,
        peer_key_fn=_provider_cost_peer_key,
    )


async def _load_provider_cost_peers(session, peer_key_candidates: set[_ProviderCostPeerKey]) -> list[dict[str, Any]]:
    return await _pricing_cost_peers.load_provider_cost_peers(
        session,
        peer_key_candidates,
        peer_stats_table=procedure_peer_stats_table,
    )


def _provider_cost_peers_by_key(
    peer_rows: list[dict[str, Any]],
) -> dict[_ProviderCostPeerKey, dict[str, Any]]:
    return _pricing_cost_peers.provider_cost_peers_by_key(
        peer_rows,
        peer_key_fn=_provider_cost_peer_key,
    )


def _apply_provider_service_cost_indices(
    provider_service_rows: list[dict[str, Any]],
    selected_profile_by_npi: Mapping[int, dict[str, Any]],
    peers_by_key: Mapping[_ProviderCostPeerKey, dict[str, Any]],
) -> None:
    _pricing_cost_peers.apply_provider_service_cost_indices(
        provider_service_rows,
        selected_profile_by_npi,
        peers_by_key,
        peer_key_fn=_provider_cost_peer_key,
        cost_level_fn=_cost_level_from_thresholds,
    )


async def _enrich_provider_service_cost_indices(
    session,
    provider_service_rows: list[dict[str, Any]],
    *,
    year: int,
    internal_codes: list[int],
    fallback_state: str | None = None,
    fallback_city: str | None = None,
    fallback_zip5: str | None = None,
) -> None:
    await _pricing_cost_peers.enrich_provider_service_cost_indices(
        session,
        provider_service_rows,
        year=year,
        internal_codes=internal_codes,
        fallback_state=fallback_state,
        fallback_city=fallback_city,
        fallback_zip5=fallback_zip5,
        deps=_cost_peers_deps(),
    )


async def _default_year(session, table) -> int:
    result = await session.execute(select(func.max(table.c.year)))
    year = result.scalar()
    if year is None:
        raise sanic.exceptions.NotFound("No pricing data available")
    return int(year)


async def _resolve_year(session, table, requested_year: int | None) -> tuple[int, str]:
    if requested_year is not None:
        return requested_year, "request"
    if PRICING_DEFAULT_YEAR is not None:
        return PRICING_DEFAULT_YEAR, "env"
    return await _default_year(session, table), "data_max"


async def _is_table_available(session, table_name: str) -> bool:
    qualified_name = table_name if "." in table_name else f"{PRICING_SCHEMA}.{table_name}"
    return await is_table_available_cached(
        session,
        qualified_name,
        enable_global_cache=ENABLE_PRICING_SCHEMA_CACHE,
        global_cache=_PRICING_TABLE_EXISTS_CACHE,
        global_ttl_seconds=_PRICING_SCHEMA_CACHE_TTL_SECONDS,
    )


async def _table_columns(session, table_name: str) -> set[str]:
    qualified_name = table_name if "." in table_name else f"{PRICING_SCHEMA}.{table_name}"
    return await load_table_columns_cached(
        session,
        qualified_name,
        enable_global_cache=ENABLE_PRICING_SCHEMA_CACHE,
        global_cache=_PRICING_TABLE_COLUMNS_CACHE,
        global_ttl_seconds=_PRICING_SCHEMA_CACHE_TTL_SECONDS,
    )


def _is_unified_address_serving_requested() -> bool:
    raw = str(os.getenv(ADDRESS_SERVING_SOURCE_ENV, "")).strip().lower()
    if not raw:
        return False
    return raw == ADDRESS_SERVING_SOURCE_UNIFIED or raw.endswith(f".{ADDRESS_SERVING_SOURCE_UNIFIED}")


async def _group_plan_provider_address_source(session) -> tuple[str, bool, bool, bool]:
    legacy_table = f"{PRICING_SCHEMA}.npi_address"
    if not _is_unified_address_serving_requested():
        return legacy_table, False, False, False

    unified_table = f"{PRICING_SCHEMA}.entity_address_unified"
    columns = await _table_columns(session, EntityAddressUnified.__tablename__)
    if not GROUP_PLAN_UNIFIED_BASE_ADDRESS_COLUMNS.issubset(columns):
        return legacy_table, False, False, False

    coverage_supported = {"group_plan_array", "ptg_plan_array"}.issubset(columns)
    plan_bridge_supported = "location_key" in columns and await _is_table_available(
        session, "entity_address_plan_bridge"
    )
    return unified_table, True, coverage_supported, plan_bridge_supported


def _group_plan_provider_coverage_match_sql(
    address_alias: str,
    *,
    array_coverage_supported: bool,
    plan_bridge_supported: bool,
) -> str:
    clauses: list[str] = []
    if array_coverage_supported:
        clauses.extend(
            (
                f"{address_alias}.group_plan_array && CAST(:plan_ids AS varchar[])",
                f"{address_alias}.ptg_plan_array && CAST(:plan_ids AS varchar[])",
            )
        )
    if plan_bridge_supported:
        clauses.append(
            f"""EXISTS (
                SELECT 1
                  FROM {PRICING_SCHEMA}.entity_address_plan_bridge eapb
                 WHERE eapb.location_key = {address_alias}.location_key
                   AND eapb.plan_id = ANY(CAST(:plan_ids AS text[]))
            )"""
        )
    return "(" + " OR ".join(clauses) + ")" if clauses else "FALSE"


def _group_plan_provider_address_type_sql(address_types: tuple[str, ...]) -> str:
    return ", ".join(f"'{value}'" for value in address_types)


def _terminology_deps() -> TerminologyDeps:
    return TerminologyDeps(
        schema=PRICING_SCHEMA,
        terminology_synonym_table=terminology_synonym_table,
        procedure_autocomplete_stopwords=_PROCEDURE_AUTOCOMPLETE_STOPWORDS,
        procedure_autocomplete_terminology_sql=_PROCEDURE_AUTOCOMPLETE_TERMINOLOGY_SQL,
        procedure_autocomplete_catalog_template=_PROCEDURE_AUTOCOMPLETE_CATALOG_TEMPLATE,
        procedure_autocomplete_catalog_sql=_PROCEDURE_AUTOCOMPLETE_CATALOG_SQL,
        is_table_available=_is_table_available,
        is_terminology_available=_is_terminology_available,
        query_terminology=_query_terminology,
        terminology_item=_terminology_item,
        resolve_provider_type_terms=_resolve_provider_type_terms,
        provider_type_search_terms=_provider_type_search_terms,
        resolve_code_context=_resolve_code_context,
        rx_terminology_candidates=_rx_terminology_candidates,
        claims_dictionary_tables=claims_dictionary_tables,
        logger=logger,
        normalize_term_key=_normalize_term_key,
    )


_normalize_term_key = _pricing_terminology.normalize_term_key
_parse_csv_terms = _pricing_terminology.parse_csv_terms
_terminology_item = _pricing_terminology.terminology_item
_PROCEDURE_AUTOCOMPLETE_TERMINOLOGY_SQL = _pricing_terminology.PROCEDURE_AUTOCOMPLETE_TERMINOLOGY_SQL
_PROCEDURE_AUTOCOMPLETE_CATALOG_TEMPLATE = _pricing_terminology.PROCEDURE_AUTOCOMPLETE_CATALOG_TEMPLATE
_PROCEDURE_AUTOCOMPLETE_CATALOG_SQL = _pricing_terminology.PROCEDURE_AUTOCOMPLETE_CATALOG_SQL


def _provider_type_search_terms(args, specialty: str | None) -> list[str]:
    return _pricing_terminology.provider_type_search_terms(
        args,
        specialty,
        parse_csv_terms_fn=_parse_csv_terms,
        normalize_term_key_fn=_normalize_term_key,
    )


_rx_terminology_candidates = _pricing_terminology.rx_terminology_candidates


async def _is_terminology_available(session) -> bool:
    return await _pricing_terminology.is_terminology_available(session, deps=_terminology_deps())


async def _query_terminology(
    session,
    *,
    domain: str,
    term: Any,
    exact: bool = False,
    target_systems: tuple[str, ...] | None = None,
    include_broad: bool = True,
    limit: int = 50,
) -> list[dict[str, Any]]:
    return await _pricing_terminology.query_terminology(
        session,
        domain=domain,
        term=term,
        exact=exact,
        target_systems=target_systems,
        include_broad=include_broad,
        limit=limit,
        deps=_terminology_deps(),
    )


async def _query_procedure_autocomplete_terminology(
    session,
    *,
    search_query: str,
    target_systems: tuple[str, ...] | None,
    full_phrase_only: bool = False,
    limit: int,
) -> list[dict[str, Any]] | None:
    return await _pricing_terminology.query_procedure_autocomplete_terminology(
        session,
        search_query=search_query,
        target_systems=target_systems,
        full_phrase_only=full_phrase_only,
        limit=limit,
        deps=_terminology_deps(),
    )


async def _query_procedure_autocomplete_catalog(
    session,
    *,
    search_query: str,
    target_systems: tuple[str, ...] | None,
    year: int | None,
    limit: int,
) -> list[dict[str, Any]]:
    return await _pricing_terminology.query_procedure_autocomplete_catalog(
        session,
        search_query=search_query,
        target_systems=target_systems,
        year=year,
        limit=limit,
        deps=_terminology_deps(),
    )


async def _resolve_provider_type_terms(session, terms: list[str]) -> dict[str, Any]:
    return await _pricing_terminology.resolve_provider_type_terms(session, terms, deps=_terminology_deps())


async def _provider_type_filter_clause(
    session, args, provider_type_column, specialty: str | None
) -> tuple[Any | None, dict[str, Any] | None]:
    return await _pricing_terminology.provider_type_filter_clause(
        session,
        args,
        provider_type_column,
        specialty,
        deps=_terminology_deps(),
    )


async def _internal_procedure_codes_from_terminology(session, rows: list[dict[str, Any]]) -> list[int]:
    return await _pricing_terminology.internal_procedure_codes_from_terminology(session, rows, deps=_terminology_deps())


async def _internal_rx_codes_from_terminology(session, rows: list[dict[str, Any]]) -> list[str]:
    return await _pricing_terminology.internal_rx_codes_from_terminology(session, rows, deps=_terminology_deps())


def _quality_scoring_deps() -> QualityScoringDeps:
    return QualityScoringDeps(
        schema=PRICING_SCHEMA,
        table_columns_cache=_PRICING_TABLE_COLUMNS_CACHE,
        is_table_available=_is_table_available,
        table_columns=_table_columns,
        state_code_sql=_state_code_sql,
        resolve_code_context=_resolve_code_context,
        provider_table=provider_table,
        provider_prescription_table=provider_prescription_table,
        score_table_name=QUALITY_SCORE_TABLE_NAME,
        domain_table_name=QUALITY_DOMAIN_TABLE_NAME,
        feature_table_name=QUALITY_FEATURE_TABLE_NAME,
        peer_target_table_name=QUALITY_PEER_TARGET_TABLE_NAME,
        qpp_table_name=QUALITY_QPP_TABLE_NAME,
        svi_table_name=QUALITY_SVI_TABLE_NAME,
        load_precomputed_estimated_mode=_load_precomputed_estimated_mode,
        has_populated_v3_precomputed_estimates=_has_populated_v3_precomputed_estimates,
        load_estimated_mode_with_fallback=_load_estimated_mode_with_fallback,
        load_provider_qpp_scores=_load_provider_qpp_scores,
        load_provider_rx_totals=_load_provider_rx_totals,
    )


async def _resolve_quality_year(session, requested_year: int | None) -> tuple[int, str]:
    return await _pricing_quality_profiles.resolve_quality_year(
        session,
        requested_year,
        schema=PRICING_SCHEMA,
        default_year=PRICING_DEFAULT_YEAR,
        score_table_name=QUALITY_SCORE_TABLE_NAME,
    )


async def _resolve_quality_benchmark_mode(
    session,
    year: int,
    requested_mode: str | None,
) -> tuple[str, str]:
    return await _pricing_quality_profiles.resolve_quality_benchmark_mode(
        session,
        year,
        requested_mode,
        schema=PRICING_SCHEMA,
        score_table_name=QUALITY_SCORE_TABLE_NAME,
    )


async def _load_provider_quality_profile(
    session,
    *,
    npi: int,
    year: int | None,
) -> dict[str, Any] | None:
    return await _pricing_quality_scoring.load_provider_quality_profile(
        session,
        npi=npi,
        year=year,
        deps=_quality_scoring_deps(),
    )


async def _has_populated_v3_precomputed_estimates(session, year: int) -> bool:
    return await _pricing_quality_scoring.has_populated_v3_precomputed_estimates(
        session,
        year,
        deps=_quality_scoring_deps(),
    )


async def _load_precomputed_estimated_mode(
    session,
    *,
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: Any,
    model_version: str | None = None,
) -> dict[str, Any] | None:
    return await _pricing_quality_scoring.load_precomputed_estimated_mode(
        session,
        profile=profile,
        year=year,
        mode=mode,
        identity=identity,
        model_version=model_version,
        schema=PRICING_SCHEMA,
        peer_target_table_name=QUALITY_PEER_TARGET_TABLE_NAME,
    )


async def _load_estimated_mode_with_fallback(
    session,
    *,
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: Any,
    has_v3_precomputed_estimates: bool = False,
) -> dict[str, Any] | None:
    return await _pricing_quality_scoring.load_estimated_mode_with_fallback(
        session,
        profile=profile,
        year=year,
        mode=mode,
        identity=identity,
        has_v3_precomputed_estimates=has_v3_precomputed_estimates,
        schema=PRICING_SCHEMA,
        deps=_quality_scoring_deps(),
    )


async def _load_estimated_quality_modes(
    session,
    *,
    profile: dict[str, Any],
    year: int,
    benchmark_mode: str | None = None,
    taxonomy_code_override: str | None = None,
    specialty_key_override: str | None = None,
    model_version: str | None = None,
) -> dict[str, dict[str, Any] | None]:
    return await _pricing_quality_scoring.load_estimated_quality_modes(
        session,
        profile=profile,
        year=year,
        benchmark_mode=benchmark_mode,
        taxonomy_code_override=taxonomy_code_override,
        specialty_key_override=specialty_key_override,
        model_version=model_version,
        deps=_quality_scoring_deps(),
    )


async def _resolve_procedure_override_codes(
    session,
    procedure_codes: list[str],
    procedure_code_system: str,
) -> set[str]:
    return await _pricing_quality_scoring.resolve_procedure_override_codes(
        session,
        procedure_codes,
        procedure_code_system,
        resolve_code_context=_resolve_code_context,
    )


async def _load_provider_qpp_scores(session, *, npi: int, year: int) -> dict[str, Any]:
    return await _pricing_quality_scoring.load_provider_qpp_scores(
        session,
        npi=npi,
        year=year,
        deps=_quality_scoring_deps(),
    )


async def _load_provider_rx_totals(session, *, npi: int, year: int) -> tuple[float, float]:
    return await _pricing_quality_scoring.load_provider_rx_totals(
        session,
        npi=npi,
        year=year,
        deps=_quality_scoring_deps(),
    )


async def _load_provider_svi(session, *, zip5: str | None, year: int) -> float:
    return await _pricing_quality_scoring.load_provider_svi(
        session,
        zip5=zip5,
        year=year,
        deps=_quality_scoring_deps(),
    )


async def _load_provider_quality_observed(session, *, npi: int, year: int) -> dict[str, Any] | None:
    return await _pricing_quality_scoring.load_provider_quality_observed(
        session,
        npi=npi,
        year=year,
        deps=_quality_scoring_deps(),
    )


async def _load_quality_peer_targets(
    session,
    *,
    year: int,
    benchmark_modes: list[str] | tuple[str, ...] | None = None,
    state_key: str | None = None,
    zip5: str | None = None,
) -> list[dict[str, Any]]:
    return await _pricing_quality_scoring.load_quality_peer_targets(
        session,
        year=year,
        benchmark_modes=benchmark_modes,
        state_key=state_key,
        zip5=zip5,
        deps=_quality_scoring_deps(),
    )


async def _precomputed_procedure_provider_count(
    session,
    *,
    year: int,
    procedure_code: int,
) -> int | None:
    result = await session.execute(
        select(procedure_table.c.provider_count)
        .where(
            and_(
                procedure_table.c.procedure_code == procedure_code,
                procedure_table.c.source_year == year,
            )
        )
        .limit(1),
    )
    value = result.scalar()
    return _as_int(value) if value is not None else None


def _taxonomy_evidence_deps() -> TaxonomyEvidenceDeps:
    return TaxonomyEvidenceDeps(
        schema=PRICING_SCHEMA,
        db=db,
        is_table_available=_is_table_available,
        cache_get=_procedure_taxonomy_evidence_cache_get,
        cache_set=_procedure_taxonomy_evidence_cache_set,
        load_quality_taxonomy_evidence=_load_quality_procedure_taxonomy_evidence,
        signal_table_name=PROCEDURE_TAXONOMY_SIGNAL_TABLE_NAME,
        feature_table_name=QUALITY_FEATURE_TABLE_NAME,
    )


async def _resolve_internal_codes_for_request(
    session,
    code_value: Any,
    args,
    default_system: str = INTERNAL_CODE_SYSTEM,
) -> tuple[list[int], dict[str, Any]]:
    return await _pricing_taxonomy.resolve_internal_codes_for_request(
        session,
        code_value,
        args,
        default_system=default_system,
        code_context_resolver=_resolve_code_context,
    )


def _procedure_taxonomy_evidence_cache_get(
    cache_key: tuple[int, tuple[int, ...], int],
) -> list[dict[str, Any]] | None:
    if _PROCEDURE_TAXONOMY_EVIDENCE_CACHE_TTL_SECONDS <= 0 or _PROCEDURE_TAXONOMY_EVIDENCE_CACHE_MAX_KEYS <= 0:
        return None
    cache_entry = _PROCEDURE_TAXONOMY_EVIDENCE_CACHE.get(cache_key)
    if cache_entry is None:
        return None
    cached_at, evidence_items = cache_entry
    if (time.monotonic() - cached_at) > _PROCEDURE_TAXONOMY_EVIDENCE_CACHE_TTL_SECONDS:
        _PROCEDURE_TAXONOMY_EVIDENCE_CACHE.pop(cache_key, None)
        return None
    _PROCEDURE_TAXONOMY_EVIDENCE_CACHE.move_to_end(cache_key)
    return deepcopy(evidence_items)


def _procedure_taxonomy_evidence_cache_set(
    cache_key: tuple[int, tuple[int, ...], int],
    evidence_items: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if _PROCEDURE_TAXONOMY_EVIDENCE_CACHE_TTL_SECONDS <= 0 or _PROCEDURE_TAXONOMY_EVIDENCE_CACHE_MAX_KEYS <= 0:
        return evidence_items
    _PROCEDURE_TAXONOMY_EVIDENCE_CACHE[cache_key] = (time.monotonic(), deepcopy(evidence_items))
    _PROCEDURE_TAXONOMY_EVIDENCE_CACHE.move_to_end(cache_key)
    while len(_PROCEDURE_TAXONOMY_EVIDENCE_CACHE) > _PROCEDURE_TAXONOMY_EVIDENCE_CACHE_MAX_KEYS:
        _PROCEDURE_TAXONOMY_EVIDENCE_CACHE.popitem(last=False)
    return evidence_items


async def _load_procedure_taxonomy_evidence(
    session, *, year: int, internal_codes: list[int], limit: int
) -> list[dict[str, Any]]:
    return await _pricing_taxonomy.load_procedure_taxonomy_evidence(
        session,
        year=year,
        internal_codes=internal_codes,
        limit=limit,
        deps=_taxonomy_evidence_deps(),
    )


async def _load_quality_procedure_taxonomy_evidence(
    session,
    *,
    year: int,
    internal_codes: list[int],
    limit: int,
) -> list[dict[str, Any]]:
    return await _pricing_taxonomy.load_quality_taxonomy_evidence(
        session,
        year=year,
        internal_codes=internal_codes,
        limit=limit,
        schema=PRICING_SCHEMA,
        feature_table_name=QUALITY_FEATURE_TABLE_NAME,
    )


def _allowed_amount_provider_filter_sql(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
    *,
    ptg2_schema: str | None = None,
) -> str:
    return _pricing_allowed_sql.allowed_amount_provider_filter_sql(
        args,
        parameter_map,
        ptg2_schema=PTG2_SCHEMA if ptg2_schema is None else ptg2_schema,
    )


def _allowed_amount_spatial_filter_sql(
    request_arg_map: Mapping[str, Any],
    *,
    uses_unified_addresses: bool,
    parameter_map: dict[str, Any],
    office_inputs=None,
    ptg2_schema: str | None = None,
) -> tuple[str, list[str]]:
    return _pricing_allowed_sql.allowed_amount_spatial_filter_sql(
        request_arg_map,
        uses_unified_addresses=uses_unified_addresses,
        parameter_map=parameter_map,
        office_inputs=office_inputs,
        ptg2_schema=PTG2_SCHEMA if ptg2_schema is None else ptg2_schema,
    )


async def _current_allowed_amount_snapshots_for_plan(
    session,
    args: Mapping[str, Any],
    *,
    plan_id: str,
) -> list[dict[str, Any]]:
    return await _pricing_allowed_sql.current_allowed_amount_snapshots_for_plan(
        session,
        args,
        plan_id=plan_id,
        ptg2_schema=PTG2_SCHEMA,
    )


def _allowed_amount_detail_sql() -> Any:
    return _pricing_allowed_sql.allowed_amount_detail_sql(ptg2_schema=PTG2_SCHEMA)


async def _allowed_amount_address_table(session, args: Mapping[str, Any]) -> str | None:
    return await _pricing_allowed_sql.allowed_amount_address_table(
        session,
        args,
        ptg2_schema=PTG2_SCHEMA,
        address_serving_table_fn=_ptg2_address_serving_table,
        geo_capability_fn=is_provider_address_geo_capability_available,
    )


def _allowed_amount_location_sql(
    args: Mapping[str, Any],
    *,
    address_table: str | None,
    parameter_map: dict[str, Any],
    office_inputs=None,
) -> tuple[str, str, str]:
    return _pricing_allowed_sql.allowed_amount_location_sql(
        args,
        address_table=address_table,
        parameter_map=parameter_map,
        office_inputs=office_inputs,
        ptg2_schema=PTG2_SCHEMA,
    )


def _allowed_amount_page_sql(
    args: Mapping[str, Any],
    *,
    address_table: str | None,
    parameter_map: dict[str, Any],
    office_inputs=None,
) -> Any:
    return _pricing_allowed_sql.allowed_amount_page_sql(
        args,
        address_table=address_table,
        parameter_map=parameter_map,
        office_inputs=office_inputs,
        ptg2_schema=PTG2_SCHEMA,
    )


async def _allowed_amount_snapshot_rows(
    session,
    resolved_args: Mapping[str, Any],
    plan_id: str,
    release_selection: PlanReleaseServingSelection | None,
) -> list[dict[str, Any]]:
    return await _pricing_allowed_amounts.allowed_amount_snapshot_rows(
        session,
        resolved_args,
        plan_id,
        release_selection,
        ptg2_schema=PTG2_SCHEMA,
        current_snapshots_fn=_current_allowed_amount_snapshots_for_plan,
    )


async def _allowed_amount_response_from_page(
    session,
    args: Mapping[str, Any],
    pagination,
    *,
    search_scope: tuple[str, str, str, int | None],
    page_rows: list[dict[str, Any]],
    query_parameter_map: Mapping[str, Any],
) -> dict[str, Any] | None:
    return await _pricing_allowed_amounts.allowed_amount_response_from_page(
        session,
        args,
        pagination,
        search_scope=search_scope,
        page_rows=page_rows,
        query_parameter_map=query_parameter_map,
        ptg2_schema=PTG2_SCHEMA,
    )


def _allowed_amount_search_deps() -> AllowedAmountSearchDeps:
    return AllowedAmountSearchDeps(
        ptg2_schema=PTG2_SCHEMA,
        resolve_plan_release_serving=resolve_plan_release_serving,
        resolve_route=_resolve_allowed_amount_route,
        scope_from_args=_allowed_amount_scope_from_args,
        supports_fallback=_supports_allowed_amount_fallback,
        snapshot_rows=_allowed_amount_snapshot_rows,
        page_rows=_allowed_amount_page_rows,
        response_from_page=_allowed_amount_response_from_page,
        address_table=_allowed_amount_address_table,
        query_params=_allowed_amount_query_params,
        page_sql=_allowed_amount_page_sql,
    )


async def _allowed_amount_page_rows(
    session,
    args: Mapping[str, Any],
    pagination,
    *,
    search_scope: tuple[str, str, str, int | None],
    current_snapshots: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]] | None:
    return await _pricing_allowed_amounts.allowed_amount_page_rows(
        session,
        args,
        pagination,
        search_scope=search_scope,
        current_snapshots=current_snapshots,
        deps=_allowed_amount_search_deps(),
    )


async def _resolve_allowed_amount_route(
    session,
    args: Mapping[str, Any],
    *,
    release_selection: PlanReleaseServingSelection | None | object = _RELEASE_SELECTION_UNSET,
) -> tuple[Mapping[str, Any], PlanReleaseServingSelection | None] | None:
    return await _pricing_allowed_amounts.resolve_allowed_amount_route(
        session,
        args,
        release_selection=release_selection,
        deps=_allowed_amount_search_deps(),
    )


async def _search_ptg_allowed_amount_evidence(
    session,
    args: Mapping[str, Any],
    pagination,
    *,
    release_selection: PlanReleaseServingSelection | None | object = _RELEASE_SELECTION_UNSET,
) -> dict[str, Any] | None:
    return await _pricing_allowed_amounts.search_ptg_allowed_amount_evidence(
        session,
        args,
        pagination,
        release_selection=release_selection,
        deps=_allowed_amount_search_deps(),
    )


def _group_plan_deps() -> GroupPlanDeps:
    return GroupPlanDeps(
        schema=PRICING_SCHEMA,
        npi_data_table=npi_data_table,
        resolve_plan_release_serving=resolve_plan_release_serving,
        prepare_plan_release_bindings=prepare_plan_release_bindings,
        snapshot_serving_tables=snapshot_serving_tables,
        ptg2_npi_scope_table=_ptg2_npi_scope_table,
        resolve_ptg_specialty_or_raise=_resolve_ptg_specialty_or_raise,
        current_source_snapshot_pairs_for_plan=_current_source_snapshot_pairs_for_plan,
        group_plan_provider_address_source=_group_plan_provider_address_source,
        group_plan_provider_address_type_sql=_group_plan_provider_address_type_sql,
        group_plan_provider_coverage_match_sql=_group_plan_provider_coverage_match_sql,
        zip_radius_rows=_zip_radius_rows,
    )


@blueprint.get("/group-plan-providers", name="pricing.group_plan_providers")
async def group_plan_providers(request, *, native_args=None):
    """Enumerate distinct plan providers across admitted sources, keyset-paginated by NPI."""
    args = group_plan_arguments(request, native_args)
    minimum_sources = parse_min_address_sources(args)
    raw_query_by_name = {
        "city": args.get("city"),
        "count": args.get("count"),
        "cursor": args.get("cursor"),
        "enrich": args.get("enrich"),
        "include_mail_addresses": args.get("include_mail_addresses"),
        "limit": args.get("limit"),
        "market_type": args.get("market_type"),
        "plan_id": args.get("plan_id"),
        "plan_release_id": args.get("plan_release_id"),
        "provider_sex_code": args.get("provider_sex_code"),
        "source_key": args.get("source_key"),
        "state": args.get("state"),
        "zip5": args.get("zip5"),
        "zip_radius_miles": args.get("zip_radius_miles"),
    }
    return await execute_group_plan_providers(
        request,
        args,
        raw_query_by_name,
        minimum_sources,
        deps=_group_plan_deps(),
    )


def _provider_catalog_deps() -> ProviderCatalogDeps:
    return ProviderCatalogDeps(
        db=db,
        gather_reader_calls=gather_reader_calls,
        provider_table=provider_table,
        provider_procedure_table=provider_procedure_table,
        location_table=location_table,
        provider_enrichment_summary_table=provider_enrichment_summary_table,
        npi_data_table=npi_data_table,
        quality_score_table=quality_score_table,
        quality_score_table_name=QUALITY_SCORE_TABLE_NAME,
        is_table_available=_is_table_available,
        resolve_year=_resolve_year,
        resolve_quality_benchmark_mode=_resolve_quality_benchmark_mode,
        provider_type_filter_clause=_provider_type_filter_clause,
        pricing_provider_list_where=_pricing_provider_list_where,
        pricing_provider_list_query=_pricing_provider_list_query,
        pricing_provider_list_total=_pricing_provider_list_total,
        pricing_provider_list_page=_pricing_provider_list_page,
        pricing_provider_list_document=_pricing_provider_list_document,
        split_enrichment_context=_split_enrichment_context,
        enrich_provider_list_split_pillars=enrich_provider_list_split_pillars,
        attach_candidate_audit_access=attach_candidate_audit_access,
        audit_occurrences_payload=audit_occurrences_payload,
        candidate_audit_batch_raw_limit=_candidate_audit_batch_raw_limit,
        candidate_audit_process_admission=_candidate_audit_process_admission,
        candidate_audit_partition_weight=_candidate_audit_partition_weight,
        read_once_block_io_map=_read_once_block_io_map,
        candidate_audit_batch_access=_candidate_audit_batch_access,
        require_candidate_audit_batch_auth=_require_candidate_audit_batch_auth,
        validate_candidate_audit_batch_counts=_validate_candidate_audit_batch_counts,
        candidate_audit_batch_response_map=_candidate_audit_batch_response_map,
        partitioned_candidate_audit_response=_partitioned_candidate_audit_response,
        candidate_audit_access_from_verified_request=candidate_audit_access_from_verified_request,
        require_control_auth=require_control_auth,
        shared_block_read_once_scope=shared_block_read_once_scope,
        audit_candidate_partition=audit_candidate_partition,
        audit_candidate_source_witness_batch=audit_candidate_source_witness_batch,
        get_session=_get_session,
        json_response=_json_response,
    )


@blueprint.get("/statistics", name="pricing.statistics")
async def pricing_statistics(request):
    """Return aggregate provider and pricing statistics for the selected dataset."""
    return await _pricing_provider_catalog.execute_pricing_statistics(request, deps=_provider_catalog_deps())


async def _pricing_provider_list_where(session, args, year, list_values_by_name):
    return await _pricing_provider_catalog.pricing_provider_list_where(
        session,
        args,
        year,
        list_values_by_name,
        deps=_provider_catalog_deps(),
    )


async def _pricing_provider_list_query(session, year, where_clause, benchmark_mode, order_by, order):
    return await _pricing_provider_catalog.pricing_provider_list_query(
        session,
        year,
        where_clause,
        benchmark_mode,
        order_by,
        order,
        deps=_provider_catalog_deps(),
    )


async def _pricing_provider_list_total(session, where_clause):
    return await _pricing_provider_catalog.pricing_provider_list_total(
        session,
        where_clause,
        provider_table=provider_table,
    )


_pricing_provider_list_page = _pricing_provider_catalog.pricing_provider_list_page
_pricing_provider_list_document = _pricing_provider_catalog.pricing_provider_list_document


@blueprint.get("/providers", name="pricing.providers.list")
@blueprint.get("/physicians", name="pricing.physicians.list")
@openapi_query_params(
    "benchmark_mode",
    "city",
    "include_legacy_fields",
    "limit",
    "min_address_sources",
    "min_claims",
    "min_total_cost",
    "npi",
    "offset",
    "order",
    "order_by",
    "page",
    "page_size",
    "q",
    "specialty",
    "start",
    "state",
    "year",
)
async def list_pricing_providers(request):
    """List providers matching pricing filters and pagination parameters."""
    return await _pricing_provider_catalog.execute_list_pricing_providers(request, deps=_provider_catalog_deps())


@blueprint.get("/providers/<npi>", name="pricing.providers.get")
@blueprint.get("/physicians/<npi>", name="pricing.physicians.get")
@openapi_query_params("include_legacy_fields", "min_address_sources", "year")
async def get_pricing_provider(request, npi: str):
    """Return one provider's pricing summary, service count, and location count."""
    return await _pricing_provider_catalog.execute_get_pricing_provider(request, npi, deps=_provider_catalog_deps())


def _split_enrichment_context() -> SplitEnrichmentContext:
    return SplitEnrichmentContext(
        schema=PRICING_SCHEMA,
        is_table_available=_is_table_available,
        row_to_dict=_row_to_dict,
        parse_specialty=_parse_specialty_key,
        as_float=_as_float,
        ci_payload=_ci_payload,
        benchmark_mode_order=QUALITY_BENCHMARK_MODE_ORDER,
    )


def _provider_score_deps() -> ProviderScoreDeps:
    return ProviderScoreDeps(
        schema=PRICING_SCHEMA,
        quality_score_table_name=QUALITY_SCORE_TABLE_NAME,
        quality_domain_table_name=QUALITY_DOMAIN_TABLE_NAME,
        provider_table=provider_table,
        default_model_version=PROVIDER_QUALITY_MODEL_VERSION,
        is_table_available=_is_table_available,
        resolve_year=_resolve_year,
        resolve_quality_year=_resolve_quality_year,
        resolve_active_quality_model_version=resolve_active_quality_model_version,
        split_enrichment_context=_split_enrichment_context,
        load_provider_quality_profile=_load_provider_quality_profile,
        load_estimated_quality_modes=_load_estimated_quality_modes,
        load_provider_quality_observed=_load_provider_quality_observed,
        resolve_procedure_override_codes=_resolve_procedure_override_codes,
        load_quality_peer_targets=_load_quality_peer_targets,
        build_live_mode_payload=_build_live_mode_payload,
        build_live_variant_payload=_build_live_variant_payload,
        variant_scope_inputs_from_mode_payload=_variant_scope_inputs_from_mode_payload,
        collect_peer_target_candidates=_collect_peer_target_candidates,
        collect_provider_scope_variant_candidates=_collect_provider_scope_variant_candidates,
        cohort_context_from_score_row=_cohort_context_from_score_row,
        build_quality_mode_payload=_build_quality_mode_payload,
        empty_domain_payloads_by_name=_empty_domain_payloads_by_name,
        selected_geography_label=_selected_geography_label,
        estimated_data_coverage_score=_estimated_data_coverage_score,
        enrich_fallback_or_live_score_modes=enrich_fallback_or_live_score_modes,
        enrich_materialized_score_modes=enrich_materialized_score_modes,
        load_materialized_quality_domains=load_materialized_quality_domains,
        finalize_provider_quality_response_payload=_finalize_provider_quality_response_payload,
    )


@blueprint.get("/providers/<npi>/score", name="pricing.providers.score")
@blueprint.get("/physicians/<npi>/score", name="pricing.physicians.score")
async def get_pricing_provider_score(request, npi: str):
    """Return provider quality scores, including estimated data when observed scores are unavailable."""
    args = request.args
    raw_query_by_name = {
        "benchmark_mode": args.get("benchmark_mode"),
        "plan_release_id": args.get("plan_release_id"),
        "procedure_code_system": args.get("procedure_code_system"),
        "procedure_codes": args.get("procedure_codes"),
        "procedure_match_threshold": args.get("procedure_match_threshold"),
        "specialty": args.get("specialty"),
        "taxonomy_code": args.get("taxonomy_code"),
        "variants": args.get("variants"),
        "variants_scope": args.get("variants_scope"),
        "year": args.get("year"),
    }
    return await execute_pricing_provider_score(
        request,
        npi,
        raw_query_by_name,
        deps=_provider_score_deps(),
    )


def _provider_procedures_deps() -> ProviderProceduresDeps:
    return ProviderProceduresDeps(
        provider_procedure_table=provider_procedure_table,
        provider_table=provider_table,
        procedure_table=procedure_table,
        location_table=location_table,
        procedure_geo_benchmark_table=procedure_geo_benchmark_table,
        search_ptg2_provider_procedures=search_ptg2_provider_procedures,
        is_table_available=_is_table_available,
        resolve_year=_resolve_year,
        resolve_internal_codes_for_request=_resolve_internal_codes_for_request,
        provider_type_filter_clause=_provider_type_filter_clause,
        query_provider_procedure_location_page=_query_provider_procedure_location_page,
        procedure_provider_list_where=_procedure_provider_list_where,
        procedure_geo_scope_benchmark=_procedure_geo_scope_benchmark,
    )


@blueprint.get("/providers/<npi>/procedures", name="pricing.providers.procedures.list")
@blueprint.get("/physicians/<npi>/services", name="pricing.physicians.services.list")
@openapi_query_params(
    "min_address_sources",
    "limit",
    "page",
    "offset",
    "start",
    "page_size",
    "year",
    "min_claims",
    "min_total_cost",
    "q",
    "service_name",
    "generic_name",
    "reported_code",
    "brand_name",
    "code",
    "include_legacy_fields",
    "plan_id",
    "plan_external_id",
    "plan_id_type",
    "plan_market_type",
    "market_type",
    "source_key",
    "snapshot_id",
    "plan_release_id",
    "mode",
    "code_system",
    "pos",
    "place_of_service",
    "service_code",
    "modifier",
    "modifiers",
    "billing_code_modifier",
    "rate",
    "negotiated_rate",
    "rate_tolerance",
    "negotiated_rate_tolerance",
    "include_sources",
    "include_details",
    "include_debug",
    "order",
    "order_by",
)
async def list_provider_procedures(request, npi: str):
    """List procedure pricing records reported for a provider."""
    return await _pricing_provider_procedures.execute_list_provider_procedures(
        request,
        npi,
        deps=_provider_procedures_deps(),
    )


def _provider_procedure_detail_query(provider_npi, internal_codes, year):
    """Build the bounded provider-procedure lookup query."""
    return _pricing_provider_procedures.provider_procedure_detail_query(
        provider_npi,
        internal_codes,
        year,
        deps=_provider_procedures_deps(),
    )


async def _provider_procedure_detail(
    request,
    npi: str,
    code_value: str,
    *,
    default_code_system: str = INTERNAL_CODE_SYSTEM,
):
    """Build the provider procedure detail response for an internal or external service code."""
    return await _pricing_provider_procedures.execute_provider_procedure_detail(
        request,
        npi,
        code_value,
        default_code_system=default_code_system,
        deps=_provider_procedures_deps(),
    )


@blueprint.get("/providers/<npi>/procedures/<procedure_code>", name="pricing.providers.procedures.get")
async def get_provider_procedure(request, npi: str, procedure_code: str):
    """Return provider-level pricing for an internal procedure code."""
    return await _provider_procedure_detail(
        request,
        npi,
        procedure_code,
        default_code_system=INTERNAL_CODE_SYSTEM,
    )


@blueprint.get("/physicians/<npi>/services/<code_system>/<code>", name="pricing.physicians.services.get")
async def get_physician_service(request, npi: str, code_system: str, code: str):
    """Return physician service pricing after resolving the supplied code system."""
    return await _provider_procedure_detail(
        request,
        npi,
        code,
        default_code_system=code_system,
    )


def _procedure_cost_level_deps() -> ProcedureCostLevelDeps:
    return ProcedureCostLevelDeps(
        provider_procedure_cost_profile_table=provider_procedure_cost_profile_table,
        procedure_peer_stats_table=procedure_peer_stats_table,
        provider_procedure_table=provider_procedure_table,
        is_table_available=_is_table_available,
        lookup_zip_context=_lookup_zip_context,
        resolve_year=_resolve_year,
        resolve_internal_codes_for_request=_resolve_internal_codes_for_request,
        zip_radius_rows=_zip_radius_rows,
        build_dynamic_zip_peer_stats=_build_dynamic_zip_peer_stats,
        geography_candidates=_geography_candidates,
    )


async def _provider_procedure_cost_level(
    request,
    npi: str,
    code_value: str,
    *,
    default_code_system: str = INTERNAL_CODE_SYSTEM,
):
    """Build the provider procedure estimated cost-level response from peer cost profiles."""
    return await execute_procedure_cost_level(
        request,
        npi,
        code_value,
        default_code_system=default_code_system,
        deps=_procedure_cost_level_deps(),
    )


@blueprint.get(
    "/providers/<npi>/procedures/<procedure_code>/estimated-cost-level",
    name="pricing.providers.procedures.estimated_cost_level_internal.get",
)
async def get_provider_procedure_cost_level(
    request,
    npi: str,
    procedure_code: str,
):
    """Return estimated provider procedure cost level for an internal procedure code."""
    return await _provider_procedure_cost_level(
        request,
        npi,
        procedure_code,
        default_code_system=INTERNAL_CODE_SYSTEM,
    )


@blueprint.get(
    "/providers/<npi>/procedures/<code_system>/<code>/estimated-cost-level",
    name="pricing.providers.procedures.estimated_cost_level.get",
)
async def get_provider_procedure_estimated_cost_level(request, npi: str, code_system: str, code: str):
    """Return estimated provider procedure cost level after resolving the supplied code system."""
    return await _provider_procedure_cost_level(
        request,
        npi,
        code,
        default_code_system=code_system,
    )


@blueprint.get(
    "/physicians/<npi>/services/<code_system>/<code>/estimated-cost-level",
    name="pricing.physicians.services.estimated_cost_level.get",
)
async def get_physician_service_estimated_cost_level(request, npi: str, code_system: str, code: str):
    """Return estimated physician service cost level after resolving the supplied code system."""
    return await _provider_procedure_cost_level(
        request,
        npi,
        code,
        default_code_system=code_system,
    )


def _provider_procedure_location_filters(
    provider_npi: int,
    internal_codes: list[int],
    year: int,
    state: str,
    city: str,
    zip5: str,
) -> list[Any]:
    return _pricing_provider_procedures.provider_procedure_location_filters(
        provider_npi,
        internal_codes,
        year,
        state,
        city,
        zip5,
        location_table=location_table,
    )


async def _query_provider_procedure_location_page(
    session,
    args,
    pagination,
    filters: list[Any],
    include_legacy_fields: bool,
) -> dict[str, Any]:
    return await _pricing_provider_procedures.query_provider_procedure_locations(
        session,
        args,
        pagination,
        filters,
        include_legacy_fields,
        location_table=location_table,
    )


async def _provider_procedure_locations(
    request,
    npi: str,
    code_value: str,
    *,
    default_code_system: str = INTERNAL_CODE_SYSTEM,
):
    """Build the provider procedure location list response for a service code."""
    return await _pricing_provider_procedures.execute_provider_procedure_locations(
        request,
        npi,
        code_value,
        default_code_system=default_code_system,
        deps=_provider_procedures_deps(),
    )


@blueprint.get(
    "/providers/<npi>/procedures/<procedure_code>/locations", name="pricing.providers.procedures.locations.list"
)
@openapi_query_params("min_address_sources")
async def list_provider_procedure_locations(request, npi: str, procedure_code: str):
    """List locations where a provider reports the requested internal procedure."""
    return await _provider_procedure_locations(
        request,
        npi,
        procedure_code,
        default_code_system=INTERNAL_CODE_SYSTEM,
    )


@blueprint.get(
    "/physicians/<npi>/services/<code_system>/<code>/locations", name="pricing.physicians.services.locations.list"
)
@openapi_query_params("min_address_sources")
async def list_physician_service_locations(request, npi: str, code_system: str, code: str):
    """List physician service locations after resolving the supplied code system."""
    return await _provider_procedure_locations(
        request,
        npi,
        code,
        default_code_system=code_system,
    )


async def _procedure_provider_list_where(session, args, year, internal_codes, list_values_by_name):
    return await _pricing_provider_procedures.procedure_provider_list_where(
        session,
        args,
        year,
        internal_codes,
        list_values_by_name,
        deps=_provider_procedures_deps(),
    )


@blueprint.get("/procedures/<code_system>/<code>/providers", name="pricing.procedures.providers.list")
@openapi_query_params(
    "min_address_sources",
    "limit",
    "page",
    "offset",
    "start",
    "page_size",
    "min_claims",
    "min_total_cost",
    "state",
    "city",
    "specialty",
    "q",
    "include_legacy_fields",
    "provider_type",
    "classification",
    "taxonomy_code",
    "taxonomy_codes",
    "taxonomy_classification",
    "taxonomy_specialization",
    "taxonomy_section",
    "order",
    "order_by",
    "year",
)
async def list_procedure_providers(request, code_system: str, code: str):
    """List providers with claims history for the requested procedure or service code."""
    return await _pricing_provider_procedures.execute_list_procedure_providers(
        request,
        code_system,
        code,
        deps=_provider_procedures_deps(),
    )


@blueprint.get("/procedures/<code_system>/<code>/benchmarks", name="pricing.procedures.benchmarks.get")
@openapi_query_params("year", "state", "city", "include_legacy_fields")
async def get_procedure_benchmarks(request, code_system: str, code: str):
    """Return national and state pricing benchmarks for a procedure or service code."""
    return await _pricing_provider_procedures.execute_procedure_benchmarks(
        request,
        code_system,
        code,
        deps=_provider_procedures_deps(),
    )


async def _procedure_geo_scope_benchmark(
    session,
    *,
    year: int,
    internal_codes: list[int],
    scope: str,
    geography_value: str | None,
) -> dict[str, Any] | None:
    return await _pricing_provider_procedures.procedure_geo_scope_benchmark(
        session,
        year=year,
        internal_codes=internal_codes,
        scope=scope,
        geography_value=geography_value,
        geo_table=procedure_geo_benchmark_table,
    )


@blueprint.get("/procedures/<code_system>/<code>/geo-benchmarks", name="pricing.procedures.geo_benchmarks.get")
@openapi_query_params("year", "state")
async def get_procedure_geo_benchmarks(request, code_system: str, code: str):
    """Return geographic pricing benchmarks for a procedure or service code."""
    return await _pricing_provider_procedures.execute_procedure_geo_benchmarks(
        request,
        code_system,
        code,
        deps=_provider_procedures_deps(),
    )


def _autocomplete_deps() -> AutocompleteDeps:
    return AutocompleteDeps(
        default_year=PRICING_DEFAULT_YEAR,
        provider_table=provider_table,
        provider_procedure_table=provider_procedure_table,
        provider_prescription_table=provider_prescription_table,
        provider_prescription_autocomplete_table=provider_prescription_autocomplete_table,
        prescription_autocomplete_fingerprint_sql=_PRESCRIPTION_AUTOCOMPLETE_FINGERPRINT_SQL,
        is_table_available=_is_table_available,
        resolve_year=_resolve_year,
        query_terminology=_query_terminology,
        resolve_provider_type_terms=_resolve_provider_type_terms,
        provider_type_filter_clause=_provider_type_filter_clause,
        internal_procedure_codes_from_terminology=_internal_procedure_codes_from_terminology,
        internal_rx_codes_from_terminology=_internal_rx_codes_from_terminology,
        query_procedure_autocomplete_catalog=_query_procedure_autocomplete_catalog,
        query_procedure_autocomplete_terminology=_query_procedure_autocomplete_terminology,
        resolve_internal_codes_for_request=_resolve_internal_codes_for_request,
        load_procedure_taxonomy_evidence=_load_procedure_taxonomy_evidence,
        resolve_external_rx_codes_for_internal=_resolve_external_rx_codes_for_internal,
        zip_radius_rows=_zip_radius_rows,
        procedure_taxonomy_code_context=_procedure_taxonomy_code_context,
        load_prescription_autocomplete_page=_load_prescription_autocomplete_page,
    )


@blueprint.get("/provider-types/autocomplete", name="pricing.provider_types.autocomplete")
@blueprint.get("/provider-specialties/autocomplete", name="pricing.provider_specialties.autocomplete")
@openapi_query_params("limit", "page", "offset", "start", "page_size", "q")
async def autocomplete_provider_types(request):
    """Return paginated provider-type or specialty autocomplete matches."""
    return await _pricing_autocomplete.execute_autocomplete_provider_types(
        request,
        deps=_autocomplete_deps(),
    )


@blueprint.get("/provider-types/resolve", name="pricing.provider_types.resolve")
@blueprint.get("/provider-specialties/resolve", name="pricing.provider_specialties.resolve")
@openapi_query_params("q")
async def resolve_provider_type(request):
    """Resolve a provider type or specialty query to canonical terminology matches."""
    return await _pricing_autocomplete.execute_resolve_provider_type(
        request,
        deps=_autocomplete_deps(),
    )


@blueprint.get("/procedures/resolve", name="pricing.procedures.resolve")
@blueprint.get("/services/resolve", name="pricing.services.resolve")
@openapi_query_params("q", "exact", "include_broad")
async def resolve_procedure_term(request):
    """Resolve a procedure or service term to catalog and internal codes."""
    return await _pricing_autocomplete.execute_resolve_procedure_term(
        request,
        deps=_autocomplete_deps(),
    )


@blueprint.get("/medications/resolve", name="pricing.medications.resolve")
@blueprint.get("/drugs/resolve", name="pricing.drugs.resolve")
@blueprint.get("/prescriptions/resolve", name="pricing.prescriptions.resolve")
@openapi_query_params("q", "exact")
async def resolve_medication_term(request):
    """Resolve a medication term to terminology matches and internal codes."""
    return await _pricing_autocomplete.execute_resolve_medication_term(
        request,
        deps=_autocomplete_deps(),
    )


@blueprint.get("/procedures/autocomplete", name="pricing.procedures.autocomplete")
@blueprint.get("/services/autocomplete", name="pricing.services.autocomplete")
@openapi_query_params(
    "limit",
    "page",
    "offset",
    "start",
    "page_size",
    "q",
    "year",
    "code_system",
    "dedupe_terms",
    "include_matches",
    "max_codes_per_term",
)
async def autocomplete_procedures(request):
    """Return paginated procedure or service autocomplete matches."""
    return await _pricing_autocomplete.execute_autocomplete_procedures(
        request,
        deps=_autocomplete_deps(),
    )


async def _procedure_taxonomy_code_context(
    session,
    args,
    code: str,
) -> tuple[list[int], dict[str, Any]]:
    """Resolve requested procedure coordinates or return explicit unmapped context."""
    return await _pricing_autocomplete.procedure_taxonomy_code_context(
        session,
        args,
        code,
        deps=_autocomplete_deps(),
    )


@blueprint.get("/procedure-taxonomy/resolve", name="pricing.procedure_taxonomy.resolve")
@openapi_query_params(
    "code",
    "year",
    "limit",
    "clinical_intent",
    "intent",
    "setting_key",
    "setting",
    "allow_hard_filter",
    "code_system",
    "expand_codes",
    "include_evidence",
)
async def resolve_procedure_taxonomy(request):
    """Resolve procedure taxonomy evidence and recommended provider filters."""
    return await _pricing_autocomplete.execute_resolve_procedure_taxonomy(
        request,
        deps=_autocomplete_deps(),
    )


@blueprint.get("/provider-specialties", name="pricing.provider_specialties.list")
@blueprint.get("/providers/specialties", name="pricing.providers.specialties.list")
@openapi_query_params(
    "limit",
    "page",
    "offset",
    "start",
    "page_size",
    "year",
    "q",
    "state",
    "city",
    "zip5",
    "zip_radius_miles",
    "code",
    "code_system",
    "expand_codes",
    "provider_type",
    "classification",
    "taxonomy_code",
    "taxonomy_codes",
    "taxonomy_classification",
    "taxonomy_specialization",
    "taxonomy_section",
)
async def list_provider_specialties(request):
    """List provider specialties with optional search and geographic filters."""
    return await _pricing_autocomplete.execute_list_provider_specialties(
        request,
        deps=_autocomplete_deps(),
    )


async def _load_prescription_autocomplete_page(
    session,
    source_table,
    *,
    year: int,
    search_query: str,
    terminology_internal_codes: list[str],
    order_by: str,
    order: str,
    pagination,
) -> tuple[list[dict[str, Any]], int]:
    return await _pricing_autocomplete.load_prescription_autocomplete_page(
        session,
        source_table,
        PrescriptionAutocompletePageQuery(
            year=year,
            search_query=search_query,
            terminology_internal_codes=terminology_internal_codes,
            order_by=order_by,
            order=order,
            pagination=pagination,
        ),
        fingerprint_sql=_PRESCRIPTION_AUTOCOMPLETE_FINGERPRINT_SQL,
    )


@blueprint.get("/prescriptions/autocomplete", name="pricing.prescriptions.autocomplete")
@blueprint.get("/drugs/autocomplete", name="pricing.drugs.autocomplete")
@blueprint.get("/medications/autocomplete", name="pricing.medications.autocomplete")
@openapi_query_params("limit", "page", "offset", "start", "page_size", "q", "year", "order", "order_by")
async def autocomplete_prescriptions(request):
    """Return paginated prescription autocomplete matches."""
    return await _pricing_autocomplete.execute_autocomplete_prescriptions(
        request,
        deps=_autocomplete_deps(),
    )


@blueprint.get(
    "/providers/audit-occurrences",
    name="pricing.providers.audit_occurrences",
)
@openapi_query_params(
    "limit",
    "mode",
    "offset",
    "order",
    "order_by",
    "plan_id",
    "plan_market_type",
    "snapshot_id",
    "source_key",
)
async def list_ptg2_audit_occurrences(request):
    """Page a persisted, deterministic exact-source audit sample."""
    return await _pricing_provider_catalog.execute_list_audit_occurrences(request, deps=_provider_catalog_deps())


_CANDIDATE_AUDIT_BATCH_MAX_RAW_BYTES = 512 * 1024 * 1024
_CANDIDATE_AUDIT_PROCESS_MAX_BYTES = PTG2_CANDIDATE_AUDIT_DEFAULT_PROCESS_BYTES


def _candidate_audit_batch_raw_limit() -> int:
    return _pricing_provider_catalog.candidate_audit_batch_raw_limit(_CANDIDATE_AUDIT_BATCH_MAX_RAW_BYTES)


def _candidate_audit_process_limit() -> int:
    return _pricing_provider_catalog.candidate_audit_process_limit(_CANDIDATE_AUDIT_PROCESS_MAX_BYTES)


@cache
def _candidate_audit_process_admission_for_limit(
    maximum_bytes: int,
) -> CandidateAuditProcessAdmission:
    """Share one weighted gate for each process configuration."""
    return CandidateAuditProcessAdmission(maximum_bytes)


def _candidate_audit_process_admission() -> CandidateAuditProcessAdmission:
    return _candidate_audit_process_admission_for_limit(_candidate_audit_process_limit())


_candidate_audit_partition_weight = _pricing_provider_catalog.candidate_audit_partition_weight
_read_once_block_io_map = _pricing_provider_catalog.read_once_block_io_map


def _candidate_audit_batch_access(request, raw_request: Any):
    return _pricing_provider_catalog.candidate_audit_batch_access(request, raw_request, deps=_provider_catalog_deps())


def _require_candidate_audit_batch_auth(request) -> None:
    _pricing_provider_catalog.require_candidate_audit_batch_auth(request, deps=_provider_catalog_deps())


_validate_candidate_audit_batch_counts = _pricing_provider_catalog.validate_candidate_audit_batch_counts
_candidate_audit_batch_response_map = _pricing_provider_catalog.candidate_audit_batch_response_map


async def _partitioned_candidate_audit_response(
    request,
    raw_request: Mapping[str, Any],
    candidate_access,
) -> dict[str, Any]:
    return await _pricing_provider_catalog.partitioned_candidate_audit_response(
        request,
        raw_request,
        candidate_access,
        deps=_provider_catalog_deps(),
    )


@blueprint.post(
    "/providers/audit-source-witness-batch",
    name="pricing.providers.audit_source_witness_batch",
)
async def audit_ptg2_source_witness_batch(request):
    """Verify one legacy witness or one explicit bounded partition."""
    return await _pricing_provider_catalog.execute_audit_source_witness_batch(request, deps=_provider_catalog_deps())


def _procedure_search_deps() -> ProcedureSearchDeps:
    return ProcedureSearchDeps(
        provider_table=provider_table,
        provider_procedure_table=provider_procedure_table,
        geo_zip_table=geo_zip_table,
        npi_data_table=npi_data_table,
        is_owned_reader=is_owned_reader,
        resolve_ptg_specialty_or_raise=_resolve_ptg_specialty_or_raise,
        resolve_plan_release_serving=resolve_plan_release_serving,
        resolve_plan_release_guard_selection=resolve_plan_release_guard_selection,
        search_plan_pricing_state_scan=search_plan_pricing_state_scan,
        is_em_distance_projection_ready=is_em_distance_projection_ready,
        lookup_zip_context=_lookup_zip_context,
        search_current_ptg2_index=search_current_ptg2_index,
        search_ptg_allowed_amount_evidence=_search_ptg_allowed_amount_evidence,
        resolve_year=_resolve_year,
        zip_radius_rows=_zip_radius_rows,
        distance_miles_expression=_distance_miles_expression,
        provider_type_filter_clause=_provider_type_filter_clause,
        query_terminology=_query_terminology,
        internal_procedure_codes_from_terminology=_internal_procedure_codes_from_terminology,
        resolve_internal_codes_for_request=_resolve_internal_codes_for_request,
        precomputed_procedure_provider_count=_precomputed_procedure_provider_count,
        enrich_provider_service_cost_indices=_enrich_provider_service_cost_indices,
        canonical_procedure_zip_anchor=_canonical_procedure_zip_anchor,
        canonical_procedure_locations=_canonical_procedure_locations,
    )


_PROCEDURE_SEARCH_RAW_QUERY_PARAMS: tuple[str, ...] = (
    "billing_code_modifier",
    "city",
    "classification",
    "code",
    "code_system",
    "cursor",
    "include_allowed_amounts",
    "include_code_details",
    "include_debug",
    "include_details",
    "include_evidence",
    "include_legacy_fields",
    "include_providers",
    "include_sources",
    "include_subspecialties",
    "include_unverified_addresses",
    "lat",
    "long",
    "market_type",
    "min_claims",
    "min_total_cost",
    "mode",
    "modifier",
    "modifiers",
    "negotiated_rate",
    "negotiated_rate_tolerance",
    "npi",
    "order",
    "order_by",
    "place_of_service",
    "plan_external_id",
    "plan_id",
    "plan_id_type",
    "plan_market_type",
    "plan_release_id",
    "pos",
    "primary_only",
    "provider_sex_code",
    "provider_type",
    "q",
    "radius",
    "radius_miles",
    "rate",
    "rate_tolerance",
    "service_code",
    "snapshot_id",
    "source_key",
    "specialty",
    "state",
    "taxonomy_classification",
    "taxonomy_code",
    "taxonomy_codes",
    "taxonomy_section",
    "taxonomy_specialization",
    "view",
    "year",
    "zip5",
    "zip_radius_miles",
)


# Back-compat alias retained by the public OpenAPI contract for
# /providers/search-by-procedure (operation searchPricingProvidersByProcedure).
# After the route was renamed to /by-procedure, that path fell through to
# /providers/<npi> -> "Parameter 'npi' must be an integer", 500-ing every
# plan-scoped pricing search. Keep the old path pointed at this handler.
@blueprint.get("/providers/search-by-procedure", name="pricing.providers.search_by_procedure")
@blueprint.get(
    "/providers/audit-search-by-procedure",
    name="pricing.providers.audit_search_by_procedure",
)
@blueprint.get("/providers/by-procedure", name="pricing.providers.by_procedure")
@blueprint.get("/providers/by-service", name="pricing.providers.by_service")
@blueprint.get("/physicians/by-service", name="pricing.physicians.by_service")
@canonical_network_read
@openapi_query_params(
    "billing_code_modifier",
    "city",
    "classification",
    "code",
    "code_system",
    "cursor",
    "include_allowed_amounts",
    "include_code_details",
    "include_debug",
    "include_details",
    "include_evidence",
    "include_legacy_fields",
    "include_providers",
    "include_sources",
    "include_subspecialties",
    "include_unverified_addresses",
    "lat",
    "long",
    "market_type",
    "min_claims",
    "min_total_cost",
    "mode",
    "modifier",
    "modifiers",
    "negotiated_rate",
    "negotiated_rate_tolerance",
    "npi",
    "order",
    "order_by",
    "place_of_service",
    "plan_external_id",
    "plan_id",
    "plan_id_type",
    "plan_market_type",
    "plan_release_id",
    "pos",
    "primary_only",
    "provider_sex_code",
    "provider_type",
    "q",
    "radius",
    "radius_miles",
    "rate",
    "rate_tolerance",
    "service_code",
    "snapshot_id",
    "source_key",
    "specialty",
    "state",
    "taxonomy_classification",
    "taxonomy_code",
    "taxonomy_codes",
    "taxonomy_section",
    "taxonomy_specialization",
    "view",
    "year",
    "zip5",
    "zip_radius_miles",
)
async def list_providers_by_procedure(request, *, native_args=None, import_context=None):
    """List providers with pricing records matching a procedure or service code."""
    args = request.args
    args = provider_service_native_args(args, native_args, import_context)
    minimum_sources = parse_min_address_sources(args)
    canonical_network_clause = _canonical_network_procedure_clause(
        args,
        import_context,
        provider_procedure_table.c.npi,
        query_string=getattr(request, "query_string", None),
        managed_native=native_args is not None,
    )
    if "billing_entity_ref" in args:
        if import_context is not None:
            raise InvalidUsage("custom-import provider-service queries cannot use billing search")
        return await serve_billing_search_get(request, _get_session(request))
    _reject_resolver_only_procedure_search_params(args)
    begin_capacity_evidence(request)
    session = _get_session(request)
    is_state_scan = is_plan_pricing_state_scan(args)
    if import_context is not None and is_state_scan:
        raise InvalidUsage("custom-import provider-service queries require the claims lane")
    if is_state_scan:
        validate_state_scan_transport(request, native_args)
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    raw_query_by_name = {param_name: args.get(param_name) for param_name in _PROCEDURE_SEARCH_RAW_QUERY_PARAMS}
    return await execute_providers_by_procedure(
        ProcedureSearchInput(
            request=request,
            session=session,
            args=args,
            raw_query_by_name=raw_query_by_name,
            pagination=pagination,
            minimum_sources=minimum_sources,
            canonical_network_clause=canonical_network_clause,
            native_args=native_args,
            import_context=import_context,
            is_state_scan=is_state_scan,
        ),
        deps=_procedure_search_deps(),
    )


def _prescriptions_deps() -> PrescriptionsDeps:
    return PrescriptionsDeps(
        provider_prescription_table=provider_prescription_table,
        is_table_available=_is_table_available,
        resolve_year=_resolve_year,
        provider_type_filter_clause=_provider_type_filter_clause,
        query_terminology=_query_terminology,
        internal_rx_codes_from_terminology=_internal_rx_codes_from_terminology,
        resolve_internal_rx_codes_for_request=_resolve_internal_rx_codes_for_request,
        resolve_external_rx_codes_for_internal=_resolve_external_rx_codes_for_internal,
        provider_prescription_list_where=_provider_prescription_list_where,
        prescription_provider_where_clause=_prescription_provider_where_clause,
    )


@blueprint.get("/providers/by-prescription", name="pricing.providers.by_prescription")
@blueprint.get("/providers/by-drug", name="pricing.providers.by_drug")
@blueprint.get("/physicians/by-prescription", name="pricing.physicians.by_prescription")
@blueprint.get("/physicians/by-drug", name="pricing.physicians.by_drug")
@openapi_query_params(
    "min_address_sources",
    "limit",
    "page",
    "offset",
    "start",
    "page_size",
    "year",
    "min_claims",
    "min_total_cost",
    "state",
    "city",
    "zip5",
    "specialty",
    "q",
    "code",
    "provider_type",
    "classification",
    "taxonomy_code",
    "taxonomy_codes",
    "taxonomy_classification",
    "taxonomy_specialization",
    "taxonomy_section",
    "rx_code_system",
    "order",
    "order_by",
)
async def list_providers_by_prescription(request):
    """List providers with prescription records matching a medication code."""
    return await _pricing_prescriptions.execute_providers_by_prescription(
        request,
        deps=_prescriptions_deps(),
    )


async def _provider_prescription_list_where(session, args, provider_npi, year, list_values_by_name):
    return await _pricing_prescriptions.provider_prescription_list_where(
        session,
        args,
        provider_npi,
        year,
        list_values_by_name,
        deps=_prescriptions_deps(),
    )


@blueprint.get("/providers/<npi>/prescriptions", name="pricing.providers.prescriptions.list")
@blueprint.get("/physicians/<npi>/prescriptions", name="pricing.physicians.prescriptions.list")
@openapi_query_params(
    "min_address_sources",
    "limit",
    "page",
    "offset",
    "start",
    "page_size",
    "year",
    "min_claims",
    "min_total_cost",
    "q",
    "generic_name",
    "brand_name",
    "rx_name",
    "code",
    "rx_code_system",
    "order",
    "order_by",
)
async def list_provider_prescriptions(request, npi: str):
    """List a provider's prescription utilization records with optional filters."""
    return await _pricing_prescriptions.execute_list_provider_prescriptions(
        request,
        npi,
        deps=_prescriptions_deps(),
    )


async def _provider_prescription_detail(request, npi: str, rx_code_system: str, rx_code: str):
    """Build one provider prescription response for a resolved drug code."""
    return await _pricing_prescriptions.execute_provider_prescription_detail(
        request,
        npi,
        rx_code_system,
        rx_code,
        deps=_prescriptions_deps(),
    )


@blueprint.get(
    "/providers/<npi>/prescriptions/<rx_code_system>/<rx_code>",
    name="pricing.providers.prescriptions.get",
)
@openapi_query_params("min_address_sources")
async def get_provider_prescription(request, npi: str, rx_code_system: str, rx_code: str):
    """Return provider-level prescription utilization for a resolved prescription code."""
    return await _provider_prescription_detail(request, npi, rx_code_system, rx_code)


@blueprint.get(
    "/physicians/<npi>/prescriptions/<rx_code_system>/<rx_code>",
    name="pricing.physicians.prescriptions.get",
)
@openapi_query_params("min_address_sources")
async def get_physician_prescription(request, npi: str, rx_code_system: str, rx_code: str):
    """Return physician prescription utilization after resolving the supplied code system."""
    return await _provider_prescription_detail(request, npi, rx_code_system, rx_code)


def _prescription_provider_where_clause(
    internal_rx_codes: list[str],
    year: int,
    request_filters: _PrescriptionProviderFilters,
):
    """Build the unchanged prescription-provider filters."""
    return _pricing_prescriptions.prescription_provider_where_clause(
        internal_rx_codes,
        year,
        request_filters,
        table=provider_prescription_table,
    )


@blueprint.get(
    "/prescriptions/<rx_code_system>/<rx_code>/providers",
    name="pricing.prescriptions.providers.list",
)
@openapi_query_params(
    "min_address_sources",
    "limit",
    "page",
    "offset",
    "start",
    "page_size",
    "year",
    "state",
    "city",
    "specialty",
    "q",
    "min_claims",
    "min_total_cost",
    "order",
    "order_by",
)
async def list_prescription_providers(request, rx_code_system: str, rx_code: str):
    """List providers with prescription records matching a code and optional filters."""
    return await _pricing_prescriptions.execute_list_prescription_providers(
        request,
        rx_code_system,
        rx_code,
        deps=_prescriptions_deps(),
    )


@blueprint.get(
    "/prescriptions/<rx_code_system>/<rx_code>/benchmarks",
    name="pricing.prescriptions.benchmarks.get",
)
@openapi_query_params("year", "state", "city")
async def get_prescription_benchmarks(request, rx_code_system: str, rx_code: str):
    """Return aggregate prescription benchmarks for a code and optional geography."""
    return await _pricing_prescriptions.execute_prescription_benchmarks(
        request,
        rx_code_system,
        rx_code,
        deps=_prescriptions_deps(),
    )

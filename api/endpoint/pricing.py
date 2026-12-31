# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import json
import logging
import math
import os
import re
import time
from collections import OrderedDict
from collections.abc import Iterable, Mapping
from contextlib import nullcontext
from copy import deepcopy
from functools import cache
from typing import Any, NamedTuple

import sanic.exceptions
from sanic import Blueprint, response
from sanic.exceptions import InvalidUsage
from sqlalchemy import (
    Column,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    and_,
    case,
    cast,
    func,
    literal,
    literal_column,
    or_,
    select,
    text,
)

from api.address_source_filter import address_source_filter_sql, parse_min_address_sources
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
from api.code_systems import INTERNAL_RX_CODE_SYSTEM
from api.code_systems import default_request_code_system as _default_request_code_system
from api.code_systems import reported_procedure_code_system as _reported_procedure_code_system
from api.control_auth import require_control_auth
from api.custom_import_provider_service_sql import provider_service_native_args
from api.endpoint.pagination import PaginationParams, parse_pagination
from api.endpoint.pricing_procedure_taxonomy_sql import (
    _published_procedure_taxonomy_query,
    build_live_procedure_taxonomy_evidence_sql,
    build_quality_procedure_taxonomy_evidence_sql,
    select_signal_evidence_rows,
)
from api.network_address_scope import canonical_network_read
from api.network_read_execution import qualified_relation_sql
from api.plan_pricing_em_distance import is_em_distance_projection_ready
from api.plan_pricing_projection import (
    PlanPricingProjectionUnavailable,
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
    annotate_plan_release_response,
    binding_query_args,
    has_conflicting_release_selectors,
    prepare_plan_release_bindings,
    resolve_plan_release_serving,
)
from api.plan_release_serving_resolution import (
    _release_market_type_for_guard as _release_market_type_for_guard,
)
from api.plan_release_serving_resolution import (
    resolve_plan_release_guard_selection,
)
from api.pricing import parsing as _pricing_parsing
from api.pricing import responses as _pricing_responses
from api.pricing.group_plans import GroupPlanDeps, execute_group_plan_providers
from api.pricing.parsing import (
    INT_PATTERN,
    INTERNAL_CODE_SYSTEM,
    MAX_LIMIT,
    PROCEDURE_COST_PROFILE_MIN_CLAIMS,
    PROCEDURE_MATCH_THRESHOLD_DEFAULT,
    PROCEDURE_SEARCH_ZIP_RADIUS_DEFAULT_MILES,
    QUALITY_BENCHMARK_MODE_ORDER,
)
from api.pricing.parsing import (
    PROCEDURE_ZIP_MAX_RADIUS_MILES as PROCEDURE_ZIP_MAX_RADIUS_MILES,
)
from api.pricing.parsing import (
    RELEASE_SELECTION_UNSET as _RELEASE_SELECTION_UNSET,
)
from api.pricing.parsing import (
    annotate_ptg2_query_payload as _annotate_ptg2_query_payload,
)
from api.pricing.parsing import (
    annotate_ptg2_result_state as _annotate_ptg2_result_state,
)
from api.pricing.parsing import (
    apply_ordering as _apply_ordering,
)
from api.pricing.parsing import (
    as_float as _as_float,
)
from api.pricing.parsing import (
    as_int as _as_int,
)
from api.pricing.parsing import (
    cost_level_from_thresholds as _cost_level_from_thresholds,
)
from api.pricing.parsing import (
    distance_bucket as _distance_bucket,
)
from api.pricing.parsing import (
    dynamic_zip_peer_statistics as _dynamic_zip_peer_statistics,
)
from api.pricing.parsing import (
    geography_candidates as _geography_candidates,
)
from api.pricing.parsing import (
    get_session as _get_session,
)
from api.pricing.parsing import (
    has_ptg2_location_filter as _has_ptg2_location_filter,
)
from api.pricing.parsing import (
    is_boolean_arg_enabled as _is_boolean_arg_enabled,
)
from api.pricing.parsing import (
    normalize_code as _normalize_code,
)
from api.pricing.parsing import (
    normalize_code_system as _normalize_code_system,
)
from api.pricing.parsing import (
    normalize_order as _normalize_order,
)
from api.pricing.parsing import (
    normalize_provider_payload as _normalize_provider_payload,
)
from api.pricing.parsing import (
    normalize_provider_service_aggregate as _normalize_provider_service_aggregate,
)
from api.pricing.parsing import (
    normalize_query_text as _normalize_query_text,
)
from api.pricing.parsing import (
    normalize_service_payload as _normalize_service_payload,
)
from api.pricing.parsing import (
    normalize_zip5 as _normalize_zip5,
)
from api.pricing.parsing import (
    parse_benchmark_mode as _parse_benchmark_mode,
)
from api.pricing.parsing import (
    parse_float as _parse_float,
)
from api.pricing.parsing import (
    parse_int as _parse_int,
)
from api.pricing.parsing import (
    parse_setting_key as _parse_setting_key,
)
from api.pricing.parsing import (
    parse_specialty_key as _parse_specialty_key,
)
from api.pricing.parsing import (
    parse_zip_radius_miles as _parse_zip_radius_miles,
)
from api.pricing.parsing import (
    ptg2_empty_result_state as _ptg2_empty_result_state,
)
from api.pricing.parsing import (
    raise_unresolved_specialty as _raise_unresolved_specialty,
)
from api.pricing.parsing import (
    release_selection_args_by_name as _release_selection_args_by_name,
)
from api.pricing.parsing import (
    request_value_or_none as _request_value_or_none,
)
from api.pricing.parsing import (
    row_to_dict as _row_to_dict,
)
from api.pricing.parsing import (
    trim_charge_rows_log_iqr as _trim_charge_rows_log_iqr,
)
from api.pricing.parsing import (
    validated_plan_release_id as _validated_plan_release_id,
)
from api.pricing.procedure_cost_level import ProcedureCostLevelDeps, execute_procedure_cost_level
from api.pricing.provider_scores import ProviderScoreDeps, execute_pricing_provider_score
from api.pricing.providers_by_procedure import (
    ProcedureSearchDeps,
    ProcedureSearchInput,
    execute_providers_by_procedure,
)
from api.pricing.responses import (
    json_response as _json_response,
)
from api.pricing_response_aliases import (
    _add_legacy_provider_totals as _add_legacy_provider_totals,
)
from api.pricing_response_aliases import (
    _coalesce_value,
    _normalize_prescription_payload,
    _normalize_prescription_provider_aggregate,
)
from api.provider_demographic_filters import normalize_provider_sex_code
from api.provider_detail_sql import (
    any_bigint_filter,
    any_string_filter,
    build_external_rx_crosswalk_query,
    build_provider_cost_profiles_query,
    build_provider_geography_clauses,
)
from api.provider_group_plan_network_read import group_plan_arguments
from api.provider_quality_scoring import (
    LiveScoreRequest,
    ObservedQualityRequest,
    PeerCandidateQuery,
    PrecomputedEstimateRequest,
    _is_missing_schema_object_error,
    _is_operational_db_error,
    _optional_query_savepoint,
    collect_peer_target_candidates_v3,
    load_precomputed_estimated_mode_v3,
    load_provider_quality_observed_v3,
    score_live_candidates_v3,
)
from api.provider_quality_scoring import min_peer_n_for_scope as _min_peer_n_for_scope
from api.provider_quality_scoring_v41 import normalize_qpp_score_payload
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
from api.provider_quality_values import as_bool as _as_bool
from api.provider_quality_values import empty_domain_payload as _empty_domain_payload
from api.provider_quality_values import estimated_benchmark_modes_for_profile as _estimated_benchmark_modes_for_profile
from api.provider_quality_values import (
    estimated_quality_cohort_context,
    format_live_variant_payload,
    is_generic_procedure_bucket,
)
from api.provider_quality_values import (
    is_live_mode_payload_available as _live_mode_available_helper,
)
from api.provider_quality_values import is_value_match_or_generic as _is_value_match_or_generic
from api.provider_quality_values import normalize_cohort_level as _normalize_cohort_level
from api.provider_quality_values import normalize_peer_geography_scope as _normalize_peer_geography_scope
from api.provider_quality_values import (
    provider_quality_unavailable_reasons as _quality_unavailable_reasons_helper,
)
from api.provider_quality_values import quality_peer_target_query_variants as _quality_peer_target_query_variants
from api.provider_service_code_coverage import add_provider_service_summary
from api.provider_service_scope import (
    _canonical_network_procedure_clause,
    _canonical_procedure_locations,
    _canonical_procedure_zip_anchor,
    _reject_resolver_only_procedure_search_params,
)
from api.provider_specialty_filters import (
    ORTHOPAEDIC_SURGERY_TAXONOMY_CODES,
    PRIMARY_CARE_TAXONOMY_CODES,
    DynamicSpecialtyResolutionError,
    provider_specialty_taxonomy_exists_sql,
    resolve_provider_specialty_filter,
    resolve_ptg_provider_specialty_filter,
)
from api.ptg2_address_policy import (
    PTG2_UNIFIED_ADDRESS_COLUMNS,
    PTG_NO_DISPLAY_ADDRESS_FIELDS,
    address_display_rank_sql,
    postal_box_address_sql,
)
from api.ptg2_audit_occurrences import audit_occurrences_payload
from api.ptg2_candidate_audit import (
    PTG2_CANDIDATE_AUDIT_HEADER,
    attach_candidate_audit_access,
    candidate_audit_access_from_verified_request,
)
from api.ptg2_candidate_audit_batch import (
    audit_candidate_source_witness_batch,
)
from api.ptg2_candidate_audit_capacity import (
    PTG2_CANDIDATE_AUDIT_DEFAULT_PROCESS_BYTES,
    PTG2_CANDIDATE_AUDIT_PARTITION_MAX_RETAINED_DECODED_BYTES,
    CandidateAuditProcessAdmission,
    CandidateAuditProcessAdmissionError,
    CandidateAuditProcessConfigurationError,
)
from api.ptg2_candidate_audit_partition import audit_candidate_partition
from api.ptg2_capacity_evidence import begin_capacity_evidence
from api.ptg2_code_filters import INFERRED_PROVIDER_TAXONOMY_RULES
from api.ptg2_geo_policy import (
    is_provider_address_geo_capability_available,
    provider_address_geo_references,
    provider_address_location_filter_sql,
)
from api.ptg2_online_work import (
    PTG2OnlineWorkBudgetExceeded as PTG2OnlineWorkBudgetExceeded,
)
from api.ptg2_response import _normalize_filter_string_list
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
    _is_unified_address_table,
    _provider_taxonomy_summary_lateral_sql,
    _ptg2_address_serving_table,
    _ptg2_address_zip5_sql,
    _ptg2_geo_assured_address_sql,
    _ptg2_geo_distance_miles_sql,
    _ptg2_geo_dwithin_sql,
    _ptg2_npi_scope_table,
    _ptg2_provider_name_sql,
    normalize_ptg2_mode,
    search_current_ptg2_index,
    search_ptg2_provider_procedures,
)
from api.ptg2_serving_utils import ein_plan_id_variants
from api.ptg2_shared_blocks import (
    PTG2SharedBlockError,
    shared_block_read_once_scope,
)
from api.ptg2_snapshot import current_network_snapshots_for_plan, current_source_snapshot_id_for_plan
from api.ptg2_tables import snapshot_serving_tables
from api.reader_metadata_cache import (
    PeerTargetCacheContext,
    clear_reader_metadata_cache,
    has_v3_precomputed_estimates_cached,
    is_peer_target_ready,
    is_table_available_cached,
    load_table_columns_cached,
)
from api.reference_family_reads import _query_catalog_neighbors, claims_dictionary_tables
from api.signed_request_reader import is_owned_reader
from db.connection import db, gather_reader_calls
from db.models import (
    DoctorClinicianAddress,
    EntityAddressUnified,
    GeoZipLookup,
    NPIAddress,
    NPIData,
    NPIDataTaxonomy,
    NUCCTaxonomy,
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
from db.prescription_autocomplete_rollup_sql import (
    prescription_autocomplete_source_fingerprint_sql,
)
from db.procedure_taxonomy_signal_sql import (
    TAXONOMY_SERVING_VIEW,
    procedure_taxonomy_publication_schema,
)
from process.provider_quality_parts.scoring_math import (
    cost_level_from_rr,
    estimated_confidence_v3,
    evaluate_tier_v3,
    logistic_score_from_rr,
    resolve_configured_model_version,
    sanitize_svi_score,
)
from process.ptg_parts.allowed_amounts import PTG2_ALLOWED_AMOUNT_CONTRACT
from process.ptg_parts.ptg2_candidate_audit_batch_contract import (
    PTG2_AUDIT_BATCH_RESPONSE_CONTRACT,
    matched_audit_batch_digest,
    parse_audit_batch_request,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError
from process.ptg_parts.ptg2_partitioned_candidate_audit_contract import (
    PTG2_PARTITIONED_CANDIDATE_AUDIT_MAX_REQUEST_BYTES,
    PTG2_PARTITIONED_CANDIDATE_AUDIT_REQUEST_CONTRACT,
    build_partitioned_candidate_audit_result,
    parse_partitioned_candidate_audit_request,
)

blueprint = Blueprint("pricing", url_prefix="/pricing", version=1)
logger = logging.getLogger(__name__)
_parse_bool = _is_boolean_arg_enabled
_cost_level_from_percentile = _pricing_parsing.cost_level_from_percentile
_has_no_ptg2_priced_items = _pricing_parsing.has_no_ptg2_priced_items
_is_broad_office_visit_cpt = _pricing_parsing.is_broad_office_visit_cpt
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

QUALITY_SCORE_TABLE_NAME = "pricing_provider_quality_score"
QUALITY_DOMAIN_TABLE_NAME = "pricing_provider_quality_domain"
QUALITY_FEATURE_TABLE_NAME = "pricing_provider_quality_feature"
PROCEDURE_TAXONOMY_SIGNAL_TABLE_NAME = "procedure_taxonomy_signal"
QUALITY_PEER_TARGET_TABLE_NAME = "pricing_provider_quality_peer_target"
QUALITY_QPP_TABLE_NAME = "pricing_qpp_provider"
QUALITY_SVI_TABLE_NAME = "pricing_svi_zcta"


_PROCEDURE_AUTOCOMPLETE_STOPWORDS = frozenset({"a", "an", "the", "of", "for", "to"})
RX_EXTERNAL_CODE_PRIORITY = ("NDC", "RXNORM")
MAX_CODE_EXPANSION_HOPS = 4
PROVIDER_QUALITY_MODEL_VERSION = resolve_configured_model_version()
PROVIDER_QUALITY_MIN_ZIP_PEER_N = max(int(os.getenv("HLTHPRT_PROVIDER_QUALITY_ZIP_MIN_PEER_N", "30")), 1)
PROVIDER_QUALITY_MIN_STATE_PEER_N = 30
PROVIDER_QUALITY_MIN_NATIONAL_PEER_N = 100
PROVIDER_QUALITY_SHRINKAGE_ALPHA = 100.0
PROVIDER_QUALITY_DEFAULT_SVI = 0.5
PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS = 20
PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES = 100
PROCEDURE_TAXONOMY_MEDIUM_NPI_SHARE = 0.35
PROCEDURE_TAXONOMY_HIGH_NPI_SHARE = 0.60
PROCEDURE_TAXONOMY_HARD_FILTER_REQUIRES_ALLOW = True
PROCEDURE_TAXONOMY_OFFICE_EM_CODES = frozenset(str(code) for code in range(99201, 99216))
PROCEDURE_TAXONOMY_KNOWN_YOUNG_SKEW_CODES = frozenset({"29888"})
PROCEDURE_TAXONOMY_PRIMARY_CARE_INTENT_TERMS = frozenset(
    {
        "annual",
        "checkup",
        "cold",
        "cough",
        "family",
        "flu",
        "pcp",
        "physical",
        "primary",
        "primary care",
        "routine",
        "sinus",
        "strep",
        "uti",
        "wellness",
    }
)
PROCEDURE_TAXONOMY_ORTHOPAEDIC_INTENT_TERMS = frozenset(
    {
        "acl",
        "knee",
        "ligament",
        "orthopedic",
        "orthopaedic",
        "ortho",
        "sports",
    }
)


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
    clear_reader_metadata_cache()


_ZIP_RADIUS_ROWS_CACHE_TTL_SECONDS = 86400.0
_ZIP_RADIUS_ROWS_CACHE_MAX_KEYS = 2048
_ZIP_RADIUS_ROWS_CACHE: OrderedDict[
    tuple[str, float, str, int],
    tuple[float, tuple[dict[str, Any], ...]],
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


def _distance_miles_expression(anchor_lat: float, anchor_long: float):
    return 69.0 * func.sqrt(
        func.pow(geo_zip_table.c.latitude - anchor_lat, 2)
        + func.pow(
            (geo_zip_table.c.longitude - anchor_long)
            * func.cos(func.radians((geo_zip_table.c.latitude + anchor_lat) / 2.0)),
            2,
        )
    )


def _zip_radius_cache_key(
    *,
    zip5: str,
    radius_miles: float,
    state_filter: str | None,
    limit: int,
) -> tuple[str, float, str, int]:
    return (
        zip5,
        round(max(float(radius_miles), 0.0), 3),
        str(state_filter or "").strip().upper(),
        max(int(limit), 1),
    )


def _zip_radius_rows_cache_get(key: tuple[str, float, str, int]) -> list[dict[str, Any]] | None:
    if _ZIP_RADIUS_ROWS_CACHE_TTL_SECONDS <= 0 or _ZIP_RADIUS_ROWS_CACHE_MAX_KEYS <= 0:
        return None
    cached = _ZIP_RADIUS_ROWS_CACHE.get(key)
    if cached is None:
        return None
    cached_at, cached_rows = cached
    if (time.monotonic() - cached_at) > _ZIP_RADIUS_ROWS_CACHE_TTL_SECONDS:
        _ZIP_RADIUS_ROWS_CACHE.pop(key, None)
        return None
    _ZIP_RADIUS_ROWS_CACHE.move_to_end(key)
    return [dict(row) for row in cached_rows]


def _zip_radius_rows_cache_put(key: tuple[str, float, str, int], rows: list[dict[str, Any]]) -> None:
    if _ZIP_RADIUS_ROWS_CACHE_TTL_SECONDS <= 0 or _ZIP_RADIUS_ROWS_CACHE_MAX_KEYS <= 0:
        return
    _ZIP_RADIUS_ROWS_CACHE[key] = (time.monotonic(), tuple(dict(row) for row in rows))
    _ZIP_RADIUS_ROWS_CACHE.move_to_end(key)
    while len(_ZIP_RADIUS_ROWS_CACHE) > _ZIP_RADIUS_ROWS_CACHE_MAX_KEYS:
        _ZIP_RADIUS_ROWS_CACHE.popitem(last=False)


async def _lookup_zip_context(session, zip5: str | None) -> dict[str, Any] | None:
    normalized_zip = _normalize_zip5(zip5)
    if not normalized_zip:
        return None
    lookup_result = await session.execute(
        select(
            geo_zip_table.c.zip_code.label("zip5"),
            geo_zip_table.c.state.label("state"),
            geo_zip_table.c.city_lower.label("city_lower"),
            geo_zip_table.c.latitude.label("latitude"),
            geo_zip_table.c.longitude.label("longitude"),
        )
        .where(geo_zip_table.c.zip_code == normalized_zip)
        .limit(1),
    )
    row = lookup_result.first()
    if row is None:
        return None
    payload = _row_to_dict(row)
    payload["zip5"] = _normalize_zip5(payload.get("zip5")) or normalized_zip
    payload["state"] = str(payload.get("state") or "").strip().upper() or None
    payload["city_lower"] = str(payload.get("city_lower") or "").strip().lower() or None
    payload["latitude"] = _as_float(payload.get("latitude"))
    payload["longitude"] = _as_float(payload.get("longitude"))
    return payload


def _zip_radius_entries(query_result, normalized_zip, state_filter, anchor):
    """Shape ordered ZIP rows, retaining the requested anchor when it is absent."""
    radius_zip_entries: list[dict[str, Any]] = []
    seen_zip_codes: set[str] = set()
    for zip_query_row in query_result:
        zip_record = _row_to_dict(zip_query_row)
        candidate_zip = _normalize_zip5(zip_record.get("zip5"))
        if candidate_zip is None or candidate_zip in seen_zip_codes:
            continue
        seen_zip_codes.add(candidate_zip)
        radius_zip_entries.append(
            {
                "zip5": candidate_zip,
                "state": str(zip_record.get("state") or "").strip().upper() or None,
                "city_lower": str(zip_record.get("city_lower") or "").strip().lower() or None,
                "distance_miles": _as_float(zip_record.get("distance_miles")),
                "is_anchor": candidate_zip == normalized_zip,
            }
        )
    if normalized_zip not in seen_zip_codes:
        radius_zip_entries.insert(
            0,
            {
                "zip5": normalized_zip,
                "state": state_filter,
                "city_lower": anchor.get("city_lower"),
                "distance_miles": 0.0,
                "is_anchor": True,
            },
        )
    return radius_zip_entries


async def _query_zip_radius_rows(
    session,
    *,
    normalized_zip: str,
    radius_miles: float,
    state_filter: str | None,
    anchor: dict[str, Any],
    limit: int,
) -> list[dict[str, Any]]:
    """Read distance-ordered ZIPs without dropping the requested anchor."""
    distance_expr = _distance_miles_expression(
        _as_float(anchor.get("latitude")), _as_float(anchor.get("longitude"))
    ).label("distance_miles")
    filters = [
        geo_zip_table.c.latitude.isnot(None),
        geo_zip_table.c.longitude.isnot(None),
        distance_expr <= max(radius_miles, 0.0),
    ]
    if state_filter:
        filters.append(geo_zip_table.c.state == state_filter)
    query_result = await session.execute(
        select(
            geo_zip_table.c.zip_code.label("zip5"),
            geo_zip_table.c.state.label("state"),
            geo_zip_table.c.city_lower.label("city_lower"),
            distance_expr,
        )
        .where(and_(*filters))
        .order_by(distance_expr.asc(), geo_zip_table.c.zip_code.asc())
        .limit(limit),
    )
    return _zip_radius_entries(query_result, normalized_zip, state_filter, anchor)


async def _uncached_zip_radius_rows(
    session,
    *,
    normalized_zip: str,
    radius_miles: float,
    state_hint_normalized: str | None,
    anchor_context: dict[str, Any] | None,
    limit: int,
) -> list[dict[str, Any]]:
    anchor = (
        anchor_context
        if anchor_context is not None and _normalize_zip5(anchor_context.get("zip5")) == normalized_zip
        else None
    )
    if anchor is None:
        anchor = await _lookup_zip_context(session, normalized_zip)
    if anchor is None:
        return [
            {
                "zip5": normalized_zip,
                "state": state_hint_normalized,
                "city_lower": None,
                "distance_miles": 0.0,
                "is_anchor": True,
            }
        ]
    anchor_lat = _as_float(anchor.get("latitude"))
    anchor_long = _as_float(anchor.get("longitude"))
    anchor_state = str(anchor.get("state") or "").strip().upper() or None
    state_filter = state_hint_normalized or anchor_state
    if anchor_lat is None or anchor_long is None:
        return [
            {
                "zip5": normalized_zip,
                "state": state_filter,
                "city_lower": anchor.get("city_lower"),
                "distance_miles": 0.0,
                "is_anchor": True,
            }
        ]
    return await _query_zip_radius_rows(
        session,
        normalized_zip=normalized_zip,
        radius_miles=radius_miles,
        state_filter=state_filter,
        anchor=anchor,
        limit=limit,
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
    """Return ZIP codes within the requested radius, using cached anchor data when available."""
    normalized_zip = _normalize_zip5(zip5)
    if not normalized_zip:
        return []
    state_hint_normalized = str(state_hint or "").strip().upper() or None
    cache_key = None
    cached_radius_entries = None
    if anchor_context is None:
        cache_key = _zip_radius_cache_key(
            zip5=normalized_zip,
            radius_miles=radius_miles,
            state_filter=state_hint_normalized,
            limit=limit,
        )
        cached_radius_entries = _zip_radius_rows_cache_get(cache_key)
    if cached_radius_entries is not None:
        return cached_radius_entries
    radius_zip_entries = await _uncached_zip_radius_rows(
        session,
        normalized_zip=normalized_zip,
        radius_miles=radius_miles,
        state_hint_normalized=state_hint_normalized,
        anchor_context=anchor_context,
        limit=limit,
    )
    if cache_key is not None:
        _zip_radius_rows_cache_put(cache_key, radius_zip_entries)
    return radius_zip_entries


async def _resolve_ptg_specialty_or_raise(session, args: Mapping[str, Any]):
    try:
        specialty_filter = await resolve_ptg_provider_specialty_filter(session, args)
    except DynamicSpecialtyResolutionError as exc:
        raise InvalidUsage(str(exc)) from exc
    if specialty_filter.unresolved_specialty:
        _raise_unresolved_specialty(specialty_filter)
    return specialty_filter


async def _build_dynamic_zip_peer_stats(
    session,
    *,
    year: int,
    procedure_code: int,
    setting_key: str,
    specialty_candidates: list[str],
    zip_candidates: list[str],
) -> tuple[dict[str, Any], str] | None:
    """Build trimmed ZIP-based peer charge statistics for a procedure cohort."""
    if not zip_candidates:
        return None

    for specialty_candidate in specialty_candidates:
        filters = [
            provider_procedure_cost_profile_table.c.year == year,
            provider_procedure_cost_profile_table.c.procedure_code == procedure_code,
            provider_procedure_cost_profile_table.c.setting_key == setting_key,
            provider_procedure_cost_profile_table.c.geography_scope == "zip5",
            any_string_filter(
                provider_procedure_cost_profile_table.c.geography_value, zip_candidates, "geography_value"
            ),
            provider_procedure_cost_profile_table.c.claim_count >= PROCEDURE_COST_DYNAMIC_MIN_PEER_CLAIMS,
            provider_procedure_cost_profile_table.c.avg_submitted_charge > 0,
        ]
        if specialty_candidate != "__all__":
            filters.append(provider_procedure_cost_profile_table.c.specialty_key == specialty_candidate)

        candidate_result = await session.execute(
            select(
                provider_procedure_cost_profile_table.c.npi,
                provider_procedure_cost_profile_table.c.claim_count,
                provider_procedure_cost_profile_table.c.avg_submitted_charge,
                provider_procedure_cost_profile_table.c.geography_value,
            ).where(and_(*filters)),
        )
        candidate_rows = [_row_to_dict(cost_profile_row) for cost_profile_row in candidate_result]
        if len(candidate_rows) < PROCEDURE_COST_DYNAMIC_MIN_PEER_PROVIDERS:
            continue

        trimmed_rows = _trim_charge_rows_log_iqr(
            candidate_rows,
            iqr_factor=PROCEDURE_COST_DYNAMIC_IQR_FACTOR,
        )
        if len(trimmed_rows) < PROCEDURE_COST_DYNAMIC_MIN_PEER_PROVIDERS:
            continue

        peer_statistics_by_metric = _dynamic_zip_peer_statistics(
            trimmed_rows,
            specialty_candidate,
            PROCEDURE_COST_DYNAMIC_MIN_PEER_PROVIDERS,
        )
        if peer_statistics_by_metric is None:
            continue
        return peer_statistics_by_metric, specialty_candidate
    return None


_ProviderCostPeerKey = tuple[int, int, str, str, str, str]


def _provider_cost_geography_scope(
    provider_service_rows: list[dict[str, Any]],
    fallback_state: str | None,
    fallback_city: str | None,
    fallback_zip5: str | None,
) -> tuple[dict[int, list[tuple[str, str]]], dict[str, set[str]]]:
    """Collect valid provider NPIs and their ordered geography fallbacks."""
    geography_candidates_by_npi: dict[int, list[tuple[str, str]]] = {}
    geography_values_by_scope: dict[str, set[str]] = {"national": {"US"}}
    for provider_service_row in provider_service_rows:
        npi_raw = provider_service_row.get("npi")
        if npi_raw is None:
            continue
        try:
            npi = int(str(npi_raw).strip())
        except TypeError, ValueError:
            continue
        if npi <= 0:
            continue

        state = str(provider_service_row.get("state") or fallback_state or "").strip().upper()
        city = str(provider_service_row.get("city") or fallback_city or "").strip().lower()
        zip5 = str(provider_service_row.get("zip5") or fallback_zip5 or "").strip()
        geography_candidates = _geography_candidates(state_raw=state, city_raw=city, zip5_raw=zip5)
        if not geography_candidates:
            continue

        geography_candidates_by_npi[npi] = geography_candidates
        for geography_scope, geography_value in geography_candidates:
            geography_values_by_scope.setdefault(geography_scope, set()).add(geography_value)
    return geography_candidates_by_npi, geography_values_by_scope


def _provider_cost_geography_clauses(
    geography_values_by_scope: Mapping[str, set[str]],
) -> list[Any]:
    """Build the bounded profile-geography predicates."""
    return build_provider_geography_clauses(provider_procedure_cost_profile_table, geography_values_by_scope)


async def _load_provider_cost_profiles(
    session,
    *,
    year: int,
    internal_codes: list[int],
    geography_candidates_by_npi: Mapping[int, list[tuple[str, str]]],
    geography_clauses: list[Any],
) -> list[dict[str, Any]]:
    """Load provider profiles admitted by the requested geography scope."""
    profile_result = await session.execute(
        build_provider_cost_profiles_query(
            provider_procedure_cost_profile_table,
            year=year,
            npis=sorted(geography_candidates_by_npi.keys()),
            internal_codes=internal_codes,
            geography_clauses=geography_clauses,
        ),
    )
    return [_row_to_dict(profile_row) for profile_row in profile_result]


def _select_provider_cost_profiles(
    profile_rows: list[dict[str, Any]],
    geography_candidates_by_npi: Mapping[int, list[tuple[str, str]]],
) -> dict[int, dict[str, Any]]:
    """Select the most specific, best-supported profile for each provider."""
    profiles_by_npi_and_geo: dict[tuple[int, str, str], list[dict[str, Any]]] = {}
    for profile_row in profile_rows:
        npi_raw = profile_row.get("npi")
        if npi_raw is None:
            continue
        try:
            npi = int(npi_raw)
        except TypeError, ValueError:
            continue
        geography_scope = str(profile_row.get("geography_scope") or "").strip()
        geography_value = str(profile_row.get("geography_value") or "").strip()
        if not geography_scope or not geography_value:
            continue
        profiles_by_npi_and_geo.setdefault((npi, geography_scope, geography_value), []).append(profile_row)

    selected_profile_by_npi: dict[int, dict[str, Any]] = {}
    for npi, geography_candidates in geography_candidates_by_npi.items():
        selected: dict[str, Any] | None = None
        for geography_scope, geography_value in geography_candidates:
            candidates_for_geo = profiles_by_npi_and_geo.get((npi, geography_scope, geography_value), [])
            if not candidates_for_geo:
                continue
            selected = max(
                candidates_for_geo,
                key=lambda payload: (
                    _as_float(payload.get("claim_count")) or 0.0,
                    _as_float(payload.get("avg_submitted_charge")) or 0.0,
                ),
            )
            break
        if selected is not None:
            selected_profile_by_npi[npi] = selected
    return selected_profile_by_npi


def _provider_cost_peer_key(
    profile: Mapping[str, Any],
    *,
    default_setting_key: str = "all",
) -> _ProviderCostPeerKey | None:
    """Normalize one profile or peer row into its lookup key."""
    geography_scope = str(profile.get("geography_scope") or "").strip()
    geography_value = str(profile.get("geography_value") or "").strip()
    if not geography_scope or not geography_value:
        return None
    try:
        procedure_code = int(profile.get("procedure_code"))
        profile_year = int(profile.get("year"))
    except TypeError, ValueError:
        return None
    normalized_specialty = str(profile.get("specialty_key") or "").strip().lower()
    setting_key = str(profile.get("setting_key") or "").strip().lower() or default_setting_key
    return (
        procedure_code,
        profile_year,
        geography_scope,
        geography_value,
        normalized_specialty,
        setting_key,
    )


def _collect_provider_cost_peer_keys(
    selected_profile_by_npi: Mapping[int, dict[str, Any]],
) -> set[_ProviderCostPeerKey]:
    """Return specialty-specific and all-specialty peer lookup keys."""
    peer_key_candidates: set[_ProviderCostPeerKey] = set()
    for profile in selected_profile_by_npi.values():
        peer_key = _provider_cost_peer_key(profile)
        if peer_key is None:
            continue
        if peer_key[4]:
            peer_key_candidates.add(peer_key)
        peer_key_candidates.add((*peer_key[:4], "__all__", peer_key[5]))
    return peer_key_candidates


async def _load_provider_cost_peers(session, peer_key_candidates: set[_ProviderCostPeerKey]) -> list[dict[str, Any]]:
    """Load peer thresholds for the selected provider profiles."""
    peer_clauses = [
        and_(
            procedure_peer_stats_table.c.procedure_code == procedure_code,
            procedure_peer_stats_table.c.year == profile_year,
            procedure_peer_stats_table.c.geography_scope == geography_scope,
            procedure_peer_stats_table.c.geography_value == geography_value,
            procedure_peer_stats_table.c.specialty_key == peer_specialty,
            procedure_peer_stats_table.c.setting_key == setting_key,
        )
        for (
            procedure_code,
            profile_year,
            geography_scope,
            geography_value,
            peer_specialty,
            setting_key,
        ) in peer_key_candidates
    ]
    peer_result = await session.execute(select(procedure_peer_stats_table).where(or_(*peer_clauses)))
    return [_row_to_dict(peer_stats_row) for peer_stats_row in peer_result]


def _provider_cost_peers_by_key(
    peer_rows: list[dict[str, Any]],
) -> dict[_ProviderCostPeerKey, dict[str, Any]]:
    """Index valid peer rows by their normalized lookup key."""
    peers_by_key: dict[_ProviderCostPeerKey, dict[str, Any]] = {}
    for peer_stats_row in peer_rows:
        peer_key = _provider_cost_peer_key(peer_stats_row, default_setting_key="")
        if peer_key is not None:
            peers_by_key[peer_key] = peer_stats_row
    return peers_by_key


def _apply_provider_service_cost_indices(
    provider_service_rows: list[dict[str, Any]],
    selected_profile_by_npi: Mapping[int, dict[str, Any]],
    peers_by_key: Mapping[_ProviderCostPeerKey, dict[str, Any]],
) -> None:
    """Apply peer-derived cost levels to provider service response rows."""
    for provider_service_row in provider_service_rows:
        npi_raw = provider_service_row.get("npi")
        if npi_raw is None:
            continue
        try:
            npi = int(str(npi_raw).strip())
        except TypeError, ValueError:
            continue

        profile = selected_profile_by_npi.get(npi)
        if profile is None:
            continue
        peer_key = _provider_cost_peer_key(profile)
        if peer_key is None:
            continue
        peer_row = peers_by_key.get(peer_key)
        if peer_row is None:
            peer_row = peers_by_key.get((*peer_key[:4], "__all__", peer_key[5]))
        if peer_row is None:
            continue

        estimated_cost_level = _cost_level_from_thresholds(
            _as_float(profile.get("avg_submitted_charge")),
            _as_float(peer_row.get("p20")),
            _as_float(peer_row.get("p40")),
            _as_float(peer_row.get("p60")),
            _as_float(peer_row.get("p80")),
        )
        if estimated_cost_level is None:
            continue
        provider_service_row["cost_index"] = estimated_cost_level
        provider_service_row["estimated_cost_level"] = estimated_cost_level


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
    """Populate provider service rows with peer-derived cost indices when available."""
    if not provider_service_rows or not internal_codes:
        return
    if not await _is_table_available(session, provider_procedure_cost_profile_table.name):
        return
    if not await _is_table_available(session, procedure_peer_stats_table.name):
        return
    geography_scope = _provider_cost_geography_scope(
        provider_service_rows, fallback_state, fallback_city, fallback_zip5
    )
    geography_candidates_by_npi, geography_values_by_scope = geography_scope
    geography_clauses = _provider_cost_geography_clauses(geography_values_by_scope)
    if not geography_candidates_by_npi or not geography_clauses:
        return
    profile_rows = await _load_provider_cost_profiles(
        session,
        year=year,
        internal_codes=internal_codes,
        geography_candidates_by_npi=geography_candidates_by_npi,
        geography_clauses=geography_clauses,
    )
    selected_profile_by_npi = _select_provider_cost_profiles(profile_rows, geography_candidates_by_npi)
    peer_key_candidates = _collect_provider_cost_peer_keys(selected_profile_by_npi)
    if not peer_key_candidates:
        return
    peer_rows = await _load_provider_cost_peers(session, peer_key_candidates)
    _apply_provider_service_cost_indices(
        provider_service_rows,
        selected_profile_by_npi,
        _provider_cost_peers_by_key(peer_rows),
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


def _normalize_term_key(value: Any) -> str:
    text_value = str(value or "").strip().lower()
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", text_value)).strip()


def _parse_csv_terms(raw: Any) -> list[str]:
    return [item.strip() for item in str(raw or "").split(",") if item.strip()]


def _terminology_item(row: dict[str, Any]) -> dict[str, Any]:
    metadata_raw = row.get("metadata_json")
    metadata = {}
    if metadata_raw:
        try:
            metadata = json.loads(metadata_raw)
        except TypeError, ValueError:
            metadata = {"raw": metadata_raw}
    return {
        "domain": row.get("domain"),
        "term": row.get("synonym"),
        "term_key": row.get("term_key"),
        "term_type": row.get("term_type"),
        "target_system": row.get("target_system"),
        "target_code": row.get("target_code"),
        "target_display": row.get("target_display"),
        "canonical_term": row.get("canonical_term"),
        "is_broad": bool(row.get("is_broad")),
        "confidence": _as_float(row.get("confidence")),
        "source": row.get("source"),
        "source_attribution": row.get("source_attribution"),
        "license_status": row.get("license_status"),
        "metadata": metadata,
    }


async def _is_terminology_available(session) -> bool:
    return await _is_table_available(session, terminology_synonym_table.name)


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
    """Find bounded terminology matches with exact and broad-match controls."""

    term_text = str(term or "").strip()
    term_key = _normalize_term_key(term_text)
    if not term_key or not await _is_terminology_available(session):
        return []

    synonym_lower = func.lower(func.coalesce(terminology_synonym_table.c.synonym, ""))
    target_code_lower = func.lower(func.coalesce(terminology_synonym_table.c.target_code, ""))
    q_like = f"%{term_text.lower()}%"
    key_like = f"%{term_key}%"
    filters = [terminology_synonym_table.c.domain == domain]
    if exact:
        filters.append(terminology_synonym_table.c.term_key == term_key)
    else:
        filters.append(
            or_(
                terminology_synonym_table.c.term_key.like(key_like),
                synonym_lower.like(q_like),
                target_code_lower.like(q_like),
            )
        )
    if target_systems:
        systems = tuple(system.upper() for system in target_systems)
        filters.append(any_string_filter(func.upper(terminology_synonym_table.c.target_system), systems, "systems"))
    if not include_broad:
        filters.append(terminology_synonym_table.c.is_broad.is_(False))

    ranking = case(
        (terminology_synonym_table.c.term_key == term_key, 0),
        (terminology_synonym_table.c.term_key.like(f"{term_key}%"), 1),
        (synonym_lower.like(f"{term_text.lower()}%"), 2),
        else_=3,
    )
    query = (
        select(terminology_synonym_table)
        .where(and_(*filters))
        .order_by(
            ranking.asc(),
            terminology_synonym_table.c.confidence.desc().nullslast(),
            terminology_synonym_table.c.is_broad.asc(),
            terminology_synonym_table.c.synonym.asc(),
            terminology_synonym_table.c.target_system.asc(),
            terminology_synonym_table.c.target_code.asc(),
        )
        .limit(limit)
    )
    terminology_result = await session.execute(query)
    return [_terminology_item(_row_to_dict(terminology_row)) for terminology_row in terminology_result]


_PROCEDURE_AUTOCOMPLETE_TERMINOLOGY_SQL = text(
    f"""
    WITH hits AS MATERIALIZED (
        SELECT t.domain, t.term_key, t.target_system, t.target_code,
               search.search_index
          FROM {terminology_synonym_table.fullname} AS t
          CROSS JOIN jsonb_array_elements_text(CAST(:search_terms AS jsonb))
                     WITH ORDINALITY AS search(search_term, search_index)
         WHERE t.domain = 'procedure'
           AND (CAST(:target_system AS text) IS NULL
                OR upper(t.target_system) = CAST(:target_system AS text))
           AND t.term_key LIKE '%' || search.search_term || '%'
    ),
    mode AS MATERIALIZED (
        SELECT coalesce(bool_or(search_index = 1), false) AS has_full_match
          FROM hits
    ),
    target_scores AS MATERIALIZED (
        SELECT target_system, target_code,
               count(DISTINCT search_index) FILTER (WHERE search_index > 1)
                   AS matched_token_count,
               max(search_index) FILTER (WHERE search_index > 1)
                   AS rightmost_token
          FROM hits
         GROUP BY target_system, target_code
    ),
    chosen_keys AS (
        SELECT DISTINCT ON (h.domain, h.term_key, h.target_system, h.target_code)
               h.domain, h.term_key, h.target_system, h.target_code,
               mode.has_full_match, scores.matched_token_count,
               coalesce(scores.rightmost_token, 0) AS rightmost_token
          FROM hits AS h
          CROSS JOIN mode
          JOIN target_scores AS scores USING (target_system, target_code)
         WHERE (mode.has_full_match AND h.search_index = 1)
            OR (NOT mode.has_full_match AND h.search_index > 1
                AND scores.matched_token_count >= :minimum_token_matches)
         ORDER BY h.domain, h.term_key, h.target_system, h.target_code,
                  h.search_index DESC
    )
    SELECT t.*
      FROM chosen_keys AS chosen
      JOIN {terminology_synonym_table.fullname} AS t
        USING (domain, term_key, target_system, target_code)
     ORDER BY
        CASE WHEN chosen.has_full_match THEN
            CASE
                WHEN t.term_key = :full_term THEN 0
                WHEN t.term_key LIKE :full_term || '%' THEN 1
                WHEN lower(coalesce(t.synonym, '')) LIKE :full_term || '%' THEN 2
                ELSE 3
            END
            ELSE 0
        END,
        CASE WHEN NOT chosen.has_full_match
                  AND t.term_key LIKE 'anesthesia %'
             THEN 1 ELSE 0 END,
        CASE WHEN NOT chosen.has_full_match
             THEN chosen.matched_token_count ELSE 0 END DESC,
        CASE WHEN NOT chosen.has_full_match
             THEN chosen.rightmost_token ELSE 0 END DESC,
        t.confidence DESC NULLS LAST, t.is_broad ASC, t.synonym ASC,
        t.target_system ASC, t.target_code ASC
     LIMIT :limit
    """
)


_PROCEDURE_AUTOCOMPLETE_CATALOG_TEMPLATE = f"""
    WITH matched_source AS MATERIALIZED (
        SELECT p.procedure_code, p.reported_code, p.service_description
          FROM {{procedure_relation}} AS p
         WHERE (CAST(:year AS integer) IS NULL
                OR p.source_year <= CAST(:year AS integer))
           AND (lower(coalesce(nullif(p.service_description, ''),
                               p.reported_code)) LIKE :q_like ESCAPE E'\\\\'
                OR lower(p.reported_code) LIKE :q_like ESCAPE E'\\\\'
                OR p.procedure_code::text LIKE :q_like ESCAPE E'\\\\')
    ),
    source AS MATERIALIZED (
        SELECT matched.procedure_code,
               upper(btrim(matched.reported_code)) AS service_code,
               nullif(btrim(matched.service_description), '') AS service_desc,
               coalesce(nullif(btrim(matched.service_description), ''),
                        upper(btrim(matched.reported_code))) AS display_name
          FROM matched_source AS matched
         WHERE coalesce(btrim(matched.reported_code), '') <> ''
           AND upper(btrim(matched.reported_code)) ~ '^[A-Z0-9]{{5}}$'
           AND upper(btrim(matched.reported_code)) ~ '[0-9]'
    ),
    derived AS (
        SELECT src.display_name, src.service_desc,
               catalog.target_system, catalog.target_code
          FROM source AS src
          CROSS JOIN LATERAL (
              VALUES
                  (
                      CASE
                          WHEN src.service_code ~ '^[0-9]{{5}}$' THEN 'CPT'
                          WHEN src.service_code ~ '^D[0-9]{{4}}$' THEN 'CDT'
                          ELSE 'HCPCS'
                      END::text,
                      src.service_code::text
                  ),
                  ('{INTERNAL_CODE_SYSTEM}'::text, src.procedure_code::text),
                  (
                      'HCPCS'::text,
                      CASE
                          WHEN src.service_code ~ '^[0-9]{{5}}$'
                            OR src.service_code ~ '^D[0-9]{{4}}$'
                          THEN src.service_code::text
                      END
                  )
          ) AS catalog(target_system, target_code)
         WHERE catalog.target_code IS NOT NULL
    )
    SELECT target_system AS code_system, target_code AS code,
           display_name, service_desc AS short_description,
           'cms_physician_provider_service'::text AS source
      FROM derived
     WHERE (CAST(:target_system AS text) IS NULL
            OR target_system = CAST(:target_system AS text))
       AND (lower(display_name) LIKE :q_like ESCAPE E'\\\\'
            OR lower(target_code) LIKE :q_like ESCAPE E'\\\\')
     ORDER BY
        CASE
            WHEN lower(display_name) LIKE :q_prefix ESCAPE E'\\\\' THEN 0
            WHEN lower(target_code) LIKE :q_prefix ESCAPE E'\\\\' THEN 2
            ELSE 3
        END,
        display_name ASC NULLS LAST, target_system ASC, target_code ASC
     LIMIT :limit
    """
_PROCEDURE_AUTOCOMPLETE_CATALOG_SQL = text(
    _PROCEDURE_AUTOCOMPLETE_CATALOG_TEMPLATE.replace("{procedure_relation}", procedure_table.fullname)
)


async def _query_procedure_autocomplete_terminology(
    session,
    *,
    search_query: str,
    target_systems: tuple[str, ...] | None,
    full_phrase_only: bool = False,
    limit: int,
) -> list[dict[str, Any]] | None:
    normalized_tokens = _normalize_term_key(search_query).split()
    # shortcut: Three tokens bound latency; add trigram indexes before raising this.
    search_tokens = tuple(
        dict.fromkeys(
            token for token in normalized_tokens if len(token) > 1 and token not in _PROCEDURE_AUTOCOMPLETE_STOPWORDS
        )
    )[-3:]
    full_term = " ".join(normalized_tokens)
    if len(normalized_tokens) < 2 or full_phrase_only:
        return await _query_terminology(
            session,
            domain="procedure",
            term=full_term,
            exact=False,
            target_systems=target_systems,
            include_broad=True,
            limit=limit,
        )
    if not search_tokens:
        return []
    if not await _is_terminology_available(session):
        return None

    terminology_result = await session.execute(
        _PROCEDURE_AUTOCOMPLETE_TERMINOLOGY_SQL,
        {
            "search_terms": json.dumps((full_term, *search_tokens)),
            "full_term": full_term,
            "target_system": target_systems[0] if target_systems else None,
            # One-token OR surfaced unrelated tear-duct matches in dev.
            "minimum_token_matches": min(2, len(search_tokens)),
            "limit": limit,
        },
    )
    return [_terminology_item(_row_to_dict(terminology_row)) for terminology_row in terminology_result]


async def _query_procedure_autocomplete_catalog(
    session,
    *,
    search_query: str,
    target_systems: tuple[str, ...] | None,
    year: int | None,
    limit: int,
) -> list[dict[str, Any]]:
    """Query the live procedure catalog with literal substring semantics."""
    escaped_query = search_query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    catalog_query = _PROCEDURE_AUTOCOMPLETE_CATALOG_SQL
    if getattr(session, "info", {}).get("api_reader_verified") is True:
        catalog_query = text(
            _PROCEDURE_AUTOCOMPLETE_CATALOG_TEMPLATE.replace(
                "{procedure_relation}",
                qualified_relation_sql(PRICING_SCHEMA, PricingProcedure.__tablename__),
            )
        )
    catalog_result = await session.execute(
        catalog_query,
        {
            "q_like": f"%{escaped_query}%",
            "q_prefix": f"{escaped_query}%",
            "target_system": target_systems[0] if target_systems else None,
            "year": year,
            "limit": limit,
        },
    )
    return [_row_to_dict(catalog_row) for catalog_row in catalog_result]


async def _resolve_provider_type_terms(
    session,
    terms: list[str],
) -> dict[str, Any]:
    matches: list[dict[str, Any]] = []
    provider_types: list[str] = []
    seen_provider_types: set[str] = set()
    seen_match_keys: set[tuple[str, str, str]] = set()
    for term in terms:
        terminology_rows = await _query_terminology(
            session,
            domain="provider_type",
            term=term,
            exact=True,
            include_broad=True,
            limit=25,
        )
        for terminology_match in terminology_rows:
            match_key = (
                str(terminology_match.get("target_system") or ""),
                str(terminology_match.get("target_code") or ""),
                str(terminology_match.get("term_key") or ""),
            )
            if match_key not in seen_match_keys:
                seen_match_keys.add(match_key)
                matches.append(terminology_match)
            if str(terminology_match.get("target_system") or "").upper() != "PROVIDER_TYPE":
                if str(terminology_match.get("target_system") or "").upper() != "NUCC":
                    continue
                provider_type = str(
                    terminology_match.get("canonical_term") or terminology_match.get("target_display") or ""
                ).strip()
            else:
                provider_type = str(terminology_match.get("target_code") or "").strip()
            provider_type_key = provider_type.lower()
            if provider_type and provider_type_key not in seen_provider_types:
                seen_provider_types.add(provider_type_key)
                provider_types.append(provider_type)
    return {
        "input_terms": terms,
        "provider_types": provider_types,
        "matches": matches,
        "matched": bool(matches),
    }


def _provider_type_search_terms(args, specialty: str | None) -> list[str]:
    terms: list[str] = []
    for value in (
        specialty,
        args.get("provider_type"),
        args.get("classification"),
        args.get("taxonomy_classification"),
        args.get("taxonomy_specialization"),
        args.get("taxonomy_code"),
    ):
        if value:
            terms.append(str(value).strip())
    terms.extend(_parse_csv_terms(args.get("taxonomy_codes")))
    seen_term_keys: set[str] = set()
    deduped_terms: list[str] = []
    for term in terms:
        key = _normalize_term_key(term)
        if key and key not in seen_term_keys:
            seen_term_keys.add(key)
            deduped_terms.append(term)
    return deduped_terms


async def _provider_type_filter_clause(
    session, args, provider_type_column, specialty: str | None
) -> tuple[Any | None, dict[str, Any] | None]:
    terms = _provider_type_search_terms(args, specialty)
    if not terms:
        return None, None
    resolution = await _resolve_provider_type_terms(session, terms)
    provider_types = resolution.get("provider_types") or []
    if provider_types:
        lowered_provider_types = [
            str(provider_type).strip().lower() for provider_type in provider_types if str(provider_type).strip()
        ]
        return (
            any_string_filter(func.lower(func.trim(provider_type_column)), lowered_provider_types, "provider_types"),
            resolution,
        )
    if specialty:
        return func.lower(provider_type_column).like(f"%{specialty}%"), resolution
    return None, resolution


async def _internal_procedure_codes_from_terminology(session, rows: list[dict[str, Any]]) -> list[int]:
    internal_codes: set[int] = set()
    seen_pairs: set[tuple[str, str]] = set()
    for row in rows[:40]:
        system = str(row.get("target_system") or "").strip().upper()
        code = str(row.get("target_code") or "").strip().upper()
        if not system or not code:
            continue
        pair = (system, code)
        if pair in seen_pairs:
            continue
        seen_pairs.add(pair)
        if system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code):
            internal_codes.add(int(code))
            continue
        try:
            context = await _resolve_code_context(session, system, code, expand_codes=False)
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception:  # pragma: no cover - defensive fallback for migrating code tables
            continue
        internal_codes.update(
            int(value) for value in context.get("internal_codes", []) if INT_PATTERN.fullmatch(str(value))
        )
    return sorted(internal_codes)


def _rx_terminology_candidates(terminology_rows, code_crosswalk_table):
    """Build bounded internal codes and external crosswalk predicates."""
    internal_codes: set[str] = set()
    external_clauses = []
    for terminology_row in terminology_rows[:60]:
        system = str(terminology_row.get("target_system") or "").strip().upper()
        code = str(terminology_row.get("target_code") or "").strip().upper()
        if not system or not code:
            continue
        if system == INTERNAL_RX_CODE_SYSTEM:
            internal_codes.add(code)
        else:
            external_clauses.append(
                and_(
                    func.upper(code_crosswalk_table.c.from_system) == system,
                    func.upper(code_crosswalk_table.c.from_code) == code,
                    func.upper(code_crosswalk_table.c.to_system) == INTERNAL_RX_CODE_SYSTEM,
                )
            )
    return internal_codes, external_clauses


async def _internal_rx_codes_from_terminology(session, rows: list[dict[str, Any]]) -> list[str]:
    code_crosswalk_table = claims_dictionary_tables(session)[1]
    internal_codes, external_clauses = _rx_terminology_candidates(rows, code_crosswalk_table)
    if external_clauses:
        try:
            crosswalk_query = await session.execute(
                select(code_crosswalk_table.c.to_code).where(or_(*external_clauses))
            )
            for crosswalk_row in crosswalk_query:
                internal_code = (
                    str(crosswalk_row[0] if not isinstance(crosswalk_row, dict) else crosswalk_row.get("to_code") or "")
                    .strip()
                    .upper()
                )
                if internal_code:
                    internal_codes.add(internal_code)
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as exc:  # pragma: no cover - defensive fallback for migrating code tables
            logger.debug("Skipping rx terminology crosswalk expansion: %s", exc)
    return sorted(internal_codes)


def _ci_payload(low: Any, high: Any) -> dict[str, float | None]:
    return {
        "low": _as_float(low),
        "high": _as_float(high),
    }


async def _resolve_quality_year(session, requested_year: int | None) -> tuple[int, str]:
    if requested_year is not None:
        return requested_year, "request"
    usable_filter = "score_0_100 IS NOT NULL AND COALESCE(score_method, 'direct') <> 'unavailable'"
    if PRICING_DEFAULT_YEAR is not None:
        resolved_result = await session.execute(
            text(
                f"SELECT COALESCE("
                f"(SELECT CAST(:default_year AS integer) WHERE EXISTS ("
                f"SELECT 1 FROM {PRICING_SCHEMA}.{QUALITY_SCORE_TABLE_NAME} "
                f"WHERE year = :default_year AND {usable_filter} LIMIT 1)),"
                f"(SELECT MAX(year)::int FROM {PRICING_SCHEMA}.{QUALITY_SCORE_TABLE_NAME} WHERE {usable_filter})"
                f")"
            ),
            {"default_year": PRICING_DEFAULT_YEAR},
        )
        resolved_year = resolved_result.scalar()
        if resolved_year is None or int(resolved_year) == PRICING_DEFAULT_YEAR:
            return PRICING_DEFAULT_YEAR, "env"
        return int(resolved_year), "env_fallback_max"
    max_year_result = await session.execute(
        text(f"SELECT MAX(year) FROM {PRICING_SCHEMA}.{QUALITY_SCORE_TABLE_NAME} WHERE {usable_filter}")
    )
    year = max_year_result.scalar()
    if year is None:
        raise sanic.exceptions.NotFound("No provider quality score data available")
    return int(year), "data_max"


async def _resolve_quality_benchmark_mode(
    session,
    year: int,
    requested_mode: str | None,
) -> tuple[str, str]:
    if requested_mode in QUALITY_BENCHMARK_MODE_ORDER:
        return requested_mode, "request"
    usable_filter = "score_0_100 IS NOT NULL AND COALESCE(score_method, 'direct') <> 'unavailable'"
    mode_query = await session.execute(
        text(
            f"""
            SELECT CASE
                WHEN EXISTS (
                    SELECT 1 FROM {PRICING_SCHEMA}.{QUALITY_SCORE_TABLE_NAME}
                    WHERE year = :year AND benchmark_mode = 'zip' AND {usable_filter} LIMIT 1
                ) THEN 'zip'
                WHEN EXISTS (
                    SELECT 1 FROM {PRICING_SCHEMA}.{QUALITY_SCORE_TABLE_NAME}
                    WHERE year = :year AND benchmark_mode = 'state' AND {usable_filter} LIMIT 1
                ) THEN 'state'
                WHEN EXISTS (
                    SELECT 1 FROM {PRICING_SCHEMA}.{QUALITY_SCORE_TABLE_NAME}
                    WHERE year = :year AND benchmark_mode = 'national' AND {usable_filter} LIMIT 1
                ) THEN 'national'
                ELSE NULL
            END
            """
        ),
        {"year": year},
    )
    resolved_mode = str(mode_query.scalar() or "").strip().lower()
    if resolved_mode in QUALITY_BENCHMARK_MODE_ORDER:
        return resolved_mode, "data_priority"
    return "national", "default"


def _empty_domain_payloads_by_name() -> dict[str, dict[str, Any]]:
    return {
        "appropriateness": _empty_domain_payload(),
        "effectiveness": _empty_domain_payload(),
        "cost": _empty_domain_payload(),
    }


def _build_quality_mode_payload(
    score_data: dict[str, Any],
    domains_payload: dict[str, Any],
    cohort_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    evidence_profile = _build_quality_evidence_profile(score_data, cohort_context)
    quality_mode_payload_by_field = {
        "model_version": str(score_data.get("model_version") or "v2"),
        "benchmark_mode": score_data.get("benchmark_mode"),
        "tier": score_data.get("tier"),
        "borderline_status": _as_bool(score_data.get("borderline_status")),
        "score_0_100": _as_float(score_data.get("score_0_100")),
        "estimated_cost_level": score_data.get("estimated_cost_level"),
        "score_method": score_data.get("score_method"),
        "confidence_0_100": _as_float(score_data.get("confidence_0_100")),
        "confidence_band": score_data.get("confidence_band"),
        "cost_source": score_data.get("cost_source"),
        "data_coverage_0_100": _as_float(score_data.get("data_coverage_0_100")),
        "provider_class": _normalize_provider_class(score_data.get("provider_class")),
        "evidence_profile": evidence_profile,
        "unavailable_reasons": list(score_data.get("unavailable_reasons") or []),
        "overall": {
            "risk_ratio_point": _as_float(score_data.get("risk_ratio_point")),
            "ci_75": _ci_payload(score_data.get("ci75_low"), score_data.get("ci75_high")),
            "ci_90": _ci_payload(score_data.get("ci90_low"), score_data.get("ci90_high")),
        },
        "domains": domains_payload,
        "curation_checks": {
            "low_score_threshold_failed": bool(score_data.get("low_score_threshold_failed")),
            "low_confidence_threshold_failed": bool(score_data.get("low_confidence_threshold_failed")),
            "high_score_threshold_passed": bool(score_data.get("high_score_threshold_passed")),
            "high_confidence_threshold_passed": bool(score_data.get("high_confidence_threshold_passed")),
        },
    }
    if cohort_context is not None:
        quality_mode_payload_by_field["cohort_context"] = cohort_context
    if "clinical_quality" in score_data:
        quality_mode_payload_by_field["clinical_quality"] = score_data["clinical_quality"]
    if "cost_efficiency" in score_data:
        quality_mode_payload_by_field["cost_efficiency"] = score_data["cost_efficiency"]
    return quality_mode_payload_by_field


def _lowercase_keys(payload: dict[str, Any]) -> dict[str, Any]:
    return {str(key).lower(): value for key, value in payload.items()}


def _pick_first_from_lowered(payload_lower: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        value = payload_lower.get(key.lower())
        if value is not None:
            return value
    return None


def _cohort_context_from_score_row(
    score_data: dict[str, Any],
    *,
    computed_live: bool,
    procedure_match_threshold: float | None = None,
) -> dict[str, Any] | None:
    context_raw = score_data.get("cohort_context")
    context_map: dict[str, Any]
    if isinstance(context_raw, dict):
        context_map = dict(context_raw)
    else:
        selected_scope = _normalize_peer_geography_scope(
            score_data.get("cohort_geography_scope") or score_data.get("cohort_geo_scope")
        )
        selected_value = score_data.get("cohort_geography_value") or score_data.get("cohort_geo_value")
        context_map = {
            "selected_geography": score_data.get("selected_geography")
            or _selected_geography_label(selected_scope, selected_value),
            "selected_cohort_level": score_data.get("selected_cohort_level")
            or score_data.get("cohort_level")
            or score_data.get("cohort_tier"),
            "peer_count": score_data.get("peer_count") or score_data.get("cohort_peer_n"),
            "specialty_key": score_data.get("specialty_key")
            or score_data.get("cohort_specialty_key")
            or score_data.get("cohort_specialty"),
            "taxonomy_code": _normalize_generic_taxonomy(
                score_data.get("taxonomy_code")
                or score_data.get("cohort_taxonomy_code")
                or score_data.get("cohort_taxonomy")
            ),
            "procedure_bucket": score_data.get("procedure_bucket") or score_data.get("cohort_procedure_bucket"),
            "procedure_match_threshold": score_data.get("procedure_match_threshold"),
        }
        if not any(context_entry is not None for context_entry in context_map.values()):
            return None

    threshold_value = _as_float(context_map.get("procedure_match_threshold"))
    if threshold_value is None and procedure_match_threshold is not None:
        threshold_value = procedure_match_threshold
    if threshold_value is not None:
        context_map["procedure_match_threshold"] = min(1.0, max(0.0, float(threshold_value)))

    context_map["selected_geography"] = context_map.get("selected_geography")
    context_map["selected_cohort_level"] = _normalize_cohort_level(context_map.get("selected_cohort_level"))
    context_map["peer_count"] = _as_int(context_map.get("peer_count"))
    context_map["specialty_key"] = _parse_specialty_key(context_map.get("specialty_key"))
    taxonomy_code = context_map.get("taxonomy_code")
    context_map["taxonomy_code"] = str(taxonomy_code).strip().upper() if taxonomy_code not in (None, "") else None
    procedure_bucket = context_map.get("procedure_bucket")
    context_map["procedure_bucket"] = (
        None if is_generic_procedure_bucket(str(procedure_bucket or "")) else str(procedure_bucket).strip()
    )
    context_map["computed_live"] = bool(computed_live)
    return context_map


def _normalize_provider_class(raw: Any) -> str | None:
    text = str(raw or "").strip().lower()
    return text or None


def _normalize_generic_taxonomy(raw_value: Any) -> str | None:
    cleaned = str(raw_value or "").strip().upper()
    if cleaned in {"", "ALL", "__ALL__", "UNKNOWN", "NONE", "NULL"}:
        return None
    return cleaned


def _selected_geography_label(scope: str | None, value: Any) -> str | None:
    normalized_scope = _normalize_peer_geography_scope(scope)
    value_text = str(value or "").strip()
    if normalized_scope == "national":
        return "national"
    if normalized_scope in {"zip", "state"} and value_text:
        prefix = f"{normalized_scope}:"
        if value_text.lower().startswith(prefix):
            value_text = value_text[len(prefix) :].strip()
        return f"{normalized_scope}:{value_text}" if value_text else None
    return value_text or None


def _build_quality_evidence_profile(
    score_data: dict[str, Any],
    cohort_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    context = cohort_context if isinstance(cohort_context, dict) else None
    location_source = str(score_data.get("location_source") or "").strip() or None
    cohort_level = _normalize_cohort_level(
        _coalesce_value(
            context.get("selected_cohort_level") if context else None,
            score_data.get("cohort_level"),
            score_data.get("cohort_tier"),
        )
    )
    cohort_size = _as_int(
        _coalesce_value(
            context.get("peer_count") if context else None,
            score_data.get("cohort_peer_n"),
            score_data.get("peer_count"),
        )
    )
    return {
        "has_claims": bool(_as_bool(score_data.get("has_claims"))),
        "has_qpp": bool(_as_bool(score_data.get("has_qpp"))),
        "has_rx": bool(_as_bool(score_data.get("has_rx"))),
        "has_enrollment": bool(_as_bool(score_data.get("has_enrollment"))),
        "has_medicare_claims": bool(_as_bool(score_data.get("has_medicare_claims"))),
        "location_source": location_source,
        "cohort_level": cohort_level,
        "cohort_size": cohort_size,
    }


def _tier_from_quality_summary(
    *,
    risk_ratio_point: float | None,
    ci75_high: float | None,
    ci90_low: float | None,
    ci90_high: float | None = None,
    confidence_0_100: float | None = None,
) -> str | None:
    effective_ci90_high = ci90_high if ci90_high is not None else ci75_high
    tier_summary = evaluate_tier_v3(
        _as_float(risk_ratio_point),
        _as_float(ci90_low),
        _as_float(effective_ci90_high),
        _as_float(confidence_0_100),
    )
    return tier_summary["tier"]


def _estimated_data_coverage_score(profile: dict[str, Any]) -> float:
    score = 10.0
    if profile.get("taxonomy_code"):
        score += 15.0
    if profile.get("specialty_key"):
        score += 10.0
    if profile.get("zip5"):
        score += 10.0
    if profile.get("state_key"):
        score += 5.0
    if _normalize_provider_class(profile.get("provider_class")) not in {None, "unknown"}:
        score += 10.0
    if profile.get("has_enrollment"):
        score += 5.0
    if profile.get("has_medicare_claims"):
        score += 5.0
    if str(profile.get("location_source") or "").strip() not in {"", "unknown"}:
        score += 5.0
    return round(min(score, 60.0), 2)


def _estimated_confidence_score(profile: dict[str, Any], peer_count: int) -> float:
    return estimated_confidence_v3(profile, peer_count)


def _parse_token_list(raw_tokens: Any) -> list[str]:
    if raw_tokens is None:
        return []

    token_values: list[Any] = []
    if isinstance(raw_tokens, (list, tuple, set)):
        token_values = list(raw_tokens)
    elif isinstance(raw_tokens, str):
        raw_text = raw_tokens.strip()
        if not raw_text:
            return []
        parsed_json: Any = None
        if raw_text.startswith("[") and raw_text.endswith("]"):
            try:
                parsed_json = json.loads(raw_text)
            except json.JSONDecodeError:
                parsed_json = None
        if isinstance(parsed_json, list):
            token_values = list(parsed_json)
        else:
            token_values = re.split(r"[,\s|;]+", raw_text)
    else:
        token_values = [raw_tokens]

    normalized_tokens: list[str] = []
    for token_value in token_values:
        token = str(token_value or "").strip().upper()
        if not token:
            continue
        if INT_PATTERN.fullmatch(token):
            normalized_tokens.append(str(int(token)))
        else:
            normalized_tokens.append(token)
    return normalized_tokens


def _split_prefixed_geography(raw_text: str) -> tuple[str | None, str | None]:
    if ":" not in raw_text:
        return None, raw_text or None
    raw_prefix, raw_suffix = raw_text.split(":", 1)
    prefixed_scope = _normalize_peer_geography_scope(raw_prefix)
    if prefixed_scope is None:
        return None, raw_text or None
    return prefixed_scope, (str(raw_suffix or "").strip() or None)


def _infer_geography_scope(value_text: str | None) -> str | None:
    if value_text is None:
        return None
    value_upper = value_text.upper()
    if value_upper in {"US", "USA", "NATIONAL", "ALL", "*"}:
        return "national"
    if len(value_upper) == 2 and value_upper.isalpha():
        return "state"
    if len(value_upper) >= 5 and value_upper[:5].isdigit():
        return "zip"
    return None


def _extract_peer_target_geography(payload_lower: dict[str, Any]) -> tuple[str | None, str | None, str | None]:
    """Normalize peer-target geography scope, stripped value, and display label."""
    selected_text = str(_pick_first_from_lowered(payload_lower, "selected_geography") or "").strip()
    if selected_text:
        selected_scope, selected_val = _split_prefixed_geography(selected_text)
        if selected_scope == "national" or _normalize_peer_geography_scope(selected_text) == "national":
            return "national", "US", "national"
        if selected_scope is not None:
            return selected_scope, selected_val, selected_text

    scope = _normalize_peer_geography_scope(
        _pick_first_from_lowered(
            payload_lower, "geography_scope", "geography_level", "geography_type", "geo_scope", "scope"
        )
    )
    value_text = (
        str(
            _pick_first_from_lowered(
                payload_lower,
                "geography_value",
                "geography_key",
                "geo_value",
                "zip5",
                "zipcode",
                "zip",
                "state_key",
                "state",
            )
            or ""
        ).strip()
        or None
    )
    if value_text is not None:
        prefixed_scope, stripped_value = _split_prefixed_geography(value_text)
        if prefixed_scope == "national":
            return "national", "US", "national"
        if prefixed_scope is not None:
            scope = scope or prefixed_scope
            value_text = stripped_value
    scope = scope or _infer_geography_scope(value_text)
    if scope == "national":
        return "national", "US", "national"
    if scope is None:
        return None, value_text, selected_text or None
    return scope, value_text, selected_text or (f"{scope}:{value_text}" if value_text else None)


def _is_row_geography_match(
    row_scope: str | None,
    row_value: str | None,
    target_scope: str,
    target_value: str,
) -> bool:
    row_scope = _normalize_peer_geography_scope(row_scope)
    row_value_text = str(row_value or "").strip().upper()
    target_value_text = str(target_value or "").strip().upper()
    for prefix in ("ZIP:", "STATE:", "NATIONAL:"):
        if row_value_text.startswith(prefix):
            row_value_text = row_value_text[len(prefix) :].strip()
            break
    for prefix in ("ZIP:", "STATE:", "NATIONAL:"):
        if target_value_text.startswith(prefix):
            target_value_text = target_value_text[len(prefix) :].strip()
            break

    if target_scope == "national":
        if row_scope in {None, "national"}:
            return True
        return row_value_text in {"US", "USA", "NATIONAL", "ALL", "*"}

    if row_scope != target_scope:
        return False
    if not target_value_text:
        return True

    if target_scope == "zip":
        return row_value_text[:5] == target_value_text[:5]
    if target_scope == "state":
        return (
            row_value_text == target_value_text
            or row_value_text.startswith(f"{target_value_text}|")
            or row_value_text.startswith(f"{target_value_text}:")
        )
    return row_value_text == target_value_text


def _procedure_match_ratio(
    payload_lower: dict[str, Any], requested_procedure_codes: set[str]
) -> tuple[float, str | None]:
    """Compute overlap ratio against procedure-coded buckets; generic class buckets never match explicit codes."""
    bucket_raw = _pick_first_from_lowered(
        payload_lower,
        "procedure_bucket",
        "procedure_codes",
        "procedure_code_list",
        "procedure_codes_csv",
        "procedure_code_set",
    )
    bucket_text = str(bucket_raw or "").strip()
    if is_generic_procedure_bucket(bucket_text):
        return (0.0 if requested_procedure_codes else 1.0), None
    bucket_tokens = set(_parse_token_list(bucket_raw))
    bucket_display = bucket_text or None
    if not requested_procedure_codes:
        return 1.0, bucket_display
    if not bucket_tokens:
        return 0.0, bucket_display
    overlap = requested_procedure_codes.intersection(bucket_tokens)
    ratio = len(overlap) / max(len(requested_procedure_codes), 1)
    return ratio, bucket_display


def _peer_count_from_row(payload_lower: dict[str, Any]) -> int:
    peer_count = _pick_first_from_lowered(payload_lower, "peer_count", "peer_n", "peer_size", "n_peers")
    return _as_int(peer_count) or 0


def _cohort_level_rank(cohort_level: str | None) -> int:
    normalized = _normalize_cohort_level(cohort_level) or "L3"
    return int(normalized[-1])


def _peer_target_sort_key(item: dict[str, Any]) -> tuple[int, int, int, float, float]:
    return (
        int(item.get("priority_rank", 99)),
        int(item["geography_rank"]),
        int(item["cohort_rank"]),
        -float(item["peer_count"]),
        -float(item["procedure_match_ratio"]),
    )


def _get_cached_lowercase_payload(row: dict[str, Any]) -> dict[str, Any]:
    cached = row.get("__payload_lower")
    if isinstance(cached, dict):
        return cached
    source = row
    nested_row_data = row.get("row_data")
    if isinstance(nested_row_data, dict):
        source = nested_row_data
    payload_lower = _lowercase_keys(source)
    row["__payload_lower"] = payload_lower
    return payload_lower


def _matched_peer_target_geography(
    payload_lower: dict[str, Any],
    geography_priority: list[tuple[str, str]],
) -> tuple[int, str] | None:
    row_scope, row_value, row_geography_label = _extract_peer_target_geography(payload_lower)
    for index, (target_scope, target_value) in enumerate(geography_priority):
        if _is_row_geography_match(
            row_scope,
            row_value,
            target_scope,
            target_value,
        ):
            selected_geography = row_geography_label or (
                "national" if target_scope == "national" else f"{target_scope}:{target_value}"
            )
            return index, selected_geography
    return None


def _collect_peer_target_candidates(
    peer_target_rows: list[dict[str, Any]],
    *,
    benchmark_mode: str,
    state_key: str | None,
    zip5: str | None,
    specialty_key: str | None,
    taxonomy_code: str | None,
    requested_procedure_codes: set[str],
    provider_class: str | None = None,
) -> list[dict[str, Any]]:
    """Collect quality peer targets matching geography, class, specialty, taxonomy, and peer minimums."""
    return collect_peer_target_candidates_v3(
        peer_target_rows,
        PeerCandidateQuery(
            benchmark_mode=benchmark_mode,
            state_key=state_key,
            zip5=zip5,
            specialty_key=specialty_key,
            taxonomy_code=taxonomy_code,
            requested_procedure_codes=requested_procedure_codes,
            provider_class=provider_class,
        ),
        {
            "get_payload_lower": _get_cached_lowercase_payload,
            "pick_first": _pick_first_from_lowered,
            "matched_geography": _matched_peer_target_geography,
            "extract_geography": _extract_peer_target_geography,
            "procedure_match": _procedure_match_ratio,
            "peer_count": _peer_count_from_row,
            "sort_key": _peer_target_sort_key,
        },
    )


def _variant_scope_inputs_from_mode_payload(
    mode_payload: dict[str, Any] | None,
    *,
    fallback_specialty_key: str | None,
    fallback_taxonomy_code: str | None,
    fallback_procedure_codes: set[str],
) -> tuple[str | None, str | None, set[str]]:
    if not isinstance(mode_payload, dict):
        return fallback_specialty_key, fallback_taxonomy_code, set(fallback_procedure_codes)
    context = mode_payload.get("cohort_context")
    if not isinstance(context, dict):
        return fallback_specialty_key, fallback_taxonomy_code, set(fallback_procedure_codes)

    specialty_key = _parse_specialty_key(context.get("specialty_key")) or fallback_specialty_key
    taxonomy_code = _normalize_generic_taxonomy(context.get("taxonomy_code")) or fallback_taxonomy_code
    procedure_bucket = context.get("procedure_bucket")
    procedure_codes = set(_parse_token_list(procedure_bucket)) or set(fallback_procedure_codes)
    return specialty_key, taxonomy_code, procedure_codes


def _collect_provider_scope_variant_candidates(
    candidates: list[dict[str, Any]],
    *,
    provider_specialty_key: str | None,
    provider_taxonomy_code: str | None,
    provider_procedure_codes: set[str],
    procedure_match_threshold: float = PROCEDURE_MATCH_THRESHOLD_DEFAULT,
    enforce_procedure_threshold: bool = False,
) -> list[dict[str, Any]]:
    filtered_candidates: list[dict[str, Any]] = []
    for candidate in candidates:
        payload_lower = candidate.get("payload_lower")
        if not isinstance(payload_lower, dict):
            continue

        row_specialty = _parse_specialty_key(_pick_first_from_lowered(payload_lower, "specialty_key", "specialty"))
        row_taxonomy_raw = _pick_first_from_lowered(payload_lower, "taxonomy_code", "taxonomy")

        if provider_specialty_key and row_specialty and row_specialty != provider_specialty_key:
            continue
        if provider_taxonomy_code and not _is_value_match_or_generic(
            row_taxonomy_raw, provider_taxonomy_code, upper=True
        ):
            continue
        if provider_procedure_codes:
            match_ratio = _as_float(candidate.get("procedure_match_ratio")) or 0.0
            if match_ratio <= 0.0:
                continue
            if enforce_procedure_threshold and match_ratio < procedure_match_threshold:
                continue
        filtered_candidates.append(candidate)

    if filtered_candidates:
        return filtered_candidates
    if enforce_procedure_threshold:
        return []
    if candidates:
        return [candidates[0]]
    return []


def _select_peer_target_candidate(
    peer_target_rows: list[dict[str, Any]],
    *,
    benchmark_mode: str,
    state_key: str | None,
    zip5: str | None,
    specialty_key: str | None,
    taxonomy_code: str | None,
    requested_procedure_codes: set[str],
    procedure_match_threshold: float,
) -> dict[str, Any] | None:
    candidates = _collect_peer_target_candidates(
        peer_target_rows,
        benchmark_mode=benchmark_mode,
        state_key=state_key,
        zip5=zip5,
        specialty_key=specialty_key,
        taxonomy_code=taxonomy_code,
        requested_procedure_codes=requested_procedure_codes,
    )
    for candidate in candidates:
        if (
            candidate["specialty_match"]
            and candidate["taxonomy_match"]
            and int(candidate["peer_count"]) >= int(candidate["min_peer_n"])
            and float(candidate["procedure_match_ratio"]) >= procedure_match_threshold
        ):
            return candidate
    return None


def _extract_peer_target_values(payload_lower: dict[str, Any]) -> dict[str, float | None]:
    return {
        "target_appropriateness": _as_float(
            _pick_first_from_lowered(
                payload_lower,
                "target_appropriateness",
                "appropriateness_target",
                "target_utilization",
                "target_utilization_adjusted",
            )
        ),
        "target_rx_appropriateness": _as_float(
            _pick_first_from_lowered(
                payload_lower,
                "target_rx_appropriateness",
                "rx_appropriateness_target",
                "target_rx_claim_rate",
                "target_drug_appropriateness",
            )
        ),
        "target_effectiveness": _as_float(
            _pick_first_from_lowered(
                payload_lower,
                "target_effectiveness",
                "effectiveness_target",
                "target_qpp_quality",
                "target_quality_score",
            )
        ),
        "target_qpp_cost": _as_float(
            _pick_first_from_lowered(
                payload_lower,
                "target_qpp_cost",
                "qpp_cost_target",
                "target_cost_score",
            )
        ),
        "target_cost": _as_float(
            _pick_first_from_lowered(
                payload_lower,
                "target_cost",
                "cost_target",
                "target_allowed_amount",
                "target_cost_adjusted",
            )
        ),
    }


def _geometric_mean(values: list[float | None]) -> float:
    if not values:
        return 1.0
    safe_values = [max(_as_float(value) or 1.0, 0.0001) for value in values]
    return math.exp(sum(math.log(value) for value in safe_values) / len(safe_values))


def _score_from_risk_ratio(risk_ratio: float | None) -> float:
    return logistic_score_from_rr(_as_float(risk_ratio) or 1.0) or 50.0


def _estimated_cost_level_from_risk_ratio(rr_cost: float | None) -> str | None:
    return cost_level_from_rr(_as_float(rr_cost))


def _compute_live_measure(
    *,
    observed: float | None,
    peer_target: float | None,
    evidence_n: float,
    reverse_ratio: bool,
) -> dict[str, float]:
    observed_value = _as_float(observed)
    target_value = _as_float(peer_target)
    evidence = max(_as_float(evidence_n) or 0.0, 1.0)
    if reverse_ratio:
        if observed_value is None or observed_value <= 0 or target_value is None or target_value <= 0:
            rr_raw = 1.0
        else:
            rr_raw = target_value / observed_value
    else:
        if observed_value is None or observed_value <= 0 or target_value is None or target_value <= 0:
            rr_raw = 1.0
        else:
            rr_raw = observed_value / target_value

    shrink_weight = min(1.0, max(0.0, evidence / (evidence + PROVIDER_QUALITY_SHRINKAGE_ALPHA)))
    stderr = max(0.0001, math.sqrt(1.0 / (evidence + 1.0)))
    risk_ratio = 1.0 + (rr_raw - 1.0) * shrink_weight
    return {
        "risk_ratio": risk_ratio,
        "ci75_low": max(0.01, risk_ratio - 1.15 * stderr),
        "ci75_high": risk_ratio + 1.15 * stderr,
        "ci90_low": max(0.01, risk_ratio - 1.64 * stderr),
        "ci90_high": risk_ratio + 1.64 * stderr,
        "evidence_n": evidence,
    }


def _aggregate_domain(measures: list[dict[str, float]]) -> dict[str, Any]:
    if not measures:
        return _empty_domain_payload()
    risk_ratio = _geometric_mean([measure.get("risk_ratio") for measure in measures])
    ci75_low = _geometric_mean([measure.get("ci75_low") for measure in measures])
    ci75_high = _geometric_mean([measure.get("ci75_high") for measure in measures])
    ci90_low = _geometric_mean([measure.get("ci90_low") for measure in measures])
    ci90_high = _geometric_mean([measure.get("ci90_high") for measure in measures])
    evidence_n = float(sum(_as_float(measure.get("evidence_n")) or 0.0 for measure in measures))
    return {
        "risk_ratio_point": risk_ratio,
        "score_0_100": _score_from_risk_ratio(risk_ratio),
        "evidence_n": evidence_n,
        "ci_75": {"low": ci75_low, "high": ci75_high},
        "ci_90": {"low": ci90_low, "high": ci90_high},
    }


def _provider_quality_enrichment_cte(is_available: bool) -> str:
    if not is_available:
        return """
            provider_enrichment_choice AS (
                SELECT NULL::bigint AS npi,
                    FALSE::boolean AS has_any_enrollment,
                    FALSE::boolean AS has_hospital_enrollment,
                    FALSE::boolean AS has_hha_enrollment,
                    FALSE::boolean AS has_hospice_enrollment,
                    FALSE::boolean AS has_fqhc_enrollment,
                    FALSE::boolean AS has_rhc_enrollment,
                    FALSE::boolean AS has_snf_enrollment,
                    FALSE::boolean AS has_medicare_claims
                WHERE FALSE
            ),
        """
    return f"""
            provider_enrichment_choice AS (
                SELECT pe.npi::bigint AS npi,
                    COALESCE(pe.has_any_enrollment, FALSE)::boolean AS has_any_enrollment,
                    COALESCE(pe.has_hospital_enrollment, FALSE)::boolean AS has_hospital_enrollment,
                    COALESCE(pe.has_hha_enrollment, FALSE)::boolean AS has_hha_enrollment,
                    COALESCE(pe.has_hospice_enrollment, FALSE)::boolean AS has_hospice_enrollment,
                    COALESCE(pe.has_fqhc_enrollment, FALSE)::boolean AS has_fqhc_enrollment,
                    COALESCE(pe.has_rhc_enrollment, FALSE)::boolean AS has_rhc_enrollment,
                    COALESCE(pe.has_snf_enrollment, FALSE)::boolean AS has_snf_enrollment,
                    COALESCE(pe.has_medicare_claims, FALSE)::boolean AS has_medicare_claims
                FROM {PRICING_SCHEMA}.{ProviderEnrichmentSummary.__tablename__} pe
                WHERE pe.npi = :npi
                LIMIT 1
            ),
        """


def _provider_quality_taxonomy_cte(is_available: bool) -> str:
    if not is_available:
        return """
            taxonomy_choice AS (
                SELECT NULL::varchar AS taxonomy_code
                WHERE FALSE
            ),
        """
    return f"""
            taxonomy_choice AS (
                SELECT UPPER(NULLIF(BTRIM(COALESCE(
                    t.healthcare_provider_taxonomy_code, '')), ''))::varchar AS taxonomy_code
                FROM {PRICING_SCHEMA}.{NPIDataTaxonomy.__tablename__} t
                WHERE t.npi = :npi
                  AND NULLIF(BTRIM(COALESCE(
                      t.healthcare_provider_taxonomy_code, '')), '') IS NOT NULL
                ORDER BY CASE WHEN UPPER(COALESCE(
                    t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'
                    THEN 0 ELSE 1 END, t.checksum
                LIMIT 1
            ),
        """


def _provider_quality_doctor_address_cte(is_available: bool) -> str:
    if not is_available:
        return """
            doctor_address_choice AS (
                SELECT NULL::varchar AS state_key, NULL::varchar AS zip5
                WHERE FALSE
            ),
        """
    return f"""
            doctor_address_choice AS (
                SELECT ({_state_code_sql("d.state")})::varchar AS state_key,
                    NULLIF(LEFT(REGEXP_REPLACE(COALESCE(
                        d.zip_code, ''), '[^0-9]', '', 'g'), 5), '')::varchar AS zip5
                FROM {PRICING_SCHEMA}.{DoctorClinicianAddress.__tablename__} d
                WHERE d.npi = :npi
                  AND (NULLIF(BTRIM(COALESCE(d.state, '')), '') IS NOT NULL
                    OR NULLIF(BTRIM(COALESCE(d.zip_code, '')), '') IS NOT NULL)
                ORDER BY CASE WHEN NULLIF(LEFT(REGEXP_REPLACE(COALESCE(
                    d.zip_code, ''), '[^0-9]', '', 'g'), 5), '') IS NOT NULL
                    AND NULLIF(BTRIM(COALESCE(d.state, '')), '') IS NOT NULL
                    THEN 0 ELSE 1 END, d.address_checksum
                LIMIT 1
            ),
        """


def _provider_quality_unified_address_cte(is_available: bool, available_columns: set[str]) -> str:
    if not is_available:
        return """
            unified_address_choice AS (
                SELECT NULL::varchar AS state_key, NULL::varchar AS zip5
                WHERE FALSE
            ),
        """
    confirmed_order_sql = (
        "CASE WHEN COALESCE(e.multi_source_confirmed, FALSE) THEN 0 ELSE 1 END,"
        if "multi_source_confirmed" in available_columns
        else ""
    )
    source_count_order_sql = "COALESCE(e.source_count, 0) DESC," if "source_count" in available_columns else ""
    checksum_order_sql = "e.checksum" if "checksum" in available_columns else "COALESCE(e.entity_id, 0)"
    return f"""
            unified_address_choice AS (
                SELECT ({_state_code_sql("e.state_name")})::varchar AS state_key,
                    NULLIF(LEFT(REGEXP_REPLACE(COALESCE(
                        e.postal_code, ''), '[^0-9]', '', 'g'), 5), '')::varchar AS zip5
                FROM {PRICING_SCHEMA}.{EntityAddressUnified.__tablename__} e
                WHERE COALESCE(e.npi, e.inferred_npi) = :npi
                  AND e.type IN ('practice', 'primary', 'secondary', 'site')
                  AND (NULLIF(BTRIM(COALESCE(e.state_name, '')), '') IS NOT NULL
                    OR NULLIF(BTRIM(COALESCE(e.postal_code, '')), '') IS NOT NULL)
                ORDER BY {confirmed_order_sql} {source_count_order_sql}
                    CASE e.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1
                        WHEN 'secondary' THEN 2 ELSE 3 END, {checksum_order_sql}
                LIMIT 1
            ),
        """


def _provider_quality_npi_address_cte(is_available: bool) -> str:
    if not is_available:
        return """
            npi_address_choice AS (
                SELECT NULL::varchar AS state_key, NULL::varchar AS zip5
                WHERE FALSE
            )
        """
    return f"""
            npi_address_choice AS (
                SELECT ({_state_code_sql("a.state_name")})::varchar AS state_key,
                    NULLIF(LEFT(REGEXP_REPLACE(COALESCE(
                        a.postal_code, ''), '[^0-9]', '', 'g'), 5), '')::varchar AS zip5
                FROM {PRICING_SCHEMA}.{NPIAddress.__tablename__} a
                WHERE a.npi = :npi
                  AND a.type IN ('practice', 'primary', 'secondary')
                  AND (NULLIF(BTRIM(COALESCE(a.state_name, '')), '') IS NOT NULL
                    OR NULLIF(BTRIM(COALESCE(a.postal_code, '')), '') IS NOT NULL)
                ORDER BY CASE a.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1
                    WHEN 'secondary' THEN 2 ELSE 3 END, a.checksum
                LIMIT 1
            )
        """


def _provider_quality_classification_cte(is_available: bool, available_columns: set[str]) -> str:
    if not is_available or "classification" not in available_columns:
        return """
            taxonomy_classification_choice AS (
                SELECT NULL::varchar AS taxonomy_classification
                WHERE FALSE
            ),
        """
    return f"""
            taxonomy_classification_choice AS (
                SELECT LOWER(NULLIF(BTRIM(COALESCE(
                    nt.classification, '')), ''))::varchar AS taxonomy_classification
                FROM {PRICING_SCHEMA}.{NUCCTaxonomy.__tablename__} nt
                JOIN taxonomy_choice tc
                  ON UPPER(BTRIM(COALESCE(nt.code, ''))) = tc.taxonomy_code
                LIMIT 1
            ),
        """


async def _provider_quality_profile_ctes(
    session,
) -> tuple[str, str, str, str, str, str]:
    taxonomy_available = await _is_table_available(session, NPIDataTaxonomy.__tablename__)
    nucc_available = await _is_table_available(session, NUCCTaxonomy.__tablename__)
    enrichment_available = await _is_table_available(session, ProviderEnrichmentSummary.__tablename__)
    doctor_available = await _is_table_available(session, DoctorClinicianAddress.__tablename__)
    unified_available = await _is_table_available(session, EntityAddressUnified.__tablename__)
    npi_address_available = await _is_table_available(session, NPIAddress.__tablename__)
    unified_columns = await _table_columns(session, EntityAddressUnified.__tablename__) if unified_available else set()
    nucc_columns = await _table_columns(session, NUCCTaxonomy.__tablename__) if nucc_available else set()
    return (
        _provider_quality_taxonomy_cte(taxonomy_available),
        _provider_quality_enrichment_cte(enrichment_available),
        _provider_quality_classification_cte(nucc_available, nucc_columns),
        _provider_quality_doctor_address_cte(doctor_available),
        _provider_quality_unified_address_cte(unified_available, unified_columns),
        _provider_quality_npi_address_cte(npi_address_available),
    )


_PROVIDER_QUALITY_PROFILE_QUERY_TEMPLATE = f"""
    WITH provider_choice AS (
        SELECT LOWER(NULLIF(BTRIM(COALESCE(
                p.provider_type, '')), ''))::varchar AS specialty_key,
            ({_state_code_sql("p.state")})::varchar AS claims_state,
            NULLIF(BTRIM(COALESCE(p.zip5, '')), '')::varchar AS claims_zip5
        FROM {{provider_relation}} p
        WHERE p.npi = :npi {{provider_year_filter}}
        ORDER BY p.year DESC
        LIMIT 1
    ),
    {{taxonomy_cte}}
    {{enrichment_cte}}
    {{classification_cte}}
    {{doctor_address_cte}}
    {{unified_address_cte}}
    {{npi_address_cte}}
    SELECT nd.npi, pc.specialty_key, tc.taxonomy_code,
        tcc.taxonomy_classification,
        COALESCE(da.zip5, ua.zip5, na.zip5, pc.claims_zip5)::varchar AS zip5,
        COALESCE(da.state_key, ua.state_key, na.state_key,
            pc.claims_state)::varchar AS state_key,
        CASE
            WHEN COALESCE(nd.entity_type_code, 0) = 1 THEN 'clinician'
            WHEN COALESCE(pe.has_hospital_enrollment, FALSE)
              OR COALESCE(pe.has_hha_enrollment, FALSE)
              OR COALESCE(pe.has_hospice_enrollment, FALSE)
              OR COALESCE(pe.has_fqhc_enrollment, FALSE)
              OR COALESCE(pe.has_rhc_enrollment, FALSE)
              OR COALESCE(pe.has_snf_enrollment, FALSE) THEN 'facility'
            WHEN COALESCE(nd.entity_type_code, 0) = 2 THEN 'organization'
            ELSE 'unknown'
        END::varchar AS provider_class,
        CASE
            WHEN da.zip5 IS NOT NULL OR da.state_key IS NOT NULL
                THEN 'doctor_clinician_address'
            WHEN ua.zip5 IS NOT NULL OR ua.state_key IS NOT NULL
                THEN 'entity_address_unified'
            WHEN na.zip5 IS NOT NULL OR na.state_key IS NOT NULL
                THEN 'npi_address'
            WHEN pc.claims_zip5 IS NOT NULL OR pc.claims_state IS NOT NULL
                THEN 'claims_pricing'
            ELSE 'unknown'
        END::varchar AS location_source,
        COALESCE(pe.has_any_enrollment, FALSE)::boolean AS has_enrollment,
        COALESCE(pe.has_medicare_claims, FALSE)::boolean AS has_medicare_claims
    FROM {PRICING_SCHEMA}.{NPIData.__tablename__} nd
    LEFT JOIN provider_choice pc ON TRUE
    LEFT JOIN taxonomy_choice tc ON TRUE
    LEFT JOIN taxonomy_classification_choice tcc ON TRUE
    LEFT JOIN provider_enrichment_choice pe ON TRUE
    LEFT JOIN doctor_address_choice da ON TRUE
    LEFT JOIN unified_address_choice ua ON TRUE
    LEFT JOIN npi_address_choice na ON TRUE
    WHERE nd.npi = :npi
    LIMIT 1
"""


def _provider_quality_profile_query(
    year: int | None, ctes: tuple[str, str, str, str, str, str], *, session=None
) -> str:
    cte_names = (
        "taxonomy_cte",
        "enrichment_cte",
        "classification_cte",
        "doctor_address_cte",
        "unified_address_cte",
        "npi_address_cte",
    )
    provider_relation = f"{PRICING_SCHEMA}.{PricingProvider.__tablename__}"
    if getattr(session, "info", {}).get("api_reader_verified") is True:
        provider_relation = qualified_relation_sql(PRICING_SCHEMA, PricingProvider.__tablename__)
    return _PROVIDER_QUALITY_PROFILE_QUERY_TEMPLATE.format(
        provider_relation=provider_relation,
        provider_year_filter="AND p.year = :year" if year is not None else "",
        **dict(zip(cte_names, ctes, strict=True)),
    )


def _provider_quality_profile_from_row(npi: int, row_data: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "npi": npi,
        "specialty_key": _parse_specialty_key(row_data.get("specialty_key")),
        "taxonomy_code": str(row_data.get("taxonomy_code") or "").strip().upper() or None,
        "taxonomy_classification": str(row_data.get("taxonomy_classification") or "").strip().lower() or None,
        "zip5": str(row_data.get("zip5") or "").strip()[:5] or None,
        "state_key": str(row_data.get("state_key") or "").strip().upper() or None,
        "provider_class": _normalize_provider_class(row_data.get("provider_class")) or "unknown",
        "location_source": str(row_data.get("location_source") or "").strip() or "unknown",
        "has_enrollment": bool(_as_bool(row_data.get("has_enrollment"))),
        "has_medicare_claims": bool(_as_bool(row_data.get("has_medicare_claims"))),
    }


async def _load_provider_quality_profile(
    session,
    *,
    npi: int,
    year: int | None,
) -> dict[str, Any] | None:
    """Load provider identity, location, taxonomy, and enrichment attributes."""
    profile_query_result = await session.execute(
        text(_provider_quality_profile_query(year, await _provider_quality_profile_ctes(session), session=session)),
        {"npi": npi, "year": year},
    )
    profile_row = profile_query_result.first()
    if profile_row is None:
        return None
    return _provider_quality_profile_from_row(npi, _row_to_dict(profile_row))


class _EstimatedQualityCohort(NamedTuple):
    mode: str
    taxonomy_code: str | None
    specialty_key: str | None
    feature_filters: tuple[str, ...]
    parameter_map: dict[str, Any]


class _EstimatedQualityScore(NamedTuple):
    row_by_field: dict[str, Any]
    peer_count: int


class _EstimatedQualityIdentity(NamedTuple):
    taxonomy_code: str | None
    specialty_key: str | None
    provider_class: str | None


def _estimated_quality_identity(
    profile: dict[str, Any],
    taxonomy_code_override: str | None,
    specialty_key_override: str | None,
) -> _EstimatedQualityIdentity:
    """Normalize the provider identity used by estimated peer cohorts."""

    taxonomy_code = str(taxonomy_code_override or profile.get("taxonomy_code") or "").strip().upper() or None
    return _EstimatedQualityIdentity(
        taxonomy_code=taxonomy_code,
        specialty_key=_parse_specialty_key(
            specialty_key_override or profile.get("specialty_key") or profile.get("taxonomy_classification")
        ),
        provider_class=_normalize_provider_class(profile.get("provider_class")),
    )


def _estimated_quality_cohort(
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: _EstimatedQualityIdentity,
) -> _EstimatedQualityCohort | None:
    """Bind one estimated benchmark mode to its exact peer filters."""

    feature_filters: list[str] = []
    parameter_map: dict[str, Any] = {"year": year, "benchmark_mode": mode}
    if identity.provider_class not in {None, "unknown"}:
        feature_filters.append("COALESCE(LOWER(BTRIM(COALESCE(f.provider_class, ''))), 'unknown') = :provider_class")
        parameter_map["provider_class"] = identity.provider_class
    if identity.taxonomy_code:
        feature_filters.append("UPPER(BTRIM(COALESCE(f.taxonomy_code, ''))) = :taxonomy_code")
        parameter_map["taxonomy_code"] = identity.taxonomy_code
    elif identity.specialty_key:
        feature_filters.append("LOWER(BTRIM(COALESCE(f.specialty_key, ''))) = :specialty_key")
        parameter_map["specialty_key"] = identity.specialty_key
    else:
        return None
    if mode == "zip":
        feature_filters.append("f.zip5 = :zip5")
        parameter_map["zip5"] = profile.get("zip5")
    elif mode == "state":
        feature_filters.append("UPPER(BTRIM(COALESCE(f.state, ''))) = :state_key")
        parameter_map["state_key"] = profile.get("state_key")
    return _EstimatedQualityCohort(
        mode=mode,
        taxonomy_code=identity.taxonomy_code,
        specialty_key=identity.specialty_key,
        feature_filters=tuple(feature_filters),
        parameter_map=parameter_map,
    )


async def _load_estimated_score_row(
    session,
    cohort: _EstimatedQualityCohort,
) -> _EstimatedQualityScore | None:
    """Load the aggregate score row for one estimated peer cohort."""

    score_filters = [
        "s.year = :year",
        "s.benchmark_mode = :benchmark_mode",
        "COALESCE(LOWER(BTRIM(COALESCE(s.score_method, 'direct'))), 'direct') <> 'unavailable'",
    ]
    where_sql = " AND ".join([*score_filters, *cohort.feature_filters])
    score_result = await session.execute(
        text(
            f"""
            SELECT
                COUNT(*)::int AS peer_count,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.risk_ratio_point) AS risk_ratio_point,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.ci75_low) AS ci75_low,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.ci75_high) AS ci75_high,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.ci90_low) AS ci90_low,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.ci90_high) AS ci90_high,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.score_0_100) AS score_0_100
            FROM {PRICING_SCHEMA}.{QUALITY_SCORE_TABLE_NAME} s
            JOIN {PRICING_SCHEMA}.{QUALITY_FEATURE_TABLE_NAME} f
              ON f.npi = s.npi
             AND f.year = s.year
            WHERE {where_sql}
            """
        ),
        cohort.parameter_map,
    )
    score_row = score_result.first()
    if score_row is None:
        return None
    score_row_by_field = _row_to_dict(score_row)
    peer_count = _as_int(score_row_by_field.get("peer_count")) or 0
    min_peer_n = _min_peer_n_for_scope(cohort.mode)
    if peer_count < min_peer_n:
        return None
    return _EstimatedQualityScore(
        row_by_field=score_row_by_field,
        peer_count=peer_count,
    )


async def _load_estimated_domain_payloads(
    session,
    cohort: _EstimatedQualityCohort,
    peer_count: int,
) -> dict[str, dict[str, Any]]:
    """Load per-domain medians for one estimated peer cohort."""

    domain_payloads_by_name = _empty_domain_payloads_by_name()
    domain_result = await session.execute(
        text(
            f"""
            SELECT
                d.domain,
                COUNT(*)::int AS peer_count,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.risk_ratio) AS risk_ratio,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.score_0_100) AS score_0_100,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.ci75_low) AS ci75_low,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.ci75_high) AS ci75_high,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.ci90_low) AS ci90_low,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.ci90_high) AS ci90_high
            FROM {PRICING_SCHEMA}.{QUALITY_DOMAIN_TABLE_NAME} d
            JOIN {PRICING_SCHEMA}.{QUALITY_FEATURE_TABLE_NAME} f
              ON f.npi = d.npi
             AND f.year = d.year
            WHERE d.year = :year
              AND d.benchmark_mode = :benchmark_mode
              AND {" AND ".join(cohort.feature_filters)}
            GROUP BY d.domain
            """
        ),
        cohort.parameter_map,
    )
    for domain_row in domain_result:
        domain_data = _row_to_dict(domain_row)
        domain_name = str(domain_data.get("domain") or "").strip().lower()
        if domain_name not in domain_payloads_by_name:
            continue
        domain_payloads_by_name[domain_name] = {
            "risk_ratio_point": _as_float(domain_data.get("risk_ratio")),
            "score_0_100": _as_float(domain_data.get("score_0_100")),
            "evidence_n": float(_as_int(domain_data.get("peer_count")) or peer_count),
            "ci_75": _ci_payload(
                domain_data.get("ci75_low"),
                domain_data.get("ci75_high"),
            ),
            "ci_90": _ci_payload(
                domain_data.get("ci90_low"),
                domain_data.get("ci90_high"),
            ),
        }
    return domain_payloads_by_name


def _estimated_quality_score_map(
    profile: dict[str, Any],
    cohort: _EstimatedQualityCohort,
    score: _EstimatedQualityScore,
    domain_payloads_by_name: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Shape the stable public score fields for one estimated cohort."""

    score_row_by_field = score.row_by_field
    cost_risk_ratio = _as_float(domain_payloads_by_name["cost"].get("risk_ratio_point"))
    confidence_0_100 = _estimated_confidence_score(profile, score.peer_count)
    risk_ratio_point = _as_float(score_row_by_field.get("risk_ratio_point"))
    ci75_high = _as_float(score_row_by_field.get("ci75_high"))
    ci90_low = _as_float(score_row_by_field.get("ci90_low"))
    return {
        "model_version": "v2.0_legacy",
        "benchmark_mode": cohort.mode,
        "tier": "acceptable",
        "borderline_status": False,
        "score_0_100": _as_float(score_row_by_field.get("score_0_100")) or _score_from_risk_ratio(risk_ratio_point),
        "estimated_cost_level": _estimated_cost_level_from_risk_ratio(cost_risk_ratio),
        "score_method": "estimated",
        "confidence_0_100": confidence_0_100,
        "confidence_band": "low",
        "cost_source": "peer_estimated",
        "data_coverage_0_100": _estimated_data_coverage_score(profile),
        "provider_class": profile.get("provider_class"),
        "location_source": profile.get("location_source"),
        "has_claims": False,
        "has_qpp": False,
        "has_rx": False,
        "has_enrollment": profile.get("has_enrollment"),
        "has_medicare_claims": profile.get("has_medicare_claims"),
        "risk_ratio_point": risk_ratio_point,
        "ci75_low": _as_float(score_row_by_field.get("ci75_low")),
        "ci75_high": ci75_high,
        "ci90_low": ci90_low,
        "ci90_high": _as_float(score_row_by_field.get("ci90_high")),
        "low_score_threshold_failed": False,
        "low_confidence_threshold_failed": False,
        "high_score_threshold_passed": False,
        "high_confidence_threshold_passed": False,
    }


def _estimated_quality_cohort_context(
    profile: dict[str, Any],
    cohort: _EstimatedQualityCohort,
    peer_count: int,
) -> dict[str, Any]:
    """Shape the peer-cohort evidence for one estimated score."""
    return estimated_quality_cohort_context(profile, cohort, peer_count, _selected_geography_label)


async def _load_precomputed_estimated_mode(
    session,
    *,
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: _EstimatedQualityIdentity,
    model_version: str | None = None,
) -> dict[str, Any] | None:
    """O(1) lookup against precomputed predictive cohort quantiles on peer_target."""
    return await load_precomputed_estimated_mode_v3(
        session,
        PrecomputedEstimateRequest(
            schema=PRICING_SCHEMA,
            peer_target_table=QUALITY_PEER_TARGET_TABLE_NAME,
            profile_by_field=profile,
            year=year,
            mode=mode,
            specialty_key=identity.specialty_key,
            taxonomy_code=identity.taxonomy_code,
            provider_class=identity.provider_class,
            model_version=model_version,
        ),
        {
            "row_to_dict": _row_to_dict,
            "selected_geo_label": _selected_geography_label,
            "data_coverage": _estimated_data_coverage_score,
            "build_mode_payload": _build_quality_mode_payload,
        },
    )


def _peer_target_cache_context() -> PeerTargetCacheContext:
    return PeerTargetCacheContext(
        PRICING_SCHEMA,
        QUALITY_PEER_TARGET_TABLE_NAME,
        _is_table_available,
        _table_columns,
        _PRICING_TABLE_COLUMNS_CACHE,
    )


async def _has_populated_v3_precomputed_estimates(session, year: int) -> bool:
    """Detect whether peer_target contains populated v3 precomputed quantiles for year (with TTL cache)."""
    return await has_v3_precomputed_estimates_cached(session, year, _peer_target_cache_context())


async def _load_estimated_mode_with_fallback(
    session,
    *,
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: _EstimatedQualityIdentity,
    has_v3_precomputed_estimates: bool = False,
) -> dict[str, Any] | None:
    """Resolve predictive quantiles for v3-published years, or legacy aggregates for pre-v3 years."""
    if has_v3_precomputed_estimates:
        return await _load_precomputed_estimated_mode(session, profile=profile, year=year, mode=mode, identity=identity)
    cohort = _estimated_quality_cohort(profile, year, mode, identity)
    if cohort is None:
        return None
    score = await _load_estimated_score_row(session, cohort)
    if score is None:
        return None
    domain_payloads = await _load_estimated_domain_payloads(session, cohort, score.peer_count)
    return _build_quality_mode_payload(
        _estimated_quality_score_map(profile, cohort, score, domain_payloads),
        domain_payloads,
        cohort_context=_estimated_quality_cohort_context(profile, cohort, score.peer_count),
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
    """Try O(1) precomputed peer_target lookup first, probing v3 existence only on a miss."""
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None] = dict.fromkeys(QUALITY_BENCHMARK_MODE_ORDER)
    candidate_modes = _estimated_benchmark_modes_for_profile(profile, benchmark_mode=benchmark_mode)
    if not candidate_modes:
        return scores_by_benchmark_mode
    identity = _estimated_quality_identity(profile, taxonomy_code_override, specialty_key_override)
    is_peer_target_ready_now = await is_peer_target_ready(session, _peer_target_cache_context())
    if is_peer_target_ready_now:
        has_precomputed_hit = False
        for mode in candidate_modes:
            precomputed = await _load_precomputed_estimated_mode(
                session,
                profile=profile,
                year=year,
                mode=mode,
                identity=identity,
                model_version=model_version,
            )
            if precomputed is not None:
                scores_by_benchmark_mode[mode] = precomputed
                has_precomputed_hit = True
        if has_precomputed_hit or await _has_populated_v3_precomputed_estimates(session, year):
            return scores_by_benchmark_mode
    for mode in candidate_modes:
        scores_by_benchmark_mode[mode] = await _load_estimated_mode_with_fallback(
            session, profile=profile, year=year, mode=mode, identity=identity, has_v3_precomputed_estimates=False
        )
    return scores_by_benchmark_mode


async def _resolve_procedure_override_codes(
    session,
    procedure_codes: list[str],
    procedure_code_system: str,
) -> set[str]:
    if not procedure_codes:
        return set()

    normalized_codes = [str(code or "").strip().upper() for code in procedure_codes if str(code or "").strip()]
    if not normalized_codes:
        return set()

    if procedure_code_system == INTERNAL_CODE_SYSTEM:
        internal_codes = {str(int(code)) for code in normalized_codes if INT_PATTERN.fullmatch(code)}
        if internal_codes:
            return internal_codes

    resolved_codes: set[str] = set()
    for code in normalized_codes:
        try:
            code_context = await _resolve_code_context(session, procedure_code_system, code, expand_codes=False)
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as error:
            if _is_operational_db_error(error):
                raise
            resolved_codes.add(f"unmapped:{code}")
            continue
        internal_codes = [str(internal_code) for internal_code in code_context.get("internal_codes", [])]
        if internal_codes:
            resolved_codes.update(internal_codes)
        else:
            resolved_codes.add(f"unmapped:{code}")
    return resolved_codes


async def _load_provider_qpp_scores(
    session,
    *,
    npi: int,
    year: int,
) -> dict[str, Any]:
    """Load QPP scores and optional v3 attribution metadata using legacy-compatible SELECT *."""
    if not await _is_table_available(session, QUALITY_QPP_TABLE_NAME):
        return {}
    try:
        async with _optional_query_savepoint(session):
            qpp_result = await session.execute(
                text(
                    f"""
                    SELECT *
                    FROM {PRICING_SCHEMA}.{QUALITY_QPP_TABLE_NAME}
                    WHERE npi = :npi AND year = :year
                    LIMIT 1
                    """
                ),
                {"npi": npi, "year": year},
            )
            qpp_row = qpp_result.first()
        if qpp_row is None:
            return {}
        return normalize_qpp_score_payload(_row_to_dict(qpp_row), as_float=_as_float, as_int=_as_int)
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        return {}


async def _load_provider_rx_totals(
    session,
    *,
    npi: int,
    year: int,
) -> tuple[float, float]:
    if not await _is_table_available(session, provider_prescription_table.name):
        return 0.0, 0.0
    try:
        async with _optional_query_savepoint(session):
            rx_result = await session.execute(
                select(
                    func.coalesce(func.sum(provider_prescription_table.c.total_claims), 0.0).label("total_rx_claims"),
                    func.coalesce(func.sum(provider_prescription_table.c.total_benes), 0.0).label(
                        "total_rx_beneficiaries"
                    ),
                ).where(
                    and_(
                        provider_prescription_table.c.npi == npi,
                        provider_prescription_table.c.year == year,
                    )
                ),
            )
            rx_row = rx_result.first()
        if rx_row is None:
            return 0.0, 0.0
        rx_payload = _row_to_dict(rx_row)
        return (
            _as_float(rx_payload.get("total_rx_claims")) or 0.0,
            _as_float(rx_payload.get("total_rx_beneficiaries")) or 0.0,
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        return 0.0, 0.0


async def _load_provider_svi(session, *, zip5: str | None, year: int) -> float:
    if not zip5:
        return PROVIDER_QUALITY_DEFAULT_SVI
    if not await _is_table_available(session, QUALITY_SVI_TABLE_NAME):
        return PROVIDER_QUALITY_DEFAULT_SVI
    try:
        async with _optional_query_savepoint(session):
            svi_result = await session.execute(
                text(
                    f"""
                    SELECT svi_overall
                    FROM {PRICING_SCHEMA}.{QUALITY_SVI_TABLE_NAME}
                    WHERE zcta = :zcta
                    ORDER BY CASE WHEN year = :year THEN 0 ELSE 1 END, year DESC
                    LIMIT 1
                    """
                ),
                {"zcta": zip5, "year": year},
            )
            svi_value = svi_result.scalar()
        sanitized = sanitize_svi_score(svi_value)
        return sanitized if sanitized is not None else PROVIDER_QUALITY_DEFAULT_SVI
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        return PROVIDER_QUALITY_DEFAULT_SVI


async def _load_provider_quality_observed(session, *, npi: int, year: int) -> dict[str, Any] | None:
    """Load observed v3.0 quality features and QPP metadata for a provider and year."""
    return await load_provider_quality_observed_v3(
        session,
        ObservedQualityRequest(
            schema=PRICING_SCHEMA,
            feature_table=QUALITY_FEATURE_TABLE_NAME,
            provider_table=provider_table,
            npi=npi,
            year=year,
            qpp_table=QUALITY_QPP_TABLE_NAME,
        ),
        {
            "is_table_available": _is_table_available,
            "load_qpp_scores": _load_provider_qpp_scores,
            "load_rx_totals": _load_provider_rx_totals,
            "row_to_dict": _row_to_dict,
            "parse_specialty": _parse_specialty_key,
            "as_bool": _as_bool,
        },
    )


def _quality_peer_target_query_context(
    *,
    year: int,
    benchmark_modes: list[str] | tuple[str, ...] | None = None,
    state_key: str | None = None,
    zip5: str | None = None,
) -> tuple[str, dict[str, Any], bool, bool]:
    normalized_modes = [
        mode for mode in (benchmark_modes or QUALITY_BENCHMARK_MODE_ORDER) if mode in QUALITY_BENCHMARK_MODE_ORDER
    ]
    if not normalized_modes:
        normalized_modes = list(QUALITY_BENCHMARK_MODE_ORDER)

    state_value = str(state_key or "").strip().upper() or None
    zip_value = str(zip5 or "").strip()[:5] or None
    state_enabled = state_value is not None and any(mode in {"zip", "state"} for mode in normalized_modes)
    zip_enabled = zip_value is not None and any(mode == "zip" for mode in normalized_modes)

    mode_placeholders = ", ".join(f":mode_{idx}" for idx, _ in enumerate(normalized_modes))
    parameter_map: dict[str, Any] = {"year": year}
    for idx, mode in enumerate(normalized_modes):
        parameter_map[f"mode_{idx}"] = mode

    parameter_map.update(
        {
            "state_key": state_value,
            "zip5": zip_value,
            "state_enabled": state_enabled,
            "zip_enabled": zip_enabled,
        }
    )

    select_sql = f"""
        SELECT *
        FROM {PRICING_SCHEMA}.{QUALITY_PEER_TARGET_TABLE_NAME}
        WHERE year = :year
          AND benchmark_mode IN ({mode_placeholders})
    """
    return select_sql, parameter_map, state_enabled, zip_enabled


async def _load_quality_peer_targets(
    session,
    *,
    year: int,
    benchmark_modes: list[str] | tuple[str, ...] | None = None,
    state_key: str | None = None,
    zip5: str | None = None,
) -> list[dict[str, Any]]:
    """Load quality peer targets for the requested benchmark modes and geographic scopes."""
    if not await _is_table_available(session, QUALITY_PEER_TARGET_TABLE_NAME):
        return []
    select_sql, parameter_map, state_enabled, zip_enabled = _quality_peer_target_query_context(
        year=year,
        benchmark_modes=benchmark_modes,
        state_key=state_key,
        zip5=zip5,
    )
    fast_query, scoped_fallback_query = _quality_peer_target_query_variants(select_sql, state_enabled, zip_enabled)

    try:
        async with _optional_query_savepoint(session):
            peer_target_query_result = await session.execute(text(fast_query), parameter_map)
            peer_target_rows = [_row_to_dict(peer_target_row) for peer_target_row in peer_target_query_result]
            if peer_target_rows:
                return peer_target_rows
            # Safety fallback for unexpected geography-key formats.
            fallback_result = await session.execute(text(scoped_fallback_query), parameter_map)
            fallback_rows = [_row_to_dict(peer_target_row) for peer_target_row in fallback_result]
            if fallback_rows:
                return fallback_rows
            fallback_result = await session.execute(text(select_sql), parameter_map)
            return [_row_to_dict(peer_target_row) for peer_target_row in fallback_result]
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        return []


def _live_candidate_context(
    selected_candidate: dict[str, Any] | None,
    specialty_key: str | None,
    taxonomy_code: str | None,
    procedure_match_threshold: float,
) -> dict[str, Any]:
    target_values_by_name: dict[str, float | None] = {
        "target_appropriateness": None,
        "target_rx_appropriateness": None,
        "target_effectiveness": None,
        "target_qpp_cost": None,
        "target_cost": None,
    }
    selected_specialty_key = specialty_key
    selected_taxonomy_code = taxonomy_code
    selected_procedure_bucket = None
    selected_peer_count = None
    selected_geography = None
    selected_cohort_level = None
    if selected_candidate is not None:
        payload_lower = selected_candidate["payload_lower"]
        target_values_by_name = _extract_peer_target_values(payload_lower)
        selected_specialty_raw = _pick_first_from_lowered(payload_lower, "specialty_key", "specialty")
        selected_taxonomy_raw = _pick_first_from_lowered(payload_lower, "taxonomy_code", "taxonomy")
        selected_specialty_key = _parse_specialty_key(selected_specialty_raw) or specialty_key
        selected_taxonomy_code = _normalize_generic_taxonomy(selected_taxonomy_raw) or (
            None if str(selected_candidate.get("cohort_level") or "").upper() == "L2" else taxonomy_code
        )
        selected_procedure_bucket = selected_candidate.get("procedure_bucket")
        selected_peer_count = _as_int(selected_candidate.get("peer_count"))
        selected_geography = selected_candidate.get("selected_geography")
        selected_cohort_level = selected_candidate.get("cohort_level")
    return {
        "target_values_by_name": target_values_by_name,
        "cohort_context": {
            "selected_geography": selected_geography,
            "selected_cohort_level": selected_cohort_level,
            "peer_count": selected_peer_count,
            "specialty_key": selected_specialty_key,
            "taxonomy_code": selected_taxonomy_code,
            "procedure_bucket": selected_procedure_bucket,
            "computed_live": True,
            "procedure_match_threshold": procedure_match_threshold,
        },
    }


def _live_tier_evidence(overall_ratios: dict[str, float]) -> dict[str, Any]:
    ci90_high = overall_ratios.get("ci90_high")
    if ci90_high is None:
        ci90_high = overall_ratios.get("ci75_high")
    confidence = overall_ratios.get("confidence_0_100")
    return evaluate_tier_v3(
        _as_float(overall_ratios.get("risk_ratio_point")),
        _as_float(overall_ratios.get("ci90_low")),
        _as_float(ci90_high),
        _as_float(confidence) if confidence is not None else 100.0,
    )


def _live_score_method(has_claims: bool, has_qpp: bool, has_rx: bool) -> str:
    if has_claims and has_qpp:
        return "direct"
    if has_claims or has_qpp or has_rx:
        return "mixed"
    return "unavailable"


def _live_confidence_band(confidence_0_100: float) -> str:
    if confidence_0_100 >= 80.0:
        return "high"
    if confidence_0_100 >= 55.0:
        return "medium"
    if confidence_0_100 > 0.0:
        return "low"
    return "none"


def _build_live_mode_payload_for_candidate(
    *,
    benchmark_mode: str,
    observed_data: dict[str, Any],
    specialty_key: str | None,
    taxonomy_code: str | None,
    procedure_match_threshold: float,
    selected_candidate: dict[str, Any] | None,
    qpp_candidate: dict[str, Any] | None = None,
    model_version: str | None = None,
) -> dict[str, Any]:
    """Build a live quality-score payload for one explicit candidate."""
    candidate_list = [candidate for candidate in (selected_candidate, qpp_candidate) if candidate is not None]
    return score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode=benchmark_mode,
            observed_by_field=observed_data,
            candidates=candidate_list,
            specialty_key=specialty_key,
            taxonomy_code=taxonomy_code,
            procedure_match_threshold=procedure_match_threshold,
            build_candidate_context=_live_candidate_context,
            build_mode_payload=_build_quality_mode_payload,
            model_version=model_version,
        )
    )


def _build_live_mode_payload(
    *,
    benchmark_mode: str,
    observed_data: dict[str, Any],
    peer_target_rows: list[dict[str, Any]],
    specialty_key: str | None,
    taxonomy_code: str | None,
    requested_procedure_codes: set[str],
    procedure_match_threshold: float,
    model_version: str | None = None,
) -> dict[str, Any]:
    effective_specialty = specialty_key or observed_data.get("feature_specialty_key")
    effective_taxonomy = taxonomy_code or observed_data.get("feature_taxonomy_code")
    candidates = _collect_peer_target_candidates(
        peer_target_rows,
        benchmark_mode=benchmark_mode,
        state_key=observed_data.get("state_key"),
        zip5=observed_data.get("zip5"),
        specialty_key=effective_specialty,
        taxonomy_code=effective_taxonomy,
        requested_procedure_codes=requested_procedure_codes,
        provider_class=observed_data.get("provider_class"),
    )
    matching_candidates = [
        candidate
        for candidate in candidates
        if candidate["specialty_match"]
        and candidate["taxonomy_match"]
        and (not requested_procedure_codes or float(candidate["procedure_match_ratio"]) > 0.0)
        and float(candidate["procedure_match_ratio"]) >= procedure_match_threshold
    ]
    return score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode=benchmark_mode,
            observed_by_field=observed_data,
            candidates=matching_candidates,
            specialty_key=effective_specialty,
            taxonomy_code=effective_taxonomy,
            procedure_match_threshold=procedure_match_threshold,
            build_candidate_context=_live_candidate_context,
            build_mode_payload=_build_quality_mode_payload,
            model_version=model_version,
        )
    )


def _build_live_variant_payload(
    *,
    benchmark_mode: str,
    observed_data: dict[str, Any],
    specialty_key: str | None,
    taxonomy_code: str | None,
    procedure_match_threshold: float,
    candidate: dict[str, Any],
    model_version: str | None = None,
) -> dict[str, Any]:
    mode_payload = _build_live_mode_payload_for_candidate(
        benchmark_mode=benchmark_mode,
        observed_data=observed_data,
        specialty_key=specialty_key,
        taxonomy_code=taxonomy_code,
        procedure_match_threshold=procedure_match_threshold,
        selected_candidate=candidate,
        model_version=model_version,
    )
    return format_live_variant_payload(benchmark_mode, mode_payload, candidate, _as_float)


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


async def _query_crosswalk_edges(session, pairs: set[tuple[str, str]]) -> list[dict[str, Any]]:
    code_crosswalk_table = claims_dictionary_tables(session)[1]
    if not pairs:
        return []
    clauses = []
    for system, code in pairs:
        clauses.append(
            and_(
                func.upper(code_crosswalk_table.c.from_system) == system,
                func.upper(code_crosswalk_table.c.from_code) == code,
            )
        )
        clauses.append(
            and_(
                func.upper(code_crosswalk_table.c.to_system) == system,
                func.upper(code_crosswalk_table.c.to_code) == code,
            )
        )
    result = await session.execute(select(code_crosswalk_table).where(or_(*clauses)))
    return [_row_to_dict(row) for row in result]


async def _expand_code_crosswalk(
    session,
    initial_code_pair: tuple[str, str],
    hops: int,
) -> tuple[set[tuple[str, str]], list[dict[str, Any]]]:
    visited_code_pairs = {initial_code_pair}
    frontier_code_pairs = {initial_code_pair}
    crosswalk_matches: list[dict[str, Any]] = []
    seen_edges: set[tuple[str, str, str, str]] = set()
    for _ in range(hops):
        edges = await _query_crosswalk_edges(session, frontier_code_pairs)
        if not edges:
            break
        next_frontier_code_pairs: set[tuple[str, str]] = set()
        for edge in edges:
            from_pair = (
                str(edge.get("from_system", "")).upper(),
                str(edge.get("from_code", "")).upper(),
            )
            to_pair = (
                str(edge.get("to_system", "")).upper(),
                str(edge.get("to_code", "")).upper(),
            )
            edge_key = (*from_pair, *to_pair)
            if edge_key not in seen_edges:
                seen_edges.add(edge_key)
                crosswalk_matches.append(
                    {
                        "from_system": from_pair[0],
                        "from_code": from_pair[1],
                        "to_system": to_pair[0],
                        "to_code": to_pair[1],
                        "match_type": edge.get("match_type"),
                        "confidence": edge.get("confidence"),
                        "source": edge.get("source"),
                    }
                )
            for code_pair in (from_pair, to_pair):
                if code_pair not in visited_code_pairs:
                    visited_code_pairs.add(code_pair)
                    next_frontier_code_pairs.add(code_pair)
        frontier_code_pairs = next_frontier_code_pairs
        if not frontier_code_pairs:
            break
    return visited_code_pairs, crosswalk_matches


async def _resolve_code_context(
    session,
    code_system_raw: Any,
    code_raw: Any,
    expand_codes: bool = False,
) -> dict[str, Any]:
    """Resolve an input procedure code through crosswalk and optional catalog expansion rules."""
    code_system = _normalize_code_system(code_system_raw)
    code = _normalize_code(code_raw, "code")

    # Common fast path: internal numeric code with no expansion requested.
    if code_system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code) and not expand_codes:
        internal_code = int(code)
        return {
            "input_code": {"code_system": code_system, "code": code},
            "resolved_codes": [{"code_system": code_system, "code": code}],
            "internal_codes": [internal_code],
            "matched_via": [],
            "expanded": False,
        }

    hops = MAX_CODE_EXPANSION_HOPS if expand_codes else 1
    visited_code_pairs, crosswalk_matches = await _expand_code_crosswalk(
        session,
        (code_system, code),
        hops,
    )

    # Optional expansion by display_name peers from code catalog.
    if expand_codes:
        named_pairs = await _query_catalog_neighbors(session, visited_code_pairs)
        visited_code_pairs.update(named_pairs)

    internal_codes = sorted(
        {
            int(pair[1])
            for pair in visited_code_pairs
            if pair[0] == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(pair[1])
        }
    )

    resolved_codes = [
        {"code_system": pair[0], "code": pair[1]}
        for pair in sorted(visited_code_pairs, key=lambda item: (item[0], item[1]))
    ]

    return {
        "input_code": {"code_system": code_system, "code": code},
        "resolved_codes": resolved_codes,
        "internal_codes": internal_codes,
        "matched_via": crosswalk_matches,
        "expanded": bool(expand_codes),
    }


async def _resolve_internal_codes_for_request(
    session,
    code_value: Any,
    args,
    default_system: str = INTERNAL_CODE_SYSTEM,
) -> tuple[list[int], dict[str, Any]]:
    code_system = _normalize_code_system(
        args.get("code_system") or _default_request_code_system(code_value, default_system)
    )
    expand_codes = _parse_bool(args.get("expand_codes"), "expand_codes", default=False)
    code_context = await _resolve_code_context(session, code_system, code_value, expand_codes=expand_codes)
    internal_codes = code_context["internal_codes"]
    if not internal_codes:
        raise sanic.exceptions.NotFound("No mapped internal procedure code found")
    return internal_codes, code_context


def _normalized_intent_text(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().lower())


def _has_any_intent_term(intent: str, terms: frozenset[str]) -> bool:
    if not intent:
        return False
    normalized = f" {intent} "
    return any(f" {term} " in normalized or term in intent for term in terms)


def _taxonomy_codes_for_intent(clinical_intent: Any) -> tuple[tuple[str, ...], str | None]:
    intent = _normalized_intent_text(clinical_intent)
    if not intent:
        return (), None
    if _has_any_intent_term(intent, PROCEDURE_TAXONOMY_PRIMARY_CARE_INTENT_TERMS):
        return PRIMARY_CARE_TAXONOMY_CODES, "primary_care_intent"
    if _has_any_intent_term(intent, PROCEDURE_TAXONOMY_ORTHOPAEDIC_INTENT_TERMS):
        return ORTHOPAEDIC_SURGERY_TAXONOMY_CODES, "orthopaedic_intent"
    return (), None


def _taxonomy_rule_for_reported_code(code: Any) -> dict[str, Any] | None:
    normalized = str(code or "").strip().upper()
    if not normalized.isdigit():
        return None
    code_value = int(normalized)
    for rule in INFERRED_PROVIDER_TAXONOMY_RULES:
        if rule.is_match(code_value):
            return {
                "taxonomy_codes": list(rule.taxonomy_codes),
                "display_terms": list(rule.display_terms),
                "source": "curated_code_range",
            }
    return None


def _dedupe_taxonomy_codes(*groups: list[str] | tuple[str, ...]) -> list[str]:
    codes: list[str] = []
    seen_codes: set[str] = set()
    for group in groups:
        for value in group:
            code = str(value or "").strip().upper()
            if not code or code in seen_codes:
                continue
            seen_codes.add(code)
            codes.append(code)
    return codes


def _taxonomy_evidence_item(row: dict[str, Any]) -> dict[str, Any]:
    distinct_npis = _as_int(row.get("distinct_npis")) or 0
    total_services = _as_float(row.get("total_services")) or 0.0
    total_beneficiaries = _as_float(row.get("total_beneficiaries")) or 0.0
    provider_types = row.get("provider_types") or []
    if isinstance(provider_types, str):
        provider_types = [provider_types]
    provider_types = [str(value).strip() for value in provider_types if str(value or "").strip()]
    return {
        "taxonomy_code": str(row.get("taxonomy_code") or "").strip().upper() or None,
        "classification": str(row.get("classification") or "").strip() or None,
        "specialization": str(row.get("specialization") or "").strip() or None,
        "display_name": str(row.get("display_name") or "").strip() or None,
        "distinct_npis": distinct_npis,
        "total_services": total_services,
        "total_beneficiaries": total_beneficiaries,
        "provider_types": provider_types[:12],
    }


def _procedure_taxonomy_evidence_cache_key(
    year: int,
    internal_codes: list[int],
    limit: int,
) -> tuple[int, tuple[int, ...], int]:
    return year, tuple(sorted(int(code) for code in internal_codes)), limit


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


def _has_representative_procedure_taxonomy_evidence(evidence_items: list[dict[str, Any]]) -> bool:
    if not evidence_items:
        return False
    distinct_npis = sum(item.get("distinct_npis") or 0 for item in evidence_items)
    total_beneficiaries = sum(_as_float(item.get("total_beneficiaries")) or 0.0 for item in evidence_items)
    return (
        distinct_npis >= PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS
        and total_beneficiaries >= PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES
    )


def _procedure_taxonomy_evidence_summary(
    evidence_items: list[dict[str, Any]],
    *,
    is_known_young_skew: bool,
) -> dict[str, Any]:
    evidence_totals_by_metric = {
        "distinct_npis": sum(evidence_item.get("distinct_npis") or 0 for evidence_item in evidence_items),
        "total_services": sum(
            _as_float(evidence_item.get("total_services")) or 0.0 for evidence_item in evidence_items
        ),
        "total_beneficiaries": sum(
            _as_float(evidence_item.get("total_beneficiaries")) or 0.0 for evidence_item in evidence_items
        ),
    }
    total_npis = max(float(evidence_totals_by_metric["distinct_npis"]), 1.0)
    total_services = max(float(evidence_totals_by_metric["total_services"]), 1.0)
    for evidence_item in evidence_items:
        evidence_item["distinct_npi_share"] = round(
            float(evidence_item.get("distinct_npis") or 0) / total_npis,
            6,
        )
        evidence_item["service_share"] = round(
            float(evidence_item.get("total_services") or 0.0) / total_services,
            6,
        )

    top_evidence_item = evidence_items[0] if evidence_items else None
    top_npi_share = _as_float(top_evidence_item.get("distinct_npi_share")) if top_evidence_item else 0.0
    is_representative = (
        evidence_totals_by_metric["distinct_npis"] >= PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS
        and evidence_totals_by_metric["total_beneficiaries"] >= PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES
        and not is_known_young_skew
    )
    if top_npi_share is not None and top_npi_share >= PROCEDURE_TAXONOMY_HIGH_NPI_SHARE and is_representative:
        confidence = "high"
    elif top_npi_share is not None and top_npi_share >= PROCEDURE_TAXONOMY_MEDIUM_NPI_SHARE and is_representative:
        confidence = "medium"
    elif evidence_items:
        confidence = "low"
    else:
        confidence = "none"
    return {
        "totals": evidence_totals_by_metric,
        "top_item": top_evidence_item,
        "confidence": confidence,
        "is_representative": is_representative,
    }


def _procedure_taxonomy_recommended_mode(
    *,
    recommended_codes: list[str],
    needs_intent: bool,
    safe_for_hard_filter: bool,
    allow_hard_filter: bool,
) -> tuple[str, str]:
    hard_filter_allowed = allow_hard_filter or not PROCEDURE_TAXONOMY_HARD_FILTER_REQUIRES_ALLOW
    if needs_intent:
        return "ambiguous", "ambiguous"
    if not recommended_codes:
        return "insufficient_evidence", "validate_only"
    if safe_for_hard_filter and hard_filter_allowed:
        return "resolved", "hard_filter"
    return "resolved", "soft_boost"


def _procedure_taxonomy_filter_payloads(
    recommended_codes: list[str],
    recommended_mode: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    if not recommended_codes:
        return None, None
    taxonomy_filter_parameter_map = {
        "taxonomy_codes": recommended_codes,
        "include_subspecialties": False,
        "primary_only": False,
    }
    if recommended_mode == "hard_filter":
        return taxonomy_filter_parameter_map, None
    return None, taxonomy_filter_parameter_map


def _procedure_taxonomy_conflicts(
    intent_codes: tuple[str, ...],
    curated_codes: tuple[str, ...],
    recommended_codes: list[str],
    top_evidence_item: dict[str, Any] | None,
) -> tuple[bool, list[str]]:
    conflict_reasons: list[str] = []
    if intent_codes and curated_codes and set(intent_codes).isdisjoint(set(curated_codes)):
        conflict_reasons.append("intent_conflicts_with_curated_code_range")
    if recommended_codes and top_evidence_item and top_evidence_item.get("taxonomy_code") not in recommended_codes:
        top_share = _as_float(top_evidence_item.get("distinct_npi_share")) or 0.0
        if top_share >= PROCEDURE_TAXONOMY_MEDIUM_NPI_SHARE:
            conflict_reasons.append("utilization_top_taxonomy_conflicts_with_selected_taxonomy")
    return bool(conflict_reasons), conflict_reasons


def _procedure_taxonomy_selection(
    intent_codes: tuple[str, ...],
    intent_source: str | None,
    curated_codes: tuple[str, ...],
    curated_rule: dict[str, Any] | None,
    evidence_summary_by_field: dict[str, Any],
    *,
    is_em_ambiguous: bool,
    allow_hard_filter: bool,
) -> dict[str, Any]:
    top_evidence_item = evidence_summary_by_field["top_item"]
    recommended_codes = _dedupe_taxonomy_codes(intent_codes, curated_codes)
    taxonomy_source = intent_source or (curated_rule or {}).get("source")
    if not recommended_codes and top_evidence_item and top_evidence_item.get("taxonomy_code"):
        recommended_codes = [str(top_evidence_item["taxonomy_code"])]
        taxonomy_source = "medicare_provider_taxonomy_evidence"

    needs_intent = bool(is_em_ambiguous)
    needs_review, conflict_reasons = _procedure_taxonomy_conflicts(
        intent_codes,
        curated_codes,
        recommended_codes,
        top_evidence_item,
    )

    safe_for_hard_filter = (
        bool(recommended_codes)
        and not needs_intent
        and not needs_review
        and evidence_summary_by_field["confidence"] == "high"
        and evidence_summary_by_field["is_representative"]
    )
    status, recommended_mode = _procedure_taxonomy_recommended_mode(
        recommended_codes=recommended_codes,
        needs_intent=needs_intent,
        safe_for_hard_filter=safe_for_hard_filter,
        allow_hard_filter=allow_hard_filter,
    )
    filter_payload, boost_payload = _procedure_taxonomy_filter_payloads(
        recommended_codes,
        recommended_mode,
    )
    return {
        "status": status,
        "recommended_mode": recommended_mode,
        "confidence": evidence_summary_by_field["confidence"],
        "needs_intent": needs_intent,
        "needs_review": needs_review,
        "safe_for_hard_filter": safe_for_hard_filter,
        "taxonomy_codes": recommended_codes,
        "taxonomy_source": taxonomy_source,
        "provider_filter": filter_payload,
        "provider_boost": boost_payload,
        "conflict_reasons": conflict_reasons,
    }


def _classify_procedure_taxonomy_resolution(
    *,
    reported_code: str,
    clinical_intent: Any,
    evidence_items: list[dict[str, Any]],
    allow_hard_filter: bool,
) -> dict[str, Any]:
    """Classify taxonomy evidence and return filters and review flags."""
    normalized_code = str(reported_code or "").strip().upper()
    intent_codes, intent_source = _taxonomy_codes_for_intent(clinical_intent)
    curated_rule = _taxonomy_rule_for_reported_code(normalized_code)
    curated_codes = tuple(curated_rule.get("taxonomy_codes") or ()) if curated_rule else ()
    is_em_ambiguous = normalized_code in PROCEDURE_TAXONOMY_OFFICE_EM_CODES and not intent_source
    is_known_young_skew = normalized_code in PROCEDURE_TAXONOMY_KNOWN_YOUNG_SKEW_CODES
    evidence_summary_by_field = _procedure_taxonomy_evidence_summary(
        evidence_items,
        is_known_young_skew=is_known_young_skew,
    )
    selection_by_field = _procedure_taxonomy_selection(
        intent_codes,
        intent_source,
        curated_codes,
        curated_rule,
        evidence_summary_by_field,
        is_em_ambiguous=is_em_ambiguous,
        allow_hard_filter=allow_hard_filter,
    )
    bias_notes = [
        "cms_physician_other_practitioners_is_medicare_fee_for_service_only",
        "cells_suppressed_by_cms_are_absent_from_the_aggregate",
    ]
    if is_known_young_skew:
        bias_notes.append("procedure_is_known_to_skew_younger_than_medicare_ffs")
    if not evidence_summary_by_field["is_representative"]:
        bias_notes.append("representativeness_gate_failed")
    evidence_totals_by_metric = evidence_summary_by_field["totals"]

    return {
        **selection_by_field,
        "representativeness": {
            "passed": evidence_summary_by_field["is_representative"],
            "distinct_npis": evidence_totals_by_metric["distinct_npis"],
            "total_services": evidence_totals_by_metric["total_services"],
            "total_beneficiaries": evidence_totals_by_metric["total_beneficiaries"],
            "min_distinct_npis": PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_NPIS,
            "min_total_beneficiaries": PROCEDURE_TAXONOMY_MIN_REPRESENTATIVE_BENEFICIARIES,
            "known_young_skew": is_known_young_skew,
        },
        "bias_notes": bias_notes,
        "curated_rule": curated_rule,
        "intent_source": intent_source,
    }


def _pricing_relation_sql(table_name: str, *, has_guarded_read: bool) -> str:
    return qualified_relation_sql(PRICING_SCHEMA, table_name) if has_guarded_read else f"{PRICING_SCHEMA}.{table_name}"


async def _load_procedure_taxonomy_evidence(
    session, *, year: int, internal_codes: list[int], limit: int
) -> list[dict[str, Any]]:
    """Load provider taxonomy evidence for procedure codes, using cached and fallback sources."""
    if not internal_codes:
        return []
    publication_schema = procedure_taxonomy_publication_schema()
    if publication_schema is not None and len(internal_codes) == 1:
        async with db.reader_session() as evidence_reader:
            published = await _load_published_procedure_taxonomy_evidence(
                evidence_reader, publication_schema, year=year, internal_code=internal_codes[0], limit=limit
            )
        if published:
            return published

    cache_key = _procedure_taxonomy_evidence_cache_key(year, internal_codes, limit)
    has_guarded_read = getattr(session, "info", {}).get("api_reader_verified") is True
    cached_evidence_items = None if has_guarded_read else _procedure_taxonomy_evidence_cache_get(cache_key)
    if cached_evidence_items is not None:
        return cached_evidence_items

    if (
        publication_schema is None
        and len(internal_codes) == 1
        and await _is_table_available(session, PROCEDURE_TAXONOMY_SIGNAL_TABLE_NAME)
    ):
        signal_rel = _pricing_relation_sql(PROCEDURE_TAXONOMY_SIGNAL_TABLE_NAME, has_guarded_read=has_guarded_read)
        signal_items = await _load_signal_taxonomy_evidence(
            session, signal_rel, year=year, internal_code=internal_codes[0], limit=limit
        )
        if signal_items:
            return signal_items if has_guarded_read else _procedure_taxonomy_evidence_cache_set(cache_key, signal_items)

    quality_feature_exists = await _is_table_available(session, QUALITY_FEATURE_TABLE_NAME)
    if quality_feature_exists:
        quality_items = await _load_quality_procedure_taxonomy_evidence(
            session, year=year, internal_codes=internal_codes, limit=limit
        )
        if _has_representative_procedure_taxonomy_evidence(quality_items):
            return (
                quality_items if has_guarded_read else _procedure_taxonomy_evidence_cache_set(cache_key, quality_items)
            )

    query_sql = build_live_procedure_taxonomy_evidence_sql(
        procedure_relation=_pricing_relation_sql(
            PricingProviderProcedure.__tablename__, has_guarded_read=has_guarded_read
        ),
        provider_relation=_pricing_relation_sql(PricingProvider.__tablename__, has_guarded_read=has_guarded_read),
        feature_relation=_pricing_relation_sql(
            QUALITY_FEATURE_TABLE_NAME, has_guarded_read=has_guarded_read and quality_feature_exists
        ),
        npi_taxonomy_relation=f"{PRICING_SCHEMA}.{NPIDataTaxonomy.__tablename__}",
        nucc_relation=f"{PRICING_SCHEMA}.{NUCCTaxonomy.__tablename__}",
        has_quality_feature=quality_feature_exists,
    )
    query_result = await session.execute(
        text(query_sql), {"year": year, "internal_codes": list(internal_codes), "limit": limit}
    )
    evidence_items = [_taxonomy_evidence_item(_row_to_dict(evidence_row)) for evidence_row in query_result]
    return evidence_items if has_guarded_read else _procedure_taxonomy_evidence_cache_set(cache_key, evidence_items)


async def _load_signal_taxonomy_evidence(
    session, relation: str, *, year: int, internal_code: int, limit: int
) -> list[dict[str, Any]]:
    query_sql, query_params = _published_procedure_taxonomy_query(relation, internal_code, year, limit)
    return select_signal_evidence_rows(
        await session.execute(text(query_sql), query_params),
        row_to_dict=_row_to_dict,
        item_builder=_taxonomy_evidence_item,
        is_representative=_has_representative_procedure_taxonomy_evidence,
    )


async def _load_published_procedure_taxonomy_evidence(
    session, publication_schema: str, *, year: int, internal_code: int, limit: int
) -> list[dict[str, Any]]:
    """Read both ranked evidence groups from one published snapshot."""
    relation = qualified_relation_sql(publication_schema, TAXONOMY_SERVING_VIEW)
    return await _load_signal_taxonomy_evidence(session, relation, year=year, internal_code=internal_code, limit=limit)


async def _load_quality_procedure_taxonomy_evidence(
    session,
    *,
    year: int,
    internal_codes: list[int],
    limit: int,
) -> list[dict[str, Any]]:
    """Load procedure taxonomy evidence from precomputed provider quality features."""
    query_params_by_name = {
        "year": year,
        "internal_codes": list(internal_codes),
        "limit": limit,
    }
    relation_names_by_slot = {
        "procedure_relation": PricingProviderProcedure.__tablename__,
        "provider_relation": PricingProvider.__tablename__,
        "feature_relation": QUALITY_FEATURE_TABLE_NAME,
    }
    relations_by_slot = {
        slot: qualified_relation_sql(PRICING_SCHEMA, name)
        if (getattr(session, "info", {}).get("api_reader_verified") is True)
        else f"{PRICING_SCHEMA}.{name}"
        for slot, name in relation_names_by_slot.items()
    }
    query_sql = build_quality_procedure_taxonomy_evidence_sql(
        nucc_relation=f"{PRICING_SCHEMA}.{NUCCTaxonomy.__tablename__}",
        **relations_by_slot,
    )
    query_result = await session.execute(text(query_sql), query_params_by_name)
    return [_taxonomy_evidence_item(_row_to_dict(query_row)) for query_row in query_result]


def _resolved_rx_crosswalk_matches(
    crosswalk_rows: list[dict[str, Any]],
    *,
    expand_codes: bool,
) -> tuple[list[str], list[dict[str, Any]]]:
    resolved_codes: list[str] = []
    crosswalk_matches: list[dict[str, Any]] = []
    for crosswalk_row in crosswalk_rows:
        from_system = str(crosswalk_row.get("from_system") or "").upper()
        to_system = str(crosswalk_row.get("to_system") or "").upper()
        from_code = str(crosswalk_row.get("from_code") or "").upper()
        to_code = str(crosswalk_row.get("to_code") or "").upper()
        resolved_code = None
        if to_system == INTERNAL_RX_CODE_SYSTEM:
            resolved_code = to_code
        elif expand_codes and from_system == INTERNAL_RX_CODE_SYSTEM:
            resolved_code = from_code
        if resolved_code is None:
            continue
        resolved_codes.append(resolved_code)
        crosswalk_matches.append(
            {
                "from_system": from_system,
                "from_code": from_code,
                "to_system": to_system,
                "to_code": to_code,
                "match_type": crosswalk_row.get("match_type"),
                "confidence": crosswalk_row.get("confidence"),
                "source": crosswalk_row.get("source"),
            }
        )
    return resolved_codes, crosswalk_matches


async def _resolve_internal_rx_codes_for_request(
    session,
    rx_code_value: Any,
    args,
    default_system: str = INTERNAL_RX_CODE_SYSTEM,
) -> tuple[list[str], dict[str, Any]]:
    """Resolve an input prescription code to internal codes and crosswalk match metadata."""
    code_crosswalk_table = claims_dictionary_tables(session)[1]
    code_system = _normalize_code_system(args.get("rx_code_system") or args.get("code_system") or default_system)
    code = _normalize_code(rx_code_value, "rx_code")
    expand_codes = _parse_bool(args.get("expand_codes"), "expand_codes", default=False)

    if code_system == INTERNAL_RX_CODE_SYSTEM:
        return [code], {
            "input_code": {"code_system": code_system, "code": code},
            "resolved_codes": [{"code_system": INTERNAL_RX_CODE_SYSTEM, "code": code}],
            "matched_via": [],
            "expanded": bool(expand_codes),
        }

    clauses = [
        and_(
            func.upper(code_crosswalk_table.c.from_system) == code_system,
            func.upper(code_crosswalk_table.c.from_code) == code,
            func.upper(code_crosswalk_table.c.to_system) == INTERNAL_RX_CODE_SYSTEM,
        )
    ]
    if expand_codes:
        clauses.append(
            and_(
                func.upper(code_crosswalk_table.c.to_system) == code_system,
                func.upper(code_crosswalk_table.c.to_code) == code,
                func.upper(code_crosswalk_table.c.from_system) == INTERNAL_RX_CODE_SYSTEM,
            )
        )

    crosswalk_result = await session.execute(select(code_crosswalk_table).where(or_(*clauses)))
    crosswalk_rows = [_row_to_dict(crosswalk_row) for crosswalk_row in crosswalk_result]
    resolved_codes, crosswalk_matches = _resolved_rx_crosswalk_matches(
        crosswalk_rows,
        expand_codes=expand_codes,
    )

    unique_codes = sorted({code_item for code_item in resolved_codes if code_item})
    if not unique_codes:
        raise sanic.exceptions.NotFound("No mapped internal prescription code found")

    return unique_codes, {
        "input_code": {"code_system": code_system, "code": code},
        "resolved_codes": [
            {"code_system": INTERNAL_RX_CODE_SYSTEM, "code": resolved_code} for resolved_code in unique_codes
        ],
        "matched_via": crosswalk_matches,
        "expanded": bool(expand_codes),
    }


async def _resolve_external_rx_codes_for_internal(
    session,
    internal_codes: list[str],
) -> dict[str, dict[str, list[str]]]:
    """Resolve internal prescription codes through the request's pinned dictionary."""
    code_crosswalk_table = claims_dictionary_tables(session)[1]
    normalized_codes = sorted({str(code or "").strip().upper() for code in internal_codes if str(code or "").strip()})
    if not normalized_codes:
        return {}

    external_systems = tuple(RX_EXTERNAL_CODE_PRIORITY)
    query = build_external_rx_crosswalk_query(
        code_crosswalk_table, INTERNAL_RX_CODE_SYSTEM, normalized_codes, external_systems
    )
    crosswalk_result = await session.execute(query)
    crosswalk_rows = [_row_to_dict(crosswalk_row) for crosswalk_row in crosswalk_result]

    external_codes_by_internal: dict[str, dict[str, list[str]]] = {}
    for crosswalk_row in crosswalk_rows:
        from_system = str(crosswalk_row.get("from_system") or "").strip().upper()
        from_code = str(crosswalk_row.get("from_code") or "").strip().upper()
        to_system = str(crosswalk_row.get("to_system") or "").strip().upper()
        to_code = str(crosswalk_row.get("to_code") or "").strip().upper()

        internal_code: str | None = None
        external_system: str | None = None
        external_code: str | None = None

        if from_system == INTERNAL_RX_CODE_SYSTEM and to_system in external_systems:
            internal_code = from_code
            external_system = to_system
            external_code = to_code
        elif to_system == INTERNAL_RX_CODE_SYSTEM and from_system in external_systems:
            internal_code = to_code
            external_system = from_system
            external_code = from_code

        if not internal_code or not external_system or not external_code:
            continue

        external_codes_by_system = external_codes_by_internal.setdefault(
            internal_code,
            {system: [] for system in external_systems},
        )
        if external_code not in external_codes_by_system[external_system]:
            external_codes_by_system[external_system].append(external_code)
    return external_codes_by_internal


def _select_preferred_external_rx_code(
    fallback_system: Any,
    fallback_code: Any,
    *,
    ndc_codes: list[str] | None = None,
    rxnorm_codes: list[str] | None = None,
) -> tuple[str | None, str | None]:
    for code in ndc_codes or []:
        value = str(code or "").strip().upper()
        if value:
            return "NDC", value
    for code in rxnorm_codes or []:
        value = str(code or "").strip().upper()
        if value:
            return "RXNORM", value

    fallback_system_text = str(fallback_system or "").strip().upper() or None
    fallback_code_text = str(fallback_code or "").strip().upper() or None
    return fallback_system_text, fallback_code_text


def _apply_prescription_code_preferences(
    items: list[dict[str, Any]],
    external_codes_by_internal: dict[str, dict[str, list[str]]] | None = None,
) -> None:
    external_codes_by_internal = external_codes_by_internal or {}
    for item in items:
        internal_code = str(item.get("rx_code") or item.get("prescription_code") or "").strip().upper()
        mapped = external_codes_by_internal.get(internal_code, {})
        ndc_codes = mapped.get("NDC") if isinstance(mapped, dict) else None
        rxnorm_codes = mapped.get("RXNORM") if isinstance(mapped, dict) else None

        if ndc_codes:
            item["ndc_code"] = ndc_codes[0]
        if rxnorm_codes:
            item["rxnorm_id"] = rxnorm_codes[0]

        preferred_system, preferred_code = _select_preferred_external_rx_code(
            item.get("prescription_code_system"),
            item.get("prescription_code"),
            ndc_codes=ndc_codes,
            rxnorm_codes=rxnorm_codes,
        )
        item["preferred_prescription_code_system"] = preferred_system
        item["preferred_prescription_code"] = preferred_code


async def _current_source_snapshot_pairs_for_plan(session, plan_fields: dict[str, object]) -> list[tuple[str, str]]:
    try:
        snapshot_pairs = await current_network_snapshots_for_plan(session, plan_fields)
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:
        snapshot_pairs = []
    if snapshot_pairs:
        return snapshot_pairs
    snapshot_id = await current_source_snapshot_id_for_plan(session, plan_fields)
    if not snapshot_id:
        return []
    source_key = str(plan_fields.get("source_key") or "").strip().lower()
    return [(source_key, str(snapshot_id))]


_ALLOWED_AMOUNT_DETAIL_LIMIT = 25
_ALLOWED_AMOUNT_EMPTY_LOCATION_SELECT_SQL = """
    NULL::varchar AS state,
    NULL::varchar AS city,
    NULL::varchar AS zip5,
    NULL::double precision AS distance_miles,
    NULL::text AS address_payload
"""
_ALLOWED_AMOUNT_LOCATION_SELECT_SQL = """
    allowed_location.state,
    allowed_location.city,
    allowed_location.zip5,
    allowed_location.distance_miles,
    allowed_location.address_payload
"""
ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK = "in_network"
ALLOWED_AMOUNT_NETWORK_STATUS_NOT_CONFIRMED = "out_of_network_or_not_confirmed_in_network"
ALLOWED_AMOUNT_NETWORK_STATUS_MIXED = "mixed_network_status"
ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK = "in_network_historical_allowed_amounts"
ALLOWED_AMOUNT_NETWORK_SEMANTICS_OUT_OF_NETWORK = "out_of_network_historical_allowed_amounts"
ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED = "mixed_historical_allowed_amounts"
_ALLOWED_AMOUNT_UNVERIFIED_LOCATION_FIELD_NAMES = frozenset(
    {
        *PTG_NO_DISPLAY_ADDRESS_FIELDS,
        "distance_bucket",
    }
)
_ALLOWED_AMOUNT_CURRENT_SNAPSHOT_SQL = f"""
    SELECT DISTINCT
           allowed_index->>'source_key' AS source_key,
           snapshot.snapshot_id
      FROM {PTG2_SCHEMA}.ptg2_current_source_snapshot allowed_pointer
      JOIN {PTG2_SCHEMA}.ptg2_snapshot snapshot
        ON snapshot.snapshot_id = allowed_pointer.snapshot_id
      CROSS JOIN LATERAL (
           SELECT snapshot.manifest->'allowed_amount_index' AS allowed_index
      ) manifest_contract
      JOIN {PTG2_SCHEMA}.ptg2_allowed_amount_plan plan_coverage
        ON plan_coverage.snapshot_id = snapshot.snapshot_id
       AND plan_coverage.plan_id = ANY(CAST(:plan_ids AS text[]))
       AND (
            :market_type = ''
            OR COALESCE(plan_coverage.plan_market_type, '') = ''
            OR COALESCE(plan_coverage.plan_market_type, '') = :market_type
       )
     WHERE snapshot.status = 'published'
       AND json_typeof(allowed_index) = 'object'
       AND allowed_index->>'contract' = :allowed_contract
       AND allowed_index->>'arch_version' = 'postgres_binary_v3'
       AND allowed_index->>'storage' = 'postgresql'
       AND allowed_index->>'snapshot_scoped' = 'true'
       AND allowed_index->>'current_source_key' = allowed_pointer.source_key
       AND NULLIF(allowed_index->>'source_key', '') IS NOT NULL
       AND (
            :requested_source_key = ''
            OR LOWER(allowed_index->>'source_key') = :requested_source_key
            OR LOWER(allowed_pointer.source_key) = :requested_source_key
       )
     ORDER BY source_key, snapshot.snapshot_id
"""


def _allowed_amount_scope_from_args(
    args: Mapping[str, Any],
) -> tuple[str, str, str, int | None] | None:
    plan_id = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    code = str(args.get("code") or "").strip()
    if not plan_id or not code:
        return None
    code_system = str(args.get("code_system") or _reported_procedure_code_system(code) or "").strip().upper()
    npi_filter = _parse_int(args.get("npi") or None, "npi", minimum=1)
    return plan_id, code, code_system, npi_filter


def _supports_allowed_amount_fallback(
    args: Mapping[str, Any],
) -> bool:
    """Return whether allowed evidence can preserve every requested predicate."""

    return not any(
        args.get(parameter_name) not in (None, "", "null")
        for parameter_name in (
            "rate",
            "negotiated_rate",
            "rate_tolerance",
            "negotiated_rate_tolerance",
        )
    )


async def _current_allowed_amount_snapshots_for_plan(
    session,
    args: Mapping[str, Any],
    *,
    plan_id: str,
) -> list[dict[str, Any]]:
    """Resolve published allowed snapshots from their isolated current pointers."""

    query_parameter_map = {
        "allowed_contract": PTG2_ALLOWED_AMOUNT_CONTRACT,
        "market_type": str(args.get("plan_market_type") or args.get("market_type") or "").strip().lower(),
        "plan_ids": list(ein_plan_id_variants(plan_id)),
        "requested_source_key": str(args.get("source_key") or "").strip().lower(),
    }
    snapshot_result = await session.execute(
        text(_ALLOWED_AMOUNT_CURRENT_SNAPSHOT_SQL),
        query_parameter_map,
    )
    current_snapshots: list[dict[str, Any]] = []
    seen_snapshot_identities: set[tuple[str, str]] = set()
    for snapshot_row in snapshot_result:
        snapshot_by_field = _row_to_dict(snapshot_row)
        source_key = str(snapshot_by_field.get("source_key") or "").strip().lower()
        snapshot_id = str(snapshot_by_field.get("snapshot_id") or "").strip()
        if not source_key or not snapshot_id:
            continue
        snapshot_identity = (source_key, snapshot_id)
        if snapshot_identity in seen_snapshot_identities:
            continue
        seen_snapshot_identities.add(snapshot_identity)
        current_snapshots.append(
            {
                "source_key": source_key,
                "snapshot_id": snapshot_id,
            }
        )
    return current_snapshots


async def _allowed_amount_address_table(
    session,
    args: Mapping[str, Any],
) -> str | None:
    from api.provider_allowed_amount_policy import allowed_address_relation, current_network_address_scope

    if current_network_address_scope() is not None:
        return allowed_address_relation(PTG2_SCHEMA)
    if not _has_allowed_amount_address_filter(args) and not parse_min_address_sources(args):
        return None
    has_geo_filter = any(args.get(parameter_name) not in (None, "", "null") for parameter_name in ("lat", "long"))
    has_zip_filter = bool(_normalize_zip5(args.get("zip5") or args.get("zip")))
    has_spatial_filter = has_geo_filter or has_zip_filter
    address_table = await _ptg2_address_serving_table(
        session,
        PTG2_UNIFIED_ADDRESS_COLUMNS,
        require_legacy_available=True,
    )
    if not _is_unified_address_table(address_table):
        raise PTG2ManifestArtifactError("Allowed-amount location filtering requires unified source-backed addresses")
    if has_spatial_filter:
        if not await is_provider_address_geo_capability_available(
            session,
            schema_name=PTG2_SCHEMA,
        ):
            raise PTG2ManifestArtifactError("Allowed-amount spatial filtering requires canonical ZIP geometry")
    return address_table


def _has_allowed_amount_address_filter(args: Mapping[str, Any]) -> bool:
    return any(
        args.get(parameter_name) not in (None, "", "null")
        for parameter_name in (
            "state",
            "city",
            "zip5",
            "zip",
            "lat",
            "long",
            "radius",
            "radius_miles",
        )
    )


def _allowed_amount_payment_filter_params(
    args: Mapping[str, Any],
) -> dict[str, Any]:
    service_codes = _normalize_filter_string_list(
        args.get("pos") or args.get("place_of_service") or args.get("service_code"),
        code_system="POS",
    )
    modifier_codes = sorted(
        _normalize_filter_string_list(
            args.get("modifier") or args.get("modifiers") or args.get("billing_code_modifier"),
            upper=True,
        )
    )
    return {
        "has_service_codes": bool(service_codes),
        "service_codes": service_codes,
        "has_modifier_codes": bool(modifier_codes),
        "modifier_codes": modifier_codes,
    }


def _allowed_amount_geo_sql(
    args: Mapping[str, Any],
    *,
    uses_unified_addresses: bool,
    parameter_map: dict[str, Any],
) -> tuple[str, list[str]]:
    """Return distance projection and geo predicates for allowed evidence."""

    has_geo_filter = all(args.get(parameter_name) not in (None, "", "null") for parameter_name in ("lat", "long"))
    if not has_geo_filter:
        return "NULL::double precision", []
    geo_latitude = _as_float(args.get("lat"))
    geo_longitude = _as_float(args.get("long"))
    if geo_latitude is None or geo_longitude is None:
        return "NULL::double precision", []
    geo_radius = _as_float(args.get("radius_miles"))
    parameter_map.update(
        allowed_geo_lat=geo_latitude,
        allowed_geo_long=geo_longitude,
        allowed_geo_radius_miles=(geo_radius if geo_radius is not None else 10.0),
    )
    distance_sql = _ptg2_geo_distance_miles_sql(
        "addr.lat::float8",
        "addr.long::float8",
    ).replace(":geo_", ":allowed_geo_")
    if uses_unified_addresses:
        return distance_sql, [
            "addr.lat IS NOT NULL",
            "addr.long IS NOT NULL",
            "COALESCE(addr.address_precision, '') <> 'city_zip'",
            _ptg2_geo_dwithin_sql(
                "addr.lat",
                "addr.long",
            ).replace(":geo_", ":allowed_geo_"),
        ]
    return distance_sql, [f"{distance_sql} <= CAST(:allowed_geo_radius_miles AS double precision)"]


def _allowed_amount_spatial_filter_sql(
    request_arg_map: Mapping[str, Any],
    *,
    uses_unified_addresses: bool,
    parameter_map: dict[str, Any],
    office_inputs=None,
) -> tuple[str, list[str]]:
    """Build spatial predicates shared by allowed-amount page and count SQL."""

    distance_sql, geo_predicates = _allowed_amount_geo_sql(
        request_arg_map,
        uses_unified_addresses=uses_unified_addresses,
        parameter_map=parameter_map,
    )
    zip5 = _normalize_zip5(request_arg_map.get("zip5") or request_arg_map.get("zip"))
    zip_predicate = None
    if zip5:
        parameter_map["allowed_zip5"] = zip5
        zip_sql = _ptg2_address_zip5_sql(
            "addr",
            unified=uses_unified_addresses,
        )
        zip_predicate = f"{zip_sql} = :allowed_zip5"
    if uses_unified_addresses and (zip_predicate or geo_predicates):
        if office_inputs is not None:
            from api.provider_allowed_amount_policy import allowed_spatial_predicate

            coherence_sql = allowed_spatial_predicate(office_inputs, PTG2_SCHEMA, zip_predicate, geo_predicates)
            return distance_sql, [coherence_sql] if coherence_sql else []
        coherence_sql = provider_address_location_filter_sql(
            "addr",
            schema_name=PTG2_SCHEMA,
            exact_zip_predicate=zip_predicate,
            radius_predicates=geo_predicates,
        )
        return distance_sql, [coherence_sql] if coherence_sql else []
    if zip_predicate:
        legacy_spatial_sql = (
            f"({zip_predicate} OR ({' AND '.join(geo_predicates)}))" if geo_predicates else zip_predicate
        )
        return distance_sql, [legacy_spatial_sql]
    return distance_sql, geo_predicates


def _allowed_amount_location_join_sql(
    *,
    address_table: str,
    uses_unified_addresses: bool,
    address_predicates: list[str],
    address_rank_sql: str | None,
    distance_sql: str,
    reference_join_sql: str = "",
) -> str:
    from api.provider_allowed_amount_policy import allowed_location_join_sql

    return allowed_location_join_sql(
        address_table=address_table,
        zip5_sql=_ptg2_address_zip5_sql("addr", unified=uses_unified_addresses),
        address_predicates=address_predicates,
        address_rank_sql=address_rank_sql,
        distance_sql=distance_sql,
        reference_join_sql=reference_join_sql,
    )


def _allowed_amount_office_npi_sql(args, uses_unified_addresses):
    if uses_unified_addresses and parse_min_address_sources(args) and not _has_allowed_amount_address_filter(args):
        return "COALESCE(addr.npi, addr.inferred_npi)"
    return "addr.npi"


def _allowed_amount_location_sql(
    args: Mapping[str, Any],
    *,
    address_table: str | None,
    parameter_map: dict[str, Any],
    office_inputs=None,
) -> tuple[str, str, str]:
    """Build one indexed per-NPI address lookup and its required-match clause."""

    if not address_table:
        required_sql = "AND FALSE" if parse_min_address_sources(args) else ""
        return "", _ALLOWED_AMOUNT_EMPTY_LOCATION_SELECT_SQL, required_sql
    uses_unified_addresses = office_inputs is not None or _is_unified_address_table(address_table)
    parameter_map["allowed_address_types"] = (
        ["practice", "primary", "secondary", "site"] if uses_unified_addresses else ["primary", "secondary"]
    )
    address_predicates = [
        f"{_allowed_amount_office_npi_sql(args, uses_unified_addresses)} = provider_rollup.npi",
        "addr.type = ANY(CAST(:allowed_address_types AS varchar[]))",
    ]
    if uses_unified_addresses and _has_allowed_amount_address_filter(args):
        if office_inputs is not None:
            from api.provider_allowed_amount_policy import allowed_geo_evidence

            address_predicates.append(allowed_geo_evidence(office_inputs, PTG2_SCHEMA))
        else:
            address_predicates.append(_ptg2_geo_assured_address_sql("addr"))
    minimum_sources = _append_allowed_amount_text_location_filters(
        args,
        parameter_map,
        address_predicates,
        uses_unified_addresses=uses_unified_addresses,
    )
    distance_sql, spatial_predicates = _allowed_amount_spatial_filter_sql(
        args,
        uses_unified_addresses=uses_unified_addresses,
        parameter_map=parameter_map,
        office_inputs=office_inputs,
    )
    if uses_unified_addresses and _has_allowed_amount_address_filter(args) and not spatial_predicates:
        address_predicates.append(f"NOT {postal_box_address_sql('addr')}")
    address_predicates.extend(spatial_predicates)
    from api.provider_allowed_amount_policy import allowed_geo_joins

    join_sql = _allowed_amount_location_join_sql(
        address_table=address_table,
        uses_unified_addresses=uses_unified_addresses,
        address_predicates=address_predicates,
        address_rank_sql=(None if _has_allowed_amount_address_filter(args) else address_display_rank_sql("addr")),
        distance_sql=distance_sql,
        reference_join_sql=("\n" + allowed_geo_joins(office_inputs, PTG2_SCHEMA) if office_inputs is not None else ""),
    )
    required_sql = (
        "AND allowed_location.npi IS NOT NULL"
        if office_inputs is not None or _has_allowed_amount_address_filter(args) or minimum_sources
        else ""
    )
    return join_sql, _ALLOWED_AMOUNT_LOCATION_SELECT_SQL, required_sql


def _append_allowed_amount_text_location_filters(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
    address_predicates: list[str],
    *,
    uses_unified_addresses=False,
) -> int:
    minimum_sources = parse_min_address_sources(args)
    if minimum_sources:
        address_predicates.append(
            address_source_filter_sql("addr", minimum_sources, has_source_count=uses_unified_addresses)
        )
        parameter_map["min_address_sources"] = minimum_sources
    state_code = str(args.get("state") or "").strip().upper()
    city_name = str(args.get("city") or "").strip().upper()
    if state_code:
        parameter_map["allowed_state"] = state_code
        address_predicates.append("UPPER(COALESCE(addr.state_name, '')) = :allowed_state")
    if city_name:
        parameter_map["allowed_city"] = city_name
        address_predicates.append("UPPER(COALESCE(addr.city_name, '')) = :allowed_city")
    return minimum_sources


def _allowed_amount_provider_sex_filter_sql(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
) -> str:
    """Build the canonical provider-sex predicate for allowed evidence."""

    provider_sex_code = normalize_provider_sex_code(args.get("provider_sex_code"))
    if provider_sex_code is None:
        return ""
    parameter_map["allowed_provider_sex_code"] = provider_sex_code
    return "npi_data.provider_sex_code = :allowed_provider_sex_code"


def _allowed_amount_base_provider_predicates(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
) -> list[str]:
    """Return the shared non-taxonomy provider predicates."""

    provider_sex_predicate = _allowed_amount_provider_sex_filter_sql(
        args,
        parameter_map,
    )
    return [provider_sex_predicate] if provider_sex_predicate else []


def _allowed_amount_provider_filter_sql(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
) -> str:
    """Build demographic and taxonomy predicates for allowed evidence."""

    predicates = _allowed_amount_base_provider_predicates(args, parameter_map)
    specialty_filter = resolve_provider_specialty_filter(args)
    if specialty_filter.is_active:
        predicates.append(
            provider_specialty_taxonomy_exists_sql(
                "provider_rollup.npi",
                parameter_map,
                "allowed_amount_specialty",
                specialty_filter,
                schema=PTG2_SCHEMA,
            )
        )
    exact_taxonomy_by_field = {
        "classification": args.get("taxonomy_classification"),
        "specialization": args.get("taxonomy_specialization"),
        "section": args.get("taxonomy_section"),
    }
    exact_taxonomy_by_field = {
        field_name: str(field_value).strip()
        for field_name, field_value in exact_taxonomy_by_field.items()
        if str(field_value or "").strip()
    }
    if exact_taxonomy_by_field:
        exact_predicates = ["allowed_exact_taxonomy.npi = provider_rollup.npi"]
        if _parse_bool(
            args.get("primary_only"),
            "primary_only",
            default=True,
        ):
            exact_predicates.append(
                "UPPER(COALESCE(allowed_exact_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'"
            )
        for field_name, field_value in exact_taxonomy_by_field.items():
            parameter_name = f"allowed_taxonomy_{field_name}"
            parameter_map[parameter_name] = field_value
            exact_predicates.append(f"LOWER(COALESCE(allowed_nucc.{field_name}, '')) = LOWER(:{parameter_name})")
        predicates.append(
            f"""EXISTS (
                SELECT 1
                  FROM {PTG2_SCHEMA}.npi_taxonomy allowed_exact_taxonomy
                  JOIN {PTG2_SCHEMA}.nucc_taxonomy allowed_nucc
                    ON allowed_nucc.code = allowed_exact_taxonomy.healthcare_provider_taxonomy_code
                 WHERE {" AND ".join(exact_predicates)}
            )"""
        )
    return "".join(f"\n          AND {predicate}" for predicate in predicates)


_ALLOWED_AMOUNT_SCOPE_CTES_SQL = f"""
        current_snapshots AS MATERIALIZED (
            SELECT current_snapshot.snapshot_id,
                   current_snapshot.source_key,
                   current_snapshot.plan_id,
                   current_snapshot.plan_market_type
              FROM unnest(
                       CAST(:snapshot_ids AS text[]),
                       CAST(:source_keys AS text[]),
                       CAST(:plan_ids AS text[]),
                       CAST(:plan_market_types AS text[])
                   ) AS current_snapshot(
                       snapshot_id,
                       source_key,
                       plan_id,
                       plan_market_type
                   )
              JOIN {PTG2_SCHEMA}.ptg2_snapshot snapshot
                ON snapshot.snapshot_id = current_snapshot.snapshot_id
             WHERE snapshot.status = 'published'
               AND (
                    :allow_release_snapshot
                    OR EXISTS (
                        SELECT 1
                          FROM {PTG2_SCHEMA}.ptg2_current_source_snapshot allowed_pointer
                         WHERE allowed_pointer.snapshot_id = snapshot.snapshot_id
                           AND allowed_pointer.source_key
                               = snapshot.manifest
                                   ->'allowed_amount_index'->>'current_source_key'
                    )
               )
               AND snapshot.manifest->'allowed_amount_index'->>'contract'
                   = :allowed_contract
               AND snapshot.manifest->'allowed_amount_index'->>'arch_version'
                   = 'postgres_binary_v3'
               AND snapshot.manifest->'allowed_amount_index'->>'storage'
                   = 'postgresql'
               AND snapshot.manifest->'allowed_amount_index'->>'snapshot_scoped'
                   = 'true'
               AND LOWER(COALESCE(
                       snapshot.manifest
                           ->'allowed_amount_index'->>'source_key',
                       ''
                   )) = LOWER(current_snapshot.source_key)
        ),
        eligible_items AS MATERIALIZED (
            SELECT DISTINCT
                   allowed_item.snapshot_id,
                   current_snapshot.source_key,
                   snapshot.import_run_id,
                   allowed_item.allowed_item_hash,
                   plan_coverage.plan_id,
                   plan_coverage.plan_market_type,
                   allowed_item.billing_code_type,
                   allowed_item.billing_code,
                   allowed_item.name,
                   allowed_item.description
              FROM current_snapshots current_snapshot
              JOIN {PTG2_SCHEMA}.ptg2_snapshot snapshot
                ON snapshot.snapshot_id = current_snapshot.snapshot_id
              JOIN {PTG2_SCHEMA}.ptg2_allowed_amount_plan plan_coverage
                ON plan_coverage.snapshot_id = snapshot.snapshot_id
               AND plan_coverage.plan_id = current_snapshot.plan_id
               AND (
                    current_snapshot.plan_market_type = ''
                    OR COALESCE(plan_coverage.plan_market_type, '') = ''
                    OR COALESCE(plan_coverage.plan_market_type, '')
                       = current_snapshot.plan_market_type
               )
              JOIN {PTG2_SCHEMA}.ptg2_allowed_amount_item allowed_item
                ON allowed_item.snapshot_id = plan_coverage.snapshot_id
               AND allowed_item.file_id = plan_coverage.file_id
               AND allowed_item.billing_code = :code
               AND (
                    :code_system = ''
                    OR UPPER(COALESCE(allowed_item.billing_code_type, ''))
                       = :code_system
               )
             WHERE snapshot.status = 'published'
               AND snapshot.manifest->'allowed_amount_index'->>'contract'
                   = :allowed_contract
               AND snapshot.manifest->'allowed_amount_index'->>'arch_version'
                   = 'postgres_binary_v3'
               AND snapshot.manifest->'allowed_amount_index'->>'storage'
                   = 'postgresql'
               AND snapshot.manifest->'allowed_amount_index'->>'snapshot_scoped'
                   = 'true'
        ),
        matching_evidence AS MATERIALIZED (
            SELECT
                expanded.npi::bigint AS npi,
                eligible_item.snapshot_id,
                eligible_item.source_key,
                eligible_item.import_run_id,
                eligible_item.plan_id,
                eligible_item.plan_market_type,
                eligible_item.billing_code_type,
                eligible_item.billing_code,
                eligible_item.name,
                eligible_item.description,
                allowed_payment.tin_type,
                allowed_payment.tin_value,
                allowed_payment.service_code,
                allowed_payment.billing_class,
                allowed_payment.setting,
                allowed_payment.allowed_amount::double precision
                    AS allowed_amount,
                allowed_payment.billing_code_modifier,
                allowed_payment.network_status,
                allowed_payment.network_semantics,
                provider_payment.billed_charge::double precision
                    AS billed_charge
              FROM eligible_items eligible_item
              JOIN {PTG2_SCHEMA}.ptg2_allowed_amount_payment allowed_payment
                ON allowed_payment.snapshot_id = eligible_item.snapshot_id
               AND allowed_payment.allowed_item_hash
                   = eligible_item.allowed_item_hash
              JOIN {PTG2_SCHEMA}.ptg2_allowed_amount_provider_payment
                   provider_payment
                ON provider_payment.snapshot_id = allowed_payment.snapshot_id
               AND provider_payment.payment_hash
                   = allowed_payment.payment_hash
               AND (
                    CAST(:npi AS bigint) IS NULL
                    OR provider_payment.npi
                       @> ARRAY[CAST(:npi AS bigint)]
               )
              CROSS JOIN LATERAL unnest(provider_payment.npi)
                   AS expanded(npi)
             WHERE expanded.npi > 0
               AND (
                    CAST(:npi AS bigint) IS NULL
                    OR expanded.npi = CAST(:npi AS bigint)
               )
               AND (
                    NOT :has_service_codes
                    OR EXISTS (
                        SELECT 1
                          FROM unnest(
                               COALESCE(
                                   allowed_payment.service_code,
                                   ARRAY[]::varchar[]
                               )
                          ) service_code(value)
                         WHERE UPPER(BTRIM(service_code.value))
                               = ANY(CAST(:service_codes AS text[]))
                    )
               )
               AND (
                    NOT :has_modifier_codes
                    OR (
                        SELECT array_agg(
                                   DISTINCT UPPER(BTRIM(modifier.value))
                                   ORDER BY UPPER(BTRIM(modifier.value))
                               )
                          FROM unnest(
                               COALESCE(
                                   allowed_payment.billing_code_modifier,
                                   ARRAY[]::varchar[]
                               )
                          ) modifier(value)
                         WHERE NULLIF(BTRIM(modifier.value), '') IS NOT NULL
                    ) = CAST(:modifier_codes AS text[])
               )
        )
"""


_ALLOWED_AMOUNT_PAGE_SQL_TEMPLATE = f"""
    WITH {_ALLOWED_AMOUNT_SCOPE_CTES_SQL},
    provider_rollup AS MATERIALIZED (
        SELECT
            evidence.npi,
            MIN(evidence.allowed_amount) AS allowed_amount_min,
            MAX(evidence.allowed_amount) AS allowed_amount_max,
            AVG(evidence.allowed_amount) AS allowed_amount_avg,
            MIN(evidence.billed_charge) AS billed_charge_min,
            MAX(evidence.billed_charge) AS billed_charge_max,
            COUNT(*)::bigint AS evidence_count,
            array_agg(DISTINCT evidence.network_status)
                AS network_statuses,
            array_agg(DISTINCT evidence.network_semantics)
                AS network_semantics_values,
            array_agg(DISTINCT evidence.source_key) AS source_keys,
            array_agg(DISTINCT evidence.snapshot_id) AS snapshot_ids,
            array_agg(DISTINCT evidence.import_run_id) AS import_run_ids
          FROM matching_evidence evidence
         GROUP BY evidence.npi
    ),
    filtered_providers AS MATERIALIZED (
        SELECT
            provider_rollup.*,
            __PROVIDER_NAME_SQL__ AS provider_name,
            npi_data.provider_sex_code,
            __LOCATION_SELECT_SQL__
          FROM provider_rollup
          LEFT JOIN {PTG2_SCHEMA}.npi npi_data
            ON npi_data.npi = provider_rollup.npi
          __LOCATION_JOIN_SQL__
         WHERE TRUE
               __LOCATION_REQUIRED_SQL__
               __PROVIDER_FILTER_SQL__
    ),
    provider_page AS MATERIALIZED (
        SELECT *
          FROM filtered_providers
         ORDER BY
               distance_miles ASC NULLS LAST,
               allowed_amount_min ASC NULLS LAST,
               provider_name ASC NULLS LAST,
               npi ASC
         LIMIT :limit
        OFFSET :offset
    ),
    result_summary AS (
        SELECT
            COUNT(DISTINCT filtered_provider.npi)::bigint AS total,
            array_agg(DISTINCT evidence.network_status)
                FILTER (WHERE evidence.npi IS NOT NULL)
                AS network_statuses,
            array_agg(DISTINCT evidence.network_semantics)
                FILTER (WHERE evidence.npi IS NOT NULL)
                AS network_semantics_values,
            COALESCE(
                jsonb_agg(
                    DISTINCT jsonb_build_object(
                        'source_key', evidence.source_key,
                        'snapshot_id', evidence.snapshot_id,
                        'plan_id', evidence.plan_id,
                        'plan_market_type', evidence.plan_market_type,
                        'source_file_import_id',
                            regexp_replace(
                                COALESCE(evidence.import_run_id, ''),
                                '^ptg2:',
                                ''
                            )
                    )
                ) FILTER (WHERE evidence.npi IS NOT NULL),
                '[]'::jsonb
            )::text AS source_rows_json
          FROM filtered_providers filtered_provider
          LEFT JOIN matching_evidence evidence
            ON evidence.npi = filtered_provider.npi
    )
    SELECT
        result_summary.total,
        result_summary.network_statuses AS result_network_statuses,
        result_summary.network_semantics_values
            AS result_network_semantics_values,
        result_summary.source_rows_json,
        provider_page.*,
        COALESCE(
            allowed_taxonomy.taxonomy_codes,
            ARRAY[]::varchar[]
        ) AS taxonomy_codes,
        COALESCE(
            allowed_taxonomy.specialties,
            ARRAY[]::varchar[]
        ) AS specialties,
        COALESCE(
            allowed_taxonomy.classifications,
            ARRAY[]::varchar[]
        ) AS classifications,
        COALESCE(
            allowed_taxonomy.specializations,
            ARRAY[]::varchar[]
        ) AS specializations,
        allowed_taxonomy.primary_specialty,
        allowed_taxonomy.primary_specialization
      FROM result_summary
      LEFT JOIN provider_page ON TRUE
      __TAXONOMY_SUMMARY_SQL__
     ORDER BY
           provider_page.distance_miles ASC NULLS LAST,
           provider_page.allowed_amount_min ASC NULLS LAST,
           provider_page.provider_name ASC NULLS LAST,
           provider_page.npi ASC
"""


def _allowed_amount_page_sql(
    args: Mapping[str, Any],
    *,
    address_table: str | None,
    parameter_map: dict[str, Any],
    office_inputs=None,
) -> Any:
    """Build the exact provider page query after adding request parameters."""

    location_join_sql, location_select_sql, location_required_sql = _allowed_amount_location_sql(
        args,
        address_table=address_table,
        parameter_map=parameter_map,
        office_inputs=office_inputs,
    )
    replacement_sql_by_marker = {
        "__PROVIDER_NAME_SQL__": _ptg2_provider_name_sql("npi_data"),
        "__LOCATION_SELECT_SQL__": location_select_sql,
        "__LOCATION_JOIN_SQL__": location_join_sql,
        "__LOCATION_REQUIRED_SQL__": location_required_sql,
        "__PROVIDER_FILTER_SQL__": _allowed_amount_provider_filter_sql(
            args,
            parameter_map,
        ),
        "__TAXONOMY_SUMMARY_SQL__": (
            _provider_taxonomy_summary_lateral_sql(
                "provider_page.npi",
                alias="allowed_taxonomy",
            )
        ),
    }
    page_sql = _ALLOWED_AMOUNT_PAGE_SQL_TEMPLATE
    for marker, replacement_sql in replacement_sql_by_marker.items():
        page_sql = page_sql.replace(marker, replacement_sql)
    if office_inputs is not None:
        for role in ("npi_taxonomy", "nucc_taxonomy", "npi"):
            for operation in ("FROM", "JOIN"):
                page_sql = page_sql.replace(
                    f"{operation} {PTG2_SCHEMA}.{role} ", f"{operation} ONLY {office_inputs.relation(role)} "
                )
    return text(page_sql)


def _allowed_amount_detail_sql() -> Any:
    from api.provider_allowed_amount_policy import allowed_detail_statement

    return allowed_detail_statement(_ALLOWED_AMOUNT_SCOPE_CTES_SQL)


def _allowed_amount_query_params(
    args: Mapping[str, Any],
    pagination,
    *,
    plan_id: str,
    code: str,
    code_system: str,
    npi: int | None,
    current_snapshots: list[dict[str, Any]],
) -> dict[str, Any]:
    requested_market_type = str(args.get("plan_market_type") or args.get("market_type") or "").strip().lower()
    physical_binding_tuples: list[tuple[str, str, str, str]] = []
    seen_binding_tuples: set[tuple[str, str, str, str]] = set()
    for snapshot_by_field in current_snapshots:
        binding_plan_id = str(snapshot_by_field.get("plan_id") or plan_id).strip()
        binding_market_type = (
            str(
                snapshot_by_field.get(
                    "plan_market_type",
                    requested_market_type,
                )
                or ""
            )
            .strip()
            .lower()
        )
        for plan_id_variant in ein_plan_id_variants(binding_plan_id):
            binding_tuple = (
                str(snapshot_by_field["snapshot_id"]),
                str(snapshot_by_field["source_key"]),
                plan_id_variant,
                binding_market_type,
            )
            if binding_tuple in seen_binding_tuples:
                continue
            seen_binding_tuples.add(binding_tuple)
            physical_binding_tuples.append(binding_tuple)
    parameter_map = {
        "allowed_contract": PTG2_ALLOWED_AMOUNT_CONTRACT,
        "snapshot_ids": [binding_tuple[0] for binding_tuple in physical_binding_tuples],
        "source_keys": [binding_tuple[1] for binding_tuple in physical_binding_tuples],
        "plan_ids": [binding_tuple[2] for binding_tuple in physical_binding_tuples],
        "plan_market_types": [binding_tuple[3] for binding_tuple in physical_binding_tuples],
        "allow_release_snapshot": bool(str(args.get("plan_release_id") or "").strip()),
        "code": code,
        "code_system": code_system,
        "npi": npi,
        "limit": max(int(getattr(pagination, "limit", 25) or 25), 1),
        "offset": max(int(getattr(pagination, "offset", 0) or 0), 0),
    }
    parameter_map.update(_allowed_amount_payment_filter_params(args))
    return parameter_map


async def _allowed_amount_detail_rows_for_page(
    session,
    query_parameter_map: Mapping[str, Any],
    provider_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    page_npis = [int(provider_by_field["npi"]) for provider_by_field in provider_rows]
    if not page_npis:
        return []
    detail_parameter_map = dict(query_parameter_map)
    detail_parameter_map.update(
        {
            "page_npis": page_npis,
            "detail_limit": _ALLOWED_AMOUNT_DETAIL_LIMIT,
        }
    )
    detail_result = await session.execute(
        _allowed_amount_detail_sql(),
        detail_parameter_map,
    )
    return [_row_to_dict(detail_by_field) for detail_by_field in detail_result]


def _allowed_amount_network_context_from_summary(
    summary_by_field: Mapping[str, Any],
) -> dict[str, str]:
    return _allowed_amount_network_context(
        [
            {
                "network_status": network_status,
                "network_semantics": network_semantics,
            }
            for network_status in (summary_by_field.get("result_network_statuses") or [])
            for network_semantics in (summary_by_field.get("result_network_semantics_values") or [None])
        ]
    )


def _allowed_amount_provider_items_from_rows(
    provider_rows: list[dict[str, Any]],
    detail_rows: list[dict[str, Any]],
    *,
    code: str,
    code_system: str,
) -> list[dict[str, Any]]:
    detail_rows_by_npi = _allowed_amount_rows_by_npi(detail_rows)
    return [
        _allowed_amount_provider_item(
            npi=int(provider_by_field["npi"]),
            payment_rows=detail_rows_by_npi.get(
                int(provider_by_field["npi"]),
                [],
            ),
            provider_by_field=provider_by_field,
            code=code,
            code_system=code_system,
        )
        for provider_by_field in provider_rows
    ]


def _allowed_amount_search_response(
    args: Mapping[str, Any],
    pagination,
    *,
    total: int,
    provider_items: list[dict[str, Any]],
    evidence_sources: list[dict[str, Any]],
    network_context: Mapping[str, str],
    search_scope: tuple[str, str, str, int | None],
) -> dict[str, Any]:
    plan_id, code, code_system, _npi_filter = search_scope
    offset = max(int(getattr(pagination, "offset", 0) or 0), 0)
    limit = max(int(getattr(pagination, "limit", 25) or 25), 1)
    resolved_snapshot_ids = sorted(
        {
            str(source_by_field.get("snapshot_id"))
            for source_by_field in evidence_sources
            if source_by_field.get("snapshot_id")
        }
    )
    return {
        "result_state": "allowed_amounts_found",
        "pricing_scope": "plan_scoped_allowed_amounts",
        "resolved": True,
        "resolved_snapshot_id": (resolved_snapshot_ids[0] if len(resolved_snapshot_ids) == 1 else None),
        "resolved_snapshot_ids": resolved_snapshot_ids,
        "items": provider_items,
        "pagination": {
            "total": total,
            "limit": limit,
            "offset": offset,
            "page": (offset // limit) + 1,
            "has_more": offset + len(provider_items) < total,
            "total_is_exact": True,
        },
        "query": _allowed_amount_response_query(
            args,
            evidence_sources=evidence_sources,
            network_context=network_context,
            plan_id=plan_id,
            code=code,
            code_system=code_system,
        ),
        "sources": _allowed_amount_response_sources(
            evidence_sources,
            network_context,
        ),
        "warnings": [_allowed_amount_warning(network_context)],
    }


def _allowed_amount_no_match_response(
    args: Mapping[str, Any],
    pagination,
    selection: PlanReleaseServingSelection,
    *,
    search_scope: tuple[str, str, str, int | None],
) -> dict[str, Any]:
    """Return a resolved empty result for an exact canonical release."""

    from api.provider_allowed_amount_policy import allowed_contributors

    plan_id, code, code_system, _npi_filter = search_scope
    binding_sources = [
        {
            "source_key": binding.source_key,
            "snapshot_id": binding.snapshot_id,
            "plan_id": binding.plan_id,
            "plan_market_type": binding.plan_market_type,
            "role": binding.role,
        }
        for binding in allowed_contributors(selection, args)
    ]
    network_context = _allowed_amount_network_context(())
    query_by_field = _allowed_amount_response_query(
        args,
        evidence_sources=binding_sources,
        network_context=network_context,
        plan_id=plan_id,
        code=code,
        code_system=code_system,
    )
    query_by_field["status"] = "no_match"
    response_by_field = {
        "result_state": _ptg2_empty_result_state(
            "no_match",
            has_location_filter=_has_ptg2_location_filter(args),
        ),
        "pricing_scope": "plan_scoped_allowed_amounts",
        "resolved": True,
        "items": [],
        "pagination": _empty_allowed_amount_pagination(pagination),
        "query": query_by_field,
        "sources": _allowed_amount_response_sources(
            binding_sources,
            network_context,
        ),
        "warnings": [],
    }
    return annotate_plan_release_response(response_by_field, selection) or response_by_field


def _empty_allowed_amount_pagination(pagination) -> dict[str, Any]:
    return {
        "total": 0,
        "limit": max(int(getattr(pagination, "limit", 25) or 25), 1),
        "offset": max(int(getattr(pagination, "offset", 0) or 0), 0),
        "page": max(int(getattr(pagination, "page", 1) or 1), 1),
        "has_more": False,
        "total_is_exact": True,
    }


async def _allowed_amount_page_rows(
    session,
    args: Mapping[str, Any],
    pagination,
    *,
    search_scope: tuple[str, str, str, int | None],
    current_snapshots: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]] | None:
    from api.provider_allowed_amount_policy import allowed_office_inputs, allowed_policy_parameters

    plan_id, code, code_system, npi_filter = search_scope
    try:
        office_inputs = await allowed_office_inputs(session)
    except PlanPricingProjectionUnavailable as error:
        raise sanic.exceptions.ServiceUnavailable("Managed allowed offices are unavailable.") from error
    async with (
        provider_address_geo_references(session, schema_name=PTG2_SCHEMA, request_args=args)
        if office_inputs is None
        else nullcontext()
    ):
        address_table = await _allowed_amount_address_table(session, args)
        if _has_allowed_amount_address_filter(args) and not address_table:
            return None
        query_parameter_map = _allowed_amount_query_params(
            args,
            pagination,
            plan_id=plan_id,
            code=code,
            code_system=code_system,
            npi=npi_filter,
            current_snapshots=current_snapshots,
        )
        query_parameter_map = allowed_policy_parameters(query_parameter_map)
        page_query = _allowed_amount_page_sql(
            args,
            address_table=address_table,
            parameter_map=query_parameter_map,
            office_inputs=office_inputs,
        )
        page_result = await session.execute(page_query, query_parameter_map)
        return (
            [_row_to_dict(page_by_field) for page_by_field in page_result],
            query_parameter_map,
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
    _plan_id, code, code_system, _npi_filter = search_scope
    if not page_rows:
        return None
    summary_by_field = page_rows[0]
    total = _as_int(summary_by_field.get("total")) or 0
    if total <= 0:
        return None
    provider_rows = [
        provider_by_field for provider_by_field in page_rows if (_as_int(provider_by_field.get("npi")) or 0) > 0
    ]
    detail_rows = await _allowed_amount_detail_rows_for_page(
        session,
        query_parameter_map,
        provider_rows,
    )
    provider_items = _allowed_amount_provider_items_from_rows(
        provider_rows,
        detail_rows,
        code=code,
        code_system=code_system,
    )
    network_context = _allowed_amount_network_context_from_summary(summary_by_field)
    evidence_sources = _allowed_amount_sources(summary_by_field.get("source_rows_json"))
    return _allowed_amount_search_response(
        args,
        pagination,
        total=total,
        provider_items=provider_items,
        evidence_sources=evidence_sources,
        network_context=network_context,
        search_scope=search_scope,
    )


async def _resolve_allowed_amount_route(
    session,
    args: Mapping[str, Any],
    *,
    release_selection: PlanReleaseServingSelection | None | object = (_RELEASE_SELECTION_UNSET),
) -> tuple[Mapping[str, Any], PlanReleaseServingSelection | None] | None:
    from api import provider_allowed_amount_policy as allowed

    is_managed = allowed.current_network_address_scope() is not None
    requested_release_id = str(args.get("plan_release_id") or "").strip()
    is_release_selection_supplied = release_selection is not _RELEASE_SELECTION_UNSET
    if is_release_selection_supplied and (
        not isinstance(release_selection, PlanReleaseServingSelection)
        or not requested_release_id
        or release_selection.plan_release_id != requested_release_id
    ):
        return allowed.unavailable_route()
    if not requested_release_id:
        if is_managed:
            raise sanic.exceptions.ServiceUnavailable("Managed allowed release is unavailable.")
        return args, None
    if has_conflicting_release_selectors(args):
        return None
    if not is_release_selection_supplied:
        release_selection = await resolve_plan_release_serving(
            session,
            requested_release_id,
            **({"projection_only": True} if is_managed else {}),
        )
    if release_selection is None or not isinstance(release_selection, PlanReleaseServingSelection):
        return allowed.unavailable_route()
    original_bindings = release_selection.allowed_amount_bindings
    try:
        allowed_bindings = await allowed.admitted_allowed_amount_bindings(session, release_selection)
    except PlanPricingProjectionUnavailable as error:
        raise sanic.exceptions.ServiceUnavailable("Managed allowed sources are unavailable.") from error
    if not original_bindings:
        return None
    resolved_args_by_name = binding_query_args(args, allowed_bindings[0] if allowed_bindings else original_bindings[0])
    if is_managed:
        resolved_args_by_name["_managed_allowed_bindings"] = allowed_bindings
    resolved_args_by_name["_plan_release_allowed_bindings"] = [
        {
            "source_key": binding.source_key,
            "snapshot_id": binding.snapshot_id,
            "plan_id": binding.plan_id,
            "plan_market_type": binding.plan_market_type,
        }
        for binding in allowed_bindings
    ]
    return resolved_args_by_name, release_selection


async def _allowed_amount_snapshot_rows(
    session,
    resolved_args: Mapping[str, Any],
    plan_id: str,
    release_selection: PlanReleaseServingSelection | None,
) -> list[dict[str, Any]]:
    from api.provider_allowed_amount_policy import allowed_contributors

    if release_selection is not None:
        return [
            {
                "source_key": binding.source_key,
                "snapshot_id": binding.snapshot_id,
                "plan_id": binding.plan_id,
                "plan_market_type": binding.plan_market_type,
            }
            for binding in allowed_contributors(release_selection, resolved_args)
        ]
    return await _current_allowed_amount_snapshots_for_plan(
        session,
        resolved_args,
        plan_id=plan_id,
    )


def _allowed_amount_release_response(
    response_payload: dict[str, Any] | None,
    resolved_args: Mapping[str, Any],
    pagination,
    release_selection: PlanReleaseServingSelection | None,
    search_scope: tuple[str, str, str, int | None],
) -> dict[str, Any] | None:
    """Annotate a canonical allowed result or preserve an ordinary response."""

    if release_selection is None:
        return response_payload
    if response_payload is None:
        return _allowed_amount_no_match_response(
            resolved_args,
            pagination,
            release_selection,
            search_scope=search_scope,
        )
    return annotate_plan_release_response(response_payload, release_selection)


async def _search_ptg_allowed_amount_evidence(
    session,
    args: Mapping[str, Any],
    pagination,
    *,
    release_selection: PlanReleaseServingSelection | None | object = (_RELEASE_SELECTION_UNSET),
) -> dict[str, Any] | None:
    """Search current or canonically pinned strict-V3 allowed evidence."""

    resolved_route = await _resolve_allowed_amount_route(
        session,
        args,
        **_release_selection_args_by_name(release_selection),
    )
    if resolved_route is None:
        return None
    resolved_args, release_selection = resolved_route
    search_scope = _allowed_amount_scope_from_args(resolved_args)
    if search_scope is None or not _supports_allowed_amount_fallback(resolved_args):
        return None
    plan_id = search_scope[0]
    current_snapshots = await _allowed_amount_snapshot_rows(
        session,
        resolved_args,
        plan_id,
        release_selection,
    )
    if not current_snapshots:
        from api.provider_allowed_amount_policy import current_network_address_scope

        if current_network_address_scope() is not None and release_selection is not None:
            return _allowed_amount_release_response(None, resolved_args, pagination, release_selection, search_scope)
        return None
    page_search = await _allowed_amount_page_rows(
        session,
        resolved_args,
        pagination,
        search_scope=search_scope,
        current_snapshots=current_snapshots,
    )
    if page_search is None:
        return None
    page_rows, query_parameter_map = page_search
    response_payload = await _allowed_amount_response_from_page(
        session,
        resolved_args,
        pagination,
        search_scope=search_scope,
        page_rows=page_rows,
        query_parameter_map=query_parameter_map,
    )
    return _allowed_amount_release_response(
        response_payload,
        resolved_args,
        pagination,
        release_selection,
        search_scope,
    )


def _allowed_amount_rows_by_npi(
    payment_rows: Iterable[dict[str, Any]],
) -> dict[int, list[dict[str, Any]]]:
    payment_rows_by_npi: dict[int, list[dict[str, Any]]] = {}
    for payment_by_field in payment_rows:
        provider_npi = _as_int(payment_by_field.get("npi"))
        if provider_npi is None or provider_npi <= 0:
            continue
        payment_rows_by_npi.setdefault(provider_npi, []).append(payment_by_field)
    return payment_rows_by_npi


def _allowed_amount_sources(serialized_sources: Any) -> list[dict[str, Any]]:
    if isinstance(serialized_sources, str):
        try:
            serialized_sources = json.loads(serialized_sources)
        except TypeError, ValueError:
            serialized_sources = []
    if not isinstance(serialized_sources, list):
        return []
    sources = [dict(source_by_field) for source_by_field in serialized_sources if isinstance(source_by_field, Mapping)]
    sources.sort(
        key=lambda source_by_field: (
            str(source_by_field.get("source_key") or ""),
            str(source_by_field.get("snapshot_id") or ""),
        )
    )
    return sources


def _allowed_amount_response_filters(
    args: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "specialty": args.get("specialty") or None,
        "provider_sex_code": args.get("provider_sex_code") or None,
        "taxonomy_codes": (args.get("taxonomy_codes") or args.get("taxonomy_code") or None),
        "primary_only": args.get("primary_only") or None,
        "state": args.get("state") or None,
        "city": args.get("city") or None,
        "zip5": args.get("zip5") or None,
        "zip_radius_miles": (args.get("zip_radius_miles") if args.get("zip5") else None),
        "lat": _request_value_or_none(args.get("lat")),
        "long": _request_value_or_none(args.get("long")),
        "radius_miles": _request_value_or_none(args.get("radius_miles")),
        "npi": args.get("npi") or None,
        "service_code": (args.get("service_code") or args.get("pos") or args.get("place_of_service") or None),
        "billing_code_modifier": (
            args.get("billing_code_modifier") or args.get("modifier") or args.get("modifiers") or None
        ),
    }


def _allowed_amount_response_query(
    args: Mapping[str, Any],
    *,
    evidence_sources: list[dict[str, Any]],
    network_context: Mapping[str, str],
    plan_id: str,
    code: str,
    code_system: str,
) -> dict[str, Any]:
    """Build the response query contract for an allowed-evidence result."""

    release_bindings, release_plan_ids, release_market_types = _allowed_release_query_scope(args)
    source_keys, snapshot_ids = _allowed_evidence_coordinates(evidence_sources)
    query_by_field = {
        "plan_id": (release_plan_ids[0] if len(release_plan_ids) == 1 else (None if release_bindings else plan_id)),
        "plan_ids": release_plan_ids or None,
        "plan_market_type": (
            release_market_types[0]
            if len(release_market_types) == 1
            else (None if release_bindings else args.get("plan_market_type") or args.get("market_type") or None)
        ),
        "plan_market_types": release_market_types or None,
        "bindings": release_bindings or None,
        "code": code,
        "code_system": code_system or None,
        "source": "ptg2_allowed_amounts",
        "status": "allowed_amounts_found",
        "source_keys": source_keys,
        "snapshot_ids": snapshot_ids,
        "source_key": source_keys[0] if len(source_keys) == 1 else None,
        "snapshot_id": snapshot_ids[0] if len(snapshot_ids) == 1 else None,
        "network_semantics": network_context["network_semantics"],
    }
    query_by_field.update(_allowed_amount_response_filters(args))
    return query_by_field


def _allowed_release_query_scope(
    args: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    release_bindings = [
        dict(binding_by_field)
        for binding_by_field in (args.get("_plan_release_allowed_bindings") or [])
        if isinstance(binding_by_field, Mapping)
    ]
    release_plan_ids = sorted(
        {
            str(binding_by_field.get("plan_id") or "").strip()
            for binding_by_field in release_bindings
            if str(binding_by_field.get("plan_id") or "").strip()
        }
    )
    release_market_types = sorted(
        {
            str(binding_by_field.get("plan_market_type") or "").strip().lower()
            for binding_by_field in release_bindings
            if str(binding_by_field.get("plan_market_type") or "").strip()
        }
    )
    return release_bindings, release_plan_ids, release_market_types


def _allowed_evidence_coordinates(
    evidence_sources: Iterable[Mapping[str, Any]],
) -> tuple[list[Any], list[Any]]:
    source_keys = [
        source_by_field.get("source_key") for source_by_field in evidence_sources if source_by_field.get("source_key")
    ]
    snapshot_ids = [
        source_by_field.get("snapshot_id") for source_by_field in evidence_sources if source_by_field.get("snapshot_id")
    ]
    return source_keys, snapshot_ids


def _allowed_amount_response_sources(
    evidence_sources: list[dict[str, Any]],
    network_context: Mapping[str, str],
) -> list[dict[str, Any]]:
    return [
        {
            **source_by_field,
            "source_system": "transparency_in_coverage_allowed_amounts",
            "grain": ("plan/code/tin/payment/provider_npi historical allowed amount"),
            "network_status": network_context["network_status"],
        }
        for source_by_field in evidence_sources
    ]


def _normalize_allowed_amount_network_status(value: Any) -> str:
    normalized = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    if normalized in {
        ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK,
        "innetwork",
        "confirmed_in_network",
        "covered_in_network",
        "network",
    }:
        return ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK
    if normalized in {
        ALLOWED_AMOUNT_NETWORK_STATUS_MIXED,
        "mixed",
        "mixed_network",
    }:
        return ALLOWED_AMOUNT_NETWORK_STATUS_MIXED
    return ALLOWED_AMOUNT_NETWORK_STATUS_NOT_CONFIRMED


def _allowed_amount_network_semantics(
    network_status: str,
    raw_semantics: Any = None,
) -> str:
    normalized_semantics = str(raw_semantics or "").strip().lower()
    if normalized_semantics in {
        ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK,
        ALLOWED_AMOUNT_NETWORK_SEMANTICS_OUT_OF_NETWORK,
        ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED,
    }:
        return normalized_semantics
    if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK:
        return ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK
    if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_MIXED:
        return ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED
    return ALLOWED_AMOUNT_NETWORK_SEMANTICS_OUT_OF_NETWORK


def _allowed_amount_network_context(
    payment_rows: Iterable[Mapping[str, Any]],
) -> dict[str, str]:
    payment_rows = list(payment_rows)
    statuses = {
        _normalize_allowed_amount_network_status(payment_by_field.get("network_status"))
        for payment_by_field in payment_rows
    }
    if statuses == {ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK}:
        status = ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK
    elif (
        ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK in statuses and len(statuses) > 1
    ) or ALLOWED_AMOUNT_NETWORK_STATUS_MIXED in statuses:
        status = ALLOWED_AMOUNT_NETWORK_STATUS_MIXED
    else:
        status = ALLOWED_AMOUNT_NETWORK_STATUS_NOT_CONFIRMED
    semantics_values = {
        _allowed_amount_network_semantics(
            _normalize_allowed_amount_network_status(payment_by_field.get("network_status")),
            payment_by_field.get("network_semantics"),
        )
        for payment_by_field in payment_rows
    }
    if semantics_values == {ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK}:
        semantics = ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK
    elif len(semantics_values) > 1 or ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED in semantics_values:
        semantics = ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED
    else:
        semantics = _allowed_amount_network_semantics(status)
    return {
        "network_status": status,
        "network_semantics": semantics,
    }


def _allowed_amount_warning(
    network_context: Mapping[str, str],
) -> dict[str, str]:
    status = network_context.get("network_status")
    if status == ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK:
        return {
            "code": "allowed_amounts_not_negotiated_rates",
            "message": (
                "Allowed amounts are historical payment evidence. The source "
                "marks the evidence in-network, but it is not a negotiated rate."
            ),
        }
    if status == ALLOWED_AMOUNT_NETWORK_STATUS_MIXED:
        return {
            "code": "allowed_amounts_mixed_network_status",
            "message": (
                "Allowed amounts include mixed or partially confirmed network "
                "status. They are historical payment evidence, not negotiated "
                "rates."
            ),
        }
    return {
        "code": "allowed_amounts_not_in_network_rates",
        "message": (
            "Allowed amounts are historical out-of-network or "
            "not-confirmed-in-network payment evidence, not negotiated rates."
        ),
    }


def _allowed_amount_price_disclaimer(network_status: str) -> str:
    if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK:
        return "Historical in-network allowed amount; not a contracted negotiated rate."
    if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_MIXED:
        return "Historical allowed amount with mixed network status; not a contracted negotiated rate."
    return "Historical out-of-network or not-confirmed-in-network allowed amount; not a negotiated rate."


def _allowed_amount_provider_item(
    *,
    npi: int,
    payment_rows: list[dict[str, Any]],
    provider_by_field: dict[str, Any],
    code: str,
    code_system: str,
) -> dict[str, Any]:
    network_statuses = _normalize_string_sequence(provider_by_field.get("network_statuses"))
    network_semantics_values = _normalize_string_sequence(provider_by_field.get("network_semantics_values"))
    network_context = _allowed_amount_network_context(
        [
            {
                "network_status": network_status,
                "network_semantics": network_semantics,
            }
            for network_status in network_statuses
            for network_semantics in (network_semantics_values or [None])
        ]
        or payment_rows
    )
    network_status = network_context["network_status"]
    network_semantics = network_context["network_semantics"]
    price_entries = [
        _allowed_amount_price_payload(evidence_row) for evidence_row in payment_rows[:_ALLOWED_AMOUNT_DETAIL_LIMIT]
    ]
    provider_item_by_field = _allowed_amount_provider_identity(
        npi=npi,
        provider_by_field=provider_by_field,
        network_status=network_status,
        network_semantics=network_semantics,
    )
    provider_item_by_field.update(
        _allowed_amount_code_fields(
            code=code,
            code_system=code_system,
            price_entries=price_entries,
        )
    )
    provider_item_by_field.update(
        _allowed_amount_summary_fields(
            provider_by_field=provider_by_field,
            network_status=network_status,
        )
    )
    _strip_allowed_amount_unverified_location_fields(provider_item_by_field)
    return provider_item_by_field


def _strip_allowed_amount_unverified_location_fields(
    payload: Any,
    *,
    parent_field_name: str = "",
) -> None:
    """Recursively remove inferred location data and its verification metadata."""

    if isinstance(payload, dict):
        for field_name in _ALLOWED_AMOUNT_UNVERIFIED_LOCATION_FIELD_NAMES:
            payload.pop(field_name, None)
        if parent_field_name == "confidence":
            payload.pop("location", None)
        for field_name, nested_payload in list(payload.items()):
            _strip_allowed_amount_unverified_location_fields(
                nested_payload,
                parent_field_name=field_name,
            )
        return
    if isinstance(payload, list):
        for nested_payload in payload:
            _strip_allowed_amount_unverified_location_fields(
                nested_payload,
                parent_field_name=parent_field_name,
            )


def _allowed_amount_provider_identity(
    *,
    npi: int,
    provider_by_field: Mapping[str, Any],
    network_status: str,
    network_semantics: str,
) -> dict[str, Any]:
    source_keys = _normalize_string_sequence(provider_by_field.get("source_keys"))
    snapshot_ids = _normalize_string_sequence(provider_by_field.get("snapshot_ids"))
    import_run_ids = _normalize_string_sequence(provider_by_field.get("import_run_ids"))
    source_file_import_ids = [
        import_run_id.removeprefix("ptg2:") for import_run_id in import_run_ids if import_run_id.removeprefix("ptg2:")
    ]
    distance_miles = _as_float(provider_by_field.get("distance_miles"))
    return {
        "npi": npi,
        "provider_ordinal": npi,
        "provider_name": (provider_by_field.get("provider_name") or "TiC provider"),
        "provider_sex_code": provider_by_field.get("provider_sex_code"),
        "state": provider_by_field.get("state"),
        "city": provider_by_field.get("city"),
        "zip5": provider_by_field.get("zip5"),
        "address": _allowed_amount_provider_address(provider_by_field),
        "taxonomy_codes": provider_by_field.get("taxonomy_codes") or [],
        "specialties": provider_by_field.get("specialties") or [],
        "primary_specialty": provider_by_field.get("primary_specialty"),
        "classifications": provider_by_field.get("classifications") or [],
        "specialization": provider_by_field.get("primary_specialization"),
        "source_keys": source_keys,
        "snapshot_ids": snapshot_ids,
        "source_file_import_ids": source_file_import_ids,
        "source_key": source_keys[0] if len(source_keys) == 1 else None,
        "snapshot_id": snapshot_ids[0] if len(snapshot_ids) == 1 else None,
        "source_file_import_id": (source_file_import_ids[0] if len(source_file_import_ids) == 1 else None),
        "distance_miles": distance_miles,
        "distance_bucket": _distance_bucket(distance_miles),
        "network_status": network_status,
        "network_semantics": network_semantics,
        "network_bound_address": False,
        "requires_location_confirmation": True,
        "address_network_binding": "not_applicable_allowed_amounts",
    }


def _allowed_amount_code_fields(
    *,
    code: str,
    code_system: str,
    price_entries: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "procedure_code": code,
        "hp_procedure_code": code,
        "service_code": code,
        "service_code_system": code_system or None,
        "reported_code": code,
        "reported_code_system": code_system or None,
        "billing_code": code,
        "billing_code_type": code_system or None,
        "prices": price_entries,
        "allowed_amount_prices": price_entries,
    }


def _allowed_amount_provider_address(
    provider_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    address_by_field = provider_by_field.get("address_payload")
    if isinstance(address_by_field, str):
        try:
            address_by_field = json.loads(address_by_field)
        except TypeError, ValueError:
            return {}
    return address_by_field if isinstance(address_by_field, dict) else {}


def _allowed_amount_summary_fields(
    *,
    provider_by_field: Mapping[str, Any],
    network_status: str,
) -> dict[str, Any]:
    allowed_amount_min = _as_float(provider_by_field.get("allowed_amount_min"))
    allowed_amount_max = _as_float(provider_by_field.get("allowed_amount_max"))
    average_allowed_amount = _as_float(provider_by_field.get("allowed_amount_avg"))
    billed_charge_min = _as_float(provider_by_field.get("billed_charge_min"))
    billed_charge_max = _as_float(provider_by_field.get("billed_charge_max"))
    evidence_count = _as_int(provider_by_field.get("evidence_count")) or 0
    return {
        "allowed_amount_min": allowed_amount_min,
        "allowed_amount_max": allowed_amount_max,
        "allowed_amount_avg": average_allowed_amount,
        "billed_charge_min": billed_charge_min,
        "billed_charge_max": billed_charge_max,
        "evidence_count": evidence_count,
        "price_summary": [
            {
                "source": "allowed_amounts",
                "price_type": "historical_allowed_amount",
                "network_status": network_status,
                "min": allowed_amount_min,
                "max": allowed_amount_max,
                "avg": average_allowed_amount,
                "evidence_count": evidence_count,
            }
        ],
        "confidence": {
            "network": (
                "allowed_amounts_in_network"
                if network_status == ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK
                else "allowed_amounts_not_confirmed_in_network"
            ),
            "location": "provider_identity_inferred_location",
        },
    }


def _allowed_amount_price_payload(
    evidence_row: Mapping[str, Any],
) -> dict[str, Any]:
    network_status = _normalize_allowed_amount_network_status(evidence_row.get("network_status"))
    return {
        "source": "allowed_amounts",
        "price_type": "historical_allowed_amount",
        "network_status": network_status,
        "network_semantics": _allowed_amount_network_semantics(
            network_status,
            evidence_row.get("network_semantics"),
        ),
        "allowed_amount": _as_float(evidence_row.get("allowed_amount")),
        "billed_charge": _as_float(evidence_row.get("billed_charge")),
        "tin_type": evidence_row.get("tin_type"),
        "tin_value": evidence_row.get("tin_value"),
        "service_code": _normalize_string_sequence(evidence_row.get("service_code")),
        "billing_class": evidence_row.get("billing_class"),
        "setting": evidence_row.get("setting"),
        "billing_code_modifier": _normalize_string_sequence(evidence_row.get("billing_code_modifier")),
        "match_basis": "npi",
        "confidence": "medium",
        "disclaimer": _allowed_amount_price_disclaimer(network_status),
    }


def _normalize_string_sequence(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        values = [value]
    elif isinstance(value, (list, tuple, set)):
        values = list(value)
    else:
        values = [value]
    return [str(item).strip() for item in values if str(item or "").strip()]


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
    args.get("min_address_sources")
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


@blueprint.get("/statistics", name="pricing.statistics")
async def pricing_statistics(request):
    """Return aggregate provider and pricing statistics for the selected dataset."""
    session = _get_session(request)
    medicare_individuals_stmt = (
        select(func.count())
        .select_from(
            provider_enrichment_summary_table.join(
                npi_data_table, npi_data_table.c.npi == provider_enrichment_summary_table.c.npi
            )
        )
        .where(
            provider_enrichment_summary_table.c.has_medicare_claims.is_(True),
            npi_data_table.c.entity_type_code == 1,
        )
    )
    providers_with_procedures_stmt = select(func.count(func.distinct(provider_procedure_table.c.npi)))
    procedure_codes_stmt = select(func.count(func.distinct(provider_procedure_table.c.procedure_code)))
    procedure_zip_codes_stmt = select(func.count(func.distinct(location_table.c.zip5))).where(
        location_table.c.zip5.is_not(None),
        func.length(func.trim(location_table.c.zip5)) > 0,
    )

    (
        medicare_individuals_result,
        providers_with_procedures_result,
        procedure_codes_result,
        procedure_zip_codes_result,
    ) = await gather_reader_calls(
        db,
        session.execute(medicare_individuals_stmt),
        session.execute(providers_with_procedures_stmt),
        session.execute(procedure_codes_stmt),
        session.execute(procedure_zip_codes_stmt),
    )

    medicare_individuals = medicare_individuals_result.scalar()
    providers_with_procedures = providers_with_procedures_result.scalar()
    procedure_codes = procedure_codes_result.scalar()
    procedure_zip_codes = procedure_zip_codes_result.scalar()

    return response.json(
        {
            "medicare_individual_providers": int(medicare_individuals or 0),
            "providers_with_procedure_history": int(providers_with_procedures or 0),
            "procedure_codes_tracked": int(procedure_codes or 0),
            "procedure_zip_codes": int(procedure_zip_codes or 0),
        }
    )


async def _pricing_provider_list_where(session, args, year, list_values_by_name):
    filters = [provider_table.c.year == year]
    if parse_min_address_sources(args):
        filters.append(literal(False))
    if list_values_by_name["npi"] is not None:
        filters.append(provider_table.c.npi == list_values_by_name["npi"])
    if list_values_by_name["state"]:
        filters.append(func.upper(provider_table.c.state) == list_values_by_name["state"])
    if list_values_by_name["city"]:
        filters.append(func.lower(provider_table.c.city).like(f"%{list_values_by_name['city']}%"))
    provider_type_clause, provider_type_resolution = await _provider_type_filter_clause(
        session,
        args,
        provider_table.c.provider_type,
        list_values_by_name["specialty"],
    )
    if provider_type_clause is not None:
        filters.append(provider_type_clause)
    if list_values_by_name["query_text"]:
        query_like = f"%{list_values_by_name['query_text'].lower()}%"
        filters.append(
            or_(
                func.lower(provider_table.c.provider_name).like(query_like),
                func.lower(provider_table.c.provider_type).like(query_like),
                cast(provider_table.c.npi, String).like(f"%{list_values_by_name['query_text']}%"),
            )
        )
    if list_values_by_name["min_claims"] is not None:
        filters.append(provider_table.c.total_services >= list_values_by_name["min_claims"])
    if list_values_by_name["min_total_cost"] is not None:
        filters.append(provider_table.c.total_allowed_amount >= list_values_by_name["min_total_cost"])
    return and_(*filters), provider_type_resolution


async def _pricing_provider_list_query(session, year, where_clause, benchmark_mode, order_by, order):
    benchmark_mode_used = benchmark_mode
    benchmark_mode_source = "request" if benchmark_mode else None
    quality_order_available = order_by == "tier_relevance" and await _is_table_available(
        session, QUALITY_SCORE_TABLE_NAME
    )
    if quality_order_available:
        benchmark_mode_used, benchmark_mode_source = await _resolve_quality_benchmark_mode(
            session, year, benchmark_mode
        )
        provider_with_scores = provider_table.outerjoin(
            quality_score_table,
            and_(
                quality_score_table.c.npi == provider_table.c.npi,
                quality_score_table.c.year == provider_table.c.year,
                quality_score_table.c.benchmark_mode == benchmark_mode_used,
            ),
        )
        tier_rank = case(
            (quality_score_table.c.tier == "high", 0),
            (quality_score_table.c.tier == "acceptable", 1),
            (quality_score_table.c.tier == "low", 2),
            else_=3,
        )
        query = (
            select(provider_table)
            .select_from(provider_with_scores)
            .where(where_clause)
            .order_by(
                tier_rank.asc(),
                quality_score_table.c.score_0_100.desc().nulls_last(),
                quality_score_table.c.confidence_0_100.desc().nulls_last(),
                provider_table.c.npi.asc(),
            )
        )
    else:
        if order_by == "tier_relevance":
            order_by = "total_allowed_amount"
        query = _apply_ordering(
            select(provider_table).where(where_clause),
            order_by,
            order,
            {
                "npi": provider_table.c.npi,
                "provider_name": provider_table.c.provider_name,
                "total_services": provider_table.c.total_services,
                "total_allowed_amount": provider_table.c.total_allowed_amount,
                "total_beneficiaries": provider_table.c.total_beneficiaries,
                "total_claims": provider_table.c.total_services,
                "total_30day_fills": provider_table.c.total_distinct_hcpcs_codes,
                "total_day_supply": provider_table.c.total_submitted_charges,
                "total_drug_cost": provider_table.c.total_allowed_amount,
                "total_benes": provider_table.c.total_beneficiaries,
            },
        )
    return query, order_by, order, benchmark_mode_used, benchmark_mode_source


async def _pricing_provider_list_total(session, where_clause):
    count_result = await session.execute(select(func.count()).select_from(provider_table).where(where_clause))
    return int(count_result.scalar() or 0)


async def _pricing_provider_list_page(session, query, total, pagination, include_legacy_fields):
    query_result = await session.execute(query.limit(pagination.limit).offset(pagination.offset))
    return {
        "total": total,
        "items": [
            _normalize_provider_payload(
                _row_to_dict(provider_record),
                include_legacy=include_legacy_fields,
            )
            for provider_record in query_result
        ],
    }


def _pricing_provider_list_document(
    page,
    pagination,
    year,
    year_source,
    list_values_by_name,
    provider_type_resolution,
    query_details,
):
    _query, order_by, order, benchmark_mode_used, benchmark_mode_source = query_details
    return {
        "items": page["items"],
        "pagination": {
            "total": page["total"],
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": {
            "year": year,
            "year_used": year,
            "year_source": year_source,
            "benchmark_mode": benchmark_mode_used,
            "benchmark_mode_source": benchmark_mode_source,
            "npi": list_values_by_name["npi"],
            "state": list_values_by_name["state"] or None,
            "city": list_values_by_name["city"] or None,
            "specialty": list_values_by_name["specialty"] or None,
            "provider_type_resolution": provider_type_resolution,
            "q": list_values_by_name["query_text"] or None,
            "min_claims": list_values_by_name["min_claims"],
            "min_total_cost": list_values_by_name["min_total_cost"],
            "include_legacy_fields": list_values_by_name["include_legacy_fields"],
            "order_by": order_by,
            "order": order,
        },
    }


@blueprint.get("/providers", name="pricing.providers.list")
@blueprint.get("/physicians", name="pricing.physicians.list")
async def list_pricing_providers(request):
    """List providers matching pricing filters and pagination parameters."""
    session = _get_session(request)
    args = request.args
    args.get("min_address_sources")
    parse_min_address_sources(args)
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    list_values_by_name = {
        "npi": _parse_int(args.get("npi") or None, "npi", minimum=1),
        "min_claims": _parse_float(args.get("min_claims"), "min_claims", minimum=0),
        "min_total_cost": _parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0),
        "include_legacy_fields": _parse_bool(args.get("include_legacy_fields"), "include_legacy_fields", default=False),
        "benchmark_mode": _parse_benchmark_mode(args.get("benchmark_mode"), "benchmark_mode"),
        "query_text": str(args.get("q", "")).strip(),
        "state": str(args.get("state", "")).strip().upper(),
        "city": str(args.get("city", "")).strip().lower(),
        "specialty": str(args.get("specialty", "")).strip().lower(),
    }
    order = _normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_allowed_amount")
    year, year_source = await _resolve_year(session, provider_table, _parse_int(args.get("year"), "year", minimum=2013))
    where_clause, provider_type_resolution = await _pricing_provider_list_where(
        session, args, year, list_values_by_name
    )
    total = await _pricing_provider_list_total(session, where_clause)
    query_details = await _pricing_provider_list_query(
        session,
        year,
        where_clause,
        list_values_by_name["benchmark_mode"],
        order_by,
        order,
    )
    query = query_details[0]
    page = await _pricing_provider_list_page(
        session,
        query,
        total,
        pagination,
        list_values_by_name["include_legacy_fields"],
    )
    await enrich_provider_list_split_pillars(
        session,
        provider_items=page["items"],
        year=year,
        benchmark_mode=list_values_by_name["benchmark_mode"],
        ctx=_split_enrichment_context(),
    )
    return response.json(
        _pricing_provider_list_document(
            page,
            pagination,
            year,
            year_source,
            list_values_by_name,
            provider_type_resolution,
            query_details,
        )
    )


@blueprint.get("/providers/<npi>", name="pricing.providers.get")
@blueprint.get("/physicians/<npi>", name="pricing.physicians.get")
async def get_pricing_provider(request, npi: str):
    """Return one provider's pricing summary, service count, and location count."""
    session = _get_session(request)
    args = request.args
    args.get("min_address_sources")
    minimum_sources = parse_min_address_sources(args)

    provider_npi = _parse_int(npi, "npi", minimum=1)
    year = _parse_int(args.get("year"), "year", minimum=2013)
    include_legacy_fields = _parse_bool(args.get("include_legacy_fields"), "include_legacy_fields", default=False)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")

    year, year_source = await _resolve_year(session, provider_table, year)
    provider_result = await session.execute(
        select(provider_table).where(and_(provider_table.c.npi == provider_npi, provider_table.c.year == year))
    )
    provider_row = provider_result.first()
    if provider_row is None:
        raise sanic.exceptions.NotFound("Provider not found")

    service_count_result = await session.execute(
        select(func.count())
        .select_from(provider_procedure_table)
        .where(and_(provider_procedure_table.c.npi == provider_npi, provider_procedure_table.c.year == year)),
    )
    location_count_result = await session.execute(
        select(func.count(func.distinct(location_table.c.location_key)))
        .select_from(location_table)
        .where(
            and_(
                location_table.c.npi == provider_npi,
                location_table.c.year == year,
                *([literal(False)] if minimum_sources else []),
            )
        ),
    )
    provider_payload = _normalize_provider_payload(
        _row_to_dict(provider_row),
        include_legacy=include_legacy_fields,
    )
    if minimum_sources:
        for field in ("city", "state", "zip5", "country"):
            provider_payload.pop(field, None)
        provider_payload["locations"] = []
    provider_payload["year_used"] = year
    provider_payload["year_source"] = year_source
    add_provider_service_summary(provider_payload, service_count_result.scalar(), location_count_result.scalar())
    return response.json(provider_payload)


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


@blueprint.get("/providers/<npi>/procedures", name="pricing.providers.procedures.list")
@blueprint.get("/physicians/<npi>/services", name="pricing.physicians.services.list")
async def list_provider_procedures(request, npi: str):
    """List procedure pricing records reported for a provider."""
    session = _get_session(request)
    args = request.args
    args.get("min_address_sources")
    parse_min_address_sources(args)

    provider_npi = _parse_int(npi, "npi", minimum=1)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")

    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    year = _parse_int(args.get("year"), "year", minimum=2013)
    min_claims = _parse_float(args.get("min_claims"), "min_claims", minimum=0)
    min_total_cost = _parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0)
    query_text = str(args.get("q", "")).strip().lower()
    service_name = str(args.get("service_name", args.get("generic_name", ""))).strip().lower()
    reported_code = str(args.get("reported_code", args.get("brand_name", ""))).strip().lower()
    code = str(args.get("code", "")).strip()
    include_legacy_fields = _parse_bool(args.get("include_legacy_fields"), "include_legacy_fields", default=False)
    plan_id = str(args.get("plan_id", "")).strip()
    plan_external_id = str(args.get("plan_external_id", "")).strip()
    plan_id_type = str(args.get("plan_id_type") or "").strip().lower()
    if plan_id_type and plan_id_type not in {"ein", "hios"}:
        raise InvalidUsage("Parameter 'plan_id_type' must be one of: ein, hios")
    plan_market_type = str(args.get("plan_market_type") or args.get("market_type") or "").strip().lower()
    source_key = str(args.get("source_key", "")).strip().lower()
    snapshot_id = str(args.get("snapshot_id", "")).strip()
    args.get("plan_release_id")
    plan_release_id = _validated_plan_release_id(args)
    mode = str(args.get("mode", "")).strip()

    if mode:
        try:
            normalize_ptg2_mode(mode)
        except ValueError as exc:
            raise InvalidUsage(str(exc)) from exc
    if plan_id or plan_external_id or source_key or snapshot_id or plan_release_id:
        ptg_args_by_name = {
            **({"min_address_sources": parse_min_address_sources(args)} if "min_address_sources" in args else {}),
            "plan_id": plan_id or None,
            "plan_external_id": plan_external_id or None,
            "plan_release_id": plan_release_id or None,
            "plan_id_type": plan_id_type or None,
            "plan_market_type": plan_market_type or None,
            "source_key": source_key or None,
            "snapshot_id": snapshot_id or None,
            "mode": mode or None,
            "code": code or reported_code or None,
            "code_system": args.get("code_system") or None,
            "q": query_text or service_name or None,
            "pos": args.get("pos") or args.get("place_of_service") or None,
            "service_code": args.get("service_code") or None,
            "modifier": args.get("modifier") or args.get("modifiers") or None,
            "billing_code_modifier": args.get("billing_code_modifier") or None,
            "rate": args.get("rate") or None,
            "negotiated_rate": args.get("negotiated_rate") or None,
            "rate_tolerance": args.get("rate_tolerance") or None,
            "negotiated_rate_tolerance": args.get("negotiated_rate_tolerance") or None,
            "include_sources": args.get("include_sources") or None,
            "include_details": args.get("include_details") or None,
            "include_debug": args.get("include_debug") or None,
        }
        ptg2_payload = await search_ptg2_provider_procedures(
            session,
            provider_npi,
            ptg_args_by_name,
            pagination,
        )
        if ptg2_payload is None:
            ptg_empty_status = "no_match" if (source_key or snapshot_id) else "no_route"
            has_location_filter = _has_ptg2_location_filter(args)
            query_by_field = {
                "npi": provider_npi,
                "plan_id": plan_id or None,
                "plan_external_id": plan_external_id or None,
                "plan_release_id": plan_release_id or None,
                "plan_id_type": plan_id_type or None,
                "plan_market_type": plan_market_type or None,
                "source_key": source_key or None,
                "snapshot_id": snapshot_id or None,
                "mode": mode or "product_search",
                "code": code or reported_code or None,
                "q": query_text or service_name or None,
                "source": "ptg2",
                "status": ptg_empty_status,
            }
            if year is not None:
                query_by_field["ignored_params"] = ["year"]
                query_by_field["year_semantics"] = "ignored_for_plan_scoped_ptg_rates"
            return response.json(
                {
                    "result_state": _ptg2_empty_result_state(
                        ptg_empty_status,
                        has_location_filter=has_location_filter,
                    ),
                    "pricing_scope": "plan_scoped_ptg",
                    "resolved": ptg_empty_status == "no_match",
                    **(
                        {
                            "reason": (
                                "no complete published serving revision for this plan_release_id"
                                if plan_release_id
                                else "no published serving snapshot for this plan_id + market_type"
                            )
                        }
                        if ptg_empty_status == "no_route"
                        else {}
                    ),
                    "items": [],
                    "pagination": {
                        "total": 0,
                        "limit": pagination.limit,
                        "offset": pagination.offset,
                        "page": pagination.page,
                    },
                    "query": query_by_field,
                }
            )
        _annotate_ptg2_query_payload(
            ptg2_payload,
            plan_id_type=plan_id_type,
            year=year,
            has_plan_scope=bool(plan_id or plan_external_id or snapshot_id or plan_release_id),
        )
        _annotate_ptg2_result_state(
            ptg2_payload,
            has_plan_scope=bool(plan_id or plan_external_id or snapshot_id or plan_release_id),
            has_location_filter=_has_ptg2_location_filter(args),
        )
        return _json_response(ptg2_payload)

    year, year_source = await _resolve_year(session, provider_procedure_table, year)
    code_context = None

    filters = [provider_procedure_table.c.npi == provider_npi, provider_procedure_table.c.year == year]
    if service_name:
        filters.append(func.lower(provider_procedure_table.c.service_description).like(f"%{service_name}%"))
    if reported_code:
        filters.append(func.lower(provider_procedure_table.c.reported_code).like(f"%{reported_code}%"))
    if query_text:
        q_like = f"%{query_text}%"
        filters.append(
            or_(
                func.lower(provider_procedure_table.c.service_description).like(q_like),
                func.lower(provider_procedure_table.c.reported_code).like(q_like),
            )
        )
    if code:
        internal_codes, code_context = await _resolve_internal_codes_for_request(
            session,
            code,
            args,
        )
        filters.append(any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"))
    if min_claims is not None:
        filters.append(provider_procedure_table.c.total_services >= min_claims)
    if min_total_cost is not None:
        filters.append(provider_procedure_table.c.total_allowed_amount >= min_total_cost)

    where_clause = and_(*filters)
    count_result = await session.execute(select(func.count()).select_from(provider_procedure_table).where(where_clause))
    total = int(count_result.scalar() or 0)

    query = select(provider_procedure_table).where(where_clause)
    order = _normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_allowed_amount")
    query = _apply_ordering(
        query,
        order_by,
        order,
        {
            "procedure_code": provider_procedure_table.c.procedure_code,
            "service_description": provider_procedure_table.c.service_description,
            "reported_code": provider_procedure_table.c.reported_code,
            "total_services": provider_procedure_table.c.total_services,
            "total_allowed_amount": provider_procedure_table.c.total_allowed_amount,
            "total_beneficiaries": provider_procedure_table.c.total_beneficiaries,
            "generic_name": provider_procedure_table.c.service_description,
            "brand_name": provider_procedure_table.c.reported_code,
            "total_claims": provider_procedure_table.c.total_services,
            "total_30day_fills": provider_procedure_table.c.total_beneficiary_day_services,
            "total_day_supply": provider_procedure_table.c.total_submitted_charges,
            "total_drug_cost": provider_procedure_table.c.total_allowed_amount,
            "total_benes": provider_procedure_table.c.total_beneficiaries,
        },
    )
    query = query.limit(pagination.limit).offset(pagination.offset)

    query_result = await session.execute(query)
    procedure_items = [
        _normalize_service_payload(
            {**_row_to_dict(procedure_record), "__include_legacy_fields__": include_legacy_fields}
        )
        for procedure_record in query_result
    ]

    query_by_field: dict[str, Any] = {
        "npi": provider_npi,
        "year": year,
        "year_used": year,
        "year_source": year_source,
        "service_name": service_name or None,
        "reported_code": reported_code or None,
        "q": query_text or None,
        "code": code or None,
        "min_claims": min_claims,
        "min_total_cost": min_total_cost,
        "include_legacy_fields": include_legacy_fields,
        "order_by": order_by,
        "order": order,
    }
    if code_context is not None:
        query_by_field.update(
            {
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            }
        )

    return response.json(
        {
            "items": procedure_items,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": query_by_field,
        }
    )


def _provider_procedure_detail_query(provider_npi, internal_codes, year):
    """Build the bounded provider-procedure lookup query."""
    return (
        select(
            provider_procedure_table,
            procedure_table.c.avg_submitted_charge,
            procedure_table.c.avg_allowed_amount,
            procedure_table.c.avg_payment_amount,
            procedure_table.c.avg_standardized_amount,
            procedure_table.c.total_allowed_amount,
            procedure_table.c.total_services.label("market_total_services"),
            procedure_table.c.total_beneficiaries.label("market_total_beneficiaries"),
            procedure_table.c.source_year,
        )
        .select_from(
            provider_procedure_table.outerjoin(
                procedure_table,
                provider_procedure_table.c.procedure_code == procedure_table.c.procedure_code,
            )
        )
        .where(
            and_(
                provider_procedure_table.c.npi == provider_npi,
                any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"),
                provider_procedure_table.c.year == year,
            )
        )
        .order_by(provider_procedure_table.c.total_services.desc().nullslast())
        .limit(1)
    )


async def _provider_procedure_detail(
    request,
    npi: str,
    code_value: str,
    *,
    default_code_system: str = INTERNAL_CODE_SYSTEM,
):
    """Build the provider procedure detail response for an internal or external service code."""
    session = _get_session(request)
    args = request.args

    provider_npi = _parse_int(npi, "npi", minimum=1)
    year = _parse_int(args.get("year"), "year", minimum=2013)
    include_legacy_fields = _parse_bool(args.get("include_legacy_fields"), "include_legacy_fields", default=False)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")

    year, year_source = await _resolve_year(session, provider_procedure_table, year)
    internal_codes, code_context = await _resolve_internal_codes_for_request(
        session,
        code_value,
        args,
        default_system=default_code_system,
    )
    procedure_query_result = await session.execute(_provider_procedure_detail_query(provider_npi, internal_codes, year))
    procedure_row = procedure_query_result.first()
    if procedure_row is None:
        raise sanic.exceptions.NotFound("Provider procedure not found")

    procedure_payload = _normalize_service_payload(
        {
            **_row_to_dict(procedure_row),
            "__include_legacy_fields__": include_legacy_fields,
        }
    )
    procedure_payload["year_used"] = year
    procedure_payload["year_source"] = year_source
    procedure_payload["input_code"] = code_context["input_code"]
    procedure_payload["resolved_codes"] = code_context["resolved_codes"]
    procedure_payload["matched_via"] = code_context["matched_via"]
    return response.json(procedure_payload)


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
    filters = [
        location_table.c.npi == provider_npi,
        any_bigint_filter(location_table.c.procedure_code, internal_codes, "procedure_codes"),
        location_table.c.year == year,
    ]
    if state:
        filters.append(func.upper(location_table.c.state) == state)
    if city:
        filters.append(func.lower(location_table.c.city).like(f"%{city}%"))
    if zip5:
        filters.append(location_table.c.zip5 == zip5)
    return filters


async def _query_provider_procedure_location_page(
    session,
    args,
    pagination,
    filters: list[Any],
    include_legacy_fields: bool,
) -> dict[str, Any]:
    if parse_min_address_sources(args):
        filters = [*filters, literal(False)]
    where_clause = and_(*filters)
    total = int(
        (await session.execute(select(func.count()).select_from(location_table).where(where_clause))).scalar() or 0
    )

    query = select(location_table).where(where_clause)
    order = _normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "city")
    query = _apply_ordering(
        query,
        order_by,
        order,
        {
            "city": location_table.c.city,
            "state": location_table.c.state,
            "zip5": location_table.c.zip5,
            "npi": location_table.c.npi,
        },
    )
    query = query.limit(pagination.limit).offset(pagination.offset)

    location_query_result = await session.execute(query)
    location_entries = [
        _normalize_service_payload(
            {
                **_row_to_dict(location_row),
                "__include_legacy_fields__": include_legacy_fields,
            }
        )
        for location_row in location_query_result
    ]
    return {
        "items": location_entries,
        "total": total,
        "order_by": order_by,
        "order": order,
    }


def _provider_procedure_location_document(
    page_by_field: dict[str, Any],
    pagination,
    query_by_field: dict[str, Any],
) -> dict[str, Any]:
    return {
        "items": page_by_field["items"],
        "pagination": {
            "total": page_by_field["total"],
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": query_by_field,
    }


async def _provider_procedure_locations(
    request,
    npi: str,
    code_value: str,
    *,
    default_code_system: str = INTERNAL_CODE_SYSTEM,
):
    """Build the provider procedure location list response for a service code."""
    session = _get_session(request)
    args = request.args
    parse_min_address_sources(args)
    provider_npi = _parse_int(npi, "npi", minimum=1)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")

    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    year = _parse_int(args.get("year"), "year", minimum=2013)
    state = str(args.get("state", "")).strip().upper()
    city = str(args.get("city", "")).strip().lower()
    zip5 = str(args.get("zip5", "")).strip()
    include_legacy_fields = _parse_bool(
        args.get("include_legacy_fields"),
        "include_legacy_fields",
        default=False,
    )
    year, year_source = await _resolve_year(session, location_table, year)
    internal_codes, code_context = await _resolve_internal_codes_for_request(
        session, code_value, args, default_system=default_code_system
    )
    filters = _provider_procedure_location_filters(provider_npi, internal_codes, year, state, city, zip5)
    page_by_field = await _query_provider_procedure_location_page(
        session,
        args,
        pagination,
        filters,
        include_legacy_fields,
    )
    query_by_field = {
        "npi": provider_npi,
        "year": year,
        "year_used": year,
        "year_source": year_source,
        "state": state or None,
        "city": city or None,
        "zip5": zip5 or None,
        "include_legacy_fields": include_legacy_fields,
        "order_by": page_by_field["order_by"],
        "order": page_by_field["order"],
        "input_code": code_context["input_code"],
        "resolved_codes": code_context["resolved_codes"],
        "matched_via": code_context["matched_via"],
    }

    response_document = _provider_procedure_location_document(
        page_by_field,
        pagination,
        query_by_field,
    )
    return response.json(response_document)


@blueprint.get(
    "/providers/<npi>/procedures/<procedure_code>/locations", name="pricing.providers.procedures.locations.list"
)
async def list_provider_procedure_locations(request, npi: str, procedure_code: str):
    """List locations where a provider reports the requested internal procedure."""
    request.args.get("min_address_sources")
    return await _provider_procedure_locations(
        request,
        npi,
        procedure_code,
        default_code_system=INTERNAL_CODE_SYSTEM,
    )


@blueprint.get(
    "/physicians/<npi>/services/<code_system>/<code>/locations", name="pricing.physicians.services.locations.list"
)
async def list_physician_service_locations(request, npi: str, code_system: str, code: str):
    """List physician service locations after resolving the supplied code system."""
    request.args.get("min_address_sources")
    return await _provider_procedure_locations(
        request,
        npi,
        code,
        default_code_system=code_system,
    )


async def _procedure_provider_list_where(session, args, year, internal_codes, list_values_by_name):
    filters = [
        any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"),
        provider_procedure_table.c.year == year,
        provider_table.c.year == year,
        provider_table.c.npi == provider_procedure_table.c.npi,
    ]
    if parse_min_address_sources(args):
        filters.append(literal(False))
    if list_values_by_name["state"]:
        filters.append(func.upper(provider_table.c.state) == list_values_by_name["state"])
    if list_values_by_name["city"]:
        filters.append(func.lower(provider_table.c.city).like(f"%{list_values_by_name['city']}%"))
    provider_type_clause, provider_type_resolution = await _provider_type_filter_clause(
        session, args, provider_table.c.provider_type, list_values_by_name["specialty"]
    )
    if provider_type_clause is not None:
        filters.append(provider_type_clause)
    if list_values_by_name["query_text"]:
        query_like = f"%{list_values_by_name['query_text']}%"
        filters.append(
            or_(
                func.lower(provider_table.c.provider_name).like(query_like),
                func.lower(provider_table.c.provider_type).like(query_like),
                cast(provider_table.c.npi, String).like(query_like),
            )
        )
    if list_values_by_name["min_claims"] is not None:
        filters.append(provider_procedure_table.c.total_services >= list_values_by_name["min_claims"])
    if list_values_by_name["min_total_cost"] is not None:
        filters.append(provider_procedure_table.c.total_allowed_amount >= list_values_by_name["min_total_cost"])
    return and_(*filters), provider_type_resolution


def _procedure_provider_grouped_query(where_clause):
    return (
        select(
            provider_procedure_table.c.npi.label("npi"),
            provider_table.c.provider_name.label("provider_name"),
            provider_table.c.provider_type.label("provider_type"),
            provider_table.c.city.label("city"),
            provider_table.c.state.label("state"),
            provider_table.c.zip5.label("zip5"),
            func.sum(provider_procedure_table.c.total_services).label("total_services"),
            func.sum(provider_procedure_table.c.total_submitted_charges).label("total_submitted_charges"),
            func.sum(provider_procedure_table.c.total_allowed_amount).label("total_allowed_amount"),
            func.sum(provider_procedure_table.c.total_beneficiaries).label("total_beneficiaries"),
            func.count().label("matched_rows"),
        )
        .select_from(
            provider_procedure_table.join(
                provider_table,
                provider_table.c.npi == provider_procedure_table.c.npi,
            )
        )
        .where(where_clause)
        .group_by(
            provider_procedure_table.c.npi,
            provider_table.c.provider_name,
            provider_table.c.provider_type,
            provider_table.c.city,
            provider_table.c.state,
            provider_table.c.zip5,
        )
    )


async def _procedure_provider_list_page(session, pagination, where_clause, include_legacy_fields, order_by, order):
    grouped_subquery = _procedure_provider_grouped_query(where_clause).subquery()
    count_result = await session.execute(select(func.count()).select_from(grouped_subquery))
    query = (
        _apply_ordering(
            select(grouped_subquery),
            order_by,
            order,
            {
                "npi": grouped_subquery.c.npi,
                "provider_name": grouped_subquery.c.provider_name,
                "total_services": grouped_subquery.c.total_services,
                "total_submitted_charges": grouped_subquery.c.total_submitted_charges,
                "total_allowed_amount": grouped_subquery.c.total_allowed_amount,
                "total_beneficiaries": grouped_subquery.c.total_beneficiaries,
                "matched_rows": grouped_subquery.c.matched_rows,
                "total_claims": grouped_subquery.c.total_services,
                "total_day_supply": grouped_subquery.c.total_submitted_charges,
                "total_drug_cost": grouped_subquery.c.total_allowed_amount,
                "total_benes": grouped_subquery.c.total_beneficiaries,
            },
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    query_result = await session.execute(query)
    return {
        "total": int(count_result.scalar() or 0),
        "order": order,
        "order_by": order_by,
        "items": [
            _normalize_provider_service_aggregate(
                _row_to_dict(provider_record),
                include_legacy=include_legacy_fields,
            )
            for provider_record in query_result
        ],
    }


def _procedure_provider_list_document(
    page,
    pagination,
    year,
    year_source,
    list_values_by_name,
    provider_type_resolution,
    code_context,
):
    return {
        "items": page["items"],
        "pagination": {
            "total": page["total"],
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": {
            "year": year,
            "year_used": year,
            "year_source": year_source,
            "state": list_values_by_name["state"] or None,
            "city": list_values_by_name["city"] or None,
            "specialty": list_values_by_name["specialty"] or None,
            "provider_type_resolution": provider_type_resolution,
            "q": list_values_by_name["query_text"] or None,
            "min_claims": list_values_by_name["min_claims"],
            "min_total_cost": list_values_by_name["min_total_cost"],
            "include_legacy_fields": list_values_by_name["include_legacy_fields"],
            "order_by": page["order_by"],
            "order": page["order"],
            "input_code": code_context["input_code"],
            "resolved_codes": code_context["resolved_codes"],
            "matched_via": code_context["matched_via"],
        },
    }


@blueprint.get("/procedures/<code_system>/<code>/providers", name="pricing.procedures.providers.list")
async def list_procedure_providers(request, code_system: str, code: str):
    """List providers with claims history for the requested procedure or service code."""
    session = _get_session(request)
    args = request.args
    args.get("min_address_sources")
    parse_min_address_sources(args)
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    list_values_by_name = {
        "min_claims": _parse_float(args.get("min_claims"), "min_claims", minimum=0),
        "min_total_cost": _parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0),
        "state": str(args.get("state", "")).strip().upper(),
        "city": str(args.get("city", "")).strip().lower(),
        "specialty": str(args.get("specialty", "")).strip().lower(),
        "query_text": str(args.get("q", "")).strip().lower(),
        "include_legacy_fields": _parse_bool(args.get("include_legacy_fields"), "include_legacy_fields", default=False),
    }
    args.get("provider_type")
    args.get("classification")
    args.get("taxonomy_code")
    args.get("taxonomy_codes")
    args.get("taxonomy_classification")
    args.get("taxonomy_specialization")
    args.get("taxonomy_section")
    order = _normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_allowed_amount")
    year, year_source = await _resolve_year(
        session,
        provider_procedure_table,
        _parse_int(args.get("year"), "year", minimum=2013),
    )
    internal_codes, code_context = await _resolve_internal_codes_for_request(
        session, code, args, default_system=code_system
    )
    where_clause, provider_type_resolution = await _procedure_provider_list_where(
        session, args, year, internal_codes, list_values_by_name
    )
    page = await _procedure_provider_list_page(
        session,
        pagination,
        where_clause,
        list_values_by_name["include_legacy_fields"],
        order_by,
        order,
    )
    return response.json(
        _procedure_provider_list_document(
            page,
            pagination,
            year,
            year_source,
            list_values_by_name,
            provider_type_resolution,
            code_context,
        )
    )


async def _procedure_benchmark_values(session, where_clause):
    aggregate_query = (
        select(
            func.count().label("matched_rows"),
            func.count(func.distinct(provider_procedure_table.c.npi)).label("provider_count"),
            func.sum(provider_procedure_table.c.total_services).label("total_services"),
            func.sum(provider_procedure_table.c.total_submitted_charges).label("total_submitted_charges"),
            func.sum(provider_procedure_table.c.total_allowed_amount).label("total_allowed_amount"),
            func.avg(provider_procedure_table.c.total_allowed_amount).label("avg_total_allowed_amount"),
            func.min(provider_procedure_table.c.total_allowed_amount).label("min_total_allowed_amount"),
            func.max(provider_procedure_table.c.total_allowed_amount).label("max_total_allowed_amount"),
        )
        .select_from(
            provider_procedure_table.join(provider_table, provider_table.c.npi == provider_procedure_table.c.npi)
        )
        .where(where_clause)
    )
    aggregate_result = await session.execute(aggregate_query)
    aggregate = _row_to_dict(aggregate_result.first() or {})

    provider_costs_subquery = (
        select(
            provider_procedure_table.c.npi.label("npi"),
            func.sum(provider_procedure_table.c.total_allowed_amount).label("provider_total_allowed_amount"),
        )
        .select_from(
            provider_procedure_table.join(provider_table, provider_table.c.npi == provider_procedure_table.c.npi)
        )
        .where(where_clause)
        .group_by(provider_procedure_table.c.npi)
    ).subquery()

    threshold_query = select(
        func.percentile_cont(0.20).within_group(provider_costs_subquery.c.provider_total_allowed_amount).label("p20"),
        func.percentile_cont(0.40).within_group(provider_costs_subquery.c.provider_total_allowed_amount).label("p40"),
        func.percentile_cont(0.60).within_group(provider_costs_subquery.c.provider_total_allowed_amount).label("p60"),
        func.percentile_cont(0.80).within_group(provider_costs_subquery.c.provider_total_allowed_amount).label("p80"),
    )
    threshold_result = await session.execute(threshold_query)
    thresholds = _row_to_dict(threshold_result.first() or {})
    return aggregate, thresholds


def _procedure_benchmark_payload(
    aggregate: dict[str, Any], thresholds: dict[str, Any], include_legacy_fields: bool
) -> dict[str, Any]:
    benchmark_payload_map: dict[str, Any] = {
        "matched_rows": int(aggregate.get("matched_rows") or 0),
        "provider_count": int(aggregate.get("provider_count") or 0),
        "total_services": float(aggregate.get("total_services") or 0.0),
        "total_submitted_charges": float(aggregate.get("total_submitted_charges") or 0.0),
        "total_allowed_amount": float(aggregate.get("total_allowed_amount") or 0.0),
        "avg_total_allowed_amount": float(aggregate.get("avg_total_allowed_amount") or 0.0),
        "min_total_allowed_amount": float(aggregate.get("min_total_allowed_amount") or 0.0),
        "max_total_allowed_amount": float(aggregate.get("max_total_allowed_amount") or 0.0),
        "estimated_cost_level_thresholds": {
            "$": {"max_total_allowed_amount": thresholds.get("p20")},
            "$$": {"max_total_allowed_amount": thresholds.get("p40")},
            "$$$": {"max_total_allowed_amount": thresholds.get("p60")},
            "$$$$": {"max_total_allowed_amount": thresholds.get("p80")},
            "$$$$$": {"min_total_allowed_amount": thresholds.get("p80")},
        },
    }
    if include_legacy_fields:
        benchmark_payload_map.update(
            {
                "total_claims": benchmark_payload_map["total_services"],
                "total_day_supply": benchmark_payload_map["total_submitted_charges"],
                "total_drug_cost": benchmark_payload_map["total_allowed_amount"],
                "avg_total_drug_cost": benchmark_payload_map["avg_total_allowed_amount"],
                "min_total_drug_cost": benchmark_payload_map["min_total_allowed_amount"],
                "max_total_drug_cost": benchmark_payload_map["max_total_allowed_amount"],
            }
        )
    return benchmark_payload_map


@blueprint.get("/procedures/<code_system>/<code>/benchmarks", name="pricing.procedures.benchmarks.get")
async def get_procedure_benchmarks(request, code_system: str, code: str):
    """Return national and state pricing benchmarks for a procedure or service code."""
    session = _get_session(request)
    args = request.args
    year = _parse_int(args.get("year"), "year", minimum=2013)
    state = str(args.get("state", "")).strip().upper()
    city = str(args.get("city", "")).strip().lower()
    include_legacy_fields = _parse_bool(args.get("include_legacy_fields"), "include_legacy_fields", default=False)
    year, year_source = await _resolve_year(session, provider_procedure_table, year)
    internal_codes, code_context = await _resolve_internal_codes_for_request(
        session,
        code,
        args,
        default_system=code_system,
    )
    filters = [
        any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"),
        provider_procedure_table.c.year == year,
        provider_table.c.npi == provider_procedure_table.c.npi,
        provider_table.c.year == provider_procedure_table.c.year,
    ]
    if state:
        filters.append(func.upper(provider_table.c.state) == state)
    if city:
        filters.append(func.lower(provider_table.c.city).like(f"%{city}%"))
    aggregate, thresholds = await _procedure_benchmark_values(session, and_(*filters))
    benchmark_payload_map = _procedure_benchmark_payload(aggregate, thresholds, include_legacy_fields)
    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": year_source,
                "state": state or None,
                "city": city or None,
                "include_legacy_fields": include_legacy_fields,
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            },
            "benchmark": benchmark_payload_map,
        }
    )


def _procedure_geo_benchmark_payload(
    benchmark_row: dict[str, Any], scope: str, geography_value: str | None
) -> dict[str, Any] | None:
    if int(benchmark_row.get("rows") or 0) <= 0:
        return None
    return {
        "geography_scope": scope,
        "geography_value": geography_value or ("US" if scope == "national" else None),
        "total_services": _as_float(benchmark_row.get("total_services")),
        "avg_submitted_charge": _as_float(benchmark_row.get("avg_submitted_charge")),
        "avg_payment_amount": _as_float(benchmark_row.get("avg_payment_amount")),
        "avg_standardized_amount": _as_float(benchmark_row.get("avg_standardized_amount")),
    }


async def _procedure_geo_scope_benchmark(
    session,
    *,
    year: int,
    internal_codes: list[str],
    scope: str,
    geography_value: str | None,
) -> dict[str, Any] | None:
    filters = [
        procedure_geo_benchmark_table.c.year == year,
        any_bigint_filter(procedure_geo_benchmark_table.c.procedure_code, internal_codes, "procedure_code"),
        procedure_geo_benchmark_table.c.geography_scope == scope,
    ]
    if geography_value is not None:
        filters.append(procedure_geo_benchmark_table.c.geography_value == geography_value)
    total_services_expr = func.sum(procedure_geo_benchmark_table.c.total_services)

    def _weighted_average(column):
        return func.sum(column * procedure_geo_benchmark_table.c.total_services) / func.nullif(total_services_expr, 0)

    query = (
        select(
            func.count().label("rows"),
            total_services_expr.label("total_services"),
            _weighted_average(procedure_geo_benchmark_table.c.avg_submitted_charge).label("avg_submitted_charge"),
            _weighted_average(procedure_geo_benchmark_table.c.avg_payment_amount).label("avg_payment_amount"),
            _weighted_average(procedure_geo_benchmark_table.c.avg_standardized_amount).label("avg_standardized_amount"),
        )
        .select_from(procedure_geo_benchmark_table)
        .where(and_(*filters))
    )
    benchmark_query_result = await session.execute(query)
    benchmark_row = _row_to_dict(benchmark_query_result.first() or {})
    return _procedure_geo_benchmark_payload(benchmark_row, scope, geography_value)


def _unavailable_procedure_geo_benchmarks(year: int | None, state: str, code_system: str, code: str):
    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": "request" if year is not None else "env",
                "state": state or None,
                "data_status": "unavailable",
                "input_code": {
                    "code_system": _normalize_code_system(code_system),
                    "code": _normalize_code(code),
                },
                "resolved_codes": [],
                "matched_via": [],
            },
            "benchmarks": {"national": None, "state": None},
        }
    )


@blueprint.get("/procedures/<code_system>/<code>/geo-benchmarks", name="pricing.procedures.geo_benchmarks.get")
async def get_procedure_geo_benchmarks(request, code_system: str, code: str):
    """Return geographic pricing benchmarks for a procedure or service code."""
    session = _get_session(request)
    args = request.args
    year = _parse_int(args.get("year"), "year", minimum=2013)
    state = str(args.get("state", "")).strip().upper()
    if not await _is_table_available(session, procedure_geo_benchmark_table.name):
        return _unavailable_procedure_geo_benchmarks(year, state, code_system, code)
    year, year_source = await _resolve_year(session, procedure_geo_benchmark_table, year)
    internal_codes, code_context = await _resolve_internal_codes_for_request(
        session,
        code,
        args,
        default_system=code_system,
    )
    benchmark_args_by_name = {"year": year, "internal_codes": internal_codes}
    national = await _procedure_geo_scope_benchmark(
        session,
        scope="national",
        geography_value="US",
        **benchmark_args_by_name,
    )
    state_benchmark = (
        await _procedure_geo_scope_benchmark(
            session,
            scope="state",
            geography_value=state,
            **benchmark_args_by_name,
        )
        if state
        else None
    )

    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": year_source,
                "state": state or None,
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            },
            "benchmarks": {
                "national": national,
                "state": state_benchmark,
            },
        }
    )


@blueprint.get("/provider-types/autocomplete", name="pricing.provider_types.autocomplete")
@blueprint.get("/provider-specialties/autocomplete", name="pricing.provider_specialties.autocomplete")
async def autocomplete_provider_types(request):
    """Return paginated provider-type or specialty autocomplete matches."""
    session = _get_session(request)
    args = request.args

    pagination = parse_pagination(args, default_limit=20, max_limit=100)
    search_query = _normalize_query_text(args.get("q"), "q", min_len=2)
    provider_type_rows = await _query_terminology(
        session,
        domain="provider_type",
        term=search_query,
        exact=False,
        include_broad=True,
        limit=max((pagination.offset + pagination.limit) * 5, 100),
    )
    ordered_provider_type_items = _provider_type_autocomplete_items(provider_type_rows)
    total = len(ordered_provider_type_items)
    page_items = ordered_provider_type_items[pagination.offset : pagination.offset + pagination.limit]

    return response.json(
        {
            "items": page_items,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "q": search_query,
                "data_status": "available" if provider_type_rows else "empty_or_unavailable",
            },
        }
    )


def _provider_type_autocomplete_items(
    provider_type_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Deduplicate and rank provider-type terminology matches."""

    provider_type_items_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for provider_type_row in provider_type_rows:
        target_system = str(provider_type_row.get("target_system") or "").upper()
        target_code = str(provider_type_row.get("target_code") or "")
        key = (target_system, target_code)
        current_provider_type_item_by_field = provider_type_items_by_key.get(key)
        if current_provider_type_item_by_field is None:
            current_provider_type_item_by_field = {
                "term": (
                    provider_type_row.get("target_display")
                    or provider_type_row.get("canonical_term")
                    or provider_type_row.get("term")
                ),
                "provider_type": target_code if target_system == "PROVIDER_TYPE" else None,
                "target_system": target_system,
                "target_code": target_code,
                "canonical_term": provider_type_row.get("canonical_term"),
                "aliases": set(),
                "sources": set(),
                "matches": [],
            }
            provider_type_items_by_key[key] = current_provider_type_item_by_field
        if provider_type_row.get("term"):
            current_provider_type_item_by_field["aliases"].add(str(provider_type_row["term"]))
        if provider_type_row.get("source"):
            current_provider_type_item_by_field["sources"].add(str(provider_type_row["source"]))
        if len(current_provider_type_item_by_field["matches"]) < 5:
            current_provider_type_item_by_field["matches"].append(provider_type_row)

    ordered_provider_type_items = []
    for provider_type_item_by_field in provider_type_items_by_key.values():
        provider_type_item_by_field["aliases"] = sorted(
            provider_type_item_by_field["aliases"],
            key=lambda value: value.lower(),
        )
        provider_type_item_by_field["sources"] = sorted(provider_type_item_by_field["sources"])
        ordered_provider_type_items.append(provider_type_item_by_field)
    ordered_provider_type_items.sort(
        key=lambda provider_type_item_by_field: (
            0 if provider_type_item_by_field.get("provider_type") else 1,
            str(provider_type_item_by_field.get("term") or "").lower(),
        )
    )
    return ordered_provider_type_items


@blueprint.get("/provider-types/resolve", name="pricing.provider_types.resolve")
@blueprint.get("/provider-specialties/resolve", name="pricing.provider_specialties.resolve")
async def resolve_provider_type(request):
    """Resolve a provider type or specialty query to canonical terminology matches."""
    session = _get_session(request)
    q = _normalize_query_text(request.args.get("q"), "q", min_len=2)
    resolution = await _resolve_provider_type_terms(session, [q])
    return response.json(
        {
            "items": resolution.get("matches", []),
            "provider_types": resolution.get("provider_types", []),
            "query": {
                "q": q,
                "matched": bool(resolution.get("matches")),
            },
        }
    )


@blueprint.get("/procedures/resolve", name="pricing.procedures.resolve")
@blueprint.get("/services/resolve", name="pricing.services.resolve")
async def resolve_procedure_term(request):
    """Resolve a procedure or service term to catalog and internal codes."""
    session = _get_session(request)
    args = request.args
    search_term = _normalize_query_text(args.get("q"), "q", min_len=2)
    exact = _parse_bool(args.get("exact"), "exact", default=True)
    include_broad = _parse_bool(args.get("include_broad"), "include_broad", default=True)
    procedure_rows = await _query_terminology(
        session,
        domain="procedure",
        term=search_term,
        exact=exact,
        include_broad=include_broad,
        limit=100,
    )
    internal_codes = await _internal_procedure_codes_from_terminology(session, procedure_rows)
    return response.json(
        {
            "items": procedure_rows,
            "internal_codes": [str(internal_code) for internal_code in internal_codes],
            "resolved_codes": [
                {
                    "code_system": procedure_row.get("target_system"),
                    "code": procedure_row.get("target_code"),
                }
                for procedure_row in procedure_rows
            ],
            "query": {
                "q": search_term,
                "exact": exact,
                "include_broad": include_broad,
                "matched": bool(procedure_rows),
            },
        }
    )


@blueprint.get("/medications/resolve", name="pricing.medications.resolve")
@blueprint.get("/drugs/resolve", name="pricing.drugs.resolve")
@blueprint.get("/prescriptions/resolve", name="pricing.prescriptions.resolve")
async def resolve_medication_term(request):
    """Resolve a medication term to terminology matches and internal codes."""
    session = _get_session(request)
    args = request.args
    search_term = _normalize_query_text(args.get("q"), "q", min_len=2)
    exact = _parse_bool(args.get("exact"), "exact", default=True)
    medication_rows = await _query_terminology(
        session,
        domain="medication",
        term=search_term,
        exact=exact,
        include_broad=True,
        limit=100,
    )
    internal_codes = await _internal_rx_codes_from_terminology(session, medication_rows)
    return response.json(
        {
            "items": medication_rows,
            "internal_codes": internal_codes,
            "resolved_codes": [
                {
                    "code_system": medication_row.get("target_system"),
                    "code": medication_row.get("target_code"),
                }
                for medication_row in medication_rows
            ],
            "query": {
                "q": search_term,
                "exact": exact,
                "matched": bool(medication_rows),
            },
        }
    )


@blueprint.get("/procedures/autocomplete", name="pricing.procedures.autocomplete")
@blueprint.get("/services/autocomplete", name="pricing.services.autocomplete")
async def autocomplete_procedures(request):
    """Return paginated procedure or service autocomplete matches."""
    session = _get_session(request)
    args = request.args

    pagination = parse_pagination(args, default_limit=20, max_limit=100)
    search_query = _normalize_query_text(args.get("q"), "q", min_len=2)
    year = _parse_int(args.get("year"), "year", minimum=2013)
    code_system_raw = str(args.get("code_system", "")).strip()
    dedupe_terms = _parse_bool(args.get("dedupe_terms"), "dedupe_terms", default=True)
    include_matches = _parse_bool(args.get("include_matches"), "include_matches", default=False)
    max_codes_per_term = _parse_int(args.get("max_codes_per_term"), "max_codes_per_term", minimum=1) or 5
    max_codes_per_term = min(max_codes_per_term, 25)

    if year is not None:
        year_source = "request"
    elif PRICING_DEFAULT_YEAR is not None:
        year = PRICING_DEFAULT_YEAR
        year_source = "env"
    else:
        year_source = "none"

    fetch_limit = 3000
    target_systems = (_normalize_code_system(code_system_raw),) if code_system_raw else None
    code_catalog_rows = await _query_procedure_autocomplete_catalog(
        session,
        search_query=search_query,
        target_systems=target_systems,
        year=year,
        limit=fetch_limit,
    )
    terminology_rows = await _query_procedure_autocomplete_terminology(
        session,
        search_query=search_query,
        target_systems=target_systems,
        full_phrase_only=bool(code_catalog_rows),
        limit=min(fetch_limit, 500),
    )
    if terminology_rows is None:
        terminology_rows = []
    elif code_catalog_rows:
        terminology_rows = [
            terminology_row
            for terminology_row in terminology_rows
            if terminology_row.get("source") != "healthporta_code_catalog"
        ]

    if not dedupe_terms:
        procedure_items = []
        for term_row in terminology_rows:
            code_system = str(term_row.get("target_system") or "").upper()
            code_value = str(term_row.get("target_code") or "").upper()
            term = str(term_row.get("canonical_term") or term_row.get("term") or code_value).strip()
            if not term:
                continue
            procedure_items.append(
                {
                    "term": term,
                    "matched_term": term_row.get("term"),
                    "code_systems": [code_system] if code_system else [],
                    "codes": [{"code_system": code_system, "code": code_value}] if code_system and code_value else [],
                    "internal_codes": [code_value]
                    if code_system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code_value)
                    else [],
                    "sources": [term_row.get("source")] if term_row.get("source") else [],
                    **({"terminology_match": term_row} if include_matches else {}),
                }
            )
        for code_catalog_row in code_catalog_rows:
            display_name = str(
                code_catalog_row.get("display_name")
                or code_catalog_row.get("short_description")
                or code_catalog_row.get("code")
                or ""
            ).strip()
            if not display_name:
                continue
            code_system = str(code_catalog_row.get("code_system") or "").upper()
            code_value = str(code_catalog_row.get("code") or "").upper()
            procedure_item_by_field = {
                "term": display_name,
                "code_systems": [code_system] if code_system else [],
                "codes": [{"code_system": code_system, "code": code_value}] if code_system and code_value else [],
                "internal_codes": [code_value]
                if code_system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code_value)
                else [],
                "sources": [code_catalog_row.get("source")] if code_catalog_row.get("source") else [],
            }
            procedure_items.append(procedure_item_by_field)
        total = len(procedure_items)
        page_items = procedure_items[pagination.offset : pagination.offset + pagination.limit]
    else:
        procedure_items_by_term: dict[str, dict[str, Any]] = {}
        for term_row in terminology_rows:
            term = str(
                term_row.get("canonical_term") or term_row.get("target_display") or term_row.get("term") or ""
            ).strip()
            if not term:
                continue
            term_key = term.lower()
            code_system = str(term_row.get("target_system") or "").upper()
            code_value = str(term_row.get("target_code") or "").upper()
            current_procedure_item_by_field = procedure_items_by_term.get(term_key)
            if current_procedure_item_by_field is None:
                current_procedure_item_by_field = {
                    "term": term,
                    "code_systems": set(),
                    "codes": [],
                    "internal_codes": set(),
                    "sources": set(),
                    "_seen_codes": set(),
                    "matches": [],
                }
                procedure_items_by_term[term_key] = current_procedure_item_by_field
            if term_row.get("source"):
                current_procedure_item_by_field["sources"].add(str(term_row["source"]))
            if len(current_procedure_item_by_field.setdefault("matches", [])) < 5:
                current_procedure_item_by_field["matches"].append(term_row)
            if code_system:
                current_procedure_item_by_field["code_systems"].add(code_system)
            if code_system and code_value:
                pair = (code_system, code_value)
                if (
                    pair not in current_procedure_item_by_field["_seen_codes"]
                    and len(current_procedure_item_by_field["codes"]) < max_codes_per_term
                ):
                    current_procedure_item_by_field["_seen_codes"].add(pair)
                    current_procedure_item_by_field["codes"].append({"code_system": code_system, "code": code_value})
                if code_system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code_value):
                    current_procedure_item_by_field["internal_codes"].add(code_value)
        for code_catalog_row in code_catalog_rows:
            term = str(
                code_catalog_row.get("display_name")
                or code_catalog_row.get("short_description")
                or code_catalog_row.get("code")
                or ""
            ).strip()
            if not term:
                continue
            term_key = term.lower()
            code_system = str(code_catalog_row.get("code_system") or "").upper()
            code_value = str(code_catalog_row.get("code") or "").upper()

            current_procedure_item_by_field = procedure_items_by_term.get(term_key)
            if current_procedure_item_by_field is None:
                current_procedure_item_by_field = {
                    "term": term,
                    "code_systems": set(),
                    "codes": [],
                    "internal_codes": set(),
                    "sources": set(),
                    "_seen_codes": set(),
                    "matches": [],
                }
                procedure_items_by_term[term_key] = current_procedure_item_by_field

            if code_catalog_row.get("source"):
                current_procedure_item_by_field["sources"].add(str(code_catalog_row["source"]))
            if code_system:
                current_procedure_item_by_field["code_systems"].add(code_system)
            if code_system and code_value:
                pair = (code_system, code_value)
                if (
                    pair not in current_procedure_item_by_field["_seen_codes"]
                    and len(current_procedure_item_by_field["codes"]) < max_codes_per_term
                ):
                    current_procedure_item_by_field["_seen_codes"].add(pair)
                    current_procedure_item_by_field["codes"].append({"code_system": code_system, "code": code_value})
                if code_system == INTERNAL_CODE_SYSTEM and INT_PATTERN.fullmatch(code_value):
                    current_procedure_item_by_field["internal_codes"].add(code_value)

        ordered_items = []
        for procedure_item_by_field in procedure_items_by_term.values():
            code_systems = sorted(procedure_item_by_field["code_systems"])
            codes = sorted(
                procedure_item_by_field["codes"],
                key=lambda code_item: (code_item["code_system"], code_item["code"]),
            )
            internal_codes = sorted(
                procedure_item_by_field["internal_codes"],
                key=lambda internal_code: int(internal_code),
            )
            source_names = sorted(procedure_item_by_field["sources"])
            ordered_items.append(
                {
                    "term": procedure_item_by_field["term"],
                    "code_systems": code_systems,
                    "codes": codes,
                    "internal_codes": internal_codes,
                    "sources": source_names,
                    **({"matches": procedure_item_by_field.get("matches") or []} if include_matches else {}),
                }
            )

        total = len(ordered_items)
        page_items = ordered_items[pagination.offset : pagination.offset + pagination.limit]

    return response.json(
        {
            "items": page_items,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "q": search_query,
                "year": year,
                "year_source": year_source,
                "code_system": _normalize_code_system(code_system_raw) if code_system_raw else None,
                "dedupe_terms": dedupe_terms,
                "include_matches": include_matches,
                "max_codes_per_term": max_codes_per_term,
            },
        }
    )


async def _procedure_taxonomy_code_context(
    session,
    args,
    code: str,
) -> tuple[list[int], dict[str, Any]]:
    """Resolve requested procedure coordinates or return explicit unmapped context."""

    # Sanic's RequestParameters stores every value as a list.  ``args.get``
    # intentionally returns the scalar value expected by the pricing helpers,
    # while ``dict(args)`` exposes the backing lists (for example ``["CPT"]``).
    # Preserve the normal query-parameter semantics before handing the mapping
    # to code-system normalization and crosswalk resolution.
    resolver_arg_map = {key: args.get(key) for key in args.keys()}
    default_system = _default_request_code_system(code, INTERNAL_CODE_SYSTEM)
    if not resolver_arg_map.get("code_system"):
        resolver_arg_map["code_system"] = default_system
    try:
        return await _resolve_internal_codes_for_request(
            session,
            code,
            resolver_arg_map,
            default_system=default_system,
        )
    except sanic.exceptions.NotFound:
        code_system = _normalize_code_system(resolver_arg_map.get("code_system") or default_system)
        return [], {
            "input_code": {"code_system": code_system, "code": code},
            "resolved_codes": [],
            "internal_codes": [],
            "matched_via": [],
            "expanded": _parse_bool(
                resolver_arg_map.get("expand_codes"),
                "expand_codes",
                default=False,
            ),
            "resolution_status": "unmapped",
        }


def _procedure_taxonomy_response(
    *,
    query_payload_by_field: dict[str, Any],
    resolution_by_field: dict[str, Any],
    evidence_items: list[dict[str, Any]],
    code_context_by_field: dict[str, Any],
):
    """Build the public procedure-taxonomy response from resolved evidence."""

    evidence_payload_by_field = {
        "source": "cms_physician_other_practitioners_medicare_ffs",
        "ranking": "distinct_npi_share_then_service_share",
        "coverage": resolution_by_field["representativeness"],
        "bias_notes": resolution_by_field["bias_notes"],
        "top_taxonomies": evidence_items,
    }
    return response.json(
        {
            "ok": True,
            "query": query_payload_by_field,
            "resolution": {
                resolution_key: resolution_value
                for resolution_key, resolution_value in resolution_by_field.items()
                if resolution_key not in {"representativeness", "bias_notes"}
            },
            "evidence": evidence_payload_by_field,
            "code_context": code_context_by_field,
        }
    )


@blueprint.get("/procedure-taxonomy/resolve", name="pricing.procedure_taxonomy.resolve")
async def resolve_procedure_taxonomy(request):
    """Resolve procedure taxonomy evidence and recommended provider filters."""
    session = _get_session(request)
    args = request.args
    code = _normalize_code(args.get("code"), "code")
    requested_year = _parse_int(args.get("year"), "year", minimum=2013)
    year, year_source = await _resolve_year(session, provider_procedure_table, requested_year)
    evidence_limit = max(1, min(_parse_int(args.get("limit"), "limit", minimum=1) or 10, 50))
    clinical_intent = str(args.get("clinical_intent") or args.get("intent") or "").strip()
    setting_key = _parse_setting_key(args.get("setting_key") or args.get("setting"))
    allow_hard_filter = _parse_bool(args.get("allow_hard_filter"), "allow_hard_filter", default=False)
    # Keep these explicit so OpenAPI contract tests see the supported query parameters.
    args.get("code_system")
    args.get("expand_codes")
    args.get("include_evidence")

    internal_codes, code_context_map = await _procedure_taxonomy_code_context(
        session,
        args,
        code,
    )

    evidence_items = await _load_procedure_taxonomy_evidence(
        session,
        year=year,
        internal_codes=internal_codes,
        limit=evidence_limit,
    )
    resolution_by_field = _classify_procedure_taxonomy_resolution(
        reported_code=code,
        clinical_intent=clinical_intent,
        evidence_items=evidence_items,
        allow_hard_filter=allow_hard_filter,
    )
    return _procedure_taxonomy_response(
        query_payload_by_field={
            "code": code,
            "code_system": code_context_map.get("input_code", {}).get("code_system"),
            "year": year,
            "year_source": year_source,
            "clinical_intent": clinical_intent or None,
            "setting_key": setting_key,
            "allow_hard_filter": allow_hard_filter,
        },
        resolution_by_field=resolution_by_field,
        evidence_items=evidence_items,
        code_context_by_field=code_context_map,
    )


class _ProviderSpecialtyRequest(NamedTuple):
    pagination: PaginationParams
    requested_year: int | None
    search_query: str
    state: str
    city: str
    zip5: str | None
    zip_radius_miles: float
    code: str


class _ProviderSpecialtyScope(NamedTuple):
    year: int
    year_source: str
    zip_filter_values: tuple[str, ...]
    filters: tuple[Any, ...]
    from_clause: Any
    total_services_expression: Any
    provider_type_resolution: Any
    code_context_by_field: dict[str, Any] | None


class _ProviderSpecialtyPage(NamedTuple):
    specialty_rows: list[dict[str, Any]]
    total: int


class _ProviderSpecialtyCodeScope(NamedTuple):
    filters: tuple[Any, ...]
    from_clause: Any
    total_services_expression: Any
    code_context_by_field: dict[str, Any] | None


async def _load_provider_specialty_zip_scope(
    session,
    request: _ProviderSpecialtyRequest,
) -> tuple[str, ...]:
    """Load ordered unique ZIPs for one positive-radius specialty request."""

    if not request.zip5 or request.zip_radius_miles <= 0:
        return ()
    zip_rows = await _zip_radius_rows(
        session,
        zip5=request.zip5,
        radius_miles=request.zip_radius_miles,
        state_hint=request.state or None,
    )
    zip_filter_values: list[str] = []
    for zip_row in sorted(
        zip_rows,
        key=lambda item: (
            _as_float(item.get("distance_miles")) or 0.0,
            str(item.get("zip5") or ""),
        ),
    ):
        candidate_zip = _normalize_zip5(zip_row.get("zip5"))
        if candidate_zip is None or candidate_zip in zip_filter_values:
            continue
        zip_filter_values.append(candidate_zip)
    if request.zip5 not in zip_filter_values:
        zip_filter_values.insert(0, request.zip5)
    return tuple(zip_filter_values)


async def _build_provider_specialty_scope(
    session,
    args: Mapping[str, Any],
    request: _ProviderSpecialtyRequest,
    year: int,
    year_source: str,
    zip_filter_values: tuple[str, ...],
) -> _ProviderSpecialtyScope:
    """Build the unchanged specialty filters and optional procedure join."""

    filters = [
        provider_table.c.year == year,
        provider_table.c.provider_type.isnot(None),
        func.length(func.trim(provider_table.c.provider_type)) > 0,
    ]
    if request.state:
        filters.append(func.upper(provider_table.c.state) == request.state)
    if request.city and not (request.zip5 and request.zip_radius_miles > 0):
        filters.append(func.lower(provider_table.c.city).like(f"%{request.city}%"))
    if zip_filter_values:
        filters.append(any_string_filter(provider_table.c.zip5, zip_filter_values, "zip_filter_values"))
    elif request.zip5:
        filters.append(provider_table.c.zip5 == request.zip5)
    provider_type_clause, provider_type_resolution = await _provider_type_filter_clause(
        session,
        args,
        provider_table.c.provider_type,
        request.search_query,
    )
    if provider_type_clause is not None:
        filters.append(provider_type_clause)
    code_scope = await _provider_specialty_code_scope(
        session,
        args,
        request,
        year,
        filters,
    )
    return _ProviderSpecialtyScope(
        year=year,
        year_source=year_source,
        zip_filter_values=zip_filter_values,
        filters=code_scope.filters,
        from_clause=code_scope.from_clause,
        total_services_expression=code_scope.total_services_expression,
        provider_type_resolution=provider_type_resolution,
        code_context_by_field=code_scope.code_context_by_field,
    )


async def _provider_specialty_code_scope(
    session,
    args: Mapping[str, Any],
    request: _ProviderSpecialtyRequest,
    year: int,
    filters: list[Any],
) -> _ProviderSpecialtyCodeScope:
    """Add the optional procedure join after common specialty filters."""

    if not request.code:
        return _ProviderSpecialtyCodeScope(
            filters=tuple(filters),
            from_clause=provider_table,
            total_services_expression=func.sum(provider_table.c.total_services),
            code_context_by_field=None,
        )
    internal_codes, code_context_by_field = await _resolve_internal_codes_for_request(session, request.code, args)
    from_clause = provider_procedure_table.join(
        provider_table,
        and_(
            provider_table.c.npi == provider_procedure_table.c.npi,
            provider_table.c.year == provider_procedure_table.c.year,
        ),
    )
    return _ProviderSpecialtyCodeScope(
        filters=(
            *filters,
            provider_procedure_table.c.year == year,
            any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"),
        ),
        from_clause=from_clause,
        total_services_expression=func.sum(provider_procedure_table.c.total_services),
        code_context_by_field=code_context_by_field,
    )


async def _load_provider_specialty_page(
    session,
    scope: _ProviderSpecialtyScope,
    pagination: PaginationParams,
) -> _ProviderSpecialtyPage:
    """Execute the specialty page before its exact grouped count."""

    page_query = (
        select(
            provider_table.c.provider_type.label("specialty"),
            func.lower(func.trim(provider_table.c.provider_type)).label("specialty_key"),
            func.count(func.distinct(provider_table.c.npi)).label("provider_count"),
            scope.total_services_expression.label("total_services"),
        )
        .select_from(scope.from_clause)
        .where(and_(*scope.filters))
        .group_by(provider_table.c.provider_type)
        .order_by(
            func.count(func.distinct(provider_table.c.npi)).desc(),
            provider_table.c.provider_type.asc(),
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    specialty_rows = [_row_to_dict(specialty_row) for specialty_row in await session.execute(page_query)]
    count_query = select(func.count()).select_from(
        select(provider_table.c.provider_type)
        .select_from(scope.from_clause)
        .where(and_(*scope.filters))
        .group_by(provider_table.c.provider_type)
        .subquery()
    )
    count_result = await session.execute(count_query)
    return _ProviderSpecialtyPage(
        specialty_rows=specialty_rows,
        total=int(count_result.scalar() or 0),
    )


def _provider_specialty_entries(
    page: _ProviderSpecialtyPage,
) -> list[dict[str, Any]]:
    """Normalize one specialty page without changing its row order."""

    return [
        {
            "specialty": str(specialty_row.get("specialty") or "").strip(),
            "specialty_key": str(specialty_row.get("specialty_key") or "").strip().lower(),
            "provider_count": int(specialty_row.get("provider_count") or 0),
            "total_services": _as_float(specialty_row.get("total_services")),
        }
        for specialty_row in page.specialty_rows
    ]


def _provider_specialty_response(
    request: _ProviderSpecialtyRequest,
    scope: _ProviderSpecialtyScope,
    page: _ProviderSpecialtyPage,
):
    """Shape the existing specialty response without changing query evidence."""

    query_payload_map: dict[str, Any] = {
        "q": request.search_query or None,
        "code": request.code or None,
        "year": scope.year,
        "year_used": scope.year,
        "year_source": scope.year_source,
        "state": request.state or None,
        "city": request.city or None,
        "zip5": request.zip5 or None,
        "zip_radius_miles": (request.zip_radius_miles if request.zip5 else None),
        "zip_candidate_count": (
            len(scope.zip_filter_values) if scope.zip_filter_values else (1 if request.zip5 else None)
        ),
        "provider_type_resolution": scope.provider_type_resolution,
    }
    if scope.code_context_by_field is not None:
        query_payload_map.update(
            {
                "input_code": scope.code_context_by_field["input_code"],
                "resolved_codes": scope.code_context_by_field["resolved_codes"],
                "matched_via": scope.code_context_by_field["matched_via"],
            }
        )
    return response.json(
        {
            "items": _provider_specialty_entries(page),
            "pagination": {
                "total": page.total,
                "limit": request.pagination.limit,
                "offset": request.pagination.offset,
                "page": request.pagination.page,
            },
            "query": query_payload_map,
        }
    )


@blueprint.get("/provider-specialties", name="pricing.provider_specialties.list")
@blueprint.get("/providers/specialties", name="pricing.providers.specialties.list")
async def list_provider_specialties(request):
    """List provider specialties with optional search and geographic filters."""

    session = _get_session(request)
    args = request.args
    specialty_request = _ProviderSpecialtyRequest(
        pagination=parse_pagination(args, default_limit=50, max_limit=MAX_LIMIT),
        requested_year=_parse_int(args.get("year"), "year", minimum=2013),
        search_query=str(args.get("q", "")).strip().lower(),
        state=str(args.get("state", "")).strip().upper(),
        city=str(args.get("city", "")).strip().lower(),
        zip5=_normalize_zip5(args.get("zip5")),
        zip_radius_miles=_parse_zip_radius_miles(
            args.get("zip_radius_miles"),
            param="zip_radius_miles",
            default=PROCEDURE_SEARCH_ZIP_RADIUS_DEFAULT_MILES,
        ),
        code=str(args.get("code", "")).strip(),
    )
    # Keep these explicit so OpenAPI contract tests see the query parameters.
    args.get("code_system")
    args.get("expand_codes")
    args.get("provider_type")
    args.get("classification")
    args.get("taxonomy_code")
    args.get("taxonomy_codes")
    args.get("taxonomy_classification")
    args.get("taxonomy_specialization")
    args.get("taxonomy_section")
    args.get("page")
    args.get("limit")
    year_table = provider_procedure_table if specialty_request.code else provider_table
    year, year_source = await _resolve_year(
        session,
        year_table,
        specialty_request.requested_year,
    )
    zip_filter_values = await _load_provider_specialty_zip_scope(
        session,
        specialty_request,
    )
    scope = await _build_provider_specialty_scope(
        session,
        args,
        specialty_request,
        year,
        year_source,
        zip_filter_values,
    )
    page = await _load_provider_specialty_page(
        session,
        scope,
        specialty_request.pagination,
    )
    return _provider_specialty_response(specialty_request, scope, page)


def _prescription_autocomplete_grouped_subquery(
    source_table,
    *,
    year: int,
    q_like: str,
    terminology_internal_codes: list[str],
):
    text_or_code_filters = [
        func.lower(func.coalesce(source_table.c.rx_name, "")).like(q_like),
        func.lower(func.coalesce(source_table.c.generic_name, "")).like(q_like),
        func.lower(func.coalesce(source_table.c.brand_name, "")).like(q_like),
        func.lower(func.coalesce(source_table.c.rx_code, "")).like(q_like),
    ]
    if terminology_internal_codes:
        text_or_code_filters.append(any_string_filter(source_table.c.rx_code, terminology_internal_codes, "rx_codes"))
    filters = [
        source_table.c.year == year,
        source_table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
        or_(*text_or_code_filters),
    ]
    if "source_relation_fingerprint" in source_table.c:
        filters.append(
            source_table.c.source_relation_fingerprint == literal_column(_PRESCRIPTION_AUTOCOMPLETE_FINGERPRINT_SQL)
        )
    return (
        select(
            source_table.c.rx_code_system.label("rx_code_system"),
            source_table.c.rx_code.label("rx_code"),
            func.max(source_table.c.rx_name).label("rx_name"),
            func.max(source_table.c.generic_name).label("generic_name"),
            func.max(source_table.c.brand_name).label("brand_name"),
            func.sum(source_table.c.total_claims).label("total_claims"),
            func.sum(source_table.c.total_drug_cost).label("total_drug_cost"),
            func.sum(source_table.c.total_benes).label("total_benes"),
        )
        .where(and_(*filters))
        .group_by(source_table.c.rx_code_system, source_table.c.rx_code)
        .subquery()
    )


def _prescription_autocomplete_page_query(
    grouped_subquery,
    *,
    q_prefix: str,
    order_by: str,
    order: str,
    pagination,
):
    ranking = case(
        (
            func.lower(func.coalesce(grouped_subquery.c.generic_name, "")).like(q_prefix),
            0,
        ),
        (
            func.lower(func.coalesce(grouped_subquery.c.brand_name, "")).like(q_prefix),
            1,
        ),
        (
            func.lower(func.coalesce(grouped_subquery.c.rx_name, "")).like(q_prefix),
            2,
        ),
        (
            func.lower(func.coalesce(grouped_subquery.c.rx_code, "")).like(q_prefix),
            3,
        ),
        else_=4,
    )
    query = select(
        grouped_subquery,
        func.count().over().label("_pagination_total"),
    )
    ordered_query = _apply_ordering(
        query.order_by(ranking.asc()),
        order_by,
        order,
        {
            "rx_code": grouped_subquery.c.rx_code,
            "rx_name": grouped_subquery.c.rx_name,
            "generic_name": grouped_subquery.c.generic_name,
            "brand_name": grouped_subquery.c.brand_name,
            "total_claims": grouped_subquery.c.total_claims,
            "total_drug_cost": grouped_subquery.c.total_drug_cost,
            "total_benes": grouped_subquery.c.total_benes,
        },
    )
    return (
        ordered_query.order_by(
            grouped_subquery.c.rx_code_system.asc(),
            grouped_subquery.c.rx_code.asc(),
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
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
    q_like = f"%{search_query}%"
    grouped_subquery = _prescription_autocomplete_grouped_subquery(
        source_table,
        year=year,
        q_like=q_like,
        terminology_internal_codes=terminology_internal_codes,
    )
    query_result = await session.execute(
        _prescription_autocomplete_page_query(
            grouped_subquery,
            q_prefix=f"{search_query}%",
            order_by=order_by,
            order=order,
            pagination=pagination,
        ),
    )
    prescription_rows = [_row_to_dict(prescription_row) for prescription_row in query_result]
    if prescription_rows:
        return prescription_rows, int(prescription_rows[0].get("_pagination_total") or 0)
    if pagination.offset:
        count_result = await session.execute(select(func.count()).select_from(grouped_subquery))
        return prescription_rows, int(count_result.scalar() or 0)
    return prescription_rows, 0


async def _is_prescription_autocomplete_rollup_current(session) -> bool:
    result = await session.execute(
        select(literal(1))
        .select_from(provider_prescription_autocomplete_table)
        .where(
            provider_prescription_autocomplete_table.c.source_relation_fingerprint
            == literal_column(_PRESCRIPTION_AUTOCOMPLETE_FINGERPRINT_SQL)
        )
        .limit(1),
    )
    return result.scalar() == 1


@blueprint.get("/prescriptions/autocomplete", name="pricing.prescriptions.autocomplete")
@blueprint.get("/drugs/autocomplete", name="pricing.drugs.autocomplete")
@blueprint.get("/medications/autocomplete", name="pricing.medications.autocomplete")
async def autocomplete_prescriptions(request):
    """Return paginated prescription autocomplete matches."""
    session = _get_session(request)
    args = request.args

    pagination = parse_pagination(args, default_limit=20, max_limit=100)
    search_query = _normalize_query_text(args.get("q"), "q", min_len=2)
    year = _parse_int(args.get("year"), "year", minimum=2013)

    if not await _is_table_available(session, provider_prescription_table.name):
        return response.json(
            {
                "items": [],
                "pagination": {
                    "total": 0,
                    "limit": pagination.limit,
                    "offset": pagination.offset,
                    "page": pagination.page,
                },
                "query": {
                    "q": search_query,
                    "year": year,
                    "year_source": "request" if year is not None else "env",
                    "data_status": "unavailable",
                },
            }
        )

    year, year_source = await _resolve_year(session, provider_prescription_table, year)
    terminology_matches = await _query_terminology(
        session,
        domain="medication",
        term=search_query,
        exact=True,
        include_broad=True,
        limit=50,
    )
    terminology_internal_codes = await _internal_rx_codes_from_terminology(session, terminology_matches)
    order = _normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_claims").strip().lower()
    rollup_available = await _is_table_available(
        session,
        provider_prescription_autocomplete_table.name,
    )
    source_table = provider_prescription_autocomplete_table if rollup_available else provider_prescription_table
    prescription_rows, total = await _load_prescription_autocomplete_page(
        session,
        source_table,
        year=year,
        search_query=search_query,
        terminology_internal_codes=terminology_internal_codes,
        order_by=order_by,
        order=order,
        pagination=pagination,
    )
    if (
        rollup_available
        and not prescription_rows
        and total == 0
        and not await _is_prescription_autocomplete_rollup_current(session)
    ):
        prescription_rows, total = await _load_prescription_autocomplete_page(
            session,
            provider_prescription_table,
            year=year,
            search_query=search_query,
            terminology_internal_codes=terminology_internal_codes,
            order_by=order_by,
            order=order,
            pagination=pagination,
        )
    prescription_items = []
    for prescription_item_by_field in prescription_rows:
        prescription_item_by_field.pop("_pagination_total", None)
        generic_name = str(
            prescription_item_by_field.get("generic_name")
            or prescription_item_by_field.get("rx_name")
            or prescription_item_by_field.get("brand_name")
            or ""
        ).strip()
        brand_name = str(
            prescription_item_by_field.get("brand_name")
            or prescription_item_by_field.get("rx_name")
            or prescription_item_by_field.get("generic_name")
            or ""
        ).strip()
        prescription_item_by_field["generic_name"] = generic_name or None
        prescription_item_by_field["brand_name"] = brand_name or None
        prescription_item_by_field["prescription_name"] = (
            str(prescription_item_by_field.get("rx_name") or generic_name or brand_name or "").strip() or None
        )
        prescription_item_by_field["display_label"] = (
            f"{generic_name} / {brand_name}"
            if generic_name and brand_name and generic_name != brand_name
            else (generic_name or brand_name or None)
        )
        prescription_item_by_field["prescription_code_system"] = prescription_item_by_field.get("rx_code_system")
        prescription_item_by_field["prescription_code"] = prescription_item_by_field.get("rx_code")
        prescription_item_by_field["total_prescriptions"] = prescription_item_by_field.get("total_claims")
        prescription_item_by_field["total_allowed_amount"] = prescription_item_by_field.get("total_drug_cost")
        prescription_items.append(prescription_item_by_field)

    if prescription_items:
        try:
            external_codes_by_internal = await _resolve_external_rx_codes_for_internal(
                session,
                [
                    str(prescription_item_by_field.get("rx_code") or "")
                    for prescription_item_by_field in prescription_items
                ],
            )
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception:  # pragma: no cover - defensive fallback for missing/migrating crosswalk table
            external_codes_by_internal = {}
        _apply_prescription_code_preferences(
            prescription_items,
            external_codes_by_internal,
        )

    return response.json(
        {
            "items": prescription_items,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "q": search_query,
                "year": year,
                "year_used": year,
                "year_source": year_source,
                "order_by": order_by,
                "order": order,
                "medication_term_resolution": {
                    "input": search_query,
                    "matches": terminology_matches,
                    "internal_codes": terminology_internal_codes,
                }
                if terminology_matches
                else None,
            },
        }
    )


@blueprint.get(
    "/providers/audit-occurrences",
    name="pricing.providers.audit_occurrences",
)
async def list_ptg2_audit_occurrences(request):
    """Page a persisted, deterministic exact-source audit sample."""

    args = request.args
    audit_arg_map = {
        "plan_id": args.get("plan_id"),
        "snapshot_id": args.get("snapshot_id"),
        "mode": args.get("mode"),
        "order_by": args.get("order_by"),
        "order": args.get("order"),
        "limit": args.get("limit"),
        "offset": args.get("offset"),
        "plan_market_type": args.get("plan_market_type"),
        "source_key": args.get("source_key"),
    }
    attach_candidate_audit_access(request, audit_arg_map)
    payload = await audit_occurrences_payload(_get_session(request), audit_arg_map)
    return _json_response(payload)


_CANDIDATE_AUDIT_BATCH_MAX_RAW_BYTES = 512 * 1024 * 1024
_CANDIDATE_AUDIT_PROCESS_MAX_BYTES = PTG2_CANDIDATE_AUDIT_DEFAULT_PROCESS_BYTES


def _candidate_audit_batch_raw_limit() -> int:
    configured_limit = _CANDIDATE_AUDIT_BATCH_MAX_RAW_BYTES
    if configured_limit < 1:
        raise PTG2SharedBlockError("candidate audit batch raw-byte limit must be positive")
    return min(configured_limit, 2 * 1024 * 1024 * 1024)


def _candidate_audit_process_limit() -> int:
    """Return the configured process-wide concurrent audit allowance."""

    configured_limit = _CANDIDATE_AUDIT_PROCESS_MAX_BYTES
    try:
        CandidateAuditProcessAdmission(configured_limit)
    except (TypeError, ValueError) as exc:
        raise CandidateAuditProcessConfigurationError("candidate audit process-byte limit is invalid") from exc
    return configured_limit


@cache
def _candidate_audit_process_admission_for_limit(
    maximum_bytes: int,
) -> CandidateAuditProcessAdmission:
    """Share one weighted gate for each process configuration."""

    return CandidateAuditProcessAdmission(maximum_bytes)


def _candidate_audit_process_admission() -> CandidateAuditProcessAdmission:
    return _candidate_audit_process_admission_for_limit(_candidate_audit_process_limit())


def _candidate_audit_partition_weight(raw_limit: int) -> int:
    """Reserve both independent raw and decoded request allowances."""

    return raw_limit + PTG2_CANDIDATE_AUDIT_PARTITION_MAX_RETAINED_DECODED_BYTES


def _read_once_block_io_map(read_once_scope) -> dict[str, int]:
    read_once_scope.assert_processed_once()
    return read_once_scope.ledger


def _candidate_audit_batch_access(request, raw_request: Any):
    if not isinstance(raw_request, Mapping):
        raise InvalidUsage("audit_batch_request_fields_invalid")
    audit_arg_map = {
        "snapshot_id": raw_request.get("snapshot_id"),
        "source_key": raw_request.get("source_key"),
        "plan_id": raw_request.get("plan_id"),
        "plan_market_type": raw_request.get("plan_market_type"),
    }
    candidate_access = candidate_audit_access_from_verified_request(
        request,
        audit_arg_map,
    )
    if candidate_access is None:
        raise sanic.exceptions.Forbidden("candidate audit access is required")
    return candidate_access


def _require_candidate_audit_batch_auth(request) -> None:
    headers = getattr(request, "headers", {}) or {}
    if not str(headers.get(PTG2_CANDIDATE_AUDIT_HEADER) or "").strip():
        raise sanic.exceptions.Forbidden("candidate audit access is required")
    require_control_auth(request)


def _validate_candidate_audit_batch_counts(batch_result, audit_request) -> None:
    """Require complete witness and persisted-coordinate validation counts."""

    if batch_result.matched_challenge_count != audit_request.challenge_count:
        raise PTG2ManifestArtifactError("PTG2 candidate audit returned an incomplete match count")
    if batch_result.validated_persisted_audit_occurrence_count != batch_result.persisted_audit_occurrence_count:
        raise PTG2ManifestArtifactError("PTG2 candidate audit returned an incomplete persisted occurrence count")


def _candidate_audit_batch_response_map(
    audit_request,
    batch_result,
    block_io_map,
    duration_ms: float,
) -> dict[str, Any]:
    """Build the redacted aggregate response for one completed candidate audit."""

    return {
        "contract": PTG2_AUDIT_BATCH_RESPONSE_CONTRACT,
        "request_digest": audit_request.request_digest,
        "challenge_count": audit_request.challenge_count,
        "unique_challenge_count": batch_result.unique_challenge_count,
        "matched_challenge_count": batch_result.matched_challenge_count,
        "persisted_audit_occurrence_count": (batch_result.persisted_audit_occurrence_count),
        "validated_persisted_audit_occurrence_count": (batch_result.validated_persisted_audit_occurrence_count),
        "matched_challenge_digest": matched_audit_batch_digest(
            audit_request.request_digest,
            batch_result.matched_challenge_count,
        ),
        "duration_ms": duration_ms,
        "block_io": block_io_map,
        "witness_io": dict(batch_result.witness_io),
        "candidate_processing_io": dict(batch_result.candidate_processing_io),
    }


async def _partitioned_candidate_audit_response(
    request,
    raw_request: Mapping[str, Any],
    candidate_access,
) -> dict[str, Any]:
    """Evaluate one explicit max-100 partition and return its bound proof."""

    try:
        audit_request = parse_partitioned_candidate_audit_request(raw_request)
    except ValueError as exc:
        raise InvalidUsage(str(exc)) from exc
    started_at = time.perf_counter()
    admission_lease = None
    try:
        raw_limit = _candidate_audit_batch_raw_limit()
        admission_lease = await _candidate_audit_process_admission().acquire(
            _candidate_audit_partition_weight(raw_limit)
        )
        with shared_block_read_once_scope(
            max_retained_raw_bytes=raw_limit,
        ) as read_once_scope:
            batch_result = await audit_candidate_partition(
                _get_session(request),
                audit_request,
                candidate_access,
            )
            block_io_map = _read_once_block_io_map(read_once_scope)
    except (
        CandidateAuditProcessAdmissionError,
        CandidateAuditProcessConfigurationError,
    ) as exc:
        raise sanic.exceptions.ServiceUnavailable(str(exc)) from exc
    except (PTG2ManifestArtifactError, PTG2SharedBlockError) as exc:
        raise InvalidUsage(str(exc)) from exc
    finally:
        if admission_lease is not None:
            admission_lease.release()
    partition_result = build_partitioned_candidate_audit_result(
        request=audit_request,
        matched_source_occurrence_count=(batch_result.matched_challenge_count),
        validated_persisted_occurrence_count=(batch_result.validated_persisted_audit_occurrence_count),
        duration_ms=round((time.perf_counter() - started_at) * 1_000, 3),
        block_io=block_io_map,
        candidate_processing_io=batch_result.candidate_processing_io,
    )
    return partition_result.payload


@blueprint.post(
    "/providers/audit-source-witness-batch",
    name="pricing.providers.audit_source_witness_batch",
)
async def audit_ptg2_source_witness_batch(request):
    """Verify one legacy witness or one explicit bounded partition."""

    request_body_bytes = len(request.body or b"")
    if request_body_bytes > PTG2_PARTITIONED_CANDIDATE_AUDIT_MAX_REQUEST_BYTES:
        raise InvalidUsage("candidate audit batch request is too large")
    _require_candidate_audit_batch_auth(request)
    raw_request = request.json
    is_partitioned = (
        isinstance(raw_request, Mapping)
        and raw_request.get("contract") == PTG2_PARTITIONED_CANDIDATE_AUDIT_REQUEST_CONTRACT
    )
    if not is_partitioned and request_body_bytes > 64 * 1024:
        raise InvalidUsage("candidate audit batch request is too large")
    candidate_access = _candidate_audit_batch_access(request, raw_request)
    if is_partitioned:
        return _json_response(
            await _partitioned_candidate_audit_response(
                request,
                raw_request,
                candidate_access,
            )
        )
    try:
        audit_request = parse_audit_batch_request(raw_request)
    except ValueError as exc:
        raise InvalidUsage(str(exc)) from exc
    started_at = time.perf_counter()
    try:
        with shared_block_read_once_scope(
            max_retained_raw_bytes=_candidate_audit_batch_raw_limit(),
        ) as read_once_scope:
            batch_result = await audit_candidate_source_witness_batch(
                _get_session(request),
                audit_request,
                candidate_access,
            )
            _validate_candidate_audit_batch_counts(batch_result, audit_request)
            block_io_map = _read_once_block_io_map(read_once_scope)
    except (PTG2ManifestArtifactError, PTG2SharedBlockError) as exc:
        raise InvalidUsage(str(exc)) from exc
    duration_ms = round((time.perf_counter() - started_at) * 1_000, 3)
    return _json_response(
        _candidate_audit_batch_response_map(
            audit_request,
            batch_result,
            block_io_map,
            duration_ms,
        )
    )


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
async def list_providers_by_procedure(request, *, native_args=None, import_context=None):
    """List providers with pricing records matching a procedure or service code."""
    args = request.args
    args.get("min_address_sources")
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
    args.get("limit")
    args.get("offset")
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    raw_query_by_name = {
        "billing_code_modifier": args.get("billing_code_modifier"),
        "city": args.get("city"),
        "classification": args.get("classification"),
        "code": args.get("code"),
        "code_system": args.get("code_system"),
        "cursor": args.get("cursor"),
        "include_allowed_amounts": args.get("include_allowed_amounts"),
        "include_code_details": args.get("include_code_details"),
        "include_debug": args.get("include_debug"),
        "include_details": args.get("include_details"),
        "include_evidence": args.get("include_evidence"),
        "include_legacy_fields": args.get("include_legacy_fields"),
        "include_providers": args.get("include_providers"),
        "include_sources": args.get("include_sources"),
        "include_subspecialties": args.get("include_subspecialties"),
        "include_unverified_addresses": args.get("include_unverified_addresses"),
        "lat": args.get("lat"),
        "long": args.get("long"),
        "market_type": args.get("market_type"),
        "min_claims": args.get("min_claims"),
        "min_total_cost": args.get("min_total_cost"),
        "mode": args.get("mode"),
        "modifier": args.get("modifier"),
        "modifiers": args.get("modifiers"),
        "negotiated_rate": args.get("negotiated_rate"),
        "negotiated_rate_tolerance": args.get("negotiated_rate_tolerance"),
        "npi": args.get("npi"),
        "order": args.get("order"),
        "order_by": args.get("order_by"),
        "place_of_service": args.get("place_of_service"),
        "plan_external_id": args.get("plan_external_id"),
        "plan_id": args.get("plan_id"),
        "plan_id_type": args.get("plan_id_type"),
        "plan_market_type": args.get("plan_market_type"),
        "plan_release_id": args.get("plan_release_id"),
        "pos": args.get("pos"),
        "primary_only": args.get("primary_only"),
        "provider_sex_code": args.get("provider_sex_code"),
        "provider_type": args.get("provider_type"),
        "q": args.get("q"),
        "radius": args.get("radius"),
        "radius_miles": args.get("radius_miles"),
        "rate": args.get("rate"),
        "rate_tolerance": args.get("rate_tolerance"),
        "service_code": args.get("service_code"),
        "snapshot_id": args.get("snapshot_id"),
        "source_key": args.get("source_key"),
        "specialty": args.get("specialty"),
        "state": args.get("state"),
        "taxonomy_classification": args.get("taxonomy_classification"),
        "taxonomy_code": args.get("taxonomy_code"),
        "taxonomy_codes": args.get("taxonomy_codes"),
        "taxonomy_section": args.get("taxonomy_section"),
        "taxonomy_specialization": args.get("taxonomy_specialization"),
        "view": args.get("view"),
        "year": args.get("year"),
        "zip5": args.get("zip5"),
        "zip_radius_miles": args.get("zip_radius_miles"),
    }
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


@blueprint.get("/providers/by-prescription", name="pricing.providers.by_prescription")
@blueprint.get("/providers/by-drug", name="pricing.providers.by_drug")
@blueprint.get("/physicians/by-prescription", name="pricing.physicians.by_prescription")
@blueprint.get("/physicians/by-drug", name="pricing.physicians.by_drug")
async def list_providers_by_prescription(request):
    """List providers with prescription records matching a medication code."""
    session = _get_session(request)
    args = request.args
    args.get("min_address_sources")
    minimum_sources = parse_min_address_sources(args)

    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    year = _parse_int(args.get("year"), "year", minimum=2013)
    min_claims = _parse_float(args.get("min_claims"), "min_claims", minimum=0)
    min_total_cost = _parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0)
    state = str(args.get("state", "")).strip().upper()
    city = str(args.get("city", "")).strip().lower()
    zip5 = str(args.get("zip5", "")).strip()
    specialty = str(args.get("specialty", "")).strip().lower()
    query_text = str(args.get("q", "")).strip().lower()
    code = str(args.get("code", "")).strip()
    args.get("provider_type")
    args.get("classification")
    args.get("taxonomy_code")
    args.get("taxonomy_codes")
    args.get("taxonomy_classification")
    args.get("taxonomy_specialization")
    args.get("taxonomy_section")

    if not query_text and not code:
        raise InvalidUsage("Provide at least one of 'q' or 'code'")

    if not await _is_table_available(session, provider_prescription_table.name):
        return response.json(
            {
                "items": [],
                "pagination": {
                    "total": 0,
                    "limit": pagination.limit,
                    "offset": pagination.offset,
                    "page": pagination.page,
                },
                "query": {
                    "q": query_text or None,
                    "code": code or None,
                    "year": year,
                    "year_used": year,
                    "year_source": "request" if year is not None else "env",
                    "data_status": "unavailable",
                },
            }
        )

    year, year_source = await _resolve_year(session, provider_prescription_table, year)
    code_context = None

    filters = [
        provider_prescription_table.c.year == year,
        provider_prescription_table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
    ]
    if minimum_sources:
        filters.append(literal(False))
    if state:
        filters.append(func.upper(provider_prescription_table.c.state) == state)
    if city:
        filters.append(func.lower(provider_prescription_table.c.city).like(f"%{city}%"))
    if zip5:
        filters.append(provider_prescription_table.c.zip5 == zip5)
    provider_type_clause, provider_type_resolution = await _provider_type_filter_clause(
        session,
        args,
        provider_prescription_table.c.provider_type,
        specialty,
    )
    if provider_type_clause is not None:
        filters.append(provider_type_clause)
    medication_resolution_by_field: dict[str, Any] | None = None
    if query_text:
        q_like = f"%{query_text}%"
        q_clauses = [
            func.lower(provider_prescription_table.c.rx_name).like(q_like),
            func.lower(provider_prescription_table.c.generic_name).like(q_like),
            func.lower(provider_prescription_table.c.brand_name).like(q_like),
        ]
        terminology_matches = await _query_terminology(
            session,
            domain="medication",
            term=query_text,
            exact=True,
            include_broad=True,
            limit=50,
        )
        terminology_internal_codes = await _internal_rx_codes_from_terminology(session, terminology_matches)
        if terminology_internal_codes:
            q_clauses.append(
                any_string_filter(provider_prescription_table.c.rx_code, terminology_internal_codes, "term_rx_codes")
            )
        if terminology_matches:
            medication_resolution_by_field = {
                "input": query_text,
                "matches": terminology_matches,
                "internal_codes": terminology_internal_codes,
            }
        filters.append(
            or_(
                *q_clauses,
            )
        )
    if code:
        internal_rx_codes, code_context = await _resolve_internal_rx_codes_for_request(
            session,
            code,
            args,
            default_system=args.get("rx_code_system") or INTERNAL_RX_CODE_SYSTEM,
        )
        filters.append(any_string_filter(provider_prescription_table.c.rx_code, internal_rx_codes, "rx_codes"))
    if min_claims is not None:
        filters.append(provider_prescription_table.c.total_claims >= min_claims)
    if min_total_cost is not None:
        filters.append(provider_prescription_table.c.total_drug_cost >= min_total_cost)

    provider_group_fields = ("npi", "provider_name", "provider_type", "city", "state", "zip5")
    provider_group_columns = tuple(provider_prescription_table.c[field] for field in provider_group_fields)
    grouped_subquery = (
        select(
            *provider_group_columns,
            func.sum(provider_prescription_table.c.total_claims).label("total_claims"),
            func.sum(provider_prescription_table.c.total_drug_cost).label("total_drug_cost"),
            func.sum(provider_prescription_table.c.total_benes).label("total_benes"),
            func.count(func.distinct(provider_prescription_table.c.rx_code)).label("matched_prescription_codes"),
        )
        .where(and_(*filters))
        .group_by(*provider_group_columns)
        .subquery()
    )

    order = _normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_drug_cost")
    query = _apply_ordering(
        select(grouped_subquery, func.count().over().label("_pagination_total")),
        order_by,
        order,
        {
            "npi": grouped_subquery.c.npi,
            "provider_name": grouped_subquery.c.provider_name,
            "total_claims": grouped_subquery.c.total_claims,
            "total_drug_cost": grouped_subquery.c.total_drug_cost,
            "total_benes": grouped_subquery.c.total_benes,
            "matched_prescription_codes": grouped_subquery.c.matched_prescription_codes,
        },
    )
    query = query.order_by(*(grouped_subquery.c[field].asc() for field in provider_group_fields if field != order_by))
    page_result = await session.execute(query.limit(pagination.limit).offset(pagination.offset))
    provider_rows = [_row_to_dict(provider_row) for provider_row in page_result]
    total = int(provider_rows[0]["_pagination_total"]) if provider_rows else 0
    if not provider_rows and pagination.offset:
        count_result = await session.execute(select(func.count()).select_from(grouped_subquery))
        total = int(count_result.scalar() or 0)
    for provider_row in provider_rows:
        provider_row.pop("_pagination_total")
    provider_items = [_normalize_prescription_provider_aggregate(provider_row) for provider_row in provider_rows]

    query_by_field: dict[str, Any] = {
        "q": query_text or None,
        "code": code or None,
        "year": year,
        "year_used": year,
        "year_source": year_source,
        "state": state or None,
        "city": city or None,
        "zip5": zip5 or None,
        "specialty": specialty or None,
        "provider_type_resolution": provider_type_resolution,
        "medication_term_resolution": medication_resolution_by_field,
        "min_claims": min_claims,
        "min_total_cost": min_total_cost,
        "order_by": order_by,
        "order": order,
    }
    if code_context is not None:
        query_by_field.update(
            {
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            }
        )

    return response.json(
        {
            "items": provider_items,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": query_by_field,
        }
    )


def _provider_prescription_unavailable_document(provider_npi, year, pagination):
    return {
        "items": [],
        "pagination": {
            "total": 0,
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": {
            "npi": provider_npi,
            "year": year,
            "year_used": year,
            "year_source": "request" if year is not None else "env",
            "data_status": "unavailable",
        },
    }


async def _provider_prescription_list_where(session, args, provider_npi, year, list_values_by_name):
    filters = [
        provider_prescription_table.c.npi == provider_npi,
        provider_prescription_table.c.year == year,
    ]
    for field_name in ("generic_name", "brand_name", "rx_name"):
        if list_values_by_name[field_name]:
            filters.append(
                func.lower(getattr(provider_prescription_table.c, field_name)).like(
                    f"%{list_values_by_name[field_name]}%"
                )
            )
    if list_values_by_name["query_text"]:
        query_like = f"%{list_values_by_name['query_text']}%"
        filters.append(
            or_(
                func.lower(provider_prescription_table.c.rx_name).like(query_like),
                func.lower(provider_prescription_table.c.generic_name).like(query_like),
                func.lower(provider_prescription_table.c.brand_name).like(query_like),
                func.upper(provider_prescription_table.c.rx_code).like(
                    f"%{list_values_by_name['query_text'].upper()}%"
                ),
            )
        )
    code_context = None
    if list_values_by_name["code"]:
        internal_rx_codes, code_context = await _resolve_internal_rx_codes_for_request(
            session,
            list_values_by_name["code"],
            args,
            default_system=list_values_by_name["rx_code_system"],
        )
        filters.extend(
            (
                provider_prescription_table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
                any_string_filter(provider_prescription_table.c.rx_code, internal_rx_codes, "rx_code"),
            )
        )
    if list_values_by_name["min_claims"] is not None:
        filters.append(provider_prescription_table.c.total_claims >= list_values_by_name["min_claims"])
    if list_values_by_name["min_total_cost"] is not None:
        filters.append(provider_prescription_table.c.total_drug_cost >= list_values_by_name["min_total_cost"])
    return and_(*filters), code_context


async def _provider_prescription_list_page(
    session, pagination, where_clause, order_by, order, *, min_address_sources=0
):
    count_result = await session.execute(
        select(func.count()).select_from(provider_prescription_table).where(where_clause)
    )
    query = (
        _apply_ordering(
            select(provider_prescription_table).where(where_clause),
            order_by,
            order,
            {
                "rx_code": provider_prescription_table.c.rx_code,
                "rx_name": provider_prescription_table.c.rx_name,
                "generic_name": provider_prescription_table.c.generic_name,
                "brand_name": provider_prescription_table.c.brand_name,
                "total_claims": provider_prescription_table.c.total_claims,
                "total_drug_cost": provider_prescription_table.c.total_drug_cost,
                "total_benes": provider_prescription_table.c.total_benes,
            },
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    query_result = await session.execute(query)
    prescription_items = [
        _normalize_prescription_payload(_row_to_dict(prescription_record), min_address_sources)
        for prescription_record in query_result
    ]
    if prescription_items:
        try:
            external_codes_by_internal = await _resolve_external_rx_codes_for_internal(
                session,
                [str(prescription_item.get("rx_code") or "") for prescription_item in prescription_items],
            )
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception:  # pragma: no cover - defensive fallback for missing/migrating crosswalk table
            external_codes_by_internal = {}
        _apply_prescription_code_preferences(prescription_items, external_codes_by_internal)
    return {
        "total": int(count_result.scalar() or 0),
        "order": order,
        "order_by": order_by,
        "items": prescription_items,
    }


def _provider_prescription_list_document(
    page, pagination, provider_npi, year, year_source, list_values_by_name, code_context
):
    query_by_field: dict[str, Any] = {
        "npi": provider_npi,
        "year": year,
        "year_used": year,
        "year_source": year_source,
        "rx_name": list_values_by_name["rx_name"] or None,
        "generic_name": list_values_by_name["generic_name"] or None,
        "brand_name": list_values_by_name["brand_name"] or None,
        "q": list_values_by_name["query_text"] or None,
        "code": list_values_by_name["code"] or None,
        "min_claims": list_values_by_name["min_claims"],
        "min_total_cost": list_values_by_name["min_total_cost"],
        "order_by": page["order_by"],
        "order": page["order"],
    }
    if code_context is not None:
        query_by_field.update(
            {
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            }
        )
    return {
        "items": page["items"],
        "pagination": {
            "total": page["total"],
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": query_by_field,
    }


@blueprint.get("/providers/<npi>/prescriptions", name="pricing.providers.prescriptions.list")
@blueprint.get("/physicians/<npi>/prescriptions", name="pricing.physicians.prescriptions.list")
async def list_provider_prescriptions(request, npi: str):
    """List a provider's prescription utilization records with optional filters."""
    session = _get_session(request)
    args = request.args
    args.get("min_address_sources")
    minimum_sources = parse_min_address_sources(args)
    provider_npi = _parse_int(npi, "npi", minimum=1)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    year = _parse_int(args.get("year"), "year", minimum=2013)
    list_values_by_name = {
        "min_claims": _parse_float(args.get("min_claims"), "min_claims", minimum=0),
        "min_total_cost": _parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0),
        "query_text": str(args.get("q", "")).strip().lower(),
        "generic_name": str(args.get("generic_name", "")).strip().lower(),
        "brand_name": str(args.get("brand_name", "")).strip().lower(),
        "rx_name": str(args.get("rx_name", "")).strip().lower(),
        "code": str(args.get("code", "")).strip(),
        "rx_code_system": args.get("rx_code_system") or INTERNAL_RX_CODE_SYSTEM,
    }
    order = _normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_drug_cost")
    if not await _is_table_available(session, provider_prescription_table.name):
        return response.json(_provider_prescription_unavailable_document(provider_npi, year, pagination))
    year, year_source = await _resolve_year(session, provider_prescription_table, year)
    where_clause, code_context = await _provider_prescription_list_where(
        session, args, provider_npi, year, list_values_by_name
    )
    page = await _provider_prescription_list_page(
        session,
        pagination,
        where_clause,
        order_by,
        order,
        **({"min_address_sources": minimum_sources} if minimum_sources else {}),
    )
    return response.json(
        _provider_prescription_list_document(
            page,
            pagination,
            provider_npi,
            year,
            year_source,
            list_values_by_name,
            code_context,
        )
    )


async def _provider_prescription_detail(request, npi: str, rx_code_system: str, rx_code: str):
    """Build one provider prescription response for a resolved drug code."""

    session = _get_session(request)
    args = request.args
    args.get("min_address_sources")
    minimum_sources = parse_min_address_sources(args)

    provider_npi = _parse_int(npi, "npi", minimum=1)
    year = _parse_int(args.get("year"), "year", minimum=2013)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")
    if not await _is_table_available(session, provider_prescription_table.name):
        raise sanic.exceptions.NotFound("Prescription data is not available; run drug-claims import.")

    year, year_source = await _resolve_year(session, provider_prescription_table, year)
    internal_rx_codes, code_context = await _resolve_internal_rx_codes_for_request(
        session,
        rx_code,
        dict({"rx_code_system": rx_code_system}, **dict(args)),
        default_system=rx_code_system,
    )

    query = (
        select(provider_prescription_table)
        .where(
            and_(
                provider_prescription_table.c.npi == provider_npi,
                provider_prescription_table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
                any_string_filter(provider_prescription_table.c.rx_code, internal_rx_codes, "rx_code"),
                provider_prescription_table.c.year == year,
            )
        )
        .order_by(provider_prescription_table.c.total_claims.desc().nullslast())
        .limit(1)
    )

    prescription_row = (await session.execute(query)).first()
    if prescription_row is None:
        raise sanic.exceptions.NotFound("Provider prescription not found")

    prescription_payload = _normalize_prescription_payload(_row_to_dict(prescription_row), minimum_sources)
    try:
        external_codes_by_internal = await _resolve_external_rx_codes_for_internal(
            session,
            [str(prescription_payload.get("rx_code") or "")],
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:  # pragma: no cover - defensive fallback for missing/migrating crosswalk table
        external_codes_by_internal = {}
    _apply_prescription_code_preferences([prescription_payload], external_codes_by_internal)
    prescription_payload["year_used"] = year
    prescription_payload["year_source"] = year_source
    prescription_payload["input_code"] = code_context["input_code"]
    prescription_payload["resolved_codes"] = code_context["resolved_codes"]
    prescription_payload["matched_via"] = code_context["matched_via"]
    return response.json(prescription_payload)


@blueprint.get(
    "/providers/<npi>/prescriptions/<rx_code_system>/<rx_code>",
    name="pricing.providers.prescriptions.get",
)
async def get_provider_prescription(request, npi: str, rx_code_system: str, rx_code: str):
    """Return provider-level prescription utilization for a resolved prescription code."""
    request.args.get("min_address_sources")
    return await _provider_prescription_detail(request, npi, rx_code_system, rx_code)


@blueprint.get(
    "/physicians/<npi>/prescriptions/<rx_code_system>/<rx_code>",
    name="pricing.physicians.prescriptions.get",
)
async def get_physician_prescription(request, npi: str, rx_code_system: str, rx_code: str):
    """Return physician prescription utilization after resolving the supplied code system."""
    request.args.get("min_address_sources")
    return await _provider_prescription_detail(request, npi, rx_code_system, rx_code)


class _PrescriptionProviderFilters(NamedTuple):
    state: str
    city: str
    specialty: str
    search_query: str
    min_claims: float | None
    min_total_cost: float | None


class _PrescriptionProviderRequest(NamedTuple):
    pagination: PaginationParams
    requested_year: int | None
    filters: _PrescriptionProviderFilters


class _PrescriptionProviderResult(NamedTuple):
    entries: list[dict[str, Any]]
    total: int
    year: int
    year_source: str
    order_by: str
    order: str
    code_context: dict[str, Any]


def _unavailable_prescription_provider_response(
    provider_request: _PrescriptionProviderRequest,
    rx_code_system: str,
    rx_code: str,
):
    """Return the existing empty response before code resolution."""

    pagination = provider_request.pagination
    year = provider_request.requested_year
    return response.json(
        {
            "items": [],
            "pagination": {
                "total": 0,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "year": year,
                "year_used": year,
                "year_source": "request" if year is not None else "env",
                "data_status": "unavailable",
                "input_code": {
                    "code_system": _normalize_code_system(rx_code_system),
                    "code": str(rx_code).strip().upper(),
                },
                "resolved_codes": [],
                "matched_via": [],
            },
        }
    )


def _prescription_provider_where_clause(
    internal_rx_codes: list[str],
    year: int,
    request_filters: _PrescriptionProviderFilters,
):
    """Build the unchanged prescription-provider filters."""

    filters = [
        provider_prescription_table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
        any_string_filter(provider_prescription_table.c.rx_code, internal_rx_codes, "rx_code"),
        provider_prescription_table.c.year == year,
    ]
    if request_filters.state:
        filters.append(func.upper(provider_prescription_table.c.state) == request_filters.state)
    if request_filters.city:
        filters.append(func.lower(provider_prescription_table.c.city).like(f"%{request_filters.city}%"))
    if request_filters.specialty:
        filters.append(func.lower(provider_prescription_table.c.provider_type).like(f"%{request_filters.specialty}%"))
    if request_filters.search_query:
        q_like = f"%{request_filters.search_query}%"
        filters.append(
            or_(
                func.lower(provider_prescription_table.c.provider_name).like(q_like),
                func.lower(provider_prescription_table.c.provider_type).like(q_like),
                cast(provider_prescription_table.c.npi, String).like(q_like),
            )
        )
    if request_filters.min_claims is not None:
        filters.append(provider_prescription_table.c.total_claims >= request_filters.min_claims)
    if request_filters.min_total_cost is not None:
        filters.append(provider_prescription_table.c.total_drug_cost >= request_filters.min_total_cost)
    return and_(*filters)


def _prescription_provider_grouped_query(where_clause):
    """Build the grouped provider aggregate used by count and page reads."""

    return (
        select(
            provider_prescription_table.c.npi.label("npi"),
            provider_prescription_table.c.provider_name.label("provider_name"),
            provider_prescription_table.c.provider_type.label("provider_type"),
            provider_prescription_table.c.city.label("city"),
            provider_prescription_table.c.state.label("state"),
            provider_prescription_table.c.zip5.label("zip5"),
            func.sum(provider_prescription_table.c.total_claims).label("total_claims"),
            func.sum(provider_prescription_table.c.total_drug_cost).label("total_drug_cost"),
            func.sum(provider_prescription_table.c.total_benes).label("total_benes"),
            func.count().label("matched_rows"),
        )
        .select_from(provider_prescription_table)
        .where(where_clause)
        .group_by(
            provider_prescription_table.c.npi,
            provider_prescription_table.c.provider_name,
            provider_prescription_table.c.provider_type,
            provider_prescription_table.c.city,
            provider_prescription_table.c.state,
            provider_prescription_table.c.zip5,
        )
        .subquery()
    )


async def _prescription_provider_total(session, grouped_subquery) -> int:
    """Count grouped providers before validating page ordering."""

    count_query = select(func.count()).select_from(grouped_subquery)
    count_result = await session.execute(count_query)
    return int(count_result.scalar() or 0)


async def _load_prescription_provider_entries(
    session,
    grouped_subquery,
    pagination: PaginationParams,
    order_by: str,
    order: str,
) -> list[dict[str, Any]]:
    """Load and normalize one ordered prescription-provider page."""

    query = (
        _apply_ordering(
            select(grouped_subquery),
            order_by,
            order,
            {
                "npi": grouped_subquery.c.npi,
                "provider_name": grouped_subquery.c.provider_name,
                "total_claims": grouped_subquery.c.total_claims,
                "total_drug_cost": grouped_subquery.c.total_drug_cost,
                "total_benes": grouped_subquery.c.total_benes,
                "matched_rows": grouped_subquery.c.matched_rows,
            },
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    query_result = await session.execute(query)
    return [_normalize_prescription_provider_aggregate(_row_to_dict(row)) for row in query_result]


def _prescription_provider_response(
    provider_request: _PrescriptionProviderRequest,
    provider_result: _PrescriptionProviderResult,
):
    """Shape the existing prescription-provider response document."""

    request_filters = provider_request.filters
    pagination = provider_request.pagination
    return response.json(
        {
            "items": provider_result.entries,
            "pagination": {
                "total": provider_result.total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "year": provider_result.year,
                "year_used": provider_result.year,
                "year_source": provider_result.year_source,
                "state": request_filters.state or None,
                "city": request_filters.city or None,
                "specialty": request_filters.specialty or None,
                "q": request_filters.search_query or None,
                "min_claims": request_filters.min_claims,
                "min_total_cost": request_filters.min_total_cost,
                "order_by": provider_result.order_by,
                "order": provider_result.order,
                "input_code": provider_result.code_context["input_code"],
                "resolved_codes": provider_result.code_context["resolved_codes"],
                "matched_via": provider_result.code_context["matched_via"],
            },
        }
    )


@blueprint.get(
    "/prescriptions/<rx_code_system>/<rx_code>/providers",
    name="pricing.prescriptions.providers.list",
)
async def list_prescription_providers(request, rx_code_system: str, rx_code: str):
    """List providers with prescription records matching a code and optional filters."""
    session = _get_session(request)
    args = request.args
    args.get("min_address_sources")
    parse_min_address_sources(args)
    provider_request = _PrescriptionProviderRequest(
        pagination=parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT),
        requested_year=_parse_int(args.get("year"), "year", minimum=2013),
        filters=_PrescriptionProviderFilters(
            state=str(args.get("state", "")).strip().upper(),
            city=str(args.get("city", "")).strip().lower(),
            specialty=str(args.get("specialty", "")).strip().lower(),
            search_query=str(args.get("q", "")).strip().lower(),
            min_claims=_parse_float(args.get("min_claims"), "min_claims", minimum=0),
            min_total_cost=_parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0),
        ),
    )
    if not await _is_table_available(session, provider_prescription_table.name):
        return _unavailable_prescription_provider_response(provider_request, rx_code_system, rx_code)
    year, year_source = await _resolve_year(session, provider_prescription_table, provider_request.requested_year)
    internal_rx_codes, code_context = await _resolve_internal_rx_codes_for_request(
        session,
        rx_code,
        dict({"rx_code_system": rx_code_system}, **dict(args)),
        default_system=rx_code_system,
    )
    where_clause = _prescription_provider_where_clause(internal_rx_codes, year, provider_request.filters)
    if parse_min_address_sources(args):
        where_clause = and_(where_clause, literal(False))
    grouped_subquery = _prescription_provider_grouped_query(where_clause)
    total = await _prescription_provider_total(session, grouped_subquery)
    order = _normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_drug_cost")
    entries = await _load_prescription_provider_entries(
        session, grouped_subquery, provider_request.pagination, order_by, order
    )
    return _prescription_provider_response(
        provider_request,
        _PrescriptionProviderResult(
            entries=entries,
            total=total,
            year=year,
            year_source=year_source,
            order_by=order_by,
            order=order,
            code_context=code_context,
        ),
    )


async def _prescription_benchmark_values(session, where_clause):
    aggregate_query = (
        select(
            func.count().label("matched_rows"),
            func.count(func.distinct(provider_prescription_table.c.npi)).label("provider_count"),
            func.sum(provider_prescription_table.c.total_claims).label("total_claims"),
            func.sum(provider_prescription_table.c.total_drug_cost).label("total_drug_cost"),
            func.avg(provider_prescription_table.c.total_drug_cost).label("avg_total_drug_cost"),
            func.min(provider_prescription_table.c.total_drug_cost).label("min_total_drug_cost"),
            func.max(provider_prescription_table.c.total_drug_cost).label("max_total_drug_cost"),
        )
        .select_from(provider_prescription_table)
        .where(where_clause)
    )
    aggregate_result = await session.execute(aggregate_query)
    aggregate = _row_to_dict(aggregate_result.first() or {})

    provider_costs_subquery = (
        select(
            provider_prescription_table.c.npi.label("npi"),
            func.sum(provider_prescription_table.c.total_drug_cost).label("provider_total_drug_cost"),
        )
        .select_from(provider_prescription_table)
        .where(where_clause)
        .group_by(provider_prescription_table.c.npi)
    ).subquery()

    threshold_query = select(
        func.percentile_cont(0.20).within_group(provider_costs_subquery.c.provider_total_drug_cost).label("p20"),
        func.percentile_cont(0.40).within_group(provider_costs_subquery.c.provider_total_drug_cost).label("p40"),
        func.percentile_cont(0.60).within_group(provider_costs_subquery.c.provider_total_drug_cost).label("p60"),
        func.percentile_cont(0.80).within_group(provider_costs_subquery.c.provider_total_drug_cost).label("p80"),
    )
    threshold_result = await session.execute(threshold_query)
    thresholds = _row_to_dict(threshold_result.first() or {})
    return aggregate, thresholds


def _prescription_benchmark_payload(aggregate: dict[str, Any], thresholds: dict[str, Any]) -> dict[str, Any]:
    return {
        "matched_rows": int(aggregate.get("matched_rows") or 0),
        "provider_count": int(aggregate.get("provider_count") or 0),
        "total_prescriptions": float(aggregate.get("total_claims") or 0.0),
        "total_allowed_amount": float(aggregate.get("total_drug_cost") or 0.0),
        "avg_total_allowed_amount": float(aggregate.get("avg_total_drug_cost") or 0.0),
        "min_total_allowed_amount": float(aggregate.get("min_total_drug_cost") or 0.0),
        "max_total_allowed_amount": float(aggregate.get("max_total_drug_cost") or 0.0),
        "estimated_cost_level_thresholds": {
            "$": {"max_total_allowed_amount": thresholds.get("p20")},
            "$$": {"max_total_allowed_amount": thresholds.get("p40")},
            "$$$": {"max_total_allowed_amount": thresholds.get("p60")},
            "$$$$": {"max_total_allowed_amount": thresholds.get("p80")},
            "$$$$$": {"min_total_allowed_amount": thresholds.get("p80")},
        },
    }


def _unavailable_prescription_benchmarks(year: int | None, state: str, city: str, rx_code_system: str, rx_code: str):
    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": "request" if year is not None else "env",
                "state": state or None,
                "city": city or None,
                "data_status": "unavailable",
                "input_code": {
                    "code_system": _normalize_code_system(rx_code_system),
                    "code": str(rx_code).strip().upper(),
                },
                "resolved_codes": [],
                "matched_via": [],
            },
            "benchmark": {
                "matched_rows": 0,
                "provider_count": 0,
                "total_prescriptions": 0.0,
                "total_allowed_amount": 0.0,
                "avg_total_allowed_amount": 0.0,
                "min_total_allowed_amount": 0.0,
                "max_total_allowed_amount": 0.0,
                "estimated_cost_level_thresholds": {},
            },
        }
    )


@blueprint.get(
    "/prescriptions/<rx_code_system>/<rx_code>/benchmarks",
    name="pricing.prescriptions.benchmarks.get",
)
async def get_prescription_benchmarks(request, rx_code_system: str, rx_code: str):
    """Return aggregate prescription benchmarks for a code and optional geography."""
    session = _get_session(request)
    args = request.args
    year = _parse_int(args.get("year"), "year", minimum=2013)
    state = str(args.get("state", "")).strip().upper()
    city = str(args.get("city", "")).strip().lower()
    if not await _is_table_available(session, provider_prescription_table.name):
        return _unavailable_prescription_benchmarks(year, state, city, rx_code_system, rx_code)
    year, year_source = await _resolve_year(session, provider_prescription_table, year)
    internal_rx_codes, code_context = await _resolve_internal_rx_codes_for_request(
        session,
        rx_code,
        dict({"rx_code_system": rx_code_system}, **dict(args)),
        default_system=rx_code_system,
    )
    filters = [
        provider_prescription_table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
        any_string_filter(provider_prescription_table.c.rx_code, internal_rx_codes, "rx_code"),
        provider_prescription_table.c.year == year,
    ]
    if state:
        filters.append(func.upper(provider_prescription_table.c.state) == state)
    if city:
        filters.append(func.lower(provider_prescription_table.c.city).like(f"%{city}%"))
    aggregate, thresholds = await _prescription_benchmark_values(session, and_(*filters))
    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": year_source,
                "state": state or None,
                "city": city or None,
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            },
            "benchmark": _prescription_benchmark_payload(aggregate, thresholds),
        }
    )

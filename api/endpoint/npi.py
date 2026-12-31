# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import asyncio
import contextlib
import hashlib
import ipaddress
import json
import logging
import os
import random
import re
import time
import urllib.parse
import uuid
from collections import OrderedDict, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime
from textwrap import dedent
from types import SimpleNamespace
from typing import Any, Optional

import sanic.exceptions
from sanic import Blueprint, response
from sqlalchemy import (
    BigInteger,
    Integer,
    String,
    any_,
    bindparam,
    func,
    select,
)
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import literal_column, text, tuple_

import api.plan_member_read as plan_member_read
import api.plan_scope_selection as plan_scope_selection
import api.provider_autocomplete_sql as provider_autocomplete_sql
import api.provider_search_sql as provider_search_sql
from api import network_canonical_office_promotion as office_promotion
from api import network_provider_only_npi as po_npi
from api import provider_detail_network_metadata
from api import provider_geo_claims_sql as _provider_geo_claims_sql_compat
from api import provider_geo_office as geo_office
from api.address_score_filter import address_score_filter as address_score_filter
from api.address_score_filter import address_score_filter_sql as address_score_filter_sql
from api.address_score_filter import (
    apply_detail_score_filter,
    apply_score_fallback_meta,
    is_strict_address_score,
    parse_min_address_score_with_flag,
)
from api.address_source_filter import address_source_filter as address_source_filter
from api.address_source_filter import (
    address_source_filter_sql,
    parse_min_address_sources,
)
from api.address_source_filter import filter_address_source_rows as filter_address_source_rows
from api.code_systems import EXTERNAL_PROCEDURE_CODE_SYSTEMS, INTERNAL_PROCEDURE_CODE_SYSTEM, INTERNAL_RX_CODE_SYSTEM
from api.custom_import_provider_sql import ProviderImportQuery
from api.endpoint.npi_match_candidates_sql import _match_geo_distance_expr as _match_geo_distance_expr
from api.endpoint.npi_match_candidates_sql import (
    build_match_candidate_locations_sql as build_match_candidate_locations_sql,
)
from api.endpoint.npi_match_candidates_sql import (
    build_match_candidate_taxonomy_arms as build_match_candidate_taxonomy_arms,
)
from api.endpoint.npi_match_candidates_sql import (
    build_match_candidate_taxonomy_filter_sql as build_match_candidate_taxonomy_filter_sql,
)
from api.endpoint.npi_match_candidates_sql import (
    build_matched_npis_address_from_sql as build_matched_npis_address_from_sql,
)
from api.endpoint.pagination import parse_pagination
from api.http.openapi_contract import openapi_query_params
from api.match_candidate_deadline import cap_statement_at_deadline
from api.match_candidate_deadline import match_candidate_deadline as match_candidate_deadline
from api.match_candidate_names import clinician_name_page_query as clinician_name_page_query
from api.match_candidate_names import matching_clinician_npis as matching_clinician_npis
from api.match_candidate_names import name_rule_priority as name_rule_priority
from api.match_candidate_parameters import _MATCH_CANDIDATES_MAX_LIMIT
from api.match_candidate_parameters import _entity_kind_from_code as _entity_kind_from_code
from api.match_candidate_parameters import (
    _normalize_match_candidate_entity_type as _normalize_match_candidate_entity_type,
)
from api.match_candidate_parameters import _normalize_match_candidate_float as _normalize_match_candidate_float
from api.match_candidate_parameters import _normalize_match_candidate_limit as _normalize_match_candidate_limit
from api.match_candidate_parameters import clinician_name_filter as clinician_name_filter
from api.network_address_scope import (
    _model_table_columns,
    _provider_detail_address_type_clause,
    canonical_network_read,
    current_network_address_scope,
    scoped_address_cache_key,
    scoped_address_insurance_predicate,
    scoped_address_parameters,
    scoped_address_relation_sql,
    scoped_address_statement,
    scoped_geo_search_capabilities,
    scoped_geo_search_relation_sql,
)
from api.network_address_scope import _npi_batch_address_filters as _npi_batch_address_filters
from api.network_address_scope import _request_selector as _request_selector
from api.network_address_scope import (
    has_scoped_geo_search_address_scores as has_scoped_geo_search_address_scores,
)
from api.network_address_scope import has_scoped_geo_search_source_count as has_scoped_geo_search_source_count
from api.network_address_scope import is_scoped_address_relation as is_scoped_address_relation
from api.network_provider_only_location_policy import PO_FALLBACK_ROW_FLAG
from api.network_read_execution import qualified_relation_sql
from api.npi_address_alias_hydration import group_provider_locations_by_premise as _group_provider_locations_by_premise
from api.npi_address_alias_hydration import premise_group_identity as _premise_group_identity_compat
from api.npi_address_alias_hydration import premise_group_pagination as _address_group_pagination
from api.npi_address_alias_hydration import premise_member_pagination as _member_pagination
from api.npi_address_score_helpers import (
    ALIAS_IDENTITY_TARGETS_FIELD,
    ALIAS_ROW_IDENTITIES_FIELD,
    PUBLIC_ADDRESS_SITE_KEY,
    UHC_PROVIDER_FILE_ADDRESS_STATUS,
    CollapsedAliasHydrationError,
    _attach_public_address_score,
    _attach_unified_score_internals,
    _build_search_location_from_mapping,
    _dedupe_keyed_addresses,
    _has_contact_value,
    _is_address_site_key_match,
    _is_public_street_level_address,
    _list_address_score_filter_sql,
    _merge_hydrated_location_candidates,
    _merge_unique_list_values,
    _overlay_unified_watermark_filter_sql,
    _project_sitemap_provider_rows,
    _provider_directory_profile_json,
    _rank_provider_locations,
    _selected_base_identity_list,
    _strip_public_address_debug_fields,
    _unified_list_candidate_projection,
    _unified_npi_column_flags,
    has_list_implicit_v5_scores,
    needs_scoped_column_warm,
    record_observed_table_columns,
    resolve_cached_table_columns,
    resolve_scoped_unified_columns_async,
    resolve_scoped_unified_columns_sync,
)
from api.npi_address_score_helpers import HYDRATED_IDENTITY_SCALAR_FIELDS as HYDRATED_IDENTITY_SCALAR_FIELDS
from api.npi_address_score_helpers import PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY as PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY
from api.npi_address_score_helpers import PUBLIC_ADDRESS_SCORE_KEY as PUBLIC_ADDRESS_SCORE_KEY
from api.npi_address_score_helpers import PUBLIC_ADDRESS_SCORE_TIER_KEY as PUBLIC_ADDRESS_SCORE_TIER_KEY
from api.npi_address_score_helpers import UNIFIED_HYDRATION_EXTRA_COLUMNS as UNIFIED_HYDRATION_EXTRA_COLUMNS
from api.npi_address_score_helpers import _address_freshness_timestamp as _address_freshness_timestamp
from api.npi_address_score_helpers import _address_key_and_site_key as _address_key_and_site_key
from api.npi_address_score_helpers import _address_number as _address_number
from api.npi_address_score_helpers import _address_site_keys as _address_site_keys
from api.npi_address_score_helpers import _address_type_rank as _address_type_rank
from api.npi_address_score_helpers import (
    _append_nearby_score_and_ownership_filters as _append_nearby_score_and_ownership_filters,
)
from api.npi_address_score_helpers import _base_address_row_identity as _base_address_row_identity
from api.npi_address_score_helpers import _fill_address_scalars as _fill_address_scalars
from api.npi_address_score_helpers import _fill_hydrated_identity_scalars as _fill_hydrated_identity_scalars
from api.npi_address_score_helpers import _group_npi_location_candidates as _group_npi_location_candidates
from api.npi_address_score_helpers import (
    _hydrate_address_query_rows_map as _hydrate_address_query_rows_map_helper,
)
from api.npi_address_score_helpers import _json_merge_identity_marker as _json_merge_identity_marker
from api.npi_address_score_helpers import (
    _match_candidate_column_sql_for_unified as _match_candidate_column_sql_for_unified,
)
from api.npi_address_score_helpers import _merge_address_key_group as _merge_address_key_group
from api.npi_address_score_helpers import _merge_address_lists as _merge_address_lists
from api.npi_address_score_helpers import _merge_duplicate_address as _merge_duplicate_address
from api.npi_address_score_helpers import _near_provider_column_sets as _near_provider_column_sets
from api.npi_address_score_helpers import _NearbyScoreFilterContext as _NearbyScoreFilterContext
from api.npi_address_score_helpers import (
    _non_overlapping_facility_ownership_sql as _non_overlapping_facility_ownership_sql,
)
from api.npi_address_score_helpers import _normalized_address_identity as _normalized_address_identity
from api.npi_address_score_helpers import _parse_address_datetime as _parse_address_datetime
from api.npi_address_score_helpers import _populate_near_provider_fields as _populate_near_provider_fields
from api.npi_address_score_helpers import _provider_location_sort_key as _provider_location_sort_key
from api.npi_address_score_helpers import _provider_profile_query_args as _provider_profile_query_args
from api.npi_address_score_helpers import _sync_root_winner_address_fields as _sync_root_winner_address_fields
from api.npi_address_site_collapse import (
    MERGED_ADDRESS_KEYS_FIELD,
    apply_collapsed_mrf_source_details,
    bind_merged_office_address_keys,
    build_mrf_source_detail,
    collect_list_selected_location_keys,
    extract_merged_office_address_keys,
    group_mrf_source_details_by_pair,
    merge_hydrated_list_locations,
    mrf_source_address_pairs,
    mrf_source_pair,
    record_merged_office_address_keys,
)
from api.npi_address_site_collapse import restore_merged_office_address_keys as restore_merged_office_address_keys
from api.npi_address_site_collapse import sync_detail_cache_merged_entry as sync_detail_cache_merged_entry
from api.npi_detail_cache_identity import NpiDetailCacheIdentity as _NpiDetailCacheIdentity
from api.npi_detail_cache_identity import directory_overlay_cache_identity
from api.npi_detail_cache_identity import npi_detail_cache_key as _format_npi_detail_cache_key
from api.npi_native_cache_identity import npi_canonical_publication_identity
from api.provider_autocomplete_sql import (
    _append_unique_search_taxonomy,
    _provider_card_from_mapping,
)
from api.provider_autocomplete_sql import _provider_card_primary_specialty as _provider_card_primary_specialty
from api.provider_autocomplete_sql import (
    _provider_card_primary_taxonomy_display as _provider_card_primary_taxonomy_display,
)
from api.provider_autocomplete_sql import _provider_card_taxonomy_code as _provider_card_taxonomy_code
from api.provider_autocomplete_sql import _provider_card_taxonomy_display as _provider_card_taxonomy_display
from api.provider_autocomplete_sql import _provider_card_zip5 as _provider_card_zip5
from api.provider_autocomplete_sql import _provider_display_name_from_mapping as _provider_display_name_from_mapping
from api.provider_demographic_filters import normalize_provider_sex_code
from api.provider_detail_sql import (
    _npi_detail_address_filters,
    _npi_detail_taxonomy_aggregate,
    _npi_taxonomy_batch_aggregate,
    any_bigint_filter,
    any_string_filter,
)
from api.provider_detail_sql import (
    _provider_directory_source_detail_statement as _provider_directory_source_detail_statement,
)
from api.provider_directory_dataset_sql import (
    PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE as PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE,
)
from api.provider_directory_dataset_sql import (
    PROVIDER_DIRECTORY_EVIDENCE_CAPABILITY_SQL as PROVIDER_DIRECTORY_EVIDENCE_CAPABILITY_SQL,
)
from api.provider_directory_dataset_sql import (
    _provider_directory_current_resource_ctes_sql as _provider_directory_current_resource_ctes_sql,
)
from api.provider_directory_dataset_sql import current_geo_evidence_sql as current_geo_evidence_sql
from api.provider_directory_dataset_sql import current_resource_lookup_sql as current_resource_lookup_sql
from api.provider_directory_dataset_sql import directory_current_dataset_ctes_sql as directory_current_dataset_ctes_sql
from api.provider_directory_dataset_sql import (
    directory_location_status_sql,
    extract_overlay_rows_by_npi,
    location_status_query,
    prune_editions_for_fhir_ids,
    prune_editions_for_overlay_npis,
    prune_editions_for_record_ids,
)
from api.provider_directory_dataset_sql import geo_evidence_by_candidate as geo_evidence_by_candidate
from api.provider_directory_dataset_sql import (
    legacy_affiliation_candidates_sql as _legacy_affiliation_candidates_sql_compat,
)
from api.provider_directory_dataset_sql import named_source_data_sql as named_source_data_sql
from api.provider_directory_dataset_sql import (
    provider_directory_current_resource_join_sql as _provider_directory_current_resource_join_sql_compat,
)
from api.provider_directory_dataset_sql import (
    provider_directory_network_resolution_sql as _provider_directory_network_resolution_sql_compat,
)
from api.provider_directory_overlay_members import MatchCandidateRunner as MatchCandidateRunner
from api.provider_directory_overlay_members import (
    OverlayQuerySpec,
    StatusQueryRunner,
    build_provider_directory_overlay_query_sql,
    execute_overlay_query_with_fallback,
    expand_overlay_members_for_request,
    expand_record_id_list,
    fetch_location_statuses_with_fallback,
    make_list_phone_filter,
)
from api.provider_directory_overlay_members import (
    execute_geo_evidence_with_fallback as execute_geo_evidence_with_fallback,
)
from api.provider_directory_overlay_members import (
    execute_match_candidates_with_overlay_fallback as execute_match_candidates_with_overlay_fallback,
)
from api.provider_geo_cursor import carried_cursor_total as carried_cursor_total
from api.provider_geo_cursor import decode_nearby_cursor, encode_nearby_cursor
from api.provider_geo_search import (
    ProviderGeoSearch,
    nearby_search_fields,
)
from api.provider_geo_search import collect_nearby_page_rows as collect_nearby_page_rows
from api.provider_geo_search import nearest_first_pages as nearest_first_pages
from api.provider_geo_search import prepare_nearby_projection_filters as prepare_nearby_projection_filters
from api.provider_geo_search import request_geo_search as request_geo_search
from api.provider_geo_search import resolve_nearby_taxonomy_arrays as resolve_nearby_taxonomy_arrays
from api.provider_geo_sql import (
    EXACT_GEO_PRECISION_CLAUSE,
    NearbySqlQuery,
    build_native_nearby_count_sql,
    build_native_nearby_sql,
    normalize_state_filter,
)
from api.provider_geo_sql import ImportedGeoQuery as ImportedGeoQuery
from api.provider_geo_sql import ImportedGeoStatements as ImportedGeoStatements
from api.provider_geo_sql import _fetch_imported_geo_page as _fetch_imported_geo_page
from api.provider_geo_sql import build_imported_geo_statements as build_imported_geo_statements
from api.provider_geo_sql import canonical_zip_anchor_statement as canonical_zip_anchor_statement
from api.provider_geo_sql import fetch_nearby_batch as fetch_nearby_batch
from api.provider_geo_sql import native_geo_entity_scope as native_geo_entity_scope
from api.provider_geo_sql import nearby_batch_identities as nearby_batch_identities
from api.provider_geo_sql import nearby_extra_clauses as nearby_extra_clauses
from api.provider_geo_sql import resolved_page_total as resolved_page_total
from api.provider_list_sql import _CUSTOM_IMPORT_PROVIDER_RELATION as _CUSTOM_IMPORT_PROVIDER_RELATION
from api.provider_list_sql import (
    _NATIVE_PROVIDER_RELATION,
    _NPI_COUNT_READ_SCOPE,
    _address_npi_filter,
    _address_site_key_filter,
    _address_zip5_filter,
    _append_array_filters,
    _bounded_provider_list_count,
    _extract_name_filters,
    _is_unified_address_table,
    _npi_count_read,
    _primary_address_order_clause,
    _provider_import_count_page,
    _provider_import_match_clause,
    _provider_import_membership_clause,
    _provider_import_relation_cte,
    _provider_indexed_location_address,
    _provider_list_address_type_clause,
    _provider_list_connection,
    _provider_list_count,
    _provider_list_parameters,
    _provider_list_phone_candidate_limit,
    _provider_list_statement,
    _provider_list_total_statement,
    _provider_native_entity_scope,
    _provider_page_access,
    _provider_plain_network_page,
    _provider_registry_page_cte,
    _resolve_network_count_or_address,
    _sql_with_ctes,
    _sql_with_prefix_ctes,
    resolve_phone_candidates_filter,
)
from api.provider_list_sql import MAX_PROVIDER_LIST_PHONE_CANDIDATES as MAX_PROVIDER_LIST_PHONE_CANDIDATES
from api.provider_list_sql import MIN_PROVIDER_LIST_PHONE_CANDIDATES as MIN_PROVIDER_LIST_PHONE_CANDIDATES
from api.provider_list_sql import _address_phone_candidates_cte as _address_phone_candidates_cte
from api.provider_list_sql import _address_phone_candidates_join as _address_phone_candidates_join
from api.provider_list_sql import _address_phone_candidates_lateral_from as _address_phone_candidates_lateral_from
from api.provider_list_sql import _address_phone_digits_filter as _address_phone_digits_filter
from api.provider_list_sql import _build_address_phone_candidates_cte as _build_address_phone_candidates_cte
from api.provider_list_sql import _PhoneCandidatesOptions as _PhoneCandidatesOptions
from api.provider_list_sql import _provider_import_order_clause as _provider_import_order_clause
from api.provider_name_search_sql import (
    NAME_LIKE_TEMPLATE,
    ORGANIZATION_LIKE_TEMPLATE,
    name_like_clause,
    nearby_name_filter_clause,
)
from api.provider_name_search_sql import name_search_tokens as _name_search_tokens_compat
from api.provider_name_search_sql import names_like_filter_clause as _build_names_like_filter_clause
from api.provider_name_search_sql import parse_provider_query as _parse_provider_query
from api.provider_name_search_sql import parsed_query_filter_clause as _parsed_query_filter_clause
from api.provider_name_search_sql import validate_name_query_tokens as _validate_name_query_tokens
from api.provider_office_status import (
    MIN_BATCH_ROLES,
    collect_status_members,
)
from api.provider_office_status import read_office_statuses as read_office_statuses
from api.provider_profile import _without_uncounted_postal_addresses
from api.provider_profile import compose_provider_profile as compose_provider_profile
from api.provider_profile import compose_provider_profile_evidence as compose_provider_profile_evidence
from api.provider_profile import compose_source_filtered_profile as compose_source_filtered_profile
from api.provider_profile import fetch_provider_profile_projection as fetch_provider_profile_projection
from api.provider_profile_composer_parts import profile_query_flags as profile_query_flags
from api.provider_profile_composer_parts import project_lean_provider_profile as project_lean_provider_profile
from api.provider_profile_composer_parts import warm_profile_specialty_cache as warm_profile_specialty_cache
from api.provider_profile_snapshot import (
    PROFILE_CANONICAL_TARGETS_SQL,
    profile_serving_targets_sql,
    provider_directory_read_snapshot,
    provider_directory_snapshot_read,
    provider_optional_read,
    provider_profile_read_snapshot,
    provider_read_savepoint,
    snapshot_relation_available,
)
from api.provider_profile_snapshot import provider_geo_read_snapshot as provider_geo_read_snapshot
from api.provider_search_sql import (
    plan_release_npi_scope as _plan_release_npi_scope,
)
from api.provider_search_sql import (
    provider_taxonomy_matched_npi_cte as _provider_taxonomy_matched_npi_cte,
)
from api.provider_search_sql import (
    taxonomy_classification_subquery as _taxonomy_classification_subquery,
)
from api.provider_specialty_filters import ensure_specialty_resolution_cache as ensure_specialty_resolution_cache
from api.provider_specialty_filters import resolve_provider_specialty_filter as resolve_provider_specialty_filter
from api.reader_metadata_cache import pg_attribute_columns_query, reader_metadata_get, reader_metadata_set
from db.connection import gather_reader_calls, has_reader_session, run_as_writer
from db.models import (
    AddressArchive,
    EntityAddressUnified,
    NPIAddress,
    NPIData,
    NPIDataOtherIdentifier,
    NPIDataTaxonomy,
    NPIDataTaxonomyGroup,
    NUCCTaxonomy,
    ProviderEnrichmentSummary,
    ProviderEnrollmentFFS,
    ProviderEnrollmentFFSAdditionalNPI,
    ProviderEnrollmentFFSAddress,
    ProviderEnrollmentFFSReassignment,
    ProviderEnrollmentFFSSecondarySpecialty,
    ProviderEnrollmentFQHC,
    ProviderEnrollmentHomeHealthAgency,
    ProviderEnrollmentHospice,
    ProviderEnrollmentHospital,
    ProviderEnrollmentRHC,
    ProviderEnrollmentSNF,
    db,
)
from db.models import Issuer as Issuer
from db.models import PlanNPIRaw as PlanNPIRaw
from db.models import ProviderDirectoryEndpoint as ProviderDirectoryEndpoint
from db.models import ProviderDirectoryHealthcareService as ProviderDirectoryHealthcareService
from db.models import ProviderDirectoryInsurancePlan as ProviderDirectoryInsurancePlan
from db.models import ProviderDirectoryOrganization as ProviderDirectoryOrganization
from db.models import ProviderDirectoryOrganizationAffiliation as ProviderDirectoryOrganizationAffiliation
from db.models import ProviderDirectoryPractitionerRole as ProviderDirectoryPractitionerRole
from db.models import ProviderDirectorySource as ProviderDirectorySource
from db.provider_directory_readiness import READINESS_INDEXES as READINESS_INDEXES
from process import provider_directory_profile as profile_artifact
from process.custom_import.read_core import _is_statement_timeout
from process.ext.address_format import (
    ADDRESS_FORMAT_FUNCTION,
    ADDRESS_FORMAT_SOURCE,
    ADDRESS_FORMAT_VERSION,
    render_formatted_address_v2,
)
from process.ext.contact_canon import canonicalize_one as canonicalize_contact_one
from process.ext.utils import download_it
from process.florida_mqa_profile import STANDARD_CATEGORIES as STANDARD_CATEGORIES

claims_geo = _provider_geo_claims_sql_compat
_premise_group_identity = _premise_group_identity_compat
_legacy_affiliation_candidates_sql = _legacy_affiliation_candidates_sql_compat
_provider_directory_current_resource_join_sql = _provider_directory_current_resource_join_sql_compat
_provider_directory_network_resolution_sql = _provider_directory_network_resolution_sql_compat
_name_search_tokens = _name_search_tokens_compat

_decode_nearby_cursor = decode_nearby_cursor
_encode_nearby_cursor = encode_nearby_cursor
_normalize_state_filter = normalize_state_filter
_name_like_clause = name_like_clause
_nearby_name_filter_clause = nearby_name_filter_clause
from process.openaddresses import exact_lookup_sql, fuzzy_lookup_sql, lookup_params_from_address, relaxed_lookup_sql
from process.provider_directory_named_edition import named_editions_for_session
from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID

_attach_selected_address_source_details = provider_detail_network_metadata.attach_provider_source_details
_project_provider_network_metadata = provider_detail_network_metadata.project_provider_network_metadata

blueprint = Blueprint("npi", url_prefix="/npi", version=1)
logger = logging.getLogger(__name__)
ENABLE_TRGM_FUZZY_NAME_SEARCH = False
_ADDRESS_ARCHIVE_CUTOVER_ENABLED = False
INTERNAL_MEDICATION_CODE_SYSTEM = INTERNAL_RX_CODE_SYSTEM
PROCEDURE_ALLOWED_CODE_SYSTEMS = {
    INTERNAL_PROCEDURE_CODE_SYSTEM,
    *EXTERNAL_PROCEDURE_CODE_SYSTEMS,
}
MEDICATION_ALLOWED_CODE_SYSTEMS = {
    INTERNAL_MEDICATION_CODE_SYSTEM,
    "NDC",
    "RXNORM",
}
CODE_TOKEN_PATTERN = re.compile(r"^[A-Z0-9._-]+$")
INT_CODE_PATTERN = re.compile(r"^-?\d+$")
CHAIN_PECOS_PROVIDER_TYPE_CODES = {"12-C1"}
PUBLIC_ADDRESS_EXCLUDED_COLUMNS = {
    "canonical_network_ids",
    "plans_network_array",
    "premise_key",
    "building_key",
    "global_logit",
    "payer_positive_logits",
    PO_FALLBACK_ROW_FLAG,
    "_address_site_keys",
    "_address_site_key_status",
    "_has_missing_collapsed_member",
    "_address_entity_type",
    "_is_inferred_npi",
    "_score_conflict",
    "_score_winner_identity",
    "_score_winner_type_rank",
    MERGED_ADDRESS_KEYS_FIELD,
    ALIAS_ROW_IDENTITIES_FIELD,
    ALIAS_IDENTITY_TARGETS_FIELD,
    "_deduped_line_variants",
    *office_promotion.PROMOTED_INTERNAL_FIELDS,
}
PUBLIC_NPI_EXCLUDED_COLUMNS = {
    "employer_identification_number",
    "parent_organization_tin",
    "search_taxonomy_codes",
}
PUBLIC_ADDRESS_SOURCE_DEBUG_COLUMNS = {
    "location_key",
    "entity_type",
    "entity_id",
    "entity_name",
    "entity_subtype",
    "row_origin",
    "archive_identity_version",
    "address_precision",
    "zip5",
    "state_code",
    "city_norm",
    "county_fips",
    "source_mask",
    "address_source_mask",
    "source_count",
    "independent_source_count",
    "multi_source_confirmed",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "is_hospital_facility",
    "min_payer_npi_location_count",
    "location_confidence_id",
    "confidence_score",
    "confidence_tier",
    "freshness_score",
    "address_sources",
}
MATCH_CANDIDATE_QUERY_PARAMS = {
    "clinician_name",
    "min_address_sources",
    "min_address_score",
    "strict_address_score",
    "address_site_key",
    "address_key",
    "lat",
    "long",
    "radius_miles",
    "phone",
    "entity_type_code",
    "entity_kind",
    "taxonomy_scope",
    "provider_type",
    "specialty",
    "include_subspecialties",
    "limit",
    "include_sources",
    "include_evidence",
    "debug",
}
PUBLIC_ADDRESS_EVIDENCE_DEBUG_COLUMNS = {
    "source_record_ids",
    "base_address_version",
    "inferred_npi",
    "inference_confidence",
    "inference_method",
}
# Per-address SOURCE + plan/network attribution surfaced BY DEFAULT when serving the
# unified address table, so a consumer can see where an address came from (NPPES /
# ACA / PTG-TiC) and which plans/networks it is associated with -- i.e. confirm an
# address is valid for a given plan/network. These columns do not exist on the
# legacy NPIAddress table, so they are only added for the EntityAddressUnified model.
PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS = {
    "address_sources",
    "address_precision",
    "source_count",
    "independent_source_count",
    "multi_source_confirmed",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "is_hospital_facility",
    "confidence_score",
    "confidence_tier",
    "aca_plan_array",
    "aca_network_array",
    "ptg_plan_array",
    "ptg_source_array",
    "group_plan_array",
}
MRF_SOURCE_DETAIL_KEY = "mrf_sources"
MRF_SOURCE_COUNT_KEY = "mrf_source_count"
_PROVIDER_DIRECTORY_OBSERVED_RESOURCE_TYPES = (
    "Practitioner",
    "PractitionerRole",
)
_PROVIDER_DIRECTORY_OBSERVED_DATASET_STATUSES = (
    "acquiring",
    "incomplete",
    "failed",
    "acquisition_abandoned",
    "validated",
)
_PROVIDER_DIRECTORY_OBSERVED_RESOURCE_LIMIT = 32
PROVIDER_DIRECTORY_PROFILE_SERVING_GENERATION_TABLE = "provider_directory_profile_serving_generation"
PROVIDER_DIRECTORY_PROFILE_SERVING_QUERY_TEMPLATE = """
    WITH serving_generation AS MATERIALIZED (
        SELECT singleton_key, generation_id, published_at, profile_as_of,
               status, operation, control_generation,
               {serving_targets_select}
          FROM {serving_generation_ref}
         WHERE singleton_key = 'global'
    )
    SELECT profile.npi, profile.profile_json,
           profile.generation_id AS materialization_generation_id,
           profile.published_at AS materialized_at,
           CAST(:profile_table_ref AS text) AS materialization_profile_relation,
           serving_generation.singleton_key AS serving_generation_key,
           serving_generation.control_generation AS serving_control_generation,
           serving_generation.targets_json AS serving_targets,
           COALESCE(
               serving_generation.generation_id,
               profile.generation_id
           ) AS generation_id,
           COALESCE(
               serving_generation.published_at,
               profile.published_at
           ) AS published_at,
           serving_generation.profile_as_of AS profile_as_of
           {evidence_select}
      FROM {profile_table_ref} AS profile
      LEFT JOIN serving_generation
        ON serving_generation.status = 'published'
       AND serving_generation.operation = 'publish'
       AND serving_generation.control_generation > 0
       AND serving_generation.generation_id IS NOT NULL
       AND serving_generation.published_at IS NOT NULL
       AND serving_generation.profile_as_of IS NOT NULL
       AND serving_generation.targets_json::jsonb = {canonical_targets_sql}
     WHERE profile.npi = ANY(CAST(:npis AS bigint[]))
       AND (
           NOT EXISTS (SELECT 1 FROM serving_generation)
           OR serving_generation.singleton_key = 'global'
       );
"""
PROVIDER_DIRECTORY_CATALOG_ALIAS_COLUMNS = (
    # Catalog labels describe ingestion aliases, not provider-verified products.
    "source_id",
    "org_name",
    "plan_name",
)
PUBLIC_NESTED_TAXONOMY_EXCLUDED_COLUMNS = {"npi", "checksum"}


def _public_nested_taxonomy_rows(rows: Sequence[Any]) -> list[dict[str, Any]]:
    public_rows: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for entry in rows or []:
        if not isinstance(entry, Mapping):
            continue
        public_entry_map = {
            str(key): value for key, value in entry.items() if str(key) not in PUBLIC_NESTED_TAXONOMY_EXCLUDED_COLUMNS
        }
        if not public_entry_map:
            continue
        dedupe_key = json.dumps(public_entry_map, default=str, sort_keys=True, separators=(",", ":"))
        if dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)
        public_rows.append(public_entry_map)
    return public_rows


# When true, the geo radius search returns providers at ALL geocoded service
# locations (NPPES primary/secondary PLUS TiC/PTG/ACA practice/site), matching the
# widened geo_idx partial predicate. Default OFF: the live geo_idx must be rebuilt
# to cover practice/site rows (via an entity_address_unified refresh) BEFORE this is
# enabled, otherwise the widened query cannot use the index and seq-scans the table.
GEO_SERVICE_LOCATIONS_ENV = "HLTHPRT_GEO_INCLUDE_SERVICE_LOCATIONS"
# Address types that are concrete service locations (the geo_idx + detail surface).
GEO_SERVICE_LOCATION_TYPES = ("primary", "secondary", "practice", "site")


def _should_include_geo_service_locations() -> bool:
    return os.getenv(GEO_SERVICE_LOCATIONS_ENV, "").strip().lower() in {"1", "true", "yes", "on"}


ADDRESS_SERVING_SOURCE_ENV = "HLTHPRT_ADDRESS_SERVING_SOURCE"
ADDRESS_SERVING_SOURCE_LEGACY = "legacy"
ADDRESS_SERVING_SOURCE_UNIFIED = "entity_address_unified"
FACILITY_ENROLLMENT_MODELS: dict[str, Any] = {
    "hospital": ProviderEnrollmentHospital,
    "hha": ProviderEnrollmentHomeHealthAgency,
    "hospice": ProviderEnrollmentHospice,
    "fqhc": ProviderEnrollmentFQHC,
    "rhc": ProviderEnrollmentRHC,
    "snf": ProviderEnrollmentSNF,
}


def _attach_public_address_site_key(target: dict[str, Any], source: Mapping[str, Any]) -> None:
    premise_key = source.get("premise_key")
    if premise_key not in (None, ""):
        target.setdefault(PUBLIC_ADDRESS_SITE_KEY, premise_key)


def _render_public_formatted_address(value: dict[str, Any]) -> None:
    component_keys = (
        "first_line",
        "second_line",
        "city_name",
        "state_name",
        "postal_code",
    )
    if "formatted_address" not in value and not any(key in value for key in component_keys):
        return
    value["formatted_address"] = render_formatted_address_v2(
        value.get("first_line"),
        value.get("second_line"),
        value.get("city_name"),
        value.get("state_name"),
        value.get("postal_code"),
        value.get("country_code"),
    )
    if "formatted_address_version" in value:
        value["formatted_address_version"] = ADDRESS_FORMAT_VERSION
    if "formatted_address_source" in value:
        value["formatted_address_source"] = ADDRESS_FORMAT_SOURCE


def _redact_internal_address_fields(value: Any, *, derive_scores: bool = True) -> Any:
    if isinstance(value, dict):
        _render_public_formatted_address(value)
        _attach_public_address_site_key(value, value)
        if derive_scores:
            _attach_public_address_score(value, value)
        for key in PUBLIC_ADDRESS_EXCLUDED_COLUMNS:
            value.pop(key, None)
        for child in value.values():
            _redact_internal_address_fields(child, derive_scores=derive_scores)
    elif isinstance(value, list):
        for child in value:
            _redact_internal_address_fields(child, derive_scores=derive_scores)
    return value


def _is_environment_flag_enabled(*names: str, default: bool = False) -> bool:
    for name in names:
        raw = os.getenv(name)
        if raw is None:
            continue
        text_value = str(raw).strip()
        if not text_value:
            continue
        return text_value.lower() in {"1", "true", "yes", "on"}
    return default


def _parse_bounded_int(
    raw_value: Any,
    *,
    param_name: str,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    if raw_value in (None, "", "null"):
        return default
    try:
        parsed = int(str(raw_value).strip())
    except ValueError as exc:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be an integer") from exc
    if parsed < minimum or parsed > maximum:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be between {minimum} and {maximum}")
    return parsed


def _parse_optional_bounded_int(
    raw_value: Any,
    *,
    param_name: str,
    minimum: int,
    maximum: int,
) -> Optional[int]:
    if raw_value in (None, "", "null"):
        return None
    try:
        parsed = int(str(raw_value).strip())
    except ValueError as exc:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be an integer") from exc
    if parsed < minimum or parsed > maximum:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be between {minimum} and {maximum}")
    return parsed


def _is_truthy_arg(raw_value: Any, *, default: bool) -> bool:
    if raw_value in (None, "", "null"):
        return default
    return str(raw_value).strip().lower() in {"1", "true", "yes", "on", "y"}


def _is_boolean_query_arg(raw_value: Any, param_name: str, *, default: bool) -> bool:
    if raw_value in (None, "", "null"):
        return default
    normalized = str(raw_value).strip().lower()
    if normalized in {"1", "true", "yes", "on", "y"}:
        return True
    if normalized in {"0", "false", "no", "off", "n"}:
        return False
    raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be boolean")


def _normalize_text_filter(raw_value: Any, *, param_name: str, max_length: int = 128) -> Optional[str]:
    if raw_value in (None, "", "null"):
        return None
    text_value = str(raw_value).strip()
    if not text_value:
        return None
    if len(text_value) > max_length:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' is too long (max {max_length} chars)")
    return text_value


def _normalize_ccn_filter(raw_value: Any) -> Optional[str]:
    ccn_value = _normalize_text_filter(raw_value, param_name="ccn", max_length=32)
    if ccn_value is None:
        return None
    normalized = re.sub(r"\s+", "", ccn_value.upper())
    if not re.fullmatch(r"[A-Z0-9-]+", normalized):
        raise sanic.exceptions.InvalidUsage("Parameter 'ccn' must be alphanumeric")
    return normalized


ENABLE_NPI_SCHEMA_CACHE = False
ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION = _is_environment_flag_enabled("HLTHPRT_NPI_SEARCH_TAXONOMY_PROJECTION_ENABLED")
_NPI_SEARCH_TAXONOMY_PROJECTION_READY_SQL = """
SELECT EXISTS (
    SELECT 1
      FROM pg_catalog.pg_index AS projection_index
      JOIN pg_catalog.pg_class AS projection_index_relation
        ON projection_index_relation.oid = projection_index.indexrelid
      JOIN pg_catalog.pg_am AS projection_index_method
        ON projection_index_method.oid = projection_index_relation.relam
      JOIN pg_catalog.pg_attribute AS projection_column
        ON projection_column.attrelid = projection_index.indrelid
       AND projection_column.attname = 'search_taxonomy_codes'
       AND NOT projection_column.attisdropped
     WHERE projection_index.indrelid = 'mrf.npi'::regclass
       AND projection_index_relation.relname = 'npi_idx_search_taxonomy_codes'
       AND projection_index_method.amname = 'gin'
       AND projection_index.indisvalid
       AND projection_index.indisready
       AND projection_index.indnkeyatts = 1
       AND projection_index.indexprs IS NULL
       AND projection_index.indpred IS NULL
       AND projection_index.indkey[0] = projection_column.attnum
       AND projection_column.attnotnull
       AND pg_catalog.format_type(
               projection_column.atttypid,
               projection_column.atttypmod
           ) = 'character varying[]'
);
"""


async def _assert_npi_search_taxonomy_projection_ready() -> None:
    """Fail startup when an enabled projection is not sealed and indexed."""

    if not ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION:
        return
    if await db.scalar(text(_NPI_SEARCH_TAXONOMY_PROJECTION_READY_SQL)) is not True:
        raise RuntimeError("npi_search_taxonomy_projection_not_ready")


@blueprint.listener("before_server_start")
async def _assert_npi_projection_before_start(_app, _loop):
    async with db.reader_session() if db.is_api_reader_enabled() else contextlib.nullcontext():
        await _assert_npi_search_taxonomy_projection_ready()


_NPI_SCHEMA_CACHE_TTL_SECONDS = 300.0
_TABLE_EXISTS_CACHE: dict[str, tuple[float, bool]] = {}
_TABLE_COLUMNS_CACHE: dict[str, tuple[float, set[str]]] = {}
_NPI_FILTER_CAPABILITIES_CACHE_STATE: dict[str, Optional[tuple[float, str, dict[str, bool]]]] = {"entry": None}
_NPI_PRIMARY_TOTAL_CACHE_STATE: dict[str, Optional[tuple[float, str, int]]] = {"entry": None}
_NPI_HAS_INSURANCE_TOTAL_CACHE: dict[str, tuple[float, int]] = {}
_NPI_ALL_TOTAL_TIMEOUT_SECONDS = 3.0
_MATCH_CANDIDATES_TIMEOUT_SECONDS = float(os.getenv("HLTHPRT_MATCH_CANDIDATES_TIMEOUT_SECONDS", "8.0"))
_MATCH_CANDIDATES_MAX_INTERNAL_ROWS = _MATCH_CANDIDATES_MAX_LIMIT * 8
_MATCH_CANDIDATES_DEFAULT_RADIUS_MILES = 1.0
_MATCH_CANDIDATES_MAX_RADIUS_MILES = 100.0
_NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS = 300.0
_NPI_DETAIL_RESPONSE_CACHE_MAX_KEYS = 4096
_NPI_DETAIL_RESPONSE_CACHE: OrderedDict[str, tuple[float, bytes]] = OrderedDict()
_NPI_DETAIL_RESPONSE_CACHE_MERGED: dict[str, tuple[tuple[int, str, tuple[str, ...]], ...]] = {}
_NPI_DETAIL_RESPONSE_CACHE_PROMOTED: dict[str, tuple[tuple[int, str, tuple[str, ...]], ...]] = {}
_NPI_DETAIL_RESPONSE_CACHE_LOCATIONS: dict[str, tuple[tuple[int, str, tuple[str, ...]], ...]] = {}
_TAXONOMY_CODES_CACHE_TTL_SECONDS = 600.0
_CLASSIFICATION_TAXONOMY_CODES_CACHE: dict[str, tuple[float, list[str]]] = {}
_CLASSIFICATION_NPI_CACHE_TTL_SECONDS = 600.0
_CLASSIFICATION_NPI_CACHE: dict[str, tuple[float, list[int]]] = {}
_CLASSIFICATION_CACHE_MAX_KEYS = 4


async def _get_taxonomy_codes_for_classification(classification: str, *, session=None) -> list[str]:
    key = str(classification or "").strip().lower()
    if not key:
        return []
    now = time.time()
    cached = _CLASSIFICATION_TAXONOMY_CODES_CACHE.get(key)
    if cached and (now - cached[0]) < _TAXONOMY_CODES_CACHE_TTL_SECONDS:
        return list(cached[1])

    query = select(NUCCTaxonomy.code).where(NUCCTaxonomy.classification == classification)
    if session is not None:
        rows = await session.execute(query)
        values = [row[0] for row in rows if row and row[0]]
    else:
        async with db.acquire() as conn:
            rows = await conn.all(query)
        values = [row[0] for row in rows if row and row[0]]
    _set_limited_classification_cache(
        _CLASSIFICATION_TAXONOMY_CODES_CACHE,
        key,
        values,
        now,
    )
    return list(values)


async def _classification_npi_rows(query, taxonomy_codes, session):
    """Read taxonomy-matched NPI rows through either supported DB seam."""

    if session is not None:
        query_result = await session.execute(
            query,
            {"taxonomy_codes": taxonomy_codes},
        )
        return query_result.all()
    async with db.acquire() as connection:
        return await connection.all(
            query,
            taxonomy_codes=taxonomy_codes,
        )


def _classification_npi_values(taxonomy_npi_rows) -> list[int]:
    """Normalize mapping and positional query rows into integer NPIs."""

    npi_values: list[int] = []
    for taxonomy_npi_row in taxonomy_npi_rows:
        mapping = getattr(taxonomy_npi_row, "_mapping", None)
        npi_value = mapping.get("npi") if mapping is not None else (taxonomy_npi_row[0] if taxonomy_npi_row else None)
        if npi_value is None:
            continue
        try:
            npi_values.append(int(npi_value))
        except TypeError, ValueError:
            continue
    return npi_values


async def _get_classification_npi_list(
    classification: str,
    *,
    primary_only: bool = True,
    session=None,
) -> list[int]:
    """Return the publication-scoped NPI list for one taxonomy classification."""

    classification_key = str(classification or "").strip().lower()
    if not classification_key:
        return []
    publication_identity = await _npi_canonical_publication_identity(session=session)
    cache_key = (
        f"{publication_identity}|{classification_key}|{'primary' if primary_only else 'all'}"
        if publication_identity is not None
        else None
    )
    now = time.time()
    cached = _CLASSIFICATION_NPI_CACHE.get(cache_key) if cache_key else None
    if cached and (now - cached[0]) < _CLASSIFICATION_NPI_CACHE_TTL_SECONDS:
        return list(cached[1])

    taxonomy_codes = await _get_taxonomy_codes_for_classification(classification, session=session)
    if not taxonomy_codes:
        return []

    schema = _runtime_db_schema()
    query = text(
        f"""
        SELECT DISTINCT t.npi
         FROM {schema}.npi_taxonomy AS t
         WHERE t.healthcare_provider_taxonomy_code = ANY(:taxonomy_codes)
           {"AND t.healthcare_provider_primary_taxonomy_switch = 'Y'" if primary_only else ""}
         ORDER BY t.npi
        """
    )
    taxonomy_npi_rows = await _classification_npi_rows(
        query,
        taxonomy_codes,
        session,
    )
    npi_list = _classification_npi_values(taxonomy_npi_rows)

    if cache_key is not None:
        _set_limited_classification_cache(
            _CLASSIFICATION_NPI_CACHE,
            cache_key,
            npi_list,
            now,
        )
    return list(npi_list)


def _set_limited_classification_cache(
    cache: dict[str, tuple[float, Any]],
    key: str,
    value: Any,
    now: float,
) -> None:
    cache[key] = (now, value)
    while len(cache) > _CLASSIFICATION_CACHE_MAX_KEYS:
        oldest_key = min(cache.items(), key=lambda item: item[1][0])[0]
        if oldest_key == key and len(cache) > 1:
            oldest_key = min(
                (
                    (candidate_key, candidate_value)
                    for candidate_key, candidate_value in cache.items()
                    if candidate_key != key
                ),
                key=lambda item: item[1][0],
            )[0]
        cache.pop(oldest_key, None)


def _taxonomy_group_subquery() -> str:
    return dedent(
        """
        (
            SELECT ARRAY_AGG(code) AS codes,
                   ARRAY_AGG(int_code) AS int_codes,
                   classification
              FROM mrf.nucc_taxonomy
             GROUP BY classification
        ) AS q
        """
    ).strip()


def _request_session(request) -> Any:
    return getattr(getattr(request, "ctx", None), "sa_session", None)


def _npi_serving_columns() -> tuple[Any, ...]:
    """Return columns available before taxonomy-projection activation."""

    return tuple(column for column in NPIData.__table__.columns if column.key != "search_taxonomy_codes")


_DB_SCHEMA_RE = re.compile(r"[a-z_][a-z0-9_]{0,62}", flags=re.ASCII)


def _runtime_db_schema() -> str:
    """Resolve the schema shared by runtime queries and Alembic."""

    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("npi_database_schema_configuration_conflicts")
    schema = runtime_schema or legacy_schema or "mrf"
    if _DB_SCHEMA_RE.fullmatch(schema) is None:
        raise RuntimeError("npi_database_schema_invalid")
    return schema


async def _named_directory_editions(session, schema, source_ids=None):
    """Keep generation-scoped network responses on their existing source pin."""
    if current_network_address_scope() is not None:
        return ()
    return await named_editions_for_session(session, schema, source_ids, include_full_header=False)


def _schema_cache_key(table_name: str) -> str:
    return scoped_address_relation_sql(f"{_runtime_db_schema()}.{table_name}")


def _cache_get(cache: dict[str, tuple[float, Any]], key: str) -> Any:
    if not ENABLE_NPI_SCHEMA_CACHE:
        return None
    entry = cache.get(key)
    if entry is None:
        return None
    cached_at, value = entry
    if (time.monotonic() - cached_at) > _NPI_SCHEMA_CACHE_TTL_SECONDS:
        cache.pop(key, None)
        return None
    return value


def _cache_set(cache: dict[str, tuple[float, Any]], key: str, value: Any) -> Any:
    if ENABLE_NPI_SCHEMA_CACHE:
        cache[key] = (time.monotonic(), value)
    return value


def _filter_cache_get() -> Optional[dict[str, bool]]:
    if not ENABLE_NPI_SCHEMA_CACHE:
        return None
    cache_entry = _NPI_FILTER_CAPABILITIES_CACHE_STATE["entry"]
    if cache_entry is None:
        return None
    cached_at, schema_key, value = cache_entry
    if (time.monotonic() - cached_at) > _NPI_SCHEMA_CACHE_TTL_SECONDS:
        _NPI_FILTER_CAPABILITIES_CACHE_STATE["entry"] = None
        return None
    if schema_key != _runtime_db_schema():
        _NPI_FILTER_CAPABILITIES_CACHE_STATE["entry"] = None
        return None
    return dict(value)


def _filter_cache_set(value: dict[str, bool]) -> dict[str, bool]:
    if ENABLE_NPI_SCHEMA_CACHE:
        _NPI_FILTER_CAPABILITIES_CACHE_STATE["entry"] = (
            time.monotonic(),
            _runtime_db_schema(),
            dict(value),
        )
    return value


def _primary_total_cache_get(publication_identity: str) -> Optional[int]:
    if not ENABLE_NPI_SCHEMA_CACHE:
        return None
    cache_entry = _NPI_PRIMARY_TOTAL_CACHE_STATE["entry"]
    if cache_entry is None:
        return None
    cached_at, cached_identity, value = cache_entry
    if (time.monotonic() - cached_at) > _NPI_SCHEMA_CACHE_TTL_SECONDS:
        _NPI_PRIMARY_TOTAL_CACHE_STATE["entry"] = None
        return None
    if cached_identity != publication_identity:
        _NPI_PRIMARY_TOTAL_CACHE_STATE["entry"] = None
        return None
    return int(value)


def _primary_total_cache_set(publication_identity: str, value: int) -> int:
    if ENABLE_NPI_SCHEMA_CACHE:
        _NPI_PRIMARY_TOTAL_CACHE_STATE["entry"] = (
            time.monotonic(),
            publication_identity,
            int(value),
        )
    return int(value)


def _has_insurance_total_cache_key(
    publication_identity: str,
    city: Optional[str],
    state: Optional[str],
) -> str:
    city_key = (city or "").strip().upper()
    state_key = (state or "").strip().upper()
    return f"{publication_identity}|{city_key}|{state_key}"


def _has_insurance_total_cache_get(
    publication_identity: str,
    city: Optional[str],
    state: Optional[str],
) -> Optional[int]:
    cached = _cache_get(
        _NPI_HAS_INSURANCE_TOTAL_CACHE,
        _has_insurance_total_cache_key(publication_identity, city, state),
    )
    if cached is None:
        return None
    return int(cached)


def _has_insurance_total_cache_set(
    publication_identity: str,
    city: Optional[str],
    state: Optional[str],
    value: int,
) -> int:
    return int(
        _cache_set(
            _NPI_HAS_INSURANCE_TOTAL_CACHE,
            _has_insurance_total_cache_key(publication_identity, city, state),
            int(value),
        )
    )


PROVIDER_DIRECTORY_VISIBILITY_TABLES = (
    "provider_directory_source",
    "provider_directory_endpoint_dataset",
    "provider_directory_dataset_resource",
)


# Provider address lists are paged by default; all or 0 returns the full ranked list.
# Positive batch address limits share the exact-provider ceiling.
NPI_DETAIL_ADDRESS_DEFAULT_LIMIT = 200
NPI_DETAIL_ADDRESS_MAX_LIMIT = 1000
NPI_BATCH_MAX_SIZE = 100
NPI_BATCH_ADDRESS_DEFAULT_LIMIT = 10
NPI_BATCH_ADDRESS_MAX_LIMIT = NPI_DETAIL_ADDRESS_MAX_LIMIT
NPI_DETAIL_ADDRESS_GROUP_DEFAULT_LIMIT = 10
NPI_DETAIL_ADDRESS_GROUP_MAX_LIMIT = 10
NPI_DETAIL_ADDRESS_GROUP_MEMBER_LIMIT = 5
NPI_SEARCH_ADDRESS_DEFAULT_LIMIT = 3
ADDRESS_GROUPING_FLAT = "flat"
ADDRESS_GROUPING_PREMISE = "premise"
ADDRESS_GROUPING_VALUES = {ADDRESS_GROUPING_FLAT, ADDRESS_GROUPING_PREMISE}


def _npi_detail_cache_key(identity: _NpiDetailCacheIdentity) -> str:
    address_source = (
        os.getenv(
            ADDRESS_SERVING_SOURCE_ENV,
            ADDRESS_SERVING_SOURCE_UNIFIED,
        )
        .strip()
        .lower()
    )
    return scoped_address_cache_key(
        _format_npi_detail_cache_key(
            identity,
            schema=_runtime_db_schema(),
            address_source=address_source,
        )
    )


def _npi_detail_response_cache_get(cache_key: str) -> bytes | None:
    caches = (
        _NPI_DETAIL_RESPONSE_CACHE,
        _NPI_DETAIL_RESPONSE_CACHE_MERGED,
        _NPI_DETAIL_RESPONSE_CACHE_PROMOTED,
        _NPI_DETAIL_RESPONSE_CACHE_LOCATIONS,
    )
    return office_promotion.detail_cache_get(
        caches,
        cache_key,
        ttl_seconds=_NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS,
        max_keys=_NPI_DETAIL_RESPONSE_CACHE_MAX_KEYS,
        now_monotonic=time.monotonic(),
    )


def _npi_detail_response_cache_set(
    cache_key: str,
    payload: bytes,
    merged_keys: Mapping[tuple[int, str], tuple[str, ...]] | None = None,
    *,
    promoted_members: Mapping[tuple[int, str], tuple[str, ...]] | None = None,
    promoted_locations: Mapping[tuple[int, str], tuple[str, ...]] | None = None,
) -> bytes:
    caches = (
        _NPI_DETAIL_RESPONSE_CACHE,
        _NPI_DETAIL_RESPONSE_CACHE_MERGED,
        _NPI_DETAIL_RESPONSE_CACHE_PROMOTED,
        _NPI_DETAIL_RESPONSE_CACHE_LOCATIONS,
    )
    return office_promotion.detail_cache_set(
        caches,
        cache_key,
        payload,
        (merged_keys, promoted_members, promoted_locations),
        ttl_seconds=_NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS,
        max_keys=_NPI_DETAIL_RESPONSE_CACHE_MAX_KEYS,
        now_monotonic=time.monotonic(),
    )


def _is_npi_detail_response_cacheable(
    data: dict[str, Any],
    *,
    force_address_update: bool,
    sync_geocode: bool,
) -> bool:
    if force_address_update:
        return False
    if not sync_geocode:
        return True
    address_list = list(data.get("address_list") or [])
    for group in data.get("address_groups") or []:
        if isinstance(group, Mapping):
            address_list.extend(group.get("members") or [])
    for address in address_list:
        if isinstance(address, dict) and not address.get("lat"):
            return False
    return True


def _add_canonical_contact_fields_to_address(address: dict[str, Any]) -> dict[str, Any]:
    if not (_has_contact_value(address.get("telephone_number")) or _has_contact_value(address.get("fax_number"))):
        return address

    canonical = canonicalize_contact_one(
        (
            address.get("telephone_number"),
            address.get("fax_number"),
            address.get("country_code") or "US",
        )
    )
    if not _has_contact_value(address.get("phone_number")) and _has_contact_value(canonical.get("phone_number")):
        address["phone_number"] = canonical.get("phone_number")
    if not _has_contact_value(address.get("phone_extension")) and _has_contact_value(canonical.get("phone_extension")):
        address["phone_extension"] = canonical.get("phone_extension")
    if not _has_contact_value(address.get("fax_number_digits")) and _has_contact_value(
        canonical.get("fax_number_digits")
    ):
        address["fax_number_digits"] = canonical.get("fax_number_digits")
    if not _has_contact_value(address.get("fax_extension")) and _has_contact_value(canonical.get("fax_extension")):
        address["fax_extension"] = canonical.get("fax_extension")
    return address


def _dedupe_addresses_by_key(addresses: Sequence[Any]) -> list[dict[str, Any]]:
    """Merge every nonempty canonical address key into one public member."""
    deduped, unkeyed = _dedupe_keyed_addresses(addresses)
    return [_add_canonical_contact_fields_to_address(address) for address in (deduped + unkeyed)]


def _finalize_public_provider_address(
    address: dict[str, Any],
    *,
    include_sources: bool,
    include_evidence: bool,
    suppress_conflicting_site_key: bool = False,
) -> dict[str, Any]:
    """Remove serving internals while preserving the full public member row."""
    _render_public_formatted_address(address)
    if suppress_conflicting_site_key and address.get("_address_site_key_status") == "conflicting":
        address.pop("premise_key", None)
        address.pop(PUBLIC_ADDRESS_SITE_KEY, None)
    else:
        _attach_public_address_site_key(address, address)
    _attach_public_address_score(address, address)
    _strip_public_address_debug_fields(
        address,
        excluded_columns=PUBLIC_ADDRESS_EXCLUDED_COLUMNS,
        source_debug_only_columns=PUBLIC_ADDRESS_SOURCE_DEBUG_COLUMNS - PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS,
        evidence_debug_columns=PUBLIC_ADDRESS_EVIDENCE_DEBUG_COLUMNS,
        include_sources=include_sources,
        include_evidence=include_evidence,
    )
    return address


from api.npi.directory_affiliation_sql import _EMPTY_AFFILIATION_NETWORK_CTE_SQL as _EMPTY_AFFILIATION_NETWORK_CTE_SQL
from api.npi.directory_affiliation_sql import _affiliation_plan_cap_ctes_sql as _affiliation_plan_cap_ctes_sql
from api.npi.directory_affiliation_sql import (
    _affiliation_plan_resolution_cte_sql as _affiliation_plan_resolution_cte_sql,
)
from api.npi.directory_affiliation_sql import _dataset_affiliation_network_sql as _dataset_affiliation_network_sql
from api.npi.directory_affiliation_sql import _dataset_affiliation_plan_sql as _dataset_affiliation_plan_sql
from api.npi.directory_affiliation_sql import _legacy_affiliation_network_sql as _legacy_affiliation_network_sql
from api.npi.directory_affiliation_sql import _legacy_affiliation_plan_sql as _legacy_affiliation_plan_sql
from api.npi.directory_affiliation_sql import (
    _provider_directory_affiliation_evidence_sql as _provider_directory_affiliation_evidence_sql,
)
from api.npi.directory_affiliation_sql import (
    _provider_directory_affiliation_evidence_union_sql as _provider_directory_affiliation_evidence_union_sql,
)
from api.npi.directory_affiliation_sql import (
    _provider_directory_affiliation_network_ctes_sql as _provider_directory_affiliation_network_ctes_sql,
)
from api.npi.directory_affiliation_sql import (
    _provider_directory_requested_affiliation_ctes_sql as _provider_directory_requested_affiliation_ctes_sql,
)
from api.npi.directory_evidence_fetch import (
    _attach_provider_directory_source_details as _attach_provider_directory_source_details,
)
from api.npi.directory_evidence_fetch import (
    _disable_provider_directory_evidence_jit as _disable_provider_directory_evidence_jit,
)
from api.npi.directory_evidence_fetch import (
    _fetch_provider_directory_affiliation_evidence_map as _fetch_provider_directory_affiliation_evidence_map,
)
from api.npi.directory_evidence_fetch import (
    _fetch_provider_directory_role_evidence_map as _fetch_provider_directory_role_evidence_map,
)
from api.npi.directory_evidence_fetch import (
    _fetch_provider_directory_source_detail_map as _fetch_provider_directory_source_detail_map,
)
from api.npi.directory_evidence_fetch import (
    _has_provider_directory_plan_scalars as _has_provider_directory_plan_scalars,
)
from api.npi.directory_evidence_fetch import _map_source_details as _map_source_details
from api.npi.directory_evidence_fetch import _provider_directory_evidence_tables as _provider_directory_evidence_tables
from api.npi.directory_evidence_mapping import (
    _append_provider_directory_network_evidence as _append_provider_directory_network_evidence,
)
from api.npi.directory_evidence_mapping import (
    _append_provider_directory_plan_evidence as _append_provider_directory_plan_evidence,
)
from api.npi.directory_evidence_mapping import (
    _bounded_provider_directory_fhir_codings as _bounded_provider_directory_fhir_codings,
)
from api.npi.directory_evidence_mapping import (
    _bounded_provider_directory_fhir_strings as _bounded_provider_directory_fhir_strings,
)
from api.npi.directory_evidence_mapping import (
    _bounded_provider_directory_fhir_text as _bounded_provider_directory_fhir_text,
)
from api.npi.directory_evidence_mapping import (
    _directory_affiliation_keys_from_records as _directory_affiliation_keys_from_records,
)
from api.npi.directory_evidence_mapping import _directory_role_keys_from_records as _directory_role_keys_from_records
from api.npi.directory_evidence_mapping import _directory_source_ids as _directory_source_ids
from api.npi.directory_evidence_mapping import (
    _map_provider_directory_affiliation_evidence as _map_provider_directory_affiliation_evidence,
)
from api.npi.directory_evidence_mapping import (
    _map_provider_directory_role_evidence as _map_provider_directory_role_evidence,
)
from api.npi.directory_evidence_mapping import (
    _merge_provider_directory_affiliation_fields as _merge_provider_directory_affiliation_fields,
)
from api.npi.directory_evidence_mapping import (
    _merge_provider_directory_role_evidence as _merge_provider_directory_role_evidence,
)
from api.npi.directory_evidence_mapping import (
    _normalized_provider_directory_api_base as _normalized_provider_directory_api_base,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_affiliation_evidence_fields as _provider_directory_affiliation_evidence_fields,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_affiliation_keys_from_addresses as _provider_directory_affiliation_keys_from_addresses,
)
from api.npi.directory_evidence_mapping import _provider_directory_catalog_alias as _provider_directory_catalog_alias
from api.npi.directory_evidence_mapping import (
    _provider_directory_endpoint_details as _provider_directory_endpoint_details,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_endpoint_group_key as _provider_directory_endpoint_group_key,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_endpoint_provenance as _provider_directory_endpoint_provenance,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_endpoint_provenance_item as _provider_directory_endpoint_provenance_item,
)
from api.npi.directory_evidence_mapping import _provider_directory_evidence_field as _provider_directory_evidence_field
from api.npi.directory_evidence_mapping import _provider_directory_evidence_list as _provider_directory_evidence_list
from api.npi.directory_evidence_mapping import (
    _provider_directory_evidence_payload as _provider_directory_evidence_payload,
)
from api.npi.directory_evidence_mapping import _provider_directory_fhir_meta as _provider_directory_fhir_meta
from api.npi.directory_evidence_mapping import (
    _provider_directory_fhir_provenance as _provider_directory_fhir_provenance,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_fhir_url_identity as _provider_directory_fhir_url_identity,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_healthcare_service_details as _provider_directory_healthcare_service_details,
)
from api.npi.directory_evidence_mapping import _provider_directory_period as _provider_directory_period
from api.npi.directory_evidence_mapping import _provider_directory_plan_metadata as _provider_directory_plan_metadata
from api.npi.directory_evidence_mapping import (
    _provider_directory_practitioner_role_details as _provider_directory_practitioner_role_details,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_record_ids_from_address as _provider_directory_record_ids_from_address,
)
from api.npi.directory_evidence_mapping import _provider_directory_role_detail as _provider_directory_role_detail
from api.npi.directory_evidence_mapping import (
    _provider_directory_role_evidence_fields as _provider_directory_role_evidence_fields,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_role_keys_from_addresses as _provider_directory_role_keys_from_addresses,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_selected_endpoint_keys as _provider_directory_selected_endpoint_keys,
)
from api.npi.directory_evidence_mapping import (
    _provider_directory_source_ids_from_addresses as _provider_directory_source_ids_from_addresses,
)
from api.npi.directory_role_sql import (
    _CURRENT_PROVIDER_DIRECTORY_TYPED_RESOURCE_MODELS as _CURRENT_PROVIDER_DIRECTORY_TYPED_RESOURCE_MODELS,
)
from api.npi.directory_role_sql import (
    _PROVIDER_DIRECTORY_REQUESTED_ROLE_CTES_TEMPLATE as _PROVIDER_DIRECTORY_REQUESTED_ROLE_CTES_TEMPLATE,
)
from api.npi.directory_role_sql import (
    _PROVIDER_DIRECTORY_ROLE_EVIDENCE_SQL_TEMPLATE as _PROVIDER_DIRECTORY_ROLE_EVIDENCE_SQL_TEMPLATE,
)
from api.npi.directory_role_sql import (
    _PROVIDER_DIRECTORY_ROLE_JIT_DISABLED_ATTR as _PROVIDER_DIRECTORY_ROLE_JIT_DISABLED_ATTR,
)
from api.npi.directory_role_sql import (
    MAX_PROVIDER_DIRECTORY_FHIR_PROVENANCE_TEXT_LENGTH as MAX_PROVIDER_DIRECTORY_FHIR_PROVENANCE_TEXT_LENGTH,
)
from api.npi.directory_role_sql import (
    MAX_PROVIDER_DIRECTORY_FHIR_PROVENANCE_VALUES as MAX_PROVIDER_DIRECTORY_FHIR_PROVENANCE_VALUES,
)
from api.npi.directory_role_sql import MAX_PROVIDER_DIRECTORY_PLANS_PER_ROLE as MAX_PROVIDER_DIRECTORY_PLANS_PER_ROLE
from api.npi.directory_role_sql import (
    MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_KEYS as MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_KEYS,
)
from api.npi.directory_role_sql import (
    MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_ROWS as MAX_PROVIDER_DIRECTORY_ROLE_EVIDENCE_ROWS,
)
from api.npi.directory_role_sql import (
    MAX_PROVIDER_DIRECTORY_ROLE_REFERENCE_DETAILS as MAX_PROVIDER_DIRECTORY_ROLE_REFERENCE_DETAILS,
)
from api.npi.directory_role_sql import (
    PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE as PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE,
)
from api.npi.directory_role_sql import (
    PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_COLUMNS as PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_COLUMNS,
)
from api.npi.directory_role_sql import (
    PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_REQUIREMENTS as PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_SCALAR_REQUIREMENTS,
)
from api.npi.directory_role_sql import (
    PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE as PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE,
)
from api.npi.directory_role_sql import _current_typed_resource_ctes_sql as _current_typed_resource_ctes_sql
from api.npi.directory_role_sql import _dataset_plan_scalar_sql as _dataset_plan_scalar_sql
from api.npi.directory_role_sql import _dataset_role_plan_candidates_sql as _dataset_role_plan_candidates_sql
from api.npi.directory_role_sql import _dataset_role_plan_resources_sql as _dataset_role_plan_resources_sql
from api.npi.directory_role_sql import _dataset_role_plan_sql as _dataset_role_plan_sql
from api.npi.directory_role_sql import _direct_plan_network_sql as _direct_plan_network_sql
from api.npi.directory_role_sql import _insurance_plan_active_sql as _insurance_plan_active_sql
from api.npi.directory_role_sql import _legacy_role_plan_sql as _legacy_role_plan_sql
from api.npi.directory_role_sql import _missing_catalog_plan_ctes_sql as _missing_catalog_plan_ctes_sql
from api.npi.directory_role_sql import _named_role_evidence_sql as _named_role_evidence_sql
from api.npi.directory_role_sql import _network_derived_role_plans_cte_sql as _network_derived_role_plans_cte_sql
from api.npi.directory_role_sql import (
    _provider_directory_catalog_plan_ctes_sql as _provider_directory_catalog_plan_ctes_sql,
)
from api.npi.directory_role_sql import (
    _provider_directory_current_payload_column_sql as _provider_directory_current_payload_column_sql,
)
from api.npi.directory_role_sql import _provider_directory_evidence_union_sql as _provider_directory_evidence_union_sql
from api.npi.directory_role_sql import (
    _provider_directory_network_plan_ctes_sql as _provider_directory_network_plan_ctes_sql,
)
from api.npi.directory_role_sql import _provider_directory_plan_cap_ctes_sql as _provider_directory_plan_cap_ctes_sql
from api.npi.directory_role_sql import (
    _provider_directory_plan_evidence_payload_sql as _provider_directory_plan_evidence_payload_sql,
)
from api.npi.directory_role_sql import (
    _provider_directory_plan_network_match_sql as _provider_directory_plan_network_match_sql,
)
from api.npi.directory_role_sql import (
    _provider_directory_reference_resource_id_sql as _provider_directory_reference_resource_id_sql,
)
from api.npi.directory_role_sql import (
    _provider_directory_requested_role_ctes_sql as _provider_directory_requested_role_ctes_sql,
)
from api.npi.directory_role_sql import _provider_directory_role_ctes_sql as _provider_directory_role_ctes_sql
from api.npi.directory_role_sql import _provider_directory_role_evidence_sql as _provider_directory_role_evidence_sql
from api.npi.directory_role_sql import _role_catalog_status_cte_sql as _role_catalog_status_cte_sql
from api.npi.directory_role_sql import (
    _scoped_current_insurance_plan_ctes_sql as _scoped_current_insurance_plan_ctes_sql,
)


def _public_mrf_source_url(value: Any) -> str | None:
    """Return a credential-free public HTTP source identity."""
    source_url = _provider_directory_fhir_url_identity(value)
    if not source_url:
        return None
    parsed = urllib.parse.urlsplit(source_url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        return None
    hostname = parsed.hostname.lower()
    normalized_hostname = hostname.rstrip(".")
    if normalized_hostname == "localhost" or normalized_hostname.endswith(".localhost"):
        return None
    try:
        literal_ip = ipaddress.ip_address(normalized_hostname)
    except ValueError:
        return source_url
    if not literal_ip.is_global:
        return None
    return source_url


def _mrf_source_address_pairs(addresses: Sequence[Any]) -> list[tuple[int, str]]:
    """Return exact and site-collapsed MRF-backed address identities."""
    return mrf_source_address_pairs(addresses, json_array_value=_json_array_value)


_MRF_SOURCE_DETAILS_QUERY = """
    WITH selected(npi, address_key) AS (
        SELECT selected_npi, selected_address_key
          FROM UNNEST(
                   CAST(:npis AS bigint[]),
                   CAST(:address_keys AS uuid[])
               ) AS selected_rows(selected_npi, selected_address_key)
    )
    SELECT evidence.npi,
           evidence.address_key,
           MIN(BTRIM(evidence.issuer_name)) AS issuer_name,
           COALESCE(
               ARRAY_AGG(DISTINCT evidence.issuer_id ORDER BY evidence.issuer_id)
                   FILTER (WHERE evidence.issuer_id IS NOT NULL),
               ARRAY[]::integer[]
           ) AS issuer_ids,
           COALESCE(
               ARRAY_AGG(
                   DISTINCT BTRIM(evidence.source_url)
                   ORDER BY BTRIM(evidence.source_url)
               ) FILTER (
                   WHERE NULLIF(BTRIM(evidence.source_url), '') IS NOT NULL
               ),
               ARRAY[]::varchar[]
           ) AS source_urls
      FROM selected
      JOIN {evidence_table} AS evidence
        ON evidence.npi = selected.npi
       AND evidence.address_key = selected.address_key
     WHERE NULLIF(BTRIM(evidence.issuer_name), '') IS NOT NULL
  GROUP BY evidence.npi,
           evidence.address_key,
           LOWER(BTRIM(evidence.issuer_name))
  ORDER BY evidence.npi,
           evidence.address_key,
           LOWER(BTRIM(evidence.issuer_name))
"""


_mrf_source_pair = mrf_source_pair


def _mrf_source_detail(source_row: Mapping[str, Any]) -> dict[str, Any] | None:
    """Build one public issuer-level MRF source detail."""
    return build_mrf_source_detail(source_row, public_url_filter=_public_mrf_source_url)


def _mrf_source_details_by_pair(
    source_rows: Sequence[Any],
    selected_pairs: set[tuple[int, str]],
) -> dict[tuple[int, str], list[dict[str, Any]]]:
    """Group valid source details by exact selected address."""
    return group_mrf_source_details_by_pair(source_rows, selected_pairs, public_url_filter=_public_mrf_source_url)


def _apply_mrf_source_details(
    addresses: Sequence[Any],
    details_by_pair: Mapping[tuple[int, str], list[dict[str, Any]]],
) -> None:
    """Attach grouped source details to their exact or collapsed address rows."""
    apply_collapsed_mrf_source_details(
        addresses, details_by_pair, detail_key=MRF_SOURCE_DETAIL_KEY, count_key=MRF_SOURCE_COUNT_KEY
    )


async def _attach_list_address_source_details(
    targets: Sequence[Any],
    merged_keys_by_office: Mapping[tuple[int, str], tuple[str, ...]],
    *,
    include_sources: bool,
    include_role_evidence: bool,
    session: Any,
) -> None:
    """Attach source details for finalized list rows while preserving collapsed alias provenance."""
    with bind_merged_office_address_keys():
        record_merged_office_address_keys(merged_keys_by_office)
        await _attach_selected_address_source_details(
            targets,
            include_sources=include_sources,
            include_role_evidence=include_role_evidence,
            session=session,
        )


async def _attach_mrf_source_details(
    addresses: Sequence[Any],
    *,
    session: Any = None,
) -> None:
    """Attach issuer-level MRF provenance to exact selected addresses."""
    address_pairs = _mrf_source_address_pairs(addresses)
    if not address_pairs:
        return
    if not await _is_table_available("mrf_address_evidence", session=session):
        return
    evidence_table = _schema_cache_key("mrf_address_evidence")
    query_result = await _execute_stmt(
        text(_MRF_SOURCE_DETAILS_QUERY.format(evidence_table=evidence_table)),
        session=session,
        params={
            "npis": [npi for npi, _address_key in address_pairs],
            "address_keys": [address_key for _npi, address_key in address_pairs],
        },
    )
    details_by_pair = _mrf_source_details_by_pair(query_result.all(), set(address_pairs))
    _apply_mrf_source_details(addresses, details_by_pair)


async def _execute_stmt(stmt: Any, *, session: Any = None, params: Optional[dict[str, Any]] = None):

    stmt, params = scoped_address_statement(stmt), scoped_address_parameters(params or {})
    if session is None and current_network_address_scope() is None:
        return await _npi_count_read(lambda: db.execute(stmt, **(params or {})))
    if session is None:
        from db.connection import current_session

        try:
            session = current_session()
        except RuntimeError as error:
            raise sanic.exceptions.ServiceUnavailable("Canonical network Reader is unavailable.") from error
    await cap_statement_at_deadline(session)
    return await _npi_count_read(lambda: session.execute(stmt, params))


def _normalize_provider_enrichment_show_mode(raw_value: Any) -> str:
    return "chain" if str(raw_value or "").strip().lower() == "chain" else "default"


def _include_chain_provider_enrichment(raw_value: Any) -> bool:
    return _normalize_provider_enrichment_show_mode(raw_value) == "chain"


def _normalize_provider_enrichment_view(raw_value: Any) -> str:
    value = str(raw_value or "").strip().lower()
    if not value:
        return "full"
    if value in {"full", "summary"}:
        return value
    raise sanic.exceptions.InvalidUsage("view must be one of: full, summary")


def _unique_non_empty(values: Sequence[Any]) -> list[Any]:
    seen_values: set[Any] = set()
    output_values: list[Any] = []
    for value in values:
        if value is None:
            continue
        if isinstance(value, str):
            value = value.strip()
            if not value:
                continue
        if value in seen_values:
            continue
        seen_values.add(value)
        output_values.append(value)
    return output_values


def _serialize_ffs_reassignment_row(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "reassigning_enrollment_id": row.get("reassigning_enrollment_id"),
        "receiving_enrollment_id": row.get("receiving_enrollment_id"),
        "counterparty_npi": int(row["counterparty_npi"]) if row.get("counterparty_npi") is not None else None,
        "counterparty_provider_type_code": row.get("counterparty_provider_type_code"),
        "counterparty_provider_type_text": row.get("counterparty_provider_type_text"),
        "reporting_year": row.get("reporting_year"),
    }


def _is_chain_ffs_enrollment_payload(payload: dict[str, Any]) -> bool:
    multiple_npi_flag = str(payload.get("multiple_npi_flag") or "").strip().upper()
    provider_type_code = str(payload.get("provider_type_code") or "").strip().upper()
    return multiple_npi_flag == "Y" or provider_type_code in CHAIN_PECOS_PROVIDER_TYPE_CODES


def _partition_ffs_enrollment_payloads(
    rows: Sequence[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    visible_rows: list[dict[str, Any]] = []
    chain_rows: list[dict[str, Any]] = []
    for row in rows:
        if _is_chain_ffs_enrollment_payload(row):
            chain_rows.append(row)
        else:
            visible_rows.append(row)
    return visible_rows, chain_rows


def _initialize_ffs_summary_overrides(
    visible_rows_by_npi: Mapping[int, Sequence[Mapping[str, Any]]],
) -> tuple[dict[int, dict[str, Any]], dict[str, int], list[str]]:
    summary_overrides_by_npi: dict[int, dict[str, Any]] = {}
    npi_by_enrollment: dict[str, int] = {}
    all_enrollment_ids: list[str] = []
    for npi_value, enrollment_rows in visible_rows_by_npi.items():
        enrollment_ids = _unique_non_empty([enrollment.get("enrollment_id") for enrollment in enrollment_rows])
        pecos_ids = _unique_non_empty([enrollment.get("pecos_asct_cntl_id") for enrollment in enrollment_rows])
        summary_overrides_by_npi[npi_value] = {
            "ffs_enrollment_ids": enrollment_ids,
            "ffs_pecos_asct_cntl_ids": pecos_ids,
            "ffs_secondary_provider_type_codes": [],
            "ffs_secondary_provider_type_texts": [],
            "ffs_practice_zip_codes": [],
            "ffs_practice_cities": [],
            "ffs_practice_states": [],
            "ffs_related_npis": [],
            "ffs_related_npi_count": 0,
            "ffs_reassignment_in_count": 0,
            "ffs_reassignment_out_count": 0,
        }
        for enrollment_id in enrollment_ids:
            npi_by_enrollment[enrollment_id] = npi_value
            all_enrollment_ids.append(enrollment_id)
    return (
        summary_overrides_by_npi,
        npi_by_enrollment,
        _unique_non_empty(all_enrollment_ids),
    )


async def _apply_ffs_related_npi_overrides(
    summary_overrides_by_npi: dict[int, dict[str, Any]],
    npi_by_enrollment: Mapping[str, int],
    enrollment_ids: Sequence[str],
    *,
    session: Any = None,
) -> None:
    if not await _is_table_available(
        ProviderEnrollmentFFSAdditionalNPI.__tablename__,
        session=session,
    ):
        return
    statement = (
        select(
            ProviderEnrollmentFFSAdditionalNPI.enrollment_id,
            ProviderEnrollmentFFSAdditionalNPI.additional_npi,
        )
        .where(any_string_filter(ProviderEnrollmentFFSAdditionalNPI.enrollment_id, enrollment_ids, "enrollment_ids"))
        .order_by(
            ProviderEnrollmentFFSAdditionalNPI.enrollment_id.asc(),
            ProviderEnrollmentFFSAdditionalNPI.additional_npi.asc(),
        )
    )
    query_result = await _execute_stmt(statement, session=session)
    related_by_npi: dict[int, list[int]] = defaultdict(list)
    for enrollment_id, additional_npi in query_result.all():
        npi_value = npi_by_enrollment.get(str(enrollment_id))
        if additional_npi is not None and npi_value is not None:
            related_by_npi[npi_value].append(int(additional_npi))
    for npi_value, related_npis in related_by_npi.items():
        unique_related_npis = _unique_non_empty(related_npis)
        summary_overrides_by_npi[npi_value]["ffs_related_npis"] = unique_related_npis
        summary_overrides_by_npi[npi_value]["ffs_related_npi_count"] = len(unique_related_npis)


async def _apply_ffs_address_overrides(
    summary_overrides_by_npi: dict[int, dict[str, Any]],
    npi_by_enrollment: Mapping[str, int],
    enrollment_ids: Sequence[str],
    *,
    session: Any = None,
) -> None:
    if not await _is_table_available(
        ProviderEnrollmentFFSAddress.__tablename__,
        session=session,
    ):
        return
    statement = (
        select(
            ProviderEnrollmentFFSAddress.enrollment_id,
            ProviderEnrollmentFFSAddress.zip_code,
            ProviderEnrollmentFFSAddress.city,
            ProviderEnrollmentFFSAddress.state,
        )
        .where(any_string_filter(ProviderEnrollmentFFSAddress.enrollment_id, enrollment_ids, "enrollment_ids"))
        .order_by(
            ProviderEnrollmentFFSAddress.enrollment_id.asc(),
            ProviderEnrollmentFFSAddress.state.asc().nullslast(),
            ProviderEnrollmentFFSAddress.city.asc().nullslast(),
            ProviderEnrollmentFFSAddress.zip_code.asc().nullslast(),
        )
    )
    query_result = await _execute_stmt(statement, session=session)
    values_by_field: dict[str, dict[int, list[str]]] = {
        "ffs_practice_zip_codes": defaultdict(list),
        "ffs_practice_cities": defaultdict(list),
        "ffs_practice_states": defaultdict(list),
    }
    for enrollment_id, zip_code, city, state in query_result.all():
        npi_value = npi_by_enrollment.get(str(enrollment_id))
        if npi_value is None:
            continue
        for field_name, field_value in zip(
            values_by_field,
            (zip_code, city, state),
        ):
            if field_value:
                values_by_field[field_name][npi_value].append(str(field_value))
    for npi_value, summary in summary_overrides_by_npi.items():
        for field_name, values_by_npi in values_by_field.items():
            summary[field_name] = _unique_non_empty(values_by_npi.get(npi_value, []))


async def _apply_ffs_specialty_overrides(
    summary_overrides_by_npi: dict[int, dict[str, Any]],
    npi_by_enrollment: Mapping[str, int],
    enrollment_ids: Sequence[str],
    *,
    session: Any = None,
) -> None:
    if not await _is_table_available(
        ProviderEnrollmentFFSSecondarySpecialty.__tablename__,
        session=session,
    ):
        return
    statement = (
        select(
            ProviderEnrollmentFFSSecondarySpecialty.enrollment_id,
            ProviderEnrollmentFFSSecondarySpecialty.provider_type_code,
            ProviderEnrollmentFFSSecondarySpecialty.provider_type_text,
        )
        .where(
            any_string_filter(ProviderEnrollmentFFSSecondarySpecialty.enrollment_id, enrollment_ids, "enrollment_ids")
        )
        .order_by(
            ProviderEnrollmentFFSSecondarySpecialty.enrollment_id.asc(),
            ProviderEnrollmentFFSSecondarySpecialty.provider_type_code.asc(),
        )
    )
    query_result = await _execute_stmt(statement, session=session)
    codes_by_npi: dict[int, list[str]] = defaultdict(list)
    texts_by_npi: dict[int, list[str]] = defaultdict(list)
    for enrollment_id, provider_type_code, provider_type_text in query_result.all():
        npi_value = npi_by_enrollment.get(str(enrollment_id))
        if npi_value is None:
            continue
        if provider_type_code:
            codes_by_npi[npi_value].append(str(provider_type_code))
        if provider_type_text:
            texts_by_npi[npi_value].append(str(provider_type_text))
    for npi_value, summary in summary_overrides_by_npi.items():
        summary["ffs_secondary_provider_type_codes"] = _unique_non_empty(codes_by_npi.get(npi_value, []))
        summary["ffs_secondary_provider_type_texts"] = _unique_non_empty(texts_by_npi.get(npi_value, []))


async def _fetch_ffs_reassignment_counts(
    enrollment_column: Any,
    enrollment_ids: Sequence[str],
    npi_by_enrollment: Mapping[str, int],
    *,
    session: Any = None,
) -> dict[int, int]:
    statement = (
        select(enrollment_column, func.count().label("row_count"))
        .where(any_string_filter(enrollment_column, enrollment_ids, "enrollment_ids"))
        .group_by(enrollment_column)
    )
    query_result = await _execute_stmt(statement, session=session)
    counts_by_npi: dict[int, int] = defaultdict(int)
    for enrollment_id, row_count in query_result.all():
        npi_value = npi_by_enrollment.get(str(enrollment_id))
        if npi_value is not None:
            counts_by_npi[npi_value] += int(row_count or 0)
    return dict(counts_by_npi)


async def _apply_ffs_reassignment_overrides(
    summary_overrides_by_npi: dict[int, dict[str, Any]],
    npi_by_enrollment: Mapping[str, int],
    enrollment_ids: Sequence[str],
    *,
    session: Any = None,
) -> None:
    if not await _is_table_available(
        ProviderEnrollmentFFSReassignment.__tablename__,
        session=session,
    ):
        return
    out_counts_by_npi = await _fetch_ffs_reassignment_counts(
        ProviderEnrollmentFFSReassignment.reassigning_enrollment_id,
        enrollment_ids,
        npi_by_enrollment,
        session=session,
    )
    in_counts_by_npi = await _fetch_ffs_reassignment_counts(
        ProviderEnrollmentFFSReassignment.receiving_enrollment_id,
        enrollment_ids,
        npi_by_enrollment,
        session=session,
    )
    for npi_value, summary in summary_overrides_by_npi.items():
        summary["ffs_reassignment_out_count"] = out_counts_by_npi.get(npi_value, 0)
        summary["ffs_reassignment_in_count"] = in_counts_by_npi.get(npi_value, 0)


async def _fetch_ffs_summary_overrides(
    visible_rows_by_npi: dict[int, list[dict[str, Any]]],
    *,
    session: Any = None,
) -> dict[int, dict[str, Any]]:
    """Build per-NPI FFS enrollment summary overrides from detail tables."""
    (
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
    ) = _initialize_ffs_summary_overrides(visible_rows_by_npi)

    if not all_enrollment_ids:
        return summary_overrides_by_npi
    await _apply_ffs_related_npi_overrides(
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
        session=session,
    )
    await _apply_ffs_address_overrides(
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
        session=session,
    )
    await _apply_ffs_specialty_overrides(
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
        session=session,
    )
    await _apply_ffs_reassignment_overrides(
        summary_overrides_by_npi,
        npi_by_enrollment,
        all_enrollment_ids,
        session=session,
    )
    return summary_overrides_by_npi


async def _fast_has_insurance_count(city: Optional[str], state: Optional[str], *, session=None, deadline=None) -> int:
    required_columns = {"npi", "type", "plans_network_array"}
    if city:
        required_columns.add("city_name")
    if state:
        required_columns.add("state_name")
    metadata_options = {"session": session} if session is not None else {}
    address_model = await _address_serving_model(required_columns, **metadata_options)
    publication_identity = await _npi_count_cache_identity(address_model, **metadata_options)
    has_cached_insurance_count = (
        _has_insurance_total_cache_get(publication_identity, city, state) if publication_identity is not None else None
    )
    if has_cached_insurance_count is not None:
        return has_cached_insurance_count
    has_inf = "inferred_npi" in (_cached_unified_table_columns(session) or {"inferred_npi"})
    stmt = _provider_list_total_statement(
        address_model, has_insurance=True, city=city, state=state, has_inferred_npi=has_inf
    )
    if deadline is not None:
        async with _provider_list_connection(db, None, session) as conn:
            count = int(await _provider_list_count(conn, stmt, {}, session, deadline=deadline))
    else:
        async with db.session() as count_session:
            count_result = await count_session.execute(stmt)
            count = int(count_result.scalar() or 0)
    if publication_identity is None:
        return count
    return _has_insurance_total_cache_set(publication_identity, city, state, count)


async def _fast_primary_npi_count(*, session=None, deadline=None) -> int:
    metadata_options = {"session": session} if session is not None else {}
    address_model = await _address_serving_model({"type"}, **metadata_options)
    publication_identity = await _npi_count_cache_identity(address_model, **metadata_options)
    cached = _primary_total_cache_get(publication_identity) if publication_identity is not None else None
    if cached is not None:
        return cached
    has_inf = "inferred_npi" in (_cached_unified_table_columns(session) or {"inferred_npi"})
    stmt = _provider_list_total_statement(address_model, has_inferred_npi=has_inf)
    scalar_fn = getattr(db, "scalar", None)
    if deadline is not None:
        async with _provider_list_connection(db, None, session) as conn:
            count = int(await _provider_list_count(conn, stmt, {}, session, deadline=deadline))
        if publication_identity is None:
            return count
        return _primary_total_cache_set(publication_identity, count)
    if scalar_fn is not None:
        try:
            scalar_value = await scalar_fn(stmt)
            count = int(scalar_value or 0)
            if publication_identity is None:
                return count
            return _primary_total_cache_set(publication_identity, count)
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as exc:  # pragma: no cover - fallback for lightweight test doubles
            if isinstance(exc, TimeoutError) or (isinstance(exc, DBAPIError) and _is_statement_timeout(exc)):
                raise
            logger.debug(
                "Primary NPI count scalar path failed; using acquire path (%s)",
                type(exc).__name__,
            )
    async with db.acquire() as conn:
        count_rows = await conn.all(stmt)
    fallback_value = count_rows[0][0] if count_rows else 0
    count = int(fallback_value or 0)
    if publication_identity is None:
        return count
    return _primary_total_cache_set(publication_identity, count)


def _nearby_geo_type_clause(address_table_sql: str) -> str:
    """Return the partial geo-index address-type predicate."""

    if _is_unified_address_table(address_table_sql) and _should_include_geo_service_locations():
        type_list = ", ".join(f"'{address_type}'" for address_type in GEO_SERVICE_LOCATION_TYPES)
        return f"AND a.type IN ({type_list})"
    return "AND (a.type = 'primary' OR a.type = 'secondary')"


def _nearby_sql_query(
    taxonomy_conditions: str,
    extra_clause: str,
    ilike_clause: str,
    *,
    use_taxonomy_filter: bool,
    primary_only: bool = False,
    address_table_sql: str = "mrf.npi_address",
    geo_precision_clause: str = "",
    provider_search: ProviderGeoSearch | None = None,
) -> NearbySqlQuery:
    """Return normalized query fragments for native and imported nearby SQL."""

    network_search_sql = scoped_geo_search_relation_sql(address_table_sql, extra_clause, ilike_clause)
    network_capabilities = scoped_geo_search_capabilities() if network_search_sql else None
    is_unified = _is_unified_address_table(address_table_sql)
    unified_cols = _cached_unified_table_columns() if is_unified else set()
    return NearbySqlQuery(
        taxonomy_conditions=taxonomy_conditions,
        extra_clause=extra_clause,
        ilike_clause=ilike_clause,
        use_taxonomy_filter=use_taxonomy_filter,
        primary_only=primary_only,
        address_table_sql=address_table_sql,
        geo_precision_clause=geo_precision_clause,
        geo_type_clause=_nearby_geo_type_clause(address_table_sql),
        address_has_entity_type=is_unified and (not unified_cols or "entity_type" in unified_cols),
        address_has_inferred_npi=is_unified and (not unified_cols or "inferred_npi" in unified_cols),
        address_has_confidence_score=is_unified and (not unified_cols or "confidence_score" in unified_cols),
        **nearby_search_fields(
            network_search_sql,
            provider_search,
            extra_clause,
            ilike_clause,
            network_capabilities=network_capabilities,
        ),
    )


def _build_nearby_sql(
    taxonomy_conditions: str,
    extra_clause: str,
    ilike_clause: str,
    *,
    use_taxonomy_filter: bool,
    primary_only: bool = False,
    address_table_sql: str = "mrf.npi_address",
    geo_precision_clause: str = "",
    **page_options,
) -> str:
    """Build the native KNN nearby-provider query for the selected address model."""

    nearby = _nearby_sql_query(
        taxonomy_conditions,
        extra_clause,
        ilike_clause,
        use_taxonomy_filter=use_taxonomy_filter,
        primary_only=primary_only,
        address_table_sql=address_table_sql,
        geo_precision_clause=geo_precision_clause,
    )
    if not page_options.get("use_search_page", False):
        nearby = replace(nearby, search_table_sql=None)
    return build_native_nearby_sql(nearby, **page_options)


def _build_nearby_count_sql(
    taxonomy_conditions: str,
    extra_clause: str,
    ilike_clause: str,
    *,
    use_taxonomy_filter: bool,
    primary_only: bool = False,
    address_table_sql: str = "mrf.npi_address",
    geo_precision_clause: str = "",
    bbox_clause: str = "",
) -> str:
    """Build the exact provider-address count query for nearby search."""

    return build_native_nearby_count_sql(
        _nearby_sql_query(
            taxonomy_conditions,
            extra_clause,
            ilike_clause,
            use_taxonomy_filter=use_taxonomy_filter,
            primary_only=primary_only,
            address_table_sql=address_table_sql,
            geo_precision_clause=geo_precision_clause,
        ),
        bbox_clause=bbox_clause,
    )


_NEARBY_CURSOR_IGNORED_PARAMS = frozenset({"cursor", "include_total", "limit", "paginate"})


def _nearby_cursor_scope(
    args: Mapping[str, Any],
    *,
    po_geo_source: str | None = None,
    use_office_identity: bool = False,
    office_geo_source: str | None = None,
) -> str:
    values = plan_scope_selection.cursor_scope_arg_entries(args, _NEARBY_CURSOR_IGNORED_PARAMS)
    network_scope = current_network_address_scope()
    if network_scope is not None:
        values.append(("network_manifest_sha256", network_scope.manifest.manifest_sha256))
        values.append(("network_access_scope_sha256", network_scope.access_scope_sha256 or ""))
        selection = network_scope.network_ids, network_scope.legacy_checksums, network_scope.excluded_network_ids
        values.append(("network_selection", selection))
    po_npi.append_po_cursor_scope(values, network_scope, po_geo_source)
    geo_office.append_office_cursor_scope(values, use_office_identity=use_office_identity, geo_source=office_geo_source)
    serialized = json.dumps(values, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _nearby_cursor_filter(
    cursor: tuple[float, int, str] | None, *, key_column: str = "address_key"
) -> tuple[str, dict[str, Any]]:
    """Return the KNN keyset predicate and parameters for one geo batch."""

    if cursor is None:
        return "", {}
    cursor_clause = dedent(
        f"""

           AND (
               a.cursor_distance_meters,
               a.npi_code,
               a.{key_column}
           ) > (
               CAST(:cursor_distance_meters AS double precision),
               CAST(:cursor_npi AS bigint),
               CAST(:cursor_address_key AS uuid)
           )
        """
    ).rstrip()
    return cursor_clause, {
        "cursor_distance_meters": cursor[0],
        "cursor_npi": cursor[1],
        "cursor_address_key": cursor[2],
    }


def _exact_geo_precision_clause(address_table_sql: str) -> str:
    return EXACT_GEO_PRECISION_CLAUSE if _is_unified_address_table(address_table_sql) else ""


def _names_like_filter_clause(alias: str, names: Sequence[str], base_param: str = "name_like") -> tuple[str, dict]:
    return _build_names_like_filter_clause(
        alias, names, base_param=base_param, enable_trgm_fuzzy=ENABLE_TRGM_FUZZY_NAME_SEARCH
    )


def _normalize_zip_code(raw: Optional[str], param_name: str) -> Optional[str]:
    if raw is None:
        return None
    text_value = str(raw).strip()
    if not text_value:
        return None
    digits = "".join(ch for ch in text_value if ch.isdigit())
    if len(digits) < 5:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must contain at least 5 digits")
    return digits[:5]


def _normalize_phone_digits(raw: Optional[str]) -> Optional[str]:
    if raw is None:
        return None
    text_value = str(raw).strip()
    if not text_value:
        return None
    digits = "".join(ch for ch in text_value if ch.isdigit())
    if len(digits) < 7 or len(digits) > 15:
        raise sanic.exceptions.InvalidUsage("phone must contain between 7 and 15 digits")
    return digits


def _normalize_uuid_key(raw: Optional[str], param_name: str) -> Optional[str]:
    if raw is None:
        return None
    text_value = str(raw).strip()
    if not text_value:
        return None
    try:
        return str(uuid.UUID(text_value))
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be a valid UUID") from exc


def _normalize_address_key(raw: Optional[str]) -> Optional[str]:
    return _normalize_uuid_key(raw, "address_key")


def _normalize_exact_npi(raw: Optional[str]) -> Optional[int]:
    if raw is None:
        return None
    text_value = str(raw).strip()
    if not text_value:
        return None
    if not re.fullmatch(r"[1-9][0-9]{9}", text_value):
        raise sanic.exceptions.InvalidUsage("npi must be exactly 10 digits and cannot start with zero")
    return int(text_value)


def _normalize_code_system(raw: Optional[str], param_name: str, allowed: set[str]) -> str:
    value = str(raw or "").strip().upper()
    if not value:
        raise sanic.exceptions.InvalidUsage(f"{param_name} is required when codes are provided")
    if value not in allowed:
        allowed_values = ", ".join(sorted(allowed))
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be one of: {allowed_values}")
    return value


def _parse_code_tokens(raw: Optional[str], param_name: str) -> list[str]:
    if raw is None:
        return []
    tokens: list[str] = []
    seen_tokens: set[str] = set()
    for item in str(raw).split(","):
        token = item.strip().upper()
        if not token:
            continue
        if not CODE_TOKEN_PATTERN.fullmatch(token):
            raise sanic.exceptions.InvalidUsage(f"{param_name} contains invalid code token: {item!r}")
        if token in seen_tokens:
            continue
        seen_tokens.add(token)
        tokens.append(token)
    return tokens


def _to_int_codes(values: Sequence[str], param_name: str) -> list[int]:
    parsed_codes: list[int] = []
    seen_codes: set[int] = set()
    for value in values:
        if not INT_CODE_PATTERN.fullmatch(str(value)):
            raise sanic.exceptions.InvalidUsage(f"{param_name} must contain numeric codes for internal matching")
        parsed = int(value)
        if parsed in seen_codes:
            continue
        seen_codes.add(parsed)
        parsed_codes.append(parsed)
    return parsed_codes


def _parse_optional_year(raw: Optional[str], param_name: str = "year") -> Optional[int]:
    if raw in (None, ""):
        return None
    try:
        year = int(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be an integer >= 2013") from exc
    if year < 2013:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be >= 2013")
    return year


async def _is_table_available(table_name: str, *, session: Any = None) -> bool:
    cache_key = _schema_cache_key(table_name)
    if (is_available := snapshot_relation_available(cache_key)) is not None:
        return is_available
    has_guarded_read = getattr(session, "info", {}).get("api_reader_verified") is True
    if has_guarded_read:
        hit, cached_available = reader_metadata_get(session, "npi_exists", cache_key)
        if hit:
            return bool(cached_available)
    elif (cached := _cache_get(_TABLE_EXISTS_CACHE, cache_key)) is not None:
        return bool(cached)
    try:
        result = await _execute_stmt(
            text("SELECT to_regclass(:table_name);"), session=session, params={"table_name": cache_key}
        )
        rows = result.all()
        available = bool(rows and rows[0] and rows[0][0])
        if has_guarded_read:
            return bool(reader_metadata_set(session, "npi_exists", cache_key, available))
        return bool(_cache_set(_TABLE_EXISTS_CACHE, cache_key, available))
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:  # pragma: no cover - defensive fallback for transient DB states
        if _NPI_COUNT_READ_SCOPE.get() is not None:
            raise
        return False


async def _resolve_npi_filter_capabilities(*, session: Any = None) -> dict[str, bool]:
    has_guarded_read = getattr(session, "info", {}).get("api_reader_verified") is True
    schema_key = _runtime_db_schema()
    if has_guarded_read:
        hit, cached_caps = reader_metadata_get(session, "npi_filter_caps", schema_key)
        if hit:
            return dict(cached_caps)
    elif (cached := _filter_cache_get()) is not None:
        return cached
    model_columns = _model_table_columns(NPIAddress)
    capability_map = {
        "npi_procedures_array_available": "procedures_array" in model_columns,
        "npi_medications_array_available": "medications_array" in model_columns,
        "pricing_provider_procedure_available": False,
        "pricing_provider_prescription_available": False,
    }
    if ENABLE_NPI_SCHEMA_CACHE or has_guarded_read:
        try:
            column_query_result = await _execute_stmt(
                pg_attribute_columns_query(filtered=True),
                session=session,
                params={
                    "table_ref": _schema_cache_key(NPIAddress.__tablename__),
                    "column_names": ["procedures_array", "medications_array"],
                },
            )
            columns = {str(column_row[0]) for column_row in column_query_result.all() if column_row and column_row[0]}
            capability_map["npi_procedures_array_available"] = "procedures_array" in columns
            capability_map["npi_medications_array_available"] = "medications_array" in columns
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception:  # pragma: no cover - defensive fallback for transient DB states
            capability_map["npi_procedures_array_available"] = "procedures_array" in model_columns
            capability_map["npi_medications_array_available"] = "medications_array" in model_columns

    capability_map["pricing_provider_procedure_available"] = await _is_table_available(
        "pricing_provider_procedure", session=session
    )
    capability_map["pricing_provider_prescription_available"] = await _is_table_available(
        "pricing_provider_prescription", session=session
    )
    if has_guarded_read:
        return dict(reader_metadata_set(session, "npi_filter_caps", schema_key, dict(capability_map)))
    return _filter_cache_set(capability_map)


async def _table_columns(table_name: str, *, session: Any = None, cache_key_override: str | None = None) -> set[str]:
    is_u = cache_key_override is None and table_name == EntityAddressUnified.__tablename__
    scope = current_network_address_scope() if is_u else None
    cols = await resolve_scoped_unified_columns_async(
        scope, session, _model_table_columns(EntityAddressUnified), _table_columns
    )
    if cols is not None:
        return cols
    scope_schema = getattr(scope.manifest, "schema_name", None) if scope is not None else None
    cache_key = cache_key_override or (
        f"{scope_schema}.{table_name}" if scope_schema else _schema_cache_key(table_name)
    )
    has_guarded_read = getattr(session, "info", {}).get("api_reader_verified") is True
    if has_guarded_read:
        hit, cached_cols = reader_metadata_get(session, "npi_columns", cache_key)
        if hit:
            return record_observed_table_columns(cache_key, cached_cols)
    elif (cached_columns := _cache_get(_TABLE_COLUMNS_CACHE, cache_key)) is not None:
        return record_observed_table_columns(cache_key, cached_columns)
    try:
        column_result = await _execute_stmt(
            pg_attribute_columns_query(), session=session, params={"table_ref": cache_key}
        )
        columns = {str(column_row[0]) for column_row in column_result.all() if column_row and column_row[0]}
        if has_guarded_read:
            reader_metadata_set(session, "npi_columns", cache_key, frozenset(columns))
            return record_observed_table_columns(cache_key, columns)
        return record_observed_table_columns(cache_key, _cache_set(_TABLE_COLUMNS_CACHE, cache_key, columns))
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:  # pragma: no cover - defensive fallback for transient DB states
        if _NPI_COUNT_READ_SCOPE.get() is not None:
            raise
        return set()


def _cached_unified_table_columns(session: Any = None) -> set[str]:
    """Read already-cached unified address columns without issuing an extra catalog query."""
    scope = current_network_address_scope()
    cols = resolve_scoped_unified_columns_sync(
        scope,
        session,
        _model_table_columns(EntityAddressUnified),
        reader_metadata_get,
        lambda k: _cache_get(_TABLE_COLUMNS_CACHE, k),
    )
    if cols is not None:
        return cols
    scope_schema = getattr(scope.manifest, "schema_name", None) if scope is not None else None
    key = (
        f"{scope_schema}.{EntityAddressUnified.__tablename__}"
        if scope_schema
        else _schema_cache_key(EntityAddressUnified.__tablename__)
    )
    return resolve_cached_table_columns(key, session, reader_metadata_get, _cache_get(_TABLE_COLUMNS_CACHE, key))


async def _warm_unified_table_columns(is_unified: bool, session: Any = None) -> set[str]:
    """Return cached unified columns, warming from catalog when cold on an active DB session."""
    if not is_unified:
        return set()
    scope = current_network_address_scope()
    if needs_scoped_column_warm(scope) and session is not None:
        return await _table_columns(EntityAddressUnified.__tablename__, session=session)
    cached = _cached_unified_table_columns(session)
    if not cached and isinstance(session, AsyncSession):
        return await _table_columns(EntityAddressUnified.__tablename__, session=session)
    return cached


def _serialize_utc_rfc3339_datetime(
    published_at: datetime | str | None,
) -> str | None:
    """Serialize UTC publication timestamps as OpenAPI date-time values."""
    if published_at is None:
        return None
    if isinstance(published_at, str):
        timestamp_text = published_at.strip()
        if timestamp_text.endswith(("Z", "z")):
            timestamp_text = f"{timestamp_text[:-1]}+00:00"
        parsed_timestamp = datetime.fromisoformat(timestamp_text)
    elif isinstance(published_at, datetime):
        parsed_timestamp = published_at
    else:
        raise TypeError("published_at must be a datetime, ISO datetime string, or None")
    if parsed_timestamp.tzinfo is None:
        parsed_timestamp = parsed_timestamp.replace(tzinfo=UTC)
    else:
        parsed_timestamp = parsed_timestamp.astimezone(UTC)
    return parsed_timestamp.isoformat().replace("+00:00", "Z")


def _serialize_provider_directory_profile_as_of(
    profile_as_of: date | str | None,
) -> str | None:
    """Return one exact calendar date or fail closed on invalid metadata."""
    if profile_as_of is None:
        return None
    if isinstance(profile_as_of, datetime):
        raise TypeError("profile_as_of must be a date without a time")
    if isinstance(profile_as_of, date):
        return profile_as_of.isoformat()
    if not isinstance(profile_as_of, str):
        raise TypeError("profile_as_of must be an ISO date string, date, or None")
    try:
        return date.fromisoformat(profile_as_of.strip()).isoformat()
    except ValueError as exc:
        raise ValueError("profile_as_of must be an ISO calendar date") from exc


_PROVIDER_DIRECTORY_PROFILE_TABLES_SEEN: set[str] = set()


async def _is_provider_directory_profile_table_available(
    table_ref: str,
    *,
    session: Any = None,
) -> bool:
    if (is_available := snapshot_relation_available(table_ref)) is not None:
        return is_available
    if table_ref in _PROVIDER_DIRECTORY_PROFILE_TABLES_SEEN:
        return True
    relation_query_result = await _execute_stmt(
        text("SELECT to_regclass(:table_ref);"),
        session=session,
        params={"table_ref": table_ref},
    )
    if relation_query_result.scalar() is None:
        return False
    _PROVIDER_DIRECTORY_PROFILE_TABLES_SEEN.add(table_ref)
    return True


def _provider_directory_profile_payload(
    mapping: Mapping[str, Any],
    *,
    include_evidence: bool,
) -> dict[str, Any] | None:
    """Build one public profile artifact payload from an indexed query row."""
    profile = _provider_directory_profile_json(mapping.get("profile_json"))
    if profile is None:
        return None
    published_at = _serialize_utc_rfc3339_datetime(mapping.get("published_at"))
    profile_as_of = _serialize_provider_directory_profile_as_of(mapping.get("profile_as_of"))
    profile["generation_id"] = mapping.get("generation_id")
    profile["published_at"] = published_at
    profile["profile_as_of"] = profile_as_of
    profile_payload_by_kind: dict[str, Any] = {"profile": profile}
    if include_evidence:
        evidence = _provider_directory_profile_json(mapping.get("evidence_json"))
        if evidence is not None:
            evidence["generation_id"] = mapping.get("generation_id")
            evidence["published_at"] = published_at
            evidence["profile_as_of"] = profile_as_of
            profile_payload_by_kind["evidence"] = evidence
    return profile_payload_by_kind


def _provider_directory_profile_serving_identity(
    mapping: Mapping[str, Any],
) -> str:
    """Bind response caching to fallback or validated singleton publication."""
    generation_id = str(mapping.get("generation_id") or "none")
    published_at = _serialize_utc_rfc3339_datetime(mapping.get("published_at")) or "none"
    profile_as_of = _serialize_provider_directory_profile_as_of(mapping.get("profile_as_of")) or "none"
    if mapping.get("serving_generation_key") == "global":
        return (
            f"singleton:{generation_id}:{published_at}:{profile_as_of}:"
            f"{mapping.get('serving_control_generation')}:"
            f"{json.dumps(mapping.get('serving_targets'), sort_keys=True, separators=(',', ':'))}"
        )
    return f"fallback:{generation_id}:{published_at}:{profile_as_of}:{mapping.get('materialization_profile_relation')}"


def _provider_directory_profiles_by_npi(
    profile_query_result: Any,
    *,
    include_evidence: bool,
) -> dict[int, dict[str, Any]]:
    """Convert one serving-generation query result into public profile payloads."""
    profiles_by_npi: dict[int, dict[str, Any]] = {}
    for profile_query_row in profile_query_result.all():
        mapping = getattr(profile_query_row, "_mapping", profile_query_row)
        profile_payload_by_kind = _provider_directory_profile_payload(
            mapping,
            include_evidence=include_evidence,
        )
        if profile_payload_by_kind is not None:
            profile_payload_by_kind["_serving_identity"] = _provider_directory_profile_serving_identity(mapping)
            profiles_by_npi[int(mapping["npi"])] = profile_payload_by_kind
    return profiles_by_npi


async def _fetch_provider_directory_profile_map(
    npis: Sequence[Any],
    *,
    include_evidence: bool = False,
    session: Any = None,
) -> dict[int, dict[str, Any]]:
    """Fetch indexed profile artifacts for valid NPIs, with optional evidence."""
    normalized_npis = sorted({int(npi) for npi in npis if profile_artifact.is_valid_npi(npi)})
    if not normalized_npis:
        return {}
    table_ref = _schema_cache_key(profile_artifact.PROFILE_TABLE)
    evidence_table_ref = _schema_cache_key(profile_artifact.PROFILE_EVIDENCE_TABLE)
    serving_generation_ref = _schema_cache_key(PROVIDER_DIRECTORY_PROFILE_SERVING_GENERATION_TABLE)
    if not await _is_provider_directory_profile_table_available(
        table_ref,
        session=session,
    ):
        return {}
    if not await _is_provider_directory_profile_table_available(
        serving_generation_ref,
        session=session,
    ):
        return {}
    evidence_select = ", profile.evidence_json" if include_evidence else ""
    serving_targets_select = await profile_serving_targets_sql(_execute_stmt, serving_generation_ref, session=session)
    profile_query = PROVIDER_DIRECTORY_PROFILE_SERVING_QUERY_TEMPLATE.format(
        serving_generation_ref=serving_generation_ref,
        profile_table_ref=table_ref,
        evidence_select=evidence_select,
        serving_targets_select=serving_targets_select,
        canonical_targets_sql=PROFILE_CANONICAL_TARGETS_SQL,
    )
    profile_query_result = await _execute_stmt(
        text(profile_query),
        session=session,
        params={
            "npis": normalized_npis,
            "profile_table_ref": table_ref,
            "evidence_table_ref": evidence_table_ref,
        },
    )
    return _provider_directory_profiles_by_npi(
        profile_query_result,
        include_evidence=include_evidence,
    )


def _provider_directory_observations_sql(schema: str) -> str:
    """Select the newest bounded, non-certified retained row per resource."""
    statuses = ", ".join(f"'{status}'" for status in _PROVIDER_DIRECTORY_OBSERVED_DATASET_STATUSES)
    resource_types = ", ".join(f"'{resource_type}'" for resource_type in _PROVIDER_DIRECTORY_OBSERVED_RESOURCE_TYPES)
    return f"""
        WITH observed_datasets AS MATERIALIZED (
            SELECT source.source_id,
                   COALESCE(source.canonical_api_base, source.api_base) AS api_base,
                   dataset.dataset_id,
                   dataset.acquisition_root_run_id,
                   dataset.status AS dataset_status,
                   dataset.created_at AS dataset_created_at
              FROM {schema}.provider_directory_source AS source
              JOIN {schema}.provider_directory_endpoint_dataset AS dataset
                ON dataset.endpoint_id = source.endpoint_id
             WHERE dataset.is_current IS FALSE
               AND dataset.superseded_at IS NULL
               AND dataset.status IN ({statuses})
        ), matching_observations AS MATERIALIZED (
            SELECT observed.source_id, observed.api_base, observed.dataset_id,
                   observed.acquisition_root_run_id, observed.dataset_status,
                   observed.dataset_created_at, resource.resource_type,
                   resource.resource_id, resource.payload_json::jsonb AS payload_json,
                   ROW_NUMBER() OVER (
                       PARTITION BY observed.source_id,
                                    resource.resource_type,
                                    resource.resource_id
                       ORDER BY observed.dataset_created_at DESC NULLS LAST,
                                observed.dataset_id DESC
                   ) AS recency_rank
              FROM observed_datasets AS observed
              JOIN {schema}.provider_directory_dataset_resource AS resource
                ON resource.dataset_id = observed.dataset_id
             WHERE resource.resource_type IN ({resource_types})
               AND resource.payload_json::jsonb ->> 'npi' = :npi
        )
        SELECT source_id, api_base, dataset_id, acquisition_root_run_id,
               dataset_status, dataset_created_at, resource_type, resource_id,
               payload_json
          FROM matching_observations
         WHERE recency_rank = 1
         ORDER BY dataset_created_at DESC NULLS LAST,
                  source_id, resource_type, resource_id
         LIMIT {_PROVIDER_DIRECTORY_OBSERVED_RESOURCE_LIMIT};
    """


async def _fetch_provider_directory_observations(
    npi: int,
    *,
    session: Any = None,
) -> list[dict[str, Any]]:
    """Return retained candidate rows without treating them as published facts."""
    query_result = await _execute_stmt(
        text(_provider_directory_observations_sql(_runtime_db_schema())),
        session=session,
        params={"npi": str(npi)},
    )
    observations: list[dict[str, Any]] = []
    for observation_row in query_result.all():
        mapping = getattr(observation_row, "_mapping", observation_row)
        observation_payload = _provider_directory_profile_json(mapping.get("payload_json"))
        if observation_payload is None:
            continue
        observations.append(
            {
                "source_id": mapping.get("source_id"),
                "api_base": mapping.get("api_base"),
                "dataset_id": mapping.get("dataset_id"),
                "acquisition_root_run_id": mapping.get("acquisition_root_run_id"),
                "dataset_status": mapping.get("dataset_status"),
                "dataset_created_at": mapping.get("dataset_created_at"),
                "resource_type": mapping.get("resource_type"),
                "resource_id": mapping.get("resource_id"),
                "resource": observation_payload,
            }
        )
    return observations


def _is_unified_address_serving_requested() -> bool:
    return (
        os.getenv(ADDRESS_SERVING_SOURCE_ENV, ADDRESS_SERVING_SOURCE_UNIFIED).strip().lower()
        == ADDRESS_SERVING_SOURCE_UNIFIED
    )


def _public_address_column_keys() -> set[str]:
    return _model_table_columns(NPIAddress) - PUBLIC_ADDRESS_EXCLUDED_COLUMNS


def _public_address_serving_column_keys() -> set[str]:
    return _public_address_column_keys() | {"premise_key", "plans_network_array"}


async def _address_serving_model(required_columns: set[str] | None = None, *, session: Any = None):
    if current_network_address_scope() is not None:
        return EntityAddressUnified
    if not _is_unified_address_serving_requested():
        return NPIAddress
    required_columns_set = set(required_columns or ())
    columns = await _table_columns(EntityAddressUnified.__tablename__, session=session)
    if columns and required_columns_set.issubset(columns):
        return EntityAddressUnified
    return NPIAddress


async def _address_serving_table_sql(required_columns: set[str] | None = None, *, session: Any = None) -> str:
    model = await _address_serving_model(required_columns, session=session)
    return _schema_cache_key(model.__tablename__)


PROVIDER_ENRICHMENT_SUMMARY_COLUMNS = (
    "npi",
    "latest_reporting_year",
    "status",
    "has_any_enrollment",
    "has_medicare_claims",
    "has_ffs_enrollment",
    "has_hospital_enrollment",
    "has_hha_enrollment",
    "has_hospice_enrollment",
    "has_fqhc_enrollment",
    "has_rhc_enrollment",
    "has_snf_enrollment",
    "primary_state",
    "primary_provider_type_code",
    "total_enrollment_rows",
    "dataset_keys",
    "ffs_enrollment_ids",
    "ffs_pecos_asct_cntl_ids",
    "ffs_secondary_provider_type_codes",
    "ffs_secondary_provider_type_texts",
    "ffs_practice_zip_codes",
    "ffs_practice_cities",
    "ffs_practice_states",
    "ffs_related_npis",
    "ffs_related_npi_count",
    "ffs_reassignment_in_count",
    "ffs_reassignment_out_count",
)


async def _provider_enrichment_rows_for_columns(
    npis: Sequence[int],
    available_columns: set[str],
    *,
    session: Any = None,
) -> list[Any]:
    summary_table = _schema_cache_key(ProviderEnrichmentSummary.__tablename__)
    select_columns = [
        column_name if column_name in available_columns else f"NULL AS {column_name}"
        for column_name in PROVIDER_ENRICHMENT_SUMMARY_COLUMNS
    ]
    query = text(
        f"""
        SELECT
            {", ".join(select_columns)}
          FROM {summary_table}
         WHERE npi = ANY(:npis)
        """
    )
    query_result = await _execute_stmt(
        query,
        session=session,
        params={"npis": list(npis)},
    )
    return query_result.all()


async def _fetch_provider_enrichment_summary_rows(
    npis: Sequence[int],
    *,
    session: Any = None,
) -> list[Any]:
    try:
        return await _provider_enrichment_rows_for_columns(
            npis,
            _model_table_columns(ProviderEnrichmentSummary),
            session=session,
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:
        available_columns = await _table_columns(
            ProviderEnrichmentSummary.__tablename__,
            session=session,
        )
        return await _provider_enrichment_rows_for_columns(
            npis,
            available_columns,
            session=session,
        )


def _provider_enrichment_summary_from_row(summary_row: Sequence[Any]) -> dict[str, Any]:
    return {
        "latest_reporting_year": summary_row[1],
        "status": summary_row[2],
        "has_any_enrollment": bool(summary_row[3]),
        "has_medicare_claims": bool(summary_row[4]),
        "has_ffs_enrollment": bool(summary_row[5]),
        "has_hospital_enrollment": bool(summary_row[6]),
        "has_hha_enrollment": bool(summary_row[7]),
        "has_hospice_enrollment": bool(summary_row[8]),
        "has_fqhc_enrollment": bool(summary_row[9]),
        "has_rhc_enrollment": bool(summary_row[10]),
        "has_snf_enrollment": bool(summary_row[11]),
        "primary_state": summary_row[12],
        "primary_provider_type_code": summary_row[13],
        "total_enrollment_rows": summary_row[14],
        "dataset_keys": list(summary_row[15] or []),
        "ffs_enrollment_ids": list(summary_row[16] or []),
        "ffs_pecos_asct_cntl_ids": list(summary_row[17] or []),
        "ffs_secondary_provider_type_codes": list(summary_row[18] or []),
        "ffs_secondary_provider_type_texts": list(summary_row[19] or []),
        "ffs_practice_zip_codes": list(summary_row[20] or []),
        "ffs_practice_cities": list(summary_row[21] or []),
        "ffs_practice_states": list(summary_row[22] or []),
        "ffs_related_npis": [int(related_npi) for related_npi in (summary_row[23] or []) if related_npi is not None],
        "ffs_related_npi_count": int(summary_row[24] or 0),
        "ffs_reassignment_in_count": int(summary_row[25] or 0),
        "ffs_reassignment_out_count": int(summary_row[26] or 0),
        "ffs_chain_hidden": False,
        "ffs_chain_enrollment_count": 0,
        "ffs_chain_enrollment_ids": [],
    }


async def _fetch_provider_enrichment_ffs_rows(
    npis: Sequence[int],
    *,
    session: Any = None,
) -> dict[int, list[dict[str, Any]]]:
    statement = (
        select(
            ProviderEnrollmentFFS.npi,
            ProviderEnrollmentFFS.enrollment_id,
            ProviderEnrollmentFFS.pecos_asct_cntl_id,
            ProviderEnrollmentFFS.provider_type_code,
            ProviderEnrollmentFFS.provider_type_text,
            ProviderEnrollmentFFS.multiple_npi_flag,
        )
        .where(
            ProviderEnrollmentFFS.npi == any_(bindparam("npis", value=list(npis), type_=postgresql.ARRAY(BigInteger)))
        )
        .order_by(
            ProviderEnrollmentFFS.npi.asc(),
            ProviderEnrollmentFFS.reporting_year.desc().nullslast(),
            ProviderEnrollmentFFS.enrollment_id.asc(),
        )
    )
    query_result = await _execute_stmt(statement, session=session)
    rows_by_npi: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for enrollment_row in query_result.all():
        rows_by_npi[int(enrollment_row[0])].append(
            {
                "enrollment_id": enrollment_row[1],
                "pecos_asct_cntl_id": enrollment_row[2],
                "provider_type_code": enrollment_row[3],
                "provider_type_text": enrollment_row[4],
                "multiple_npi_flag": enrollment_row[5],
            }
        )
    return dict(rows_by_npi)


def _visible_ffs_rows_by_npi(
    summary_map: Mapping[int, dict[str, Any]],
    ffs_rows_by_npi: Mapping[int, Sequence[dict[str, Any]]],
    *,
    include_chain: bool,
) -> dict[int, list[dict[str, Any]]]:
    visible_rows_by_npi: dict[int, list[dict[str, Any]]] = {}
    for npi_value, summary in summary_map.items():
        visible_rows, chain_rows = _partition_ffs_enrollment_payloads(ffs_rows_by_npi.get(npi_value, []))
        summary["ffs_chain_hidden"] = bool(chain_rows) and not include_chain
        summary["ffs_chain_enrollment_count"] = len(chain_rows)
        summary["ffs_chain_enrollment_ids"] = _unique_non_empty(
            [enrollment.get("enrollment_id") for enrollment in chain_rows]
        )
        if chain_rows and not include_chain:
            visible_rows_by_npi[npi_value] = visible_rows
    return visible_rows_by_npi


def _default_ffs_summary_override(
    visible_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    return {
        "ffs_enrollment_ids": _unique_non_empty([enrollment.get("enrollment_id") for enrollment in visible_rows]),
        "ffs_pecos_asct_cntl_ids": _unique_non_empty(
            [enrollment.get("pecos_asct_cntl_id") for enrollment in visible_rows]
        ),
        "ffs_secondary_provider_type_codes": [],
        "ffs_secondary_provider_type_texts": [],
        "ffs_practice_zip_codes": [],
        "ffs_practice_cities": [],
        "ffs_practice_states": [],
        "ffs_related_npis": [],
        "ffs_related_npi_count": 0,
        "ffs_reassignment_in_count": 0,
        "ffs_reassignment_out_count": 0,
    }


def _apply_provider_enrichment_overrides(
    summary_map: Mapping[int, dict[str, Any]],
    visible_rows_by_npi: Mapping[int, Sequence[Mapping[str, Any]]],
    summary_overrides_by_npi: Mapping[int, Mapping[str, Any]],
) -> None:
    override_fields = (
        "ffs_enrollment_ids",
        "ffs_pecos_asct_cntl_ids",
        "ffs_secondary_provider_type_codes",
        "ffs_secondary_provider_type_texts",
        "ffs_practice_zip_codes",
        "ffs_practice_cities",
        "ffs_practice_states",
        "ffs_related_npis",
        "ffs_related_npi_count",
        "ffs_reassignment_in_count",
        "ffs_reassignment_out_count",
    )
    for npi_value, visible_rows in visible_rows_by_npi.items():
        summary = summary_map.get(npi_value)
        if summary is None:
            continue
        summary_override = summary_overrides_by_npi.get(npi_value)
        if summary_override is None:
            summary_override = _default_ffs_summary_override(visible_rows)
        for field_name in override_fields:
            summary[field_name] = summary_override[field_name]


async def _fetch_provider_enrichment_summary_map(
    npis: Sequence[int],
    *,
    include_chain: bool = False,
    session: Any = None,
) -> dict[int, dict[str, Any]]:
    """Fetch public provider-enrichment summaries keyed by requested NPI."""
    unique_npis = sorted({int(npi) for npi in npis if npi is not None})
    if not unique_npis or not await _is_table_available(
        ProviderEnrichmentSummary.__tablename__,
        session=session,
    ):
        return {}
    summary_rows = await _fetch_provider_enrichment_summary_rows(
        unique_npis,
        session=session,
    )
    summary_map = {
        int(summary_row[0]): _provider_enrichment_summary_from_row(summary_row) for summary_row in summary_rows
    }
    if not summary_map or not await _is_table_available(ProviderEnrollmentFFS.__tablename__, session=session):
        return summary_map
    ffs_npis = [npi for npi, summary in summary_map.items() if summary.get("has_ffs_enrollment")]
    if not ffs_npis:
        return summary_map
    ffs_rows_by_npi = await _fetch_provider_enrichment_ffs_rows(ffs_npis, session=session)
    visible_rows_by_npi = _visible_ffs_rows_by_npi(
        summary_map,
        ffs_rows_by_npi,
        include_chain=include_chain,
    )
    if not visible_rows_by_npi:
        return summary_map
    summary_overrides_by_npi = await _fetch_ffs_summary_overrides(
        visible_rows_by_npi,
        session=session,
    )
    _apply_provider_enrichment_overrides(
        summary_map,
        visible_rows_by_npi,
        summary_overrides_by_npi,
    )
    return summary_map


def _provider_enrichment_visibility(summary: Optional[dict[str, Any]], *, include_chain: bool) -> dict[str, Any]:
    summary = summary or {}
    chain_ids = list(summary.get("ffs_chain_enrollment_ids") or [])
    chain_count = int(summary.get("ffs_chain_enrollment_count") or len(chain_ids))
    return {
        "show_mode": "chain" if include_chain else "default",
        "chain_hidden": bool(chain_count) and not include_chain,
        "chain_enrollment_count": chain_count,
        "chain_enrollment_ids": chain_ids,
    }


def _public_provider_enrichment_summary(summary: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
    if not isinstance(summary, dict):
        return summary
    public_summary_map = dict(summary)
    public_summary_map.pop("ffs_chain_hidden", None)
    public_summary_map.pop("ffs_chain_enrollment_count", None)
    public_summary_map.pop("ffs_chain_enrollment_ids", None)
    return public_summary_map


async def _fetch_provider_enrichment_summary_detail(
    npi: int,
    *,
    include_chain: bool = False,
    session: Any = None,
) -> dict[str, Any]:
    summary_map = await _fetch_provider_enrichment_summary_map([npi], include_chain=include_chain, session=session)
    summary = summary_map.get(int(npi))
    return {
        "summary": _public_provider_enrichment_summary(summary),
        "ffs_visibility": _provider_enrichment_visibility(summary, include_chain=include_chain),
    }


async def _fetch_provider_enrichment_detail(
    npi: int,
    *,
    include_chain: bool = False,
    session: Any = None,
) -> dict[str, Any]:
    """Fetch enrollment details and visibility metadata for one NPI."""
    enrichment_detail_map: dict[str, Any] = {
        "summary": None,
        "enrollments": {
            "ffs_public": [],
            "hospital": [],
            "hha": [],
            "hospice": [],
            "fqhc": [],
            "rhc": [],
            "snf": [],
        },
        "ffs_subfiles": {
            "additional_npis": [],
            "practice_locations": [],
            "secondary_specialties": [],
            "reassignments_out": [],
            "reassignments_in": [],
        },
        "ffs_visibility": {
            "show_mode": "chain" if include_chain else "default",
            "chain_hidden": False,
            "chain_enrollment_count": 0,
            "chain_enrollment_ids": [],
        },
    }

    summary_map = await _fetch_provider_enrichment_summary_map([npi], include_chain=include_chain, session=session)
    summary = summary_map.get(int(npi))
    enrichment_detail_map["summary"] = _public_provider_enrichment_summary(summary)
    enrichment_detail_map["ffs_visibility"] = _provider_enrichment_visibility(
        summary,
        include_chain=include_chain,
    )

    table_model_pairs = (
        ("ffs_public", ProviderEnrollmentFFS),
        ("hospital", ProviderEnrollmentHospital),
        ("hha", ProviderEnrollmentHomeHealthAgency),
        ("hospice", ProviderEnrollmentHospice),
        ("fqhc", ProviderEnrollmentFQHC),
        ("rhc", ProviderEnrollmentRHC),
        ("snf", ProviderEnrollmentSNF),
    )
    enrollment_flag_map = {
        "ffs_public": "has_ffs_enrollment",
        "hospital": "has_hospital_enrollment",
        "hha": "has_hha_enrollment",
        "hospice": "has_hospice_enrollment",
        "fqhc": "has_fqhc_enrollment",
        "rhc": "has_rhc_enrollment",
        "snf": "has_snf_enrollment",
    }

    for key, model in table_model_pairs:
        if summary and not summary.get(enrollment_flag_map[key], False):
            continue
        if not await _is_table_available(model.__tablename__, session=session):
            continue
        stmt = (
            select(model)
            .where(model.npi == npi)
            .order_by(model.reporting_year.desc().nullslast(), model.imported_at.desc().nullslast())
            .limit(25)
        )
        enrollment_query_result = await _execute_stmt(stmt, session=session)
        enrollment_rows = [enrollment_record.to_json_dict() for enrollment_record in enrollment_query_result.scalars()]
        if key == "ffs_public":
            visible_rows, chain_rows = _partition_ffs_enrollment_payloads(enrollment_rows)
            enrichment_detail_map["ffs_visibility"] = {
                "show_mode": "chain" if include_chain else "default",
                "chain_hidden": bool(chain_rows) and not include_chain,
                "chain_enrollment_count": len(chain_rows),
                "chain_enrollment_ids": _unique_non_empty(
                    [enrollment_record.get("enrollment_id") for enrollment_record in chain_rows]
                ),
            }
            enrichment_detail_map["enrollments"][key] = enrollment_rows if include_chain else visible_rows
        else:
            enrichment_detail_map["enrollments"][key] = enrollment_rows

    if not await _is_table_available(ProviderEnrollmentFFS.__tablename__, session=session):
        return enrichment_detail_map

    ffs_rows = enrichment_detail_map["enrollments"]["ffs_public"]
    enrollment_ids = [
        str(enrollment_record.get("enrollment_id"))
        for enrollment_record in ffs_rows
        if enrollment_record.get("enrollment_id")
    ]
    if not enrollment_ids:
        return enrichment_detail_map

    enrollment_ids_param = bindparam("enrollment_ids", value=enrollment_ids, type_=postgresql.ARRAY(String))

    if await _is_table_available(ProviderEnrollmentFFSAdditionalNPI.__tablename__, session=session):
        stmt = (
            select(ProviderEnrollmentFFSAdditionalNPI)
            .where(ProviderEnrollmentFFSAdditionalNPI.enrollment_id == any_(enrollment_ids_param))
            .order_by(
                ProviderEnrollmentFFSAdditionalNPI.reporting_year.desc().nullslast(),
                ProviderEnrollmentFFSAdditionalNPI.additional_npi.asc(),
            )
            .limit(200)
        )
        enrollment_query_result = await _execute_stmt(stmt, session=session)
        enrichment_detail_map["ffs_subfiles"]["additional_npis"] = [
            enrollment_record.to_json_dict() for enrollment_record in enrollment_query_result.scalars()
        ]

    if await _is_table_available(ProviderEnrollmentFFSAddress.__tablename__, session=session):
        stmt = (
            select(ProviderEnrollmentFFSAddress)
            .where(ProviderEnrollmentFFSAddress.enrollment_id == any_(enrollment_ids_param))
            .order_by(
                ProviderEnrollmentFFSAddress.reporting_year.desc().nullslast(),
                ProviderEnrollmentFFSAddress.state.asc().nullslast(),
                ProviderEnrollmentFFSAddress.city.asc().nullslast(),
                ProviderEnrollmentFFSAddress.zip_code.asc().nullslast(),
            )
            .limit(200)
        )
        enrollment_query_result = await _execute_stmt(stmt, session=session)
        enrichment_detail_map["ffs_subfiles"]["practice_locations"] = [
            enrollment_record.to_json_dict() for enrollment_record in enrollment_query_result.scalars()
        ]

    if await _is_table_available(ProviderEnrollmentFFSSecondarySpecialty.__tablename__, session=session):
        stmt = (
            select(ProviderEnrollmentFFSSecondarySpecialty)
            .where(ProviderEnrollmentFFSSecondarySpecialty.enrollment_id == any_(enrollment_ids_param))
            .order_by(
                ProviderEnrollmentFFSSecondarySpecialty.reporting_year.desc().nullslast(),
                ProviderEnrollmentFFSSecondarySpecialty.provider_type_code.asc(),
            )
            .limit(200)
        )
        enrollment_query_result = await _execute_stmt(stmt, session=session)
        enrichment_detail_map["ffs_subfiles"]["secondary_specialties"] = [
            enrollment_record.to_json_dict() for enrollment_record in enrollment_query_result.scalars()
        ]

    if await _is_table_available(ProviderEnrollmentFFSReassignment.__tablename__, session=session):
        out_rows = await _execute_stmt(
            text(
                f"""
                WITH matched AS (
                    SELECT
                        r.reassigning_enrollment_id,
                        r.receiving_enrollment_id,
                        r.reporting_year
                      FROM mrf.{ProviderEnrollmentFFSReassignment.__tablename__} AS r
                     WHERE r.reassigning_enrollment_id = ANY(:enrollment_ids)
                     ORDER BY r.reporting_year DESC NULLS LAST, r.receiving_enrollment_id
                     LIMIT 200
                ),
                needed AS (
                    SELECT DISTINCT receiving_enrollment_id AS enrollment_id
                      FROM matched
                     WHERE receiving_enrollment_id IS NOT NULL
                ),
                ffs_latest AS (
                    SELECT DISTINCT ON (f.enrollment_id)
                        f.enrollment_id,
                        f.npi,
                        f.provider_type_code,
                        f.provider_type_text
                      FROM mrf.{ProviderEnrollmentFFS.__tablename__} AS f
                      JOIN needed AS n
                        ON n.enrollment_id = f.enrollment_id
                     ORDER BY
                        f.enrollment_id,
                        f.reporting_year DESC NULLS LAST,
                        f.imported_at DESC NULLS LAST,
                        f.record_hash DESC
                )
                SELECT
                    m.reassigning_enrollment_id,
                    m.receiving_enrollment_id,
                    dst.npi AS counterparty_npi,
                    dst.provider_type_code AS counterparty_provider_type_code,
                    dst.provider_type_text AS counterparty_provider_type_text,
                    m.reporting_year
                  FROM matched AS m
                  LEFT JOIN ffs_latest AS dst
                    ON dst.enrollment_id = m.receiving_enrollment_id
                 ORDER BY m.reporting_year DESC NULLS LAST, m.receiving_enrollment_id
                """
            ),
            session=session,
            params={"enrollment_ids": enrollment_ids},
        )
        enrichment_detail_map["ffs_subfiles"]["reassignments_out"] = [
            _serialize_ffs_reassignment_row(reassignment_row) for reassignment_row in out_rows.mappings().all()
        ]

        in_rows = await _execute_stmt(
            text(
                f"""
                WITH matched AS (
                    SELECT
                        r.reassigning_enrollment_id,
                        r.receiving_enrollment_id,
                        r.reporting_year
                      FROM mrf.{ProviderEnrollmentFFSReassignment.__tablename__} AS r
                     WHERE r.receiving_enrollment_id = ANY(:enrollment_ids)
                     ORDER BY r.reporting_year DESC NULLS LAST, r.reassigning_enrollment_id
                     LIMIT 200
                ),
                needed AS (
                    SELECT DISTINCT reassigning_enrollment_id AS enrollment_id
                      FROM matched
                     WHERE reassigning_enrollment_id IS NOT NULL
                ),
                ffs_latest AS (
                    SELECT DISTINCT ON (f.enrollment_id)
                        f.enrollment_id,
                        f.npi,
                        f.provider_type_code,
                        f.provider_type_text
                      FROM mrf.{ProviderEnrollmentFFS.__tablename__} AS f
                      JOIN needed AS n
                        ON n.enrollment_id = f.enrollment_id
                     ORDER BY
                        f.enrollment_id,
                        f.reporting_year DESC NULLS LAST,
                        f.imported_at DESC NULLS LAST,
                        f.record_hash DESC
                )
                SELECT
                    m.reassigning_enrollment_id,
                    m.receiving_enrollment_id,
                    src.npi AS counterparty_npi,
                    src.provider_type_code AS counterparty_provider_type_code,
                    src.provider_type_text AS counterparty_provider_type_text,
                    m.reporting_year
                  FROM matched AS m
                  LEFT JOIN ffs_latest AS src
                    ON src.enrollment_id = m.reassigning_enrollment_id
                 ORDER BY m.reporting_year DESC NULLS LAST, m.reassigning_enrollment_id
                """
            ),
            session=session,
            params={"enrollment_ids": enrollment_ids},
        )
        enrichment_detail_map["ffs_subfiles"]["reassignments_in"] = [
            _serialize_ffs_reassignment_row(reassignment_row) for reassignment_row in in_rows.mappings().all()
        ]

    return enrichment_detail_map


async def _resolve_filter_year(
    requested_year: Optional[int],
    include_procedures: bool,
    include_medications: bool,
    *,
    session: Any = None,
) -> tuple[Optional[int], str]:
    if requested_year is not None:
        return requested_year, "request"

    year_queries: list[str] = []
    if include_procedures and await _is_table_available("pricing_provider_procedure", session=session):
        relation = "mrf.pricing_provider_procedure"
        if getattr(session, "info", {}).get("api_reader_verified") is True:
            relation = qualified_relation_sql("mrf", "pricing_provider_procedure")
        year_queries.append(f"SELECT MAX(year)::INTEGER AS y FROM {relation}")
    if include_medications and await _is_table_available("pricing_provider_prescription", session=session):
        relation = "mrf.pricing_provider_prescription"
        if getattr(session, "info", {}).get("api_reader_verified") is True:
            relation = qualified_relation_sql("mrf", "pricing_provider_prescription")
        year_queries.append(f"SELECT MAX(year)::INTEGER AS y FROM {relation}")
    if not year_queries:
        return None, "none"

    sql = "SELECT MAX(y) FROM (" + " UNION ALL ".join(year_queries) + ") AS years;"
    year_result = await _execute_stmt(text(sql), session=session)
    year_rows = year_result.all()
    year = year_rows[0][0] if year_rows and year_rows[0] else None
    return (int(year), "data") if year is not None else (None, "none")


async def _resolve_internal_filter_codes(
    codes: list[str],
    input_system: str,
    target_system: str,
    param_name: str,
    *,
    session: Any = None,
) -> tuple[list[int], str]:
    if not codes:
        return [], "none"

    if input_system == target_system:
        return _to_int_codes(codes, param_name), "direct"

    if not await _is_table_available("code_crosswalk", session=session):
        return [], "none"

    from api.reference_family_reads import claims_filter_crosswalk_query

    sql = claims_filter_crosswalk_query(session)
    crosswalk_query_result = await _execute_stmt(
        sql,
        session=session,
        params={
            "from_system": input_system,
            "target_system": target_system,
            "input_codes": codes,
        },
    )
    crosswalk_rows = crosswalk_query_result.all()
    mapped_codes = [
        str(crosswalk_row[0]) for crosswalk_row in crosswalk_rows if crosswalk_row and crosswalk_row[0] is not None
    ]
    return _to_int_codes(mapped_codes, param_name), ("crosswalk" if mapped_codes else "none")


def _build_npi_where_clause(
    alias: str,
    names_like: Sequence[str],
    first_name: Optional[str],
    last_name: Optional[str],
    organization_name: Optional[str],
    entity_type_code: Optional[int],
    *,
    parsed_q: Any = None,
) -> tuple[str, dict]:
    prefix = alias if not alias or alias.endswith(".") else f"{alias}."
    name_clauses: list[str] = []
    name_params_by_name: dict[str, Any] = {}
    if parsed_q is not None and parsed_q.exact_npi is None and parsed_q.tokens:
        q_clause, q_params = _parsed_query_filter_clause(alias, parsed_q, "q")
        name_clauses.append(q_clause)
        name_params_by_name.update(q_params)
    if names_like:
        legacy_clause, legacy_params = _names_like_filter_clause(alias, names_like)
        if legacy_clause:
            name_clauses.append(legacy_clause)
            name_params_by_name.update(legacy_params)
    return provider_search_sql.build_provider_name_where(
        prefix=prefix,
        name_clause=" AND ".join(name_clauses),
        name_parameters=name_params_by_name,
        first_name=first_name,
        last_name=last_name,
        organization_name=organization_name,
        organization_expression=ORGANIZATION_LIKE_TEMPLATE.format(alias=prefix),
        entity_type_code=entity_type_code,
    )


async def _compute_npi_counts():
    async def get_npi_count():
        """Count imported NPI identity rows."""
        return await db.scalar(select(func.count(NPIData.npi)))

    async def get_npi_address_count():
        """Count imported NPI address identity rows."""
        return await db.scalar(select(func.count(tuple_(NPIAddress.npi, NPIAddress.checksum, NPIAddress.type))))

    return await gather_reader_calls(db, get_npi_count(), get_npi_address_count())


def _validate_section_filters(
    section: Optional[str], classification: Optional[str], codes: Optional[list[str]]
) -> None:
    """Disallow section-only lookups; they fan out to all NUCC codes and are not meaningful."""
    if section and not classification and not codes:
        raise sanic.exceptions.InvalidUsage("section requires classification or codes")


from api.npi.facility_and_pharmacy import (
    run_active_pharmacists,
    run_facility_connected_providers,
    run_npi_index_status,
    run_pharmacists_in_pharmacies,
    run_pharmacists_per_pharmacy,
)
from api.npi.match_candidates_query import (
    _current_provider_directory_geo_evidence_sql as _current_provider_directory_geo_evidence_sql,
)
from api.npi.match_candidates_query import _execute_match_candidate_query as _execute_match_candidate_query
from api.npi.match_candidates_query import _fetch_match_candidate_rows as _fetch_match_candidate_rows
from api.npi.match_candidates_query import _match_candidate_column_sql as _match_candidate_column_sql
from api.npi.match_candidates_query import _match_candidate_query as _match_candidate_query
from api.npi.match_candidates_query import _match_candidate_taxonomy_filter_sql as _match_candidate_taxonomy_filter_sql
from api.npi.match_candidates_query import _normalize_match_candidate_params as _normalize_match_candidate_params
from api.npi.match_candidates_query import _normalize_match_candidate_term as _normalize_match_candidate_term
from api.npi.match_candidates_query import _rollback_match_candidate_session as _rollback_match_candidate_session
from api.npi.match_candidates_query import _taxonomy_scope_tokens as _taxonomy_scope_tokens
from api.npi.match_candidates_ranking import _attach_candidate_sources_bounded as _attach_candidate_sources_bounded
from api.npi.match_candidates_ranking import _attach_geo_candidate_record_ids as _attach_geo_candidate_record_ids
from api.npi.match_candidates_ranking import (
    _attach_match_candidate_source_details as _attach_match_candidate_source_details,
)
from api.npi.match_candidates_ranking import _boost_general_acute_care_score as _boost_general_acute_care_score
from api.npi.match_candidates_ranking import _confidence_band as _confidence_band
from api.npi.match_candidates_ranking import _facility_payload as _facility_payload
from api.npi.match_candidates_ranking import (
    _fetch_enriched_match_candidate_rows_bounded as _fetch_enriched_match_candidate_rows_bounded,
)
from api.npi.match_candidates_ranking import _geo_candidate_address_pairs as _geo_candidate_address_pairs
from api.npi.match_candidates_ranking import (
    _has_match_candidate_taxonomy_context as _has_match_candidate_taxonomy_context,
)
from api.npi.match_candidates_ranking import (
    _include_match_candidate_source_details as _include_match_candidate_source_details,
)
from api.npi.match_candidates_ranking import (
    _is_match_candidate_provider_type_matched as _is_match_candidate_provider_type_matched,
)
from api.npi.match_candidates_ranking import _is_provider_type_filter_matched as _is_provider_type_filter_matched
from api.npi.match_candidates_ranking import _is_provider_type_taxonomy_matched as _is_provider_type_taxonomy_matched
from api.npi.match_candidates_ranking import _json_array_value as _json_array_value
from api.npi.match_candidates_ranking import _match_candidate_address_map as _match_candidate_address_map
from api.npi.match_candidates_ranking import _match_candidate_evidence_map as _match_candidate_evidence_map
from api.npi.match_candidates_ranking import _match_candidate_name as _match_candidate_name
from api.npi.match_candidates_ranking import _match_candidate_output as _match_candidate_output
from api.npi.match_candidates_ranking import _match_candidate_response_map as _match_candidate_response_map
from api.npi.match_candidates_ranking import _match_candidate_sort_key as _match_candidate_sort_key
from api.npi.match_candidates_ranking import _match_candidate_source_count as _match_candidate_source_count
from api.npi.match_candidates_ranking import _match_candidate_source_flags as _match_candidate_source_flags
from api.npi.match_candidates_ranking import _match_candidate_source_map as _match_candidate_source_map
from api.npi.match_candidates_ranking import _match_signal_payload as _match_signal_payload
from api.npi.match_candidates_ranking import _primary_taxonomy as _primary_taxonomy
from api.npi.match_candidates_ranking import _rank_match_candidate_outputs as _rank_match_candidate_outputs
from api.npi.match_candidates_ranking import (
    _replace_stale_geo_provider_directory_evidence as _replace_stale_geo_provider_directory_evidence,
)
from api.npi.match_candidates_ranking import _run_match_candidate_stage_bounded as _run_match_candidate_stage_bounded
from api.npi.match_candidates_ranking import (
    _should_boost_general_acute_care_candidate as _should_boost_general_acute_care_candidate,
)
from api.npi.match_candidates_ranking import _sync_match_candidate_source_counts as _sync_match_candidate_source_counts
from api.npi.match_candidates_ranking import run_match_candidates


@blueprint.get("/")
async def npi_index_status(request):
    """Return NPI dataset counts and service release metadata."""
    return await run_npi_index_status(request)


@blueprint.get("/active_pharmacists")
@openapi_query_params("specialization", "state")
async def active_pharmacists(request):
    """Count active pharmacists linked to pharmacies by contact data."""
    return await run_active_pharmacists(request)


@blueprint.get("/pharmacists_in_pharmacies")
@openapi_query_params("name_like")
async def pharmacists_in_pharmacies(request):
    """List active pharmacists linked to pharmacies by address or phone."""
    return await run_pharmacists_in_pharmacies(request)


@blueprint.get("/pharmacists_per_pharmacy")
@openapi_query_params("detailed", "name_like", "state")
async def pharmacists_per_pharmacy(request):
    """Summarize or list pharmacist counts linked to pharmacies."""
    return await run_pharmacists_per_pharmacy(request)


@blueprint.get("/match-candidates")
@openapi_query_params(
    "clinician_name",
    "address_site_key",
    "address_key",
    "lat",
    "long",
    "radius_miles",
    "phone",
    "entity_type_code",
    "entity_kind",
    "taxonomy_scope",
    "provider_type",
    "specialty",
    "include_subspecialties",
    "limit",
    "include_sources",
    "include_evidence",
    "debug",
)
@provider_directory_snapshot_read
async def match_candidates(request, *, session=None):
    """Return bounded provider candidates for an address or identity query."""
    return await run_match_candidates(request, session=session)


def _new_provider_from_search_mapping(
    row_mapping: Mapping[str, Any],
    npi_value: Any,
    address_table_sql: str,
) -> dict[str, Any]:
    """Build one list-search provider from a keyed database row."""

    provider_by_field: dict[str, Any] = {
        "taxonomy_list": [],
        "_taxonomy_identities": set(),
        "_address_candidates_complete": True,
    }
    for column in NPIData.__table__.columns:
        if column.key not in PUBLIC_NPI_EXCLUDED_COLUMNS and column.key in row_mapping:
            provider_by_field[column.key] = row_mapping.get(column.key)
    if not provider_by_field.get("provider_organization_name"):
        provider_by_field["provider_organization_name"] = row_mapping.get("entity_name")
    if provider_by_field.get("entity_type_code") is None:
        provider_by_field["entity_type_code"] = (
            1
            if any(
                ":practitioner_role:" in str(record_id or "").lower()
                for record_id in (row_mapping.get("source_record_ids") or [])
            )
            else 2
        )
    for column in NPIAddress.__table__.columns:
        if column.key not in PUBLIC_ADDRESS_EXCLUDED_COLUMNS and column.key in row_mapping:
            provider_by_field[column.key] = row_mapping.get(column.key)
    _attach_public_address_site_key(provider_by_field, row_mapping)
    if _is_unified_address_table(address_table_sql):
        for key in PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS:
            if key in row_mapping and key not in PUBLIC_ADDRESS_EXCLUDED_COLUMNS:
                provider_by_field[key] = row_mapping.get(key)
        if "source_record_ids" in row_mapping:
            provider_by_field["source_record_ids"] = row_mapping.get("source_record_ids")
    provider_by_field["npi"] = npi_value
    provider_by_field["do_business_as"] = provider_by_field.get("do_business_as") or []
    provider_by_field.setdefault("procedures_array", [])
    provider_by_field.setdefault("medications_array", [])
    return provider_by_field


def _merge_search_provider_mapping(
    provider_by_field: dict[str, Any],
    row_mapping: Mapping[str, Any],
    address_candidate: dict[str, Any],
) -> None:
    """Merge one list-search address and its unique taxonomies."""

    provider_by_field.setdefault("_address_candidates", []).append(address_candidate)
    provider_by_field["_address_total"] = max(
        int(provider_by_field.get("_address_total") or 0),
        int(row_mapping.get("provider_address_total") or 0),
    )
    taxonomy_rows = row_mapping.get("taxonomy_rows")
    if isinstance(taxonomy_rows, list):
        taxonomy_payloads = _public_nested_taxonomy_rows(taxonomy_rows)
    else:
        taxonomy_by_field = {
            column.key: row_mapping.get(column.key)
            for column in NPIDataTaxonomy.__table__.columns
            if column.key not in ("npi", "checksum") and column.key in row_mapping
        }
        taxonomy_payloads = [taxonomy_by_field] if taxonomy_by_field else []
    for taxonomy_by_field in taxonomy_payloads:
        _append_unique_search_taxonomy(provider_by_field, taxonomy_by_field)


@blueprint.get("/all")
@openapi_query_params(
    "address_site_key",
    "healthporta_plan_id",
    "healthporta_plan_ids",
    "min_address_score",
    "name_like",
    "plan_release_id",
    "plan_release_ids",
    "strict_address_score",
)
@canonical_network_read
@provider_directory_snapshot_read
async def list_providers(
    request, *, native_args=None, import_context=None, native_npis=None, native_scope_preparer=None, session=None
):
    """Search, count, or page through public NPI provider records."""
    if (
        (native_args is None) != (import_context is None)
        and native_npis is None
        and (native_args is None or current_network_address_scope() is None)
    ):
        raise sanic.exceptions.InvalidUsage("custom-import provider arguments are invalid")
    if import_context is not None and type(import_context) is not ProviderImportQuery:
        raise sanic.exceptions.InvalidUsage("custom-import provider context is invalid")
    if native_scope_preparer is not None and import_context is None:
        raise sanic.exceptions.InvalidUsage("custom-import provider scope is invalid")
    native_npis = None if native_npis is None else tuple(_normalize_npi_batch_npis(list(native_npis)))
    args = request.args if native_args is None else native_args
    is_count_only = str(args.get("count_only", "0")).strip() == "1"
    minimum = parse_min_address_sources(args)
    min_score, score_explicit = parse_min_address_score_with_flag(args)
    include_chain_enrichment = _include_chain_provider_enrichment(args.get("show"))
    response_format = args.get("format") or args.get("response_format")
    response_format = str(response_format).strip().lower() if response_format else None
    request_session = session if session is not None else _request_session(request)
    network_scope = current_network_address_scope()
    is_ordinary_provider_query = (
        native_args is None
        and import_context is None
        and native_npis is None
        and native_scope_preparer is None
        and network_scope is None
    )
    legacy_name_like = _extract_name_filters(request, args=args)
    include_sources = _is_truthy_arg(args.get("include_sources"), default=False)
    include_evidence = _is_truthy_arg(args.get("include_evidence"), default=False)
    if _is_truthy_arg(args.get("debug"), default=False):
        include_sources = True
        include_evidence = True
    q_raw = str(args.get("q") or "").strip()
    parsed_q = _parse_provider_query(q_raw) if q_raw else None
    is_npi_in_q = bool(parsed_q is not None and parsed_q.exact_npi is not None)
    order_by = str(args.get("order_by") or "npi").strip().lower()
    if order_by not in {"npi", "relevance"}:
        raise sanic.exceptions.InvalidUsage("order_by must be one of: npi, relevance")
    q_tokens = _validate_name_query_tokens(q_raw, "q") if q_raw and not is_npi_in_q else ()
    relevance_q = " ".join(parsed_q.tokens if parsed_q and parsed_q.tokens else q_tokens)
    if order_by == "relevance" and not q_raw:
        raise sanic.exceptions.InvalidUsage("order_by=relevance requires q")
    if is_npi_in_q and order_by == "relevance":
        order_by = "npi"
    include_total_raw = args.get("include_total")
    include_total = _is_truthy_arg(
        include_total_raw,
        default=_should_include_npi_all_total(args, is_count_only),
    )
    view_mode = str(args.get("view") or "").strip().lower()
    if view_mode not in {"", "sitemap", "card"}:
        raise sanic.exceptions.InvalidUsage("view must be one of: sitemap, card")
    if import_context is not None:
        if is_count_only or view_mode == "sitemap":
            raise sanic.exceptions.InvalidUsage("custom-import provider pages require provider results")
        if not include_total:
            raise sanic.exceptions.InvalidUsage("custom-import provider pages require exact totals")
        if import_context.is_missing_required_ordering:
            raise sanic.exceptions.InvalidUsage("custom-import provider pages require imported ordering")
    classification = args.get("classification")
    is_sitemap_limit_mode = view_mode == "sitemap" and str(classification or "").strip().lower() == "pharmacy"
    if is_sitemap_limit_mode:
        classification = "Pharmacy"
    name_like_values: list[str] = list(dict.fromkeys(legacy_name_like))
    active_parsed_q = None if is_npi_in_q else parsed_q
    pagination = parse_pagination(
        args,
        default_limit=50,
        max_limit=20000 if is_sitemap_limit_mode else 200,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )
    start = pagination.offset
    limit = pagination.limit
    specialization = args.get("specialization")
    section = args.get("section")
    display_name = args.get("display_name")
    first_name = args.get("first_name")
    last_name = args.get("last_name")
    organization_name = args.get("organization_name")
    npi_raw = args.get("npi")
    phone = args.get("phone")
    address_key_raw = args.get("address_key")
    address_site_key_raw = args.get(PUBLIC_ADDRESS_SITE_KEY)
    zip_code_raw = args.get("zip_code")
    postal_code_raw = args.get("postal_code")
    entity_type_code_raw = args.get("entity_type_code")
    provider_sex_code_raw = args.get("provider_sex_code")
    plan_network_ids = args.get("plan_network")
    has_insurance = args.get("has_insurance")
    city = args.get("city")
    state = args.get("state")
    procedure_codes_raw = args.get("procedure_codes")
    procedure_code_system_raw = args.get("procedure_code_system")
    medication_codes_raw = args.get("medication_codes")
    medication_code_system_raw = args.get("medication_code_system")
    year_raw = args.get("year")
    plan_release_id_raw = plan_scope_selection.canonical_plan_scope_arg(args)
    is_primary_only = _is_boolean_query_arg(args.get("primary_only"), "primary_only", default=True)

    city = city.upper() if city else None
    state = state.upper() if state else None
    codes = args.get("codes")
    if codes:
        codes = [x.strip() for x in codes.split(",")]
    _validate_section_filters(section, classification, codes)
    if plan_network_ids:
        try:
            plan_network_ids = [int(network_id) for network_id in plan_network_ids.split(",")]
        except AttributeError, TypeError, ValueError:
            raise sanic.exceptions.InvalidUsage("plan_network must contain integers") from None
    requested_procedure_codes = _parse_code_tokens(procedure_codes_raw, "procedure_codes")
    requested_medication_codes = _parse_code_tokens(medication_codes_raw, "medication_codes")
    requested_year = _parse_optional_year(year_raw, "year")
    procedure_code_system = None
    medication_code_system = None
    if requested_procedure_codes:
        procedure_code_system = _normalize_code_system(
            procedure_code_system_raw or INTERNAL_PROCEDURE_CODE_SYSTEM,
            "procedure_code_system",
            PROCEDURE_ALLOWED_CODE_SYSTEMS,
        )
    elif procedure_code_system_raw:
        _normalize_code_system(
            procedure_code_system_raw,
            "procedure_code_system",
            PROCEDURE_ALLOWED_CODE_SYSTEMS,
        )

    if requested_medication_codes:
        medication_code_system = _normalize_code_system(
            medication_code_system_raw or INTERNAL_MEDICATION_CODE_SYSTEM,
            "medication_code_system",
            MEDICATION_ALLOWED_CODE_SYSTEMS,
        )
    elif medication_code_system_raw:
        _normalize_code_system(
            medication_code_system_raw,
            "medication_code_system",
            MEDICATION_ALLOWED_CODE_SYSTEMS,
        )

    if requested_procedure_codes or requested_medication_codes or requested_year is not None:
        if request_session is not None:
            filter_year, filter_year_source = await _resolve_filter_year(
                requested_year,
                include_procedures=bool(requested_procedure_codes),
                include_medications=bool(requested_medication_codes),
                session=request_session,
            )
        else:
            filter_year, filter_year_source = await _resolve_filter_year(
                requested_year,
                include_procedures=bool(requested_procedure_codes),
                include_medications=bool(requested_medication_codes),
            )
    else:
        filter_year, filter_year_source = None, "none"

    procedure_internal_codes: list[int] = []
    medication_internal_codes: list[int] = []
    procedure_match_via = "none"
    medication_match_via = "none"
    if requested_procedure_codes:
        if request_session is not None:
            procedure_internal_codes, procedure_match_via = await _resolve_internal_filter_codes(
                requested_procedure_codes,
                procedure_code_system or INTERNAL_PROCEDURE_CODE_SYSTEM,
                INTERNAL_PROCEDURE_CODE_SYSTEM,
                "procedure_codes",
                session=request_session,
            )
        else:
            procedure_internal_codes, procedure_match_via = await _resolve_internal_filter_codes(
                requested_procedure_codes,
                procedure_code_system or INTERNAL_PROCEDURE_CODE_SYSTEM,
                INTERNAL_PROCEDURE_CODE_SYSTEM,
                "procedure_codes",
            )
    if requested_medication_codes:
        if request_session is not None:
            medication_internal_codes, medication_match_via = await _resolve_internal_filter_codes(
                requested_medication_codes,
                medication_code_system or INTERNAL_MEDICATION_CODE_SYSTEM,
                INTERNAL_MEDICATION_CODE_SYSTEM,
                "medication_codes",
                session=request_session,
            )
        else:
            medication_internal_codes, medication_match_via = await _resolve_internal_filter_codes(
                requested_medication_codes,
                medication_code_system or INTERNAL_MEDICATION_CODE_SYSTEM,
                INTERNAL_MEDICATION_CODE_SYSTEM,
                "medication_codes",
            )

    capability_by_name = {
        "npi_procedures_array_available": True,
        "npi_medications_array_available": True,
        "pricing_provider_procedure_available": False,
        "pricing_provider_prescription_available": False,
    }
    if requested_procedure_codes or requested_medication_codes:
        if request_session is not None:
            capability_by_name = await _resolve_npi_filter_capabilities(session=request_session)
        else:
            capability_by_name = await _resolve_npi_filter_capabilities()

    zip_code = _normalize_zip_code(zip_code_raw, "zip_code")
    postal_code = _normalize_zip_code(postal_code_raw, "postal_code")
    if zip_code and postal_code and zip_code != postal_code:
        raise sanic.exceptions.InvalidUsage("zip_code and postal_code must match when both are provided")
    zip_code = zip_code or postal_code

    phone_digits = _normalize_phone_digits(phone)
    editions = (
        await _named_directory_editions(request_session, _runtime_db_schema())
        if phone_digits and request_session is not None
        else ()
    )
    address_key = _normalize_address_key(address_key_raw)
    address_site_key = _normalize_uuid_key(address_site_key_raw, PUBLIC_ADDRESS_SITE_KEY)
    exact_npi = provider_autocomplete_sql.resolve_npi_in_query(parsed_q, _normalize_exact_npi(npi_raw))
    entity_type_code: Optional[int] = None
    if entity_type_code_raw not in (None, ""):
        try:
            entity_type_code = int(entity_type_code_raw)
        except (TypeError, ValueError) as exc:
            raise sanic.exceptions.InvalidUsage(
                "entity_type_code must be either 1 (individual) or 2 (organization)"
            ) from exc
        if entity_type_code not in (1, 2):
            raise sanic.exceptions.InvalidUsage("entity_type_code must be either 1 (individual) or 2 (organization)")
    provider_sex_code = normalize_provider_sex_code(provider_sex_code_raw)
    if entity_type_code == 2 and provider_sex_code is not None:
        raise sanic.exceptions.InvalidUsage("provider_sex_code cannot be combined with entity_type_code=2")

    filters_by_name = {
        "classification": classification,
        "specialization": specialization,
        "section": section,
        "display_name": display_name,
        "first_name": first_name,
        "last_name": last_name,
        "organization_name": organization_name,
        "npi": exact_npi,
        "phone_digits": phone_digits,
        "address_key": address_key,
        PUBLIC_ADDRESS_SITE_KEY: address_site_key,
        "zip_code": zip_code,
        "entity_type_code": entity_type_code,
        "provider_sex_code": provider_sex_code,
        "primary_only": is_primary_only,
        "plan_release_id": str(plan_release_id_raw or "").strip() or None,
        "plan_network": plan_network_ids,
        "names_like": name_like_values,
        "parsed_q": active_parsed_q,
        "codes": codes,
        "has_insurance": has_insurance,
        "city": city,
        "state": state,
        "response_format": response_format,
        "procedure_codes_input": requested_procedure_codes,
        "procedure_code_system": procedure_code_system,
        "procedure_internal_codes": procedure_internal_codes,
        "procedure_match_via": procedure_match_via,
        "medication_codes_input": requested_medication_codes,
        "medication_code_system": medication_code_system,
        "medication_internal_codes": medication_internal_codes,
        "medication_match_via": medication_match_via,
        "filter_year": filter_year,
        "filter_year_source": filter_year_source,
        "npi_procedures_array_available": capability_by_name["npi_procedures_array_available"],
        "npi_medications_array_available": capability_by_name["npi_medications_array_available"],
        "pricing_provider_procedure_available": capability_by_name["pricing_provider_procedure_available"],
        "pricing_provider_prescription_available": capability_by_name["pricing_provider_prescription_available"],
    }

    if minimum:
        filters_by_name["min_address_sources"] = minimum
    has_simple_filter = (
        bool(minimum)
        or current_network_address_scope() is not None
        or any(
            filters_by_name.get(field)
            for field in (
                "classification",
                "specialization",
                "section",
                "display_name",
                "first_name",
                "last_name",
                "organization_name",
                "npi",
                "phone_digits",
                "address_key",
                PUBLIC_ADDRESS_SITE_KEY,
                "zip_code",
                "entity_type_code",
                "provider_sex_code",
                "plan_network",
                "names_like",
                "parsed_q",
                "codes",
                "response_format",
                "procedure_internal_codes",
                "medication_internal_codes",
                "plan_release_id",
            )
        )
    )
    has_name_search_filter = bool(name_like_values or active_parsed_q)
    plain_name_search = (
        current_network_address_scope() is None
        and import_context is None
        and native_npis is None
        and has_name_search_filter
        and not any(
            [
                classification,
                specialization,
                section,
                display_name,
                first_name,
                last_name,
                organization_name,
                exact_npi,
                phone_digits,
                address_key,
                address_site_key,
                zip_code,
                entity_type_code,
                provider_sex_code,
                plan_network_ids,
                codes,
                has_insurance,
                city,
                state,
                response_format,
                procedure_internal_codes,
                medication_internal_codes,
            ]
        )
    )
    broad_name_total_deferred = plain_name_search and not plan_release_id_raw
    inline_name_taxonomy_total = (
        import_context is None
        and native_npis is None
        and bool(
            include_total
            and order_by == "npi"
            and has_name_search_filter
            and codes
            and not phone_digits
            and not any((classification, specialization, section, display_name))
        )
    )

    address_required_columns = _public_address_serving_column_keys()
    address_table_sql = await _address_serving_table_sql(address_required_columns, session=request_session)
    is_list_unified = _is_unified_address_table(address_table_sql)
    list_unified_cols = await _warm_unified_table_columns(is_list_unified, request_session)
    address_table_sql = po_npi.resolve_list_po_address_table(
        network_scope, address_table_sql, is_list_unified=is_list_unified, list_unified_cols=list_unified_cols
    )
    has_v5_scores = has_list_implicit_v5_scores(is_list_unified, list_unified_cols, network_scope)
    active_min_score = min_score if (min_score and (score_explicit or (has_v5_scores and not is_npi_in_q))) else 0
    overlay_cache_key = _schema_cache_key(PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    phone_filter_by_name, run_phone_query = make_list_phone_filter(
        {
            "min_address_sources": minimum,
            "min_address_score": active_min_score,
            "min_address_score_explicit": score_explicit,
            "editions": editions,
            "schema": _runtime_db_schema(),
            "has_entity_type": not list_unified_cols or "entity_type" in list_unified_cols,
            "has_inferred_npi": not list_unified_cols or "inferred_npi" in list_unified_cols,
        },
        is_phone_query=bool(phone_digits),
        overlay_cache_key=overlay_cache_key,
        fallback_columns=_cache_get(_TABLE_COLUMNS_CACHE, overlay_cache_key),
        resolve_columns=resolve_cached_table_columns,
        session=request_session,
    )
    if active_min_score or (score_explicit and min_score == 0):
        filters_by_name["min_address_score"] = active_min_score
        has_simple_filter = True

    def _append_po_state(clauses: list[str], cols: set[str] | frozenset[str] | None) -> None:
        po_npi.append_list_po_service_area(
            clauses, network_scope, min_score=min_score, score_explicit=score_explicit, available_columns=cols
        )

    _, indexed_address_sql = _provider_indexed_location_address(
        network_scope, address_table_sql, _runtime_db_schema(), zip_code, city and state
    )
    ordinary_address_sql = address_table_sql
    plan_member_sql, plan_scope_parameters = await _plan_release_npi_scope(
        request_session,
        plan_release_id_raw,
    )
    plan_member_sql = po_npi.resolve_po_plan_member(network_scope, plan_member_sql)

    async def _list_unified_cols(is_unified: bool) -> set[str]:
        return await _warm_unified_table_columns(is_unified, request_session)

    async def get_count(filters_by_name, *, deadline=None):
        """Count providers matching the normalized request filters."""
        classification = filters_by_name.get("classification")
        specialization = filters_by_name.get("specialization")
        section = filters_by_name.get("section")
        display_name = filters_by_name.get("display_name")
        first_name = filters_by_name.get("first_name")
        last_name = filters_by_name.get("last_name")
        organization_name = filters_by_name.get("organization_name")
        entity_type_code = filters_by_name.get("entity_type_code")
        provider_sex_code = filters_by_name.get("provider_sex_code")
        plan_network_ids = filters_by_name.get("plan_network")
        name_like_values = filters_by_name.get("names_like") or []
        codes = filters_by_name.get("codes")
        has_insurance = filters_by_name.get("has_insurance")
        city = filters_by_name.get("city")
        state = filters_by_name.get("state")
        zip_code = filters_by_name.get("zip_code")
        address_table_sql = indexed_address_sql if zip_code else ordinary_address_sql
        phone_digits = filters_by_name.get("phone_digits")
        address_key = filters_by_name.get("address_key")
        address_site_key = filters_by_name.get(PUBLIC_ADDRESS_SITE_KEY)
        exact_npi = filters_by_name.get("npi")
        primary_only = bool(filters_by_name.get("primary_only"))
        is_unified_search = _is_unified_address_table(address_table_sql)
        provider_npi_sql, has_inferred, has_etype = _unified_npi_column_flags(
            is_unified_search, await _list_unified_cols(is_unified_search)
        )

        taxonomy_filters = provider_search_sql.provider_taxonomy_clauses(filters_by_name)

        npi_where, npi_params = _build_npi_where_clause(
            "b",
            name_like_values,
            first_name,
            last_name,
            organization_name,
            entity_type_code,
            parsed_q=filters_by_name.get("parsed_q"),
        )
        use_taxonomy_filter = bool(taxonomy_filters)
        # Unified rows represent independently usable service locations. Search
        # providers across that complete set, then rank at most three per NPI.
        include_service_locations = is_unified_search
        use_plan_first_count, use_location_first_taxonomy, use_taxonomy_first_count = (
            provider_search_sql.location_taxonomy_strategy(
                filters_by_name,
                provider_search_sql.LocationTaxonomyContext(
                    is_ordinary_provider_query,
                    include_service_locations,
                    network_scope,
                    plan_member_sql,
                    npi_where,
                    address_site_key,
                    native_npis,
                ),
            )
        )
        address_clauses = [
            _provider_list_address_type_clause(
                "c",
                address_table_sql,
                include_service_locations=include_service_locations,
            )
        ]
        if minimum:
            address_clauses.append(address_source_filter_sql("c", minimum, has_source_count=include_service_locations))
        if active_min_score:
            ownership_table_sql = po_npi.list_po_ownership_table(
                network_scope, address_table_sql, include_service_locations=include_service_locations
            )
            address_clauses.append(
                _list_address_score_filter_sql(
                    "c",
                    active_min_score,
                    filters_by_name,
                    has_score_column=include_service_locations,
                    explicit=score_explicit,
                    address_table_sql=ownership_table_sql,
                    has_entity_type=has_etype,
                    has_inferred_npi=has_inferred,
                )
            )
        if (import_context is not None or native_npis is not None) and (
            procedure_filter_unresolved or medication_filter_unresolved
        ):
            address_clauses.append("1=0")
        phone_candidates_cte = None
        phone_candidates_join = ""
        if use_taxonomy_filter and not use_location_first_taxonomy:
            address_clauses.insert(0, "c.taxonomy_array && q.int_codes")
        if plan_network_ids:
            address_clauses.append("plans_network_array && :plan_network_array")
        if has_insurance:
            address_clauses.append(scoped_address_insurance_predicate())
        if city:
            address_clauses.append("city_name = :city")
        if state:
            address_clauses.append("state_name = :state")
        _append_po_state(address_clauses, await _list_unified_cols(include_service_locations))
        if zip_code:
            address_clauses.append(_address_zip5_filter("c", address_table_sql))
        if phone_digits:
            phone_candidates_cte, phone_candidates_join, phone_fallback = resolve_phone_candidates_filter(
                address_table_sql, phone_filter_by_name, is_bounded=import_context is None and native_npis is None
            )
            if phone_fallback:
                address_clauses.append(phone_fallback)
        if address_key:
            address_clauses.append("c.address_key = CAST(:address_key AS uuid)")
        if address_site_key:
            address_clauses.append(_address_site_key_filter("c", address_table_sql))
        if exact_npi is not None:
            address_clauses.append(_address_npi_filter("c", address_table_sql, has_inferred_npi=has_inferred))
        if plan_member_sql is not None:
            address_clauses.append(f"{provider_npi_sql} IN ({plan_member_sql})")
        if provider_sex_code is not None:
            address_clauses.append(
                "EXISTS ("
                "SELECT 1 FROM mrf.npi AS sex_provider "
                f"WHERE sex_provider.npi = {provider_npi_sql} "
                "AND sex_provider.provider_sex_code = :provider_sex_code"
                ")"
            )
        dynamic_code_parameters = _append_array_filters(address_clauses, filters_by_name, provider_npi_sql)
        import_relation_cte = _provider_import_relation_cte(import_context)
        import_membership_clause = _provider_import_membership_clause(
            import_context,
            provider_npi_sql,
            native_npis=native_npis,
        )
        if import_membership_clause is not None:
            address_clauses.append(import_membership_clause)

        if import_context is None and native_npis is None and is_unified_search:
            count_inputs = (
                filters_by_name,
                address_clauses,
                len(taxonomy_filters),
                bool(minimum or active_min_score or plan_member_sql),
            )
            stats_count, address_table_sql = await _resolve_network_count_or_address(
                db, request_session, network_scope, address_table_sql, count_inputs, deadline=deadline
            )
            if stats_count is not None:
                return stats_count

        taxonomy_conditions = " AND ".join(taxonomy_filters) if taxonomy_filters else "1=1"
        if use_taxonomy_filter and is_ordinary_provider_query and not (codes and len(taxonomy_filters) == 1):
            address_clauses.append(f"EXISTS (SELECT 1 FROM mrf.nucc_taxonomy WHERE {taxonomy_conditions})")
        taxonomy_subquery = provider_search_sql.taxonomy_codes_subquery(taxonomy_conditions)
        taxonomy_join = f"CROSS JOIN {taxonomy_subquery}"
        taxonomy_parameters_by_name: dict[str, str] = {}
        taxonomy_code_placeholders: tuple[str, ...] = ()
        if primary_only and use_taxonomy_filter:
            taxonomy_join += provider_search_sql.provider_taxonomy_lateral_join(
                provider_npi_sql=provider_npi_sql,
                primary_only=True,
            )
        if (use_location_first_taxonomy or use_plan_first_count or use_taxonomy_first_count) and not npi_where:
            if codes and len(taxonomy_filters) == 1:
                taxonomy_parameters_by_name, taxonomy_code_placeholders = (
                    provider_search_sql.provider_taxonomy_code_parameters(
                        codes,
                        "count_provider_taxonomy_code",
                    )
                )
                taxonomy_join = provider_search_sql.provider_taxonomy_lateral_join(
                    code_placeholders=taxonomy_code_placeholders,
                    provider_npi_sql=provider_npi_sql,
                    primary_only=primary_only,
                )
            elif not primary_only:
                taxonomy_join += provider_search_sql.provider_taxonomy_lateral_join(
                    provider_npi_sql=provider_npi_sql,
                )
        elif npi_where and codes and len(taxonomy_filters) == 1:
            taxonomy_parameters_by_name, taxonomy_code_placeholders = (
                provider_search_sql.provider_taxonomy_code_parameters(
                    codes,
                    "count_name_provider_taxonomy_code",
                )
            )

        filtered_npi_cte = None
        taxonomy_matched_npi_cte = None
        if npi_where:
            direct_name_taxonomy = bool(taxonomy_code_placeholders)
            if not direct_name_taxonomy:
                filtered_npi_cte = f"""
                filtered_npi AS MATERIALIZED (
                    SELECT b.npi
                      FROM mrf.npi AS b
                     WHERE {npi_where}
                )
                """
            if use_taxonomy_filter:
                taxonomy_matched_npi_cte = _provider_taxonomy_matched_npi_cte(
                    taxonomy_conditions,
                    code_placeholders=taxonomy_code_placeholders,
                    npi_where=npi_where if direct_name_taxonomy else "",
                    primary_only=primary_only,
                    is_projection_enabled=ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION,
                )

        if use_plan_first_count or use_taxonomy_first_count:
            tax_spec = (taxonomy_conditions, taxonomy_code_placeholders, primary_only) if use_taxonomy_filter else None
            driven_sql = provider_search_sql.build_driven_count_sql(
                plan_member_sql if use_plan_first_count else None,
                address_table_sql,
                provider_npi_sql,
                address_clauses,
                taxonomy_spec=tax_spec,
                prefix_cte=import_relation_cte,
            )
            query = _provider_list_statement(driven_sql, import_context, native_npis=native_npis)
        elif npi_where:
            tax_cte = taxonomy_matched_npi_cte if use_taxonomy_filter else None
            name_spec = po_npi.CombinedNameQuerySpec(
                "taxonomy_matched_npi" if use_taxonomy_filter else "filtered_npi",
                address_table_sql,
                provider_npi_sql,
                phone_candidates_join,
                has_inferred,
                filters_by_name,
            )
            count_sql = po_npi.combined_name_count_sql(
                network_scope,
                _runtime_db_schema(),
                name_spec,
                name_ctes=_sql_with_ctes(phone_candidates_cte, filtered_npi_cte, tax_cte, import_relation_cte),
                address_clauses=address_clauses,
            )
            query = _provider_list_statement(count_sql, import_context, native_npis=native_npis)
        elif use_taxonomy_filter:
            query = _provider_list_statement(
                f"""
                {_sql_with_ctes(phone_candidates_cte, import_relation_cte)}
                SELECT COUNT(DISTINCT {provider_npi_sql})
                  FROM {address_table_sql} AS c
                  {phone_candidates_join}
                  {taxonomy_join}
                 WHERE {" AND ".join(address_clauses)}
                """,
                import_context,
                native_npis=native_npis,
            )
        else:
            query = _provider_list_statement(
                f"""
                {_sql_with_ctes(phone_candidates_cte, import_relation_cte)}
                SELECT COUNT(DISTINCT {provider_npi_sql})
                  FROM {address_table_sql} AS c
                  {phone_candidates_join}
                 WHERE {" AND ".join(address_clauses)}
                """,
                import_context,
                native_npis=native_npis,
            )

        query_parameters_by_name = {
            **({"min_address_sources": minimum} if minimum else {}),
            "classification": classification,
            "section": section,
            "display_name": display_name,
            "plan_network_array": plan_network_ids,
            "codes": codes,
            "city": city.upper() if city else None,
            "state": state.upper() if state else None,
            "zip_code": zip_code,
            "phone_digits": phone_digits,
            "address_key": address_key,
            "address_site_key": address_site_key,
            "npi_filter": exact_npi,
            "specialization": specialization,
            "first_name": first_name,
            "last_name": last_name,
            "organization_name": organization_name,
            "entity_type_code": entity_type_code,
            "provider_sex_code": provider_sex_code,
            "filter_year": filters_by_name.get("filter_year"),
        }
        query_parameters_by_name.update(dynamic_code_parameters)
        query_parameters_by_name.update(npi_params)
        query_parameters_by_name.update(taxonomy_parameters_by_name)
        query_parameters_by_name.update(plan_scope_parameters)
        if phone_candidates_cte and import_context is None and native_npis is None:
            query_parameters_by_name["candidate_limit"] = _provider_list_phone_candidate_limit(
                limit,
                count_query=True,
            )

        query_parameters_by_name = _provider_list_parameters(
            query_parameters_by_name, import_context, native_npis=native_npis
        )
        async with _provider_list_connection(db, import_context, request_session, native_npis=native_npis) as conn:
            return await _provider_list_count(conn, query, query_parameters_by_name, request_session, deadline=deadline)

    async def get_formatted_count(response_format: str) -> dict:
        """
        Return mapping for special count formats (full_taxonomy/classification).
        """
        if response_format == "full_taxonomy":
            formatted_count_query = text(
                "SELECT ARRAY[int_code] AS key, COUNT(*) AS value FROM mrf.nucc_taxonomy GROUP BY ARRAY[int_code]"
            )
        else:
            formatted_count_query = text(
                "SELECT classification AS key, COUNT(*) AS value FROM mrf.nucc_taxonomy GROUP BY classification"
            )
        async with db.acquire() as conn:
            formatted_count_records = await _npi_count_read(lambda: conn.all(formatted_count_query))
        return {count_record[0]: count_record[1] for count_record in formatted_count_records}

    async def get_classification_count_map(filters_by_name) -> dict:
        """Return eligible provider counts grouped by taxonomy or classification."""
        classification = filters_by_name.get("classification")
        specialization = filters_by_name.get("specialization")
        section = filters_by_name.get("section")
        display_name = filters_by_name.get("display_name")
        first_name = filters_by_name.get("first_name")
        last_name = filters_by_name.get("last_name")
        organization_name = filters_by_name.get("organization_name")
        entity_type_code = filters_by_name.get("entity_type_code")
        provider_sex_code = filters_by_name.get("provider_sex_code")
        plan_network_ids = filters_by_name.get("plan_network")
        name_like_values = filters_by_name.get("names_like") or []
        codes = filters_by_name.get("codes")
        has_insurance = filters_by_name.get("has_insurance")
        city = filters_by_name.get("city")
        state = filters_by_name.get("state")
        zip_code = filters_by_name.get("zip_code")
        phone_digits = filters_by_name.get("phone_digits")
        address_key = filters_by_name.get("address_key")
        address_site_key = filters_by_name.get(PUBLIC_ADDRESS_SITE_KEY)
        exact_npi = filters_by_name.get("npi")
        primary_only = bool(filters_by_name.get("primary_only"))

        include_service_locations = _is_unified_address_table(address_table_sql)
        provider_npi_sql, has_npi_inferred, has_npi_etype = _unified_npi_column_flags(
            include_service_locations, await _list_unified_cols(include_service_locations)
        )

        taxonomy_filters = []
        if classification:
            taxonomy_filters.append("classification = :classification")
        if specialization:
            taxonomy_filters.append("specialization = :specialization")
        if section:
            taxonomy_filters.append("section = :section")
        if display_name:
            taxonomy_filters.append("display_name = :display_name")
        if codes:
            taxonomy_filters.append("code = ANY(:codes)")

        npi_where, npi_params = _build_npi_where_clause(
            "b",
            name_like_values,
            first_name,
            last_name,
            organization_name,
            entity_type_code,
            parsed_q=filters_by_name.get("parsed_q"),
        )

        address_clauses = [
            _provider_list_address_type_clause(
                "c",
                address_table_sql,
                include_service_locations=include_service_locations,
            )
        ]
        if minimum:
            address_clauses.append(address_source_filter_sql("c", minimum, has_source_count=include_service_locations))
        if active_min_score:
            address_clauses.append(
                _list_address_score_filter_sql(
                    "c",
                    active_min_score,
                    filters_by_name,
                    has_score_column=include_service_locations,
                    explicit=score_explicit,
                    address_table_sql=po_npi.list_po_ownership_table(
                        network_scope, address_table_sql, include_service_locations=include_service_locations
                    ),
                    has_entity_type=has_npi_etype,
                    has_inferred_npi=has_npi_inferred,
                )
            )
        if (import_context is not None or native_npis is not None) and (
            procedure_filter_unresolved or medication_filter_unresolved
        ):
            address_clauses.append("1=0")
        phone_candidates_cte = None
        phone_candidates_join = ""
        if plan_network_ids:
            address_clauses.append("plans_network_array && :plan_network_array")
        if has_insurance:
            address_clauses.append(scoped_address_insurance_predicate())
        if city:
            address_clauses.append("city_name = :city")
        if state:
            address_clauses.append("state_name = :state")
        _append_po_state(address_clauses, await _list_unified_cols(include_service_locations))
        if zip_code:
            address_clauses.append(_address_zip5_filter("c", address_table_sql))
        if phone_digits:
            phone_candidates_cte, phone_candidates_join, phone_fallback = resolve_phone_candidates_filter(
                address_table_sql, phone_filter_by_name, is_bounded=import_context is None and native_npis is None
            )
            if phone_fallback:
                address_clauses.append(phone_fallback)
        if address_key:
            address_clauses.append("c.address_key = CAST(:address_key AS uuid)")
        if address_site_key:
            address_clauses.append(_address_site_key_filter("c", address_table_sql))
        if exact_npi is not None:
            address_clauses.append(_address_npi_filter("c", address_table_sql, has_inferred_npi=has_npi_inferred))
        if plan_member_sql is not None:
            address_clauses.append(f"{provider_npi_sql} IN ({plan_member_sql})")
        if provider_sex_code is not None:
            address_clauses.append(
                "EXISTS ("
                "SELECT 1 FROM mrf.npi AS sex_provider "
                f"WHERE sex_provider.npi = {provider_npi_sql} "
                "AND sex_provider.provider_sex_code = :provider_sex_code"
                ")"
            )
        dynamic_code_parameters = _append_array_filters(address_clauses, filters_by_name, provider_npi_sql)
        import_relation_cte = _provider_import_relation_cte(import_context)
        import_membership_clause = _provider_import_membership_clause(
            import_context, provider_npi_sql, native_npis=native_npis
        )
        if import_membership_clause is not None:
            address_clauses.append(import_membership_clause)
        if npi_where:
            address_clauses.append(
                f"EXISTS (SELECT 1 FROM mrf.npi AS b WHERE b.npi = {provider_npi_sql} AND {npi_where})"
            )

        taxonomy_conditions = " AND ".join(taxonomy_filters) if taxonomy_filters else "1=1"
        taxonomy_subquery = _taxonomy_classification_subquery(taxonomy_conditions)
        taxonomy_row_source = (
            "CROSS JOIN LATERAL unnest(COALESCE(c.taxonomy_array, ARRAY[]::INTEGER[])) AS code(int_code)"
        )
        taxonomy_int_code_sql = "code.int_code"
        if primary_only:
            taxonomy_row_source = (
                "JOIN mrf.npi_taxonomy AS provider_taxonomy "
                f"ON provider_taxonomy.npi = {provider_npi_sql} "
                "AND UPPER(COALESCE("
                "provider_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y' "
                "JOIN mrf.nucc_taxonomy AS primary_nucc "
                "ON primary_nucc.code = "
                "provider_taxonomy.healthcare_provider_taxonomy_code "
                f"AND ({taxonomy_conditions})"
            )
            taxonomy_int_code_sql = "primary_nucc.int_code"
        taxonomy_group = "q.int_code" if response_format == "full_taxonomy" else "q.classification"
        query = _provider_list_statement(
            f"""
            {_sql_with_prefix_ctes(phone_candidates_cte, import_relation_cte)}filtered_taxonomy AS (
                SELECT DISTINCT {provider_npi_sql} AS npi, {taxonomy_int_code_sql} AS int_code
                  FROM {address_table_sql} AS c
                  {phone_candidates_join}
                  {taxonomy_row_source}
                 WHERE {" AND ".join(address_clauses)}
            )
            SELECT {taxonomy_group} AS key,
                   COUNT(DISTINCT ft.npi) AS value
              FROM filtered_taxonomy AS ft
              JOIN {taxonomy_subquery}
                ON ft.int_code = q.int_code
             GROUP BY {taxonomy_group}
            """,
            import_context,
            native_npis=native_npis,
        )
        query_parameters_by_name = {
            **({"min_address_sources": minimum} if minimum else {}),
            "classification": classification,
            "section": section,
            "display_name": display_name,
            "plan_network_array": plan_network_ids,
            "codes": codes,
            "city": city,
            "state": state,
            "zip_code": zip_code,
            "phone_digits": phone_digits,
            "address_key": address_key,
            "address_site_key": address_site_key,
            "npi_filter": exact_npi,
            "specialization": specialization,
            "first_name": first_name,
            "last_name": last_name,
            "organization_name": organization_name,
            "entity_type_code": entity_type_code,
            "provider_sex_code": provider_sex_code,
            "filter_year": filters_by_name.get("filter_year"),
        }
        query_parameters_by_name.update(dynamic_code_parameters)
        query_parameters_by_name.update(npi_params)
        query_parameters_by_name.update(plan_scope_parameters)
        if phone_candidates_cte and import_context is None and native_npis is None:
            query_parameters_by_name["candidate_limit"] = _provider_list_phone_candidate_limit(
                limit,
                count_query=True,
            )
        query_parameters_by_name = _provider_list_parameters(
            query_parameters_by_name, import_context, native_npis=native_npis
        )
        async with _provider_list_connection(db, import_context, request_session, native_npis=native_npis) as conn:
            classification_count_records = await _npi_count_read(lambda: conn.all(query, **query_parameters_by_name))
        return {
            count_record[0]: count_record[1]
            for count_record in classification_count_records
            if count_record and count_record[0]
        }

    procedure_filter_unresolved = bool(requested_procedure_codes) and not bool(procedure_internal_codes)
    medication_filter_unresolved = bool(requested_medication_codes) and not bool(medication_internal_codes)
    if import_context is None and native_npis is None and (procedure_filter_unresolved or medication_filter_unresolved):
        if is_count_only and response_format in {"all", "full_taxonomy", "classification"}:
            return response.json({"rows": {}}, default=str)
        if is_count_only:
            return response.json({"rows": 0}, default=str)
        return response.json(
            {
                "total": 0,
                "page": pagination.page,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "total_source": "computed",
                "rows": [],
            },
            default=str,
        )

    async def _count_rows(*, deadline=None):
        count_options = {"session": request_session, "deadline": deadline} if deadline is not None else {}
        has_po_scope = bool(getattr(network_scope, "has_provider_only", False))
        if not has_po_scope and not has_simple_filter and not has_insurance and not city and not state:
            return await _fast_primary_npi_count(**count_options)
        if is_count_only:
            if not has_po_scope and has_insurance and not has_simple_filter:
                return await _fast_has_insurance_count(city, state, **count_options)
            if response_format == "all" or (
                (minimum or active_min_score or network_scope is not None)
                and response_format in {"full_taxonomy", "classification"}
            ):
                return await run_phone_query(lambda: get_classification_count_map(filters_by_name))
            if response_format in {"full_taxonomy", "classification"}:
                return await get_formatted_count(response_format)
        return await run_phone_query(lambda: get_count(filters_by_name, deadline=deadline))

    async def _bounded_count_rows():
        if import_context is not None or native_npis is not None:
            return await _count_rows()
        return await _bounded_provider_list_count(
            _count_rows,
            session=request_session,
            has_reader=has_reader_session(db) or (session is not None and is_ordinary_provider_query),
            timeout=_NPI_ALL_TOTAL_TIMEOUT_SECONDS,
        )

    if is_count_only:
        try:
            count_rows = await _bounded_count_rows()
        except (TimeoutError, DBAPIError) as exc:
            if import_context is not None or native_npis is not None:
                raise
            if isinstance(exc, DBAPIError) and not _is_statement_timeout(exc):
                raise
            return response.json(
                {"error": "count_timeout", "message": "The exact provider count exceeded its time limit."},
                status=503,
            )
        return response.json({"rows": count_rows}, default=str)

    async def get_sitemap_results(
        start_offset: int, page_limit: int, classification_value: str
    ) -> list[dict[str, Any]]:
        """Return a deterministic provider page for sitemap generation."""
        classification_npis = await _get_classification_npi_list(
            classification_value, primary_only=is_primary_only, session=request_session
        )
        if not classification_npis:
            return []
        page_npis = classification_npis[start_offset : start_offset + page_limit]
        if not page_npis:
            return []
        query = text(
            f"""
            SELECT
                b.npi,
                b.provider_organization_name,
                b.provider_other_organization_name,
                b.last_update_date,
                c.date_added,
                c.postal_code,
                {_runtime_db_schema()}.{ADDRESS_FORMAT_FUNCTION}(
                    c.first_line,
                    c.second_line,
                    c.city_name,
                    c.state_name,
                    c.postal_code,
                    c.country_code
                ) AS formatted_address
            FROM mrf.npi AS b
            JOIN {address_table_sql} AS c ON c.npi = b.npi AND c.type = 'primary'
            WHERE b.npi = ANY(:page_npis)
            ORDER BY b.npi
            """
        )
        async with db.acquire() as conn:
            rows_iter = await conn.all(query, page_npis=page_npis)
        return _project_sitemap_provider_rows(rows_iter)

    list_merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    list_promoted_members_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    list_promoted_locations_by_office: dict[tuple[int, str], tuple[str, ...]] = {}

    async def get_results(start, limit, filters_by_name):
        """Return one provider result page for normalized search filters."""
        page_import_context = import_context
        classification = filters_by_name.get("classification")
        section = filters_by_name.get("section")
        display_name = filters_by_name.get("display_name")
        first_name = filters_by_name.get("first_name")
        last_name = filters_by_name.get("last_name")
        organization_name = filters_by_name.get("organization_name")
        entity_type_code = filters_by_name.get("entity_type_code")
        provider_sex_code = filters_by_name.get("provider_sex_code")
        plan_network_ids = filters_by_name.get("plan_network")
        name_like_values = filters_by_name.get("names_like") or []
        specialization = filters_by_name.get("specialization")
        city = filters_by_name.get("city")
        state = filters_by_name.get("state")
        has_insurance = filters_by_name.get("has_insurance")
        codes = filters_by_name.get("codes")
        zip_code = filters_by_name.get("zip_code")
        address_table_sql = indexed_address_sql if zip_code else ordinary_address_sql
        phone_digits = filters_by_name.get("phone_digits")
        address_key = filters_by_name.get("address_key")
        address_site_key = filters_by_name.get(PUBLIC_ADDRESS_SITE_KEY)
        exact_npi = filters_by_name.get("npi")
        primary_only = bool(filters_by_name.get("primary_only"))
        is_unified_search = _is_unified_address_table(address_table_sql)
        available_unified_columns = await _list_unified_cols(is_unified_search)
        has_page_inferred = (not available_unified_columns) or ("inferred_npi" in available_unified_columns)
        has_page_etype = (not available_unified_columns) or ("entity_type" in available_unified_columns)
        provider_npi_sql = "COALESCE(c.npi, c.inferred_npi)" if (is_unified_search and has_page_inferred) else "c.npi"
        npi_where, npi_params = _build_npi_where_clause(
            "b",
            name_like_values,
            first_name,
            last_name,
            organization_name,
            entity_type_code,
            parsed_q=filters_by_name.get("parsed_q"),
        )
        taxonomy_clauses = provider_search_sql.provider_taxonomy_clauses(filters_by_name)
        address_clauses = [
            _provider_list_address_type_clause("c", address_table_sql, include_service_locations=is_unified_search)
        ]
        if minimum:
            address_clauses.append(address_source_filter_sql("c", minimum, has_source_count=is_unified_search))
        if active_min_score:
            address_clauses.append(
                _list_address_score_filter_sql(
                    "c",
                    active_min_score,
                    filters_by_name,
                    has_score_column=is_unified_search,
                    explicit=score_explicit,
                    address_table_sql=po_npi.list_po_ownership_table(
                        network_scope, address_table_sql, include_service_locations=is_unified_search
                    ),
                    has_entity_type=has_page_etype,
                    has_inferred_npi=has_page_inferred,
                )
            )
        if (page_import_context is not None or native_npis is not None) and (
            procedure_filter_unresolved or medication_filter_unresolved
        ):
            address_clauses.append("1=0")
        phone_candidates_cte = None
        phone_candidates_join = ""
        use_taxonomy_filter = bool(taxonomy_clauses)
        taxonomy_filter = " and ".join(taxonomy_clauses) if taxonomy_clauses else "1=1"
        use_plan_first_page, use_location_first_taxonomy, use_taxonomy_first_page = (
            provider_search_sql.location_taxonomy_strategy(
                filters_by_name,
                provider_search_sql.LocationTaxonomyContext(
                    is_ordinary_provider_query,
                    is_unified_search,
                    network_scope,
                    plan_member_sql,
                    npi_where,
                    address_site_key,
                    native_npis,
                    order_by,
                ),
            )
        )
        resolve_taxonomy_id = (
            is_ordinary_provider_query
            and is_unified_search
            and not use_location_first_taxonomy
            and not use_plan_first_page
            and not use_taxonomy_first_page
            and len(codes or ()) == len(taxonomy_clauses) == 1
        )
        if use_taxonomy_filter and not use_location_first_taxonomy:
            # A typed catalog value lets even a generic plan estimate the requested taxonomy.
            taxonomy_ids = "ARRAY[:taxonomy_id]::integer[]" if resolve_taxonomy_id else "q.int_codes"
            address_clauses.insert(0, f"c.taxonomy_array && {taxonomy_ids}")
        if use_taxonomy_filter and is_ordinary_provider_query and not (codes and len(taxonomy_clauses) == 1):
            address_clauses.append(f"EXISTS (SELECT 1 FROM mrf.nucc_taxonomy WHERE {taxonomy_filter})")
        if plan_network_ids:
            address_clauses.append("plans_network_array && :plan_network_array")
        if has_insurance:
            address_clauses.append(scoped_address_insurance_predicate())
        if city:
            address_clauses.append("city_name = :city")
        if state:
            address_clauses.append("state_name = :state")
        _append_po_state(address_clauses, available_unified_columns)
        if zip_code:
            address_clauses.append(_address_zip5_filter("c", address_table_sql))
        if phone_digits:
            phone_candidates_cte, phone_candidates_join, phone_fallback = resolve_phone_candidates_filter(
                address_table_sql, phone_filter_by_name, is_bounded=page_import_context is None and native_npis is None
            )
            if phone_fallback:
                address_clauses.append(phone_fallback)
        if address_key:
            address_clauses.append("c.address_key = CAST(:address_key AS uuid)")
        if address_site_key:
            address_clauses.append(_address_site_key_filter("c", address_table_sql))
        if exact_npi is not None:
            address_clauses.append(_address_npi_filter("c", address_table_sql, has_inferred_npi=has_page_inferred))
        if plan_member_sql is not None:
            address_clauses.append(f"{provider_npi_sql} IN ({plan_member_sql})")
        if provider_sex_code is not None:
            address_clauses.append(
                "EXISTS ("
                "SELECT 1 FROM mrf.npi AS sex_provider "
                f"WHERE sex_provider.npi = {provider_npi_sql} "
                "AND sex_provider.provider_sex_code = :provider_sex_code"
                ")"
            )
        dynamic_code_parameters = _append_array_filters(address_clauses, filters_by_name, provider_npi_sql)
        import_relation_cte = _provider_import_relation_cte(page_import_context)
        scope_native_query = native_scope_preparer is not None and bool(
            has_simple_filter or city or state or has_insurance or native_npis is not None
        )
        import_match_clause = _provider_import_match_clause(
            None if scope_native_query else page_import_context,
            provider_npi_sql,
            native_npis=(
                native_npis
                if native_npis is not None or page_import_context is None
                else page_import_context.native_npis
            ),
        )
        eligible_address_clauses = list(address_clauses)
        if import_match_clause is not None:
            eligible_address_clauses.append(import_match_clause)
        lightweight_candidate_columns = po_npi.list_candidate_columns(
            NPI_LOCATION_CANDIDATE_COLUMNS,
            network_scope,
            is_unified_search=is_unified_search,
            available_columns=available_unified_columns,
        )
        if is_unified_search:
            candidate_projection, projected_candidate_names = _unified_list_candidate_projection(
                lightweight_candidate_columns,
                available_unified_columns,
            )
        else:
            candidate_projection = "c.*"
            projected_candidate_names = tuple(column.key for column in NPIAddress.__table__.columns)
        search_npi_column_names = tuple(column.key for column in _npi_serving_columns())
        use_import_order = bool(page_import_context is not None and page_import_context.prepared.normalized_order_terms)
        search_row_column_names = (
            ("npi_code",)
            + search_npi_column_names
            + projected_candidate_names
            + ("provider_address_total",)
            + (("_provider_total",) if inline_name_taxonomy_total or page_import_context is not None else ())
            + (("_provider_page_position",) if use_import_order else ())
        )
        search_npi_projection = ", ".join(f"b.{column_name}" for column_name in search_npi_column_names)

        taxonomy_parameters_by_name: dict[str, str] = {}
        taxonomy_code_placeholders: tuple[str, ...] = ()
        if npi_where and codes and len(taxonomy_clauses) == 1:
            taxonomy_parameters_by_name, taxonomy_code_placeholders = (
                provider_search_sql.provider_taxonomy_code_parameters(
                    codes,
                    "page_name_provider_taxonomy_code",
                )
            )
        filtered_npi_cte = None
        taxonomy_matched_npi_cte = None
        page_parsed_q = filters_by_name.get("parsed_q")
        is_fast_card_mode = po_npi.is_fast_list_card_mode(view_mode, page_import_context, network_scope)
        use_bounded_broad_name_page = (
            page_import_context is None and native_npis is None and plain_name_search and order_by == "npi"
        )
        use_tiered_relevance = provider_autocomplete_sql.can_use_tiered_relevance(
            order_by=order_by,
            parsed_query=page_parsed_q,
            has_legacy_name_like=bool(name_like_values),
            start=start,
            limit=limit,
            has_disqualifying_scope=provider_autocomplete_sql.has_tiered_disqualifying_filters(
                filters_by_name,
                has_other_scope=bool(
                    page_import_context is not None
                    or native_npis is not None
                    or use_taxonomy_filter
                    or plan_member_sql is not None
                    or dynamic_code_parameters
                    or getattr(network_scope, "is_combined_provider_only", False)
                ),
            ),
        )
        use_name_relevance_exists = is_ordinary_provider_query and broad_name_total_deferred and view_mode == "card"
        if npi_where and not use_tiered_relevance:
            filtered_npi_projection = "b.npi"
            if order_by == "relevance":
                name_expression = NAME_LIKE_TEMPLATE.format(alias="b.")
                filtered_npi_projection += f", similarity({name_expression}, :relevance_q) AS relevance_score"
            if not taxonomy_code_placeholders and not use_bounded_broad_name_page:
                filtered_npi_cte = _provider_registry_page_cte(
                    filtered_npi_projection,
                    npi_where,
                    npi_params,
                    filters_by_name,
                    address_clauses,
                    zip_table=address_table_sql if is_ordinary_provider_query and is_unified_search else None,
                    has_additional_constraints=bool(plan_member_sql or dynamic_code_parameters),
                    has_inferred_npi=has_page_inferred,
                )
            if use_taxonomy_filter:
                taxonomy_matched_npi_cte = _provider_taxonomy_matched_npi_cte(
                    taxonomy_filter,
                    code_placeholders=taxonomy_code_placeholders,
                    npi_where=npi_where if taxonomy_code_placeholders else "",
                    npi_projection=filtered_npi_projection,
                    primary_only=primary_only,
                    is_projection_enabled=ENABLE_NPI_SEARCH_TAXONOMY_PROJECTION,
                )

        taxonomy_source = (
            "CROSS JOIN ("
            "SELECT ARRAY_AGG(code) AS codes, "
            "ARRAY_AGG(int_code) AS int_codes "
            f"FROM mrf.nucc_taxonomy WHERE {taxonomy_filter}"
            ") AS q"
        )
        if primary_only and use_taxonomy_filter:
            taxonomy_source += provider_search_sql.provider_taxonomy_lateral_join(
                provider_npi_sql=provider_npi_sql,
                primary_only=True,
            )
        if (use_location_first_taxonomy or use_plan_first_page or use_taxonomy_first_page) and not npi_where:
            if codes and len(taxonomy_clauses) == 1:
                taxonomy_parameters_by_name, taxonomy_code_placeholders = (
                    provider_search_sql.provider_taxonomy_code_parameters(
                        codes,
                        "page_provider_taxonomy_code",
                    )
                )
                taxonomy_source = provider_search_sql.provider_taxonomy_lateral_join(
                    code_placeholders=taxonomy_code_placeholders,
                    provider_npi_sql=provider_npi_sql,
                    primary_only=primary_only,
                )
            elif not primary_only:
                taxonomy_source += provider_search_sql.provider_taxonomy_lateral_join(
                    provider_npi_sql=provider_npi_sql,
                )

        name_page_spec = po_npi.CombinedNameQuerySpec(
            "taxonomy_matched_npi" if use_taxonomy_filter else "filtered_npi",
            address_table_sql,
            provider_npi_sql,
            phone_candidates_join,
            has_page_inferred,
            filters_by_name,
        )
        use_combined_point_relevance = False
        if npi_where:
            is_direct_name = not use_taxonomy_filter and (
                use_bounded_broad_name_page
                or use_tiered_relevance
                or (order_by == "relevance" and use_name_relevance_exists)
            )
            address_source, use_combined_point_relevance = po_npi.combined_name_page_source(
                network_scope,
                _runtime_db_schema(),
                name_page_spec,
                direct_address_source=is_direct_name,
                allow_point_relevance=(not use_taxonomy_filter and order_by == "relevance"),
            )
        elif use_taxonomy_filter:
            address_source = f"{address_table_sql} as c\n    {phone_candidates_join}\n    {taxonomy_source}"
        else:
            address_source = f"{address_table_sql} as c\n    {phone_candidates_join}"
        is_npi_order = not npi_where and order_by == "npi"
        is_native_only = is_unified_search and native_npis is None and native_scope_preparer is None
        use_computed_page_order, selected_keys, page_source = _provider_page_access(
            network_scope if page_import_context is None else None,
            filters_by_name,
            address_source,
            taxonomy_source if use_taxonomy_filter else "",
            npi_sort=is_npi_order,
            ordinary=is_ordinary_provider_query,
            native_only=is_native_only,
            bare_location=len(eligible_address_clauses) == 2 + int(bool(minimum)) + int(bool(active_min_score)),
        )
        network_page = _provider_plain_network_page(
            network_scope,
            filters_by_name,
            eligible_address_clauses,
            _runtime_db_schema(),
            start + limit,
            is_plain=is_npi_order and is_native_only and page_import_context is None and not phone_digits,
            taxonomy_page=(taxonomy_source if use_taxonomy_filter else "", selected_keys, taxonomy_code_placeholders),
            address_source=(address_source, has_page_inferred),
        )
        hydration_source = address_source
        if network_page is not None:
            selected_keys, fallback_predicate, wrap_page, hydration_source = network_page
            if fallback_predicate is not None:
                eligible_address_clauses.append(fallback_predicate)
        elif getattr(network_scope, "is_combined_provider_only", False):
            hydration_source = po_npi.combined_page_hydration_source(
                network_scope, _runtime_db_schema(), address_source, name_page_spec, is_name_filtered=bool(npi_where)
            )
        plan_predicate = f"{provider_npi_sql} IN ({plan_member_sql})" if plan_member_sql is not None else None
        sub_s_relevance_projection = ""
        result_order_sql = "ORDER BY sub_s.npi_code ASC"
        tiered_params_by_name: dict[str, Any] = {}
        if use_tiered_relevance:
            eligible_npis_sql, tiered_params_by_name = provider_autocomplete_sql.build_tiered_relevance_page_sql(
                provider_autocomplete_sql.TieredRelevanceContext(
                    parsed_query=page_parsed_q,
                    address_table_sql=address_table_sql,
                    provider_npi_sql=provider_npi_sql,
                    address_clauses=tuple(eligible_address_clauses),
                    entity_type_code=entity_type_code,
                    is_unified_search=is_unified_search,
                    available_columns=frozenset(available_unified_columns),
                    start=start,
                    limit=limit,
                )
            )
            page_order_sql = "ORDER BY relevance_score DESC, npi ASC"
            sub_s_relevance_projection = ", pn.relevance_score AS _search_relevance"
            result_order_sql = "ORDER BY sub_s._search_relevance DESC, sub_s.npi_code ASC"
        elif order_by == "relevance":
            eligible_npis_sql = provider_search_sql.relevance_page_sql(
                address_source,
                provider_npi_sql,
                eligible_address_clauses,
                name_only=use_name_relevance_exists or use_combined_point_relevance,
            )
            page_order_sql = "ORDER BY relevance_score DESC, npi ASC"
            sub_s_relevance_projection = ", pn.relevance_score AS _search_relevance"
            result_order_sql = "ORDER BY sub_s._search_relevance DESC, sub_s.npi_code ASC"
        elif use_bounded_broad_name_page:
            eligible_npis_sql = provider_search_sql.broad_name_page_sql(
                npi_where, address_table_sql, provider_npi_sql, address_clauses
            )
            page_order_sql = "ORDER BY b.npi"
        elif (use_plan_first_page or use_taxonomy_first_page) and network_page is None:
            tax_spec = (taxonomy_filter, taxonomy_code_placeholders, primary_only) if use_taxonomy_filter else None
            eligible_npis_sql = provider_search_sql.build_driven_page_sql(
                plan_member_sql if use_plan_first_page else None,
                address_table_sql,
                provider_npi_sql,
                eligible_address_clauses,
                taxonomy_spec=tax_spec,
                ordered=not scope_native_query,
            )
            hydration_source = f"{address_table_sql} as c"
            page_order_sql = "ORDER BY npi"
        else:
            can_stage_zip_plan = is_ordinary_provider_query or scope_native_query
            zip_plan_sql = plan_member_sql if can_stage_zip_plan and is_unified_search and zip_code else None
            eligible_npis_sql = provider_search_sql.provider_page_npis_sql(
                page_source, provider_npi_sql, eligible_address_clauses, zip_plan_sql
            )
            page_order_sql = "ORDER BY npi + 0" if use_computed_page_order else "ORDER BY npi"
        hydration_clauses = provider_search_sql.strip_plan_first_clauses(
            address_clauses,
            plan_predicate,
            strip_taxonomy=(use_plan_first_page or use_taxonomy_first_page) and network_page is None,
        )
        native_eligible_cte = None
        if scope_native_query:
            native_eligible_cte = f"{_NATIVE_PROVIDER_RELATION} AS MATERIALIZED ({eligible_npis_sql})"
            eligible_npis_sql = f"SELECT * FROM {_NATIVE_PROVIDER_RELATION}"
            page_import_context = await native_scope_preparer(_provider_native_entity_scope())
            import_relation_cte = _provider_import_relation_cte(page_import_context)
        page_npis_sql = eligible_npis_sql
        if inline_name_taxonomy_total or (use_computed_page_order and not use_taxonomy_first_page):
            page_projection = (
                "eligible_npi.*, COUNT(*) OVER () AS provider_total" if inline_name_taxonomy_total else "*"
            )
            page_npis_sql = f"SELECT {page_projection} FROM ({eligible_npis_sql}) AS eligible_npi"
        page_npis_sql += f"\n{page_order_sql}\nLIMIT :limit OFFSET :start"
        if network_page is not None:
            page_npis_sql = wrap_page(page_npis_sql)
        sub_s_total_projection = ", pn.provider_total AS _provider_total" if inline_name_taxonomy_total else ""
        sub_s_page_position_projection = ""
        imported_count_ctes = None
        final_projection = "sub_s.*"
        final_source = "sub_s"
        if page_import_context is not None:
            imported_count_ctes, page_npis_sql = _provider_import_count_page(
                eligible_npis_sql, page_import_context, native_order=page_order_sql
            )
            final_projection = "sub_s.*, provider_totals._provider_total"
            final_source = "provider_totals LEFT JOIN sub_s ON TRUE"
            if use_import_order:
                sub_s_page_position_projection = ", pn._provider_page_position AS _provider_page_position"
                result_order_sql = "ORDER BY sub_s._provider_page_position ASC, sub_s.npi_code ASC"
        lateral_order_sql = (
            provider_autocomplete_sql.card_address_order_clause("c", address_table_sql, available_unified_columns)
            if is_fast_card_mode
            else _primary_address_order_clause("c", address_table_sql)
        )
        lateral_total_expr = "1" if is_fast_card_mode else "COUNT(*) OVER ()"
        lateral_limit_sql = "\n                   LIMIT 1" if is_fast_card_mode else ""
        provider_page_query = _provider_list_statement(
            f"""
        {_sql_with_prefix_ctes(selected_keys, phone_candidates_cte, filtered_npi_cte, taxonomy_matched_npi_cte, native_eligible_cte, import_relation_cte, imported_count_ctes)}page_npis AS (
            {page_npis_sql}
        ),
        sub_s AS (
            SELECT pn.npi AS npi_code, {search_npi_projection}, g.*{sub_s_relevance_projection}{sub_s_total_projection}{sub_s_page_position_projection}
              FROM page_npis AS pn
         LEFT JOIN mrf.npi AS b ON b.npi = pn.npi
              JOIN LATERAL (
                  SELECT {candidate_projection},
                         {lateral_total_expr} AS provider_address_total
                    FROM {hydration_source}
                   WHERE {" and ".join(hydration_clauses)}
                     AND {provider_npi_sql} = pn.npi
                   ORDER BY {lateral_order_sql}{lateral_limit_sql}
              ) AS g ON TRUE
        )

    SELECT {final_projection} FROM {final_source} {result_order_sql};
    """,
            page_import_context,
            native_npis=native_npis,
        )

        address_column_keys = tuple(column.key for column in NPIAddress.__table__.columns)
        providers_by_npi = {}
        provider_total: Optional[int] = None
        query_parameters_by_name = {
            **({"min_address_sources": minimum} if minimum else {}),
            "start": start,
            "limit": limit,
            "classification": classification,
            "section": section,
            "display_name": display_name,
            "codes": codes,
            "plan_network_array": plan_network_ids,
            "specialization": specialization,
            "city": city,
            "state": state,
            "zip_code": zip_code,
            "phone_digits": phone_digits,
            "address_key": address_key,
            "address_site_key": address_site_key,
            "npi_filter": exact_npi,
            "provider_sex_code": provider_sex_code,
            **npi_params,
            **tiered_params_by_name,
            **dynamic_code_parameters,
            **taxonomy_parameters_by_name,
            **plan_scope_parameters,
        }
        if order_by == "relevance":
            query_parameters_by_name["relevance_q"] = relevance_q
        if phone_candidates_cte and page_import_context is None and native_npis is None:
            query_parameters_by_name["candidate_limit"] = _provider_list_phone_candidate_limit(limit, start)
        query_parameters_by_name = _provider_list_parameters(
            query_parameters_by_name,
            page_import_context,
            native_npis=native_npis,
        )

        def _build_location(row_mapping: Mapping[str, Any]) -> dict[str, Any]:
            return _build_search_location_from_mapping(
                row_mapping,
                address_column_keys=address_column_keys,
                excluded_columns=PUBLIC_ADDRESS_EXCLUDED_COLUMNS,
                attribution_columns=PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS,
                is_unified=is_unified_search,
                attach_site_key=_attach_public_address_site_key,
                add_contact_fields=_add_canonical_contact_fields_to_address,
            )

        async with _provider_list_connection(db, page_import_context, request_session, native_npis=native_npis) as conn:
            if resolve_taxonomy_id:
                taxonomy_rows = await conn.all(
                    text("SELECT int_code FROM mrf.nucc_taxonomy WHERE code = :requested_taxonomy_code"),
                    requested_taxonomy_code=codes[0],
                )
                query_parameters_by_name["taxonomy_id"] = taxonomy_rows[0][0] if taxonomy_rows else None
                provider_page_query = provider_page_query.bindparams(
                    bindparam("taxonomy_id", type_=Integer(), literal_execute=True)
                )
            rows_iter = await conn.all(provider_page_query, **query_parameters_by_name)
            provider_total = provider_autocomplete_sql.ingest_search_provider_rows(
                rows_iter,
                providers_by_npi,
                search_row_column_names=search_row_column_names,
                address_table_sql=address_table_sql,
                new_provider_fn=_new_provider_from_search_mapping,
                build_location_fn=_build_location,
                merge_provider_fn=_merge_search_provider_mapping,
            )
        await provider_autocomplete_sql.maybe_append_list_fallbacks(
            provider_autocomplete_sql.ListFallbackHydration(
                db,
                request_session,
                address_table_sql,
                provider_npi_sql,
                search_npi_projection,
                search_npi_column_names,
                candidate_projection,
                hydration_source if network_page is not None or not npi_where else f"{address_table_sql} as c",
                tuple(hydration_clauses),
                lateral_order_sql,
                search_row_column_names,
                is_fast_card_mode,
                _new_provider_from_search_mapping,
                _build_location,
                _merge_search_provider_mapping,
                _provider_list_connection,
            ),
            providers_by_npi,
            filters_by_name=filters_by_name,
            query_params_by_name=query_parameters_by_name,
            eligible_address_clauses=eligible_address_clauses,
            page_window=(start, limit),
            fallback_flags=(
                bool(
                    page_import_context is None
                    and native_npis is None
                    and not use_taxonomy_filter
                    and not phone_candidates_cte
                    and not name_like_values
                    and not getattr(network_scope, "is_combined_provider_only", False)
                ),
                provider_autocomplete_sql.is_unscoped_exact_npi_query(
                    filters_by_name,
                    is_npi_in_q=is_npi_in_q,
                    is_ordinary_provider_query=is_ordinary_provider_query,
                    has_explicit_score=bool(score_explicit and min_score),
                ),
            ),
        )

        provider_results = list(providers_by_npi.values())

        async def _fetch_search_taxonomy_records() -> list[Any]:
            if not providers_by_npi:
                return []
            async with _provider_list_connection(
                db,
                page_import_context,
                request_session
                if page_import_context is not None
                or native_npis is not None
                or current_network_address_scope() is not None
                or has_reader_session(db)
                else None,
                native_npis=native_npis,
            ) as taxonomy_conn:
                return await taxonomy_conn.all(
                    text(
                        "SELECT taxonomy.*, nucc.display_name AS taxonomy_display "
                        "FROM mrf.npi_taxonomy AS taxonomy "
                        "LEFT JOIN mrf.nucc_taxonomy AS nucc ON "
                        "nucc.code = taxonomy.healthcare_provider_taxonomy_code "
                        "WHERE taxonomy.npi = ANY(:provider_npis) "
                        "ORDER BY taxonomy.npi, taxonomy.checksum"
                    ),
                    provider_npis=sorted(providers_by_npi),
                )

        async def _fetch_search_enrichment_summary() -> dict[int, dict[str, Any]]:
            if view_mode == "card":
                return {}
            try:
                return await _fetch_provider_enrichment_summary_map(
                    [provider_result.get("npi") for provider_result in provider_results],
                    include_chain=include_chain_enrichment,
                    session=request_session
                    if page_import_context is not None
                    or native_npis is not None
                    or current_network_address_scope() is not None
                    else None,
                )
            except sanic.exceptions.ServiceUnavailable:
                raise
            except Exception as exc:
                if (
                    page_import_context is not None
                    or native_npis is not None
                    or current_network_address_scope() is not None
                ):
                    raise
                logger.debug("Provider enrichment summary fetch failed: %s", exc)
                return {}

        location_candidates = [
            address_candidate
            for provider_result in provider_results
            for address_candidate in provider_result.get(
                "_address_candidates",
                [],
            )
        ]
        if is_fast_card_mode:
            taxonomy_records = await _fetch_search_taxonomy_records()
            summary_map = {}
        elif (
            page_import_context is not None
            or native_npis is not None
            or current_network_address_scope() is not None
            or has_reader_session(db)
        ):
            taxonomy_records = await _fetch_search_taxonomy_records()
            await _apply_location_statuses(
                location_candidates,
                session=request_session,
                use_request_session=True,
                fail_closed=page_import_context is not None
                or native_npis is not None
                or current_network_address_scope() is not None,
            )
            summary_map = await _fetch_search_enrichment_summary()
        else:
            search_read_tasks = (
                asyncio.create_task(_fetch_search_taxonomy_records()),
                asyncio.create_task(
                    _apply_location_statuses(
                        location_candidates, session=request_session, use_request_session=session is not None
                    )
                ),
                asyncio.create_task(_fetch_search_enrichment_summary()),
            )
            try:
                taxonomy_records, _, summary_map = await asyncio.gather(*search_read_tasks)
            except BaseException:
                for search_read_task in search_read_tasks:
                    search_read_task.cancel()
                await asyncio.gather(*search_read_tasks, return_exceptions=True)
                raise
        for taxonomy_record in taxonomy_records:
            taxonomy_mapping = getattr(
                taxonomy_record,
                "_mapping",
                None,
            )
            if taxonomy_mapping is None:
                taxonomy_mapping = {
                    column.key: taxonomy_record[index]
                    for index, column in enumerate(NPIDataTaxonomy.__table__.columns)
                    if index < len(taxonomy_record)
                }
            taxonomy_npi = taxonomy_mapping.get("npi")
            provider_by_field = providers_by_npi.get(taxonomy_npi)
            if provider_by_field is None:
                continue
            taxonomy_by_field = {
                column.key: taxonomy_mapping.get(column.key)
                for column in NPIDataTaxonomy.__table__.columns
                if column.key not in ("npi", "checksum")
            }
            if taxonomy_mapping.get("taxonomy_display") is not None:
                taxonomy_by_field["display"] = taxonomy_mapping.get("taxonomy_display")
            _append_unique_search_taxonomy(
                provider_by_field,
                taxonomy_by_field,
            )
        active_list_scope = current_network_address_scope()
        narrowed_flags = (has_insurance, plan_network_ids, plan_release_id_raw, phone_digits, active_min_score)
        await po_npi.finalize_list_page_candidates(
            provider_results,
            active_list_scope,
            filters_by_name,
            session_and_cols=(request_session, available_unified_columns),
            score_and_mode=(
                minimum,
                active_min_score or min_score,
                score_explicit,
                is_fast_card_mode,
                any((*narrowed_flags, use_taxonomy_filter, dynamic_code_parameters, city)),
                NPI_SEARCH_ADDRESS_DEFAULT_LIMIT,
            ),
            rank_candidates=lambda candidates: _rank_provider_locations(_dedupe_addresses_by_key(candidates)),
            apply_statuses=lambda rows: _apply_location_statuses(
                rows, session=request_session, use_request_session=True, fail_closed=True
            ),
        )

        selected_location_keys = [] if is_fast_card_mode else collect_list_selected_location_keys(provider_results)
        hydrated_by_location_key: dict[str, dict[str, Any]] = {}
        if is_unified_search and selected_location_keys:
            try:
                async with _provider_list_connection(
                    db,
                    page_import_context,
                    request_session,
                    native_npis=native_npis,
                ) as hydration_conn:
                    hydrated_rows = await hydration_conn.all(
                        text(f"SELECT c.* FROM {address_table_sql} AS c WHERE c.location_key = ANY(:location_keys)"),
                        **_provider_list_parameters({"location_keys": selected_location_keys}, page_import_context),
                    )
                allowed_hydrated_fields = (
                    {column.key for column in NPIAddress.__table__.columns}
                    | PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS
                    | {
                        "inferred_npi",
                        "location_key",
                        "premise_key",
                        "source_record_ids",
                    }
                )
                for hydrated_row in hydrated_rows:
                    hydrated_mapping = getattr(
                        hydrated_row,
                        "_mapping",
                        hydrated_row,
                    )
                    if not isinstance(hydrated_mapping, Mapping):
                        continue
                    location_key = str(hydrated_mapping.get("location_key") or "")
                    if not location_key:
                        continue
                    hydrated_address_map = {
                        field_name: hydrated_mapping.get(field_name)
                        for field_name in allowed_hydrated_fields
                        if field_name in hydrated_mapping
                    }
                    _attach_unified_score_internals(hydrated_address_map, hydrated_mapping)
                    if hydrated_address_map.get("npi") is None:
                        hydrated_address_map["npi"] = hydrated_mapping.get("inferred_npi")
                    _attach_public_address_site_key(
                        hydrated_address_map,
                        hydrated_mapping,
                    )
                    hydrated_by_location_key[location_key] = _add_canonical_contact_fields_to_address(
                        hydrated_address_map
                    )
            except sanic.exceptions.ServiceUnavailable:
                raise
            except Exception as exc:
                if page_import_context is not None:
                    raise
                if any(
                    location.get(ALIAS_ROW_IDENTITIES_FIELD)
                    for provider_result in provider_results
                    for location in provider_result.get("_selected_locations", ())
                ):
                    raise sanic.exceptions.ServiceUnavailable("provider location hydration is unavailable") from exc
                logger.warning(
                    "NPI search location hydration failed; returning ranked candidates (%s)",
                    exc,
                )

        for provider_result in provider_results:
            selected_locations = provider_result.pop("_selected_locations", [])
            try:
                locations = merge_hydrated_list_locations(
                    selected_locations,
                    hydrated_by_location_key,
                    require_complete_alias_hydration=is_unified_search and not is_fast_card_mode,
                )
            except CollapsedAliasHydrationError as exc:
                raise sanic.exceptions.ServiceUnavailable("provider location hydration is unavailable") from exc
            list_merged_keys_by_office.update(
                extract_merged_office_address_keys(locations, default_npi=provider_result.get("npi"))
            )
            list_promoted_members_by_office.update(
                office_promotion.extract_promoted_office_members(locations, default_npi=provider_result.get("npi"))
            )
            list_promoted_locations_by_office.update(
                office_promotion.extract_promoted_office_locations(locations, default_npi=provider_result.get("npi"))
            )
            finalized_locations = [
                _finalize_public_provider_address(
                    dict(location_map),
                    include_sources=include_sources,
                    include_evidence=(include_evidence or include_sources),
                )
                for location_map in locations
            ]
            address_total = int(provider_result.pop("_selected_location_total", len(finalized_locations)))
            provider_result["address_list"] = finalized_locations
            provider_result["address_pagination"] = {
                "limit": NPI_SEARCH_ADDRESS_DEFAULT_LIMIT,
                "offset": 0,
                "returned": len(finalized_locations),
                "total": address_total,
                "has_more": address_total > len(finalized_locations),
            }
            provider_result.pop("_taxonomy_identities", None)
            po_npi.sync_list_root_address(provider_result, finalized_locations, address_column_keys, active_list_scope)
            provider_result["location_status"] = (
                finalized_locations[0].get("location_status", "unknown") if finalized_locations else "unknown"
            )
            _add_canonical_contact_fields_to_address(provider_result)
            _redact_internal_address_fields(provider_result, derive_scores=False)
        return provider_results, provider_total, summary_map

    async def _count_with_timeout(*, allow_inline_total: bool = True) -> Optional[int]:
        if not include_total:
            return None
        if import_context is not None or native_npis is not None:
            return await run_phone_query(lambda: get_count(filters_by_name))
        if allow_inline_total and inline_name_taxonomy_total:
            return None
        if broad_name_total_deferred:
            logger.info(
                "Skipping broad NPI /all name-search total count; offset=%s limit=%s explicit_include_total=%s",
                pagination.offset,
                pagination.limit,
                include_total_raw is not None,
            )
            return None
        try:
            return await _bounded_count_rows()
        except asyncio.TimeoutError:
            logger.warning(
                "NPI /all total count timed out; offset=%s limit=%s",
                pagination.offset,
                pagination.limit,
            )
            return None
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as exc:  # pragma: no cover - defensive degradation
            logger.warning(
                "NPI /all total count failed (%s); offset=%s limit=%s",
                exc,
                pagination.offset,
                pagination.limit,
            )
            return None

    is_pharmacy_sitemap_request = (
        import_context is None
        and not minimum
        and native_npis is None
        and current_network_address_scope() is None
        and view_mode == "sitemap"
        and not is_count_only
        and str(classification or "").strip().lower() == "pharmacy"
        and not any(
            [
                specialization,
                section,
                display_name,
                first_name,
                last_name,
                organization_name,
                exact_npi,
                phone_digits,
                address_key,
                address_site_key,
                zip_code,
                entity_type_code,
                provider_sex_code,
                plan_network_ids,
                name_like_values,
                active_parsed_q,
                codes,
                response_format,
                procedure_internal_codes,
                medication_internal_codes,
                plan_release_id_raw,
            ]
        )
        and not has_insurance
        and not city
        and not state
    )
    use_sitemap_fast_path = is_pharmacy_sitemap_request and not active_min_score

    summary_map: dict[int, dict[str, Any]] = {}
    if use_sitemap_fast_path:
        result_rows = await get_sitemap_results(start, limit, "Pharmacy")
        raw_total = None if not include_total else await _count_with_timeout()
    elif import_context is not None or native_npis is not None:
        raw_total = await _count_with_timeout() if import_context is None else None
        result_rows, inline_total, summary_map = await run_phone_query(
            lambda: get_results(start, limit, filters_by_name)
        )
        raw_total = inline_total if import_context is not None else raw_total
        if raw_total is None:
            raise RuntimeError(
                "custom-import provider count is required"
                if import_context
                else "native batch provider count is required"
            )
    else:
        can_run_list_fallbacks = bool(active_parsed_q and not name_like_values)

        def _run_page_query():
            return provider_autocomplete_sql.collect_list_results_with_fallbacks(
                get_results,
                start=start,
                limit=limit,
                filters_by_name=filters_by_name,
                can_run_fallbacks=can_run_list_fallbacks,
            )

        if current_network_address_scope() is not None or request_session is not None:
            raw_total = await _count_with_timeout()
            result_payload = await run_phone_query(_run_page_query)
        else:
            raw_total, result_payload = await gather_reader_calls(
                db,
                _count_with_timeout(),
                run_phone_query(_run_page_query),
            )
        result_rows, inline_total, summary_map = result_payload
        if inline_total is not None:
            raw_total = inline_total
        elif inline_name_taxonomy_total:
            raw_total = await _count_with_timeout(allow_inline_total=False)
        if raw_total is not None and raw_total < len(result_rows):
            raw_total = len(result_rows)
    if is_pharmacy_sitemap_request and not use_sitemap_fast_path:
        result_rows = _project_sitemap_provider_rows(result_rows)
    if include_total and raw_total is not None:
        total = int(raw_total)
        total_source = "computed"
    elif include_total:
        total = pagination.offset + len(result_rows)
        total_source = "estimated_timeout_floor"
    else:
        total = pagination.offset + len(result_rows)
        total_source = "estimated_page_floor"
    if view_mode != "card" and use_sitemap_fast_path:
        try:
            summary_map = await _fetch_provider_enrichment_summary_map(
                [provider_result.get("npi") for provider_result in result_rows if isinstance(provider_result, dict)],
                include_chain=include_chain_enrichment,
                session=request_session,
            )
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as exc:
            logger.debug("Provider enrichment summary fetch failed: %s", exc)
    if summary_map:
        for provider_result in result_rows:
            if not isinstance(provider_result, dict):
                continue
            npi_value = provider_result.get("npi")
            if npi_value is None:
                continue
            summary = summary_map.get(int(npi_value))
            if summary:
                provider_result["provider_enrichment_summary"] = (
                    _without_uncounted_postal_addresses(summary) if minimum else summary
                )
    if view_mode != "card":
        project_options_by_name: dict[str, Any] = {
            "session": request_session,
            "include_sources": include_sources,
            "include_evidence": include_evidence,
            **({"merged_address_keys_by_office": list_merged_keys_by_office} if list_merged_keys_by_office else {}),
        }
        result_rows = await office_promotion.project_with_promoted_bindings(
            result_rows,
            project_fn=_project_provider_network_metadata,
            project_options_by_name=project_options_by_name,
            promoted_members=list_promoted_members_by_office,
            promoted_locations=list_promoted_locations_by_office,
        )
    if view_mode != "card" and (include_sources or include_evidence):
        source_detail_targets = list(result_rows)
        source_detail_targets.extend(
            location
            for provider_result in result_rows
            if isinstance(provider_result, dict)
            for location in (provider_result.get("address_list") or [])
            if isinstance(location, dict)
        )
        await _attach_list_address_source_details(
            source_detail_targets,
            list_merged_keys_by_office,
            include_sources=include_sources,
            include_role_evidence=include_evidence,
            session=request_session,
        )
    if not include_evidence:
        for provider_result in result_rows:
            if not isinstance(provider_result, dict):
                continue
            provider_result.pop("source_record_ids", None)
            for location in provider_result.get("address_list") or []:
                if isinstance(location, dict):
                    location.pop("source_record_ids", None)
    for provider_result in result_rows:
        if not isinstance(provider_result, dict):
            continue
        public_locations = [provider_result]
        public_locations.extend(
            location for location in (provider_result.get("address_list") or []) if isinstance(location, dict)
        )
        for location in public_locations:
            location.pop("_base_row_identities", None)
            if not (include_sources or include_evidence):
                location.pop("location_key", None)
            if not include_evidence:
                location.pop("inferred_npi", None)

    if view_mode == "card":
        result_rows = [
            _provider_card_from_mapping(provider_result)
            for provider_result in result_rows
            if isinstance(provider_result, Mapping)
        ]

    response_map: dict[str, Any] = {
        "total": total,
        "page": pagination.page,
        "limit": pagination.limit,
        "offset": pagination.offset,
        "rows": result_rows,
        "total_source": total_source,
    }
    if requested_procedure_codes or requested_medication_codes:
        response_map["query"] = {
            "year": filter_year,
            "year_source": filter_year_source,
            "input_procedure_codes": requested_procedure_codes or None,
            "procedure_code_system": procedure_code_system,
            "resolved_procedure_codes": procedure_internal_codes,
            "procedure_matched_via": procedure_match_via,
            "input_medication_codes": requested_medication_codes or None,
            "medication_code_system": medication_code_system,
            "resolved_medication_codes": medication_internal_codes,
            "medication_matched_via": medication_match_via,
        }
    return response.json(
        response_map,
        default=str,
    )


get_all = list_providers
get_all.__name__ = "get_all"


from api.npi.near_providers import _populate_near_provider_mapping as _populate_near_provider_mapping
from api.npi.near_providers import run_near_npi
from api.npi.profile_and_batch import _assert_provider_profile_query_scope as _assert_provider_profile_query_scope
from api.npi.profile_and_batch import _bounded_npi_batch_integer as _bounded_npi_batch_integer
from api.npi.profile_and_batch import _build_npi_batch_payload as _build_npi_batch_payload
from api.npi.profile_and_batch import _compose_requested_provider_profile as _compose_requested_provider_profile
from api.npi.profile_and_batch import _hydrate_npi_batch_addresses as _hydrate_npi_batch_addresses
from api.npi.profile_and_batch import _normalize_npi_batch_npis as _normalize_npi_batch_npis
from api.npi.profile_and_batch import _normalize_npi_batch_request as _normalize_npi_batch_request
from api.npi.profile_and_batch import _npi_batch_boolean_map as _npi_batch_boolean_map
from api.npi.profile_and_batch import _npi_batch_dba_names as _npi_batch_dba_names
from api.npi.profile_and_batch import _npi_batch_provider_result as _npi_batch_provider_result
from api.npi.profile_and_batch import _provider_profile_error_response as _provider_profile_error_response
from api.npi.profile_and_batch import _provider_profile_generation_error as _provider_profile_generation_error
from api.npi.profile_and_batch import _provider_profile_generation_id as _provider_profile_generation_id
from api.npi.profile_and_batch import _provider_profile_query_from_args as _provider_profile_query_from_args
from api.npi.profile_and_batch import _provider_profile_requested_categories as _provider_profile_requested_categories
from api.npi.profile_and_batch import _provider_profile_response_by_key as _provider_profile_response_by_key
from api.npi.profile_and_batch import _ProviderProfileQuery as _ProviderProfileQuery
from api.npi.profile_and_batch import _ProviderProfileQueryError as _ProviderProfileQueryError
from api.npi.profile_and_batch import _rank_npi_batch_addresses as _rank_npi_batch_addresses
from api.npi.profile_and_batch import (
    run_full_taxonomy_list,
    run_plans_by_npi,
    run_provider_directory_observations,
    run_provider_profile,
)


def _should_bypass_provider_geo_search(
    provider_search: Any,
    is_unified_geo: bool,
    unified_cols: set[str],
    min_score: int,
) -> bool:
    return (
        provider_search is not None
        and not provider_search.has_facility_ownership
        and is_unified_geo
        and (not unified_cols or "entity_type" in unified_cols or min_score <= 0)
    )


@blueprint.get("/facilities/providers")
@openapi_query_params(
    "ccn",
    "city",
    "facility_type",
    "include_specialty_stats",
    "limit",
    "offset",
    "organization_name",
    "reporting_year",
    "state",
    "stats_limit",
)
async def get_facility_connected_providers(request):
    """Return providers connected to a requested enrolled facility."""
    return await run_facility_connected_providers(request)


@blueprint.get("/near/")
@openapi_query_params(
    "classification",
    "codes",
    "count_only",
    "cursor",
    "display_name",
    "entity_type_code",
    "exclude_npi",
    "healthporta_plan_id",
    "healthporta_plan_ids",
    "include_total",
    "lat",
    "limit",
    "long",
    "medication_code_system",
    "medication_codes",
    "min_address_score",
    "min_address_sources",
    "paginate",
    "plan_network",
    "plan_release_id",
    "plan_release_ids",
    "primary_only",
    "procedure_code_system",
    "procedure_codes",
    "provider_sex_code",
    "q",
    "radius",
    "section",
    "specialization",
    "state",
    "view",
    "year",
    "zip_codes",
)
@canonical_network_read
async def get_near_npi(
    request,
    *,
    native_args=None,
    import_context=None,
    prepare_cursor=None,
    native_scope_preparer=None,
):
    """Return providers near coordinates under optional taxonomy filters."""
    return await run_near_npi(
        request,
        native_args=native_args,
        import_context=import_context,
        prepare_cursor=prepare_cursor,
        native_scope_preparer=native_scope_preparer,
    )


@blueprint.get("/id/<npi>/full_taxonomy")
async def get_full_taxonomy_list(_request, npi):
    """Return all NUCC taxonomy records linked to one NPI."""
    return await run_full_taxonomy_list(_request, npi)


@blueprint.get("/id/<npi>/profile")
async def get_provider_profile(request, npi):
    """Return one categorized profile composed across reviewed public sources."""
    return await run_provider_profile(request, npi)


@blueprint.get("/id/<npi>/provider-directory-observations")
async def get_provider_directory_observations(request, npi):
    """Return retained, non-certified Provider Directory observations for one NPI."""
    return await run_provider_directory_observations(request, npi)


@blueprint.get("/plans_by_npi/<npi>")
async def get_plans_by_npi(request, npi):
    """Return issuer plan links or scoped canonical plan releases recorded for one NPI."""
    return await run_plans_by_npi(request, npi)


@blueprint.post("/id/batch")
@canonical_network_read
async def get_npi_batch(request):
    """Return a finite native provider batch using shared eligibility and shaping."""
    from api.provider_batch import serve_native_batch

    return await serve_native_batch(request)


plan_member_read.register_plan_member_routes(blueprint)


@blueprint.get("/id/<npi>")
async def get_npi(request, npi):
    """Return one NPPES- or profile-backed provider with optional provenance."""
    return await provider_detail_network_metadata.read_direct_detail_response(request, npi)


@openapi_query_params(
    "healthporta_plan_id",
    "healthporta_plan_ids",
    "min_address_score",
    "plan_release_id",
    "plan_release_ids",
    "strict_address_score",
)
async def read_npi_detail(request, npi, *, native_args=None):
    """Assemble provider detail on the real request with optional normalized arguments."""
    args = request.args if native_args is None else native_args
    minimum = parse_min_address_sources(args)
    min_score, score_explicit = parse_min_address_score_with_flag(args)
    is_strict_score = is_strict_address_score(args)
    network_scope = current_network_address_scope()
    should_force_address_update = _is_truthy_arg(args.get("force_address_update"), default=False)
    include_sources = _is_truthy_arg(args.get("include_sources"), default=False)
    include_evidence = _is_truthy_arg(args.get("include_evidence"), default=False)
    include_profile = _is_truthy_arg(args.get("include_profile"), default=True)
    if _is_truthy_arg(args.get("debug"), default=False):
        include_sources = include_evidence = True
    include_extra_info = _is_truthy_arg(args.get("extra_info"), default=False)
    should_sync_geocode = _is_truthy_arg(
        args.get("sync_geocode"),
        default=network_scope is None
        and not plan_scope_selection.has_plan_scope_args(args)
        and _is_environment_flag_enabled("HLTHPRT_NPI_DETAIL_SYNC_GEOCODE", default=False),
    )
    plan_release_id = plan_member_read.parse_detail_plan_release_id(
        args,
        network_scope,
        should_force_address_update=should_force_address_update,
        should_sync_geocode=should_sync_geocode,
    )
    should_lookup_stored_geocode = _is_truthy_arg(
        args.get("lookup_stored_geocode"),
        default=_is_environment_flag_enabled("HLTHPRT_NPI_DETAIL_LOOKUP_STORED_GEOCODE", default=False),
    )
    include_chain_enrichment = _include_chain_provider_enrichment(args.get("show"))
    provider_enrichment_view = _normalize_provider_enrichment_view(args.get("view"))
    address_grouping = str(args.get("address_grouping") or ADDRESS_GROUPING_FLAT).strip().lower()
    if address_grouping not in ADDRESS_GROUPING_VALUES:
        raise sanic.exceptions.InvalidUsage("address_grouping must be one of: flat, premise")
    # address_list paging: default-bounded so high-volume providers never serialize
    # 1k+ addresses; address_limit=all (or 0) opts out and returns the full list.
    raw_address_limit = args.get("address_limit")
    if address_grouping == ADDRESS_GROUPING_PREMISE:
        premise_limit_error = (
            f"address_limit must be between 1 and {NPI_DETAIL_ADDRESS_GROUP_MAX_LIMIT} for premise grouping"
        )
        normalized_group_limit = str(raw_address_limit or "").strip().lower()
        if normalized_group_limit in ("all", "0", "-1"):
            raise sanic.exceptions.InvalidUsage(premise_limit_error)
        try:
            address_limit = (
                NPI_DETAIL_ADDRESS_GROUP_DEFAULT_LIMIT if not normalized_group_limit else int(normalized_group_limit)
            )
        except (TypeError, ValueError) as exc:
            raise sanic.exceptions.InvalidUsage(premise_limit_error) from exc
        if not 1 <= address_limit <= NPI_DETAIL_ADDRESS_GROUP_MAX_LIMIT:
            raise sanic.exceptions.InvalidUsage(premise_limit_error)
    elif raw_address_limit is None or str(raw_address_limit).strip() == "":
        address_limit = NPI_DETAIL_ADDRESS_DEFAULT_LIMIT
    elif str(raw_address_limit).strip().lower() in ("all", "0", "-1"):
        address_limit = None
    else:
        try:
            address_limit = max(1, min(int(raw_address_limit), NPI_DETAIL_ADDRESS_MAX_LIMIT))
        except TypeError, ValueError:
            address_limit = NPI_DETAIL_ADDRESS_DEFAULT_LIMIT
    try:
        address_offset = max(int(args.get("address_offset") or 0), 0)
    except TypeError, ValueError:
        address_offset = 0
    include_address_total = _is_truthy_arg(args.get("include_address_total"), default=True)
    raw_address_key = args.get("address_key")
    raw_address_site_key = args.get("address_site_key")
    if address_grouping == ADDRESS_GROUPING_PREMISE and (
        str(raw_address_key or "").strip() or str(raw_address_site_key or "").strip()
    ):
        raise sanic.exceptions.InvalidUsage("address_key and address_site_key are not supported with premise grouping")
    address_key = _normalize_uuid_key(raw_address_key, "address_key")
    address_site_key = _normalize_uuid_key(
        raw_address_site_key,
        "address_site_key",
    )
    npi = int(npi)
    db_schema = _runtime_db_schema()
    is_address_archive_cutover = _ADDRESS_ARCHIVE_CUTOVER_ENABLED
    v2_archive_table_cache = SimpleNamespace(resolved=False, table_name=None)
    v2_archive_table_lock = asyncio.Lock()

    async def _is_npi_detail_table_available(table_name: str) -> bool:
        if request_session is not None:
            return await _is_table_available(table_name, session=request_session)
        value = await db.scalar(
            "SELECT to_regclass(:table_name);",
            table_name=f"{db_schema}.{table_name}",
        )
        return isinstance(value, str) and bool(value)

    async def _has_table_column(table_name: str, column_name: str) -> bool:
        return bool(
            await db.scalar(
                """
            SELECT EXISTS (
                SELECT 1
                  FROM information_schema.columns
                 WHERE table_schema = :schema
                   AND table_name = :table
                   AND column_name = :column
            );
            """,
                schema=db_schema,
                table=table_name,
                column=column_name,
            )
        )

    async def _has_address_key_functions() -> bool:
        value = await db.scalar(
            "SELECT to_regprocedure(:signature);",
            signature=f"{db_schema}.addr_key_v1(text,text,text,text,text,text)",
        )
        return isinstance(value, str) and bool(value)

    async def _v2_archive_table() -> str | None:
        if v2_archive_table_cache.resolved:
            return v2_archive_table_cache.table_name
        async with v2_archive_table_lock:
            if v2_archive_table_cache.resolved:
                return v2_archive_table_cache.table_name
            if is_address_archive_cutover and hasattr(db, "first"):
                preferred = (
                    os.getenv("HLTHPRT_ADDRESS_ARCHIVE_TABLE", "address_archive_v2").strip() or "address_archive_v2"
                )
                for table_name in (preferred,):
                    if (
                        await _is_npi_detail_table_available(table_name)
                        and await _has_table_column(table_name, "address_key")
                        and await _has_table_column(table_name, "geo_source")
                        and await _has_address_key_functions()
                    ):
                        v2_archive_table_cache.table_name = table_name
                        break
            v2_archive_table_cache.resolved = True
            return v2_archive_table_cache.table_name

    async def _archive_coordinates_for(address):
        archive_table = await _v2_archive_table()
        if archive_table:
            archive_parameter_map = {
                "first_line": address.get("first_line"),
                "second_line": address.get("second_line"),
                "city_name": address.get("city_name"),
                "state_name": address.get("state_name"),
                "postal_code": address.get("postal_code"),
                "country_code": address.get("country_code") or "US",
            }
            archive_sql = f"""
                SELECT long, lat, place_id, geo_source
                  FROM {db_schema}.{archive_table}
                 WHERE address_key = {db_schema}.addr_key_v1(
                    :first_line, :second_line, :city_name, :state_name, :postal_code, :country_code
                 )
                   AND lat IS NOT NULL
                   AND long IS NOT NULL
            """
            if request_session is not None:
                query_result = await _execute_stmt(
                    text(archive_sql),
                    session=request_session,
                    params=archive_parameter_map,
                )
                coordinate_record = query_result.first()
            else:
                coordinate_record = await db.first(archive_sql, **archive_parameter_map)
            if coordinate_record:
                coordinate_map = coordinate_record._mapping
                return SimpleNamespace(
                    long=coordinate_map["long"],
                    lat=coordinate_map["lat"],
                    place_id=coordinate_map["place_id"],
                    geo_source=coordinate_map.get("geo_source"),
                )
        legacy_stmt = select(AddressArchive).where(AddressArchive.checksum == address["checksum"])
        if request_session is not None:
            query_result = await _execute_stmt(legacy_stmt, session=request_session)
            return query_result.scalar()
        return await db.scalar(legacy_stmt)

    async def _openaddresses_coordinates_for(address):
        if request_session is None and not hasattr(db, "first"):
            return None
        params = lookup_params_from_address(address)
        if not params or not await _is_npi_detail_table_available("openaddresses_geocode"):
            return None
        for query in (exact_lookup_sql(db_schema), fuzzy_lookup_sql(db_schema), relaxed_lookup_sql(db_schema)):
            if request_session is not None:
                result = await _execute_stmt(text(query), session=request_session, params=params)
                row = result.first()
            else:
                row = await db.first(query, **params)
            if row:
                coordinate_data = row._mapping
                return SimpleNamespace(
                    long=coordinate_data["long"],
                    lat=coordinate_data["lat"],
                    place_id=coordinate_data["place_id"],
                    geo_source=coordinate_data["geo_source"],
                    geocode_source=coordinate_data["geocode_source"],
                    geocode_quality=coordinate_data["geocode_quality"],
                )
        return None

    async def update_addr_coordinates(
        address,
        long,
        lat,
        place_id,
        geo_source=None,
        geocode_source=None,
        geocode_quality=None,
    ):
        """Persist geocoding coordinates and provenance for one address."""
        checksum = address["checksum"]
        npi_value = address.get("npi") or npi
        address_type = address.get("type")
        if npi_value is None:
            return
        geo_source = str(geo_source).strip().lower() if geo_source else None
        if geo_source not in {"mapbox", "google", "tiger", "manual", "openaddresses"}:
            geo_source = "google" if place_id else None
        geocode_source = str(geocode_source).strip().lower() if geocode_source else None
        geocode_quality = str(geocode_quality).strip().lower() if geocode_quality else None
        if not geocode_source:
            geocode_source = "api_geocode"
        if not geocode_quality:
            geocode_quality = "unknown"
        address_renderer = getattr(
            getattr(func, db_schema),
            ADDRESS_FORMAT_FUNCTION,
        )
        address_update = (
            db.update(NPIAddress)
            .where(NPIAddress.checksum == checksum)
            .where(NPIAddress.npi == npi_value)
            .values(
                long=long,
                lat=lat,
                formatted_address=address_renderer(
                    NPIAddress.first_line,
                    NPIAddress.second_line,
                    NPIAddress.city_name,
                    NPIAddress.state_name,
                    NPIAddress.postal_code,
                    NPIAddress.country_code,
                ),
                place_id=place_id,
            )
        )
        if address_type is not None:
            address_update = address_update.where(NPIAddress.type == address_type)
        await address_update.status()
        address_record_stmt = (
            select(NPIAddress).where(NPIAddress.checksum == checksum).where(NPIAddress.npi == npi_value)
        )
        if address_type is not None:
            address_record_stmt = address_record_stmt.where(NPIAddress.type == address_type)
        address_record = await db.scalar(address_record_stmt)
        if address_record is None:
            return
        archive_table = await _v2_archive_table()
        if archive_table:
            address_type_predicate = "AND type = :address_type" if address_type is not None else ""
            await db.status(
                f"""
                INSERT INTO {db_schema}.{archive_table} (
                    address_key, identity_key, identity_version, precision, premise_key,
                    line1_norm, unit_norm, city_norm, state_code, zip5, zip4, country_code,
                    first_line, second_line, city_name, state_name, postal_code,
                    telephone_number, fax_number, formatted_address, lat, long, place_id,
                    formatted_address_version, formatted_address_source,
                    geo_source, geocode_source, geocode_quality, geocoded_at,
                    source_bits, strict_source_bits, display_priority, date_added
                )
                SELECT
                    {db_schema}.addr_key_v1(first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US')),
                    {db_schema}.addr_identity_key_v1(first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US')),
                    1,
                    CASE
                        WHEN split_part({db_schema}.addr_identity_key_v1(first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US')), '|', 8) = 'city_zip'
                        THEN 'city_zip' ELSE 'street'
                    END,
                    {db_schema}.addr_premise_key_v1(first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US')),
                    {db_schema}.addr_street_norm_v1(first_line, second_line),
                    {db_schema}.addr_unit_norm_v1(first_line, second_line),
                    {db_schema}.addr_city_norm_v1(city_name),
                    LEFT({db_schema}.addr_state_code_v1(state_name), 32),
                    {db_schema}.addr_zip5_norm_v1(postal_code),
                    NULLIF(substring(regexp_replace(COALESCE(postal_code, ''), '[^0-9]', '', 'g') from 6 for 4), ''),
                    {db_schema}.addr_country_code_v1(COALESCE(NULLIF(country_code, ''), 'US')),
                    first_line, second_line, city_name, state_name, postal_code,
                    telephone_number, fax_number,
                    {db_schema}.{ADDRESS_FORMAT_FUNCTION}(
                        first_line, second_line, city_name, state_name,
                        postal_code, COALESCE(NULLIF(country_code, ''), 'US')
                    ),
                    lat, long, place_id,
                    :formatted_address_version, :formatted_address_source,
                    CAST(:geo_source AS {db_schema}.address_archive_geo_source),
                    :geocode_source, :geocode_quality, now(), 1, 1, 0, date_added
                  FROM (
                    SELECT DISTINCT ON (
                        {db_schema}.addr_key_v1(first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US'))
                    )
                        *
                     FROM {db_schema}.npi_address
                     WHERE checksum = :checksum
                       AND npi = :npi
                       {address_type_predicate}
                       AND {db_schema}.addr_key_v1(first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US')) IS NOT NULL
                     ORDER BY
                        {db_schema}.addr_key_v1(first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US')),
                        (place_id IS NOT NULL) DESC,
                        date_added DESC NULLS LAST,
                        npi
                  ) source
                ON CONFLICT (address_key) DO UPDATE SET
                    formatted_address = {db_schema}.{ADDRESS_FORMAT_FUNCTION}(
                        {db_schema}.{archive_table}.first_line,
                        {db_schema}.{archive_table}.second_line,
                        {db_schema}.{archive_table}.city_name,
                        {db_schema}.{archive_table}.state_name,
                        {db_schema}.{archive_table}.postal_code,
                        {db_schema}.{archive_table}.country_code
                    ),
                    formatted_address_version = EXCLUDED.formatted_address_version,
                    formatted_address_source = EXCLUDED.formatted_address_source,
                    lat = COALESCE({db_schema}.{archive_table}.lat, EXCLUDED.lat),
                    long = COALESCE({db_schema}.{archive_table}.long, EXCLUDED.long),
                    place_id = COALESCE({db_schema}.{archive_table}.place_id, EXCLUDED.place_id),
                    geo_source = COALESCE({db_schema}.{archive_table}.geo_source, EXCLUDED.geo_source),
                    geocode_source = COALESCE({db_schema}.{archive_table}.geocode_source, EXCLUDED.geocode_source),
                    geocode_quality = COALESCE({db_schema}.{archive_table}.geocode_quality, EXCLUDED.geocode_quality),
                    geocoded_at = COALESCE({db_schema}.{archive_table}.geocoded_at, EXCLUDED.geocoded_at),
                    source_bits = {db_schema}.{archive_table}.source_bits | 1,
                    strict_source_bits = {db_schema}.{archive_table}.strict_source_bits | 1,
                    last_seen_at = now();
                """,
                checksum=checksum,
                npi=npi_value,
                address_type=address_type,
                geo_source=geo_source,
                geocode_source=geocode_source,
                geocode_quality=geocode_quality,
                formatted_address_version=ADDRESS_FORMAT_VERSION,
                formatted_address_source=ADDRESS_FORMAT_SOURCE,
            )
            return
        archive_value_map = {
            column.key: getattr(address_record, column.key, None) for column in AddressArchive.__table__.columns
        }
        archive_value_map["formatted_address"] = render_formatted_address_v2(
            archive_value_map.get("first_line"),
            archive_value_map.get("second_line"),
            archive_value_map.get("city_name"),
            archive_value_map.get("state_name"),
            archive_value_map.get("postal_code"),
            archive_value_map.get("country_code"),
        )
        try:
            await (
                db.insert(AddressArchive)
                .values(archive_value_map)
                .on_conflict_do_update(
                    index_elements=AddressArchive.__my_index_elements__,
                    set_=archive_value_map,
                )
                .status()
            )
        except Exception as exc:
            logger.warning("Could not archive address checksum=%s: %s", checksum, exc)

    async def _update_address(address_by_field):
        """Geocode one address when it does not already have coordinates."""
        address_by_field["formatted_address"] = render_formatted_address_v2(
            address_by_field.get("first_line"),
            address_by_field.get("second_line"),
            address_by_field.get("city_name"),
            address_by_field.get("state_name"),
            address_by_field.get("postal_code"),
            address_by_field.get("country_code"),
        )
        if address_by_field.get("lat"):
            return address_by_field
        postal_code = address_by_field.get("postal_code")
        if postal_code is not None:
            postal_code = str(postal_code)
        if postal_code and len(postal_code) > 5:
            postal_code = f"{postal_code[0:5]}-{postal_code[5:]}"
        state_postal = " ".join(
            part
            for part in [
                str(address_by_field.get("state_name") or "").strip(),
                str(postal_code or "").strip(),
            ]
            if part
        )
        t_addr = ", ".join(
            part
            for part in [
                str(address_by_field.get("first_line") or "").strip(),
                str(address_by_field.get("second_line") or "").strip(),
                str(address_by_field.get("city_name") or "").strip(),
                state_postal,
            ]
            if part
        )
        t_addr = t_addr.replace(" , ", " ")

        for key in ("lat", "long", "formatted_address", "place_id"):
            address_by_field.setdefault(key, None)
        if should_force_address_update:
            address_by_field["long"] = None
            address_by_field["lat"] = None
            address_by_field["place_id"] = None

        if not address_by_field["lat"]:
            should_update_geo = False
            if request.app.config.get("NPI_API_UPDATE_GEOCODE") and not address_by_field["lat"]:
                should_update_geo = True

            if should_lookup_stored_geocode and (not address_by_field["lat"]) and (not should_force_address_update):
                async with provider_optional_read(request_session, logger):
                    stored_coordinates = await _archive_coordinates_for(address_by_field)
                    if stored_coordinates:
                        address_by_field["long"] = stored_coordinates.long
                        address_by_field["lat"] = stored_coordinates.lat
                        address_by_field["place_id"] = stored_coordinates.place_id
                        address_by_field["geo_source"] = getattr(stored_coordinates, "geo_source", None) or (
                            "google" if stored_coordinates.place_id else None
                        )

            if (
                should_lookup_stored_geocode or should_sync_geocode or should_force_address_update
            ) and not address_by_field["lat"]:
                async with provider_optional_read(request_session, logger):
                    openaddresses_coordinates = await _openaddresses_coordinates_for(address_by_field)
                    if openaddresses_coordinates:
                        address_by_field["long"] = openaddresses_coordinates.long
                        address_by_field["lat"] = openaddresses_coordinates.lat
                        address_by_field["place_id"] = openaddresses_coordinates.place_id
                        address_by_field["geo_source"] = openaddresses_coordinates.geo_source
                        address_by_field["geocode_source"] = openaddresses_coordinates.geocode_source
                        address_by_field["geocode_quality"] = openaddresses_coordinates.geocode_quality

            if (should_sync_geocode or should_force_address_update) and not address_by_field["lat"]:
                try:
                    geocoder_parameter_map = {
                        request.app.config.get("GEOCODE_MAPBOX_STYLE_KEY_PARAM"): random.choice(
                            json.loads(request.app.config.get("GEOCODE_MAPBOX_STYLE_KEY"))
                        )
                    }
                    encoded_params = ".json?".join(
                        (
                            urllib.parse.quote_plus(t_addr),
                            urllib.parse.urlencode(geocoder_parameter_map, doseq=True),
                        )
                    )
                    if qp := request.app.config.get("GEOCODE_MAPBOX_STYLE_ADDITIONAL_QUERY_PARAMS"):
                        encoded_params = "&".join(
                            (
                                encoded_params,
                                qp,
                            )
                        )
                    url = request.app.config.get("GEOCODE_MAPBOX_STYLE_URL") + encoded_params
                    resp = await download_it(url, local_timeout=5)
                    geo_data = json.loads(resp)
                    if geo_data.get("features", []):
                        address_by_field["long"] = geo_data["features"][0]["geometry"]["coordinates"][0]
                        address_by_field["lat"] = geo_data["features"][0]["geometry"]["coordinates"][1]
                        address_by_field["place_id"] = None
                        address_by_field["geo_source"] = "mapbox"
                except Exception as exc:
                    logger.debug("Mapbox geocoding failed for %s: %s", t_addr, exc)

            if (should_sync_geocode or should_force_address_update) and not address_by_field["lat"]:
                try:
                    geocoder_parameter_map = {
                        request.app.config.get("GEOCODE_GOOGLE_STYLE_ADDRESS_PARAM"): t_addr,
                        request.app.config.get("GEOCODE_GOOGLE_STYLE_KEY_PARAM"): request.app.config.get(
                            "GEOCODE_GOOGLE_STYLE_KEY"
                        ),
                    }
                    encoded_params = urllib.parse.urlencode(geocoder_parameter_map, doseq=True)
                    if qp := request.app.config.get("GEOCODE_GOOGLE_STYLE_ADDITIONAL_QUERY_PARAMS"):
                        encoded_params = "&".join(
                            (
                                encoded_params,
                                qp,
                            )
                        )
                    url = "?".join(
                        (
                            request.app.config.get("GEOCODE_GOOGLE_STYLE_URL"),
                            encoded_params,
                        )
                    )
                    resp = await download_it(url)
                    geo_data = json.loads(resp)
                    if geo_data.get("results", []):
                        address_by_field["long"] = geo_data["results"][0]["geometry"]["location"]["lng"]
                        address_by_field["lat"] = geo_data["results"][0]["geometry"]["location"]["lat"]
                        address_by_field["place_id"] = geo_data["results"][0]["place_id"]
                        address_by_field["geo_source"] = "google"
                except Exception as exc:
                    logger.warning("Google geocoding failed for %s: %s", t_addr, exc)

            if should_update_geo and address_by_field.get("lat") and network_scope is None and plan_release_id is None:
                request.app.add_task(
                    run_as_writer(
                        update_addr_coordinates,
                        address_by_field,
                        address_by_field["long"],
                        address_by_field["lat"],
                        address_by_field["place_id"],
                        address_by_field.get("geo_source"),
                        address_by_field.get("geocode_source"),
                        address_by_field.get("geocode_quality"),
                    )
                )

        return address_by_field

    async with provider_profile_read_snapshot(db, _runtime_db_schema(), include_detail=True) as request_session:
        await plan_member_read.require_plan_release_member(request_session, npi, plan_release_id)
        directory_editions = await _named_directory_editions(request_session, _runtime_db_schema())
        profile_record: dict[str, Any] | None = None
        if include_profile:
            from api.provider_profile_network_read import read_detail_directory_profile

            profile_record = await read_detail_directory_profile(
                request_session, npi, include_evidence=include_evidence
            )
        is_response_cache_enabled = bool(
            not should_force_address_update
            and _NPI_DETAIL_RESPONSE_CACHE_TTL_SECONDS > 0
            and _NPI_DETAIL_RESPONSE_CACHE_MAX_KEYS > 0
        )
        address_overlay_serving_identity: str | None = None
        canonical_publication_identity: str | None = None
        if is_response_cache_enabled:
            try:
                async with provider_read_savepoint(request_session):
                    canonical_publication_identity = await _npi_canonical_publication_identity(session=request_session)
                    address_overlay_serving_identity = (
                        directory_overlay_cache_identity(
                            await _provider_directory_address_overlay_serving_identity(session=request_session),
                            directory_editions,
                        )
                        if canonical_publication_identity is not None
                        else None
                    )
                is_response_cache_enabled = bool(canonical_publication_identity and address_overlay_serving_identity)
            except sanic.exceptions.ServiceUnavailable:
                raise
            except Exception as exc:
                is_response_cache_enabled = False
                logger.debug(
                    "NPI response cache identity fetch failed for npi=%s; bypassing response cache: %s",
                    npi,
                    exc,
                )
        cache_key = _npi_detail_cache_key(
            _NpiDetailCacheIdentity(
                npi=npi,
                view=provider_enrichment_view,
                include_chain=include_chain_enrichment,
                extra_info=include_extra_info,
                sync_geocode=should_sync_geocode,
                lookup_stored_geocode=should_lookup_stored_geocode,
                include_sources=include_sources,
                include_evidence=include_evidence,
                include_profile=include_profile,
                profile_generation=(
                    str(profile_record["profile"].get("generation_id"))
                    if profile_record and isinstance(profile_record.get("profile"), Mapping)
                    else None
                ),
                profile_serving_identity=(
                    str(profile_record.get("_serving_identity"))
                    if profile_record and profile_record.get("_serving_identity")
                    else None
                ),
                address_overlay_serving_identity=address_overlay_serving_identity,
                canonical_publication_identity=canonical_publication_identity,
                address_limit=address_limit,
                address_offset=address_offset,
                include_address_total=include_address_total,
                address_key=address_key,
                address_site_key=address_site_key,
                address_grouping=address_grouping,
            )
        )
        if minimum:
            cache_key += f":min_address_sources={minimum}"
        if score_explicit:
            cache_key += f":min_address_score={min_score}"
        if is_strict_score:
            cache_key += ":strict_address_score=1"
        if is_response_cache_enabled:
            cached_body = _npi_detail_response_cache_get(cache_key)
            if cached_body is not None:
                return plan_member_read.detail_cache_hit_response(cached_body, plan_release_id)
        detail_build_map: dict[str, Any] = {
            # Bounded requests assemble provider identity without full address rows.
            # A lightweight complete candidate query ranks the combined set below,
            # then a second bounded query hydrates only the selected base rows.
            "address_limit": 0,
            "include_address_total": False,
            "address_key": address_key,
        }
        if request_session is not None:
            detail_build_map["session"] = request_session
        if include_sources or include_evidence:
            detail_build_map["include_sources"] = include_sources
            detail_build_map["include_evidence"] = include_evidence
        provider_detail_by_field = await _build_npi_details(npi, **detail_build_map)
        has_provider_detail = bool(provider_detail_by_field)

        if not has_provider_detail:
            provider_detail_by_field = {"npi": npi}
            if profile_record:
                provider_detail_by_field["provider_directory_profile"] = profile_record["profile"]
            if include_evidence and profile_record and profile_record.get("evidence") is not None:
                provider_detail_by_field["provider_directory_profile_evidence"] = profile_record["evidence"]

        provider_detail_by_field.pop("address_total", None)

        overlay_addresses = (
            []
            if network_scope is not None or minimum
            else await _fetch_provider_directory_address_overlay(
                npi,
                address_key=address_key,
                address_site_key=address_site_key,
                session=request_session,
            )
        )
        initial_base_addresses = list(provider_detail_by_field.get("address_list") or [])
        base_candidates = list(
            await _fetch_npi_location_candidates(
                npi,
                address_key=address_key,
                address_site_key=address_site_key,
                session=request_session,
                **({"min_address_sources": minimum} if minimum else {}),
            )
        )
        promoted_exact_winner: dict[str, Any] | None = None
        if not base_candidates:
            base_candidates, promoted_exact_winner = await office_promotion.resolve_exact_promoted_detail(
                npi,
                address_key,
                eligibility_and_score=(
                    address_grouping == ADDRESS_GROUPING_FLAT and not minimum,
                    min_score,
                    score_explicit,
                ),
                session=request_session,
                scope=network_scope,
                fetch_site_candidates=lambda site_key: _fetch_npi_location_candidates(
                    npi, address_site_key=site_key, session=request_session
                ),
                dedupe_and_rank=lambda candidates: _rank_provider_locations(_dedupe_addresses_by_key(candidates)),
                apply_statuses=lambda rows: _apply_location_statuses(
                    rows, session=request_session, use_request_session=True
                ),
            )
        # A compatibility builder may retain direct rows despite its empty address
        # window. Keep that evidence without replacing the complete candidate set.
        base_candidates.extend(initial_base_addresses)
        if minimum:
            base_candidates = [
                address
                for address in base_candidates
                if type(address.get("source_count")) is int and address["source_count"] >= minimum
            ]
        await _apply_location_statuses(
            base_candidates,
            session=request_session,
            use_request_session=True,
        )
        addresses = base_candidates + (overlay_addresses if network_scope is None else [])
        if address_key is not None and promoted_exact_winner is None:
            addresses = [
                address
                for address in addresses
                if isinstance(address, Mapping) and str(address.get("address_key") or "").lower() == address_key
            ]
        if address_site_key is not None:
            addresses = [
                address
                for address in addresses
                if isinstance(address, Mapping) and _is_address_site_key_match(address, address_site_key)
            ]
        if not include_extra_info:
            addresses = [address for address in addresses if _is_public_street_level_address(address)]
        addresses = _rank_provider_locations(_dedupe_addresses_by_key(addresses))
        pre_score_addresses = addresses
        had_pre_score_addresses = bool(addresses)
        addresses, score_fallback_floor = apply_detail_score_filter(
            addresses, min_score, explicit=score_explicit, strict=is_strict_score
        )
        po_detail_flags = (
            address_grouping == ADDRESS_GROUPING_FLAT and address_key is None and address_site_key is None,
            min_score,
            score_explicit,
            minimum,
            score_fallback_floor,
        )
        addresses, score_fallback_floor = po_npi.finalize_detail_locations(
            addresses, pre_score_addresses, network_scope, npi, detail_flags=po_detail_flags
        )
        addresses = await office_promotion.promote_detail_addresses(
            npi,
            addresses,
            exact_target=(address_key, promoted_exact_winner),
            can_promote_flat=address_grouping == ADDRESS_GROUPING_FLAT
            and address_key is None
            and address_site_key is None
            and not minimum,
            session=request_session,
            scope=network_scope,
            min_score=score_fallback_floor if score_fallback_floor is not None else min_score,
            callbacks=(
                lambda candidates: _rank_provider_locations(_dedupe_addresses_by_key(candidates)),
                lambda rows: _apply_location_statuses(rows, session=request_session, use_request_session=True),
            ),
        )
        has_authorized_address = had_pre_score_addresses and bool(min_score) and not addresses
        if (
            minimum
            and not addresses
            and not has_authorized_address
            and (
                network_scope is not None
                and network_scope.network_ids is not None
                or not (has_provider_detail or profile_record)
            )
        ):
            has_authorized_address = any(
                include_extra_info or _is_public_street_level_address(address)
                for address in await _fetch_npi_location_candidates(
                    npi,
                    address_key=address_key,
                    address_site_key=address_site_key,
                    session=request_session,
                )
            )
        if not addresses and not has_authorized_address:
            has_authorized_address = await po_npi.is_authorized_zero_address_po(
                network_scope,
                npi,
                request_session,
                is_profile_present=bool(has_provider_detail or profile_record),
                address_key=address_key,
                address_site_key=address_site_key,
            )
        if (
            not addresses
            and (network_scope and network_scope.network_ids is not None or not (has_provider_detail or profile_record))
            and not has_authorized_address
        ):
            raise sanic.exceptions.NotFound
        address_total = len(addresses)
        selected_group_specs: list[dict[str, Any]] = []
        if address_grouping == ADDRESS_GROUPING_PREMISE:
            all_group_specs = _group_provider_locations_by_premise(addresses)
            selected_group_specs = all_group_specs[address_offset : address_offset + address_limit]
            selected_candidates = [
                member
                for group_spec in selected_group_specs
                for member in group_spec["members"][:NPI_DETAIL_ADDRESS_GROUP_MEMBER_LIMIT]
            ]
        else:
            all_group_specs = []
            selected_candidates = addresses
            if address_limit is not None:
                selected_candidates = selected_candidates[address_offset : address_offset + address_limit]
        page_merged_keys, page_promoted_members, page_promoted_locations = (
            office_promotion.record_detail_office_bindings(
                selected_candidates, provider_npi=npi, is_flat=address_grouping == ADDRESS_GROUPING_FLAT
            )
        )
        addresses = await _hydrate_selected_provider_locations(
            npi,
            selected_candidates,
            already_hydrated=False,
            include_sources=include_sources,
            include_evidence=include_evidence,
            address_key=None if promoted_exact_winner is not None else address_key,
            session=request_session,
        )
        if addresses and (include_sources or include_evidence):
            await _attach_selected_address_source_details(
                addresses,
                include_sources=include_sources,
                include_role_evidence=include_evidence,
                session=request_session,
            )
        fetch_provider_enrichment = (
            _fetch_provider_enrichment_summary_detail
            if provider_enrichment_view == "summary"
            else _fetch_provider_enrichment_detail
        )
        provider_enrichment_payload: Optional[dict[str, Any]] = None
        try:
            async with provider_read_savepoint(request_session):
                other_names = await _fetch_other_names(npi, session=request_session)
                provider_enrichment_payload = await fetch_provider_enrichment(
                    npi,
                    include_chain=include_chain_enrichment,
                    session=request_session,
                )
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as exc:
            logger.debug("Provider enrichment detail fetch failed for npi=%s: %s", npi, exc)
            try:
                async with provider_read_savepoint(request_session):
                    other_names = await _fetch_other_names(npi, session=request_session)
            except sanic.exceptions.ServiceUnavailable:
                raise
            except Exception:
                other_names = []
            provider_enrichment_payload = None
    # A direct-detail bridge can still own the Reader after this nested scope exits.
    request_session = request_session if has_reader_session(db) else None
    update_address_tasks = [_update_address(address) for address in addresses if address]
    updated_addresses = list(await gather_reader_calls(db, *update_address_tasks)) if update_address_tasks else []
    if address_grouping == ADDRESS_GROUPING_PREMISE:
        provider_detail_by_field.pop("address_list", None)
        provider_detail_by_field.pop("address_pagination", None)
        response_groups: list[dict[str, Any]] = []
        member_cursor = 0
        for group_spec in selected_group_specs:
            member_total = len(group_spec["members"])
            member_returned = min(
                member_total,
                NPI_DETAIL_ADDRESS_GROUP_MEMBER_LIMIT,
            )
            group_members = [
                _finalize_public_provider_address(
                    dict(address),
                    include_sources=include_sources,
                    include_evidence=include_evidence,
                    suppress_conflicting_site_key=True,
                )
                for address in updated_addresses[member_cursor : member_cursor + member_returned]
                if isinstance(address, dict)
            ]
            member_cursor += member_returned
            response_groups.append(
                {
                    "group_key": group_spec["group_key"],
                    "grouping_basis": group_spec["grouping_basis"],
                    "address_site_key": group_spec["address_site_key"],
                    "address_site_key_status": group_spec["address_site_key_status"],
                    "members": group_members,
                    "member_pagination": _member_pagination(
                        member_total,
                        len(group_members),
                    ),
                }
            )
        provider_detail_by_field["address_grouping"] = ADDRESS_GROUPING_PREMISE
        provider_detail_by_field["address_groups"] = response_groups
        provider_detail_by_field["address_group_pagination"] = _address_group_pagination(
            limit=address_limit,
            offset=address_offset,
            returned=len(response_groups),
            total=len(all_group_specs),
        )
    else:
        provider_detail_by_field["address_list"] = [
            _finalize_public_provider_address(
                dict(address),
                include_sources=include_sources,
                include_evidence=include_evidence,
            )
            for address in updated_addresses
            if isinstance(address, dict)
        ]
        # Never silently truncate: describe the combined, deduplicated result set.
        returned = len(provider_detail_by_field["address_list"])
        effective_offset = address_offset if address_limit is not None else 0
        provider_detail_by_field["address_pagination"] = {
            "limit": address_limit,
            "offset": effective_offset,
            "returned": returned,
            "total": address_total if include_address_total else None,
            "has_more": bool(address_limit is not None and effective_offset + returned < address_total),
        }

    provider_detail_by_field["other_name_list"] = other_names

    existing_dba_names = [name for name in (provider_detail_by_field.get("do_business_as") or []) if name]
    if existing_dba_names:
        provider_detail_by_field["do_business_as"] = list(dict.fromkeys(existing_dba_names))
    else:
        candidates = [
            entry.get("other_provider_identifier")
            for entry in other_names
            if entry.get("other_provider_identifier_type_code") == "3" and entry.get("other_provider_identifier")
        ]
        provider_detail_by_field["do_business_as"] = list(dict.fromkeys(candidates)) if candidates else []

    if provider_enrichment_payload is not None:
        provider_detail_by_field["provider_enrichment"] = provider_enrichment_payload
    else:
        provider_detail_by_field["provider_enrichment"] = {
            "summary": None,
        }
        if provider_enrichment_view == "full":
            provider_detail_by_field["provider_enrichment"]["enrollments"] = {
                "ffs_public": [],
                "hospital": [],
                "hha": [],
                "hospice": [],
                "fqhc": [],
                "rhc": [],
                "snf": [],
            }
        else:
            provider_detail_by_field["provider_enrichment"]["ffs_visibility"] = {
                "show_mode": "chain" if include_chain_enrichment else "default",
                "chain_hidden": False,
                "chain_enrollment_count": 0,
                "chain_enrollment_ids": [],
            }

    if include_profile and profile_record:
        provider_detail_by_field["provider_directory_profile"] = profile_record["profile"]
        if include_evidence and profile_record.get("evidence") is not None:
            provider_detail_by_field["provider_directory_profile_evidence"] = profile_record["evidence"]

    if minimum:
        provider_detail_by_field = _without_uncounted_postal_addresses(provider_detail_by_field)
    apply_score_fallback_meta(provider_detail_by_field, score_fallback_floor)
    _redact_internal_address_fields(provider_detail_by_field, derive_scores=False)
    response_body = json.dumps(provider_detail_by_field, default=str, separators=(",", ":")).encode("utf-8")
    if is_response_cache_enabled and _is_npi_detail_response_cacheable(
        provider_detail_by_field,
        force_address_update=should_force_address_update,
        sync_geocode=should_sync_geocode,
    ):
        _npi_detail_response_cache_set(
            cache_key,
            response_body,
            page_merged_keys,
            promoted_members=page_promoted_members,
            promoted_locations=page_promoted_locations,
        )
    return plan_member_read.detail_cache_hit_response(
        response_body, plan_release_id, is_fallback_applied=bool(score_fallback_floor)
    )


NPI_LOCATION_CANDIDATE_COLUMNS = (
    "checksum",
    "entity_type",
    "npi",
    "inferred_npi",
    "type",
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "state_code",
    "postal_code",
    "country_code",
    "telephone_number",
    "phone_number",
    "formatted_address",
    "location_key",
    "row_origin",
    "address_key",
    "premise_key",
    "building_key",
    "address_precision",
    "lat",
    "long",
    "source_count",
    "confidence_score",
    "confidence_tier",
    "global_logit",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "is_hospital_facility",
    "min_payer_npi_location_count",
    "independent_source_count",
    "multi_source_confirmed",
    "address_sources",
    "source_record_ids",
    "updated_at",
    "last_seen_at",
    "date_added",
)


async def _fetch_npi_location_candidates_map(
    npis: Sequence[int],
    *,
    address_key: str | None = None,
    address_site_key: str | None = None,
    session: Any = None,
    min_address_sources: int = 0,
    min_address_score: int = 0,
    min_address_score_explicit: bool = False,
) -> dict[int, list[dict[str, Any]]]:
    """Read ranking fields for many providers in one address query."""
    return await po_npi.fetch_location_candidates_map(
        npis,
        {
            "address_key": address_key,
            "address_site_key": address_site_key,
            "session": session,
            "min_address_sources": min_address_sources,
            "min_address_score": min_address_score,
            "min_address_score_explicit": min_address_score_explicit,
        },
    )


async def _fetch_npi_location_candidates(
    npi: int,
    *,
    address_key: str | None = None,
    address_site_key: str | None = None,
    session: Any = None,
    min_address_sources: int = 0,
) -> list[dict[str, Any]]:
    """Read only the fields needed to rank one provider's locations."""
    return (
        await _fetch_npi_location_candidates_map(
            [npi],
            address_key=address_key,
            address_site_key=address_site_key,
            session=session,
            **({"min_address_sources": min_address_sources} if min_address_sources else {}),
        )
    ).get(int(npi), [])


_address_identity_filter = po_npi.address_identity_filter


def _hydrate_address_query_rows(
    query_result: Any,
    selected_columns: Sequence[Any],
    npi: int,
    selected_identity_set: set[str],
    *,
    preserve_entity_type: bool = False,
) -> list[dict[str, Any]]:
    return _hydrate_address_query_rows_map(
        query_result,
        selected_columns,
        selected_identity_set,
        preserve_entity_type=preserve_entity_type,
    ).get(int(npi), [])


def _hydrate_address_query_rows_map(
    query_result: Any,
    selected_columns: Sequence[Any],
    selected_identity_set: set[str],
    *,
    preserve_entity_type: bool = False,
) -> dict[int, list[dict[str, Any]]]:
    """Group hydrated address rows by their resolved provider NPI."""
    return _hydrate_address_query_rows_map_helper(
        query_result,
        selected_columns,
        selected_identity_set,
        attach_site_key=_attach_public_address_site_key,
        add_contact_fields=_add_canonical_contact_fields_to_address,
        preserve_entity_type=preserve_entity_type,
    )


async def _hydrate_selected_provider_locations(
    npi: int,
    selected_locations: Sequence[Mapping[str, Any]],
    *,
    already_hydrated: bool,
    include_sources: bool,
    include_evidence: bool,
    address_key: str | None,
    session: Any,
) -> list[dict[str, Any]]:
    """Hydrate only the base rows represented by a bounded location page."""
    if already_hydrated:
        return [dict(location_map) for location_map in selected_locations]
    identity_list = _selected_base_identity_list(selected_locations)
    hydrated_locations: list[dict[str, Any]] = []
    if identity_list:
        hydrated_locations = await _fetch_npi_address_rows(
            npi,
            include_sources=include_sources,
            include_evidence=include_evidence,
            address_key=address_key,
            address_row_identities=identity_list,
            session=session,
        )
    try:
        return _merge_hydrated_location_candidates(
            selected_locations,
            hydrated_locations,
        )
    except CollapsedAliasHydrationError as exc:
        raise sanic.exceptions.ServiceUnavailable("collapsed address hydration is unavailable") from exc


async def _fetch_npi_address_rows_map(
    npis: Sequence[int],
    *,
    include_sources: bool = False,
    include_evidence: bool = False,
    address_key: str | None = None,
    address_row_identities: Sequence[str] | None = None,
    session: Any = None,
) -> dict[int, list[dict[str, Any]]]:
    """Hydrate selected address rows for many NPIs in one query."""
    return await po_npi.fetch_address_rows_map(
        npis,
        {
            "include_sources": include_sources,
            "include_evidence": include_evidence,
            "address_key": address_key,
            "address_row_identities": address_row_identities,
            "session": session,
        },
    )


async def _fetch_npi_address_rows(
    npi: int,
    *,
    include_sources: bool = False,
    include_evidence: bool = False,
    address_key: str | None = None,
    address_row_identities: Sequence[str] | None = None,
    session: Any = None,
) -> list[dict[str, Any]]:
    """Hydrate address rows without requiring a matching NPIData identity row."""
    return (
        await _fetch_npi_address_rows_map(
            [npi],
            include_sources=include_sources,
            include_evidence=include_evidence,
            address_key=address_key,
            address_row_identities=address_row_identities,
            session=session,
        )
    ).get(int(npi), [])


def _npi_detail_from_result_row(
    result_row: Sequence[Any],
    *,
    include_address_rows: bool,
    address_total: int | None = None,
) -> dict[str, Any]:
    """Convert the shared NPI/taxonomy projection into its public shape."""
    provider_detail_map: dict[str, Any] = {
        "taxonomy_list": [],
        "taxonomy_group_list": [],
        "address_list": [],
    }
    index = 0
    for column in _npi_serving_columns():
        column_value = result_row[index]
        index += 1
        if column.key == "do_business_as_text" or column.key in PUBLIC_NPI_EXCLUDED_COLUMNS:
            continue
        provider_detail_map[column.key] = column_value
    if result_row[index]:
        provider_detail_map["taxonomy_list"].extend(_public_nested_taxonomy_rows(result_row[index]))
    index += 1
    if result_row[index]:
        provider_detail_map["taxonomy_group_list"].extend(_public_nested_taxonomy_rows(result_row[index]))
    index += 1
    if include_address_rows and index < len(result_row) and result_row[index]:
        provider_detail_map["address_list"] = result_row[index]
    if address_total is not None:
        provider_detail_map["address_total"] = address_total
    provider_detail_map["do_business_as"] = provider_detail_map.get("do_business_as") or []
    return provider_detail_map


async def _build_npi_identity_details_map(
    npis: Sequence[int],
    *,
    session: Any = None,
) -> dict[int, dict[str, Any]]:
    """Fetch provider identity and taxonomy aggregates for many NPIs at once."""
    unique_npis = sorted({int(npi) for npi in npis})
    if not unique_npis:
        return {}
    npi_data_table = NPIData.__table__
    npis_param = bindparam("npis", value=unique_npis, type_=postgresql.ARRAY(BigInteger))
    taxonomy_aggregate = _npi_taxonomy_batch_aggregate(
        NPIDataTaxonomy,
        unique_npis,
        "batch_taxonomy_aggregate",
        npis_param=npis_param,
    )
    taxonomy_group_aggregate = _npi_taxonomy_batch_aggregate(
        NPIDataTaxonomyGroup,
        unique_npis,
        "batch_taxonomy_group_aggregate",
        npis_param=npis_param,
    )
    join_clause = npi_data_table.outerjoin(
        taxonomy_aggregate,
        npi_data_table.c.npi == taxonomy_aggregate.c.npi,
    ).outerjoin(
        taxonomy_group_aggregate,
        npi_data_table.c.npi == taxonomy_group_aggregate.c.npi,
    )
    query = (
        db.select(
            *_npi_serving_columns(),
            taxonomy_aggregate.c.rows,
            taxonomy_group_aggregate.c.rows,
        )
        .select_from(join_clause)
        .where(npi_data_table.c.npi == any_(npis_param))
        .order_by(npi_data_table.c.npi)
    )
    if session is not None:
        query_result = await session.execute(query._stmt)
        detail_rows = query_result.all()
    else:
        detail_rows = await query.all()
    return {
        int(detail_row[0]): _npi_detail_from_result_row(
            detail_row,
            include_address_rows=False,
        )
        for detail_row in detail_rows
    }


def _npi_detail_allowed_address_columns(
    address_model: Any,
    *,
    include_sources: bool,
    include_evidence: bool,
    include_location_key: bool,
) -> set[str]:
    allowed_address_columns = set(_model_table_columns(NPIAddress))
    if address_model is EntityAddressUnified:
        allowed_address_columns.add("premise_key")
        allowed_address_columns.update(PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS)
        allowed_address_columns.add("source_record_ids")
    if include_sources or include_evidence:
        allowed_address_columns.update(PUBLIC_ADDRESS_SOURCE_DEBUG_COLUMNS)
    if include_evidence:
        allowed_address_columns.update(PUBLIC_ADDRESS_EVIDENCE_DEBUG_COLUMNS)
    if include_location_key and address_model is EntityAddressUnified:
        allowed_address_columns.add("location_key")
    return allowed_address_columns


def _npi_detail_address_columns(
    address_table: Any,
    existing_address_columns: set[str],
    allowed_address_columns: set[str],
    filter_capabilities: Mapping[str, Any],
) -> list[Any]:
    procedures_available = bool(filter_capabilities.get("npi_procedures_array_available", True))
    medications_available = bool(filter_capabilities.get("npi_medications_array_available", True))
    address_columns: list[Any] = []
    for column in address_table.columns:
        if column.key in PUBLIC_ADDRESS_EXCLUDED_COLUMNS and column.key not in allowed_address_columns:
            continue
        if column.key not in allowed_address_columns:
            continue
        if column.key not in existing_address_columns:
            if column.key == "procedures_array":
                address_columns.append(literal_column("'{}'::INTEGER[]").label("procedures_array"))
            elif column.key == "medications_array":
                address_columns.append(literal_column("'{}'::INTEGER[]").label("medications_array"))
            continue
        if column.key == "procedures_array" and not procedures_available:
            address_columns.append(literal_column("'{}'::INTEGER[]").label("procedures_array"))
            continue
        if column.key == "medications_array" and not medications_available:
            address_columns.append(literal_column("'{}'::INTEGER[]").label("medications_array"))
            continue
        address_columns.append(address_table.c[column.key])
    return address_columns


async def _npi_detail_address_context(
    *,
    include_sources: bool,
    include_evidence: bool,
    include_location_key: bool,
    session: Any = None,
) -> tuple[Any, Any, list[Any]]:
    filter_capabilities = await _resolve_npi_filter_capabilities(session=session)
    address_model = await _address_serving_model(
        _public_address_serving_column_keys() - {"procedures_array", "medications_array"},
        session=session,
    )
    address_table = address_model.__table__
    existing_columns = await _table_columns(
        address_model.__tablename__,
        session=session,
    )
    if not existing_columns:
        existing_columns = _model_table_columns(address_model)
    allowed_columns = _npi_detail_allowed_address_columns(
        address_model,
        include_sources=include_sources,
        include_evidence=include_evidence,
        include_location_key=include_location_key,
    )
    return (
        address_model,
        address_table,
        _npi_detail_address_columns(
            address_table,
            existing_columns,
            allowed_columns,
            filter_capabilities,
        ),
    )


def _npi_detail_address_subquery(
    address_model: Any,
    address_table: Any,
    address_columns: Sequence[Any],
    address_filters: Sequence[Any],
    address_limit: int | None,
) -> Any:
    """Use the detail SQL builder while retaining the endpoint query boundary."""
    from api.provider_detail_sql import detail_address_subquery

    return detail_address_subquery(address_model, address_table, address_columns, address_filters, address_limit)


async def _count_npi_detail_addresses(
    address_model: Any,
    address_table: Any,
    address_filters: Sequence[Any],
    *,
    session: Any = None,
) -> int | None:
    count_npi_rows = select(address_table.c.type).where(*address_filters).offset(0).subquery("count_npi_address_rows")
    count_statement = (
        select(func.count())
        .select_from(count_npi_rows)
        .where(_provider_detail_address_type_clause(address_model, count_npi_rows))
    )
    if session is not None or current_network_address_scope() is not None:
        query_result = await _execute_stmt(count_statement, session=session)
        return int(query_result.scalar() or 0)
    try:
        return int(await db.scalar(count_statement) or 0)
    except Exception:
        return None


def _npi_detail_query(npi: int, address_subquery: Any) -> Any:
    npi_data_table = NPIData.__table__
    taxonomy_aggregate = _npi_detail_taxonomy_aggregate(
        NPIDataTaxonomy,
        npi,
        "taxonomy_aggregate",
    )
    taxonomy_group_aggregate = _npi_detail_taxonomy_aggregate(
        NPIDataTaxonomyGroup,
        npi,
        "taxonomy_group_aggregate",
    )
    select_columns = [
        *_npi_serving_columns(),
        taxonomy_aggregate.c.rows,
        taxonomy_group_aggregate.c.rows,
    ]
    join_clause = npi_data_table.outerjoin(
        taxonomy_aggregate,
        npi_data_table.c.npi == taxonomy_aggregate.c.npi,
    ).outerjoin(
        taxonomy_group_aggregate,
        npi_data_table.c.npi == taxonomy_group_aggregate.c.npi,
    )
    if hasattr(address_subquery, "c"):
        address_aggregate = (
            select(
                address_subquery.c.npi,
                func.json_agg(literal_column('distinct "address_list"')).label("rows"),
            )
            .select_from(address_subquery)
            .group_by(address_subquery.c.npi)
            .subquery("address_aggregate")
        )
        join_clause = join_clause.outerjoin(
            address_aggregate,
            npi_data_table.c.npi == address_aggregate.c.npi,
        )
        select_columns.append(address_aggregate.c.rows)
    else:
        select_columns.append(literal_column("NULL::json"))
    return db.select(*select_columns).select_from(join_clause).where(npi_data_table.c.npi == npi)


async def _build_npi_details(
    npi: int,
    *,
    include_sources: bool = False,
    include_evidence: bool = False,
    address_limit: int | None = None,
    include_address_total: bool = True,
    address_key: str | None = None,
    address_row_identities: Sequence[str] | None = None,
    session: Any = None,
) -> dict:
    """Assemble one provider identity, taxonomy, and address detail payload."""
    address_total: int | None = None
    should_skip_addresses = (
        address_limit == 0 and not include_address_total and address_key is None and address_row_identities is None
    )
    if should_skip_addresses:
        address_subquery = None
    else:
        address_model, address_table, address_columns = await _npi_detail_address_context(
            include_sources=include_sources,
            include_evidence=include_evidence,
            include_location_key=address_row_identities is not None,
            session=session,
        )
        detail_cols = _cached_unified_table_columns(session) if address_model is EntityAddressUnified else set()
        address_filters = _npi_detail_address_filters(
            address_model,
            address_table,
            npi,
            address_key,
            address_row_identities,
            has_inferred_npi=not detail_cols or "inferred_npi" in detail_cols,
        )
        if address_limit is not None and include_address_total:
            address_total = await _count_npi_detail_addresses(
                address_model, address_table, address_filters, session=session
            )
        address_subquery = _npi_detail_address_subquery(
            address_model, address_table, address_columns, address_filters, address_limit
        )
    query = _npi_detail_query(npi, address_subquery)
    if session is not None or current_network_address_scope() is not None:
        detail_rows = (await _execute_stmt(query._stmt, session=session)).all()
    else:
        detail_rows = await query.all()
    if not detail_rows:
        return {}
    return _npi_detail_from_result_row(detail_rows[0], include_address_rows=True, address_total=address_total)


async def _fetch_other_names_map(
    npis: Sequence[int],
    *,
    session: Any = None,
) -> dict[int, list[dict[str, Any]]]:
    """Fetch and deduplicate other-name rows for many NPIs."""
    unique_npis = sorted({int(npi) for npi in npis})
    if not unique_npis:
        return {}
    result = await _execute_stmt(
        select(NPIDataOtherIdentifier).where(any_bigint_filter(NPIDataOtherIdentifier.npi, unique_npis, "npis")),
        session=session,
    )
    rows_by_npi: dict[int, list[dict[str, Any]]] = defaultdict(list)
    seen_checksums_by_npi: dict[int, set[int]] = defaultdict(set)
    for row in result.scalars():
        payload = row.to_json_dict()
        row_npi = int(payload.pop("npi", None) or row.npi)
        checksum = payload.pop("checksum", None)
        if checksum in seen_checksums_by_npi[row_npi]:
            continue
        if checksum is not None:
            seen_checksums_by_npi[row_npi].add(checksum)
        rows_by_npi[row_npi].append(payload)
    return dict(rows_by_npi)


async def _fetch_other_names(npi: int, *, session: Any = None) -> list[dict[str, Any]]:
    return (await _fetch_other_names_map([npi], session=session)).get(int(npi), [])


PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE = "provider_directory_address_overlay"


async def _npi_canonical_publication_identity(*, session: Any = None) -> str | None:
    """Return the uncached receipt identity for the six current NPI tables."""
    return await npi_canonical_publication_identity(
        _execute_stmt,
        _runtime_db_schema(),
        logger,
        session=session,
    )


def _format_unified_address_count_identity(generation_row: Any) -> str | None:
    """Format a validated logical unified-address generation for count cache keys."""
    if generation_row is None:
        return None
    mapping = getattr(generation_row, "_mapping", generation_row)
    if isinstance(mapping, Mapping):
        raw_lineage = mapping.get("unified_lineage_id")
        raw_generation = mapping.get("unified_generation")
        raw_origin_lineage = mapping.get("unified_origin_lineage_id")
        raw_origin_generation = mapping.get("unified_origin_generation")
        raw_published_at = mapping.get("unified_published_at")
    else:
        raw_lineage = getattr(generation_row, "unified_lineage_id", None)
        raw_generation = getattr(generation_row, "unified_generation", None)
        raw_origin_lineage = getattr(generation_row, "unified_origin_lineage_id", None)
        raw_origin_generation = getattr(generation_row, "unified_origin_generation", None)
        raw_published_at = getattr(generation_row, "unified_published_at", None)
    if not isinstance(raw_lineage, str) or not raw_lineage.strip():
        return None
    if type(raw_generation) is not int or raw_generation < 0:
        return None
    local_identity = f"lin:{raw_lineage.strip()}:gen:{raw_generation}"
    origin_fields = (raw_origin_lineage, raw_origin_generation, raw_published_at)
    if all(field is None for field in origin_fields):
        # Generation 0 with NULL origin is the unsealed migration placeholder.
        return local_identity if raw_generation >= 1 else None
    if (
        not isinstance(raw_origin_lineage, str)
        or not raw_origin_lineage.strip()
        or type(raw_origin_generation) is not int
        or raw_origin_generation < 1
        or not isinstance(raw_published_at, str)
        or not raw_published_at.strip()
    ):
        return None
    return (
        f"{local_identity}:orig:{raw_origin_lineage.strip()}"
        f":ogen:{raw_origin_generation}:pub:{raw_published_at.strip()}"
    )


def _is_unified_generation_unavailable(unified_state_ref: str, active_session: Any) -> bool:
    """Return True when the active snapshot or reader pin recorded the generation table absent/denied."""
    from api.provider_profile_snapshot import snapshot_relation_available

    if snapshot_relation_available(unified_state_ref) is False:
        return True
    session_info = getattr(active_session, "info", None)
    pinned_relations = session_info.get("provider_profile_relations") if isinstance(session_info, Mapping) else None
    return (
        isinstance(pinned_relations, Mapping)
        and unified_state_ref in pinned_relations
        and not pinned_relations[unified_state_ref]
    )


async def _npi_count_cache_identity(address_model: Any, *, session=None) -> str | None:
    """Bind count caches to both canonical NPI and logical address-serving generations."""

    metadata_options = {"session": session} if session is not None else {}
    publication_identity = await _npi_canonical_publication_identity(**metadata_options)
    if publication_identity is None:
        return None
    if current_network_address_scope() is not None:
        return scoped_address_cache_key(f"{publication_identity}|canonical-network-count")
    if address_model is NPIAddress:
        return f"{publication_identity}|address:npi-publication"
    if address_model is not EntityAddressUnified:
        return None
    from db.connection import current_session

    schema_name = _runtime_db_schema()
    unified_state_ref = _schema_cache_key("entity_address_result_generation")
    active_session = session if session is not None else (current_session() if has_reader_session(db) else None)
    if _is_unified_generation_unavailable(unified_state_ref, active_session):
        return None
    savepoint_session = active_session if callable(getattr(active_session, "begin_nested", None)) else None
    try:
        async with provider_read_savepoint(savepoint_session):
            generation_query = await _execute_stmt(
                text(
                    "SELECT "
                    "unified_state.local_lineage_id::text AS unified_lineage_id, "
                    "unified_state.local_generation AS unified_generation, "
                    "unified_state.origin_lineage_id::text AS unified_origin_lineage_id, "
                    "unified_state.origin_generation AS unified_origin_generation, "
                    "to_char(unified_state.published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') "
                    "AS unified_published_at "
                    f'FROM "{schema_name}"."entity_address_result_generation" AS unified_state '
                    "WHERE unified_state.singleton IS TRUE;"
                ),
                session=session,
            )
            generation_row = generation_query.first()
    except sanic.exceptions.ServiceUnavailable, TimeoutError:
        raise
    except Exception as exc:
        if isinstance(exc, DBAPIError) and _is_statement_timeout(exc):
            raise
        if savepoint_session is None and _NPI_COUNT_READ_SCOPE.get() is not None:
            raise
        return None
    unified_identity = _format_unified_address_count_identity(generation_row)
    if unified_identity is None:
        return None
    return f"{publication_identity}|address:unified:{unified_identity}"


async def _provider_directory_address_overlay_serving_identity(*, session: Any = None) -> str | None:
    """Return logical publication identities for both address-serving families used by caches."""
    from api.provider_directory_overlay_identity import read_address_overlay_serving_identity
    from api.provider_profile_snapshot import snapshot_relation_available

    return await read_address_overlay_serving_identity(
        execute_stmt=_execute_stmt,
        schema_cache_key=_schema_cache_key,
        overlay_artifact_name=PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        overlay_available=snapshot_relation_available(_schema_cache_key(PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)),
        unified_available=snapshot_relation_available(_schema_cache_key(EntityAddressUnified.__tablename__)),
        overlay_state_available=snapshot_relation_available(_schema_cache_key("address_alias_artifact_state_v1")),
        session=session,
    )


def _overlay_coordinate_sql(overlay_columns: set[str]) -> tuple[str, str, str]:
    lat_select = "lat" if "lat" in overlay_columns else "NULL::numeric AS lat"
    long_select = "long" if "long" in overlay_columns else "NULL::numeric AS long"
    coordinate_group_by = ", lat, long" if {"lat", "long"}.issubset(overlay_columns) else ""
    return lat_select, long_select, coordinate_group_by


def _overlay_formatted_address_sql(overlay_columns: set[str]) -> str:
    """Select a persisted overlay label without doing request-time rendering."""
    if "formatted_address" not in overlay_columns:
        return "NULL::varchar AS formatted_address"
    return "MAX(NULLIF(BTRIM(formatted_address), ''))::varchar AS formatted_address"


def _overlay_premise_key_sql(
    overlay_columns: set[str],
) -> tuple[str, str, str]:
    """Return select, predicate, and grouping SQL for stored premise keys."""
    if "premise_key" not in overlay_columns:
        return (
            "NULL::uuid AS premise_key",
            "AND CAST(:address_site_key AS uuid) IS NULL",
            "",
        )
    return (
        "premise_key",
        """AND (
                   CAST(:address_site_key AS uuid) IS NULL
                   OR overlay.premise_key = CAST(:address_site_key AS uuid)
               )""",
        ", premise_key",
    )


def _overlay_location_status_sql() -> str:
    """Return the current-resource location-status aggregate."""
    return _provider_directory_location_status_sql(
        "overlay.payload_json",
        resource_type_sql="overlay.resource_type",
    )


async def _should_exclude_superseded_overlay_datasets(*, session: Any = None) -> bool:
    """Fence live overlay rows behind the unified address watermark when serving unified rows."""
    if not _is_unified_address_serving_requested():
        return False
    if not await _is_table_available(EntityAddressUnified.__tablename__, session=session):
        return False
    if not await _is_table_available("entity_address_result_generation", session=session):
        return False
    generation_columns = await _table_columns("entity_address_result_generation", session=session)
    return {"singleton", "published_at"} <= generation_columns


def _provider_directory_overlay_query_sql(
    overlay_columns: set[str],
    editions=(),
    *,
    exclude_superseded_by_unified: bool = False,
    has_member_record_ids: bool | None = None,
) -> str:
    """Build the current-resource provider-directory address overlay query."""
    lat_select, long_select, coordinate_group_by = _overlay_coordinate_sql(overlay_columns)
    premise_select, premise_filter, premise_group_by = _overlay_premise_key_sql(overlay_columns)
    schema = _runtime_db_schema()
    return build_provider_directory_overlay_query_sql(
        OverlayQuerySpec(
            schema=schema,
            overlay_table_sql=_schema_cache_key(PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
            editions=editions,
            premise_select=premise_select,
            premise_filter=premise_filter,
            premise_group_by=premise_group_by,
            lat_select=lat_select,
            long_select=long_select,
            coordinate_group_by=coordinate_group_by,
            formatted_address_select=_overlay_formatted_address_sql(overlay_columns),
            unified_watermark_filter=_overlay_unified_watermark_filter_sql(
                schema,
                exclude_superseded_by_unified=exclude_superseded_by_unified,
            ),
        ),
        overlay_columns,
        has_member_record_ids=has_member_record_ids,
    )


async def _expand_overlay_member_record_ids(addresses: Sequence[Any], *, session: Any = None) -> None:
    """Expand collapsed representative source_record_ids to current-dataset members."""
    await expand_overlay_members_for_request(
        addresses,
        execute_stmt=_execute_stmt,
        resolve_editions=_named_directory_editions,
        prune_editions=prune_editions_for_fhir_ids,
        overlay_cache_key=_schema_cache_key(PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
        schema=_runtime_db_schema(),
        session=session,
    )


def _provider_directory_location_status_sql(payload_sql: str, *, resource_type_sql: str) -> str:
    return directory_location_status_sql(payload_sql, resource_type_sql=resource_type_sql)


async def _fetch_provider_directory_address_overlay_map(
    npis: Sequence[int], *, address_key: str | None = None, address_site_key: str | None = None, session: Any = None
) -> dict[int, list[dict[str, Any]]]:
    """Fetch current FHIR address evidence for many NPIs in one query."""
    unique_npis = sorted({int(npi) for npi in npis})
    if not unique_npis or not await _is_table_available(PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, session=session):
        return {}
    if not all(
        [await _is_table_available(table_name, session=session) for table_name in PROVIDER_DIRECTORY_VISIBILITY_TABLES]
    ):
        return {}
    overlay_columns = await _table_columns(PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, session=session)
    exclude_superseded_by_unified = await _should_exclude_superseded_overlay_datasets(session=session)
    schema = _runtime_db_schema()
    editions = await _named_directory_editions(session, schema) if session is not None else ()
    editions = await prune_editions_for_overlay_npis(
        _execute_stmt,
        _schema_cache_key(PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
        editions,
        unique_npis,
        session=session,
        unified_schema=schema if exclude_superseded_by_unified else None,
    )
    if editions is None:
        return {}
    overlay_cache_key = _schema_cache_key(PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    overlay_result = await execute_overlay_query_with_fallback(
        execute_stmt=_execute_stmt,
        build_overlay_sql=lambda *, has_member_record_ids=True: _provider_directory_overlay_query_sql(
            overlay_columns,
            editions=editions,
            exclude_superseded_by_unified=exclude_superseded_by_unified,
            has_member_record_ids=has_member_record_ids,
        ),
        overlay_cache_key=overlay_cache_key,
        params_by_name={"npis": unique_npis, "address_key": address_key, "address_site_key": address_site_key},
        session=session,
    )
    return extract_overlay_rows_by_npi(
        overlay_result,
        unique_npis,
        uhc_source_id=UHC_PROVIDER_FILE_SOURCE_ID,
        uhc_address_status=UHC_PROVIDER_FILE_ADDRESS_STATUS,
        extract_source_ids=_directory_source_ids,
    )


async def _fetch_provider_directory_address_overlay(
    npi: int,
    *,
    address_key: str | None = None,
    address_site_key: str | None = None,
    session: Any = None,
) -> list[dict[str, Any]]:
    """Fetch FHIR address evidence with endpoint-aware confirmation counts."""
    return (
        await _fetch_provider_directory_address_overlay_map(
            [npi],
            address_key=address_key,
            address_site_key=address_site_key,
            session=session,
        )
    ).get(int(npi), [])


def _location_status_query(
    schema: str,
    overlay_table_sql: str,
    editions=(),
    *,
    has_member_record_ids: bool = True,
    prune_source_ids: bool = False,
) -> Any:
    return location_status_query(
        schema,
        overlay_table_sql,
        editions,
        has_member_record_ids=has_member_record_ids,
        prune_source_ids=prune_source_ids,
    )


async def _fetch_location_status_by_record_id(
    source_record_ids: Sequence[Any],
    *,
    offices: Sequence[Any] = (),
    session: Any = None,
    use_request_session: bool = False,
    fail_closed: bool = False,
) -> dict[str, str]:
    """Resolve every role unless the caller only needs the supplied offices' final statuses."""
    normalized_record_ids = sorted(
        {
            str(record_id).strip()
            for record_id in source_record_ids
            if str(record_id or "").strip().startswith("provider_directory_fhir:practitioner_role:")
        }
    )
    if not normalized_record_ids:
        return {}
    try:
        overlay_table_sql = _schema_cache_key(PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
        runner = StatusQueryRunner(
            database=db,
            execute_stmt=_execute_stmt,
            resolve_editions=_named_directory_editions,
            prune_editions=prune_editions_for_record_ids,
            build_status_query=_location_status_query,
            read_snapshot=provider_directory_read_snapshot,
            read_savepoint=provider_read_savepoint,
        )
        return await fetch_location_statuses_with_fallback(
            runner,
            schema=_runtime_db_schema(),
            overlay_table_sql=overlay_table_sql,
            normalized_record_ids=normalized_record_ids,
            offices=offices,
            session=session,
            use_request_session=use_request_session,
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        if fail_closed:
            raise
        logger.debug("Provider location status lookup failed: %s", exc)
        return {}


def _location_status_from_source_records(
    source_record_ids: Any,
    status_by_record_id: Mapping[str, str],
) -> str:
    candidates = source_record_ids if isinstance(source_record_ids, (list, tuple, set)) else [source_record_ids]
    statuses = []
    for record_id in candidates:
        normalized_record_id = str(record_id or "").strip()
        if not normalized_record_id:
            continue
        status = str(status_by_record_id.get(normalized_record_id) or "unknown").strip().lower()
        statuses.append(status if status in {"active", "inactive"} else "unknown")
    if "active" in statuses:
        return "active"
    if statuses and all(status == "inactive" for status in statuses):
        return "inactive"
    return "unknown"


async def _apply_location_statuses(
    addresses: Sequence[Any],
    *,
    session: Any = None,
    use_request_session: bool = False,
    fail_closed: bool = False,
) -> None:
    """Attach conservative per-location status without overriding unknown evidence."""
    source_record_ids = [
        record_id
        for address in addresses
        if isinstance(address, dict)
        for record_id in _merge_unique_list_values(
            address.get("source_record_ids"),
            None,
        )
        if str(record_id or "").strip()
    ]
    can_group = (
        len(source_record_ids) >= MIN_BATCH_ROLES and not fail_closed and current_network_address_scope() is None
    )
    members_by_representative: dict[str, list[str]] = {}
    with collect_status_members(members_by_representative):
        status_by_record_id = (
            await _fetch_location_status_by_record_id(
                source_record_ids,
                session=session,
                use_request_session=use_request_session,
                fail_closed=fail_closed,
                **({"offices": addresses} if can_group else {}),
            )
            if source_record_ids
            else {}
        )
    for address in addresses:
        if not isinstance(address, dict):
            continue
        effective_record_ids = expand_record_id_list(address.get("source_record_ids"), members_by_representative)
        directory_status = _location_status_from_source_records(
            effective_record_ids,
            status_by_record_id,
        )
        raw_sources = address.get("address_sources") or []
        address_sources = raw_sources if isinstance(raw_sources, (list, tuple, set)) else [raw_sources]
        has_non_directory_source = any(
            str(source_id or "").strip().lower() not in {"", "provider_directory_fhir"} for source_id in address_sources
        )
        address["location_status"] = (
            "unknown"
            if directory_status == "inactive"
            and (has_non_directory_source or bool(address.get("_has_missing_collapsed_member")))
            else directory_status
        )


def _should_include_npi_all_total(args: object, count_only: bool) -> bool:
    if count_only:
        return True
    getter = getattr(args, "get", None)
    if not callable(getter) or getter("include_total") is not None:
        return True
    return not any(str(getter(key) or "").strip() for key in ("phone", "address_key", PUBLIC_ADDRESS_SITE_KEY, "npi"))

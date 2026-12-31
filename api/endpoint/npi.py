# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import asyncio as asyncio
import contextlib
import hashlib
import ipaddress
import json
import logging
import os
import random as random
import re
import time
import urllib.parse
import uuid
from collections import OrderedDict as OrderedDict
from collections import defaultdict as defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime
from textwrap import dedent
from types import SimpleNamespace as SimpleNamespace
from typing import Any, Optional

import sanic.exceptions
from sanic import Blueprint as Blueprint
from sanic import response as response
from sqlalchemy import BigInteger as BigInteger
from sqlalchemy import Integer as Integer
from sqlalchemy import String as String
from sqlalchemy import any_ as any_
from sqlalchemy import bindparam as bindparam
from sqlalchemy import func as func
from sqlalchemy import select as select
from sqlalchemy.dialects import postgresql as postgresql
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import literal_column as literal_column
from sqlalchemy.sql import text as text
from sqlalchemy.sql import tuple_ as tuple_

import api.plan_member_read as plan_member_read
import api.plan_scope_selection as plan_scope_selection
import api.provider_search_sql as provider_search_sql
from api import network_canonical_office_promotion as office_promotion
from api import network_provider_only_npi as po_npi
from api import provider_autocomplete_sql as provider_autocomplete_sql
from api import provider_detail_network_metadata
from api import provider_geo_claims_sql as _provider_geo_claims_sql_compat
from api import provider_geo_office as geo_office
from api.address_score_filter import address_score_filter as address_score_filter
from api.address_score_filter import address_score_filter_sql as address_score_filter_sql
from api.address_score_filter import apply_detail_score_filter as apply_detail_score_filter
from api.address_score_filter import apply_score_fallback_meta as apply_score_fallback_meta
from api.address_score_filter import is_strict_address_score as is_strict_address_score
from api.address_score_filter import parse_min_address_score_with_flag as parse_min_address_score_with_flag
from api.address_source_filter import address_source_filter as address_source_filter
from api.address_source_filter import address_source_filter_sql as address_source_filter_sql
from api.address_source_filter import filter_address_source_rows as filter_address_source_rows
from api.address_source_filter import parse_min_address_sources as parse_min_address_sources
from api.code_systems import EXTERNAL_PROCEDURE_CODE_SYSTEMS, INTERNAL_PROCEDURE_CODE_SYSTEM, INTERNAL_RX_CODE_SYSTEM
from api.custom_import_provider_sql import ProviderImportQuery as ProviderImportQuery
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
from api.endpoint.pagination import parse_pagination as parse_pagination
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
from api.network_address_scope import _model_table_columns as _model_table_columns
from api.network_address_scope import _npi_batch_address_filters as _npi_batch_address_filters
from api.network_address_scope import _provider_detail_address_type_clause as _provider_detail_address_type_clause
from api.network_address_scope import _request_selector as _request_selector
from api.network_address_scope import canonical_network_read as canonical_network_read
from api.network_address_scope import current_network_address_scope as current_network_address_scope
from api.network_address_scope import (
    has_scoped_geo_search_address_scores as has_scoped_geo_search_address_scores,
)
from api.network_address_scope import has_scoped_geo_search_source_count as has_scoped_geo_search_source_count
from api.network_address_scope import (
    has_scoped_geo_search_telehealth_only as has_scoped_geo_search_telehealth_only,
)
from api.network_address_scope import is_scoped_address_relation as is_scoped_address_relation
from api.network_address_scope import scoped_address_cache_key as scoped_address_cache_key
from api.network_address_scope import scoped_address_insurance_predicate as scoped_address_insurance_predicate
from api.network_address_scope import scoped_address_parameters as scoped_address_parameters
from api.network_address_scope import scoped_address_relation_sql as scoped_address_relation_sql
from api.network_address_scope import scoped_address_statement as scoped_address_statement
from api.network_address_scope import scoped_geo_search_capabilities as scoped_geo_search_capabilities
from api.network_address_scope import scoped_geo_search_relation_sql as scoped_geo_search_relation_sql
from api.network_provider_only_location_policy import PO_FALLBACK_ROW_FLAG
from api.network_read_execution import qualified_relation_sql
from api.npi_address_alias_hydration import group_provider_locations_by_premise as group_provider_locations_by_premise
from api.telehealth_filter import (
    apply_detail_telehealth_and_score_filter as apply_detail_telehealth_and_score_filter,
)
from api.telehealth_filter import is_telehealth_included as is_telehealth_included
from api.telehealth_filter import parse_include_telehealth_with_flag as parse_include_telehealth_with_flag
from api.telehealth_filter import reject_include_telehealth_param as reject_include_telehealth_param
from api.telehealth_filter import spatial_telehealth_exclusion_sql as spatial_telehealth_exclusion_sql
from api.telehealth_filter import telehealth_modality_sql as telehealth_modality_sql

_group_provider_locations_by_premise = group_provider_locations_by_premise
from api.npi_address_alias_hydration import premise_group_identity as _premise_group_identity_compat
from api.npi_address_alias_hydration import premise_group_pagination as premise_group_pagination

_address_group_pagination = premise_group_pagination
from api.npi_address_alias_hydration import premise_member_pagination as premise_member_pagination

_member_pagination = premise_member_pagination
from api.npi_address_score_helpers import ALIAS_IDENTITY_TARGETS_FIELD as ALIAS_IDENTITY_TARGETS_FIELD
from api.npi_address_score_helpers import ALIAS_ROW_IDENTITIES_FIELD as ALIAS_ROW_IDENTITIES_FIELD
from api.npi_address_score_helpers import HYDRATED_IDENTITY_SCALAR_FIELDS as HYDRATED_IDENTITY_SCALAR_FIELDS
from api.npi_address_score_helpers import PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY as PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY
from api.npi_address_score_helpers import PUBLIC_ADDRESS_SCORE_KEY as PUBLIC_ADDRESS_SCORE_KEY
from api.npi_address_score_helpers import PUBLIC_ADDRESS_SCORE_TIER_KEY as PUBLIC_ADDRESS_SCORE_TIER_KEY
from api.npi_address_score_helpers import PUBLIC_ADDRESS_SITE_KEY as PUBLIC_ADDRESS_SITE_KEY
from api.npi_address_score_helpers import UHC_PROVIDER_FILE_ADDRESS_STATUS as UHC_PROVIDER_FILE_ADDRESS_STATUS
from api.npi_address_score_helpers import UNIFIED_HYDRATION_EXTRA_COLUMNS as UNIFIED_HYDRATION_EXTRA_COLUMNS
from api.npi_address_score_helpers import CollapsedAliasHydrationError as CollapsedAliasHydrationError
from api.npi_address_score_helpers import _address_freshness_timestamp as _address_freshness_timestamp
from api.npi_address_score_helpers import _address_key_and_site_key as _address_key_and_site_key
from api.npi_address_score_helpers import _address_number as _address_number
from api.npi_address_score_helpers import _address_site_keys as _address_site_keys
from api.npi_address_score_helpers import _address_type_rank as _address_type_rank
from api.npi_address_score_helpers import (
    _append_nearby_score_and_ownership_filters as _append_nearby_score_and_ownership_filters,
)
from api.npi_address_score_helpers import _attach_public_address_score as _attach_public_address_score
from api.npi_address_score_helpers import _attach_unified_score_internals as _attach_unified_score_internals
from api.npi_address_score_helpers import _base_address_row_identity as _base_address_row_identity
from api.npi_address_score_helpers import _build_search_location_from_mapping as _build_search_location_from_mapping
from api.npi_address_score_helpers import _dedupe_keyed_addresses as _dedupe_keyed_addresses
from api.npi_address_score_helpers import _fill_address_scalars as _fill_address_scalars
from api.npi_address_score_helpers import _fill_hydrated_identity_scalars as _fill_hydrated_identity_scalars
from api.npi_address_score_helpers import _group_npi_location_candidates as _group_npi_location_candidates
from api.npi_address_score_helpers import _has_contact_value as _has_contact_value
from api.npi_address_score_helpers import _hydrate_address_query_rows_map as _hydrate_address_query_rows_map
from api.npi_address_score_helpers import _is_address_site_key_match as _is_address_site_key_match
from api.npi_address_score_helpers import _is_public_street_level_address as _is_public_street_level_address
from api.npi_address_score_helpers import _list_address_score_filter_sql as _list_address_score_filter_sql
from api.npi_address_score_helpers import _merge_hydrated_location_candidates as _merge_hydrated_location_candidates
from api.npi_address_score_helpers import _merge_unique_list_values as _merge_unique_list_values
from api.npi_address_score_helpers import _overlay_unified_watermark_filter_sql as _overlay_unified_watermark_filter_sql
from api.npi_address_score_helpers import _project_sitemap_provider_rows as _project_sitemap_provider_rows
from api.npi_address_score_helpers import _provider_directory_profile_json as _provider_directory_profile_json
from api.npi_address_score_helpers import _rank_provider_locations as _rank_provider_locations
from api.npi_address_score_helpers import _selected_base_identity_list as _selected_base_identity_list
from api.npi_address_score_helpers import _strip_public_address_debug_fields as _strip_public_address_debug_fields
from api.npi_address_score_helpers import _unified_list_candidate_projection as _unified_list_candidate_projection
from api.npi_address_score_helpers import _unified_npi_column_flags as _unified_npi_column_flags
from api.npi_address_score_helpers import has_list_implicit_v5_scores as has_list_implicit_v5_scores
from api.npi_address_score_helpers import needs_scoped_column_warm as needs_scoped_column_warm
from api.npi_address_score_helpers import record_observed_table_columns as record_observed_table_columns
from api.npi_address_score_helpers import resolve_cached_table_columns as resolve_cached_table_columns
from api.npi_address_score_helpers import resolve_scoped_unified_columns_async as resolve_scoped_unified_columns_async
from api.npi_address_score_helpers import resolve_scoped_unified_columns_sync as resolve_scoped_unified_columns_sync

_hydrate_address_query_rows_map_helper = _hydrate_address_query_rows_map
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
from api.npi_address_site_collapse import MERGED_ADDRESS_KEYS_FIELD as MERGED_ADDRESS_KEYS_FIELD
from api.npi_address_site_collapse import apply_collapsed_mrf_source_details as apply_collapsed_mrf_source_details
from api.npi_address_site_collapse import bind_merged_office_address_keys as bind_merged_office_address_keys
from api.npi_address_site_collapse import build_mrf_source_detail as build_mrf_source_detail
from api.npi_address_site_collapse import collect_list_selected_location_keys as collect_list_selected_location_keys
from api.npi_address_site_collapse import extract_merged_office_address_keys as extract_merged_office_address_keys
from api.npi_address_site_collapse import group_mrf_source_details_by_pair as group_mrf_source_details_by_pair
from api.npi_address_site_collapse import merge_hydrated_list_locations as merge_hydrated_list_locations
from api.npi_address_site_collapse import mrf_source_address_pairs as mrf_source_address_pairs
from api.npi_address_site_collapse import mrf_source_pair as mrf_source_pair
from api.npi_address_site_collapse import record_merged_office_address_keys as record_merged_office_address_keys
from api.npi_address_site_collapse import restore_merged_office_address_keys as restore_merged_office_address_keys
from api.npi_address_site_collapse import sync_detail_cache_merged_entry as sync_detail_cache_merged_entry
from api.npi_detail_cache_identity import NpiDetailCacheIdentity as _NpiDetailCacheIdentity
from api.npi_detail_cache_identity import directory_overlay_cache_identity as directory_overlay_cache_identity
from api.npi_detail_cache_identity import npi_detail_cache_key as _format_npi_detail_cache_key
from api.npi_native_cache_identity import npi_canonical_publication_identity
from api.provider_autocomplete_sql import _append_unique_search_taxonomy as _append_unique_search_taxonomy
from api.provider_autocomplete_sql import _provider_card_from_mapping as _provider_card_from_mapping
from api.provider_autocomplete_sql import _provider_card_primary_specialty as _provider_card_primary_specialty
from api.provider_autocomplete_sql import (
    _provider_card_primary_taxonomy_display as _provider_card_primary_taxonomy_display,
)
from api.provider_autocomplete_sql import _provider_card_taxonomy_code as _provider_card_taxonomy_code
from api.provider_autocomplete_sql import _provider_card_taxonomy_display as _provider_card_taxonomy_display
from api.provider_autocomplete_sql import _provider_card_zip5 as _provider_card_zip5
from api.provider_autocomplete_sql import _provider_display_name_from_mapping as _provider_display_name_from_mapping
from api.provider_demographic_filters import normalize_provider_sex_code as normalize_provider_sex_code
from api.provider_detail_sql import _npi_detail_address_filters as _npi_detail_address_filters
from api.provider_detail_sql import _npi_detail_taxonomy_aggregate as _npi_detail_taxonomy_aggregate
from api.provider_detail_sql import _npi_taxonomy_batch_aggregate as _npi_taxonomy_batch_aggregate
from api.provider_detail_sql import (
    _provider_directory_source_detail_statement as _provider_directory_source_detail_statement,
)
from api.provider_detail_sql import any_bigint_filter as any_bigint_filter
from api.provider_detail_sql import any_string_filter as any_string_filter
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
from api.provider_directory_overlay_members import OverlayQuerySpec as OverlayQuerySpec
from api.provider_directory_overlay_members import StatusQueryRunner as StatusQueryRunner
from api.provider_directory_overlay_members import (
    build_provider_directory_overlay_query_sql as build_provider_directory_overlay_query_sql,
)
from api.provider_directory_overlay_members import (
    execute_geo_evidence_with_fallback as execute_geo_evidence_with_fallback,
)
from api.provider_directory_overlay_members import (
    execute_match_candidates_with_overlay_fallback as execute_match_candidates_with_overlay_fallback,
)
from api.provider_directory_overlay_members import (
    execute_overlay_query_with_fallback as execute_overlay_query_with_fallback,
)
from api.provider_directory_overlay_members import (
    expand_overlay_members_for_request as expand_overlay_members_for_request,
)
from api.provider_directory_overlay_members import expand_record_id_list as expand_record_id_list
from api.provider_directory_overlay_members import (
    fetch_location_statuses_with_fallback as fetch_location_statuses_with_fallback,
)
from api.provider_directory_overlay_members import make_list_phone_filter as make_list_phone_filter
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
from api.provider_list_sql import _NATIVE_PROVIDER_RELATION as _NATIVE_PROVIDER_RELATION
from api.provider_list_sql import _NPI_COUNT_READ_SCOPE as _NPI_COUNT_READ_SCOPE
from api.provider_list_sql import MAX_PROVIDER_LIST_PHONE_CANDIDATES as MAX_PROVIDER_LIST_PHONE_CANDIDATES
from api.provider_list_sql import MIN_PROVIDER_LIST_PHONE_CANDIDATES as MIN_PROVIDER_LIST_PHONE_CANDIDATES
from api.provider_list_sql import _address_npi_filter as _address_npi_filter
from api.provider_list_sql import _address_phone_candidates_cte as _address_phone_candidates_cte
from api.provider_list_sql import _address_phone_candidates_join as _address_phone_candidates_join
from api.provider_list_sql import _address_phone_candidates_lateral_from as _address_phone_candidates_lateral_from
from api.provider_list_sql import _address_phone_digits_filter as _address_phone_digits_filter
from api.provider_list_sql import _address_site_key_filter as _address_site_key_filter
from api.provider_list_sql import _address_zip5_filter as _address_zip5_filter
from api.provider_list_sql import _append_array_filters as _append_array_filters
from api.provider_list_sql import _bounded_provider_list_count as _bounded_provider_list_count
from api.provider_list_sql import _build_address_phone_candidates_cte as _build_address_phone_candidates_cte
from api.provider_list_sql import _extract_name_filters as _extract_name_filters
from api.provider_list_sql import _is_unified_address_table as _is_unified_address_table
from api.provider_list_sql import _npi_count_read as _npi_count_read
from api.provider_list_sql import _PhoneCandidatesOptions as _PhoneCandidatesOptions
from api.provider_list_sql import _primary_address_order_clause as _primary_address_order_clause
from api.provider_list_sql import _provider_import_count_page as _provider_import_count_page
from api.provider_list_sql import _provider_import_match_clause as _provider_import_match_clause
from api.provider_list_sql import _provider_import_membership_clause as _provider_import_membership_clause
from api.provider_list_sql import _provider_import_order_clause as _provider_import_order_clause
from api.provider_list_sql import _provider_import_relation_cte as _provider_import_relation_cte
from api.provider_list_sql import _provider_indexed_location_address as _provider_indexed_location_address
from api.provider_list_sql import _provider_list_address_type_clause as _provider_list_address_type_clause
from api.provider_list_sql import _provider_list_connection as _provider_list_connection
from api.provider_list_sql import _provider_list_count as _provider_list_count
from api.provider_list_sql import _provider_list_parameters as _provider_list_parameters
from api.provider_list_sql import _provider_list_phone_candidate_limit as _provider_list_phone_candidate_limit
from api.provider_list_sql import _provider_list_statement as _provider_list_statement
from api.provider_list_sql import _provider_list_total_statement as _provider_list_total_statement
from api.provider_list_sql import _provider_native_entity_scope as _provider_native_entity_scope
from api.provider_list_sql import _provider_page_access as _provider_page_access
from api.provider_list_sql import _provider_plain_network_page as _provider_plain_network_page
from api.provider_list_sql import _provider_registry_page_cte as _provider_registry_page_cte
from api.provider_list_sql import _resolve_network_count_or_address as _resolve_network_count_or_address
from api.provider_list_sql import _sql_with_ctes as _sql_with_ctes
from api.provider_list_sql import _sql_with_prefix_ctes as _sql_with_prefix_ctes
from api.provider_list_sql import resolve_phone_candidates_filter as resolve_phone_candidates_filter
from api.provider_name_search_sql import NAME_LIKE_TEMPLATE as NAME_LIKE_TEMPLATE
from api.provider_name_search_sql import ORGANIZATION_LIKE_TEMPLATE as ORGANIZATION_LIKE_TEMPLATE
from api.provider_name_search_sql import name_like_clause as name_like_clause
from api.provider_name_search_sql import name_search_tokens as _name_search_tokens_compat
from api.provider_name_search_sql import names_like_filter_clause as _build_names_like_filter_clause
from api.provider_name_search_sql import nearby_name_filter_clause as nearby_name_filter_clause
from api.provider_name_search_sql import parse_provider_query as parse_provider_query

_parse_provider_query = parse_provider_query
from api.provider_name_search_sql import parsed_query_filter_clause as _parsed_query_filter_clause
from api.provider_name_search_sql import validate_name_query_tokens as validate_name_query_tokens

_validate_name_query_tokens = validate_name_query_tokens
from api.provider_office_status import (
    MIN_BATCH_ROLES,
    collect_status_members,
)
from api.provider_office_status import read_office_statuses as read_office_statuses
from api.provider_profile import _without_uncounted_postal_addresses as _without_uncounted_postal_addresses
from api.provider_profile import compose_modality_filtered_profile as compose_modality_filtered_profile
from api.provider_profile import compose_provider_profile as compose_provider_profile
from api.provider_profile import compose_provider_profile_evidence as compose_provider_profile_evidence
from api.provider_profile import compose_source_filtered_profile as compose_source_filtered_profile
from api.provider_profile import fetch_provider_profile_projection as fetch_provider_profile_projection
from api.provider_profile_composer_parts import profile_query_flags as profile_query_flags
from api.provider_profile_composer_parts import project_lean_provider_profile as project_lean_provider_profile
from api.provider_profile_composer_parts import warm_profile_specialty_cache as warm_profile_specialty_cache
from api.provider_profile_snapshot import PROFILE_CANONICAL_TARGETS_SQL as PROFILE_CANONICAL_TARGETS_SQL
from api.provider_profile_snapshot import profile_serving_targets_sql as profile_serving_targets_sql
from api.provider_profile_snapshot import provider_directory_read_snapshot as provider_directory_read_snapshot
from api.provider_profile_snapshot import provider_directory_snapshot_read as provider_directory_snapshot_read
from api.provider_profile_snapshot import provider_geo_read_snapshot as provider_geo_read_snapshot
from api.provider_profile_snapshot import provider_optional_read as provider_optional_read
from api.provider_profile_snapshot import provider_profile_read_snapshot as provider_profile_read_snapshot
from api.provider_profile_snapshot import provider_read_savepoint as provider_read_savepoint
from api.provider_profile_snapshot import snapshot_relation_available as snapshot_relation_available
from api.provider_search_sql import plan_release_npi_scope as plan_release_npi_scope

_plan_release_npi_scope = plan_release_npi_scope
from api.provider_search_sql import provider_taxonomy_matched_npi_cte as provider_taxonomy_matched_npi_cte

_provider_taxonomy_matched_npi_cte = provider_taxonomy_matched_npi_cte
from api.provider_search_sql import taxonomy_classification_subquery as taxonomy_classification_subquery

_taxonomy_classification_subquery = taxonomy_classification_subquery
from api.provider_specialty_filters import ensure_specialty_resolution_cache as ensure_specialty_resolution_cache
from api.provider_specialty_filters import resolve_provider_specialty_filter as resolve_provider_specialty_filter
from api.reader_metadata_cache import pg_attribute_columns_query, reader_metadata_get, reader_metadata_set
from db.connection import gather_reader_calls as gather_reader_calls
from db.connection import has_reader_session as has_reader_session
from db.connection import run_as_writer as run_as_writer
from db.models import AddressArchive as AddressArchive
from db.models import EntityAddressUnified as EntityAddressUnified
from db.models import Issuer as Issuer
from db.models import NPIAddress as NPIAddress
from db.models import NPIData as NPIData
from db.models import NPIDataOtherIdentifier as NPIDataOtherIdentifier
from db.models import NPIDataTaxonomy as NPIDataTaxonomy
from db.models import NPIDataTaxonomyGroup as NPIDataTaxonomyGroup
from db.models import NUCCTaxonomy as NUCCTaxonomy
from db.models import PlanNPIRaw as PlanNPIRaw
from db.models import ProviderDirectoryEndpoint as ProviderDirectoryEndpoint
from db.models import ProviderDirectoryHealthcareService as ProviderDirectoryHealthcareService
from db.models import ProviderDirectoryInsurancePlan as ProviderDirectoryInsurancePlan
from db.models import ProviderDirectoryOrganization as ProviderDirectoryOrganization
from db.models import ProviderDirectoryOrganizationAffiliation as ProviderDirectoryOrganizationAffiliation
from db.models import ProviderDirectoryPractitionerRole as ProviderDirectoryPractitionerRole
from db.models import ProviderDirectorySource as ProviderDirectorySource
from db.models import ProviderEnrichmentSummary as ProviderEnrichmentSummary
from db.models import ProviderEnrollmentFFS as ProviderEnrollmentFFS
from db.models import ProviderEnrollmentFFSAdditionalNPI as ProviderEnrollmentFFSAdditionalNPI
from db.models import ProviderEnrollmentFFSAddress as ProviderEnrollmentFFSAddress
from db.models import ProviderEnrollmentFFSReassignment as ProviderEnrollmentFFSReassignment
from db.models import ProviderEnrollmentFFSSecondarySpecialty as ProviderEnrollmentFFSSecondarySpecialty
from db.models import ProviderEnrollmentFQHC as ProviderEnrollmentFQHC
from db.models import ProviderEnrollmentHomeHealthAgency as ProviderEnrollmentHomeHealthAgency
from db.models import ProviderEnrollmentHospice as ProviderEnrollmentHospice
from db.models import ProviderEnrollmentHospital as ProviderEnrollmentHospital
from db.models import ProviderEnrollmentRHC as ProviderEnrollmentRHC
from db.models import ProviderEnrollmentSNF as ProviderEnrollmentSNF
from db.models import db as db
from db.provider_directory_readiness import READINESS_INDEXES as READINESS_INDEXES
from process import provider_directory_profile as profile_artifact
from process.custom_import.read_core import _is_statement_timeout
from process.ext.address_format import ADDRESS_FORMAT_FUNCTION as ADDRESS_FORMAT_FUNCTION
from process.ext.address_format import ADDRESS_FORMAT_SOURCE as ADDRESS_FORMAT_SOURCE
from process.ext.address_format import ADDRESS_FORMAT_VERSION as ADDRESS_FORMAT_VERSION
from process.ext.address_format import render_formatted_address_v2 as render_formatted_address_v2
from process.ext.contact_canon import canonicalize_one as canonicalize_contact_one
from process.ext.utils import download_it as download_it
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
from process.openaddresses import exact_lookup_sql as exact_lookup_sql
from process.openaddresses import fuzzy_lookup_sql as fuzzy_lookup_sql
from process.openaddresses import lookup_params_from_address as lookup_params_from_address
from process.openaddresses import relaxed_lookup_sql as relaxed_lookup_sql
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
    "is_telehealth_only",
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


from api.npi.enrichment import _apply_ffs_address_overrides as _apply_ffs_address_overrides
from api.npi.enrichment import _apply_ffs_reassignment_overrides as _apply_ffs_reassignment_overrides
from api.npi.enrichment import _apply_ffs_related_npi_overrides as _apply_ffs_related_npi_overrides
from api.npi.enrichment import _apply_ffs_specialty_overrides as _apply_ffs_specialty_overrides
from api.npi.enrichment import _fetch_ffs_reassignment_counts as _fetch_ffs_reassignment_counts
from api.npi.enrichment import _fetch_ffs_summary_overrides as _fetch_ffs_summary_overrides
from api.npi.enrichment import _initialize_ffs_summary_overrides as _initialize_ffs_summary_overrides
from api.npi.enrichment import _is_chain_ffs_enrollment_payload as _is_chain_ffs_enrollment_payload
from api.npi.enrichment import _partition_ffs_enrollment_payloads as _partition_ffs_enrollment_payloads
from api.npi.enrichment import _serialize_ffs_reassignment_row as _serialize_ffs_reassignment_row
from api.npi.enrichment import _unique_non_empty as _unique_non_empty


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


from api.npi.enrichment import PROVIDER_ENRICHMENT_SUMMARY_COLUMNS as PROVIDER_ENRICHMENT_SUMMARY_COLUMNS
from api.npi.enrichment import _apply_provider_enrichment_overrides as _apply_provider_enrichment_overrides
from api.npi.enrichment import _default_ffs_summary_override as _default_ffs_summary_override
from api.npi.enrichment import _fetch_provider_enrichment_detail as _fetch_provider_enrichment_detail
from api.npi.enrichment import _fetch_provider_enrichment_ffs_rows as _fetch_provider_enrichment_ffs_rows
from api.npi.enrichment import _fetch_provider_enrichment_summary_detail as _fetch_provider_enrichment_summary_detail
from api.npi.enrichment import _fetch_provider_enrichment_summary_map as _fetch_provider_enrichment_summary_map
from api.npi.enrichment import _fetch_provider_enrichment_summary_rows as _fetch_provider_enrichment_summary_rows
from api.npi.enrichment import _provider_enrichment_rows_for_columns as _provider_enrichment_rows_for_columns
from api.npi.enrichment import _provider_enrichment_summary_from_row as _provider_enrichment_summary_from_row
from api.npi.enrichment import _provider_enrichment_visibility as _provider_enrichment_visibility
from api.npi.enrichment import _public_provider_enrichment_summary as _public_provider_enrichment_summary
from api.npi.enrichment import _visible_ffs_rows_by_npi as _visible_ffs_rows_by_npi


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


def _list_fuzzy_hydration_source(
    hydration_source: str,
    network_page: Any,
    npi_where: str,
    address_table_sql: str,
) -> str:
    return hydration_source if network_page is not None or not npi_where else f"{address_table_sql} as c"


from api.npi.list_providers_handler import run_list_providers


@blueprint.get("/all")
@openapi_query_params(
    "address_key",
    "address_site_key",
    "city",
    "classification",
    "codes",
    "count_only",
    "debug",
    "display_name",
    "entity_type_code",
    "first_name",
    "format",
    "has_insurance",
    "healthporta_plan_id",
    "healthporta_plan_ids",
    "include_evidence",
    "include_sources",
    "include_telehealth",
    "include_total",
    "last_name",
    "limit",
    "medication_code_system",
    "medication_codes",
    "min_address_score",
    "min_address_sources",
    "name_like",
    "npi",
    "offset",
    "order_by",
    "organization_name",
    "page",
    "page_size",
    "phone",
    "plan_network",
    "plan_release_id",
    "plan_release_ids",
    "postal_code",
    "primary_only",
    "procedure_code_system",
    "procedure_codes",
    "provider_sex_code",
    "q",
    "response_format",
    "section",
    "show",
    "specialization",
    "start",
    "state",
    "strict_address_score",
    "view",
    "year",
    "zip_code",
)
@canonical_network_read
@provider_directory_snapshot_read
async def list_providers(
    request, *, native_args=None, import_context=None, native_npis=None, native_scope_preparer=None, session=None
):
    """Search, count, or page through public NPI provider records."""
    return await run_list_providers(
        request,
        native_args=native_args,
        import_context=import_context,
        native_npis=native_npis,
        native_scope_preparer=native_scope_preparer,
        session=session,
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
    needs_telehealth_bypass = (
        provider_search is not None
        and not getattr(provider_search, "has_telehealth_only", False)
        and is_unified_geo
        and (not unified_cols or "is_telehealth_only" in unified_cols)
    )
    return needs_telehealth_bypass or (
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


def _is_detail_sync_geocode_enabled() -> bool:
    return _is_environment_flag_enabled("HLTHPRT_NPI_DETAIL_SYNC_GEOCODE", default=False)


def _is_detail_stored_geocode_enabled() -> bool:
    return _is_environment_flag_enabled("HLTHPRT_NPI_DETAIL_LOOKUP_STORED_GEOCODE", default=False)


def _configured_address_archive_table() -> str:
    return os.getenv("HLTHPRT_ADDRESS_ARCHIVE_TABLE", "address_archive_v2").strip() or "address_archive_v2"


from api.npi.detail_handler import run_read_npi_detail


@openapi_query_params(
    "address_grouping",
    "address_key",
    "address_limit",
    "address_offset",
    "address_site_key",
    "debug",
    "extra_info",
    "force_address_update",
    "healthporta_plan_id",
    "healthporta_plan_ids",
    "include_address_total",
    "include_evidence",
    "include_profile",
    "include_sources",
    "include_telehealth",
    "lookup_stored_geocode",
    "min_address_score",
    "min_address_sources",
    "plan_release_id",
    "plan_release_ids",
    "show",
    "strict_address_score",
    "sync_geocode",
    "view",
)
async def read_npi_detail(request, npi, *, native_args=None):
    """Assemble provider detail on the real request with optional normalized arguments."""
    return await run_read_npi_detail(request, npi, native_args=native_args)


from api.npi.detail_hydration import NPI_LOCATION_CANDIDATE_COLUMNS as NPI_LOCATION_CANDIDATE_COLUMNS
from api.npi.detail_hydration import _build_npi_details as _build_npi_details
from api.npi.detail_hydration import _build_npi_identity_details_map as _build_npi_identity_details_map
from api.npi.detail_hydration import _count_npi_detail_addresses as _count_npi_detail_addresses
from api.npi.detail_hydration import _fetch_npi_address_rows as _fetch_npi_address_rows
from api.npi.detail_hydration import _fetch_npi_address_rows_map as _fetch_npi_address_rows_map
from api.npi.detail_hydration import _fetch_npi_location_candidates as _fetch_npi_location_candidates
from api.npi.detail_hydration import _fetch_npi_location_candidates_map as _fetch_npi_location_candidates_map
from api.npi.detail_hydration import _fetch_other_names as _fetch_other_names
from api.npi.detail_hydration import _fetch_other_names_map as _fetch_other_names_map
from api.npi.detail_hydration import _hydrate_address_query_rows as _hydrate_address_query_rows
from api.npi.detail_hydration import _hydrate_address_query_rows_map as _hydrate_address_query_rows_map
from api.npi.detail_hydration import _hydrate_selected_provider_locations as _hydrate_selected_provider_locations
from api.npi.detail_hydration import _npi_detail_address_columns as _npi_detail_address_columns
from api.npi.detail_hydration import _npi_detail_address_context as _npi_detail_address_context
from api.npi.detail_hydration import _npi_detail_address_subquery as _npi_detail_address_subquery
from api.npi.detail_hydration import _npi_detail_allowed_address_columns as _npi_detail_allowed_address_columns
from api.npi.detail_hydration import _npi_detail_from_result_row as _npi_detail_from_result_row
from api.npi.detail_hydration import _npi_detail_query as _npi_detail_query

_address_identity_filter = po_npi.address_identity_filter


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

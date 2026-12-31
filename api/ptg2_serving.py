# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import heapq
import json
import os
import re
from collections import OrderedDict, defaultdict
from collections.abc import (
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import nullcontext
from dataclasses import dataclass, field
from dataclasses import replace as replace
from decimal import Decimal
from itertools import takewhile
from types import MappingProxyType
from typing import Any

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import text

from api.address_source_filter import parse_min_address_sources
from api.code_systems import canonical_catalog_code
from api.code_systems import catalog_code_lookup_values as catalog_code_lookup_values
from api.code_systems import catalog_code_system_lookup_values as catalog_code_system_lookup_values
from api.endpoint.pagination import PaginationParams
from api.network_address_scope import current_network_address_scope, scoped_address_parameters
from api.network_read_execution import qualified_relation_sql
from api.plan_pricing_em_distance import search_plan_pricing_em_distance
from api.plan_pricing_projection import (
    PlanPricingProjectionUnavailable,
    PlanPricingProjectionUnsupported,
    search_plan_pricing_projection,
)
from api.plan_pricing_projection_contract import (
    FACTOR_CONTRACT,
    wire_projection_contract,
)
from api.plan_pricing_projection_contract import (
    FACTORIZED_PROJECTION_CONTRACTS as PLAN_PRICING_FACTORIZED_CONTRACTS,
)
from api.plan_pricing_projection_contract import (
    LEGACY_PROJECTION_CONTRACT as LEGACY_PLAN_PRICING_PROJECTION_CONTRACT,
)
from api.plan_pricing_projection_contract import (
    projection_code_identity as _plan_pricing_projection_code_identity,
)
from api.plan_pricing_projection_contract import (
    table as _plan_pricing_projection_table,
)
from api.plan_pricing_projection_read import (
    _FACTORIZED_CARD_CANDIDATE_SQL,
    _FACTORIZED_CARD_COMPLETION_SQL,
    _factorized_card_binding_parameter,
)
from api.plan_pricing_projection_read import (
    _projection_query as _plan_pricing_projection_query,
)
from api.plan_pricing_projection_read import (
    geo_cells as _plan_pricing_projection_geo_cells,
)
from api.plan_release_serving import (
    PlanReleaseServingSelection,
    PlanReleaseSnapshotBinding,
    _empty_plan_release_pagination,
    _plan_release_no_match_query,
    annotate_plan_release_response,
    binding_query_args,
    has_conflicting_release_selectors,
    prepare_plan_release_bindings,
    resolve_plan_release_serving,
)
from api.pricing_address_source_filter import (
    normalize_address_source_order,
    qualifying_cell_sql,
    qualifying_compact_offices,
    session_frozen_taxonomy,
)
from api.provider_demographic_filters import provider_sex_exists_sql as provider_sex_exists_sql
from api.provider_service_source_policy import admitted_plan_release_bindings
from api.provider_specialty_filters import resolve_provider_specialty_filter
from api.ptg2_address_policy import (
    PTG2_LEGACY_ADDRESS_COLUMNS as _PTG2_LEGACY_ADDRESS_COLUMNS,
)
from api.ptg2_address_policy import address_display_rank_sql as address_display_rank_sql
from api.ptg2_billing_associations import load_provider_group_billing_associations
from api.ptg2_candidate_audit import (
    PTG2CandidateAuditAccess,
    candidate_audit_access_from_args,
)
from api.ptg2_candidate_audit_capacity import (
    CandidateAuditDecodedRetentionBudget as CandidateAuditDecodedRetentionBudget,
)
from api.ptg2_code_context import (
    _resolve_ptg2_code_search_context,
)
from api.ptg2_code_details import _enrich_ptg2_code_details
from api.ptg2_code_filters import (
    _normalize_code_system,
    _normalize_npi,
    _ptg2_code_query_fields,
)
from api.ptg2_db_serving_v3_pages import PTG2_SERVING_BINARY_V3_PAGE_ROWS
from api.ptg2_db_serving_v3_pages import PTG2V3PageRecord as PTG2V3PageRecord
from api.ptg2_db_serving_v3_pages import PTG2V3ProviderPage as PTG2V3ProviderPage
from api.ptg2_db_sidecars import (
    ForwardReadBudget,
    ForwardReadBudgetExceeded,
    lookup_shared_graph_members_from_db,
    lookup_shared_provider_code_intersections_from_db,
)
from api.ptg2_db_sidecars import has_shared_provider_pages_in_db as has_shared_provider_pages_in_db
from api.ptg2_db_sidecars import lookup_binary_code_batch_from_db as lookup_binary_code_batch_from_db
from api.ptg2_db_sidecars import lookup_code_prefix_rows_from_db as lookup_code_prefix_rows_from_db
from api.ptg2_db_sidecars import lookup_price_ids_from_db as lookup_price_ids_from_db
from api.ptg2_db_sidecars import lookup_serving_binary_by_code_from_db as lookup_serving_binary_by_code_from_db
from api.ptg2_db_sidecars import lookup_shared_code_page_from_db as lookup_shared_code_page_from_db
from api.ptg2_db_sidecars import (
    lookup_shared_price_atom_memberships_from_db as lookup_shared_price_atom_memberships_from_db,
)
from api.ptg2_db_sidecars import lookup_shared_price_atoms_from_db as lookup_shared_price_atoms_from_db
from api.ptg2_db_sidecars import lookup_shared_provider_code_keys_from_db as lookup_shared_provider_code_keys_from_db
from api.ptg2_db_sidecars import lookup_shared_provider_pages_from_db as lookup_shared_provider_pages_from_db
from api.ptg2_db_sidecars import serving_binary_code_block_exists as serving_binary_code_block_exists
from api.ptg2_geo_policy import (
    is_provider_address_geo_capability_available as is_provider_address_geo_capability_available,
)
from api.ptg2_geo_policy import provider_address_location_filter_sql as provider_address_location_filter_sql
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_price_hydration_cache import PRICE_HYDRATION_CACHE as PRICE_HYDRATION_CACHE
from api.ptg2_response import (
    _catalog_key,
    _coerce_json_payload,
    _coerce_numeric_rate,
    _include_ptg2_sources,
    _is_request_flag_enabled,
    _price_response_fields,
    _shape_ptg2_response,
)
from api.ptg2_response import _optional_decimal as _optional_decimal
from api.ptg2_response import _price_row_key as _price_row_key
from api.ptg2_serving_utils import (
    _price_filter_clauses,
    _row_mapping,
)
from api.ptg2_serving_utils import (
    has_location_filter as _has_location_filter,
)
from api.ptg2_serving_utils import (
    request_local_provider_payload as _request_local_provider_payload,
)
from api.ptg2_serving_utils import (
    sanitize_address_contact_payload as _sanitize_address_contact_payload,
)
from api.ptg2_shared_blocks import (
    PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
    PTG2_V3_GRAPH_NPI_TO_GROUP,
    PTG2SharedBlockError,
    fetch_snapshot_source_provenance,
)
from api.ptg2_shared_blocks import PTG2_V3_GRAPH_PROVIDER_SET_TO_GROUP as PTG2_V3_GRAPH_PROVIDER_SET_TO_GROUP
from api.ptg2_snapshot import (
    current_network_snapshots_for_plan,
    resolve_current_ptg2_snapshot_id,
)
from api.ptg2_tables import (
    read_serving_tables,
    snapshot_serving_tables,
)
from api.ptg2_types import (
    PTG2ServingTables,
    _ProviderExpansionRequest,
    _V4DirectContext,
    _V4DirectPrefix,
    _V4DirectResolved,
    _V4DirectSetPrefix,
    _V4PatternCompletionRequest,
    _V4PatternContext,
    _V4PatternPrefix,
    _V4PatternTaxonomyRequest,
    _V4TaxonomyRequest,
)
from api.ptg2_v4_graph import (
    load_v4_graph_root,
    lookup_v4_ordered_npi_prefix_overrides,
    lookup_v4_relation_intersections,
    lookup_v4_relation_members,
    record_v4_npi_prefix_override_sets,
    record_v4_provider_expansion_work,
    v4_graph_request_scope,
    v4_graph_taxonomy_projection_scope,
    v4_npi_values_for_keys,
)
from api.ptg2_v4_graph import load_v4_relation_manifest as load_v4_relation_manifest
from api.ptg2_v4_graph import lookup_v4_relation_member_prefixes as lookup_v4_relation_member_prefixes
from api.ptg2_v4_graph import record_v4_cold_exact_request as record_v4_cold_exact_request
from api.ptg2_v4_graph import v4_npi_keys_for_values as v4_npi_keys_for_values
from api.ptg2_v4_intersection import intersect_sorted_u32 as intersect_sorted_u32
from api.ptg_membership_distance import (
    _has_exact_network_totals,
    _LocalDistanceGraphState,
    _new_local_taxonomy_locations,
)
from api.ptg_serving.address.contact import _address_source_counts as _address_source_counts
from api.ptg_serving.address.contact import _address_source_markers as _address_source_markers

# Extracted serving subpackage re-exports for compatibility.
from api.ptg_serving.address.contact import _AddressEvidenceContext as _AddressEvidenceContext
from api.ptg_serving.address.contact import _AddressEvidenceDecision as _AddressEvidenceDecision
from api.ptg_serving.address.contact import _apply_address_display_policy as _apply_address_display_policy
from api.ptg_serving.address.contact import _apply_address_kind_policy as _apply_address_kind_policy
from api.ptg_serving.address.contact import _canonical_network_name_payload as _canonical_network_name_payload
from api.ptg_serving.address.contact import _coerce_int_payload as _coerce_int_payload
from api.ptg_serving.address.contact import _coerce_str_list_payload as _coerce_str_list_payload
from api.ptg_serving.address.contact import _directory_network_candidates as _directory_network_candidates
from api.ptg_serving.address.contact import _fallback_contact_fields as _fallback_contact_fields
from api.ptg_serving.address.contact import _first_contact_value as _first_contact_value
from api.ptg_serving.address.contact import _first_payload_value as _first_payload_value
from api.ptg_serving.address.contact import (
    _has_direct_payer_location_record_evidence as _has_direct_payer_location_record_evidence,
)
from api.ptg_serving.address.contact import _has_displayable_address_fields as _has_displayable_address_fields
from api.ptg_serving.address.contact import _has_payload_value as _has_payload_value
from api.ptg_serving.address.contact import _has_plan_context_match as _has_plan_context_match
from api.ptg_serving.address.contact import _has_source_file_version_trace as _has_source_file_version_trace
from api.ptg_serving.address.contact import _include_unverified_addresses as _include_unverified_addresses
from api.ptg_serving.address.contact import _inferred_address_evidence_decision as _inferred_address_evidence_decision
from api.ptg_serving.address.contact import _is_plan_scoped_ptg_request as _is_plan_scoped_ptg_request
from api.ptg_serving.address.contact import _is_truthy_payload as _is_truthy_payload
from api.ptg_serving.address.contact import _issuer_network_key_payload as _issuer_network_key_payload
from api.ptg_serving.address.contact import _no_display_address_verification as _no_display_address_verification
from api.ptg_serving.address.contact import _non_nullish_contact_value as _non_nullish_contact_value
from api.ptg_serving.address.contact import _optional_ptg2_query as _optional_ptg2_query
from api.ptg_serving.address.contact import _payer_address_evidence_decision as _payer_address_evidence_decision
from api.ptg_serving.address.contact import (
    _postal_box_address_evidence_decision as _postal_box_address_evidence_decision,
)
from api.ptg_serving.address.contact import _pre_shaped_network_match_payload as _pre_shaped_network_match_payload
from api.ptg_serving.address.contact import _promote_address_provenance_fields as _promote_address_provenance_fields
from api.ptg_serving.address.contact import (
    _provider_directory_network_match_context_payload as _provider_directory_network_match_context_payload,
)
from api.ptg_serving.address.contact import _ptg2_individual_npi_exists_sql as _ptg2_individual_npi_exists_sql
from api.ptg_serving.address.contact import _ptg2_table_columns as _ptg2_table_columns
from api.ptg_serving.address.contact import _request_value_or_none as _request_value_or_none
from api.ptg_serving.address.contact import _set_truthful_location_confidence as _set_truthful_location_confidence
from api.ptg_serving.address.contact import _strip_no_display_address_fields as _strip_no_display_address_fields
from api.ptg_serving.address.contact import _strip_postal_box_geo_fields as _strip_postal_box_geo_fields
from api.ptg_serving.address.corroboration import (
    _PTG2_PROVIDER_DIRECTORY_CORROBORATION_SQL as _PTG2_PROVIDER_DIRECTORY_CORROBORATION_SQL,
)
from api.ptg_serving.address.corroboration import _directory_address_binding as _directory_address_binding
from api.ptg_serving.address.corroboration import _directory_address_payload as _directory_address_payload
from api.ptg_serving.address.corroboration import (
    _inferred_provider_taxonomy_code_sql as _inferred_provider_taxonomy_code_sql,
)
from api.ptg_serving.address.corroboration import _inferred_provider_taxonomy_rule as _inferred_provider_taxonomy_rule
from api.ptg_serving.address.corroboration import _overlay_directory_contact_fields as _overlay_directory_contact_fields
from api.ptg_serving.address.corroboration import (
    _overlay_provider_directory_corroboration as _overlay_provider_directory_corroboration,
)
from api.ptg_serving.address.corroboration import _overlay_provider_directory_row as _overlay_provider_directory_row
from api.ptg_serving.address.corroboration import (
    _provider_directory_corroboration_by_key as _provider_directory_corroboration_by_key,
)
from api.ptg_serving.address.corroboration import _provider_directory_lookup_pairs as _provider_directory_lookup_pairs
from api.ptg_serving.address.corroboration import _ptg2_address_serving_table as _ptg2_address_serving_table
from api.ptg_serving.address.corroboration import _ptg2_manifest_id as _ptg2_manifest_id
from api.ptg_serving.address.corroboration import (
    _ptg2_provider_directory_corroboration_table as _ptg2_provider_directory_corroboration_table,
)
from api.ptg_serving.address.corroboration import _ptg2_row_address_key as _ptg2_row_address_key
from api.ptg_serving.address.corroboration import _shape_ptg2_manifest_response as _shape_ptg2_manifest_response
from api.ptg_serving.address.evidence import _add_location_phone_fields as _add_location_phone_fields
from api.ptg_serving.address.evidence import _address_evidence_context as _address_evidence_context
from api.ptg_serving.address.evidence import _address_evidence_decision as _address_evidence_decision
from api.ptg_serving.address.evidence import (
    _address_verification_optional_values as _address_verification_optional_values,
)
from api.ptg_serving.address.evidence import _address_verification_payload as _address_verification_payload
from api.ptg_serving.address.evidence import _candidate_network_match_payload as _candidate_network_match_payload
from api.ptg_serving.address.evidence import _has_displayed_address_payload as _has_displayed_address_payload
from api.ptg_serving.address.evidence import _has_network_context_match as _has_network_context_match
from api.ptg_serving.address.evidence import _has_table_columns as _has_table_columns
from api.ptg_serving.address.evidence import _optional_bool_payload as _optional_bool_payload
from api.ptg_serving.address.evidence import (
    _provider_directory_address_verification_evidence as _provider_directory_address_verification_evidence,
)
from api.ptg_serving.address.evidence import (
    _provider_directory_evidence_context as _provider_directory_evidence_context,
)
from api.ptg_serving.address.evidence import (
    _provider_directory_network_name_matches as _provider_directory_network_name_matches,
)
from api.ptg_serving.address.models import (
    _DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_FLOOR as _DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_FLOOR,
)
from api.ptg_serving.address.models import (
    _DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_MULTIPLIER as _DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_MULTIPLIER,
)
from api.ptg_serving.address.models import (
    _DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_OVERFETCH_CAP as _DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_OVERFETCH_CAP,
)
from api.ptg_serving.address.models import (
    _DEFAULT_PTG2_MANIFEST_SQL_RATE_SCOPE_MAX_IDS as _DEFAULT_PTG2_MANIFEST_SQL_RATE_SCOPE_MAX_IDS,
)
from api.ptg_serving.address.models import _PTG2_FILTERED_PROVIDER_PREFIX_CACHE as _PTG2_FILTERED_PROVIDER_PREFIX_CACHE
from api.ptg_serving.address.models import (
    _PTG2_MANIFEST_TAXONOMY_RATE_CANDIDATE_LIMIT as _PTG2_MANIFEST_TAXONOMY_RATE_CANDIDATE_LIMIT,
)
from api.ptg_serving.address.models import (
    _PTG2_MULTI_NETWORK_CONCURRENCY_DEFAULT as _PTG2_MULTI_NETWORK_CONCURRENCY_DEFAULT,
)
from api.ptg_serving.address.models import _PTG2_MULTI_NETWORK_CONCURRENCY_ENV as _PTG2_MULTI_NETWORK_CONCURRENCY_ENV
from api.ptg_serving.address.models import _PTG2_NETWORK_SERVING_TABLES_CACHE as _PTG2_NETWORK_SERVING_TABLES_CACHE
from api.ptg_serving.address.models import (
    _PTG2_NETWORK_SERVING_TABLES_CACHE_MAX_ENTRIES as _PTG2_NETWORK_SERVING_TABLES_CACHE_MAX_ENTRIES,
)
from api.ptg_serving.address.models import (
    _PTG2_NETWORK_SERVING_TABLES_REVALIDATION_SQL as _PTG2_NETWORK_SERVING_TABLES_REVALIDATION_SQL,
)
from api.ptg_serving.address.models import _PTG2_PROVIDER_NPI_PREFIX_CACHE as _PTG2_PROVIDER_NPI_PREFIX_CACHE
from api.ptg_serving.address.models import (
    _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES as _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES,
)
from api.ptg_serving.address.models import _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE as _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE
from api.ptg_serving.address.models import _PTG2_V4_NPI_PREFIX_DIGEST_DOMAIN as _PTG2_V4_NPI_PREFIX_DIGEST_DOMAIN
from api.ptg_serving.address.models import (
    _UNSUPPORTED_PTG2_PROVIDER_FILTER_FIELDS as _UNSUPPORTED_PTG2_PROVIDER_FILTER_FIELDS,
)
from api.ptg_serving.address.models import ADDRESS_SERVING_SOURCE_ENV as ADDRESS_SERVING_SOURCE_ENV
from api.ptg_serving.address.models import ADDRESS_SERVING_SOURCE_UNIFIED as ADDRESS_SERVING_SOURCE_UNIFIED
from api.ptg_serving.address.models import PTG2_MODE_EXACT_SOURCE as PTG2_MODE_EXACT_SOURCE
from api.ptg_serving.address.models import PTG2_MODE_PRODUCT_SEARCH as PTG2_MODE_PRODUCT_SEARCH
from api.ptg_serving.address.models import PTG2_SCHEMA as PTG2_SCHEMA
from api.ptg_serving.address.models import PTG2LocationScopeError as PTG2LocationScopeError
from api.ptg_serving.address.models import PTG2ProviderFilterScopeError as PTG2ProviderFilterScopeError
from api.ptg_serving.address.models import PTG2ProviderFilterUnsupportedError as PTG2ProviderFilterUnsupportedError
from api.ptg_serving.address.models import _geo_evidence_level_case_sql as _geo_evidence_level_case_sql
from api.ptg_serving.address.models import _geo_evidence_source_id_sql as _geo_evidence_source_id_sql
from api.ptg_serving.address.models import _is_relation_available as _is_relation_available
from api.ptg_serving.address.models import _is_unified_address_requested as _is_unified_address_requested
from api.ptg_serving.address.models import _is_unified_address_table as _is_unified_address_table
from api.ptg_serving.address.models import _location_candidate_overfetch_cap as _location_candidate_overfetch_cap
from api.ptg_serving.address.models import _ManifestRateScope as _ManifestRateScope
from api.ptg_serving.address.models import _ptg2_address_location_hash_sql as _ptg2_address_location_hash_sql
from api.ptg_serving.address.models import _ptg2_address_location_source as _ptg2_address_location_source
from api.ptg_serving.address.models import _ptg2_address_zip5_sql as _ptg2_address_zip5_sql
from api.ptg_serving.address.models import _ptg2_geo_assured_address_sql as _ptg2_geo_assured_address_sql
from api.ptg_serving.address.models import _ptg2_geo_distance_miles_sql as _ptg2_geo_distance_miles_sql
from api.ptg_serving.address.models import _ptg2_geo_dwithin_sql as _ptg2_geo_dwithin_sql
from api.ptg_serving.address.models import _ptg2_geo_evidence_level_sql as _ptg2_geo_evidence_level_sql
from api.ptg_serving.address.models import _ptg2_geo_knn_meters_sql as _ptg2_geo_knn_meters_sql
from api.ptg_serving.address.models import _ptg2_independent_issuer_sql as _ptg2_independent_issuer_sql
from api.ptg_serving.address.models import (
    _ptg2_manifest_location_candidate_floor as _ptg2_manifest_location_candidate_floor,
)
from api.ptg_serving.address.models import (
    _ptg2_manifest_location_candidate_multiplier as _ptg2_manifest_location_candidate_multiplier,
)
from api.ptg_serving.address.models import _ptg2_mrf_lineage_complete_sql as _ptg2_mrf_lineage_complete_sql
from api.ptg_serving.address.models import _ptg2_nonblank_array_value_sql as _ptg2_nonblank_array_value_sql
from api.ptg_serving.address.models import _ptg2_nullish_text_sql as _ptg2_nullish_text_sql
from api.ptg_serving.address.models import _ptg2_provider_name_sql as _ptg2_provider_name_sql
from api.ptg_serving.address.models import _ptg2_sql_scope_limit as _ptg2_sql_scope_limit
from api.ptg_serving.address.models import _safe_table_name as _safe_table_name
from api.ptg_serving.address.models import normalize_ptg2_mode as normalize_ptg2_mode
from api.ptg_serving.address.provenance import _ADDRESS_DATASET_ID_BY_SOURCE_ID as _ADDRESS_DATASET_ID_BY_SOURCE_ID
from api.ptg_serving.address.provenance import _ADDRESS_PROVENANCE_SQL as _ADDRESS_PROVENANCE_SQL
from api.ptg_serving.address.provenance import _ADDRESS_PROVENANCE_SQL_TEMPLATE as _ADDRESS_PROVENANCE_SQL_TEMPLATE
from api.ptg_serving.address.provenance import _PTG_LOCATION_CONTACT_FIELDS as _PTG_LOCATION_CONTACT_FIELDS
from api.ptg_serving.address.provenance import _PTG_UNPROVEN_ADDRESS_MARKER as _PTG_UNPROVEN_ADDRESS_MARKER
from api.ptg_serving.address.provenance import _address_provenance_entry as _address_provenance_entry
from api.ptg_serving.address.provenance import _address_provenance_sql as _address_provenance_sql
from api.ptg_serving.address.provenance import _apply_address_provenance as _apply_address_provenance
from api.ptg_serving.address.provenance import (
    _backfill_admitted_source_record_ids as _backfill_admitted_source_record_ids,
)
from api.ptg_serving.address.provenance import _coerce_provenance_id_list as _coerce_provenance_id_list
from api.ptg_serving.address.provenance import (
    _complete_unified_address_assurance_ctes_sql as _complete_unified_address_assurance_ctes_sql,
)
from api.ptg_serving.address.provenance import _execute_membership_location_sql as _execute_membership_location_sql
from api.ptg_serving.address.provenance import _hydrate_address_provenance as _hydrate_address_provenance
from api.ptg_serving.address.provenance import _index_address_provenance as _index_address_provenance
from api.ptg_serving.address.provenance import (
    _is_complete_address_provenance_entry as _is_complete_address_provenance_entry,
)
from api.ptg_serving.address.provenance import _isoformat_provenance_value as _isoformat_provenance_value
from api.ptg_serving.address.provenance import _membership_geo_sql_values as _membership_geo_sql_values
from api.ptg_serving.address.provenance import _membership_location_sql as _membership_location_sql
from api.ptg_serving.address.provenance import _membership_npi_sql as _membership_npi_sql
from api.ptg_serving.address.provenance import _membership_provenance_sql as _membership_provenance_sql
from api.ptg_serving.address.provenance import _membership_site_key_pair_sql as _membership_site_key_pair_sql
from api.ptg_serving.address.provenance import _membership_sql_values as _membership_sql_values
from api.ptg_serving.address.provenance import _membership_tiebreak_sql as _membership_tiebreak_sql
from api.ptg_serving.address.provenance import (
    _membership_unified_located_scan_sql as _membership_unified_located_scan_sql,
)
from api.ptg_serving.address.provenance import _provenance_run_retrieved_at as _provenance_run_retrieved_at
from api.ptg_serving.address.provenance import (
    _ptg2_provenance_retrieval_time_sql as _ptg2_provenance_retrieval_time_sql,
)
from api.ptg_serving.address.provenance import _redact_unproven_location_address as _redact_unproven_location_address
from api.ptg_serving.address.provenance import _selected_location_requests as _selected_location_requests
from api.ptg_serving.address.provenance import _unpaged_membership_location_sql as _unpaged_membership_location_sql
from api.ptg_serving.address.provenance import _valid_compact_run_date_sql as _valid_compact_run_date_sql
from api.ptg_serving.hydration.enrichment import _PTG2_UNIFIED_ADDRESS_COLUMNS as _PTG2_UNIFIED_ADDRESS_COLUMNS
from api.ptg_serving.hydration.enrichment import (
    _direct_provider_selected_address_join_sql as _direct_provider_selected_address_join_sql,
)
from api.ptg_serving.hydration.enrichment import _enriched_provider_rows_for_npis as _enriched_provider_rows_for_npis
from api.ptg_serving.hydration.enrichment import _filter_npis_by_taxonomy as _filter_npis_by_taxonomy
from api.ptg_serving.hydration.enrichment import (
    _inferred_taxonomy_is_only_provider_filter as _inferred_taxonomy_is_only_provider_filter,
)
from api.ptg_serving.hydration.enrichment import _is_cost_order_descending as _is_cost_order_descending
from api.ptg_serving.hydration.enrichment import (
    _is_inferred_taxonomy_only_provider_filter as _is_inferred_taxonomy_only_provider_filter,
)
from api.ptg_serving.hydration.enrichment import (
    _is_ptg2_provider_filter_requested as _is_ptg2_provider_filter_requested,
)
from api.ptg_serving.hydration.enrichment import _manifest_provider_predicates as _manifest_provider_predicates
from api.ptg_serving.hydration.enrichment import _provider_enrichment_address_sql as _provider_enrichment_address_sql
from api.ptg_serving.hydration.enrichment import _provider_enrichment_statement as _provider_enrichment_statement
from api.ptg_serving.hydration.enrichment import (
    _provider_taxonomy_summary_lateral_sql as _provider_taxonomy_summary_lateral_sql,
)
from api.ptg_serving.hydration.enrichment import (
    _ptg2_manifest_location_match_limit as _ptg2_manifest_location_match_limit,
)
from api.ptg_serving.hydration.enrichment import (
    _ptg2_manifest_rate_candidate_limit as _ptg2_manifest_rate_candidate_limit,
)
from api.ptg_serving.hydration.enrichment import _ptg2_manifest_serving_row_limit as _ptg2_manifest_serving_row_limit
from api.ptg_serving.hydration.enrichment import _taxonomy_rows_for_npis as _taxonomy_rows_for_npis
from api.ptg_serving.hydration.enrichment import _uses_geo_rate_prefix_selection as _uses_geo_rate_prefix_selection
from api.ptg_serving.hydration.enrichment import (
    _uses_oversized_cost_ordered_geo_gate as _uses_oversized_cost_ordered_geo_gate,
)
from api.ptg_serving.hydration.membership_rows import _finalize_location_rows as _finalize_location_rows
from api.ptg_serving.hydration.membership_rows import _membership_location_rows as _membership_location_rows
from api.ptg_serving.hydration.membership_rows import _membership_npi_rows as _membership_npi_rows
from api.ptg_serving.hydration.membership_sql import _membership_exact_scope_npis as _membership_exact_scope_npis
from api.ptg_serving.hydration.membership_sql import _membership_filter_sql as _membership_filter_sql
from api.ptg_serving.hydration.membership_sql import _membership_knn_prefilter_sql as _membership_knn_prefilter_sql
from api.ptg_serving.hydration.membership_sql import (
    _membership_location_filter_plan as _membership_location_filter_plan,
)
from api.ptg_serving.hydration.membership_sql import _membership_location_query as _membership_location_query
from api.ptg_serving.hydration.membership_sql import (
    _membership_location_taxonomy_index_sql as _membership_location_taxonomy_index_sql,
)
from api.ptg_serving.hydration.membership_sql import (
    _membership_projection_knn_prefilter_sql as _membership_projection_knn_prefilter_sql,
)
from api.ptg_serving.hydration.membership_sql import (
    _membership_scope_projection_sql as _membership_scope_projection_sql,
)
from api.ptg_serving.hydration.membership_sql import _membership_spatial_filter_sql as _membership_spatial_filter_sql
from api.ptg_serving.hydration.membership_sql import _membership_taxonomy_filters as _membership_taxonomy_filters
from api.ptg_serving.hydration.membership_templates import (
    _MEMBERSHIP_EXACT_NPI_SCOPE_LIMIT as _MEMBERSHIP_EXACT_NPI_SCOPE_LIMIT,
)
from api.ptg_serving.hydration.membership_templates import (
    _MEMBERSHIP_KNN_SPARSE_SCOPE_LIMIT as _MEMBERSHIP_KNN_SPARSE_SCOPE_LIMIT,
)
from api.ptg_serving.hydration.membership_templates import _MEMBERSHIP_LOCATION_KNN_SQL as _MEMBERSHIP_LOCATION_KNN_SQL
from api.ptg_serving.hydration.membership_templates import _MEMBERSHIP_LOCATION_SQL as _MEMBERSHIP_LOCATION_SQL
from api.ptg_serving.hydration.membership_templates import _MEMBERSHIP_NPI_SQL as _MEMBERSHIP_NPI_SQL
from api.ptg_serving.hydration.membership_templates import (
    _MEMBERSHIP_UNIFIED_ASSURED_LOCATION_SQL as _MEMBERSHIP_UNIFIED_ASSURED_LOCATION_SQL,
)
from api.ptg_serving.hydration.membership_templates import _enable_serial_knn_planning as _enable_serial_knn_planning
from api.ptg_serving.hydration.membership_templates import _has_rate_scope_group as _has_rate_scope_group
from api.ptg_serving.hydration.membership_templates import (
    _membership_address_assurance_sql as _membership_address_assurance_sql,
)
from api.ptg_serving.hydration.membership_templates import (
    _membership_address_table_for_request as _membership_address_table_for_request,
)
from api.ptg_serving.hydration.membership_templates import _membership_geo_sql as _membership_geo_sql
from api.ptg_serving.hydration.membership_templates import (
    _membership_inferred_taxonomy_filters as _membership_inferred_taxonomy_filters,
)
from api.ptg_serving.hydration.membership_templates import _membership_knn_order_sql as _membership_knn_order_sql
from api.ptg_serving.hydration.membership_templates import (
    _membership_location_parameters as _membership_location_parameters,
)
from api.ptg_serving.hydration.membership_templates import (
    _membership_taxonomy_index_sql as _membership_taxonomy_index_sql,
)
from api.ptg_serving.hydration.membership_templates import _MembershipLocationQuery as _MembershipLocationQuery
from api.ptg_serving.hydration.membership_templates import _ptg2_npi_scope_table as _ptg2_npi_scope_table
from api.ptg_serving.hydration.membership_templates import _restore_knn_planning as _restore_knn_planning
from api.ptg_serving.hydration.membership_templates import (
    _uses_npi_search_taxonomy_projection as _uses_npi_search_taxonomy_projection,
)
from api.ptg_serving.hydration.prices import _HYDRATION_DICTIONARY_ENTRY_BYTES as _HYDRATION_DICTIONARY_ENTRY_BYTES
from api.ptg_serving.hydration.prices import _HYDRATION_PAYLOAD_ENTRY_BYTES as _HYDRATION_PAYLOAD_ENTRY_BYTES
from api.ptg_serving.hydration.prices import _HYDRATION_PAYLOAD_MAP_BYTES as _HYDRATION_PAYLOAD_MAP_BYTES
from api.ptg_serving.hydration.prices import _HYDRATION_PRICE_BUCKET_BYTES as _HYDRATION_PRICE_BUCKET_BYTES
from api.ptg_serving.hydration.prices import _HYDRATION_PRICE_MAP_BYTES as _HYDRATION_PRICE_MAP_BYTES
from api.ptg_serving.hydration.prices import _HYDRATION_PRICE_MEMBERSHIP_BYTES as _HYDRATION_PRICE_MEMBERSHIP_BYTES
from api.ptg_serving.hydration.prices import _bounded_v3_price_hydration as _bounded_v3_price_hydration
from api.ptg_serving.hydration.prices import _budgeted_hydration_integer_keys as _budgeted_hydration_integer_keys
from api.ptg_serving.hydration.prices import (
    _decoded_version_three_dictionary_values as _decoded_version_three_dictionary_values,
)
from api.ptg_serving.hydration.prices import _prices_for_price_sets as _prices_for_price_sets
from api.ptg_serving.hydration.prices import _ptg2_manifest_filter_prices as _ptg2_manifest_filter_prices
from api.ptg_serving.hydration.prices import _required_price_cache_span as _required_price_cache_span
from api.ptg_serving.hydration.prices import (
    _required_version_three_dictionary_keys as _required_version_three_dictionary_keys,
)
from api.ptg_serving.hydration.prices import (
    _validate_version_three_price_memberships as _validate_version_three_price_memberships,
)
from api.ptg_serving.hydration.prices import _version_three_atom_key_bits as _version_three_atom_key_bits
from api.ptg_serving.hydration.prices import (
    _version_three_bounded_prices_by_key as _version_three_bounded_prices_by_key,
)
from api.ptg_serving.hydration.prices import _version_three_dictionary_entry as _version_three_dictionary_entry
from api.ptg_serving.hydration.prices import _version_three_dictionary_query as _version_three_dictionary_query
from api.ptg_serving.hydration.prices import _version_three_dictionary_values as _version_three_dictionary_values
from api.ptg_serving.hydration.prices import _version_three_payloads_by_atom_key as _version_three_payloads_by_atom_key
from api.ptg_serving.hydration.prices import _version_three_price_atom_constants as _version_three_price_atom_constants
from api.ptg_serving.hydration.prices import _version_three_price_atoms as _version_three_price_atoms
from api.ptg_serving.hydration.prices import _version_three_price_cache_layout as _version_three_price_cache_layout
from api.ptg_serving.hydration.prices import _version_three_price_hydration as _version_three_price_hydration
from api.ptg_serving.hydration.prices import (
    _version_three_price_hydration_for_keys as _version_three_price_hydration_for_keys,
)
from api.ptg_serving.hydration.prices import _version_three_price_memberships as _version_three_price_memberships
from api.ptg_serving.hydration.prices import _version_three_price_payload as _version_three_price_payload
from api.ptg_serving.hydration.prices import _version_three_price_rows as _version_three_price_rows
from api.ptg_serving.hydration.prices import _version_three_prices_by_key as _version_three_prices_by_key
from api.ptg_serving.hydration.prices import _VersionThreePriceHydration as _VersionThreePriceHydration
from api.ptg_serving.hydration.rate_merging import _PTG2_COST_ORDER_FIELDS as _PTG2_COST_ORDER_FIELDS
from api.ptg_serving.hydration.rate_merging import _append_unique_payload_value as _append_unique_payload_value
from api.ptg_serving.hydration.rate_merging import (
    _ensure_provider_rate_price_fields as _ensure_provider_rate_price_fields,
)
from api.ptg_serving.hydration.rate_merging import _initialize_provider_rate_group as _initialize_provider_rate_group
from api.ptg_serving.hydration.rate_merging import (
    _manifest_provider_procedure_fields as _manifest_provider_procedure_fields,
)
from api.ptg_serving.hydration.rate_merging import _manifest_provider_source_fields as _manifest_provider_source_fields
from api.ptg_serving.hydration.rate_merging import _merge_provider_rate_group as _merge_provider_rate_group
from api.ptg_serving.hydration.rate_merging import (
    _merge_provider_rates_for_request as _merge_provider_rates_for_request,
)
from api.ptg_serving.hydration.rate_merging import _merge_ptg2_provider_rate_items as _merge_ptg2_provider_rate_items
from api.ptg_serving.hydration.rate_merging import _merge_unique_payload_list as _merge_unique_payload_list
from api.ptg_serving.hydration.rate_merging import _payload_merge_key as _payload_merge_key
from api.ptg_serving.hydration.rate_merging import _provider_rate_option as _provider_rate_option
from api.ptg_serving.hydration.rate_merging import (
    _ptg2_address_verification_sort_value as _ptg2_address_verification_sort_value,
)
from api.ptg_serving.hydration.rate_merging import _ptg2_cost_sort_key as _ptg2_cost_sort_key
from api.ptg_serving.hydration.rate_merging import _ptg2_decimal_rate_sort_value as _ptg2_decimal_rate_sort_value
from api.ptg_serving.hydration.rate_merging import _ptg2_distance_sort_key as _ptg2_distance_sort_key
from api.ptg_serving.hydration.rate_merging import (
    _ptg2_provider_distance_sort_value as _ptg2_provider_distance_sort_value,
)
from api.ptg_serving.hydration.rate_merging import _ptg2_provider_price_sort_value as _ptg2_provider_price_sort_value
from api.ptg_serving.hydration.rate_merging import _ptg2_provider_rate_group_key as _ptg2_provider_rate_group_key
from api.ptg_serving.hydration.rate_merging import _refresh_provider_rate_counts as _refresh_provider_rate_counts
from api.ptg_serving.hydration.rate_merging import (
    _sort_ptg2_manifest_provider_items as _sort_ptg2_manifest_provider_items,
)
from api.ptg_serving.hydration.rate_merging import _source_code_variant_group_key as _source_code_variant_group_key
from api.ptg_serving.manifests.forward_pages import _PTG2_PAGE_SCAN_MAX_RAW_BYTES as _PTG2_PAGE_SCAN_MAX_RAW_BYTES
from api.ptg_serving.manifests.forward_pages import (
    _PTG2_PROVIDER_REVERSE_TEXT_FILTER_SQL as _PTG2_PROVIDER_REVERSE_TEXT_FILTER_SQL,
)
from api.ptg_serving.manifests.forward_pages import (
    _append_provider_reverse_text_filter as _append_provider_reverse_text_filter,
)
from api.ptg_serving.manifests.forward_pages import _claim_forward_page_capacity as _claim_forward_page_capacity
from api.ptg_serving.manifests.forward_pages import _exact_source_rate_fields as _exact_source_rate_fields
from api.ptg_serving.manifests.forward_pages import (
    _execute_manifest_reverse_code_rows as _execute_manifest_reverse_code_rows,
)
from api.ptg_serving.manifests.forward_pages import _manifest_code_group_rate_count as _manifest_code_group_rate_count
from api.ptg_serving.manifests.forward_pages import _manifest_code_rows_by_key as _manifest_code_rows_by_key
from api.ptg_serving.manifests.forward_pages import _manifest_response_row_order as _manifest_response_row_order
from api.ptg_serving.manifests.forward_pages import (
    _manifest_response_row_order_for_direction as _manifest_response_row_order_for_direction,
)
from api.ptg_serving.manifests.forward_pages import _ManifestCodeMergeScope as _ManifestCodeMergeScope
from api.ptg_serving.manifests.forward_pages import _ManifestCodeReadScope as _ManifestCodeReadScope
from api.ptg_serving.manifests.forward_pages import _ManifestCodeVariantRequest as _ManifestCodeVariantRequest
from api.ptg_serving.manifests.forward_pages import _ManifestReverseCodeRequest as _ManifestReverseCodeRequest
from api.ptg_serving.manifests.forward_pages import _materialize_full_shared_rows as _materialize_full_shared_rows
from api.ptg_serving.manifests.forward_pages import _raise_missing_v3_block as _raise_missing_v3_block
from api.ptg_serving.manifests.forward_pages import (
    _reserve_manifest_code_merge_capacity as _reserve_manifest_code_merge_capacity,
)
from api.ptg_serving.manifests.forward_pages import _shared_forward_response_row as _shared_forward_response_row
from api.ptg_serving.manifests.forward_pages import _shared_forward_row_window as _shared_forward_row_window
from api.ptg_serving.manifests.forward_pages import _SharedCodeRowsRequest as _SharedCodeRowsRequest
from api.ptg_serving.manifests.forward_pages import _SharedForwardSelection as _SharedForwardSelection
from api.ptg_serving.manifests.forward_pages import (
    _version_three_forward_lookup_hints as _version_three_forward_lookup_hints,
)
from api.ptg_serving.manifests.forward_pages import _version_three_forward_page_ids as _version_three_forward_page_ids
from api.ptg_serving.manifests.forward_pages import (
    _version_three_forward_page_payloads as _version_three_forward_page_payloads,
)
from api.ptg_serving.manifests.forward_pages import (
    _version_three_page_price_lookup_hints as _version_three_page_price_lookup_hints,
)
from api.ptg_serving.manifests.forward_pages import (
    _version_three_provider_code_entries as _version_three_provider_code_entries,
)
from api.ptg_serving.manifests.forward_pages import (
    _version_three_provider_counts_for_keys as _version_three_provider_counts_for_keys,
)
from api.ptg_serving.manifests.forward_pages import (
    _version_three_provider_pages_for_keys as _version_three_provider_pages_for_keys,
)
from api.ptg_serving.manifests.forward_pages import _VersionThreeReverseQuery as _VersionThreeReverseQuery
from api.ptg_serving.manifests.forward_rows import _full_shared_code_rows as _full_shared_code_rows
from api.ptg_serving.manifests.forward_rows import (
    _lookup_shared_forward_prefix_rows as _lookup_shared_forward_prefix_rows,
)
from api.ptg_serving.manifests.forward_rows import _lookup_shared_forward_rows as _lookup_shared_forward_rows
from api.ptg_serving.manifests.forward_rows import _manifest_code_merge_window as _manifest_code_merge_window
from api.ptg_serving.manifests.forward_rows import _manifest_reverse_code_rows as _manifest_reverse_code_rows
from api.ptg_serving.manifests.forward_rows import (
    _merge_manifest_code_variant_rows as _merge_manifest_code_variant_rows,
)
from api.ptg_serving.manifests.forward_rows import _read_manifest_code_groups as _read_manifest_code_groups
from api.ptg_serving.manifests.forward_rows import _read_manifest_code_merge as _read_manifest_code_merge
from api.ptg_serving.manifests.forward_rows import _selected_shared_forward_rows as _selected_shared_forward_rows
from api.ptg_serving.manifests.forward_rows import _shared_code_prefix_rows as _shared_code_prefix_rows
from api.ptg_serving.manifests.forward_rows import _shared_rows_for_code as _shared_rows_for_code
from api.ptg_serving.manifests.forward_rows import _shared_rows_for_scope as _shared_rows_for_scope
from api.ptg_serving.manifests.forward_rows import _version_three_forward_page_rows as _version_three_forward_page_rows
from api.ptg_serving.manifests.forward_rows import (
    _version_three_projected_code_rows as _version_three_projected_code_rows,
)
from api.ptg_serving.manifests.forward_rows import (
    _version_three_provider_filter_scope as _version_three_provider_filter_scope,
)
from api.ptg_serving.manifests.forward_rows import (
    _version_three_provider_filtered_page_rows as _version_three_provider_filtered_page_rows,
)
from api.ptg_serving.manifests.reverse import (
    _PTG2_VERSION_THREE_REVERSE_CODE_BATCH_SIZE as _PTG2_VERSION_THREE_REVERSE_CODE_BATCH_SIZE,
)
from api.ptg_serving.manifests.reverse import (
    _PTG2_VERSION_THREE_REVERSE_INITIAL_BATCH_SIZE as _PTG2_VERSION_THREE_REVERSE_INITIAL_BATCH_SIZE,
)
from api.ptg_serving.manifests.reverse import _filtered_reverse_candidates as _filtered_reverse_candidates
from api.ptg_serving.manifests.reverse import _FilteredReversePageState as _FilteredReversePageState
from api.ptg_serving.manifests.reverse import _has_single_plan_page_order as _has_single_plan_page_order
from api.ptg_serving.manifests.reverse import (
    _is_version_three_reverse_page_eligible as _is_version_three_reverse_page_eligible,
)
from api.ptg_serving.manifests.reverse import _load_version_three_page_projection as _load_version_three_page_projection
from api.ptg_serving.manifests.reverse import _next_version_three_code_batch_size as _next_version_three_code_batch_size
from api.ptg_serving.manifests.reverse import _version_three_candidate_batch as _version_three_candidate_batch
from api.ptg_serving.manifests.reverse import _version_three_candidate_rows as _version_three_candidate_rows
from api.ptg_serving.manifests.reverse import _version_three_code_batch_size as _version_three_code_batch_size
from api.ptg_serving.manifests.reverse import _version_three_exact_code_metadata as _version_three_exact_code_metadata
from api.ptg_serving.manifests.reverse import (
    _version_three_filtered_reverse_selection as _version_three_filtered_reverse_selection,
)
from api.ptg_serving.manifests.reverse import (
    _version_three_forward_entries_for_batch as _version_three_forward_entries_for_batch,
)
from api.ptg_serving.manifests.reverse import _version_three_ordered_page_entries as _version_three_ordered_page_entries
from api.ptg_serving.manifests.reverse import (
    _version_three_page_projection_scope as _version_three_page_projection_scope,
)
from api.ptg_serving.manifests.reverse import _version_three_page_window as _version_three_page_window
from api.ptg_serving.manifests.reverse import (
    _version_three_reverse_page_candidates as _version_three_reverse_page_candidates,
)
from api.ptg_serving.manifests.reverse import _version_three_reverse_page_rows as _version_three_reverse_page_rows
from api.ptg_serving.manifests.reverse import (
    _version_three_reverse_page_selection as _version_three_reverse_page_selection,
)
from api.ptg_serving.manifests.reverse import _version_three_reverse_rows as _version_three_reverse_rows
from api.ptg_serving.manifests.reverse import _version_three_reverse_scope as _version_three_reverse_scope
from api.ptg_serving.manifests.reverse import _version_three_reverse_selection as _version_three_reverse_selection
from api.ptg_serving.manifests.reverse import _version_three_row_window as _version_three_row_window
from api.ptg_serving.manifests.reverse import _version_three_scope_code_keys as _version_three_scope_code_keys
from api.ptg_serving.manifests.reverse import (
    _VersionThreeFilteredReverseSelection as _VersionThreeFilteredReverseSelection,
)
from api.ptg_serving.manifests.reverse import _VersionThreePageProjectionScope as _VersionThreePageProjectionScope
from api.ptg_serving.manifests.reverse import _VersionThreeReverseScope as _VersionThreeReverseScope
from api.ptg_serving.manifests.reverse import _VersionThreeReverseSelection as _VersionThreeReverseSelection
from api.ptg_serving.manifests.reverse import _VersionThreeRowWindow as _VersionThreeRowWindow
from api.ptg_serving.manifests.scope import (
    _PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT as _PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT,
)
from api.ptg_serving.manifests.scope import (
    _append_manifest_reported_code_filter as _append_manifest_reported_code_filter,
)
from api.ptg_serving.manifests.scope import _append_reported_code_system_filter as _append_reported_code_system_filter
from api.ptg_serving.manifests.scope import _append_reported_code_value_filter as _append_reported_code_value_filter
from api.ptg_serving.manifests.scope import _append_shared_snapshot_filter as _append_shared_snapshot_filter
from api.ptg_serving.manifests.scope import _canonical_code_metadata_row as _canonical_code_metadata_row
from api.ptg_serving.manifests.scope import _deduplicate_ptg2_manifest_ids as _deduplicate_ptg2_manifest_ids
from api.ptg_serving.manifests.scope import _external_catalog_lookup_pairs as _external_catalog_lookup_pairs
from api.ptg_serving.manifests.scope import _hydrate_provider_set_network_names as _hydrate_provider_set_network_names
from api.ptg_serving.manifests.scope import _normalized_plan_market_type as _normalized_plan_market_type
from api.ptg_serving.manifests.scope import _payload_schema as _payload_schema
from api.ptg_serving.manifests.scope import _provider_set_ids_for_keys as _provider_set_ids_for_keys
from api.ptg_serving.manifests.scope import _provider_set_keys_for_ids as _provider_set_keys_for_ids
from api.ptg_serving.manifests.scope import _provider_set_metadata_for_ids as _provider_set_metadata_for_ids
from api.ptg_serving.manifests.scope import _provider_set_metadata_from_fields as _provider_set_metadata_from_fields
from api.ptg_serving.manifests.scope import _ProviderSetGraphMetadata as _ProviderSetGraphMetadata
from api.ptg_serving.manifests.scope import _ptg2_manifest_id_bytes as _ptg2_manifest_id_bytes
from api.ptg_serving.manifests.scope import _ptg2_manifest_serving_content_hash as _ptg2_manifest_serving_content_hash
from api.ptg_serving.manifests.scope import _ptg2_reported_code_lookup_values as _ptg2_reported_code_lookup_values
from api.ptg_serving.manifests.scope import _require_strict_shared_v3 as _require_strict_shared_v3
from api.ptg_serving.manifests.scope import _required_logical_snapshot_id as _required_logical_snapshot_id
from api.ptg_serving.manifests.scope import _required_shared_snapshot_key as _required_shared_snapshot_key
from api.ptg_serving.manifests.scope import _required_source_count as _required_source_count
from api.ptg_serving.manifests.scope import _shared_plan_scope_table as _shared_plan_scope_table
from api.ptg_serving.manifests.scope import _shared_v3_code_scope_sql as _shared_v3_code_scope_sql
from api.ptg_serving.manifests.scope import _shared_v3_code_table as _shared_v3_code_table
from api.ptg_serving.manifests.scope import _shared_v3_price_attr_table as _shared_v3_price_attr_table
from api.ptg_serving.manifests.scope import _shared_v3_provider_group_table as _shared_v3_provider_group_table
from api.ptg_serving.manifests.scope import _shared_v3_provider_set_table as _shared_v3_provider_set_table
from api.ptg_serving.manifests.scope import _shared_v3_snapshot_scope_table as _shared_v3_snapshot_scope_table
from api.ptg_serving.manifests.scope import _v4_prefix_query_fragments as _v4_prefix_query_fragments
from api.ptg_serving.v4_graph.lookups import _cold_npi_members_by_set as _cold_npi_members_by_set
from api.ptg_serving.v4_graph.lookups import (
    _cold_provider_npi_member_ids_by_set as _cold_provider_npi_member_ids_by_set,
)
from api.ptg_serving.v4_graph.lookups import _limited_graph_member_ids_by_set as _limited_graph_member_ids_by_set
from api.ptg_serving.v4_graph.lookups import _manifest_sets_by_group as _manifest_sets_by_group
from api.ptg_serving.v4_graph.lookups import _provider_npi_member_ids_by_set as _provider_npi_member_ids_by_set
from api.ptg_serving.v4_graph.lookups import _provider_npis_for_sets as _provider_npis_for_sets
from api.ptg_serving.v4_graph.lookups import _shared_graph_members_by_id as _shared_graph_members_by_id
from api.ptg_serving.v4_graph.lookups import _shared_graph_members_for_id as _shared_graph_members_for_id
from api.ptg_serving.v4_graph.lookups import _shared_graph_members_many as _shared_graph_members_many
from api.ptg_serving.v4_graph.lookups import _shared_group_ids_for_set_keys as _shared_group_ids_for_set_keys
from api.ptg_serving.v4_graph.lookups import _shared_rate_provider_groups as _shared_rate_provider_groups
from api.ptg_serving.v4_graph.lookups import _shared_rate_scope as _shared_rate_scope
from api.ptg_serving.v4_graph.lookups import _v4_projected_graph_identity_maps as _v4_projected_graph_identity_maps
from api.ptg_serving.v4_graph.lookups import _v4_shared_graph_members_many as _v4_shared_graph_members_many
from api.ptg_serving.v4_graph.primitives import _HYDRATION_DICTIONARY_MAP_BYTES as _HYDRATION_DICTIONARY_MAP_BYTES
from api.ptg_serving.v4_graph.primitives import _HYDRATION_KEY_SET_BYTES as _HYDRATION_KEY_SET_BYTES
from api.ptg_serving.v4_graph.primitives import _bounded_shared_forward_entries as _bounded_shared_forward_entries
from api.ptg_serving.v4_graph.primitives import _collect_limited_graph_batch as _collect_limited_graph_batch
from api.ptg_serving.v4_graph.primitives import _is_price_filter_match as _is_price_filter_match
from api.ptg_serving.v4_graph.primitives import _is_v4_group_prefix_complete as _is_v4_group_prefix_complete
from api.ptg_serving.v4_graph.primitives import _is_v4_reverse_scope_cheaper as _is_v4_reverse_scope_cheaper
from api.ptg_serving.v4_graph.primitives import _load_v4_component_sources as _load_v4_component_sources
from api.ptg_serving.v4_graph.primitives import _load_v4_source_groups as _load_v4_source_groups
from api.ptg_serving.v4_graph.primitives import _merge_sorted_group_keys as _merge_sorted_group_keys
from api.ptg_serving.v4_graph.primitives import _normalized_optional_integer_keys as _normalized_optional_integer_keys
from api.ptg_serving.v4_graph.primitives import (
    _normalized_projection_member_limit as _normalized_projection_member_limit,
)
from api.ptg_serving.v4_graph.primitives import _projected_members_by_owner as _projected_members_by_owner
from api.ptg_serving.v4_graph.primitives import _provider_cache_snapshot_key as _provider_cache_snapshot_key
from api.ptg_serving.v4_graph.primitives import _ptg2_build_rate_scope as _ptg2_build_rate_scope
from api.ptg_serving.v4_graph.primitives import _ptg2_npi_from_member_id as _ptg2_npi_from_member_id
from api.ptg_serving.v4_graph.primitives import _ptg2_npi_member_id as _ptg2_npi_member_id
from api.ptg_serving.v4_graph.primitives import _ptg2_price_atom_attr_specs as _ptg2_price_atom_attr_specs
from api.ptg_serving.v4_graph.primitives import _require_legacy_projection_bound as _require_legacy_projection_bound
from api.ptg_serving.v4_graph.primitives import (
    _shared_provider_group_ids_for_keys as _shared_provider_group_ids_for_keys,
)
from api.ptg_serving.v4_graph.primitives import (
    _shared_provider_group_keys_for_ids as _shared_provider_group_keys_for_ids,
)
from api.ptg_serving.v4_graph.primitives import _shared_rate_code_rows as _shared_rate_code_rows
from api.ptg_serving.v4_graph.primitives import _translated_graph_members as _translated_graph_members
from api.ptg_serving.v4_graph.primitives import _uses_negotiated_rate_only_filter as _uses_negotiated_rate_only_filter
from api.ptg_serving.v4_graph.primitives import _v4_group_npi_lookup as _v4_group_npi_lookup
from api.ptg_serving.v4_graph.primitives import _v4_npi_prefix_digest as _v4_npi_prefix_digest
from api.ptg_serving.v4_graph.primitives import _v4_npi_projection_relations as _v4_npi_projection_relations
from api.ptg_serving.v4_graph.primitives import _v4_sets_from_first_members as _v4_sets_from_first_members
from api.ptg_serving.v4_graph.primitives import _v4_single_npi_reverse_sets as _v4_single_npi_reverse_sets
from api.ptg_serving.v4_graph.primitives import _V4GraphReadBounds as _V4GraphReadBounds
from api.ptg_serving.v4_graph.primitives import _V4GroupPrefixRound as _V4GroupPrefixRound
from api.ptg_serving.v4_graph.primitives import _V4HotPrefixLimits as _V4HotPrefixLimits
from api.ptg_serving.v4_graph.primitives import _V4NpiGroupSources as _V4NpiGroupSources
from api.ptg_serving.v4_graph.primitives import _V4NpiPrefixState as _V4NpiPrefixState
from api.ptg_serving.v4_graph.primitives import _V4NpiProjection as _V4NpiProjection
from api.ptg_serving.v4_graph.primitives import _V4NpiSourceMetadata as _V4NpiSourceMetadata
from api.ptg_serving.v4_graph.primitives import _V4SetGroupSources as _V4SetGroupSources
from api.ptg_serving.v4_graph.projection import _active_v4_group_batch as _active_v4_group_batch
from api.ptg_serving.v4_graph.projection import _append_v4_group_npis as _append_v4_group_npis
from api.ptg_serving.v4_graph.projection import _bounded_v4_prefix_round as _bounded_v4_prefix_round
from api.ptg_serving.v4_graph.projection import _cache_provider_npi_prefix as _cache_provider_npi_prefix
from api.ptg_serving.v4_graph.projection import _cached_provider_npi_prefixes as _cached_provider_npi_prefixes
from api.ptg_serving.v4_graph.projection import _index_new_v4_groups as _index_new_v4_groups
from api.ptg_serving.v4_graph.projection import _legacy_graph_member_ids as _legacy_graph_member_ids
from api.ptg_serving.v4_graph.projection import _legacy_graph_owner_keys as _legacy_graph_owner_keys
from api.ptg_serving.v4_graph.projection import _load_v4_group_sources as _load_v4_group_sources
from api.ptg_serving.v4_graph.projection import _load_v4_npi_projection as _load_v4_npi_projection
from api.ptg_serving.v4_graph.projection import _mark_v4_prefix_completion as _mark_v4_prefix_completion
from api.ptg_serving.v4_graph.projection import _merge_v4_source_groups as _merge_v4_source_groups
from api.ptg_serving.v4_graph.projection import (
    _provider_group_ids_for_key_members as _provider_group_ids_for_key_members,
)
from api.ptg_serving.v4_graph.projection import _resolve_v4_npi_member_ids as _resolve_v4_npi_member_ids
from api.ptg_serving.v4_graph.projection import (
    _shared_forward_entries_for_code_rows as _shared_forward_entries_for_code_rows,
)
from api.ptg_serving.v4_graph.projection import _shared_rate_code_scope_rows as _shared_rate_code_scope_rows
from api.ptg_serving.v4_graph.projection import _v4_group_batch_member_limit as _v4_group_batch_member_limit
from api.ptg_serving.v4_graph.sources import _v4_group_npis as _v4_group_npis
from api.ptg_serving.v4_graph.sources import _v4_group_prefix_for_set as _v4_group_prefix_for_set
from api.ptg_serving.v4_graph.sources import _v4_group_source_owner_keys as _v4_group_source_owner_keys
from api.ptg_serving.v4_graph.sources import _v4_group_source_scopes as _v4_group_source_scopes
from api.ptg_serving.v4_graph.sources import _v4_hot_prefix_limits as _v4_hot_prefix_limits
from api.ptg_serving.v4_graph.sources import _v4_initial_projection_read_bounds as _v4_initial_projection_read_bounds
from api.ptg_serving.v4_graph.sources import _v4_members_via_projection as _v4_members_via_projection
from api.ptg_serving.v4_graph.sources import _v4_npi_batch_size as _v4_npi_batch_size
from api.ptg_serving.v4_graph.sources import _v4_npi_groups as _v4_npi_groups
from api.ptg_serving.v4_graph.sources import _v4_npi_scope as _v4_npi_scope
from api.ptg_serving.v4_graph.sources import _v4_npi_source_metadata as _v4_npi_source_metadata
from api.ptg_serving.v4_graph.sources import _v4_npi_targets_by_set as _v4_npi_targets_by_set
from api.ptg_serving.v4_graph.sources import _v4_override_metadata_by_key as _v4_override_metadata_by_key
from api.ptg_serving.v4_graph.sources import _v4_pattern_members_for_sets as _v4_pattern_members_for_sets
from api.ptg_serving.v4_graph.sources import _v4_second_hop_read_bounds as _v4_second_hop_read_bounds
from api.ptg_serving.v4_graph.sources import _v4_sets_by_npi_reverse as _v4_sets_by_npi_reverse
from api.ptg_serving.v4_graph.sources import _v4_sets_from_projection as _v4_sets_from_projection
from api.ptg_serving.v4_graph.sources import _v4_source_scope as _v4_source_scope
from api.ptg_serving.v4_graph.traversal import _apply_v4_npi_prefix_overrides as _apply_v4_npi_prefix_overrides
from api.ptg_serving.v4_graph.traversal import _collect_v4_npi_batches as _collect_v4_npi_batches
from api.ptg_serving.v4_graph.traversal import _legacy_shared_graph_members_many as _legacy_shared_graph_members_many
from api.ptg_serving.v4_graph.traversal import _load_v4_npi_group_sources as _load_v4_npi_group_sources
from api.ptg_serving.v4_graph.traversal import _load_v4_pattern_set_group_sources as _load_v4_pattern_set_group_sources
from api.ptg_serving.v4_graph.traversal import _read_v4_group_prefixes as _read_v4_group_prefixes
from api.ptg_serving.v4_graph.traversal import _scoped_rate_provider_set_keys as _scoped_rate_provider_set_keys
from api.ptg_serving.v4_graph.traversal import _shared_rate_provider_set_keys as _shared_rate_provider_set_keys
from api.ptg_serving.v4_graph.traversal import _v4_groups_via_sources as _v4_groups_via_sources
from api.ptg_serving.v4_graph.traversal import _v4_members_through_projection as _v4_members_through_projection
from api.ptg_serving.v4_graph.traversal import _v4_npi_prefixes_by_set as _v4_npi_prefixes_by_set
from api.ptg_serving.v4_graph.traversal import _v4_reverse_members_for_sets as _v4_reverse_members_for_sets
from api.ptg_serving.v4_graph.traversal import _v4_scoped_reverse_sets as _v4_scoped_reverse_sets
from api.ptg_serving.v4_graph.traversal import (
    _v4_set_group_members_through_sources as _v4_set_group_members_through_sources,
)
from api.ptg_serving.v4_graph.traversal import _v4_sets_by_normalized_npis as _v4_sets_by_normalized_npis
from api.ptg_serving.v4_graph.traversal import _v4_sets_by_npi as _v4_sets_by_npi
from api.ptg_serving.v4_graph.traversal import _walk_v4_npi_prefixes as _walk_v4_npi_prefixes
from db.connection import db as sa_db
from process.ptg_parts.ptg2_candidate_attestation import (
    PTG2_CANDIDATE_ATTESTATION_SUPPORTED_CONTRACTS,
)
from process.ptg_parts.ptg2_manifest_artifacts import ManifestReadLimitError as ManifestReadLimitError
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError
from process.ptg_parts.ptg2_shared_blocks import PTG2_V3_SHARED_GENERATION
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_NPI_PREFIX_TABLE as PTG2_V4_NPI_PREFIX_TABLE
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_SHARED_GENERATION
from process.ptg_parts.ptg2_v4_taxonomy_candidates import (
    V4InferredTaxonomyProjectionRule,
    inferred_provider_taxonomy_rule_digest,
    load_v4_inferred_taxonomy_candidates,
    resolve_inferred_taxonomy_projection_rule_manifest,
)


def _ptg2_manifest_provider_procedure_item(
    *,
    npi: int,
    serving_data: dict[str, Any],
    prices: list[dict[str, Any]],
    procedure_detail: dict[str, Any],
    provider_context: dict[str, Any] | None,
    args: dict[str, Any],
) -> dict[str, Any]:
    """Shape one provider and negotiated-price match into an API result item."""
    reported_code = serving_data.get("reported_code")
    reported_system = serving_data.get("reported_code_system")
    is_exact_source_mode = normalize_ptg2_mode(args.get("mode")) == PTG2_MODE_EXACT_SOURCE
    source_procedure_name = serving_data.get("source_procedure_name")
    source_procedure_description = serving_data.get("source_procedure_description")
    exact_source_fields = _exact_source_rate_fields(
        reported_code_system=reported_system,
        reported_code=reported_code,
        negotiation_arrangement=serving_data.get("negotiation_arrangement"),
        billing_code_type_version=serving_data.get("billing_code_type_version"),
        source_name=source_procedure_name,
        source_description=source_procedure_description,
        network_names=serving_data.get("network_names"),
        price_response_fields=_price_response_fields(prices),
    )
    provider_item_by_field = dict(provider_context or {})
    provider_item_by_field.update(
        {
            **_manifest_provider_procedure_fields(
                serving_data,
                procedure_detail,
                npi=npi,
                is_exact_source_mode=is_exact_source_mode,
            ),
            **exact_source_fields,
            **_manifest_provider_source_fields(serving_data, args),
        }
    )
    return _compact_item_from_row(provider_item_by_field, args)


@dataclass
class _GraphLocationCandidates:
    location_rows: list[dict[str, Any]]
    provider_set_keys_by_npi: dict[int, set[int]]
    taxonomy_filtered: bool = False


async def _legacy_set_keys_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    normalized_npis: tuple[int, ...],
    allowed_provider_set_keys: frozenset[int],
) -> dict[int, set[int]]:
    """Intersect legacy NPI groups with one exact provider-set scope."""

    shared_snapshot_key = _required_shared_snapshot_key(serving_tables)
    group_keys_by_npi = await lookup_shared_graph_members_from_db(
        session,
        shared_snapshot_key,
        PTG2_V3_GRAPH_NPI_TO_GROUP,
        normalized_npis,
        schema_name=_payload_schema(serving_tables),
    )
    group_keys = tuple(
        sorted({int(group_key) for npi_group_keys in group_keys_by_npi.values() for group_key in npi_group_keys})
    )
    if not group_keys:
        return {}
    provider_set_keys_by_group = await lookup_shared_graph_members_from_db(
        session,
        shared_snapshot_key,
        PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
        group_keys,
        schema_name=_payload_schema(serving_tables),
    )
    if set(provider_set_keys_by_group) != set(group_keys):
        raise PTG2ManifestArtifactError("PTG2 shared graph is missing a group-to-provider-set owner")
    return {
        npi: matches
        for npi in normalized_npis
        if (
            matches := {
                int(provider_set_key)
                for group_key in group_keys_by_npi.get(npi, ())
                for provider_set_key in provider_set_keys_by_group.get(int(group_key), ())
                if int(provider_set_key) in allowed_provider_set_keys
            }
        )
    }


async def _shared_provider_set_keys_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    candidate_npis: Iterable[int],
    rate_provider_set_keys: Iterable[int],
    *,
    max_members: int | None = None,
) -> dict[int, set[int]]:
    """Intersect candidate NPIs with a rate scope using dense graph keys."""

    normalized_npis = tuple(sorted({int(npi) for npi in candidate_npis}))
    allowed_provider_set_keys = frozenset(int(provider_set_key) for provider_set_key in rate_provider_set_keys)
    if not normalized_npis or not allowed_provider_set_keys:
        return {}
    if serving_tables.uses_v4_graph:
        return {
            npi: set(provider_set_keys)
            for npi, provider_set_keys in (
                await _v4_sets_by_npi(
                    session,
                    serving_tables,
                    normalized_npis,
                    allowed_provider_set_keys=allowed_provider_set_keys,
                    max_members=max_members,
                )
            ).items()
            if provider_set_keys
        }
    return await _legacy_set_keys_by_npi(
        session,
        serving_tables,
        normalized_npis,
        allowed_provider_set_keys,
    )


async def _append_rate_matched_locations(
    session,
    serving_tables: PTG2ServingTables,
    rate_provider_set_keys: frozenset[int],
    candidate_location_rows: list[dict[str, Any]],
    matched_location_rows: list[dict[str, Any]],
    provider_set_keys_by_npi: dict[int, set[int]],
    seen_candidate_npis: set[int],
) -> int:
    """Append locations whose dense NPI graph intersects the rate scope."""
    new_location_rows = [
        location
        for location in candidate_location_rows
        if location.get("npi") not in (None, "") and int(location["npi"]) not in seen_candidate_npis
    ]
    if not new_location_rows:
        return 0
    prior_match_count = len(matched_location_rows)
    seen_candidate_npis.update(int(location["npi"]) for location in new_location_rows)
    matches_by_npi = await _shared_provider_set_keys_by_npi(
        session,
        serving_tables,
        (int(location["npi"]) for location in new_location_rows),
        rate_provider_set_keys,
    )
    for location_data in new_location_rows:
        npi = int(location_data["npi"])
        matching_provider_set_keys = matches_by_npi.get(npi, set())
        if matching_provider_set_keys:
            provider_set_keys_by_npi[npi].update(matching_provider_set_keys)
            matched_location_rows.append(location_data)
    return len(matched_location_rows) - prior_match_count


async def _direct_group_ids_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    rate_scope: _ManifestRateScope,
) -> dict[int, set[str]] | None:
    """Expand a bounded rate group scope directly into its member NPIs."""
    if not rate_scope.group_ids or len(rate_scope.group_ids) > 1024:
        return None
    member_ids_by_group = await _shared_graph_members_by_id(
        session,
        serving_tables,
        "provider_group_npi",
        rate_scope.group_ids,
    )
    group_ids_by_npi: dict[int, set[str]] = defaultdict(set)
    for group_id, member_ids in member_ids_by_group.items():
        for member_id in member_ids:
            npi = _ptg2_npi_from_member_id(member_id)
            if npi is not None:
                group_ids_by_npi[npi].add(group_id)
    return group_ids_by_npi if len(group_ids_by_npi) <= 200_000 else None


@dataclass
class _GraphLocationProbeState:
    matched_location_rows: list[dict[str, Any]] = field(default_factory=list)
    provider_set_keys_by_npi: dict[int, set[int]] = field(default_factory=lambda: defaultdict(set))
    seen_candidate_npis: set[int] = field(default_factory=set)
    filtered_candidates: _GraphLocationCandidates | None = None
    provider_set_coverage_required: bool = False

    def _retain_provider_set_witnesses(self) -> None:
        """Keep the first geo-qualified witness for each priced provider set."""

        covered_provider_set_keys: set[int] = set()
        witness_location_rows: list[dict[str, Any]] = []
        witness_provider_set_keys_by_npi: dict[int, set[int]] = {}
        for location_data in self.matched_location_rows:
            npi = int(location_data["npi"])
            uncovered_provider_set_keys = set(self.provider_set_keys_by_npi.get(npi, ())).difference(
                covered_provider_set_keys
            )
            if not uncovered_provider_set_keys:
                continue
            witness_location_rows.append(location_data)
            witness_provider_set_keys_by_npi[npi] = uncovered_provider_set_keys
            covered_provider_set_keys.update(uncovered_provider_set_keys)
        self.matched_location_rows = witness_location_rows
        self.provider_set_keys_by_npi = defaultdict(
            set,
            witness_provider_set_keys_by_npi,
        )

    def covered_provider_set_keys(self) -> set[int]:
        """Return priced provider sets proven to have a qualifying location."""

        return {
            int(provider_set_key)
            for provider_set_keys in self.provider_set_keys_by_npi.values()
            for provider_set_key in provider_set_keys
        }

    async def has_enough_after_append(
        self,
        session,
        serving_tables: PTG2ServingTables,
        args: dict[str, Any],
        rate_provider_set_keys: frozenset[int],
        candidate_location_rows: list[dict[str, Any]],
        *,
        taxonomy_filter_requested: bool,
        candidate_limit: int,
    ) -> bool:
        """Add one ordered address prefix and report when enough matches exist."""
        appended_count = await _append_rate_matched_locations(
            session,
            serving_tables,
            rate_provider_set_keys,
            candidate_location_rows,
            self.matched_location_rows,
            self.provider_set_keys_by_npi,
            self.seen_candidate_npis,
        )
        if self.provider_set_coverage_required:
            if taxonomy_filter_requested:
                raise PTG2ManifestArtifactError("PTG2 provider-set coverage cannot bypass a taxonomy filter")
            self._retain_provider_set_witnesses()
            return rate_provider_set_keys.issubset(self.covered_provider_set_keys())
        if not appended_count:
            return False
        current_candidates = _GraphLocationCandidates(
            self.matched_location_rows,
            dict(self.provider_set_keys_by_npi),
        )
        if not taxonomy_filter_requested:
            return len(self.matched_location_rows) >= candidate_limit
        self.filtered_candidates = await _taxonomy_filtered_candidates(
            session,
            args,
            current_candidates,
            candidate_limit,
        )
        return len(self.filtered_candidates.location_rows) >= candidate_limit

    def observed_match_count(
        self,
        *,
        taxonomy_filter_requested: bool,
    ) -> int:
        """Return matches relevant to the next density projection."""
        if self.provider_set_coverage_required:
            return len(self.covered_provider_set_keys())
        if taxonomy_filter_requested and self.filtered_candidates is not None:
            return len(self.filtered_candidates.location_rows)
        return len(self.matched_location_rows)

    def required_match_count(
        self,
        rate_provider_set_keys: frozenset[int],
        candidate_limit: int,
    ) -> int:
        """Return the exact target for the active traversal mode."""

        if self.provider_set_coverage_required:
            return len(rate_provider_set_keys)
        return candidate_limit

    def raise_unproven_bound(self) -> None:
        """Raise the typed failure for an unconsumed address source."""

        if self.provider_set_coverage_required:
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")
        raise PTG2ManifestArtifactError("PTG2 location traversal reached its configured exactness bound")

    def result(self, *, taxonomy_filter_requested: bool) -> _GraphLocationCandidates:
        """Build the final candidate view after the bounded probe loop."""
        if taxonomy_filter_requested:
            return self.filtered_candidates or _GraphLocationCandidates([], {}, taxonomy_filtered=True)
        return _GraphLocationCandidates(
            self.matched_location_rows,
            dict(self.provider_set_keys_by_npi),
        )


def _graph_location_probe_batch_size(
    candidate_limit: int,
    *,
    taxonomy_filter_requested: bool,
) -> int:
    """Choose a bounded first probe that accounts for sparse taxonomies."""
    batch_size = min(max((candidate_limit * 3 + 1) // 2, 64), 1000)
    if taxonomy_filter_requested:
        return min(max(batch_size, candidate_limit * 16), 2000)
    return batch_size


def _next_graph_location_probe_limit(
    current_limit: int,
    *,
    batch_size: int,
    max_candidates: int,
    observed_matches: int,
    required_matches: int,
) -> int:
    """Grow a prefix probe from observed match density without changing its result set."""
    current_limit = max(int(current_limit), 1)
    batch_size = max(int(batch_size), 1)
    max_candidates = max(int(max_candidates), current_limit)
    minimum_growth = max(current_limit * 2, current_limit + batch_size)
    if observed_matches <= 0:
        proposed_limit = current_limit * 4
    else:
        required_matches = max(int(required_matches), 1)
        projected_limit = (current_limit * required_matches + int(observed_matches) - 1) // int(observed_matches)
        proposed_limit = projected_limit + max(projected_limit // 4, batch_size)
    return min(max(minimum_growth, proposed_limit), current_limit * 8, max_candidates)


def _is_graph_location_source_exhausted(
    candidate_location_rows: Sequence[dict[str, Any]],
    probe_limit: int,
) -> bool:
    """Return whether a location probe consumed the full available source."""
    if "_ptg_source_exhausted" in candidate_location_rows[0]:
        return bool(candidate_location_rows[0].get("_ptg_source_exhausted"))
    return len(candidate_location_rows) < probe_limit


def _graph_location_probe_setup(
    candidate_limit: int,
    batch_size: int,
    require_provider_set_coverage: bool,
) -> tuple[int, bool, _GraphLocationProbeState]:
    """Return the cap, rejection policy, and request-scoped probe state."""
    configured_match_limit = _ptg2_manifest_location_match_limit()
    return (
        max(configured_match_limit * 20, batch_size),
        candidate_limit > configured_match_limit and not require_provider_set_coverage,
        _GraphLocationProbeState(provider_set_coverage_required=require_provider_set_coverage),
    )


def _advance_unproven_graph_probe(
    probe_state: _GraphLocationProbeState,
    rate_provider_set_keys: frozenset[int],
    *,
    probe_limit: int,
    batch_size: int,
    max_candidates: int,
    candidate_limit: int,
    taxonomy_filter_requested: bool,
    should_reject_unproven_expansion: bool,
) -> int:
    """Advance a bounded graph probe or reject an unprovable expansion."""
    if should_reject_unproven_expansion:
        raise PTG2LocationScopeError(
            "Cost-ordered geographic provider search is too broad for exact "
            "online expansion. Narrow the ZIP radius, add an NPI or provider "
            "taxonomy filter, or set order_by=distance."
        )
    if probe_limit >= max_candidates:
        probe_state.raise_unproven_bound()
    return _next_graph_location_probe_limit(
        probe_limit,
        batch_size=batch_size,
        max_candidates=max_candidates,
        observed_matches=probe_state.observed_match_count(
            taxonomy_filter_requested=taxonomy_filter_requested,
        ),
        required_matches=probe_state.required_match_count(
            rate_provider_set_keys,
            candidate_limit,
        ),
    )


async def _paged_graph_candidates(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_provider_set_keys: frozenset[int],
    candidate_limit: int,
    *,
    require_provider_set_coverage: bool = False,
) -> _GraphLocationCandidates | None:
    """Scan indexed addresses in bounded pages and reverse-check graph membership."""
    is_provider_filter_requested = _is_ptg2_provider_filter_requested(args)
    batch_size = _graph_location_probe_batch_size(
        candidate_limit, taxonomy_filter_requested=is_provider_filter_requested
    )
    max_candidates, should_reject_unproven_expansion, probe_state = _graph_location_probe_setup(
        candidate_limit, batch_size, require_provider_set_coverage
    )
    probe_limit = batch_size
    while probe_limit <= max_candidates:
        candidate_location_rows = await _membership_location_rows(
            session,
            serving_tables,
            args,
            candidate_npis=None,
            limit=probe_limit,
            offset=0,
        )
        if candidate_location_rows is None:
            return None
        if not candidate_location_rows:
            break
        has_enough_matches = await probe_state.has_enough_after_append(
            session,
            serving_tables,
            args,
            rate_provider_set_keys,
            candidate_location_rows,
            taxonomy_filter_requested=is_provider_filter_requested,
            candidate_limit=candidate_limit,
        )
        if has_enough_matches:
            return probe_state.result(taxonomy_filter_requested=is_provider_filter_requested)
        if _is_graph_location_source_exhausted(candidate_location_rows, probe_limit):
            break
        probe_limit = _advance_unproven_graph_probe(
            probe_state,
            rate_provider_set_keys,
            probe_limit=probe_limit,
            batch_size=batch_size,
            max_candidates=max_candidates,
            candidate_limit=candidate_limit,
            taxonomy_filter_requested=is_provider_filter_requested,
            should_reject_unproven_expansion=should_reject_unproven_expansion,
        )
    return probe_state.result(taxonomy_filter_requested=is_provider_filter_requested)


async def _graph_location_candidates(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_provider_set_keys: frozenset[int],
    candidate_limit: int,
    *,
    require_provider_set_coverage: bool = False,
) -> _GraphLocationCandidates | None:
    """Resolve nearby NPIs before intersecting the dense rate scope."""

    return await _paged_graph_candidates(
        session,
        serving_tables,
        args,
        rate_provider_set_keys,
        candidate_limit,
        require_provider_set_coverage=require_provider_set_coverage,
    )


async def _taxonomy_filtered_candidates(
    session,
    args: dict[str, Any],
    candidates: _GraphLocationCandidates,
    candidate_limit: int,
) -> _GraphLocationCandidates:
    """Apply provider taxonomy filters after graph membership resolution."""
    if candidates.taxonomy_filtered:
        return candidates
    if not candidates.location_rows:
        return _GraphLocationCandidates([], {}, taxonomy_filtered=True)
    matching_npis = set(
        await _filter_npis_by_taxonomy(
            session,
            args,
            tuple(int(location["npi"]) for location in candidates.location_rows),
            limit=len(candidates.location_rows),
        )
    )
    filtered_location_rows = [
        location for location in candidates.location_rows if int(location["npi"]) in matching_npis
    ][:candidate_limit]
    filtered_provider_set_keys_by_npi = {
        int(location["npi"]): candidates.provider_set_keys_by_npi.get(int(location["npi"]), set())
        for location in filtered_location_rows
    }
    return _GraphLocationCandidates(
        filtered_location_rows,
        filtered_provider_set_keys_by_npi,
        taxonomy_filtered=True,
    )


def _graph_provider_data(
    location_data: dict[str, Any],
    enriched_data: dict[str, Any] | None,
    location_source: str,
    *,
    min_address_sources=0,
) -> dict[str, Any]:
    """Keep a filtered office atomic; preserve richer contacts for ordinary reads."""
    npi = int(location_data["npi"])
    provider_data_map = dict(enriched_data or {"npi": npi, "provider_name": "TiC provider"})
    location_fields = ("distance_miles", "location_hash")
    is_address_unproven = location_data.get(_PTG_UNPROVEN_ADDRESS_MARKER) is True
    if is_address_unproven:
        provider_data_map.update(
            {
                "state": None,
                "city": None,
                "zip5": None,
                "address_payload": json.dumps({}),
            }
        )
    elif (
        min_address_sources
        or _has_street_address_payload(location_data.get("address_payload"))
        or not _has_street_address_payload(provider_data_map.get("address_payload"))
    ):
        location_fields += ("state", "city", "zip5", "address_payload")
    provider_data_map.update({field: location_data.get(field) for field in location_fields})
    if is_address_unproven:
        provider_data_map.update({field: None for field in _PTG_LOCATION_CONTACT_FIELDS})
    else:
        provider_data_map.update(
            {
                field: location_data.get(field)
                for field in _PTG_LOCATION_CONTACT_FIELDS
                if min_address_sources or location_data.get(field) is not None
            }
        )
    provider_data_map["location_source"] = location_source
    provider_data_map["location_confidence_code"] = location_source
    return provider_data_map


def _has_street_address_payload(address_payload: Any) -> bool:
    if not address_payload:
        return False
    try:
        address_data = json.loads(address_payload) if isinstance(address_payload, str) else address_payload
    except TypeError, json.JSONDecodeError:
        return False
    if not isinstance(address_data, dict):
        return False
    return bool(str(address_data.get("first_line") or "").strip())


def _graph_providers_by_set(
    candidates: _GraphLocationCandidates,
    provider_data_by_npi: dict[int, dict[str, Any]],
    provider_set_ids_by_key: Mapping[int, str],
    location_source: str,
    *,
    min_address_sources=0,
) -> tuple[set[str], dict[str, list[dict[str, Any]]]]:
    """Project matched dense provider-set keys onto response IDs."""
    provider_set_ids: set[str] = set()
    providers_by_set: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen_npis_by_set: dict[str, set[int]] = defaultdict(set)
    for location_data in candidates.location_rows:
        npi = int(location_data["npi"])
        provider_data = _graph_provider_data(
            location_data,
            provider_data_by_npi.get(npi),
            location_source,
            **({"min_address_sources": min_address_sources} if min_address_sources else {}),
        )
        for provider_set_key in candidates.provider_set_keys_by_npi.get(npi, ()):
            provider_set_id = provider_set_ids_by_key.get(int(provider_set_key))
            if provider_set_id is None:
                continue
            if npi in seen_npis_by_set[provider_set_id]:
                continue
            seen_npis_by_set[provider_set_id].add(npi)
            provider_set_ids.add(provider_set_id)
            providers_by_set[provider_set_id].append(provider_data)
    return provider_set_ids, dict(providers_by_set)


async def _project_graph_candidates(
    session,
    serving_tables: PTG2ServingTables,
    candidates: _GraphLocationCandidates,
    *,
    plan_id: str,
    snapshot_id: str | None,
    source_key: str | None,
    include_provider_rows: bool = True,
    min_address_sources=0,
) -> tuple[set[str], dict[str, list[dict[str, Any]]]] | None:
    """Enrich candidate NPIs and map dense provider-set keys to IDs."""
    provider_set_keys = tuple(
        sorted(
            {
                int(provider_set_key)
                for matching_provider_set_keys in (candidates.provider_set_keys_by_npi.values())
                for provider_set_key in matching_provider_set_keys
            }
        )
    )
    provider_set_ids_by_key = await _provider_set_ids_for_keys(
        session,
        serving_tables,
        provider_set_keys,
    )
    if set(provider_set_ids_by_key) != set(provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 shared graph references a missing provider-set dictionary key")
    provider_set_ids = set(provider_set_ids_by_key.values())
    if not include_provider_rows:
        return provider_set_ids, {}
    enriched_provider_rows = await _enriched_provider_rows_for_npis(
        session,
        npis=tuple(int(location["npi"]) for location in candidates.location_rows),
        limit=len(candidates.location_rows),
        plan_id=plan_id,
        snapshot_id=snapshot_id,
        source_key=source_key or serving_tables.source_key,
        **({"min_address_sources": min_address_sources} if min_address_sources else {}),
    )
    provider_data_by_npi = {int(provider_data["npi"]): provider_data for provider_data in enriched_provider_rows or []}
    address_table = await _ptg2_address_serving_table(
        session,
        _PTG2_LEGACY_ADDRESS_COLUMNS,
        require_legacy_available=True,
    )
    location_source = _ptg2_address_location_source(address_table or f"{PTG2_SCHEMA}.npi_address")
    return _graph_providers_by_set(
        candidates,
        provider_data_by_npi,
        provider_set_ids_by_key,
        location_source,
        **({"min_address_sources": min_address_sources} if min_address_sources else {}),
    )


@dataclass(frozen=True)
class _ExplicitNpiGraphScope:
    npi: int
    provider_set_keys: tuple[int, ...]


_V4_GRAPH_MEMBER_LIMIT_ERRORS = frozenset(
    {
        "PTG V4 graph selection exceeds max_members",
        "PTG2 V4 graph selection exceeds max_members",
    }
)


_V4_PATTERN_EXACT_NPI_PROVIDER_SET_LIMIT = 512


_V4_PATTERN_EXACT_NPI_PROJECTION_MEMBER_LIMIT = 2_048


def _is_v4_member_limit(exc: Exception) -> bool:
    """Recognize only the two exact bounded-reader limit failures."""

    return str(exc) in _V4_GRAPH_MEMBER_LIMIT_ERRORS


async def _v4_bounded_npi_sets(
    session,
    serving_tables: PTG2ServingTables,
    requested_npi: int,
) -> tuple[int, ...] | None:
    """Load one hot V4 NPI membership within its exact online limits."""
    snapshot_key = _required_shared_snapshot_key(serving_tables)
    root = await load_v4_graph_root(
        session,
        snapshot_key,
        schema_name=_payload_schema(serving_tables),
    )
    if root.representation == "direct_v1":
        maximum_provider_sets = _v4_hot_prefix_limits(serving_tables).maximum_provider_expansion_provider_sets
        maximum_projection_members = None
    elif root.representation == "pattern_v1":
        maximum_provider_sets = _V4_PATTERN_EXACT_NPI_PROVIDER_SET_LIMIT
        maximum_projection_members = _V4_PATTERN_EXACT_NPI_PROJECTION_MEMBER_LIMIT
    else:
        return None
    try:
        provider_set_keys_by_npi = await _v4_sets_by_npi(
            session,
            serving_tables,
            (requested_npi,),
            allowed_provider_set_keys=None,
            max_members=maximum_provider_sets,
            max_projection_members=maximum_projection_members,
        )
    except (PTG2SharedBlockError, PTG2ManifestArtifactError) as exc:
        if not _is_v4_member_limit(exc):
            raise
        return None
    if set(provider_set_keys_by_npi) != {requested_npi}:
        raise PTG2ManifestArtifactError("PTG2 V4 exact-NPI projection is incomplete")
    return tuple(provider_set_keys_by_npi[requested_npi])


async def _bounded_v4_npi_scope(
    session,
    serving_tables: PTG2ServingTables,
    requested_npi: int,
) -> _ExplicitNpiGraphScope | None:
    """Resolve bounded V4 NPI membership before one filtered code read."""

    provider_set_keys = await _v4_bounded_npi_sets(
        session,
        serving_tables,
        requested_npi,
    )
    if provider_set_keys is None:
        return None
    if not provider_set_keys:
        return _ExplicitNpiGraphScope(requested_npi, ())
    return _ExplicitNpiGraphScope(
        requested_npi,
        tuple(provider_set_keys),
    )


async def _v4_explicit_npi_scope(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    requested_npi: int,
) -> _ExplicitNpiGraphScope:
    """Resolve one exact NPI against an optional plan/code provider-set scope."""

    allowed_provider_set_keys: frozenset[int] | None = None
    requested_plan_code = _ptg2_manifest_plan_code_values(dict(args))
    if requested_plan_code is not None:
        bounded_scope = await _bounded_v4_npi_scope(
            session,
            serving_tables,
            requested_npi,
        )
        if bounded_scope is not None:
            return bounded_scope
        requested_plan, requested_system, requested_code = requested_plan_code
        allowed_provider_set_keys = frozenset(
            await _shared_rate_provider_set_keys(
                session,
                serving_tables,
                plan_id=requested_plan,
                plan_market_type=str(args.get("plan_market_type") or args.get("market_type") or ""),
                reported_code=requested_code,
                code_system=requested_system,
            )
        )
        if not allowed_provider_set_keys:
            return _ExplicitNpiGraphScope(requested_npi, ())
    provider_set_keys_by_npi = await _v4_sets_by_npi(
        session,
        serving_tables,
        (requested_npi,),
        allowed_provider_set_keys=allowed_provider_set_keys,
    )
    return _ExplicitNpiGraphScope(
        requested_npi,
        provider_set_keys_by_npi.get(requested_npi, ()),
    )


async def _legacy_explicit_npi_scope(
    session,
    serving_tables: PTG2ServingTables,
    requested_npi: int,
) -> _ExplicitNpiGraphScope:
    """Resolve one exact NPI through the legacy two-hop shared graph."""

    shared_snapshot_key = _required_shared_snapshot_key(serving_tables)
    group_keys_by_npi = await lookup_shared_graph_members_from_db(
        session,
        shared_snapshot_key,
        PTG2_V3_GRAPH_NPI_TO_GROUP,
        (requested_npi,),
        schema_name=_payload_schema(serving_tables),
    )
    group_keys = tuple(sorted(group_keys_by_npi.get(requested_npi, ())))
    if not group_keys:
        return _ExplicitNpiGraphScope(requested_npi, ())
    provider_set_keys_by_group = await lookup_shared_graph_members_from_db(
        session,
        shared_snapshot_key,
        PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
        group_keys,
        schema_name=_payload_schema(serving_tables),
    )
    if set(provider_set_keys_by_group) != set(group_keys):
        raise PTG2ManifestArtifactError("PTG2 shared graph is missing a group-to-provider-set owner")
    provider_set_keys = tuple(
        sorted(
            {
                int(provider_set_key)
                for group_provider_set_keys in provider_set_keys_by_group.values()
                for provider_set_key in group_provider_set_keys
            }
        )
    )
    return _ExplicitNpiGraphScope(requested_npi, provider_set_keys)


async def _version_three_explicit_npi_graph_scope(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
) -> _ExplicitNpiGraphScope | None:
    """Resolve one NPI to dense provider-set keys before reading a code block."""

    _require_strict_shared_v3(serving_tables)
    requested_npi = _normalize_npi(args.get("npi"))
    if requested_npi is None:
        return None
    if serving_tables.uses_v4_graph:
        return await _v4_explicit_npi_scope(
            session,
            serving_tables,
            args,
            requested_npi,
        )
    return await _legacy_explicit_npi_scope(
        session,
        serving_tables,
        requested_npi,
    )


async def _graph_candidates_for_rate_scope(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_provider_set_keys: frozenset[int],
    candidate_limit: int,
    explicit_npi_scope: _ExplicitNpiGraphScope | None,
    *,
    require_provider_set_coverage: bool = False,
) -> _GraphLocationCandidates | None:
    """Use exact-NPI membership when available, otherwise retain broad traversal."""

    if explicit_npi_scope is None:
        return await _graph_location_candidates(
            session,
            serving_tables,
            args,
            rate_provider_set_keys,
            candidate_limit,
            require_provider_set_coverage=require_provider_set_coverage,
        )
    matching_provider_set_keys = rate_provider_set_keys.intersection(explicit_npi_scope.provider_set_keys)
    if not matching_provider_set_keys:
        return _GraphLocationCandidates([], {})
    location_rows = await _membership_location_rows(
        session,
        serving_tables,
        args,
        candidate_npis=(explicit_npi_scope.npi,),
        limit=1,
    )
    if location_rows is None:
        return None
    return _GraphLocationCandidates(
        location_rows,
        {explicit_npi_scope.npi: set(matching_provider_set_keys)},
    )


def _scoped_graph_provider_set_keys(
    provider_set_keys: Iterable[int] | None,
    explicit_npi_scope: _ExplicitNpiGraphScope | None,
) -> set[int] | None:
    """Intersect an optional caller scope with exact-NPI graph membership."""

    normalized_provider_set_keys = (
        {int(provider_set_key) for provider_set_key in provider_set_keys} if provider_set_keys is not None else None
    )
    if explicit_npi_scope is None:
        return normalized_provider_set_keys
    explicit_provider_set_keys = set(explicit_npi_scope.provider_set_keys)
    if normalized_provider_set_keys is None:
        return explicit_provider_set_keys
    return normalized_provider_set_keys.intersection(explicit_provider_set_keys)


@dataclass(frozen=True)
class _LocalDistanceGraphRequest:
    candidate_limit: int
    code_rows: Sequence[Mapping[str, Any]]
    forward_limits: _V4GeoRateForwardLimits
    code_system: str | None = None
    code: str | None = None


async def _local_v4_memberships(
    session,
    serving_tables: PTG2ServingTables,
    npis: tuple[int, ...],
    request: _LocalDistanceGraphRequest,
    state: _LocalDistanceGraphState,
) -> dict[int, tuple[int, ...]]:
    """Resolve exact new-NPI memberships under the cumulative sealed cap."""

    if not npis:
        return {}

    from api.ptg_membership_reader import indexed_memberships

    indexed = await indexed_memberships(session, serving_tables, npis, request, state)
    if indexed is not None:
        return indexed

    remaining = request.forward_limits.maximum_retained_memberships - state.retained_memberships
    try:
        memberships = await _v4_sets_by_npi(
            session,
            serving_tables,
            npis,
            max_members=max(remaining, 0),
            max_projection_members=request.forward_limits.maximum_projection_members,
        )
    except (PTG2SharedBlockError, PTG2ManifestArtifactError) as exc:
        if not _is_v4_member_limit(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("retained_memberships") from exc
    if set(memberships) != set(npis):
        raise PTG2ManifestArtifactError("PTG2 V4 nearby NPI membership is incomplete")
    state.retained_memberships += sum(map(len, memberships.values()))
    return memberships


async def _classify_local_code_sets(
    session,
    serving_tables: PTG2ServingTables,
    memberships: Mapping[int, Sequence[int]],
    request: _LocalDistanceGraphRequest,
    state: _LocalDistanceGraphState,
) -> None:
    """Classify each first-seen local provider set under one forward budget."""

    unknown_sets = tuple(
        sorted(
            {
                int(provider_set_key)
                for provider_set_keys in memberships.values()
                for provider_set_key in provider_set_keys
            }.difference(state.code_sets, state.noncode_sets)
        )
    )
    if len(state.code_sets) + len(state.noncode_sets) + len(unknown_sets) > (request.forward_limits.maximum_code_sets):
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    if not unknown_sets:
        return
    try:
        new_code_sets = set(
            await _scoped_rate_provider_set_keys(
                session,
                serving_tables,
                request.code_rows,
                provider_set_keys=unknown_sets,
                scan_budget=request.forward_limits.scan_budget,
            )
        )
    except ForwardReadBudgetExceeded as exc:
        scan_budget = request.forward_limits.scan_budget
        if (
            max(
                scan_budget.active_read_row_capacity,
                scan_budget.active_result_row_capacity,
            )
            > request.forward_limits.maximum_code_occurrences
        ):
            raise PTG2OnlineWorkBudgetExceeded("code_occurrences") from exc
        raise PTG2OnlineWorkBudgetExceeded("forward_scan") from exc
    scan_budget = request.forward_limits.scan_budget
    if (
        max(
            scan_budget.active_read_row_capacity,
            scan_budget.active_result_row_capacity,
        )
        > request.forward_limits.maximum_code_occurrences
    ):
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    if not new_code_sets.issubset(unknown_sets):
        raise PTG2ManifestArtifactError("PTG2 local code intersection escaped its provider-set scope")
    state.code_sets.update(new_code_sets)
    state.noncode_sets.update(set(unknown_sets).difference(new_code_sets))


def _append_local_code_matches(
    locations: Sequence[dict[str, Any]],
    memberships: Mapping[int, Sequence[int]],
    candidate_limit: int,
    state: _LocalDistanceGraphState,
) -> None:
    """Append complete local-code matches through the requested page prefix."""

    for location in locations:
        npi = int(location["npi"])
        matching_sets = set(memberships[npi]).intersection(state.code_sets)
        if not matching_sets:
            continue
        state.matching_sets_by_npi[npi] = matching_sets
        state.matched_locations.append(location)
        if len(state.matched_locations) >= candidate_limit:
            return


async def _scan_local_distance_graph(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    request: _LocalDistanceGraphRequest,
    batch_size: int,
    max_candidates: int,
    *,
    candidate_npis: tuple[int, ...] | None = None,
    coarse_taxonomy_knn: bool = False,
) -> _GraphLocationCandidates | None:
    """Grow one stable distance prefix until its code-matched page is proven."""

    state = _LocalDistanceGraphState()
    probe_limit = batch_size
    while probe_limit <= max_candidates:
        locations = await _membership_location_rows(
            session,
            serving_tables,
            args,
            candidate_npis=candidate_npis,
            coarse_taxonomy_knn=coarse_taxonomy_knn,
            limit=probe_limit,
            offset=0,
        )
        if locations is None:
            return None
        new_locations = _new_local_taxonomy_locations(locations, state)
        new_npis = tuple(
            dict.fromkeys(
                int(location["npi"]) for location in new_locations if int(location["npi"]) not in state.seen_npis
            )
        )
        memberships = await _local_v4_memberships(session, serving_tables, new_npis, request, state)
        await _classify_local_code_sets(session, serving_tables, memberships, request, state)
        state.seen_npis.update(new_npis)
        for location in new_locations:
            npi = int(location["npi"])
            memberships.setdefault(npi, tuple(state.matching_sets_by_npi.get(npi, ())))
        _append_local_code_matches(new_locations, memberships, request.candidate_limit, state)
        if len(state.matched_locations) >= request.candidate_limit:
            return state.candidates()
        if not locations or _is_graph_location_source_exhausted(locations, probe_limit):
            break
        if probe_limit >= max_candidates:
            raise PTG2ManifestArtifactError("PTG2 location traversal reached its configured exactness bound")
        probe_limit = _next_graph_location_probe_limit(
            probe_limit,
            batch_size=batch_size,
            max_candidates=max_candidates,
            observed_matches=len(state.matched_locations),
            required_matches=request.candidate_limit,
        )
    return state.candidates()


async def _bounded_exact_distance_npis(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    max_candidates: int,
    candidate_limit: int,
) -> tuple[tuple[int, ...] | None, bool]:
    """Return an exact NPI scope or admit an attested coarse KNN prefix."""

    filter_args_by_name = dict(args)
    has_taxonomy_filter = bool(
        resolve_provider_specialty_filter(filter_args_by_name).active
        or _inferred_provider_taxonomy_rule(filter_args_by_name) is not None
    )
    if not has_taxonomy_filter or not _uses_npi_search_taxonomy_projection():
        return None, False
    exact_npi_limit = min(
        _MEMBERSHIP_EXACT_NPI_SCOPE_LIMIT,
        max(int(max_candidates), 1),
    )
    exact_scope_npis = await _membership_exact_scope_npis(
        session,
        serving_tables,
        args,
        limit=exact_npi_limit + 1,
    )
    if len(exact_scope_npis) > exact_npi_limit:
        return None, _uses_ascending_distance_order(args, candidate_limit)
    return exact_scope_npis, False


async def _local_inferred_distance_graph_candidates(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    *,
    plan_id: str,
    requested_code: str,
    requested_system: str | None,
    candidate_limit: int,
) -> _GraphLocationCandidates | None:
    """Intersect one exact nearby taxonomy prefix with its bounded code sets."""

    plan_market_type = str(args.get("plan_market_type") or args.get("market_type") or "")
    code_rows = await _shared_rate_code_scope_rows(
        session,
        serving_tables,
        plan_id=plan_id,
        plan_market_type=plan_market_type,
        reported_code=requested_code,
        code_system=requested_system,
    )
    if not code_rows:
        return _GraphLocationCandidates([], {}, taxonomy_filtered=True)
    forward_limits = _v4_geo_rate_forward_limits(serving_tables)
    request = _LocalDistanceGraphRequest(candidate_limit, code_rows, forward_limits, requested_system, requested_code)
    batch_size = _graph_location_probe_batch_size(candidate_limit, taxonomy_filter_requested=False)
    max_candidates = max(_ptg2_manifest_location_match_limit() * 20, batch_size)
    candidate_npis, coarse_taxonomy_knn = await _bounded_exact_distance_npis(
        session, serving_tables, args, max_candidates, candidate_limit
    )
    if candidate_npis == ():
        return _GraphLocationCandidates([], {}, taxonomy_filtered=True)
    graph_root = await load_v4_graph_root(
        session,
        _required_shared_snapshot_key(serving_tables),
        schema_name=_payload_schema(serving_tables),
    )
    multiplier = _v4_direct_io_multiplier(serving_tables) if graph_root.representation == "direct_v1" else 1
    with v4_graph_taxonomy_projection_scope(
        maximum_members=forward_limits.maximum_projection_members,
        maximum_pages=forward_limits.scan_budget.maximum_fragments * multiplier,
        maximum_bytes=forward_limits.scan_budget.maximum_raw_payload_bytes * multiplier,
        maximum_batches=forward_limits.maximum_graph_batches,
    ):
        return await _scan_local_distance_graph(
            session,
            serving_tables,
            args,
            request,
            batch_size,
            max_candidates,
            candidate_npis=candidate_npis,
            coarse_taxonomy_knn=coarse_taxonomy_knn,
        )


def _uses_source_npi_threshold(args):
    """Keep positive exact-NPI filtering within its explicitly selected source snapshot."""
    return bool(
        parse_min_address_sources(args)
        and _normalize_npi(args.get("npi")) is not None
        and (str(args.get("snapshot_id") or "").strip() or str(args.get("source_key") or "").strip())
    )


async def _request_rate_provider_set_keys(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    request_options: Mapping[str, Any],
    provider_set_keys: set[int] | None,
) -> frozenset[int]:
    """Read exact code-bearing sets inside the selected plan or exact source scope."""

    scoped_set_keys = tuple(sorted(provider_set_keys)) if provider_set_keys is not None else None
    if not request_options["plan_id"] and scoped_set_keys is not None and _uses_source_npi_threshold(args):
        from api.ptg2_code_scope import load_sealed_code_rows

        code_rows = await load_sealed_code_rows(session, serving_tables, args)
        return frozenset(
            await _scoped_rate_provider_set_keys(
                session,
                serving_tables,
                code_rows,
                provider_set_keys=scoped_set_keys,
                scan_budget=None,
            )
        )
    return frozenset(
        await _shared_rate_provider_set_keys(
            session,
            serving_tables,
            plan_id=request_options["plan_id"],
            plan_market_type=(args.get("plan_market_type") or args.get("market_type") or ""),
            reported_code=request_options["requested_code"],
            code_system=request_options.get("requested_system"),
            provider_set_keys=scoped_set_keys,
        )
    )


async def _graph_candidates_for_request(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    **request_options: Any,
) -> _GraphLocationCandidates | None:
    """Resolve a code scope, preferring exact-NPI traversal for v3 snapshots."""

    requested_code = request_options["requested_code"]
    requested_system = request_options.get("requested_system")
    plan_id = request_options["plan_id"]
    candidate_limit = request_options["candidate_limit"]
    provider_set_keys = request_options.get("provider_set_keys")
    explicit_npi_scope = request_options.get("explicit_npi_scope")
    if explicit_npi_scope is None:
        explicit_npi_scope = await _version_three_explicit_npi_graph_scope(session, serving_tables, args)
    if explicit_npi_scope is not None and not explicit_npi_scope.provider_set_keys:
        return _GraphLocationCandidates([], {})
    scoped_provider_set_keys = _scoped_graph_provider_set_keys(
        provider_set_keys,
        explicit_npi_scope,
    )
    if scoped_provider_set_keys is not None and not scoped_provider_set_keys:
        return _GraphLocationCandidates([], {})
    if _uses_local_distance_rate_scope(
        serving_tables,
        args,
        request_options,
        scoped_provider_set_keys,
        explicit_npi_scope,
        candidate_limit,
    ):
        return await _local_inferred_distance_graph_candidates(
            session,
            serving_tables,
            args,
            plan_id=plan_id,
            requested_code=requested_code,
            requested_system=requested_system,
            candidate_limit=candidate_limit,
        )
    rate_provider_set_keys = await _request_rate_provider_set_keys(
        session, serving_tables, args, request_options, scoped_provider_set_keys
    )
    if not rate_provider_set_keys:
        return _GraphLocationCandidates([], {})
    return await _graph_candidates_for_rate_scope(
        session,
        serving_tables,
        args,
        rate_provider_set_keys,
        candidate_limit,
        explicit_npi_scope,
        require_provider_set_coverage=bool(request_options.get("require_provider_set_coverage", False)),
    )


def _uses_local_distance_rate_scope(
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    request_options: Mapping[str, Any],
    provider_set_keys: set[int] | None,
    explicit_npi_scope: _ExplicitNpiGraphScope | None,
    candidate_limit: int,
) -> bool:
    """Admit bounded V4 distance and legacy exhaustive exact-rate scopes."""

    configured_match_limit = _ptg2_manifest_location_match_limit()
    uses_distance_order = _uses_ascending_distance_order(args, candidate_limit)
    uses_exhaustive_rate_scope = bool(
        request_options.get("require_exhaustive", False)
        and _uses_negotiated_rate_only_filter(args)
        and candidate_limit <= configured_match_limit + 1
    )
    return bool(
        serving_tables.uses_v4_graph
        and serving_tables.provider_graph_v4_inferred_taxonomy_candidates is not None
        and (
            uses_distance_order
            or (
                uses_exhaustive_rate_scope
                and (
                    not _is_ptg2_provider_filter_requested(dict(args))
                    or _is_inferred_taxonomy_only_provider_filter(args)
                )
            )
        )
        and provider_set_keys is None
        and explicit_npi_scope is None
        and not request_options.get("require_provider_set_coverage", False)
    )


def _uses_ascending_distance_order(args: Mapping[str, Any], candidate_limit: int) -> bool:
    """Identify the bounded ascending distance lane."""

    return bool(
        str(args.get("order_by") or "").strip().lower() in {"", "distance", "distance_miles"}
        and str(args.get("order") or "asc").strip().lower() == "asc"
        and candidate_limit <= _ptg2_manifest_location_match_limit()
    )


async def _graph_location_matches(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    **request_options: Any,
) -> tuple[set[str], dict[str, list[dict[str, Any]]]] | None:
    """Resolve geo-filtered provider sets through normalized membership artifacts."""
    candidate_limit = request_options["candidate_limit"]
    plan_id = request_options["plan_id"]
    snapshot_id = request_options.get("snapshot_id")
    source_key = request_options.get("source_key")
    provider_set_keys = request_options.get("provider_set_keys")
    explicit_npi_scope = request_options.get("explicit_npi_scope")
    require_provider_set_coverage = bool(request_options.get("require_provider_set_coverage", False))
    requested_system = _normalize_code_system(args.get("code_system") or args.get("reported_code_system"))
    requested_code = (
        canonical_catalog_code(requested_system, args.get("code") or args.get("reported_code"))
        if requested_system
        else str(args.get("code") or args.get("reported_code") or "").strip()
    )
    if not requested_code or (not plan_id and not _uses_source_npi_threshold(args)):
        return None
    candidates = await _graph_candidates_for_request(
        session,
        serving_tables,
        args,
        requested_code=requested_code,
        requested_system=requested_system,
        plan_id=plan_id,
        candidate_limit=candidate_limit,
        provider_set_keys=provider_set_keys,
        explicit_npi_scope=explicit_npi_scope,
        require_provider_set_coverage=require_provider_set_coverage,
        require_exhaustive=bool(request_options.get("require_exhaustive", False)),
    )
    if candidates is None:
        return None
    filtered_candidates = (
        candidates
        if require_provider_set_coverage
        else await _taxonomy_filtered_candidates(
            session,
            args,
            candidates,
            candidate_limit,
        )
    )
    if not filtered_candidates.location_rows:
        return set(), {}
    return await _project_graph_candidates(
        session,
        serving_tables,
        filtered_candidates,
        plan_id=plan_id,
        snapshot_id=snapshot_id,
        source_key=source_key,
        include_provider_rows=not require_provider_set_coverage,
        **({"min_address_sources": parse_min_address_sources(args)} if parse_min_address_sources(args) else {}),
    )


async def _ptg2_manifest_location_provider_matches(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    **request_options: Any,
) -> tuple[set[str], dict[str, list[dict[str, Any]]]] | None:
    """Resolve location-filtered provider sets through the strict shared graph."""

    candidate_limit = request_options.get("candidate_limit")
    plan_id = request_options.get("plan_id")
    snapshot_id = request_options.get("snapshot_id")
    source_key = request_options.get("source_key")
    provider_set_keys = request_options.get("provider_set_keys")
    explicit_npi_scope = request_options.get("explicit_npi_scope")
    require_exhaustive = bool(request_options.get("require_exhaustive", False))
    require_provider_set_coverage = bool(request_options.get("require_provider_set_coverage", False))
    _require_strict_shared_v3(serving_tables)
    configured_match_limit = _ptg2_manifest_location_match_limit()
    graph_candidate_limit = configured_match_limit
    if require_exhaustive:
        graph_candidate_limit = configured_match_limit + 1
    elif candidate_limit is not None:
        requested_candidate_limit = max(int(candidate_limit), 1)
        if requested_candidate_limit > configured_match_limit:
            raise PTG2ManifestArtifactError("PTG2 location pagination exceeds its configured exactness bound")
        graph_candidate_limit = requested_candidate_limit
    matches = await _graph_location_matches(
        session,
        serving_tables,
        args,
        candidate_limit=graph_candidate_limit,
        plan_id=str(plan_id or args.get("plan_id") or args.get("plan_external_id") or "").strip(),
        snapshot_id=snapshot_id,
        source_key=source_key,
        provider_set_keys=provider_set_keys,
        explicit_npi_scope=explicit_npi_scope,
        require_provider_set_coverage=require_provider_set_coverage,
        require_exhaustive=require_exhaustive,
    )
    if matches is None or not require_exhaustive or require_provider_set_coverage:
        return matches
    provider_set_ids, providers_by_set = matches
    matched_npis = {
        int(provider["npi"])
        for providers in providers_by_set.values()
        for provider in providers
        if provider.get("npi") not in (None, "")
    }
    if len(matched_npis) > configured_match_limit:
        raise PTG2ManifestArtifactError("PTG2 location traversal reached its configured exactness bound")
    return provider_set_ids, providers_by_set


async def _provider_rows_for_sets(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_global_ids: list[str] | tuple[str, ...],
    *,
    limit_per_set: int | None,
    args: dict[str, Any] | None = None,
) -> dict[str, list[dict[str, Any]]] | None:
    """Resolve enriched provider rows for each requested provider set."""

    provider_set_ids = _deduplicate_ptg2_manifest_ids(tuple(provider_set_global_ids))
    if not provider_set_ids:
        return {}
    args = args or {}
    npis_by_set = await _provider_npis_by_set_for_request(
        session,
        serving_tables,
        provider_set_ids,
        args,
        limit_per_set,
    )
    if _is_ptg2_provider_filter_requested(args):
        npis_by_set = await _filtered_provider_npis_by_set(
            session,
            args,
            provider_set_ids,
            npis_by_set,
            limit_per_set,
        )
    selected_npis_by_set = {
        provider_set_id: _limited_provider_npis(
            npis_by_set.get(provider_set_id, ()),
            limit_per_set,
        )
        for provider_set_id in provider_set_ids
    }
    all_npis = tuple(dict.fromkeys(npi for provider_npis in selected_npis_by_set.values() for npi in provider_npis))
    provider_rows = await _enriched_provider_rows_for_npis(
        session,
        npis=all_npis,
        limit=max(len(all_npis), 1),
        plan_id=str(args.get("plan_id") or args.get("plan_external_id") or "").strip() or None,
        snapshot_id=str(args.get("snapshot_id") or "").strip() or None,
        source_key=serving_tables.source_key or str(args.get("source_key") or "").strip() or None,
        **({"min_address_sources": parse_min_address_sources(args)} if parse_min_address_sources(args) else {}),
    )
    if provider_rows is None:
        return None
    providers_by_npi = {
        int(provider_row.get("npi")): provider_row
        for provider_row in provider_rows
        if provider_row.get("npi") is not None
    }
    return _provider_rows_by_set(selected_npis_by_set, providers_by_npi)


async def _provider_npis_by_set_for_request(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_ids: tuple[str, ...],
    args: Mapping[str, Any],
    limit_per_set: int | None,
) -> dict[str, tuple[int, ...]]:
    """Read provider memberships with headroom for exact provider filters."""

    candidate_limit = max(int(limit_per_set), 1) if limit_per_set is not None else None
    if _is_ptg2_provider_filter_requested(dict(args)):
        candidate_limit = max(candidate_limit * 200, 1000) if candidate_limit is not None else None
    return await _provider_npis_for_sets(
        session,
        serving_tables,
        provider_set_ids,
        limit_per_set=candidate_limit,
    )


def _limited_provider_npis(
    provider_npis: tuple[int, ...],
    limit_per_set: int | None,
) -> tuple[int, ...]:
    """Apply the optional positive per-set response limit."""

    if limit_per_set is None:
        return provider_npis
    return provider_npis[: max(int(limit_per_set), 1)]


async def _filtered_provider_npis_by_set(
    session,
    args: dict[str, Any],
    provider_set_ids: tuple[str, ...],
    npis_by_set: Mapping[str, tuple[int, ...]],
    limit_per_set: int | None,
) -> dict[str, tuple[int, ...]]:
    """Apply exact provider predicates independently to each provider set."""

    filtered_npis_by_set: dict[str, tuple[int, ...]] = {}
    for provider_set_id in provider_set_ids:
        provider_npis = npis_by_set.get(provider_set_id, ())
        filtered_npis_by_set[provider_set_id] = await _filter_npis_by_taxonomy(
            session,
            args,
            provider_npis,
            limit=(max(int(limit_per_set), 1) if limit_per_set is not None else max(len(provider_npis), 1)),
        )
    return filtered_npis_by_set


def _provider_rows_by_set(
    selected_npis_by_set: Mapping[str, tuple[int, ...]],
    providers_by_npi: Mapping[int, dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Shape provider-set rows while retaining sparse fallback identities."""

    return {
        provider_set_id: [
            providers_by_npi.get(npi) or {"npi": npi, "provider_name": "TiC provider"} for npi in selected_npis
        ]
        for provider_set_id, selected_npis in selected_npis_by_set.items()
    }


async def _provider_sets_for_npi(
    session,
    serving_tables: PTG2ServingTables,
    npi: int,
) -> tuple[str, ...]:
    return await _provider_sets_from_membership_graph(session, serving_tables, npi)


async def _provider_sets_from_membership_graph(
    session,
    serving_tables: PTG2ServingTables,
    npi: int,
) -> tuple[str, ...]:
    """Resolve reverse NPI membership from the strict shared graph."""

    _require_strict_shared_v3(serving_tables)
    if serving_tables.uses_v4_graph:
        provider_set_keys_by_npi = await _v4_sets_by_npi(
            session,
            serving_tables,
            (npi,),
        )
        provider_set_keys = provider_set_keys_by_npi.get(int(npi), ())
        provider_set_id_by_key = await _provider_set_ids_for_keys(
            session,
            serving_tables,
            provider_set_keys,
        )
        if set(provider_set_id_by_key) != set(provider_set_keys):
            raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing provider-set dictionary key")
        return tuple(provider_set_id_by_key[provider_set_key] for provider_set_key in provider_set_keys)
    group_ids = await _shared_graph_members_for_id(
        session,
        serving_tables,
        "provider_npi_group",
        _ptg2_npi_member_id(npi),
    )
    if not group_ids:
        return ()
    provider_sets_by_group = await _manifest_sets_by_group(session, serving_tables, group_ids)
    return tuple(
        sorted(
            {
                provider_set_id
                for provider_set_ids in provider_sets_by_group.values()
                for provider_set_id in provider_set_ids
            }
        )
    )


_ProviderExpansionKey = tuple[str, str, str, str, str, str]


@dataclass(frozen=True)
class _ProviderExpansionSelection:
    row_data: Sequence[Mapping[str, Any]]
    providers_by_set: Mapping[str, Sequence[Mapping[str, Any]]]
    rank_by_key: Mapping[_ProviderExpansionKey, int]
    exhausted: bool

    @property
    def total_lower_bound(self) -> int:
        """Return the number of distinct ranked provider expansion keys."""
        return len(self.rank_by_key)


_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_ENTRIES = 1024


_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_BYTES = 32 * 1024 * 1024


@dataclass(frozen=True)
class _CachedProviderExpansionSelection:
    selection: _ProviderExpansionSelection
    retained_weight: int


_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE: OrderedDict[
    tuple[int, str, int, bool, str],
    _CachedProviderExpansionSelection,
] = OrderedDict()


def _provider_expansion_cache_value_weight(
    cache_payload: Any,
    seen_value_ids: set[int],
) -> int:
    """Conservatively estimate retained cache bytes with stable coefficients."""

    value_id = id(cache_payload)
    if value_id in seen_value_ids:
        return 0
    seen_value_ids.add(value_id)
    if isinstance(cache_payload, Mapping):
        return (
            64
            + 32 * len(cache_payload)
            + sum(
                _provider_expansion_cache_value_weight(key, seen_value_ids)
                + _provider_expansion_cache_value_weight(
                    nested_payload,
                    seen_value_ids,
                )
                for key, nested_payload in cache_payload.items()
            )
        )
    if isinstance(cache_payload, (list, tuple)):
        return (
            56
            + 8 * len(cache_payload)
            + sum(
                _provider_expansion_cache_value_weight(
                    nested_payload,
                    seen_value_ids,
                )
                for nested_payload in cache_payload
            )
        )
    if isinstance(cache_payload, (set, frozenset)):
        return (
            216
            + 32 * len(cache_payload)
            + sum(
                _provider_expansion_cache_value_weight(
                    nested_payload,
                    seen_value_ids,
                )
                for nested_payload in cache_payload
            )
        )
    if isinstance(cache_payload, str):
        return 49 + len(cache_payload.encode("utf-8"))
    if isinstance(cache_payload, bytes):
        return 33 + len(cache_payload)
    if cache_payload is None or isinstance(
        cache_payload,
        (bool, int, float, Decimal),
    ):
        return 32
    return 64 + len(str(cache_payload).encode("utf-8"))


def _provider_expansion_selection_retained_weight(
    selection: _ProviderExpansionSelection,
) -> int:
    """Measure one selection only while admitting it to the cache."""

    return _provider_expansion_cache_value_weight(
        (
            selection.row_data,
            selection.providers_by_set,
            selection.rank_by_key,
            selection.exhausted,
        ),
        set(),
    )


def _freeze_provider_expansion_cache_value(
    cache_payload: Any,
    frozen_value_by_identity: dict[int, Any],
) -> Any:
    """Recursively freeze one JSON-like expansion proof for shared reuse."""

    cached_value = frozen_value_by_identity.get(id(cache_payload))
    if cached_value is not None:
        return cached_value
    if isinstance(cache_payload, Mapping):
        frozen_mapping: dict[Any, Any] = {}
        frozen_proxy = MappingProxyType(frozen_mapping)
        frozen_value_by_identity[id(cache_payload)] = frozen_proxy
        frozen_mapping.update(
            {
                key: _freeze_provider_expansion_cache_value(
                    nested_payload,
                    frozen_value_by_identity,
                )
                for key, nested_payload in cache_payload.items()
            }
        )
        return frozen_proxy
    if isinstance(cache_payload, (list, tuple)):
        frozen_values = tuple(
            _freeze_provider_expansion_cache_value(
                nested_payload,
                frozen_value_by_identity,
            )
            for nested_payload in cache_payload
        )
        frozen_value_by_identity[id(cache_payload)] = frozen_values
        return frozen_values
    if isinstance(cache_payload, (set, frozenset)):
        frozen_set = frozenset(
            _freeze_provider_expansion_cache_value(
                nested_payload,
                frozen_value_by_identity,
            )
            for nested_payload in cache_payload
        )
        frozen_value_by_identity[id(cache_payload)] = frozen_set
        return frozen_set
    return cache_payload


def _request_local_provider_expansion_selection(
    selection: _ProviderExpansionSelection,
) -> _ProviderExpansionSelection:
    """Copy only rate rows that receive request-local network hydration."""

    return _ProviderExpansionSelection(
        row_data=[dict(serving_row) for serving_row in selection.row_data],
        providers_by_set=selection.providers_by_set,
        rank_by_key=selection.rank_by_key,
        exhausted=selection.exhausted,
    )


def _provider_expansion_selection_from_cache(
    cache_key: tuple[int, str, int, bool, str],
) -> _ProviderExpansionSelection | None:
    """Return request-local mutable rate rows over shared read-only proofs."""

    cached_entry = _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE.get(cache_key)
    if cached_entry is None:
        return None
    _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE.move_to_end(cache_key)
    return _request_local_provider_expansion_selection(cached_entry.selection)


def _provider_expansion_selection_cache_key(
    serving_tables: PTG2ServingTables,
    *,
    code_rows: list[Mapping[str, Any]],
    args: Mapping[str, Any],
    snapshot_id: str,
    source_trace_set_hash: str | None,
    network_names: list[str],
    target_count: int,
    descending: bool,
) -> tuple[int, str, int, bool, str] | None:
    """Build an immutable sealed-snapshot key for exact provider expansion."""

    shared_snapshot_key = getattr(serving_tables, "shared_snapshot_key", None)
    if shared_snapshot_key is None:
        return None
    selection_signature = json.dumps(
        {
            "args": dict(args),
            "code_rows": code_rows,
            "network_names": network_names,
            "source_key": getattr(serving_tables, "source_key", None),
            "source_trace_set_hash": source_trace_set_hash,
        },
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    )
    return (
        int(shared_snapshot_key),
        snapshot_id,
        max(int(target_count), 1),
        bool(descending),
        selection_signature,
    )


def _cache_provider_expansion_selection(
    cache_key: tuple[int, str, int, bool, str] | None,
    selection: _ProviderExpansionSelection,
) -> _ProviderExpansionSelection:
    """Retain one sealed-snapshot expansion proof under the bounded LRU."""

    if cache_key is None:
        return _request_local_provider_expansion_selection(selection)
    estimated_weight = _provider_expansion_selection_retained_weight(selection)
    if estimated_weight > _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_BYTES:
        _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE.pop(cache_key, None)
        return _request_local_provider_expansion_selection(selection)
    frozen_value_by_identity: dict[int, Any] = {}
    cached_selection = _ProviderExpansionSelection(
        row_data=tuple(
            _freeze_provider_expansion_cache_value(
                serving_row,
                frozen_value_by_identity,
            )
            for serving_row in selection.row_data
        ),
        providers_by_set=_freeze_provider_expansion_cache_value(
            selection.providers_by_set,
            frozen_value_by_identity,
        ),
        rank_by_key=_freeze_provider_expansion_cache_value(
            selection.rank_by_key,
            frozen_value_by_identity,
        ),
        exhausted=selection.exhausted,
    )
    retained_weight = _provider_expansion_selection_retained_weight(cached_selection)
    if retained_weight > _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_BYTES:
        _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE.pop(cache_key, None)
        return _request_local_provider_expansion_selection(selection)
    _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE[cache_key] = _CachedProviderExpansionSelection(
        cached_selection, retained_weight
    )
    _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE.move_to_end(cache_key)
    while (
        len(_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE) > _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_ENTRIES
        or sum(entry.retained_weight for entry in _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE.values())
        > _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_BYTES
    ):
        _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE.popitem(last=False)
    return _provider_expansion_selection_from_cache(cache_key) or (
        _request_local_provider_expansion_selection(selection)
    )


@dataclass(frozen=True)
class _RankedProviderExpansionMaterialization:
    """Exact rate rows and providers that can satisfy one ranked prefix."""

    row_data: list[Mapping[str, Any]]
    providers_by_row_identity: Mapping[int, Sequence[Mapping[str, Any]]]

    def providers_for(
        self,
        serving_row: Mapping[str, Any],
    ) -> Sequence[Mapping[str, Any]]:
        """Return only ranked providers for one retained rate occurrence."""

        return self.providers_by_row_identity.get(id(serving_row), ())


def _provider_expansion_row_npi(provider: Mapping[str, Any]) -> int | None:
    raw_npi = provider.get("npi")
    if raw_npi in (None, ""):
        return None
    try:
        return int(raw_npi)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion contains an invalid NPI") from exc


def _ranked_provider_rows_for_rate(
    serving_row: Mapping[str, Any],
    provider_rows: Sequence[Mapping[str, Any]],
    rank_by_key: Mapping[_ProviderExpansionKey, int],
    witnessed_keys: set[_ProviderExpansionKey],
) -> tuple[Mapping[str, Any], ...]:
    ranked_providers: list[Mapping[str, Any]] = []
    for provider in provider_rows:
        expansion_key = _provider_expansion_key(
            serving_row,
            npi=_provider_expansion_row_npi(provider),
        )
        if expansion_key not in rank_by_key:
            continue
        witnessed_keys.add(expansion_key)
        ranked_providers.append(provider)
    return tuple(ranked_providers)


def _ranked_provider_expansion_materialization(
    selection: _ProviderExpansionSelection,
) -> _RankedProviderExpansionMaterialization:
    """Discard unranked provider-rate pairs before public response shaping."""

    retained_rows: list[Mapping[str, Any]] = []
    providers_by_row_identity: dict[int, Sequence[Mapping[str, Any]]] = {}
    witnessed_keys: set[_ProviderExpansionKey] = set()
    for serving_row in selection.row_data:
        provider_set_id = _ptg2_manifest_id(serving_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 strict V3 rate is missing its provider-set identity")
        provider_rows = selection.providers_by_set.get(provider_set_id, ())
        ranked_providers = _ranked_provider_rows_for_rate(
            serving_row,
            provider_rows,
            selection.rank_by_key,
            witnessed_keys,
        )
        if provider_rows and not ranked_providers:
            continue
        if not provider_rows:
            expansion_key = _provider_expansion_key(serving_row, npi=None)
            if expansion_key not in selection.rank_by_key:
                continue
            witnessed_keys.add(expansion_key)
        retained_rows.append(serving_row)
        providers_by_row_identity[id(serving_row)] = ranked_providers
    if witnessed_keys != set(selection.rank_by_key):
        raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion failed to materialize its selected page")
    return _RankedProviderExpansionMaterialization(
        retained_rows,
        providers_by_row_identity,
    )


def _request_local_provider_fields(
    provider: Mapping[str, Any],
) -> dict[str, Any]:
    """Copy the nested provider fields exposed by one public result item."""

    fields_by_name = {
        response_field: _request_local_provider_payload(_coerce_json_payload(provider.get(source_field), default_value))
        for response_field, source_field, default_value in (
            ("address", "address_payload", {}),
            ("taxonomy_codes", "taxonomy_codes", []),
            ("specialties", "specialties", []),
            ("classifications", "classifications", []),
            ("specializations", "specializations", []),
        )
    }
    if not isinstance(fields_by_name["address"], dict):
        fields_by_name["address"] = {}
    else:
        _sanitize_address_contact_payload(fields_by_name["address"])
    return fields_by_name


def _provider_expansion_key(
    serving_row: Mapping[str, Any],
    *,
    npi: int | None,
) -> _ProviderExpansionKey:
    source_key = serving_row.get("source_artifact_key")
    if source_key is None:
        source_key = serving_row.get("source_key")
    reported_system = str(
        serving_row.get("reported_code_system")
        or serving_row.get("service_code_system")
        or serving_row.get("billing_code_type")
        or ""
    )
    reported_code = str(
        serving_row.get("reported_code") or serving_row.get("service_code") or serving_row.get("billing_code") or ""
    )
    arrangement = str(serving_row.get("negotiation_arrangement") or "")
    if npi is not None:
        return (
            "npi",
            str(int(npi)),
            reported_system,
            reported_code,
            arrangement,
            str(source_key if source_key is not None else ""),
        )
    occurrence_id = _ptg2_manifest_id(serving_row.get("serving_content_hash_128") or serving_row.get("rate_pack_hash"))
    if not occurrence_id:
        raise PTG2ManifestArtifactError("PTG2 strict V3 NPI-free rate is missing its occurrence identity")
    return (
        "rate",
        occurrence_id,
        reported_system,
        reported_code,
        arrangement,
        str(source_key if source_key is not None else ""),
    )


def _rank_provider_expansion_prefix(
    row_data: list[dict[str, Any]],
    npis_by_set: Mapping[str, tuple[int, ...]],
    *,
    target_count: int,
) -> tuple[
    dict[_ProviderExpansionKey, int],
    tuple[int, ...],
    tuple[str, ...],
]:
    rank_by_key: dict[_ProviderExpansionKey, int] = {}
    selected_npi_order_by_value: dict[int, None] = {}
    selected_provider_set_order_by_id: dict[str, None] = {}
    for serving_row in row_data:
        provider_set_id = _ptg2_manifest_id(serving_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 strict V3 rate is missing its provider-set identity")
        provider_npis = npis_by_set.get(provider_set_id, ())
        candidates: tuple[int | None, ...] = provider_npis or (None,)
        for npi in candidates:
            key = _provider_expansion_key(serving_row, npi=npi)
            if key in rank_by_key:
                continue
            rank_by_key[key] = len(rank_by_key)
            selected_provider_set_order_by_id[provider_set_id] = None
            if npi is not None:
                selected_npi_order_by_value[int(npi)] = None
            if len(rank_by_key) >= target_count:
                return (
                    rank_by_key,
                    tuple(selected_npi_order_by_value),
                    tuple(selected_provider_set_order_by_id),
                )
    return (
        rank_by_key,
        tuple(selected_npi_order_by_value),
        tuple(selected_provider_set_order_by_id),
    )


def _filtered_provider_prefix_cache_key(
    serving_tables: PTG2ServingTables,
    provider_set_id: str,
    args: Mapping[str, Any],
    target_count: int,
) -> tuple[int | str, str, int, str] | None:
    shared_snapshot_key = getattr(serving_tables, "shared_snapshot_key", None)
    if shared_snapshot_key is None:
        return None
    filter_signature = json.dumps(
        dict(args),
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    )
    return (
        _provider_cache_snapshot_key(serving_tables),
        provider_set_id,
        max(int(target_count), 1),
        filter_signature,
    )


async def _filtered_provider_npis_for_expansion_set(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_id: str,
    args: Mapping[str, Any],
    *,
    target_count: int,
) -> tuple[int, ...]:
    """Read enough ordered set members to prove a filtered provider prefix."""

    cache_key = _filtered_provider_prefix_cache_key(
        serving_tables,
        provider_set_id,
        args,
        target_count,
    )
    if cache_key is not None:
        cached_npis = _PTG2_FILTERED_PROVIDER_PREFIX_CACHE.get(cache_key)
        if cached_npis is not None:
            _PTG2_FILTERED_PROVIDER_PREFIX_CACHE.move_to_end(cache_key)
            return cached_npis
    raw_limit = max(max(int(target_count), 1) * 4, 32)
    while True:
        npis_by_set = await _provider_npis_for_sets(
            session,
            serving_tables,
            [provider_set_id],
            limit_per_set=raw_limit,
        )
        provider_npis = npis_by_set.get(provider_set_id, ())
        filtered_npis = await _filter_npis_by_taxonomy(
            session,
            dict(args),
            provider_npis,
            limit=max(int(target_count), 1),
        )
        if len(filtered_npis) >= target_count or len(provider_npis) < raw_limit:
            if cache_key is not None:
                _PTG2_FILTERED_PROVIDER_PREFIX_CACHE[cache_key] = filtered_npis
                _PTG2_FILTERED_PROVIDER_PREFIX_CACHE.move_to_end(cache_key)
                while len(_PTG2_FILTERED_PROVIDER_PREFIX_CACHE) > _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES:
                    _PTG2_FILTERED_PROVIDER_PREFIX_CACHE.popitem(last=False)
            return filtered_npis
        raw_limit *= 2


_GEO_PROVIDER_SCOPE_ERROR = (
    "Cost-ordered geographic provider search is too broad for exact online "
    "expansion. Narrow the ZIP radius, add an NPI or provider taxonomy filter, "
    "or set order_by=distance."
)


async def _geo_matched_npis_by_set(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    provider_set_ids_by_npi: Mapping[int, Sequence[str]],
    matched_location_rows_by_npi: dict[int, dict[str, Any]],
) -> dict[str, list[int]] | None:
    """Match one exact provider-set union against bounded geo rows."""

    matched_npis_by_set = {
        provider_set_id: []
        for provider_set_ids in provider_set_ids_by_npi.values()
        for provider_set_id in provider_set_ids
    }
    candidate_npis = tuple(provider_set_ids_by_npi)
    chunk_size = max(_ptg2_manifest_location_match_limit(), 1)
    for chunk_start in range(0, len(candidate_npis), chunk_size):
        candidate_chunk = candidate_npis[chunk_start : chunk_start + chunk_size]
        location_rows = await _membership_location_rows(
            session,
            serving_tables,
            dict(args),
            candidate_npis=candidate_chunk,
            limit=len(candidate_chunk),
            offset=0,
        )
        if location_rows is None:
            return None
        candidate_npi_set = set(candidate_chunk)
        for location_row in location_rows:
            if location_row.get("npi") in (None, ""):
                continue
            npi = int(location_row["npi"])
            if npi not in candidate_npi_set:
                raise PTG2ManifestArtifactError("PTG2 geo membership escaped its provider-set scope")
            matched_location_rows_by_npi.setdefault(npi, dict(location_row))
            for provider_set_id in provider_set_ids_by_npi[npi]:
                matched_npis_by_set[provider_set_id].append(npi)
    return matched_npis_by_set


async def _is_geo_provider_expansion_batch_loaded(
    session,
    serving_tables: PTG2ServingTables,
    rate_rows: Sequence[Mapping[str, Any]],
    args: Mapping[str, Any],
    budget: _GeoRateSelectionBudget,
    npis_by_set: dict[str, tuple[int, ...]],
    matched_location_rows_by_npi: dict[int, dict[str, Any]],
) -> bool:
    """Batch one sealed rate page through exact membership and geography."""

    provider_counts_by_id = _geo_rate_provider_counts(
        rate_rows,
        budget.provider_counts_by_id,
    )
    if not provider_counts_by_id:
        return True
    if budget.claim_provider_sets(provider_counts_by_id) is None:
        raise PTG2LocationScopeError(_GEO_PROVIDER_SCOPE_ERROR)
    complete_npis_by_set = await _exact_geo_rate_member_npis(
        session,
        serving_tables,
        provider_counts_by_id,
    )
    provider_set_ids_by_npi: dict[int, list[str]] = defaultdict(list)
    for provider_set_id, provider_npis in complete_npis_by_set.items():
        npis_by_set[provider_set_id] = ()
        for npi in provider_npis:
            provider_set_ids_by_npi[int(npi)].append(provider_set_id)
    matched_npis_by_set = await _geo_matched_npis_by_set(
        session,
        serving_tables,
        args,
        provider_set_ids_by_npi,
        matched_location_rows_by_npi,
    )
    if matched_npis_by_set is None:
        return False
    npis_by_set.update(
        {provider_set_id: tuple(matched_npis) for provider_set_id, matched_npis in matched_npis_by_set.items()}
    )
    return True


def _next_geo_provider_expansion_batch(
    rate_rows: Sequence[Mapping[str, Any]],
    start: int,
    budget: _GeoRateSelectionBudget,
    *,
    maximum_possible_results: int | None,
) -> list[Mapping[str, Any]]:
    """Take the largest ordered set batch that fits the remaining sealed caps."""

    remaining_members = budget.maximum_candidate_members - budget.candidate_members
    remaining_sets = min(
        budget.caps.maximum_provider_sets,
        budget.maximum_geo_provider_sets - len(budget.provider_set_ids),
    )
    new_provider_counts_by_id: dict[str, int] = {}
    batch_rows: list[Mapping[str, Any]] = []
    possible_results = 0
    for rate_row in rate_rows[max(int(start), 0) :]:
        provider_set_id = _ptg2_manifest_id(rate_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 geo rate row is missing its provider-set identity")
        provider_count = _rate_row_provider_count(rate_row)
        if provider_count is None:
            raise PTG2ManifestArtifactError("PTG2 geo rate row is missing its provider count")
        known_count = budget.provider_counts_by_id.get(provider_set_id)
        batch_count = new_provider_counts_by_id.get(provider_set_id)
        if known_count is not None and known_count != provider_count:
            raise PTG2ManifestArtifactError("PTG2 geo rate rows disagree on their provider-set count")
        if batch_count is not None and batch_count != provider_count:
            raise PTG2ManifestArtifactError("PTG2 geo rate rows disagree on their provider-set count")
        if known_count is None and batch_count is None:
            if (
                len(new_provider_counts_by_id) >= remaining_sets
                or sum(new_provider_counts_by_id.values()) + provider_count > remaining_members
            ):
                break
            new_provider_counts_by_id[provider_set_id] = provider_count
        batch_rows.append(rate_row)
        possible_results += provider_count
        if maximum_possible_results is not None and possible_results >= max(int(maximum_possible_results), 1):
            break
    if not batch_rows:
        raise PTG2LocationScopeError(_GEO_PROVIDER_SCOPE_ERROR)
    return batch_rows


@dataclass(frozen=True)
class _GeoProviderCompletionRequest:
    code_rows: list[Mapping[str, Any]]
    serving_rows: list[dict[str, Any]]
    selected_npis: tuple[int, ...]
    filtered_npis_by_set: Mapping[str, tuple[int, ...]]
    source_trace_set_hash: str | None
    network_names: list[str]
    descending: bool
    is_source_exhausted: bool
    budget: _GeoRateSelectionBudget
    forward_limits: _V4GeoRateForwardLimits


async def _geo_completion_provider_set_keys(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoProviderCompletionRequest,
) -> tuple[dict[int, tuple[int, ...]], tuple[int, ...]]:
    """Resolve selected-NPI memberships and their exact code intersection."""

    request.budget.require_graph_batch_capacity()
    with (
        v4_graph_request_scope(),
        v4_graph_taxonomy_projection_scope(
            maximum_members=request.forward_limits.maximum_projection_members,
            maximum_pages=request.forward_limits.scan_budget.maximum_fragments,
            maximum_bytes=request.forward_limits.scan_budget.maximum_raw_payload_bytes,
            maximum_batches=request.forward_limits.maximum_graph_batches,
        ),
    ):
        provider_set_keys_by_npi = await _v4_direct_npi_memberships(
            session,
            serving_tables,
            request.selected_npis,
            max_members=request.forward_limits.maximum_retained_memberships,
        )
    candidate_provider_set_keys = tuple(
        sorted(
            {
                int(provider_set_key)
                for provider_set_keys in provider_set_keys_by_npi.values()
                for provider_set_key in provider_set_keys
            }
        )
    )
    if not candidate_provider_set_keys:
        raise PTG2ManifestArtifactError("PTG2 geo selected-provider completion has no provider sets")
    completion_provider_set_keys = await _oversized_geo_code_provider_sets(
        session,
        serving_tables,
        tuple(_manifest_code_rows_by_key(request.code_rows)),
        candidate_provider_set_keys,
        request.budget,
        request.forward_limits.maximum_retained_memberships,
        request.forward_limits.maximum_code_sets,
    )
    return provider_set_keys_by_npi, completion_provider_set_keys


async def _geo_completion_memberships(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoProviderCompletionRequest,
    provider_set_keys_by_npi: Mapping[int, tuple[int, ...]],
    completion_provider_set_keys: tuple[int, ...],
) -> tuple[dict[int, str], dict[int, tuple[str, ...]]]:
    """Validate exact selected-provider memberships and charge their union."""

    provider_set_id_by_key = await _provider_set_ids_for_keys(
        session,
        serving_tables,
        completion_provider_set_keys,
    )
    if set(provider_set_id_by_key) != set(completion_provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 geo completion references an unknown provider set")
    provider_set_ids_by_npi = _v4_direct_set_ids(
        request.selected_npis,
        provider_set_keys_by_npi,
        provider_set_id_by_key,
    )
    if any(
        not {
            provider_set_id
            for provider_set_id, provider_npis in request.filtered_npis_by_set.items()
            if npi in provider_npis
        }.issubset(provider_set_ids_by_npi.get(npi, ()))
        for npi in request.selected_npis
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 scoped NPI completion is missing a ranked membership")
    completion_provider_set_ids = tuple(
        dict.fromkeys(
            provider_set_id for npi in request.selected_npis for provider_set_id in provider_set_ids_by_npi[npi]
        )
    )
    request.budget.claim_completion_provider_sets(completion_provider_set_ids)
    return provider_set_id_by_key, provider_set_ids_by_npi


async def _geo_completion_rate_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoProviderCompletionRequest,
    completion_provider_set_keys: tuple[int, ...],
    provider_set_id_by_key: Mapping[int, str],
) -> list[dict[str, Any]]:
    """Read the exact completion rows under the sealed forward budget."""

    try:
        completion_rows, completion_provider_set_id_by_key = await _v4_pattern_completion_rows(
            session,
            serving_tables,
            _V4PatternCompletionRequest(
                code_rows=request.code_rows,
                prefix_rows=request.serving_rows,
                candidate_provider_set_keys=completion_provider_set_keys,
                source_trace_set_hash=request.source_trace_set_hash,
                network_names=request.network_names,
                descending=request.descending,
                is_source_exhausted=request.is_source_exhausted,
                maximum_occurrences=(
                    len(request.serving_rows)
                    + max(
                        request.budget.caps.maximum_rate_rows - request.budget.rate_rows,
                        0,
                    )
                ),
                maximum_code_sets=min(
                    request.forward_limits.maximum_code_sets,
                    request.budget.maximum_geo_provider_sets,
                ),
                scan_budget=request.forward_limits.scan_budget,
            ),
        )
    except ForwardReadBudgetExceeded as exc:
        raise PTG2OnlineWorkBudgetExceeded("forward_scan") from exc
    if completion_provider_set_id_by_key != provider_set_id_by_key:
        raise PTG2ManifestArtifactError("PTG2 geo completion disagrees with its provider-code scope")
    if not request.is_source_exhausted:
        request.budget.claim_rate_page(len(completion_rows))
    return completion_rows


async def _geo_provider_expansion_completion(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoProviderCompletionRequest,
) -> tuple[list[dict[str, Any]], dict[int, tuple[str, ...]]]:
    """Complete selected NPIs through the bounded filtered-reverse path."""

    if (
        request.is_source_exhausted
        and request.serving_rows
        and all(
            (provider_set_id := _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")))
            and provider_set_id in request.filtered_npis_by_set
            for serving_row in request.serving_rows
        )
    ):
        provider_set_ids_by_npi = {
            npi: tuple(
                provider_set_id
                for provider_set_id, provider_npis in (request.filtered_npis_by_set.items())
                if npi in provider_npis
            )
            for npi in request.selected_npis
        }
        if any(not provider_set_ids_by_npi[npi] for npi in request.selected_npis):
            raise PTG2ManifestArtifactError("PTG2 exhausted geo completion lost a selected membership")
        return list(request.serving_rows), provider_set_ids_by_npi

    keys_by_npi, completion_keys = await _geo_completion_provider_set_keys(session, serving_tables, request)
    set_id_by_key, set_ids_by_npi = await _geo_completion_memberships(
        session, serving_tables, request, keys_by_npi, completion_keys
    )
    completion_rows = await _geo_completion_rate_rows(session, serving_tables, request, completion_keys, set_id_by_key)
    return completion_rows, set_ids_by_npi


@dataclass(frozen=True)
class _FilteredProviderExpansionRequest:
    row_data: list[dict[str, Any]]
    args: Mapping[str, Any]
    target_count: int
    npis_by_set: dict[str, tuple[int, ...]]
    geo_budget: _GeoRateSelectionBudget | None = None
    complete_price_key_boundary: bool = False
    scan_to_exhaustion: bool = False


async def _provider_expansion_npis_for_row(
    session,
    serving_tables: PTG2ServingTables,
    request: _FilteredProviderExpansionRequest,
    serving_row: Mapping[str, Any],
) -> tuple[str, tuple[int, ...]]:
    """Return the authenticated set identity and filtered provider members."""

    provider_set_id = _ptg2_manifest_id(serving_row.get("provider_set_global_id_128"))
    if not provider_set_id:
        raise PTG2ManifestArtifactError("PTG2 strict V3 rate is missing its provider-set identity")
    if provider_set_id not in request.npis_by_set:
        if request.geo_budget is not None:
            raise PTG2ManifestArtifactError("PTG2 geo provider expansion missed its sealed set batch")
        request.npis_by_set[provider_set_id] = await _filtered_provider_npis_for_expansion_set(
            session,
            serving_tables,
            provider_set_id,
            request.args,
            target_count=request.target_count,
        )
    return provider_set_id, request.npis_by_set[provider_set_id]


async def _rank_filtered_provider_expansion_prefix(
    session,
    serving_tables: PTG2ServingTables,
    request: _FilteredProviderExpansionRequest,
) -> tuple[
    dict[_ProviderExpansionKey, int],
    tuple[int, ...],
    tuple[str, ...],
]:
    """Rank a provider-filtered prefix without expanding every rate member."""

    rank_by_key: dict[_ProviderExpansionKey, int] = {}
    selected_npi_order_by_value: dict[int, None] = {}
    selected_provider_set_order_by_id: dict[str, None] = {}
    boundary_price_key: int | None = None
    for serving_row in request.row_data:
        row_price_key = _manifest_response_row_order(serving_row)[0]
        if (
            request.complete_price_key_boundary
            and boundary_price_key is not None
            and row_price_key != boundary_price_key
        ):
            break
        provider_set_id, provider_npis = await _provider_expansion_npis_for_row(
            session, serving_tables, request, serving_row
        )
        for npi in provider_npis:
            key = _provider_expansion_key(serving_row, npi=npi)
            if key in rank_by_key:
                continue
            rank_by_key[key] = len(rank_by_key)
            selected_provider_set_order_by_id[provider_set_id] = None
            selected_npi_order_by_value[int(npi)] = None
            if len(rank_by_key) < request.target_count:
                continue
            if request.scan_to_exhaustion:
                continue
            if request.complete_price_key_boundary:
                boundary_price_key = row_price_key
                continue
            return (
                rank_by_key,
                tuple(selected_npi_order_by_value),
                tuple(selected_provider_set_order_by_id),
            )
    return (
        rank_by_key,
        tuple(selected_npi_order_by_value),
        tuple(selected_provider_set_order_by_id),
    )


def _cached_provider_set_ids_for_npis(
    shared_snapshot_key: int | str,
    npis: tuple[int, ...],
) -> tuple[dict[int, tuple[str, ...]], tuple[int, ...]]:
    """Return cached reverse memberships and NPIs that still need loading."""

    provider_set_ids_by_npi: dict[int, tuple[str, ...]] = {}
    uncached_npis: list[int] = []
    for npi in npis:
        cache_key = (shared_snapshot_key, npi)
        cached_provider_set_ids = _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE.get(cache_key)
        if cached_provider_set_ids is None:
            uncached_npis.append(npi)
            continue
        _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE.move_to_end(cache_key)
        provider_set_ids_by_npi[npi] = cached_provider_set_ids
    return provider_set_ids_by_npi, tuple(uncached_npis)


def _cache_provider_set_ids_for_npis(
    shared_snapshot_key: int | str,
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
) -> None:
    """Cache reverse provider-set memberships for one sealed snapshot."""

    for npi, provider_set_ids in provider_set_ids_by_npi.items():
        cache_key = (shared_snapshot_key, npi)
        _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE[cache_key] = provider_set_ids
        _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE.move_to_end(cache_key)
        while len(_PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE) > _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES:
            _PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE.popitem(last=False)


async def _scoped_v4_provider_set_ids(
    session,
    serving_tables: PTG2ServingTables,
    npis: tuple[int, ...],
    allowed_provider_set_keys: frozenset[int],
) -> dict[int, tuple[str, ...]]:
    """Resolve code-scoped V4 memberships without populating the global cache."""

    if not allowed_provider_set_keys:
        return {npi: () for npi in npis}
    scoped_keys_by_npi = await _v4_sets_by_npi(
        session,
        serving_tables,
        npis,
        allowed_provider_set_keys=allowed_provider_set_keys,
    )
    referenced_keys = {
        int(provider_set_key)
        for provider_set_keys in scoped_keys_by_npi.values()
        for provider_set_key in provider_set_keys
    }
    provider_set_id_by_key = await _provider_set_ids_for_keys(
        session,
        serving_tables,
        referenced_keys,
    )
    if set(provider_set_id_by_key) != referenced_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing provider-set dictionary key")
    return {
        npi: tuple(provider_set_id_by_key[provider_set_key] for provider_set_key in scoped_keys_by_npi.get(npi, ()))
        for npi in npis
    }


async def _unscoped_v4_provider_set_ids(
    session,
    serving_tables: PTG2ServingTables,
    uncached_npis: tuple[int, ...],
) -> dict[int, tuple[str, ...]]:
    """Resolve snapshot-wide V4 memberships for uncached NPIs."""

    provider_set_keys_by_npi = await _v4_sets_by_npi(
        session,
        serving_tables,
        uncached_npis,
    )
    all_provider_set_keys = {
        int(provider_set_key)
        for provider_set_keys in provider_set_keys_by_npi.values()
        for provider_set_key in provider_set_keys
    }
    provider_set_id_by_key = await _provider_set_ids_for_keys(
        session,
        serving_tables,
        all_provider_set_keys,
    )
    if set(provider_set_id_by_key) != all_provider_set_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing provider-set dictionary key")
    return {
        npi: tuple(
            provider_set_id_by_key[provider_set_key] for provider_set_key in provider_set_keys_by_npi.get(npi, ())
        )
        for npi in uncached_npis
    }


async def _legacy_provider_set_ids_for_npis(
    session,
    serving_tables: PTG2ServingTables,
    uncached_npis: tuple[int, ...],
) -> dict[int, tuple[str, ...]]:
    """Resolve legacy snapshot-wide NPI memberships through stable IDs."""

    member_id_by_npi = {npi: _ptg2_npi_member_id(npi) for npi in uncached_npis}
    groups_by_member = await _shared_graph_members_by_id(
        session,
        serving_tables,
        "provider_npi_group",
        tuple(member_id_by_npi.values()),
    )
    group_ids = tuple(
        dict.fromkeys(
            group_id for member_id in member_id_by_npi.values() for group_id in groups_by_member.get(member_id, ())
        )
    )
    sets_by_group = await _manifest_sets_by_group(
        session,
        serving_tables,
        group_ids,
    )
    return {
        npi: tuple(
            dict.fromkeys(
                provider_set_id
                for group_id in groups_by_member.get(member_id, ())
                for provider_set_id in sets_by_group.get(group_id, ())
            )
        )
        for npi, member_id in member_id_by_npi.items()
    }


async def _provider_set_ids_for_selected_npis(
    session,
    serving_tables: PTG2ServingTables,
    npis: tuple[int, ...],
    *,
    allowed_provider_set_keys: frozenset[int] | None = None,
) -> dict[int, tuple[str, ...]]:
    """Resolve provider-set memberships for selected NPIs with sealed caching."""

    if not npis:
        return {}
    normalized_allowed_keys = (
        None
        if allowed_provider_set_keys is None
        else frozenset(int(provider_set_key) for provider_set_key in allowed_provider_set_keys)
    )
    if serving_tables.uses_v4_graph and normalized_allowed_keys is not None:
        return await _scoped_v4_provider_set_ids(
            session,
            serving_tables,
            npis,
            normalized_allowed_keys,
        )
    shared_snapshot_key = _provider_cache_snapshot_key(serving_tables)
    provider_set_ids_by_npi, uncached_npis = _cached_provider_set_ids_for_npis(
        shared_snapshot_key,
        npis,
    )
    if not uncached_npis:
        return provider_set_ids_by_npi
    if serving_tables.uses_v4_graph:
        resolved_provider_set_ids_by_npi = await _unscoped_v4_provider_set_ids(
            session,
            serving_tables,
            uncached_npis,
        )
    else:
        resolved_provider_set_ids_by_npi = await _legacy_provider_set_ids_for_npis(
            session,
            serving_tables,
            uncached_npis,
        )
    provider_set_ids_by_npi.update(resolved_provider_set_ids_by_npi)
    _cache_provider_set_ids_for_npis(
        shared_snapshot_key,
        resolved_provider_set_ids_by_npi,
    )
    return provider_set_ids_by_npi


async def _selected_provider_rows_by_set(
    session,
    serving_tables: PTG2ServingTables,
    *,
    npis: tuple[int, ...],
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
    args: Mapping[str, Any],
    snapshot_id: str,
    matched_location_rows_by_npi: Mapping[int, Mapping[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]] | None:
    provider_rows = await _enriched_provider_rows_for_npis(
        session,
        npis=npis,
        limit=max(len(npis), 1),
        plan_id=str(args.get("plan_id") or args.get("plan_external_id") or "").strip() or None,
        snapshot_id=snapshot_id,
        source_key=serving_tables.source_key or str(args.get("source_key") or "").strip() or None,
        **({"min_address_sources": parse_min_address_sources(args)} if parse_min_address_sources(args) else {}),
    )
    if provider_rows is None:
        return None
    provider_by_npi = {
        int(provider_row["npi"]): provider_row for provider_row in provider_rows if provider_row.get("npi") is not None
    }
    if matched_location_rows_by_npi is not None:
        missing_location_npis = set(npis).difference(matched_location_rows_by_npi)
        if missing_location_npis:
            raise PTG2ManifestArtifactError("PTG2 geo provider expansion lost a selected location witness")
        provider_by_npi = {
            npi: _graph_provider_data(
                dict(matched_location_rows_by_npi[npi]),
                provider_by_npi.get(npi),
                "entity_address_unified",
                **({"min_address_sources": parse_min_address_sources(args)} if parse_min_address_sources(args) else {}),
            )
            for npi in npis
        }
    provider_set_ids = tuple(
        dict.fromkeys(provider_set_id for npi in npis for provider_set_id in provider_set_ids_by_npi.get(npi, ()))
    )
    return {
        provider_set_id: [
            provider_by_npi.get(npi) or {"npi": npi, "provider_name": "TiC provider"}
            for npi in npis
            if provider_set_id in provider_set_ids_by_npi.get(npi, ())
        ]
        for provider_set_id in provider_set_ids
    }


def _candidate_audit_provider_rows_by_set(
    *,
    candidate_npi: int,
    serving_rows: Iterable[Mapping[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Resolve only the audited NPI, without requiring address enrichment."""

    candidate_provider_set_ids = tuple(
        dict.fromkeys(
            provider_set_id
            for serving_row in serving_rows
            if (provider_set_id := _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")))
        )
    )
    return {
        provider_set_id: [
            {
                "npi": candidate_npi,
                "provider_name": "TiC provider",
            }
        ]
        for provider_set_id in candidate_provider_set_ids
    }


async def _exact_npi_provider_rows_by_set(
    session,
    serving_tables: PTG2ServingTables,
    *,
    npi: int,
    serving_rows: Iterable[Mapping[str, Any]],
    args: Mapping[str, Any],
    snapshot_id: str,
) -> dict[str, list[dict[str, Any]]] | None:
    """Enrich only the requested NPI for its already-proven provider sets."""

    provider_set_ids = tuple(
        dict.fromkeys(
            provider_set_id
            for serving_row in serving_rows
            if (provider_set_id := _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")))
        )
    )
    return await _selected_provider_rows_by_set(
        session,
        serving_tables,
        npis=(npi,),
        provider_set_ids_by_npi={npi: provider_set_ids},
        args=args,
        snapshot_id=snapshot_id,
    )


_PTG2_EXACT_BILLING_MAX_PROVIDER_GROUPS = 2048


_PTG2_EXACT_BILLING_MAX_ASSOCIATION_EDGES = 8192


def _validated_exact_group_keys_by_set(
    groups_by_set: Mapping[int, tuple[int, ...]],
    *,
    provider_set_keys: tuple[int, ...],
    exact_group_keys: tuple[int, ...],
) -> dict[int, tuple[int, ...]]:
    """Keep a complete set scope containing only requested exact groups."""

    allowed_group_keys = frozenset(exact_group_keys)
    has_invalid_scope = set(groups_by_set) != set(provider_set_keys) or any(
        not set(group_keys).issubset(allowed_group_keys) for group_keys in groups_by_set.values()
    )
    if has_invalid_scope:
        raise PTG2ManifestArtifactError("PTG2 V4 exact billing-association projection is incomplete")
    association_edge_count = sum(len(group_keys) for group_keys in groups_by_set.values())
    if association_edge_count > _PTG2_EXACT_BILLING_MAX_ASSOCIATION_EDGES:
        raise PTG2ManifestArtifactError("PTG2 exact billing association scope exceeds its edge limit")
    return dict(groups_by_set)


async def _v4_exact_source_groups(
    session,
    *,
    snapshot_key: int,
    relation: str,
    owner_keys: tuple[int, ...],
    exact_group_keys: tuple[int, ...],
    maximum_projection_members: int,
    schema_name: str = PTG2_SCHEMA,
) -> dict[int, tuple[int, ...]]:
    """Read one exact group intersection within its remaining logical budget."""

    if not owner_keys:
        return {}
    return await lookup_v4_relation_intersections(
        session,
        snapshot_key=snapshot_key,
        relation=relation,
        owner_keys=owner_keys,
        allowed_member_keys=exact_group_keys,
        schema_name=schema_name,
        max_members=maximum_projection_members,
    )


async def _v4_pattern_exact_groups(
    session,
    *,
    snapshot_key: int,
    provider_set_keys: tuple[int, ...],
    exact_group_keys: tuple[int, ...],
    schema_name: str = PTG2_SCHEMA,
) -> dict[int, tuple[int, ...]]:
    """Transpose exact group incidence without expanding whole pattern groups."""
    from api.ptg2_billing_exact_reader import transpose_exact_pattern_groups

    return await transpose_exact_pattern_groups(
        session,
        snapshot_key=snapshot_key,
        provider_set_keys=provider_set_keys,
        exact_group_keys=exact_group_keys,
        schema_name=schema_name,
    )


async def _v4_exact_groups_by_set(
    session,
    serving_tables: PTG2ServingTables,
    *,
    provider_set_keys: Iterable[int],
    exact_group_keys: Iterable[int],
    allow_direct_transpose: bool = False,
) -> dict[int, tuple[int, ...]]:
    """Intersect retained V4 sets with only the exact NPI's groups."""

    normalized_set_keys = tuple(sorted({int(key) for key in provider_set_keys}))
    normalized_group_keys = tuple(sorted({int(key) for key in exact_group_keys}))
    snapshot_key = _required_shared_snapshot_key(serving_tables)
    schema_name = _payload_schema(serving_tables)
    with _v4_source_scope(_v4_hot_prefix_limits(serving_tables), len(normalized_set_keys)):
        graph_root = await load_v4_graph_root(session, snapshot_key, schema_name=schema_name)
        if graph_root.representation == "direct_v1":
            from api.ptg2_billing_exact_reader import resolve_exact_direct_groups

            groups_by_set = await resolve_exact_direct_groups(
                session,
                snapshot_key=snapshot_key,
                provider_set_keys=normalized_set_keys,
                exact_group_keys=normalized_group_keys,
                allow_transpose=allow_direct_transpose,
                schema_name=schema_name,
            )
        else:
            groups_by_set = await _v4_pattern_exact_groups(
                session,
                snapshot_key=snapshot_key,
                provider_set_keys=normalized_set_keys,
                exact_group_keys=normalized_group_keys,
                schema_name=schema_name,
            )
    return _validated_exact_group_keys_by_set(
        groups_by_set, provider_set_keys=normalized_set_keys, exact_group_keys=normalized_group_keys
    )


async def _exact_provider_set_keys_by_id(
    session,
    serving_tables: PTG2ServingTables,
    serving_rows: Iterable[Mapping[str, Any]],
) -> dict[str, int]:
    """Resolve every retained rate option to one V4 provider-set key."""

    provider_set_ids: list[str] = []
    for serving_row in serving_rows:
        provider_set_id = _ptg2_manifest_id(serving_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 exact billing association references an unknown provider set")
        if provider_set_id not in provider_set_ids:
            provider_set_ids.append(provider_set_id)
    if not provider_set_ids:
        raise PTG2ManifestArtifactError("PTG2 exact billing association has no provider set")
    if len(provider_set_ids) > _PTG2_EXACT_BILLING_MAX_PROVIDER_GROUPS:
        raise PTG2ManifestArtifactError("PTG2 exact billing association scope exceeds its provider-set limit")
    provider_set_keys_by_id = await _provider_set_keys_for_ids(
        session,
        serving_tables,
        tuple(provider_set_ids),
    )
    if set(provider_set_keys_by_id) != set(provider_set_ids):
        raise PTG2ManifestArtifactError("PTG2 exact billing association references an unknown provider set")
    return provider_set_keys_by_id


async def _exact_group_keys_by_id(
    session,
    serving_tables: PTG2ServingTables,
    npi: int,
) -> dict[str, int]:
    """Resolve the exact NPI's bounded provider-group witness dictionary."""

    exact_group_ids = await _shared_graph_members_for_id(
        session,
        serving_tables,
        "provider_npi_group",
        _ptg2_npi_member_id(npi),
        max_members=_PTG2_EXACT_BILLING_MAX_PROVIDER_GROUPS,
    )
    if not exact_group_ids:
        raise PTG2ManifestArtifactError("PTG2 exact billing association has no provider-group witness")
    group_keys_by_id = await _shared_provider_group_keys_for_ids(
        session,
        serving_tables,
        exact_group_ids,
    )
    if set(group_keys_by_id) != set(exact_group_ids):
        raise PTG2ManifestArtifactError("PTG2 exact billing association references an unknown provider group")
    return group_keys_by_id


def _exact_group_ids_by_set(
    provider_set_keys_by_id: Mapping[str, int],
    group_keys_by_id: Mapping[str, int],
    group_keys_by_set: Mapping[int, tuple[int, ...]],
) -> dict[str, tuple[str, ...]]:
    """Translate exact V4 group intersections back to stable public IDs."""

    group_id_by_key = {
        provider_group_key: provider_group_id for provider_group_id, provider_group_key in group_keys_by_id.items()
    }
    if len(group_id_by_key) != len(group_keys_by_id):
        raise PTG2ManifestArtifactError("PTG2 exact billing association provider-group keys are inconsistent")
    group_ids_by_set = {
        provider_set_id: tuple(group_id_by_key[group_key] for group_key in group_keys_by_set.get(provider_set_key, ()))
        for provider_set_id, provider_set_key in provider_set_keys_by_id.items()
    }
    if any(not group_ids for group_ids in group_ids_by_set.values()):
        raise PTG2ManifestArtifactError("PTG2 exact billing association omitted a provider-set witness")
    return group_ids_by_set


async def _exact_npi_billing_associations_by_set(
    session,
    serving_tables: PTG2ServingTables,
    *,
    npi: int,
    serving_rows: Iterable[Mapping[str, Any]],
) -> dict[str, tuple[dict[str, Any], ...]]:
    """Resolve one bounded exact-NPI group and billing map for all options."""

    from api.ptg2_billing_exact_reader import exact_billing_groups_for_npi

    provider_set_keys_by_id = await _exact_provider_set_keys_by_id(session, serving_tables, serving_rows)
    group_ids_by_set = await exact_billing_groups_for_npi(
        session,
        serving_tables,
        npi=npi,
        provider_set_keys_by_id=provider_set_keys_by_id,
    )
    association_by_group = await load_provider_group_billing_associations(
        session,
        schema_name=_payload_schema(serving_tables),
        snapshot_key=_required_shared_snapshot_key(serving_tables),
        provider_group_refs={group_id for group_ids in group_ids_by_set.values() for group_id in group_ids},
    )
    return {
        provider_set_id: tuple(association_by_group[group_id] for group_id in group_ids)
        for provider_set_id, group_ids in group_ids_by_set.items()
    }


async def _billing_associations_for_exact_npi_request(
    session,
    serving_tables: PTG2ServingTables,
    *,
    include_providers: bool,
    explicit_npi_scope: _ExplicitNpiGraphScope | None,
    serving_rows: Iterable[Mapping[str, Any]],
) -> dict[str, tuple[dict[str, Any], ...]]:
    """Load billing evidence only for a provider-expanded exact V4 NPI."""

    if not include_providers or explicit_npi_scope is None or not serving_tables.uses_v4_graph:
        return {}
    try:
        return await _exact_npi_billing_associations_by_set(
            session,
            serving_tables,
            npi=explicit_npi_scope.npi,
            serving_rows=serving_rows,
        )
    except (PTG2SharedBlockError, PTG2ManifestArtifactError) as exc:
        from api.ptg2_billing_exact_reader import is_exact_billing_capacity_error

        if not is_exact_billing_capacity_error(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("retained_memberships") from exc


@dataclass(frozen=True)
class _V4ProviderExpansionRequestCaps:
    """Aggregate hot-work ceilings for one provider-expanded CPT request."""

    rate_page_rows: int
    maximum_rate_rows: int
    maximum_provider_sets: int
    maximum_graph_batches: int


def _v4_provider_expansion_request_caps(
    serving_tables: PTG2ServingTables,
    *,
    target_count: int,
) -> _V4ProviderExpansionRequestCaps:
    """Combine sealed per-set graph limits with aggregate request limits."""

    sealed_hot_limits = _v4_hot_prefix_limits(serving_tables)
    if max(int(target_count), 1) > sealed_hot_limits.target:
        raise PTG2ManifestArtifactError(
            "PTG2 V4 provider expansion exceeds the sealed hot-prefix target; "
            "an explicit exact cold request is required"
        )
    return _V4ProviderExpansionRequestCaps(
        rate_page_rows=sealed_hot_limits.provider_expansion_rate_page_rows,
        maximum_rate_rows=(sealed_hot_limits.maximum_provider_expansion_rate_rows),
        maximum_provider_sets=(sealed_hot_limits.maximum_provider_expansion_provider_sets),
        maximum_graph_batches=(sealed_hot_limits.maximum_provider_expansion_graph_batches),
    )


@dataclass
class _V4ProviderExpansionBudget:
    """Track only rate rows and provider sets actually visited by this request."""

    caps: _V4ProviderExpansionRequestCaps
    rate_rows: int = 0
    graph_batches: int = 0
    provider_set_ids: set[str] = field(default_factory=set)

    @property
    def remaining_rate_rows(self) -> int:
        """Return the sealed logical-rate capacity left in this request."""

        return max(self.caps.maximum_rate_rows - self.rate_rows, 0)

    def require_rate_capacity(self, row_count: int) -> None:
        """Fail before a logical read that cannot fit the sealed request cap."""

        if max(int(row_count), 0) > self.remaining_rate_rows:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError(
                "PTG2 V4 hot provider expansion exceeded its rate-row cap; an explicit exact cold request is required"
            )

    def charge_rate_rows(self, row_count: int) -> None:
        """Charge every logical rate row returned by one physical page."""

        normalized_count = max(int(row_count), 0)
        self.require_rate_capacity(normalized_count)
        self.rate_rows += normalized_count
        record_v4_provider_expansion_work(rate_rows=normalized_count)

    def require_graph_batch_capacity(self) -> None:
        """Fail before a graph traversal that exceeds the sealed batch cap."""

        if self.graph_batches >= self.caps.maximum_graph_batches:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError(
                "PTG2 V4 hot provider expansion exceeded its graph-batch cap; "
                "an explicit exact cold request is required"
            )

    def charge_provider_set_batch(
        self,
        provider_set_ids: tuple[str, ...],
    ) -> None:
        """Charge one graph batch containing only first-seen provider sets."""

        if not provider_set_ids or any(
            provider_set_id in self.provider_set_ids for provider_set_id in provider_set_ids
        ):
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError("PTG2 V4 provider expansion graph batch is empty or repeated")
        if len(self.provider_set_ids) + len(provider_set_ids) > self.caps.maximum_provider_sets:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError(
                "PTG2 V4 hot provider expansion exceeded its distinct-provider-set "
                "cap; an explicit exact cold request is required"
            )
        self.require_graph_batch_capacity()
        self.provider_set_ids.update(provider_set_ids)
        self.graph_batches += 1
        record_v4_provider_expansion_work(
            provider_sets=len(provider_set_ids),
            graph_batches=1,
        )

    def charge_completion_provider_sets(
        self,
        provider_set_ids: tuple[str, ...],
    ) -> None:
        """Charge one scoped reverse traversal and its exact set union."""

        normalized_provider_set_ids = set(provider_set_ids)
        if not normalized_provider_set_ids:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError("PTG2 V4 provider completion returned no provider sets")
        if len(self.provider_set_ids | normalized_provider_set_ids) > self.caps.maximum_provider_sets:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError(
                "PTG2 V4 hot provider expansion exceeded its distinct-provider-set "
                "cap; an explicit exact cold request is required"
            )
        self.require_graph_batch_capacity()
        new_provider_set_count = len(normalized_provider_set_ids - self.provider_set_ids)
        self.provider_set_ids.update(normalized_provider_set_ids)
        self.graph_batches += 1
        record_v4_provider_expansion_work(
            provider_sets=new_provider_set_count,
            graph_batches=1,
        )


@dataclass(frozen=True)
class _GeoRateSelection:
    """One exact ordered rate prefix after provider-set geo admission."""

    row_data: tuple[dict[str, Any], ...]
    exhausted: bool


@dataclass
class _GeoRateSelectionBudget:
    """Reject aggregate geo work before an oversized graph or SQL read."""

    caps: _V4ProviderExpansionRequestCaps
    maximum_candidate_members: int
    rate_rows: int = 0
    graph_batches: int = 0
    candidate_members: int = 0
    provider_set_ids: set[str] = field(default_factory=set)
    provider_counts_by_id: dict[str, int] = field(default_factory=dict)
    reverse_geo_scope: tuple[tuple[int, ...], bool, int] | None = None
    reverse_provider_set_keys_by_npi: dict[int, tuple[int, ...]] = field(default_factory=dict)

    @property
    def maximum_geo_provider_sets(self) -> int:
        """Return the cumulative set ceiling derived from sealed read caps."""

        return min(
            self.caps.maximum_rate_rows,
            min(
                self.caps.rate_page_rows,
                self.caps.maximum_provider_sets,
            )
            * self.caps.maximum_graph_batches,
        )

    def claim_rate_page(self, row_count: int) -> None:
        """Charge one disjoint ordered-rate page before further work."""

        normalized_count = max(int(row_count), 0)
        if self.rate_rows + normalized_count > self.caps.maximum_rate_rows:
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")
        self.rate_rows += normalized_count

    def claim_provider_sets(
        self,
        provider_counts_by_id: Mapping[str, int],
        *,
        use_reverse_geo_scope: bool = False,
    ) -> int | None:
        """Charge first-seen sets and return permitted forward members."""

        provider_set_ids = set(provider_counts_by_id)
        if not provider_set_ids or provider_set_ids.intersection(self.provider_set_ids):
            raise PTG2ManifestArtifactError("PTG2 geo rate selection repeated a provider-set graph batch")
        candidate_members = sum(max(int(provider_count), 0) for provider_count in provider_counts_by_id.values())
        if (
            len(provider_set_ids) > self.caps.maximum_provider_sets
            or len(self.provider_set_ids) + len(provider_set_ids) > self.maximum_geo_provider_sets
            or self.graph_batches >= self.caps.maximum_graph_batches
        ):
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")
        claimed_candidate_members = None
        if not use_reverse_geo_scope and self.candidate_members + candidate_members <= self.maximum_candidate_members:
            claimed_candidate_members = candidate_members
        self.provider_set_ids.update(provider_set_ids)
        self.provider_counts_by_id.update(provider_counts_by_id)
        if claimed_candidate_members is not None:
            self.candidate_members += claimed_candidate_members
        self.graph_batches += 1
        return claimed_candidate_members

    def claim_completion_provider_sets(
        self,
        provider_set_ids: Iterable[str],
    ) -> None:
        """Charge bounded batches for selected-NPI reverse completion."""

        new_provider_set_ids = set(provider_set_ids).difference(self.provider_set_ids)
        required_batches = max(
            (len(new_provider_set_ids) + self.caps.maximum_provider_sets - 1) // self.caps.maximum_provider_sets,
            1,
        )
        if (
            len(self.provider_set_ids) + len(new_provider_set_ids) > self.maximum_geo_provider_sets
            or self.graph_batches + required_batches > self.caps.maximum_graph_batches
        ):
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")
        self.provider_set_ids.update(new_provider_set_ids)
        self.graph_batches += required_batches

    def require_graph_batch_capacity(self) -> None:
        """Fail before a graph traversal exceeds the sealed batch cap."""

        if self.graph_batches >= self.caps.maximum_graph_batches:
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")


def _geo_rate_selection_budget(
    serving_tables: PTG2ServingTables,
) -> _GeoRateSelectionBudget:
    """Bind the rate-first geo path to existing sealed and request limits."""

    hot_limits = _v4_hot_prefix_limits(serving_tables)
    return _GeoRateSelectionBudget(
        _V4ProviderExpansionRequestCaps(
            rate_page_rows=hot_limits.provider_expansion_rate_page_rows,
            maximum_rate_rows=hot_limits.maximum_provider_expansion_rate_rows,
            maximum_provider_sets=(hot_limits.maximum_provider_expansion_provider_sets),
            maximum_graph_batches=(hot_limits.maximum_provider_expansion_graph_batches),
        ),
        maximum_candidate_members=max(
            _ptg2_manifest_location_match_limit() * 20,
            1,
        ),
    )


@dataclass(frozen=True)
class _V4GeoRateForwardLimits:
    maximum_retained_memberships: int
    maximum_projection_members: int
    maximum_code_occurrences: int
    maximum_code_sets: int
    maximum_graph_batches: int
    scan_budget: ForwardReadBudget


def _v4_geo_rate_limit(manifest: Mapping[str, Any], field_name: str) -> int:
    try:
        value = int(manifest[field_name])
    except (KeyError, TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("PTG2 V4 sealed forward-read limits are malformed") from exc
    if value <= 0:
        raise PTG2ManifestArtifactError("PTG2 V4 sealed forward-read limits must be positive")
    return value


def _v4_geo_rate_forward_limits(
    serving_tables: PTG2ServingTables,
) -> _V4GeoRateForwardLimits:
    """Reuse the authenticated V4 physical-read caps for oversized geo rates."""

    projection_manifest = serving_tables.provider_graph_v4_inferred_taxonomy_candidates
    if not isinstance(projection_manifest, Mapping):
        raise PTG2ManifestArtifactError("PTG2 V4 snapshot is missing sealed forward-read limits")
    limits_by_name = {
        field_name: _v4_geo_rate_limit(projection_manifest, field_name)
        for field_name in (
            "max_online_inferred_taxonomy_retained_memberships",
            "max_online_candidate_pattern_projection_members",
            "max_online_inferred_taxonomy_graph_pages",
            "max_online_inferred_taxonomy_graph_bytes",
            "max_online_inferred_taxonomy_graph_batches",
            "max_online_filtered_reverse_code_occurrences",
            "max_online_filtered_reverse_code_sets",
        )
    }
    return _V4GeoRateForwardLimits(
        maximum_retained_memberships=limits_by_name["max_online_inferred_taxonomy_retained_memberships"],
        maximum_projection_members=limits_by_name["max_online_candidate_pattern_projection_members"],
        maximum_code_occurrences=limits_by_name["max_online_filtered_reverse_code_occurrences"],
        maximum_code_sets=limits_by_name["max_online_filtered_reverse_code_sets"],
        maximum_graph_batches=limits_by_name["max_online_inferred_taxonomy_graph_batches"],
        scan_budget=ForwardReadBudget(
            maximum_fragments=limits_by_name["max_online_inferred_taxonomy_graph_pages"],
            maximum_raw_payload_bytes=limits_by_name["max_online_inferred_taxonomy_graph_bytes"],
            maximum_row_capacity=(limits_by_name["max_online_filtered_reverse_code_occurrences"] + 1),
        ),
    )


def _geo_rate_provider_counts(
    rate_rows: Sequence[Mapping[str, Any]],
    known_provider_counts_by_id: Mapping[str, int],
) -> dict[str, int]:
    """Read authenticated counts for first-seen sets in one rate page."""

    provider_counts_by_id: dict[str, int] = {}
    for rate_row in rate_rows:
        provider_set_id = _ptg2_manifest_id(rate_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 geo rate row is missing its provider-set identity")
        provider_count = _rate_row_provider_count(rate_row)
        if provider_count is None:
            raise PTG2ManifestArtifactError("PTG2 geo rate row is missing its provider count")
        prior_count = known_provider_counts_by_id.get(provider_set_id)
        if prior_count is None:
            prior_count = provider_counts_by_id.setdefault(
                provider_set_id,
                provider_count,
            )
        if prior_count != provider_count:
            raise PTG2ManifestArtifactError("PTG2 geo rate rows disagree on their provider-set count")
    return provider_counts_by_id


async def _exact_geo_rate_member_npis(
    session,
    serving_tables: PTG2ServingTables,
    provider_counts_by_id: Mapping[str, int],
) -> dict[str, tuple[int, ...]]:
    """Expand one preflighted provider-set batch to exact member NPIs."""

    requested_limit = max(provider_counts_by_id.values(), default=0) + 1
    npis_by_set = await _provider_npis_for_sets(
        session,
        serving_tables,
        tuple(provider_counts_by_id),
        limit_per_set=max(requested_limit, 1),
    )
    if set(npis_by_set) != set(provider_counts_by_id) or any(
        len(npis_by_set.get(provider_set_id, ())) != provider_count
        for provider_set_id, provider_count in provider_counts_by_id.items()
    ):
        raise PTG2ManifestArtifactError("PTG2 geo rate membership disagrees with its provider count")
    return {
        provider_set_id: tuple(int(npi) for npi in npis_by_set[provider_set_id])
        for provider_set_id in provider_counts_by_id
    }


async def _geo_eligible_provider_sets(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    npis_by_set: Mapping[str, tuple[int, ...]],
) -> set[str] | None:
    """Semi-join exact rate members against source-assured geo locations."""

    provider_set_ids_by_npi: dict[int, set[str]] = defaultdict(set)
    for provider_set_id, provider_npis in npis_by_set.items():
        for npi in provider_npis:
            provider_set_ids_by_npi[int(npi)].add(provider_set_id)
    if not provider_set_ids_by_npi:
        return set()
    candidate_npis = tuple(sorted(provider_set_ids_by_npi))
    chunk_size = max(_ptg2_manifest_location_match_limit(), 1)
    eligible_provider_set_ids: set[str] = set()
    for chunk_start in range(0, len(candidate_npis), chunk_size):
        candidate_chunk = candidate_npis[chunk_start : chunk_start + chunk_size]
        location_rows = await _membership_npi_rows(
            session,
            serving_tables,
            args,
            candidate_npis=candidate_chunk,
            limit=len(candidate_chunk),
            offset=0,
        )
        if location_rows is None:
            return None
        for location_row in location_rows:
            raw_npi = location_row.get("npi")
            if raw_npi in (None, ""):
                continue
            npi = int(raw_npi)
            if npi not in provider_set_ids_by_npi:
                raise PTG2ManifestArtifactError("PTG2 geo membership escaped its candidate NPI scope")
            eligible_provider_set_ids.update(provider_set_ids_by_npi[npi])
        if eligible_provider_set_ids.issuperset(npis_by_set):
            break
    return eligible_provider_set_ids


def _reverse_geo_rate_set_ids(
    rate_rows: Sequence[Mapping[str, Any]],
    provider_counts_by_id: Mapping[str, int],
) -> dict[int, str]:
    """Bind one reverse rate scope to unique provider-set identities."""
    provider_set_id_by_key = {
        provider_set_key: provider_set_id
        for provider_set_key, provider_set_id in _v4_rate_scope_set_ids(
            rate_rows,
            None,
        ).items()
        if provider_set_id in provider_counts_by_id
    }
    if len(provider_set_id_by_key) != len(provider_counts_by_id) or set(provider_set_id_by_key.values()) != set(
        provider_counts_by_id
    ):
        raise PTG2ManifestArtifactError("PTG2 geo rate reverse scope lost a provider-set identity")
    return provider_set_id_by_key


async def _bounded_reverse_geo_npis(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    candidate_limit: int,
) -> tuple[tuple[int, ...], bool] | None:
    """Read one bounded geo scope and report whether its source ended."""

    location_rows = await _membership_npi_rows(
        session,
        serving_tables,
        args,
        candidate_npis=None,
        limit=candidate_limit,
        offset=0,
    )
    if location_rows is None:
        return None
    is_source_exhausted = not location_rows or _is_graph_location_source_exhausted(
        location_rows,
        candidate_limit,
    )
    candidate_npis = tuple(
        sorted(
            {int(location_row["npi"]) for location_row in location_rows if location_row.get("npi") not in (None, "")}
        )
    )
    return candidate_npis, is_source_exhausted


async def _cached_reverse_geo_scope(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    budget: _GeoRateSelectionBudget,
) -> tuple[tuple[int, ...], bool, int] | None:
    """Read and cache one bounded reverse-geo candidate scope."""

    if budget.reverse_geo_scope is not None:
        return budget.reverse_geo_scope
    candidate_limit = budget.maximum_candidate_members - budget.candidate_members
    if candidate_limit <= 0:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    bounded_geo_scope = await _bounded_reverse_geo_npis(
        session,
        serving_tables,
        args,
        candidate_limit,
    )
    if bounded_geo_scope is None:
        return None
    candidate_npis, is_source_exhausted = bounded_geo_scope
    budget.candidate_members += len(candidate_npis)
    if _is_ptg2_provider_filter_requested(args):
        candidate_npis = await _filter_npis_by_taxonomy(
            session,
            args,
            candidate_npis,
            limit=max(len(candidate_npis), 1),
        )
    budget.reverse_geo_scope = candidate_npis, is_source_exhausted, candidate_limit
    return budget.reverse_geo_scope


async def _reverse_geo_eligible_provider_sets(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_rows: Sequence[Mapping[str, Any]],
    provider_counts_by_id: Mapping[str, int],
    budget: _GeoRateSelectionBudget,
) -> set[str] | None:
    """Reverse-intersect one bounded geo scope with oversized V4 sets."""

    provider_set_id_by_key = _reverse_geo_rate_set_ids(
        rate_rows,
        provider_counts_by_id,
    )
    reverse_geo_scope = await _cached_reverse_geo_scope(
        session,
        serving_tables,
        args,
        budget,
    )
    if reverse_geo_scope is None:
        return None
    candidate_npis, is_source_exhausted, candidate_limit = reverse_geo_scope
    try:
        matches_by_npi = await _shared_provider_set_keys_by_npi(
            session,
            serving_tables,
            candidate_npis,
            provider_set_id_by_key.keys(),
            max_members=candidate_limit,
        )
    except PTG2SharedBlockError as exc:
        if not _is_v4_member_limit(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    eligible_provider_set_keys = {
        int(provider_set_key) for provider_set_keys in matches_by_npi.values() for provider_set_key in provider_set_keys
    }
    # Eligibility is exact only after source exhaustion or a witness for every set.
    if not is_source_exhausted and not eligible_provider_set_keys.issuperset(provider_set_id_by_key):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    return {provider_set_id_by_key[provider_set_key] for provider_set_key in eligible_provider_set_keys}


async def _read_geo_rate_page(
    session,
    serving_tables: PTG2ServingTables,
    *,
    code_rows: list[Mapping[str, Any]],
    network_names: list[str],
    page_limit: int,
    rate_offset: int,
    descending: bool,
    source_trace_set_hash: str | None,
) -> list[dict[str, Any]] | None:
    """Read one complete disjoint page in the requested cost order."""

    rate_rows = await _merge_manifest_code_variant_rows(
        session,
        serving_tables,
        code_rows=code_rows,
        provider_set_keys=None,
        source_trace_set_hash=source_trace_set_hash,
        network_names=network_names,
        limit=page_limit,
        offset=rate_offset,
        descending=descending,
    )
    if rate_rows is None:
        return None
    if len(rate_rows) != page_limit:
        raise PTG2ManifestArtifactError("PTG2 geo rate prefix is incomplete")
    return rate_rows


async def _resolve_geo_rate_eligibility(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_rows: Sequence[Mapping[str, Any]],
    budget: _GeoRateSelectionBudget,
    *,
    use_reverse_geo_scope: bool = False,
) -> dict[str, bool] | None:
    """Resolve geo admission for first-seen sets in one rate page."""

    provider_counts_by_id = _geo_rate_provider_counts(
        rate_rows,
        budget.provider_counts_by_id,
    )
    if not provider_counts_by_id:
        return {}
    claimed_candidate_members = budget.claim_provider_sets(
        provider_counts_by_id,
        use_reverse_geo_scope=use_reverse_geo_scope,
    )
    if claimed_candidate_members is not None:
        npis_by_set = await _exact_geo_rate_member_npis(
            session,
            serving_tables,
            provider_counts_by_id,
        )
        eligible_provider_set_ids = await _geo_eligible_provider_sets(
            session,
            serving_tables,
            args,
            npis_by_set,
        )
    else:
        eligible_provider_set_ids = await _reverse_geo_eligible_provider_sets(
            session,
            serving_tables,
            args,
            rate_rows,
            provider_counts_by_id,
            budget,
        )
    if eligible_provider_set_ids is None:
        return None
    return {provider_set_id: provider_set_id in eligible_provider_set_ids for provider_set_id in provider_counts_by_id}


def _append_geo_eligible_rate_rows(
    rate_rows: Sequence[dict[str, Any]],
    eligibility_by_provider_set_id: Mapping[str, bool],
    selected_rows: list[dict[str, Any]],
    target_count: int,
) -> None:
    """Append admitted rate rows in order through the requested prefix."""

    for rate_row in rate_rows:
        provider_set_id = _ptg2_manifest_id(rate_row.get("provider_set_global_id_128"))
        if not provider_set_id or provider_set_id not in eligibility_by_provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 geo rate row lost its provider-set eligibility")
        if eligibility_by_provider_set_id[provider_set_id]:
            selected_rows.append(rate_row)
            if len(selected_rows) >= target_count:
                return


def _geo_rate_page_limit(
    budget: _GeoRateSelectionBudget,
    declared_rate_count: int,
    rate_offset: int,
) -> int:
    """Bound the next rate page before graph or address work begins."""

    remaining_rate_capacity = budget.caps.maximum_rate_rows - budget.rate_rows
    if remaining_rate_capacity <= 0:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    return min(
        budget.caps.rate_page_rows,
        remaining_rate_capacity,
        declared_rate_count - rate_offset,
    )


@dataclass(frozen=True)
class _GeoRateSelectionRequest:
    """Immutable inputs for one bounded aggregate geo-rate scan."""

    code_rows: list[Mapping[str, Any]]
    args: dict[str, Any]
    network_names: list[str]
    target_count: int
    descending: bool
    source_trace_set_hash: str | None = None


def _declared_geo_rate_count(code_rows: Sequence[Mapping[str, Any]]) -> int:
    """Sum authenticated logical rate counts for the requested code variants."""

    logical_rows_by_code_key = _manifest_code_rows_by_key(code_rows)
    if sum(map(len, logical_rows_by_code_key.values())) != len(code_rows):
        raise PTG2ManifestArtifactError("PTG2 code variant is missing its physical code key")
    return sum(
        _manifest_code_group_rate_count(logical_code_rows) * len(logical_code_rows)
        for logical_code_rows in logical_rows_by_code_key.values()
    )


async def _select_geo_filtered_rate_prefix(
    session,
    serving_tables: PTG2ServingTables,
    *,
    code_rows: list[Mapping[str, Any]],
    args: dict[str, Any],
    network_names: list[str],
    target_count: int,
    descending: bool,
    source_trace_set_hash: str | None = None,
) -> _GeoRateSelection | None:
    """Read disjoint cost pages until one geo-filtered response page is proven."""

    return await _select_geo_rate_request(
        session,
        serving_tables,
        _GeoRateSelectionRequest(
            code_rows=code_rows,
            args=args,
            network_names=network_names,
            target_count=target_count,
            descending=descending,
            source_trace_set_hash=source_trace_set_hash,
        ),
    )


def _retain_reverse_provider_set_keys(
    candidate_npis: tuple[int, ...],
    provider_set_keys_by_npi: Mapping[int, Sequence[int]],
    budget: _GeoRateSelectionBudget,
) -> tuple[int, ...]:
    """Retain the bounded local membership map for provider materialization."""

    candidate_npi_set = set(candidate_npis)
    if not set(provider_set_keys_by_npi).issubset(candidate_npi_set):
        raise PTG2ManifestArtifactError("PTG2 oversized geo provider membership escaped its local scope")
    budget.reverse_provider_set_keys_by_npi = {
        int(npi): tuple(int(provider_set_key) for provider_set_key in provider_set_keys_by_npi.get(npi, ()))
        for npi in candidate_npis
    }
    return tuple(
        sorted(
            {
                provider_set_key
                for provider_set_keys in (budget.reverse_provider_set_keys_by_npi.values())
                for provider_set_key in provider_set_keys
            }
        )
    )


async def _oversized_geo_local_provider_sets(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    budget: _GeoRateSelectionBudget,
    forward_limits: _V4GeoRateForwardLimits,
) -> tuple[int, ...] | None:
    """Resolve the bounded exact V4 provider sets for one local geo scope."""

    reverse_geo_scope = await _cached_reverse_geo_scope(session, serving_tables, args, budget)
    if reverse_geo_scope is None:
        return None
    candidate_npis, is_source_exhausted, _candidate_limit = reverse_geo_scope
    if not is_source_exhausted:
        raise PTG2LocationScopeError(
            "Cost-ordered geographic aggregate search is too broad for exact "
            "online execution. Narrow the ZIP radius, add an NPI, or use "
            "view=card with a ready projection."
        )
    if not candidate_npis:
        return ()
    try:
        graph_root = await load_v4_graph_root(
            session,
            _required_shared_snapshot_key(serving_tables),
            schema_name=_payload_schema(serving_tables),
        )
        physical_work_multiplier = (
            _v4_direct_io_multiplier(serving_tables) if graph_root.representation == "direct_v1" else 1
        )
        with v4_graph_taxonomy_projection_scope(
            maximum_members=forward_limits.maximum_projection_members,
            maximum_pages=forward_limits.scan_budget.maximum_fragments * physical_work_multiplier,
            maximum_bytes=forward_limits.scan_budget.maximum_raw_payload_bytes * physical_work_multiplier,
            maximum_batches=forward_limits.maximum_graph_batches,
        ):
            provider_set_keys_by_npi = await _v4_sets_by_npi(
                session,
                serving_tables,
                candidate_npis,
                allowed_provider_set_keys=None,
                max_members=forward_limits.maximum_retained_memberships,
                max_projection_members=forward_limits.maximum_projection_members,
            )
    except PTG2OnlineWorkBudgetExceeded as exc:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    except PTG2SharedBlockError as exc:
        if not _is_v4_member_limit(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    return _retain_reverse_provider_set_keys(
        candidate_npis,
        provider_set_keys_by_npi,
        budget,
    )


async def _indexed_geo_location_rows(session, serving_tables, args, ownership, code_keys, *, limit):
    """Apply authenticated code membership before every raw address prefix."""
    from api.ptg2_billing_geo_reader import query_indexed_membership_locations

    return await query_indexed_membership_locations(session, serving_tables, args, ownership, code_keys, limit=limit)


async def _indexed_oversized_geo_provider_sets(session, serving_tables, request, budget, forward_limits):
    """Use only a complete protected source/code attachment for geographic admission."""
    from api.ptg2_billing_geo_reader import indexed_geo_provider_sets

    return await indexed_geo_provider_sets(session, serving_tables, request, budget, forward_limits)


async def _oversized_geo_code_provider_sets(
    session,
    serving_tables: PTG2ServingTables,
    code_keys: tuple[int, ...],
    local_provider_set_keys: tuple[int, ...],
    budget: _GeoRateSelectionBudget,
    maximum_retained_memberships: int,
    maximum_code_sets: int,
) -> tuple[int, ...]:
    """Keep only bounded local sets that contain a requested code variant."""

    if len(local_provider_set_keys) > maximum_code_sets:
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    try:
        code_keys_by_provider_set = await lookup_shared_provider_code_intersections_from_db(
            session,
            _required_shared_snapshot_key(serving_tables),
            local_provider_set_keys,
            code_keys,
            max_retained_memberships=(
                min(
                    maximum_retained_memberships,
                    (budget.maximum_geo_provider_sets + 1) * max(len(code_keys), 1),
                )
            ),
            schema_name=_payload_schema(serving_tables),
        )
    except PTG2ManifestArtifactError as exc:
        if "provider-code intersections exceed their retention limit" not in str(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    if set(code_keys_by_provider_set) != set(local_provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 provider-code artifact is missing a local provider set")
    matching_provider_set_keys = tuple(
        provider_set_key for provider_set_key in local_provider_set_keys if code_keys_by_provider_set[provider_set_key]
    )
    if len(matching_provider_set_keys) > budget.maximum_geo_provider_sets:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    return matching_provider_set_keys


async def _read_oversized_geo_rate_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    budget: _GeoRateSelectionBudget,
    provider_set_keys: tuple[int, ...],
    scan_budget: ForwardReadBudget,
) -> _GeoRateSelection | None:
    """Read one bounded ordered page from the exact local provider sets."""

    target_count = max(int(request.target_count), 1)
    read_limit = min(target_count + 1, budget.caps.maximum_rate_rows)
    scoped_rate_rows = await _merge_manifest_code_variant_rows(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=provider_set_keys,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=read_limit,
        offset=0,
        descending=request.descending,
        scan_budget=scan_budget,
    )
    if scoped_rate_rows is None:
        return None
    budget.claim_rate_page(len(scoped_rate_rows))
    return _GeoRateSelection(
        tuple(scoped_rate_rows[:target_count]),
        exhausted=len(scoped_rate_rows) < read_limit,
    )


async def _select_oversized_geo_rate_scope(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    budget: _GeoRateSelectionBudget,
) -> _GeoRateSelection | None:
    """Read cost rows only for provider sets reached by an exact local scope."""

    if max(int(request.target_count), 1) > budget.caps.maximum_rate_rows:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    code_keys = tuple(_manifest_code_rows_by_key(request.code_rows))
    if len(code_keys) > budget.caps.maximum_rate_rows:
        raise PTG2OnlineWorkBudgetExceeded("forward_scan")
    forward_limits = _v4_geo_rate_forward_limits(serving_tables)
    budget.maximum_candidate_members = min(
        budget.maximum_candidate_members,
        _ptg2_manifest_location_match_limit(),
    )
    provider_set_keys = await _indexed_oversized_geo_provider_sets(
        session, serving_tables, request, budget, forward_limits
    )
    if provider_set_keys is None:
        local_provider_set_keys = await _oversized_geo_local_provider_sets(
            session, serving_tables, request.args, budget, forward_limits
        )
        if local_provider_set_keys is None:
            return None
        if not local_provider_set_keys:
            return _GeoRateSelection((), True)
        provider_set_keys = await _oversized_geo_code_provider_sets(
            session,
            serving_tables,
            code_keys,
            local_provider_set_keys,
            budget,
            forward_limits.maximum_retained_memberships,
            forward_limits.maximum_code_sets,
        )
    if not provider_set_keys:
        return _GeoRateSelection((), True)
    return await _read_oversized_geo_rate_rows(
        session,
        serving_tables,
        request,
        budget,
        provider_set_keys,
        forward_limits.scan_budget,
    )


async def _select_bounded_geo_rate_scope(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    budget: _GeoRateSelectionBudget,
    declared_rate_count: int,
) -> _GeoRateSelection | None:
    """Scan authenticated national rate pages within their sealed work budget."""

    selected_rows: list[dict[str, Any]] = []
    eligibility_by_provider_set_id: dict[str, bool] = {}
    rate_offset = 0
    normalized_target = max(int(request.target_count), 1)
    while rate_offset < declared_rate_count and len(selected_rows) < normalized_target:
        page_limit = _geo_rate_page_limit(
            budget,
            declared_rate_count,
            rate_offset,
        )
        rate_rows = await _read_geo_rate_page(
            session,
            serving_tables,
            code_rows=request.code_rows,
            network_names=request.network_names,
            page_limit=page_limit,
            rate_offset=rate_offset,
            descending=request.descending,
            source_trace_set_hash=request.source_trace_set_hash,
        )
        if rate_rows is None:
            return None
        budget.claim_rate_page(len(rate_rows))
        page_eligibility_by_provider_set_id = await _resolve_geo_rate_eligibility(
            session,
            serving_tables,
            request.args,
            rate_rows,
            budget,
            use_reverse_geo_scope=declared_rate_count > budget.caps.rate_page_rows,
        )
        if page_eligibility_by_provider_set_id is None:
            return None
        eligibility_by_provider_set_id.update(page_eligibility_by_provider_set_id)
        _append_geo_eligible_rate_rows(
            rate_rows,
            eligibility_by_provider_set_id,
            selected_rows,
            normalized_target,
        )
        rate_offset += len(rate_rows)
    return _GeoRateSelection(
        tuple(selected_rows),
        exhausted=(rate_offset >= declared_rate_count and len(selected_rows) < normalized_target),
    )


async def _select_geo_rate_request(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
) -> _GeoRateSelection | None:
    """Execute one prevalidated aggregate geo-rate selection request."""

    declared_rate_count = _declared_geo_rate_count(request.code_rows)
    if declared_rate_count <= 0:
        return _GeoRateSelection((), True)
    budget = _geo_rate_selection_budget(serving_tables)
    if (
        declared_rate_count > budget.caps.maximum_rate_rows
        and serving_tables.provider_graph_v4_inferred_taxonomy_candidates is not None
    ):
        return await _select_oversized_geo_rate_scope(
            session,
            serving_tables,
            request,
            budget,
        )
    return await _select_bounded_geo_rate_scope(
        session,
        serving_tables,
        request,
        budget,
        declared_rate_count,
    )


@dataclass
class _IncrementalProviderExpansionState:
    """Ordered distinct provider keys proven by an incremental rate prefix."""

    target_count: int
    row_data: list[dict[str, Any]] = field(default_factory=list)
    npis_by_set: dict[str, tuple[int, ...]] = field(default_factory=dict)
    rank_by_key: dict[_ProviderExpansionKey, int] = field(default_factory=dict)
    selected_npis: dict[int, None] = field(default_factory=dict)
    selected_provider_set_ids: dict[str, None] = field(default_factory=dict)

    @property
    def is_full(self) -> bool:
        """Return true once the requested ordered distinct prefix is proven."""

        return len(self.rank_by_key) >= self.target_count

    def provider_set_id(self, serving_row: Mapping[str, Any]) -> str:
        """Read the authenticated provider-set identity for one rate row."""

        provider_set_id = _ptg2_manifest_id(serving_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 strict V3 rate is missing its provider-set identity")
        return provider_set_id

    def append_rate_row(self, serving_row: dict[str, Any]) -> None:
        """Append one ordered row and any new provider expansion keys it proves."""

        provider_set_id = self.provider_set_id(serving_row)
        if provider_set_id not in self.npis_by_set:
            raise PTG2ManifestArtifactError("PTG2 V4 provider expansion used an unvisited provider set")
        self.row_data.append(serving_row)
        provider_npis = self.npis_by_set[provider_set_id]
        candidates: tuple[int | None, ...] = provider_npis or (None,)
        for npi in candidates:
            expansion_key = _provider_expansion_key(serving_row, npi=npi)
            if expansion_key in self.rank_by_key:
                continue
            self.rank_by_key[expansion_key] = len(self.rank_by_key)
            self.selected_provider_set_ids[provider_set_id] = None
            if npi is not None:
                self.selected_npis[int(npi)] = None
            if self.is_full:
                break


def _incremental_provider_set_ids_by_npi(
    state: _IncrementalProviderExpansionState,
) -> dict[int, tuple[str, ...]]:
    """Invert only memoized visited sets for selected provider NPIs."""

    return {
        npi: tuple(
            provider_set_id for provider_set_id, provider_npis in state.npis_by_set.items() if npi in provider_npis
        )
        for npi in state.selected_npis
    }


@dataclass(frozen=True)
class _IncrementalProviderExpansionRequest:
    """Immutable ordered-rate inputs for one V4 expansion proof."""

    code_rows: list[Mapping[str, Any]]
    args: Mapping[str, Any]
    snapshot_id: str
    source_trace_set_hash: str | None
    network_names: list[str]
    target_count: int
    descending: bool
    declared_rate_count: int


@dataclass(frozen=True)
class _IncrementalProviderCompletionScope:
    """Exact selected-NPI memberships and rate work for one CPT scope."""

    provider_set_ids_by_npi: dict[int, tuple[str, ...]]
    provider_set_keys: frozenset[int]
    rate_row_count: int


def _incremental_selected_provider_set_keys(
    state: _IncrementalProviderExpansionState,
) -> dict[str, int]:
    """Recover authenticated dense keys for selected NPI-free rank rows."""

    provider_set_key_by_id: dict[str, int] = {}
    for serving_row in state.row_data:
        provider_set_id = state.provider_set_id(serving_row)
        if provider_set_id not in state.selected_provider_set_ids:
            continue
        raw_provider_set_key = serving_row.get("_ptg_provider_set_key")
        if isinstance(raw_provider_set_key, bool):
            raise PTG2ManifestArtifactError("PTG2 V4 completion row has an invalid provider-set key")
        try:
            provider_set_key = int(raw_provider_set_key)
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 completion row is missing its provider-set key") from exc
        existing_key = provider_set_key_by_id.setdefault(
            provider_set_id,
            provider_set_key,
        )
        if existing_key != provider_set_key:
            raise PTG2ManifestArtifactError("PTG2 V4 completion rows disagree on provider-set identity")
    if set(provider_set_key_by_id) != set(state.selected_provider_set_ids):
        raise PTG2ManifestArtifactError("PTG2 V4 completion is missing a selected provider-set key")
    return provider_set_key_by_id


def _incremental_code_scope_provider_set_keys(
    code_scope_entries: Iterable[Any],
) -> tuple[int, ...]:
    """Validate compact CPT entries while retaining occurrence cardinality."""

    provider_set_keys: list[int] = []
    for code_scope_entry in code_scope_entries:
        raw_provider_set_key = getattr(
            code_scope_entry,
            "provider_set_key",
            None,
        )
        if isinstance(raw_provider_set_key, bool):
            raise PTG2ManifestArtifactError("PTG2 V4 compact code scope has an invalid provider-set key")
        try:
            provider_set_keys.append(int(raw_provider_set_key))
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 compact code scope is missing a provider-set key") from exc
    if not provider_set_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 code scope is missing its provider sets")
    return tuple(provider_set_keys)


def _validate_incremental_completion_memberships(
    state: _IncrementalProviderExpansionState,
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
) -> None:
    """Require scoped reverse membership to include every ranked witness."""

    visited_provider_set_ids_by_npi = _incremental_provider_set_ids_by_npi(state)
    if any(
        not set(visited_provider_set_ids).issubset(provider_set_ids_by_npi.get(npi, ()))
        for npi, visited_provider_set_ids in (visited_provider_set_ids_by_npi.items())
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 scoped NPI completion is missing a ranked membership")


async def _incremental_completion_keys_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    state: _IncrementalProviderExpansionState,
    allowed_provider_set_keys: frozenset[int],
    budget: _V4ProviderExpansionBudget,
) -> dict[int, tuple[int, ...]]:
    """Intersect selected NPI memberships with the exact compact CPT scope."""

    budget.require_graph_batch_capacity()
    selected_npis = tuple(state.selected_npis)
    provider_set_keys_by_npi = await _v4_sets_by_npi(
        session,
        serving_tables,
        selected_npis,
        allowed_provider_set_keys=allowed_provider_set_keys,
    )
    normalized_keys_by_npi = {
        npi: tuple(int(provider_set_key) for provider_set_key in provider_set_keys_by_npi.get(npi, ()))
        for npi in selected_npis
    }
    if any(
        not set(provider_set_keys).issubset(allowed_provider_set_keys)
        for provider_set_keys in normalized_keys_by_npi.values()
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 scoped NPI completion escaped its CPT provider sets")
    return normalized_keys_by_npi


async def _incremental_completion_ids_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    state: _IncrementalProviderExpansionState,
    provider_set_keys_by_npi: Mapping[int, tuple[int, ...]],
) -> tuple[dict[int, tuple[str, ...]], dict[int, str]]:
    """Map scoped dense memberships to authenticated provider-set IDs."""

    referenced_provider_set_keys = {
        provider_set_key
        for provider_set_keys in provider_set_keys_by_npi.values()
        for provider_set_key in provider_set_keys
    }
    provider_set_id_by_key = await _provider_set_ids_for_keys(
        session,
        serving_tables,
        referenced_provider_set_keys,
    )
    if set(provider_set_id_by_key) != referenced_provider_set_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing provider-set dictionary key")
    provider_set_ids_by_npi = {
        npi: tuple(
            provider_set_id_by_key[provider_set_key] for provider_set_key in provider_set_keys_by_npi.get(npi, ())
        )
        for npi in state.selected_npis
    }
    _validate_incremental_completion_memberships(
        state,
        provider_set_ids_by_npi,
    )
    return provider_set_ids_by_npi, provider_set_id_by_key


def _incremental_completion_set_union(
    state: _IncrementalProviderExpansionState,
    provider_set_id_by_key: Mapping[int, str],
    allowed_provider_set_keys: frozenset[int],
) -> tuple[frozenset[int], dict[int, str]]:
    """Add selected NPI-free rank sets to the reverse membership union."""

    selected_provider_set_key_by_id = _incremental_selected_provider_set_keys(state)
    completion_provider_set_keys = frozenset(
        set(provider_set_id_by_key) | set(selected_provider_set_key_by_id.values())
    )
    if not completion_provider_set_keys.issubset(allowed_provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 selected provider set is absent from its CPT code scope")
    completion_provider_set_id_by_key = dict(provider_set_id_by_key)
    for provider_set_id, provider_set_key in selected_provider_set_key_by_id.items():
        existing_provider_set_id = completion_provider_set_id_by_key.setdefault(
            provider_set_key,
            provider_set_id,
        )
        if existing_provider_set_id != provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 V4 completion provider-set identity is inconsistent")
    return completion_provider_set_keys, completion_provider_set_id_by_key


async def _resolve_incremental_provider_completion_scope(
    session,
    serving_tables: PTG2ServingTables,
    state: _IncrementalProviderExpansionState,
    request: _IncrementalProviderExpansionRequest,
    budget: _V4ProviderExpansionBudget,
) -> _IncrementalProviderCompletionScope:
    """Resolve selected NPIs only within the compact exact CPT set scope."""

    code_scope_entries = await _shared_forward_entries_for_code_rows(
        session,
        serving_tables,
        request.code_rows,
    )
    code_scope_provider_set_keys = _incremental_code_scope_provider_set_keys(code_scope_entries)
    allowed_provider_set_keys = frozenset(code_scope_provider_set_keys)
    provider_set_keys_by_npi = await _incremental_completion_keys_by_npi(
        session,
        serving_tables,
        state,
        allowed_provider_set_keys,
        budget,
    )
    provider_set_ids_by_npi, provider_set_id_by_key = await _incremental_completion_ids_by_npi(
        session,
        serving_tables,
        state,
        provider_set_keys_by_npi,
    )
    completion_provider_set_keys, completion_provider_set_id_by_key = _incremental_completion_set_union(
        state,
        provider_set_id_by_key,
        allowed_provider_set_keys,
    )
    budget.charge_completion_provider_sets(
        tuple(
            completion_provider_set_id_by_key[provider_set_key]
            for provider_set_key in sorted(completion_provider_set_keys)
        )
    )
    completion_rate_row_count = sum(
        provider_set_key in completion_provider_set_keys for provider_set_key in code_scope_provider_set_keys
    )
    if completion_rate_row_count <= 0:
        raise PTG2ManifestArtifactError("PTG2 V4 selected provider completion has no rate rows")
    budget.require_rate_capacity(completion_rate_row_count)
    return _IncrementalProviderCompletionScope(
        provider_set_ids_by_npi=provider_set_ids_by_npi,
        provider_set_keys=frozenset(completion_provider_set_keys),
        rate_row_count=completion_rate_row_count,
    )


async def _read_incremental_v4_completion_rows(
    session,
    serving_tables: PTG2ServingTables,
    *,
    request: _IncrementalProviderExpansionRequest,
    completion_scope: _IncrementalProviderCompletionScope,
    budget: _V4ProviderExpansionBudget,
) -> list[dict[str, Any]] | None:
    """Read the exact completion set through sealed-size physical pages."""

    completion_rows: list[dict[str, Any]] = []
    completion_offset = 0
    while completion_offset < completion_scope.rate_row_count:
        page_limit = min(
            budget.caps.rate_page_rows,
            completion_scope.rate_row_count - completion_offset,
        )
        page_rows = await _merge_manifest_code_variant_rows(
            session,
            serving_tables,
            code_rows=request.code_rows,
            provider_set_keys=completion_scope.provider_set_keys,
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            limit=page_limit,
            offset=completion_offset,
            descending=request.descending,
        )
        if page_rows is None:
            return None
        if len(page_rows) != page_limit:
            raise PTG2ManifestArtifactError("PTG2 V4 selected provider completion is incomplete")
        budget.charge_rate_rows(len(page_rows))
        completion_rows.extend(page_rows)
        completion_offset += len(page_rows)
    return completion_rows


async def _materialize_incremental_provider_selection(
    session,
    serving_tables: PTG2ServingTables,
    state: _IncrementalProviderExpansionState,
    *,
    request: _IncrementalProviderExpansionRequest,
    budget: _V4ProviderExpansionBudget,
    exhausted: bool,
) -> _ProviderExpansionSelection | None:
    """Complete every selected NPI before materializing its merged rate item."""

    selected_npis = tuple(state.selected_npis)
    if selected_npis:
        completion_scope = await _resolve_incremental_provider_completion_scope(
            session,
            serving_tables,
            state,
            request,
            budget,
        )
        completion_rows = await _read_incremental_v4_completion_rows(
            session,
            serving_tables,
            request=request,
            completion_scope=completion_scope,
            budget=budget,
        )
        if completion_rows is None:
            return None
        providers_by_set = await _selected_provider_rows_by_set(
            session,
            serving_tables,
            npis=selected_npis,
            provider_set_ids_by_npi=(completion_scope.provider_set_ids_by_npi),
            args=request.args,
            snapshot_id=request.snapshot_id,
        )
        if providers_by_set is None:
            return None
    else:
        completion_rows = state.row_data
        providers_by_set = {}
    for provider_set_id in state.selected_provider_set_ids:
        providers_by_set.setdefault(provider_set_id, [])
    return _ProviderExpansionSelection(
        row_data=completion_rows,
        providers_by_set=providers_by_set,
        rank_by_key=state.rank_by_key,
        exhausted=exhausted and not state.is_full,
    )


async def _read_incremental_v4_rate_page(
    session,
    serving_tables: PTG2ServingTables,
    *,
    request: _IncrementalProviderExpansionRequest,
    rate_offset: int,
    budget: _V4ProviderExpansionBudget,
) -> tuple[bool, list[dict[str, Any]], bool]:
    """Read one sealed-size physical page and charge every returned rate row."""

    if budget.remaining_rate_rows <= 0:
        raise PTG2ManifestArtifactError(
            "PTG2 V4 hot provider expansion exceeded its rate-row cap; an explicit exact cold request is required"
        )
    page_limit = min(
        budget.caps.rate_page_rows,
        budget.remaining_rate_rows,
        request.declared_rate_count - rate_offset,
    )
    rate_rows = await _merge_manifest_code_variant_rows(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=None,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=page_limit,
        offset=rate_offset,
        descending=request.descending,
    )
    if rate_rows is None:
        return False, [], False
    if len(rate_rows) > page_limit:
        raise PTG2ManifestArtifactError("PTG2 V4 incremental rate page exceeded its sealed row contract")
    budget.charge_rate_rows(len(rate_rows))
    return True, rate_rows, len(rate_rows) < page_limit


def _rate_row_provider_count(serving_row: Mapping[str, Any]) -> int | None:
    """Read an optional authenticated provider count used for safe batching."""

    raw_provider_count = serving_row.get("provider_count")
    if raw_provider_count is None:
        return None
    if isinstance(raw_provider_count, bool):
        raise PTG2ManifestArtifactError("PTG2 V4 incremental rate row has an invalid provider count")
    try:
        provider_count = int(raw_provider_count)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("PTG2 V4 incremental rate row has an invalid provider count") from exc
    if provider_count < 0:
        raise PTG2ManifestArtifactError("PTG2 V4 incremental rate row has a negative provider count")
    return provider_count


def _next_incremental_provider_set_batch(
    rate_rows: Sequence[dict[str, Any]],
    state: _IncrementalProviderExpansionState,
) -> tuple[str, ...]:
    """Select only sets mathematically needed to cover the remaining prefix."""

    remaining_results = state.target_count - len(state.rank_by_key)
    provider_set_ids: list[str] = []
    possible_result_count = 0
    for serving_row in rate_rows:
        provider_set_id = state.provider_set_id(serving_row)
        if provider_set_id in state.npis_by_set or provider_set_id in provider_set_ids:
            break
        provider_set_ids.append(provider_set_id)
        provider_count = _rate_row_provider_count(serving_row)
        possible_result_count += max(provider_count or 0, 1)
        if possible_result_count >= remaining_results:
            break
    return tuple(provider_set_ids)


def _validate_incremental_provider_set_prefixes(
    provider_set_ids: tuple[str, ...],
    rate_rows: Sequence[dict[str, Any]],
    npis_by_set: Mapping[str, tuple[int, ...]],
    state: _IncrementalProviderExpansionState,
) -> None:
    """Reject a provider prefix that exceeds its authenticated set count."""

    provider_count_by_id: dict[str, int] = {}
    for serving_row in rate_rows:
        provider_set_id = state.provider_set_id(serving_row)
        if provider_set_id not in provider_set_ids:
            continue
        provider_count = _rate_row_provider_count(serving_row)
        if provider_count is not None:
            existing_count = provider_count_by_id.setdefault(
                provider_set_id,
                provider_count,
            )
            if existing_count != provider_count:
                raise PTG2ManifestArtifactError("PTG2 V4 rate rows disagree on their provider-set count")
    if any(
        len(npis_by_set.get(provider_set_id, ())) != min(provider_count, state.target_count)
        for provider_set_id, provider_count in provider_count_by_id.items()
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 provider prefix disagrees with its authenticated provider count")
    if any(provider_set_id not in npis_by_set for provider_set_id in provider_count_by_id):
        raise PTG2ManifestArtifactError("PTG2 V4 provider prefix is missing an authenticated provider set")


async def _load_incremental_provider_set_batch(
    session,
    serving_tables: PTG2ServingTables,
    rate_rows: Sequence[dict[str, Any]],
    state: _IncrementalProviderExpansionState,
    budget: _V4ProviderExpansionBudget,
) -> None:
    """Load one necessary first-seen set batch through the bounded V4 graph."""

    provider_set_ids = _next_incremental_provider_set_batch(
        rate_rows,
        state,
    )
    budget.charge_provider_set_batch(provider_set_ids)
    npis_by_set = await _provider_npis_for_sets(
        session,
        serving_tables,
        provider_set_ids,
        limit_per_set=state.target_count,
    )
    normalized_npis_by_set = {
        provider_set_id: tuple(npis_by_set.get(provider_set_id, ())) for provider_set_id in provider_set_ids
    }
    _validate_incremental_provider_set_prefixes(
        provider_set_ids,
        rate_rows,
        normalized_npis_by_set,
        state,
    )
    state.npis_by_set.update(normalized_npis_by_set)


async def _consume_incremental_v4_rate_page(
    session,
    serving_tables: PTG2ServingTables,
    rate_rows: Sequence[dict[str, Any]],
    state: _IncrementalProviderExpansionState,
    budget: _V4ProviderExpansionBudget,
) -> None:
    """Consume a physical rate page while graph-loading only its needed sets."""

    rate_index = 0
    while rate_index < len(rate_rows) and not state.is_full:
        serving_row = rate_rows[rate_index]
        provider_set_id = state.provider_set_id(serving_row)
        if provider_set_id not in state.npis_by_set:
            await _load_incremental_provider_set_batch(
                session,
                serving_tables,
                rate_rows[rate_index:],
                state,
                budget,
            )
        state.append_rate_row(serving_row)
        rate_index += 1


async def _select_v4_provider_expansion(
    session,
    serving_tables: PTG2ServingTables,
    request: _IncrementalProviderExpansionRequest,
) -> _ProviderExpansionSelection | None:
    """Prove a V4 provider prefix from bounded physical rate pages."""

    normalized_target = max(int(request.target_count), 1)
    budget = _V4ProviderExpansionBudget(
        _v4_provider_expansion_request_caps(
            serving_tables,
            target_count=normalized_target,
        )
    )
    state = _IncrementalProviderExpansionState(normalized_target)
    rate_offset = 0
    is_source_exhausted = False
    while rate_offset < request.declared_rate_count and not state.is_full:
        is_supported, rate_rows, is_short_page = await _read_incremental_v4_rate_page(
            session,
            serving_tables,
            request=request,
            rate_offset=rate_offset,
            budget=budget,
        )
        if not is_supported:
            return None
        if not rate_rows:
            is_source_exhausted = True
            break
        await _consume_incremental_v4_rate_page(
            session,
            serving_tables,
            rate_rows,
            state,
            budget,
        )
        rate_offset += len(rate_rows)
        if is_short_page:
            is_source_exhausted = True
            break
    return await _materialize_incremental_provider_selection(
        session,
        serving_tables,
        state,
        request=request,
        budget=budget,
        exhausted=(is_source_exhausted or rate_offset >= request.declared_rate_count),
    )


def _next_provider_expansion_rate_window(
    current_window: int,
    *,
    target_count: int,
    distinct_count: int,
    declared_rate_count: int,
) -> int:
    projected = (current_window * target_count + max(distinct_count, 1) - 1) // max(distinct_count, 1)
    return min(
        declared_rate_count,
        max(current_window + PTG2_SERVING_BINARY_V3_PAGE_ROWS, current_window * 2, projected),
    )


def _v4_inferred_taxonomy_projection_rule(
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
) -> tuple[Mapping[str, Any], V4InferredTaxonomyProjectionRule] | None:
    """Resolve the sealed rule required by inferred-only V4 selection."""

    if not bool(getattr(serving_tables, "uses_v4_graph", False)):
        return None
    if not _is_inferred_taxonomy_only_provider_filter(args):
        return None
    projection_manifest = getattr(
        serving_tables,
        "provider_graph_v4_inferred_taxonomy_candidates",
        None,
    )
    if projection_manifest is None:
        raise PTG2OnlineWorkBudgetExceeded("inferred_taxonomy_projection")
    rule = _inferred_provider_taxonomy_rule(dict(args))
    if rule is None:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy selection lost its rule")
    rule_manifest = resolve_inferred_taxonomy_projection_rule_manifest(
        projection_manifest,
        inferred_provider_taxonomy_rule_digest(rule),
    )
    if rule_manifest is None:
        # The sealed cap+1 witness explicitly opts this rule out of the hot
        # sidecar. Preserve the exact legacy provider-filter path.
        return None
    return projection_manifest, rule_manifest


def _v4_rate_scope_set_ids(
    serving_rows: Iterable[Mapping[str, Any]],
    expected_provider_set_keys: tuple[int, ...] | None,
) -> dict[int, str]:
    """Recover exact provider-set identities from code-scoped rate rows."""

    provider_set_id_by_key: dict[int, str] = {}
    for serving_row in serving_rows:
        raw_provider_set_key = serving_row.get("_ptg_provider_set_key")
        provider_set_id = _ptg2_manifest_id(serving_row.get("provider_set_global_id_128"))
        if isinstance(raw_provider_set_key, bool) or not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse row has an invalid provider set")
        try:
            provider_set_key = int(raw_provider_set_key)
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse row is missing its provider-set key") from exc
        existing_provider_set_id = provider_set_id_by_key.setdefault(
            provider_set_key,
            provider_set_id,
        )
        if existing_provider_set_id != provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse rows disagree on provider-set identity")
    if expected_provider_set_keys is not None and not set(provider_set_id_by_key).issubset(expected_provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse rate scope escaped its graph matches")
    return provider_set_id_by_key


_v4_filtered_reverse_provider_set_ids = _v4_rate_scope_set_ids


def _validate_v4_inferred_taxonomy_candidates(
    candidates: Any,
    projection_rule: V4InferredTaxonomyProjectionRule,
) -> None:
    """Recheck the loaded candidate projection against its sealed rule."""

    has_projection_identity_changed = (
        candidates.rule_digest != projection_rule.rule_digest
        or candidates.catalog_digest != projection_rule.catalog_digest
        or candidates.member_digest != projection_rule.member_digest
        or candidates.member_count != projection_rule.member_count
        or len(candidates.npi_keys) != candidates.member_count
        or candidates.representation != projection_rule.representation
        or candidates.pattern_count != projection_rule.pattern_count
        or candidates.pattern_member_count != projection_rule.pattern_member_count
        or candidates.pattern_member_bytes != projection_rule.pattern_member_bytes
        or candidates.pattern_member_digest != projection_rule.pattern_member_digest
    )
    if has_projection_identity_changed:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy candidates changed from their seal")
    if candidates.member_count > int(projection_rule.max_online_inferred_taxonomy_candidates):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    if candidates.representation != "pattern_v1":
        return
    if (
        len(candidates.npi_keys_by_pattern) != candidates.pattern_count
        or sum(len(npi_keys) for npi_keys in candidates.npi_keys_by_pattern.values()) != candidates.pattern_member_count
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy pattern projection changed from its seal")
    if candidates.pattern_member_count > int(projection_rule.max_online_candidate_pattern_projection_members):
        raise PTG2OnlineWorkBudgetExceeded("candidate_pattern_projection_members")


_V4DenseProviderExpansionKey = tuple[int, str, str, str, str]


def _v4_dense_provider_expansion_key(
    serving_row: Mapping[str, Any],
    npi_key: int,
) -> _V4DenseProviderExpansionKey:
    """Build the provider key before resolving the dense NPI dictionary."""

    logical_key = _provider_expansion_key(serving_row, npi=0)
    return (int(npi_key), *logical_key[2:])


def _v4_pattern_candidate_prefix(
    serving_rows: list[dict[str, Any]],
    pattern_keys_by_set: Mapping[int, tuple[int, ...]],
    npi_keys_by_pattern: Mapping[int, tuple[int, ...]],
    *,
    target_count: int,
) -> tuple[tuple[tuple[int, int], ...], bool]:
    """Rank a dense candidate prefix without materializing NPI-to-set edges."""

    normalized_target = max(int(target_count), 1)
    selected_occurrences: list[tuple[int, int]] = []
    seen_npi_keys_by_signature: dict[tuple[str, str, str, str], set[int]] = defaultdict(set)
    consumed_patterns_by_signature: dict[tuple[str, str, str, str], set[int]] = defaultdict(set)
    for row_index, serving_row in enumerate(serving_rows):
        try:
            provider_set_key = int(serving_row["_ptg_provider_set_key"])
        except (KeyError, TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse row is missing its provider-set key") from exc
        dense_key = _v4_dense_provider_expansion_key(serving_row, 0)
        signature = dense_key[1:]
        consumed_patterns = consumed_patterns_by_signature[signature]
        new_pattern_keys = tuple(
            pattern_key
            for pattern_key in pattern_keys_by_set.get(provider_set_key, ())
            if pattern_key not in consumed_patterns
        )
        if not new_pattern_keys:
            continue
        postings = tuple(npi_keys_by_pattern[pattern_key] for pattern_key in new_pattern_keys)
        seen_npi_keys = seen_npi_keys_by_signature[signature]
        previous_npi_key: int | None = None
        for raw_npi_key in heapq.merge(*postings):
            npi_key = int(raw_npi_key)
            if npi_key == previous_npi_key:
                continue
            previous_npi_key = npi_key
            if npi_key in seen_npi_keys:
                continue
            seen_npi_keys.add(npi_key)
            selected_occurrences.append((row_index, npi_key))
            if len(selected_occurrences) >= normalized_target:
                return tuple(selected_occurrences), False
        consumed_patterns.update(new_pattern_keys)
    return tuple(selected_occurrences), True


def _v4_direct_candidate_prefix(
    serving_rows: list[dict[str, Any]],
    candidate_npi_keys_by_set: Mapping[int, tuple[int, ...]],
    *,
    target_count: int,
) -> tuple[tuple[tuple[int, int], ...], bool]:
    """Rank one direct-layout candidate prefix without broad reverse work."""

    normalized_target = max(int(target_count), 1)
    selected_occurrences: list[tuple[int, int]] = []
    seen_npi_keys_by_signature: dict[tuple[str, str, str, str], set[int]] = defaultdict(set)
    for row_index, serving_row in enumerate(serving_rows):
        try:
            provider_set_key = int(serving_row["_ptg_provider_set_key"])
        except (KeyError, TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse row is missing its provider-set key") from exc
        signature = _v4_dense_provider_expansion_key(serving_row, 0)[1:]
        seen_npi_keys = seen_npi_keys_by_signature[signature]
        for npi_key in candidate_npi_keys_by_set.get(provider_set_key, ()):
            normalized_npi_key = int(npi_key)
            if normalized_npi_key in seen_npi_keys:
                continue
            seen_npi_keys.add(normalized_npi_key)
            selected_occurrences.append((row_index, normalized_npi_key))
            if len(selected_occurrences) >= normalized_target:
                return tuple(selected_occurrences), False
    return tuple(selected_occurrences), True


def _v4_direct_group_keys(
    groups_by_set: Mapping[int, tuple[int, ...]],
    provider_set_keys: tuple[int, ...],
) -> tuple[int, ...]:
    """Validate the visited-set projection and return its distinct groups."""

    if set(groups_by_set) != set(provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy set-group projection is incomplete")
    return tuple(sorted({int(group_key) for set_group_keys in groups_by_set.values() for group_key in set_group_keys}))


def _v4_direct_set_candidate_map(
    groups_by_set: Mapping[int, tuple[int, ...]],
    candidate_keys_by_group: Mapping[int, tuple[int, ...]],
    candidate_npi_keys: tuple[int, ...],
) -> dict[int, tuple[int, ...]]:
    """Project candidate NPI keys back to each visited provider set."""

    candidate_npi_key_set = frozenset(candidate_npi_keys)
    if any(
        not set(group_npi_keys).issubset(candidate_npi_key_set) for group_npi_keys in candidate_keys_by_group.values()
    ):
        raise PTG2ManifestArtifactError(
            "PTG2 V4 inferred-taxonomy group-NPI projection escaped its sealed candidate scope"
        )
    return {
        provider_set_key: tuple(
            sorted(
                {
                    int(npi_key)
                    for group_key in set_group_keys
                    for npi_key in candidate_keys_by_group.get(
                        int(group_key),
                        (),
                    )
                }
            )
        )
        for provider_set_key, set_group_keys in groups_by_set.items()
    }


async def _v4_direct_set_candidates(
    session,
    *,
    snapshot_key: int,
    provider_set_keys: tuple[int, ...],
    candidate_npi_keys: tuple[int, ...],
    schema_name: str = PTG2_SCHEMA,
) -> dict[int, tuple[int, ...]]:
    """Intersect visited direct-layout sets with the sealed candidate vector."""

    groups_by_set = await lookup_v4_relation_members(
        session,
        snapshot_key=snapshot_key,
        relation="set_groups_direct",
        owner_keys=provider_set_keys,
        schema_name=schema_name,
        max_members=None,
    )
    group_keys = _v4_direct_group_keys(groups_by_set, provider_set_keys)
    if not group_keys:
        return {provider_set_key: () for provider_set_key in provider_set_keys}
    candidate_npi_keys_by_group = await lookup_v4_relation_intersections(
        session,
        snapshot_key=snapshot_key,
        relation="group_npis_exact",
        owner_keys=group_keys,
        allowed_member_keys=candidate_npi_keys,
        schema_name=schema_name,
        max_members=None,
    )
    if set(candidate_npi_keys_by_group) != set(group_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy group-NPI projection is incomplete")
    return _v4_direct_set_candidate_map(
        groups_by_set,
        candidate_npi_keys_by_group,
        candidate_npi_keys,
    )


def _v4_direct_prefix_metadata(
    provider_set_id_by_key: Mapping[int, str],
    metadata_by_id: Mapping[str, _ProviderSetGraphMetadata],
) -> dict[int, _ProviderSetGraphMetadata]:
    """Bind dictionary metadata back to the exact rate-scoped dense keys."""

    expected_provider_set_ids = set(provider_set_id_by_key.values())
    if set(metadata_by_id) != expected_provider_set_ids:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy provider-set dictionary is incomplete")
    metadata_by_key = {metadata.provider_set_key: metadata for metadata in metadata_by_id.values()}
    if (
        len(metadata_by_key) != len(metadata_by_id)
        or set(metadata_by_key) != set(provider_set_id_by_key)
        or any(
            metadata_by_id[provider_set_id].provider_set_key != provider_set_key
            for provider_set_key, provider_set_id in (provider_set_id_by_key.items())
        )
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy provider-set keys are inconsistent")
    return metadata_by_key


def _validate_direct_provider_counts(
    serving_rows: Sequence[Mapping[str, Any]],
    metadata_by_key: Mapping[int, _ProviderSetGraphMetadata],
) -> None:
    """Cross-check optional rate cardinalities against the set dictionary."""

    for serving_row in serving_rows:
        provider_set_key = int(serving_row["_ptg_provider_set_key"])
        if provider_set_key not in metadata_by_key:
            continue
        provider_count = _rate_row_provider_count(serving_row)
        if provider_count is not None and provider_count != metadata_by_key[provider_set_key].provider_count:
            raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy rate provider count is inconsistent")


def _v4_direct_expected_prefix_counts(
    metadata_by_key: Mapping[int, _ProviderSetGraphMetadata],
    prefix_target: int,
) -> dict[int, int]:
    """Select override owners and authenticate their declared cardinalities."""

    expected_count_by_key = {
        provider_set_key: min(metadata.provider_count, prefix_target)
        for provider_set_key, metadata in metadata_by_key.items()
        if metadata.prefix_member_count is not None
    }
    if any(
        metadata_by_key[provider_set_key].prefix_member_count != expected_count
        or metadata_by_key[provider_set_key].prefix_member_digest is None
        for provider_set_key, expected_count in expected_count_by_key.items()
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix count is inconsistent")
    return expected_count_by_key


def _v4_direct_shape_prefixes(
    metadata_by_key: Mapping[int, _ProviderSetGraphMetadata],
    prefixes_by_key: Mapping[int, tuple[int, ...]],
    expected_count_by_key: Mapping[int, int],
    candidate_npi_keys: tuple[int, ...],
) -> dict[int, _V4DirectSetPrefix]:
    """Verify prefix payloads and retain candidate members in stored order."""

    candidate_scope = frozenset(candidate_npi_keys)
    authenticated_prefix_by_set: dict[int, _V4DirectSetPrefix] = {}
    for provider_set_key, expected_count in expected_count_by_key.items():
        provider_metadata = metadata_by_key[provider_set_key]
        prefix_members = prefixes_by_key[provider_set_key]
        if (
            len(prefix_members) != expected_count
            or _v4_npi_prefix_digest(prefix_members) != provider_metadata.prefix_member_digest
        ):
            raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix failed authentication")
        authenticated_prefix_by_set[provider_set_key] = _V4DirectSetPrefix(
            candidate_npi_keys=tuple(npi_key for npi_key in prefix_members if npi_key in candidate_scope),
            is_complete=provider_metadata.provider_count <= len(prefix_members),
        )
    return authenticated_prefix_by_set


async def _v4_direct_ordered_set_prefixes(
    session,
    serving_tables: PTG2ServingTables,
    serving_rows: Sequence[Mapping[str, Any]],
    provider_set_id_by_key: Mapping[int, str],
    candidate_npi_keys: tuple[int, ...],
) -> dict[int, _V4DirectSetPrefix]:
    """Authenticate sparse ordered prefixes and intersect the candidate scope."""

    metadata_by_id = await _provider_set_metadata_for_ids(
        session,
        serving_tables,
        provider_set_id_by_key.values(),
    )
    metadata_by_key = _v4_direct_prefix_metadata(
        provider_set_id_by_key,
        metadata_by_id,
    )
    _validate_direct_provider_counts(serving_rows, metadata_by_key)
    expected_count_by_key = _v4_direct_expected_prefix_counts(
        metadata_by_key,
        _v4_hot_prefix_limits(serving_tables).target,
    )
    if not expected_count_by_key:
        return {}
    prefixes_by_key = await lookup_v4_ordered_npi_prefix_overrides(
        session,
        snapshot_key=_required_shared_snapshot_key(serving_tables),
        provider_set_keys=tuple(expected_count_by_key),
        schema_name=_payload_schema(serving_tables),
        max_members=sum(expected_count_by_key.values()),
    )
    if set(prefixes_by_key) != set(expected_count_by_key):
        raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix relation is incomplete")
    authenticated_prefix_by_set = _v4_direct_shape_prefixes(
        metadata_by_key,
        prefixes_by_key,
        expected_count_by_key,
        candidate_npi_keys,
    )
    record_v4_npi_prefix_override_sets(len(authenticated_prefix_by_set))
    return authenticated_prefix_by_set


def _v4_direct_prefix_fallback_keys(
    serving_rows: Sequence[Mapping[str, Any]],
    known_exact_set_keys: frozenset[int],
    candidate_npi_keys_by_set: Mapping[int, tuple[int, ...]],
    prefix_by_set: Mapping[int, _V4DirectSetPrefix],
    *,
    target_count: int,
) -> tuple[int, ...]:
    """Find prefixes whose unknown tail can still outrank the target page."""

    normalized_target = max(int(target_count), 1)
    selected_count = 0
    fallback_set_keys: list[int] = []
    fallback_set_key_set: set[int] = set()
    seen_npi_keys_by_signature: dict[tuple[str, str, str, str], set[int]] = defaultdict(set)
    for serving_row in serving_rows:
        provider_set_key = int(serving_row["_ptg_provider_set_key"])
        signature = _v4_dense_provider_expansion_key(serving_row, 0)[1:]
        seen_npi_keys = seen_npi_keys_by_signature[signature]
        for npi_key in candidate_npi_keys_by_set.get(provider_set_key, ()):
            if npi_key in seen_npi_keys:
                continue
            seen_npi_keys.add(npi_key)
            selected_count += 1
            if selected_count >= normalized_target:
                return tuple(fallback_set_keys)
        prefix_evidence = prefix_by_set.get(provider_set_key)
        if (
            provider_set_key not in known_exact_set_keys
            and (prefix_evidence is None or not prefix_evidence.is_complete)
            and provider_set_key not in fallback_set_key_set
        ):
            fallback_set_key_set.add(provider_set_key)
            fallback_set_keys.append(provider_set_key)
    return tuple(fallback_set_keys)


def _v4_direct_merge_fallback(
    prefix_by_set: Mapping[int, _V4DirectSetPrefix],
    exact_candidates_by_set: Mapping[int, tuple[int, ...]],
) -> dict[int, tuple[int, ...]]:
    """Keep authenticated prefix order ahead of each exact fallback tail."""

    merged_candidates_by_set: dict[int, tuple[int, ...]] = {}
    for provider_set_key, exact_candidates in exact_candidates_by_set.items():
        prefix_evidence = prefix_by_set.get(provider_set_key)
        if prefix_evidence is None:
            merged_candidates_by_set[provider_set_key] = exact_candidates
            continue
        prefix_candidates = prefix_evidence.candidate_npi_keys
        prefix_candidate_set = frozenset(prefix_candidates)
        if not prefix_candidate_set.issubset(exact_candidates):
            raise PTG2ManifestArtifactError(
                "PTG2 V4 inferred-taxonomy exact fallback disagrees with its authenticated NPI prefix"
            )
        merged_candidates_by_set[provider_set_key] = prefix_candidates + tuple(
            npi_key for npi_key in exact_candidates if npi_key not in prefix_candidate_set
        )
    return merged_candidates_by_set


async def _v4_direct_npi_memberships(
    session,
    serving_tables: PTG2ServingTables,
    selected_npis: tuple[int, ...],
    *,
    max_members: int,
) -> dict[int, tuple[int, ...]]:
    """Resolve all exact memberships for only the selected provider NPIs."""

    try:
        return await _v4_sets_by_npi(
            session,
            serving_tables,
            selected_npis,
            max_members=max_members,
        )
    except PTG2SharedBlockError as exc:
        if str(exc) != "PTG V4 graph selection exceeds max_members":
            raise
        raise PTG2OnlineWorkBudgetExceeded("retained_memberships") from exc


def _v4_direct_set_ids(
    selected_npis: tuple[int, ...],
    provider_set_keys_by_npi: Mapping[int, tuple[int, ...]],
    provider_set_id_by_key: Mapping[int, str],
) -> dict[int, tuple[str, ...]]:
    """Retain selected-NPI memberships that have an exact-code rate witness."""

    provider_set_ids_by_npi = {
        npi: tuple(
            provider_set_id_by_key[provider_set_key]
            for provider_set_key in provider_set_keys_by_npi.get(npi, ())
            if provider_set_key in provider_set_id_by_key
        )
        for npi in selected_npis
    }
    if any(not provider_set_ids for provider_set_ids in provider_set_ids_by_npi.values()):
        raise PTG2ManifestArtifactError(
            "PTG2 V4 inferred-taxonomy selected candidate lost its exact provider-set membership"
        )
    return provider_set_ids_by_npi


def _validate_v4_direct_ranked_memberships(
    selected_occurrences: tuple[tuple[int, int], ...],
    prefix_rows: Sequence[Mapping[str, Any]],
    npi_by_key: Mapping[int, int],
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
    provider_set_id_by_key: Mapping[int, str],
) -> None:
    """Require direct completion to retain every ranked set witness."""

    for row_index, npi_key in selected_occurrences:
        witness_provider_set_key = int(prefix_rows[row_index]["_ptg_provider_set_key"])
        witness_provider_set_id = provider_set_id_by_key.get(witness_provider_set_key)
        if witness_provider_set_id is None or witness_provider_set_id not in provider_set_ids_by_npi.get(
            int(npi_by_key[npi_key]), ()
        ):
            raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy completion lost a ranked membership")


def _is_v4_rate_prefix_exhausted(
    code_rows: Iterable[Mapping[str, Any]],
    serving_rows: Sequence[Mapping[str, Any]],
    *,
    rate_window: int,
) -> bool:
    """Return whether one authenticated prefix covers every declared row."""

    declared_occurrences = sum(max(int(code_row.get("rate_count") or 0), 0) for code_row in code_rows)
    expected_row_count = min(int(rate_window), declared_occurrences)
    if len(serving_rows) != expected_row_count:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy rate prefix is incomplete")
    return int(rate_window) >= declared_occurrences


def _next_v4_taxonomy_rate_window(
    current_window: int,
    *,
    target_count: int,
    distinct_count: int,
    declared_occurrences: int,
    maximum_occurrences: int,
) -> int:
    """Grow an exact rate prefix without crossing its sealed online cap."""

    return min(
        int(maximum_occurrences),
        _next_provider_expansion_rate_window(
            int(current_window),
            target_count=max(int(target_count), 1),
            distinct_count=max(int(distinct_count), 0),
            declared_rate_count=max(int(declared_occurrences), 0),
        ),
    )


def _next_pattern_rate_window(
    current_window: int,
    *,
    target_count: int,
    distinct_count: int,
    declared_occurrences: int,
    maximum_occurrences: int,
) -> int:
    """Grow a pattern prefix without consuming the page seal speculatively."""

    if int(distinct_count) <= 0:
        return _next_v4_taxonomy_rate_window(
            current_window,
            target_count=target_count,
            distinct_count=distinct_count,
            declared_occurrences=declared_occurrences,
            maximum_occurrences=maximum_occurrences,
        )
    normalized_current = int(current_window)
    normalized_distinct = max(int(distinct_count), 1)
    projected = (normalized_current * max(int(target_count), 1) + normalized_distinct - 1) // normalized_distinct
    maximum_growth = max(PTG2_SERVING_BINARY_V3_PAGE_ROWS // 4, 1)
    return min(
        int(maximum_occurrences),
        max(int(declared_occurrences), 0),
        max(
            normalized_current + 1,
            min(projected, normalized_current + maximum_growth),
        ),
    )


def _v4_selected_pattern_memberships(
    selected_npi_keys: tuple[int, ...],
    npi_keys_by_pattern: Mapping[int, tuple[int, ...]],
    pattern_keys_by_set: Mapping[int, tuple[int, ...]],
    provider_set_id_by_key: Mapping[int, str],
    *,
    max_members: int,
) -> dict[int, tuple[str, ...]]:
    """Complete only selected candidate memberships from loaded projections."""

    normalized_max_members = int(max_members)
    if normalized_max_members < 0:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy retained-membership cap is invalid")
    selected_npi_key_set = frozenset(selected_npi_keys)
    patterns_by_npi_key: dict[int, set[int]] = {npi_key: set() for npi_key in selected_npi_keys}
    for pattern_key, posting in npi_keys_by_pattern.items():
        for npi_key in posting:
            if npi_key in selected_npi_key_set:
                patterns_by_npi_key[npi_key].add(int(pattern_key))
    retained_members = 0
    provider_set_ids_by_npi_key: dict[int, tuple[str, ...]] = {}
    for npi_key in selected_npi_keys:
        npi_patterns = patterns_by_npi_key[npi_key]
        provider_set_ids: list[str] = []
        for provider_set_key in sorted(provider_set_id_by_key):
            if npi_patterns.isdisjoint(pattern_keys_by_set.get(provider_set_key, ())):
                continue
            provider_set_ids.append(provider_set_id_by_key[provider_set_key])
            retained_members += 1
            if retained_members > normalized_max_members:
                raise PTG2OnlineWorkBudgetExceeded("retained_memberships")
        if not provider_set_ids:
            raise PTG2ManifestArtifactError(
                "PTG2 V4 inferred-taxonomy selected candidate lost its exact provider-set membership"
            )
        provider_set_ids_by_npi_key[npi_key] = tuple(provider_set_ids)
    return provider_set_ids_by_npi_key


def _validate_v4_pattern_ranked_memberships(
    selected_occurrences: tuple[tuple[int, int], ...],
    prefix_rows: Sequence[Mapping[str, Any]],
    provider_set_ids_by_npi_key: Mapping[int, tuple[str, ...]],
    provider_set_id_by_key: Mapping[int, str],
) -> None:
    """Require completion to retain every provider-set ranking witness."""

    for row_index, npi_key in selected_occurrences:
        witness_provider_set_key = int(prefix_rows[row_index]["_ptg_provider_set_key"])
        witness_provider_set_id = provider_set_id_by_key.get(witness_provider_set_key)
        if witness_provider_set_id is None or witness_provider_set_id not in provider_set_ids_by_npi_key.get(
            npi_key, ()
        ):
            raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy completion lost a ranked membership")


async def _v4_pattern_completion_projection(
    session,
    *,
    snapshot_key: int,
    selected_npi_keys: tuple[int, ...],
    npi_keys_by_pattern: Mapping[int, tuple[int, ...]],
    max_members: int,
    schema_name: str = PTG2_SCHEMA,
) -> tuple[tuple[int, ...], dict[int, tuple[int, ...]]]:
    """Resolve every set reached by patterns of the selected provider NPIs."""

    selected_npi_key_set = frozenset(selected_npi_keys)
    selected_pattern_keys = tuple(
        sorted(
            pattern_key
            for pattern_key, pattern_npi_keys in npi_keys_by_pattern.items()
            if not selected_npi_key_set.isdisjoint(pattern_npi_keys)
        )
    )
    if not selected_pattern_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy selected candidate lost its pattern")
    try:
        provider_set_keys_by_pattern = await lookup_v4_relation_members(
            session,
            snapshot_key=snapshot_key,
            relation="pattern_sets",
            owner_keys=selected_pattern_keys,
            schema_name=schema_name,
            max_members=max_members,
        )
    except PTG2SharedBlockError as exc:
        if str(exc) != "PTG V4 graph selection exceeds max_members":
            raise
        raise PTG2OnlineWorkBudgetExceeded("retained_memberships") from exc
    if set(provider_set_keys_by_pattern) != set(selected_pattern_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy pattern-set projection is incomplete")
    pattern_keys_by_set: dict[int, list[int]] = defaultdict(list)
    for pattern_key in selected_pattern_keys:
        for provider_set_key in provider_set_keys_by_pattern[pattern_key]:
            pattern_keys_by_set[int(provider_set_key)].append(int(pattern_key))
    return (
        tuple(sorted(pattern_keys_by_set)),
        {provider_set_key: tuple(pattern_keys) for provider_set_key, pattern_keys in pattern_keys_by_set.items()},
    )


@dataclass
class _V4PatternPrefixState:
    """Mutable state for the bounded pattern rate-prefix loop."""

    rate_window: int
    serving_rows: list[dict[str, Any]] = field(default_factory=list)
    pattern_keys_by_set: dict[int, tuple[int, ...]] = field(default_factory=dict)
    selected_occurrences: tuple[tuple[int, int], ...] = ()
    is_candidate_prefix_exhausted: bool = False
    is_source_exhausted: bool = False


async def _v4_pattern_completion_rate_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _V4PatternCompletionRequest,
) -> list[dict[str, Any]]:
    """Read only exact-code rates reached by the selected patterns."""

    candidate_key_set = frozenset(request.candidate_provider_set_keys)
    if request.is_source_exhausted:
        return [
            serving_row
            for serving_row in request.prefix_rows
            if int(serving_row["_ptg_provider_set_key"]) in candidate_key_set
        ]
    remaining_occurrences = request.maximum_occurrences - len(request.prefix_rows)
    if remaining_occurrences < 0:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    completion_rows = await _merge_manifest_code_variant_rows(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=request.candidate_provider_set_keys,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=remaining_occurrences + 1,
        offset=0,
        descending=request.descending,
        scan_budget=request.scan_budget,
        retained_row_count=len(request.prefix_rows),
    )
    if completion_rows is None:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy completion rows are unavailable")
    return completion_rows


async def _v4_pattern_completion_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _V4PatternCompletionRequest,
) -> tuple[list[dict[str, Any]], dict[int, str]]:
    """Read all exact-code rates belonging to selected provider patterns."""

    completion_rows = await _v4_pattern_completion_rate_rows(
        session,
        serving_tables,
        request,
    )
    completion_work = (
        len(request.prefix_rows) if request.is_source_exhausted else len(request.prefix_rows) + len(completion_rows)
    )
    if completion_work > request.maximum_occurrences:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    provider_set_id_by_key = _v4_rate_scope_set_ids(
        completion_rows,
        request.candidate_provider_set_keys,
    )
    prefix_provider_set_keys = {int(prefix_row["_ptg_provider_set_key"]) for prefix_row in request.prefix_rows}
    if len(prefix_provider_set_keys | set(provider_set_id_by_key)) > request.maximum_code_sets:
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    return completion_rows, provider_set_id_by_key


def _v4_pattern_context(
    serving_tables: PTG2ServingTables,
    request: _V4PatternTaxonomyRequest,
) -> _V4PatternContext | None:
    """Validate one request and bind its immutable online-work limits."""

    normalized_target_count = max(int(request.target_count), 1)
    _v4_provider_expansion_request_caps(
        serving_tables,
        target_count=normalized_target_count,
    )
    maximum_occurrences = int(request.projection_rule.max_online_filtered_reverse_code_occurrences)
    if maximum_occurrences <= 0:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    declared_occurrences = sum(max(int(code_row.get("rate_count") or 0), 0) for code_row in request.code_rows)
    if declared_occurrences == 0:
        return None
    return _V4PatternContext(
        request=request,
        normalized_target_count=normalized_target_count,
        maximum_occurrences=maximum_occurrences,
        declared_occurrences=declared_occurrences,
        scan_budget=ForwardReadBudget(
            maximum_fragments=int(request.projection_rule.max_online_inferred_taxonomy_graph_pages),
            maximum_raw_payload_bytes=int(request.projection_rule.max_online_inferred_taxonomy_graph_bytes),
            maximum_row_capacity=maximum_occurrences + 1,
        ),
        pattern_keys=tuple(sorted(request.candidates.npi_keys_by_pattern)),
        snapshot_key=_required_shared_snapshot_key(serving_tables),
        schema_name=_payload_schema(serving_tables),
    )


async def _v4_pattern_update_candidates(
    session,
    context: _V4PatternContext,
    serving_rows: list[dict[str, Any]],
    pattern_keys_by_set: dict[int, tuple[int, ...]],
) -> None:
    """Load and validate candidate patterns for newly reached rate sets."""

    provider_set_keys = tuple(sorted(_v4_rate_scope_set_ids(serving_rows, None)))
    if len(provider_set_keys) > int(context.request.projection_rule.max_online_filtered_reverse_code_sets):
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    new_provider_set_keys = tuple(
        provider_set_key for provider_set_key in provider_set_keys if provider_set_key not in pattern_keys_by_set
    )
    if not new_provider_set_keys:
        return
    new_pattern_keys_by_set = await lookup_v4_relation_intersections(
        session,
        snapshot_key=context.snapshot_key,
        relation="set_patterns",
        owner_keys=new_provider_set_keys,
        allowed_member_keys=context.pattern_keys,
        schema_name=context.schema_name,
        max_members=None,
    )
    if set(new_pattern_keys_by_set) != set(new_provider_set_keys) or any(
        not set(set_pattern_keys).issubset(context.pattern_keys)
        for set_pattern_keys in new_pattern_keys_by_set.values()
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy set-pattern projection is incomplete")
    pattern_keys_by_set.update(new_pattern_keys_by_set)


async def _v4_pattern_read_window(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4PatternContext,
    state: _V4PatternPrefixState,
) -> None:
    """Read, authenticate, and rank one bounded pattern rate window."""

    request = context.request
    serving_rows = await _merge_manifest_code_variant_rows(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=None,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=state.rate_window,
        offset=0,
        descending=request.descending,
        scan_budget=context.scan_budget,
    )
    if serving_rows is None:
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse rate rows are unavailable")
    state.serving_rows = serving_rows
    await _v4_pattern_update_candidates(
        session,
        context,
        serving_rows,
        state.pattern_keys_by_set,
    )
    (
        state.selected_occurrences,
        state.is_candidate_prefix_exhausted,
    ) = _v4_pattern_candidate_prefix(
        serving_rows,
        state.pattern_keys_by_set,
        request.candidates.npi_keys_by_pattern,
        target_count=context.normalized_target_count,
    )
    state.is_source_exhausted = _is_v4_rate_prefix_exhausted(
        request.code_rows,
        serving_rows,
        rate_window=state.rate_window,
    )


def _should_advance_v4_pattern_window(
    context: _V4PatternContext,
    state: _V4PatternPrefixState,
) -> bool:
    """Return completion or grow the next bounded rate window."""

    if len(state.selected_occurrences) >= context.normalized_target_count or state.is_source_exhausted:
        return False
    if state.rate_window >= context.maximum_occurrences:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    next_window = _next_pattern_rate_window(
        state.rate_window,
        target_count=context.normalized_target_count,
        distinct_count=len(state.selected_occurrences),
        declared_occurrences=context.declared_occurrences,
        maximum_occurrences=context.maximum_occurrences,
    )
    if next_window <= state.rate_window:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy rate prefix did not make progress")
    state.serving_rows.clear()
    state.rate_window = next_window
    return True


async def _v4_pattern_ranked_prefix(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4PatternContext,
) -> _V4PatternPrefix:
    """Grow one authenticated prefix and resolve its selected patterns."""

    state = _V4PatternPrefixState(
        rate_window=min(
            context.maximum_occurrences,
            PTG2_SERVING_BINARY_V3_PAGE_ROWS,
            context.declared_occurrences,
        )
    )
    while True:
        await _v4_pattern_read_window(
            session,
            serving_tables,
            context,
            state,
        )
        if not _should_advance_v4_pattern_window(context, state):
            break
    selected_npi_keys = tuple(dict.fromkeys(npi_key for _row_index, npi_key in state.selected_occurrences))
    completion_provider_set_keys: tuple[int, ...] = ()
    completion_pattern_keys_by_set: dict[int, tuple[int, ...]] = {}
    if selected_npi_keys:
        (
            completion_provider_set_keys,
            completion_pattern_keys_by_set,
        ) = await _v4_pattern_completion_projection(
            session,
            snapshot_key=context.snapshot_key,
            selected_npi_keys=selected_npi_keys,
            npi_keys_by_pattern=(context.request.candidates.npi_keys_by_pattern),
            max_members=int(context.request.projection_rule.max_online_inferred_taxonomy_retained_memberships),
            schema_name=_payload_schema(serving_tables),
        )
    return _V4PatternPrefix(
        serving_rows=state.serving_rows,
        selected_occurrences=state.selected_occurrences,
        selected_npi_keys=selected_npi_keys,
        completion_provider_set_keys=completion_provider_set_keys,
        completion_pattern_keys_by_set=completion_pattern_keys_by_set,
        is_candidate_prefix_exhausted=state.is_candidate_prefix_exhausted,
        is_source_exhausted=state.is_source_exhausted,
    )


async def _v4_pattern_npi_identity(
    session,
    context: _V4PatternContext,
    prefix: _V4PatternPrefix,
) -> tuple[dict[int, int], dict[_ProviderExpansionKey, int]]:
    """Resolve selected dense NPIs and restore their exact response ranks."""

    npi_by_key = await v4_npi_values_for_keys(
        session,
        snapshot_key=context.snapshot_key,
        npi_keys=prefix.selected_npi_keys,
        schema_name=context.schema_name,
    )
    if set(npi_by_key) != set(prefix.selected_npi_keys) or len(set(npi_by_key.values())) != len(
        prefix.selected_npi_keys
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy NPI dictionary is incomplete")
    rank_by_key = {
        _provider_expansion_key(
            prefix.serving_rows[row_index],
            npi=int(npi_by_key[npi_key]),
        ): rank
        for rank, (row_index, npi_key) in enumerate(prefix.selected_occurrences)
    }
    if len(rank_by_key) != len(prefix.selected_occurrences):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy dense ranking is not unique")
    return npi_by_key, rank_by_key


def _v4_pattern_retained_rows(
    completion_rows: list[dict[str, Any]],
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
) -> list[dict[str, Any]]:
    """Retain completion rates reached by at least one selected provider."""

    retained_provider_set_ids = {
        provider_set_id for provider_set_ids in provider_set_ids_by_npi.values() for provider_set_id in provider_set_ids
    }
    return [
        serving_row
        for serving_row in completion_rows
        if _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")) in retained_provider_set_ids
    ]


def _v4_pattern_memberships(
    context: _V4PatternContext,
    prefix: _V4PatternPrefix,
    provider_set_id_by_key: Mapping[int, str],
) -> dict[int, tuple[str, ...]]:
    """Resolve and authenticate selected pattern memberships."""

    memberships_by_npi_key = _v4_selected_pattern_memberships(
        prefix.selected_npi_keys,
        context.request.candidates.npi_keys_by_pattern,
        {
            provider_set_key: prefix.completion_pattern_keys_by_set[provider_set_key]
            for provider_set_key in provider_set_id_by_key
        },
        provider_set_id_by_key,
        max_members=int(context.request.projection_rule.max_online_inferred_taxonomy_retained_memberships),
    )
    _validate_v4_pattern_ranked_memberships(
        prefix.selected_occurrences,
        prefix.serving_rows,
        memberships_by_npi_key,
        provider_set_id_by_key,
    )
    return memberships_by_npi_key


async def _v4_pattern_completion(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4PatternContext,
    prefix: _V4PatternPrefix,
    npi_by_key: Mapping[int, int],
) -> tuple[list[dict[str, Any]], tuple[int, ...], dict[int, tuple[str, ...]]]:
    """Complete exact rate memberships for the selected dense NPIs."""

    request = context.request
    completion_rows, provider_set_id_by_key = await _v4_pattern_completion_rows(
        session,
        serving_tables,
        _V4PatternCompletionRequest(
            code_rows=request.code_rows,
            prefix_rows=prefix.serving_rows,
            candidate_provider_set_keys=(prefix.completion_provider_set_keys),
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            descending=request.descending,
            is_source_exhausted=prefix.is_source_exhausted,
            maximum_occurrences=context.maximum_occurrences,
            maximum_code_sets=int(request.projection_rule.max_online_filtered_reverse_code_sets),
            scan_budget=context.scan_budget,
        ),
    )
    memberships_by_npi_key = _v4_pattern_memberships(
        context,
        prefix,
        provider_set_id_by_key,
    )
    selected_npis = tuple(int(npi_by_key[npi_key]) for npi_key in prefix.selected_npi_keys)
    provider_set_ids_by_npi = {
        int(npi_by_key[npi_key]): memberships_by_npi_key[npi_key] for npi_key in prefix.selected_npi_keys
    }
    return (
        _v4_pattern_retained_rows(
            completion_rows,
            provider_set_ids_by_npi,
        ),
        selected_npis,
        provider_set_ids_by_npi,
    )


async def _v4_pattern_selection(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4PatternContext,
    prefix: _V4PatternPrefix,
) -> _ProviderExpansionSelection:
    """Materialize one completed pattern-prefix provider selection."""

    npi_by_key, rank_by_key = await _v4_pattern_npi_identity(
        session,
        context,
        prefix,
    )
    completion_rows, selected_npis, provider_set_ids_by_npi = await _v4_pattern_completion(
        session,
        serving_tables,
        context,
        prefix,
        npi_by_key,
    )
    providers_by_set = await _selected_provider_rows_by_set(
        session,
        serving_tables,
        npis=selected_npis,
        provider_set_ids_by_npi=provider_set_ids_by_npi,
        args=context.request.args,
        snapshot_id=context.request.snapshot_id,
    )
    if providers_by_set is None:
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse provider enrichment is unavailable")
    return _ProviderExpansionSelection(
        row_data=completion_rows,
        providers_by_set=providers_by_set,
        rank_by_key=rank_by_key,
        exhausted=(prefix.is_source_exhausted and prefix.is_candidate_prefix_exhausted),
    )


async def _select_v4_pattern_taxonomy_expansion(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> _ProviderExpansionSelection:
    """Serve one exact pattern quotient with bounded, target-first work."""

    context = _v4_pattern_context(
        serving_tables,
        _V4PatternTaxonomyRequest(**request_options),
    )
    if context is None:
        return _ProviderExpansionSelection([], {}, {}, True)
    request = context.request
    with (
        v4_graph_request_scope(),
        v4_graph_taxonomy_projection_scope(
            maximum_members=int(request.projection_rule.max_online_candidate_pattern_projection_members),
            maximum_pages=int(request.projection_rule.max_online_inferred_taxonomy_graph_pages),
            maximum_bytes=int(request.projection_rule.max_online_inferred_taxonomy_graph_bytes),
            maximum_batches=int(request.projection_rule.max_online_inferred_taxonomy_graph_batches),
        ),
    ):
        prefix = await _v4_pattern_ranked_prefix(
            session,
            serving_tables,
            context,
        )
    if not prefix.selected_occurrences:
        return _ProviderExpansionSelection(
            [],
            {},
            {},
            prefix.is_source_exhausted and prefix.is_candidate_prefix_exhausted,
        )
    return await _v4_pattern_selection(
        session,
        serving_tables,
        context,
        prefix,
    )


_select_v4_pattern_inferred_taxonomy_provider_expansion = _select_v4_pattern_taxonomy_expansion


def _v4_direct_context(
    serving_tables: PTG2ServingTables,
    request: _V4TaxonomyRequest,
    candidates: Any,
) -> _V4DirectContext:
    maximum_occurrences = int(request.projection_rule.max_online_filtered_reverse_code_occurrences)
    if maximum_occurrences <= 0:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    declared_occurrences = sum(max(int(code_row.get("rate_count") or 0), 0) for code_row in request.code_rows)
    scan_budget = ForwardReadBudget(
        maximum_fragments=int(request.projection_rule.max_online_inferred_taxonomy_graph_pages),
        maximum_raw_payload_bytes=int(request.projection_rule.max_online_inferred_taxonomy_graph_bytes),
        maximum_row_capacity=maximum_occurrences + 1,
    )
    return _V4DirectContext(
        request=request,
        candidates=candidates,
        snapshot_key=_required_shared_snapshot_key(serving_tables),
        maximum_occurrences=maximum_occurrences,
        maximum_code_sets=int(request.projection_rule.max_online_filtered_reverse_code_sets),
        declared_occurrences=declared_occurrences,
        scan_budget=scan_budget,
        candidate_npi_keys=tuple(sorted(candidates.npi_keys)),
    )


async def _v4_direct_read_window(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
    rate_window: int,
    candidate_npi_keys_by_set: dict[int, tuple[int, ...]],
) -> _V4DirectPrefix:
    """Read, authenticate, and rank one bounded direct-layout rate prefix."""

    request = context.request
    serving_rows = await _merge_manifest_code_variant_rows(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=None,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=rate_window,
        offset=0,
        descending=request.descending,
        scan_budget=context.scan_budget,
    )
    if serving_rows is None:
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse rate rows are unavailable")
    await _v4_direct_update_candidates(
        session,
        serving_tables,
        context,
        serving_rows,
        candidate_npi_keys_by_set,
    )
    selected_occurrences, is_candidate_prefix_exhausted = _v4_direct_candidate_prefix(
        serving_rows,
        candidate_npi_keys_by_set,
        target_count=max(int(request.target_count), 1),
    )
    return _V4DirectPrefix(
        serving_rows=serving_rows,
        selected_occurrences=selected_occurrences,
        is_candidate_prefix_exhausted=is_candidate_prefix_exhausted,
        is_source_exhausted=_is_v4_rate_prefix_exhausted(
            request.code_rows,
            serving_rows,
            rate_window=rate_window,
        ),
    )


async def _v4_direct_update_candidates(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
    serving_rows: list[dict[str, Any]],
    candidate_npi_keys_by_set: dict[int, tuple[int, ...]],
) -> None:
    """Project only newly visited rate sets into the sealed candidate scope."""

    provider_set_id_by_key = _v4_rate_scope_set_ids(serving_rows, None)
    provider_set_keys = tuple(sorted(provider_set_id_by_key))
    if len(provider_set_keys) > context.maximum_code_sets:
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    known_exact_set_keys = frozenset(candidate_npi_keys_by_set)
    new_provider_set_keys = tuple(
        provider_set_key for provider_set_key in provider_set_keys if provider_set_key not in known_exact_set_keys
    )
    if not new_provider_set_keys:
        return
    new_provider_set_id_by_key = {
        provider_set_key: provider_set_id_by_key[provider_set_key] for provider_set_key in new_provider_set_keys
    }
    prefix_by_set = await _v4_direct_ordered_set_prefixes(
        session,
        serving_tables,
        serving_rows,
        new_provider_set_id_by_key,
        context.candidate_npi_keys,
    )
    candidate_npi_keys_by_set.update(
        {
            provider_set_key: prefix_evidence.candidate_npi_keys
            for provider_set_key, prefix_evidence in prefix_by_set.items()
        }
    )
    fallback_set_keys = _v4_direct_prefix_fallback_keys(
        serving_rows,
        known_exact_set_keys,
        candidate_npi_keys_by_set,
        prefix_by_set,
        target_count=context.request.target_count,
    )
    if fallback_set_keys:
        exact_candidates_by_set = await _v4_direct_set_candidates(
            session,
            snapshot_key=context.snapshot_key,
            provider_set_keys=fallback_set_keys,
            candidate_npi_keys=context.candidate_npi_keys,
            schema_name=_payload_schema(serving_tables),
        )
        candidate_npi_keys_by_set.update(
            _v4_direct_merge_fallback(
                prefix_by_set,
                exact_candidates_by_set,
            )
        )


async def _v4_direct_ranked_prefix(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
) -> _V4DirectPrefix:
    target_count = max(int(context.request.target_count), 1)
    rate_window = min(
        context.maximum_occurrences,
        PTG2_SERVING_BINARY_V3_PAGE_ROWS,
        context.declared_occurrences,
    )
    candidate_npi_keys_by_set: dict[int, tuple[int, ...]] = {}
    while True:
        prefix = await _v4_direct_read_window(
            session,
            serving_tables,
            context,
            rate_window,
            candidate_npi_keys_by_set,
        )
        if len(prefix.selected_occurrences) >= target_count or prefix.is_source_exhausted:
            return prefix
        if rate_window >= context.maximum_occurrences:
            raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
        next_window = _next_v4_taxonomy_rate_window(
            rate_window,
            target_count=target_count,
            distinct_count=len(prefix.selected_occurrences),
            declared_occurrences=context.declared_occurrences,
            maximum_occurrences=context.maximum_occurrences,
        )
        if next_window <= rate_window:
            raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy rate prefix did not make progress")
        prefix.serving_rows.clear()
        rate_window = next_window


async def _v4_direct_resolve_prefix(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
    prefix: _V4DirectPrefix,
) -> _V4DirectResolved:
    selected_npi_keys = tuple(dict.fromkeys(npi_key for _row_index, npi_key in prefix.selected_occurrences))
    npi_by_key = await v4_npi_values_for_keys(
        session,
        snapshot_key=context.snapshot_key,
        npi_keys=selected_npi_keys,
        schema_name=_payload_schema(serving_tables),
    )
    if set(npi_by_key) != set(selected_npi_keys) or len(set(npi_by_key.values())) != len(selected_npi_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy NPI dictionary is incomplete")
    selected_npis = tuple(int(npi_by_key[npi_key]) for npi_key in selected_npi_keys)
    provider_set_keys_by_npi = await _v4_direct_npi_memberships(
        session,
        serving_tables,
        selected_npis,
        max_members=int(context.request.projection_rule.max_online_inferred_taxonomy_retained_memberships),
    )
    return _V4DirectResolved(
        prefix=prefix,
        selected_npi_keys=selected_npi_keys,
        selected_npis=selected_npis,
        npi_by_key=npi_by_key,
        provider_set_keys_by_npi=provider_set_keys_by_npi,
    )


def _v4_direct_rank_by_key(
    resolved: _V4DirectResolved,
) -> dict[tuple[Any, ...], int]:
    rank_by_key = {
        _provider_expansion_key(
            resolved.prefix.serving_rows[row_index],
            npi=int(resolved.npi_by_key[npi_key]),
        ): rank
        for rank, (row_index, npi_key) in enumerate(resolved.prefix.selected_occurrences)
    }
    if len(rank_by_key) != len(resolved.prefix.selected_occurrences):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy dense ranking is not unique")
    return rank_by_key


async def _v4_direct_completion(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
    resolved: _V4DirectResolved,
) -> tuple[list[dict[str, Any]], dict[int, tuple[str, ...]]]:
    """Complete exact-code rates and memberships for selected providers only."""

    completion_provider_set_keys = tuple(
        sorted(
            {
                int(provider_set_key)
                for provider_set_keys in (resolved.provider_set_keys_by_npi.values())
                for provider_set_key in provider_set_keys
            }
        )
    )
    request = context.request
    completion_rows, provider_set_id_by_key = await _v4_pattern_completion_rows(
        session,
        serving_tables,
        _V4PatternCompletionRequest(
            code_rows=request.code_rows,
            prefix_rows=resolved.prefix.serving_rows,
            candidate_provider_set_keys=completion_provider_set_keys,
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            descending=request.descending,
            is_source_exhausted=resolved.prefix.is_source_exhausted,
            maximum_occurrences=context.maximum_occurrences,
            maximum_code_sets=context.maximum_code_sets,
            scan_budget=context.scan_budget,
        ),
    )
    provider_set_ids_by_npi = _v4_direct_set_ids(
        resolved.selected_npis,
        resolved.provider_set_keys_by_npi,
        provider_set_id_by_key,
    )
    _validate_v4_direct_ranked_memberships(
        resolved.prefix.selected_occurrences,
        resolved.prefix.serving_rows,
        resolved.npi_by_key,
        provider_set_ids_by_npi,
        provider_set_id_by_key,
    )
    retained_provider_set_ids = {
        provider_set_id for provider_set_ids in provider_set_ids_by_npi.values() for provider_set_id in provider_set_ids
    }
    return (
        _v4_direct_retained_rows(
            completion_rows,
            retained_provider_set_ids,
        ),
        provider_set_ids_by_npi,
    )


def _v4_direct_retained_rows(
    completion_rows: list[dict[str, Any]],
    retained_provider_set_ids: set[str],
) -> list[dict[str, Any]]:
    return [
        serving_row
        for serving_row in completion_rows
        if _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")) in retained_provider_set_ids
    ]


_PTG2_V4_DIRECT_TAXONOMY_IO_MAX_MULTIPLIER = 5


def _v4_direct_io_multiplier(
    serving_tables: PTG2ServingTables,
) -> int:
    """Bound legacy direct_v1 physical amplification by authenticated limits."""

    multiplier = _v4_hot_prefix_limits(serving_tables).maximum_group_npi_batches_per_set + 1
    if multiplier > _PTG2_V4_DIRECT_TAXONOMY_IO_MAX_MULTIPLIER:
        raise PTG2ManifestArtifactError("PTG2 V4 direct taxonomy compatibility multiplier exceeds its cap")
    return multiplier


def _v4_direct_projection_scope(
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
):
    """Apply a bounded physical-I/O compatibility cap for direct_v1 graphs."""

    rule = context.request.projection_rule
    physical_work_multiplier = _v4_direct_io_multiplier(serving_tables)
    return v4_graph_taxonomy_projection_scope(
        maximum_members=int(rule.max_online_candidate_pattern_projection_members),
        maximum_pages=int(rule.max_online_inferred_taxonomy_graph_pages) * physical_work_multiplier,
        maximum_bytes=int(rule.max_online_inferred_taxonomy_graph_bytes) * physical_work_multiplier,
        maximum_batches=int(rule.max_online_inferred_taxonomy_graph_batches),
    )


async def _v4_direct_selection(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
) -> _ProviderExpansionSelection:
    """Resolve and enrich one bounded direct-layout taxonomy result page."""

    request = context.request
    with (
        v4_graph_request_scope(),
        _v4_direct_projection_scope(serving_tables, context),
    ):
        prefix = await _v4_direct_ranked_prefix(
            session,
            serving_tables,
            context,
        )
        if not prefix.selected_occurrences:
            return _ProviderExpansionSelection([], {}, {}, True)
        resolved = await _v4_direct_resolve_prefix(
            session,
            serving_tables,
            context,
            prefix,
        )
    completion_rows, provider_set_ids_by_npi = await _v4_direct_completion(
        session,
        serving_tables,
        context,
        resolved,
    )
    providers_by_set = await _selected_provider_rows_by_set(
        session,
        serving_tables,
        npis=resolved.selected_npis,
        provider_set_ids_by_npi=provider_set_ids_by_npi,
        args=request.args,
        snapshot_id=request.snapshot_id,
    )
    if providers_by_set is None:
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse provider enrichment is unavailable")
    return _ProviderExpansionSelection(
        row_data=completion_rows,
        providers_by_set=providers_by_set,
        rank_by_key=_v4_direct_rank_by_key(resolved),
        exhausted=(prefix.is_source_exhausted and prefix.is_candidate_prefix_exhausted),
    )


async def _select_v4_taxonomy_expansion(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> _ProviderExpansionSelection:
    """Serve one inferred-only CPT page through exact scoped reverse edges."""

    request = _V4TaxonomyRequest(**request_options)
    _v4_provider_expansion_request_caps(
        serving_tables,
        target_count=max(int(request.target_count), 1),
    )
    snapshot_key = _required_shared_snapshot_key(serving_tables)
    candidates = await load_v4_inferred_taxonomy_candidates(
        session,
        snapshot_key=snapshot_key,
        rule_digest=request.projection_rule.rule_digest,
        schema_name=_payload_schema(serving_tables),
        projection_manifest=request.projection_manifest,
    )
    _validate_v4_inferred_taxonomy_candidates(
        candidates,
        request.projection_rule,
    )
    if candidates.representation == "pattern_v1":
        return await _select_v4_pattern_taxonomy_expansion(
            session,
            serving_tables,
            code_rows=request.code_rows,
            args=request.args,
            snapshot_id=request.snapshot_id,
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            target_count=max(int(request.target_count), 1),
            descending=request.descending,
            projection_rule=request.projection_rule,
            candidates=candidates,
        )
    context = _v4_direct_context(serving_tables, request, candidates)
    if context.declared_occurrences == 0 or not context.candidate_npi_keys:
        return _ProviderExpansionSelection([], {}, {}, True)
    return await _v4_direct_selection(session, serving_tables, context)


_select_v4_inferred_taxonomy_provider_expansion = _select_v4_taxonomy_expansion


async def _strict_cost_provider_expansion_selection(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> _ProviderExpansionSelection | None:
    """Expand cost-ordered rates until the requested provider prefix is complete."""
    request = _ProviderExpansionRequest(**request_options)
    (
        code_rows,
        args,
        snapshot_id,
        source_trace_set_hash,
        network_names,
        target_count,
        descending,
    ) = (
        request.code_rows,
        request.args,
        request.snapshot_id,
        request.source_trace_set_hash,
        request.network_names,
        request.target_count,
        request.descending,
    )
    is_geo_filter_requested = (
        _has_location_filter(
            dict(args),
            include_npi=False,
        )
        or parse_min_address_sources(args) > 0
    )
    cache_key = (
        None
        if is_geo_filter_requested
        else _provider_expansion_selection_cache_key(
            serving_tables,
            code_rows=code_rows,
            args=args,
            snapshot_id=snapshot_id,
            source_trace_set_hash=source_trace_set_hash,
            network_names=network_names,
            target_count=target_count,
            descending=descending,
        )
    )
    if cache_key is not None:
        cached_selection = _provider_expansion_selection_from_cache(cache_key)
        if cached_selection is not None:
            return cached_selection
    declared_rate_count = (
        _declared_geo_rate_count(code_rows)
        if is_geo_filter_requested
        else sum(max(int(code_row.get("rate_count") or 0), 0) for code_row in code_rows)
    )
    if declared_rate_count <= 0:
        return _ProviderExpansionSelection([], {}, {}, True)
    is_provider_filter_requested = _is_ptg2_provider_filter_requested(dict(args))
    inferred_taxonomy_projection = _v4_inferred_taxonomy_projection_rule(
        serving_tables,
        args,
    )
    if inferred_taxonomy_projection is not None and not is_geo_filter_requested:
        projection_manifest, projection_rule = inferred_taxonomy_projection
        exact_inferred_selection = await _select_v4_taxonomy_expansion(
            session,
            serving_tables,
            code_rows=code_rows,
            args=args,
            snapshot_id=snapshot_id,
            source_trace_set_hash=source_trace_set_hash,
            network_names=network_names,
            target_count=target_count,
            descending=descending,
            projection_manifest=projection_manifest,
            projection_rule=projection_rule,
        )
        return _cache_provider_expansion_selection(
            cache_key,
            exact_inferred_selection,
        )
    if (
        bool(getattr(serving_tables, "uses_v4_graph", False))
        and not is_provider_filter_requested
        and not is_geo_filter_requested
    ):
        incremental_selection = await _select_v4_provider_expansion(
            session,
            serving_tables,
            _IncrementalProviderExpansionRequest(
                code_rows=code_rows,
                args=args,
                snapshot_id=snapshot_id,
                source_trace_set_hash=source_trace_set_hash,
                network_names=network_names,
                target_count=target_count,
                descending=descending,
                declared_rate_count=declared_rate_count,
            ),
        )
        if incremental_selection is not None:
            return _cache_provider_expansion_selection(
                cache_key,
                incremental_selection,
            )
        return None
    if is_geo_filter_requested:
        _v4_provider_expansion_request_caps(
            serving_tables,
            target_count=max(int(target_count), 1),
        )
    geo_budget = _geo_rate_selection_budget(serving_tables) if is_geo_filter_requested else None
    geo_forward_limits = _v4_geo_rate_forward_limits(serving_tables) if geo_budget is not None else None
    use_oversized_geo_scope = bool(
        geo_budget is not None
        and declared_rate_count > geo_budget.caps.maximum_rate_rows
        and serving_tables.provider_graph_v4_inferred_taxonomy_candidates is not None
    )
    oversized_geo_selection: _GeoRateSelection | None = None
    if use_oversized_geo_scope:
        oversized_geo_selection = await _select_oversized_geo_rate_scope(
            session,
            serving_tables,
            _GeoRateSelectionRequest(
                code_rows=code_rows,
                args=dict(args),
                network_names=network_names,
                target_count=max(geo_budget.caps.maximum_rate_rows - 1, 1),
                descending=descending,
                source_trace_set_hash=source_trace_set_hash,
            ),
            geo_budget,
        )
        if oversized_geo_selection is None:
            return None
    rate_window = min(
        declared_rate_count,
        max(PTG2_SERVING_BINARY_V3_PAGE_ROWS, max(int(target_count), 1)),
    )
    if geo_budget is not None:
        rate_window = min(
            declared_rate_count,
            geo_budget.caps.rate_page_rows if descending else 1,
        )
    rank_by_key: dict[_ProviderExpansionKey, int] = {}
    selected_npis: tuple[int, ...] = ()
    selected_provider_set_ids: tuple[str, ...] = ()
    is_exhausted = False
    serving_rows: list[dict[str, Any]] = []
    ranked_serving_rows: list[dict[str, Any]] = []
    filtered_npis_by_set: dict[str, tuple[int, ...]] = {}
    matched_location_rows_by_npi: dict[int, dict[str, Any]] = {}
    geo_rate_offset = 0
    geo_boundary_price_key: int | None = None
    is_geo_boundary_closed = False
    geo_batch_result_limit = max(int(target_count), 1)
    while True:
        if use_oversized_geo_scope:
            if oversized_geo_selection is None:
                raise PTG2ManifestArtifactError("PTG2 oversized geo provider selection is unavailable")
            if not oversized_geo_selection.exhausted:
                raise PTG2LocationScopeError(_GEO_PROVIDER_SCOPE_ERROR)
            serving_rows = list(oversized_geo_selection.row_data)
            if not serving_rows:
                is_exhausted = True
                break
            if geo_budget is None or geo_budget.reverse_geo_scope is None:
                raise PTG2ManifestArtifactError("PTG2 oversized geo provider selection lost its local scope")
            local_npis, is_local_scope_exhausted, _candidate_limit = geo_budget.reverse_geo_scope
            if not is_local_scope_exhausted:
                raise PTG2ManifestArtifactError("PTG2 oversized geo provider selection is not exact")
            provider_set_id_by_key = _v4_rate_scope_set_ids(
                serving_rows,
                None,
            )
            scoped_provider_set_ids_by_npi = {
                npi: tuple(
                    provider_set_id_by_key[provider_set_key]
                    for provider_set_key in (geo_budget.reverse_provider_set_keys_by_npi.get(npi, ()))
                    if provider_set_key in provider_set_id_by_key
                )
                for npi in local_npis
            }
            if set(geo_budget.reverse_provider_set_keys_by_npi) != set(local_npis):
                raise PTG2ManifestArtifactError("PTG2 oversized geo provider membership is incomplete")
            filtered_npis_by_set = {
                provider_set_id: tuple(
                    npi for npi in local_npis if provider_set_id in scoped_provider_set_ids_by_npi.get(npi, ())
                )
                for provider_set_id in provider_set_id_by_key.values()
            }
            if any(not provider_npis for provider_npis in filtered_npis_by_set.values()):
                raise PTG2ManifestArtifactError("PTG2 oversized geo rate lost its local provider membership")
            ranked_serving_rows.extend(serving_rows)
            rank_by_key, selected_npis, selected_provider_set_ids = await _rank_filtered_provider_expansion_prefix(
                session,
                serving_tables,
                _FilteredProviderExpansionRequest(
                    row_data=ranked_serving_rows,
                    args=args,
                    target_count=max(int(target_count), 1),
                    npis_by_set=filtered_npis_by_set,
                    geo_budget=geo_budget,
                    complete_price_key_boundary=not descending,
                    scan_to_exhaustion=descending,
                ),
            )
            is_exhausted = len(rank_by_key) < max(int(target_count), 1)
            if selected_npis:
                matched_npis_by_set = await _geo_matched_npis_by_set(
                    session,
                    serving_tables,
                    args,
                    {npi: scoped_provider_set_ids_by_npi[npi] for npi in selected_npis},
                    matched_location_rows_by_npi,
                )
                if matched_npis_by_set is None:
                    return None
            break
        if geo_budget is None:
            serving_rows = await _merge_manifest_code_variant_rows(
                session,
                serving_tables,
                code_rows=code_rows,
                provider_set_keys=None,
                source_trace_set_hash=source_trace_set_hash,
                network_names=network_names,
                limit=rate_window,
                offset=0,
                descending=descending,
            )
            if serving_rows is None:
                return None
            provider_set_ids = tuple(
                dict.fromkeys(
                    provider_set_id
                    for serving_row in serving_rows
                    if (provider_set_id := _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")))
                )
            )
            if is_provider_filter_requested:
                filtered_ranking = await _rank_filtered_provider_expansion_prefix(
                    session,
                    serving_tables,
                    _FilteredProviderExpansionRequest(
                        row_data=serving_rows,
                        args=args,
                        target_count=max(int(target_count), 1),
                        npis_by_set=filtered_npis_by_set,
                    ),
                )
                rank_by_key, selected_npis, selected_provider_set_ids = filtered_ranking
            else:
                npis_by_set = await _provider_npis_for_sets(
                    session,
                    serving_tables,
                    provider_set_ids,
                    limit_per_set=max(int(target_count), 1),
                )
                rank_by_key, selected_npis, selected_provider_set_ids = _rank_provider_expansion_prefix(
                    serving_rows,
                    npis_by_set,
                    target_count=max(int(target_count), 1),
                )
            is_exhausted = rate_window >= declared_rate_count or len(serving_rows) < rate_window
            if len(rank_by_key) >= target_count or is_exhausted:
                break
            next_window = _next_provider_expansion_rate_window(
                rate_window,
                target_count=target_count,
                distinct_count=len(rank_by_key),
                declared_rate_count=declared_rate_count,
            )
            if next_window <= rate_window:
                raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion did not make progress")
            rate_window = next_window
            continue
        if geo_forward_limits is None:
            raise PTG2ManifestArtifactError("PTG2 geo provider expansion lost its forward limits")
        page_limit = min(
            rate_window,
            _geo_rate_page_limit(
                geo_budget,
                declared_rate_count,
                geo_rate_offset,
            ),
        )
        geo_budget.claim_rate_page(page_limit)
        try:
            geo_page_rows = await _merge_manifest_code_variant_rows(
                session,
                serving_tables,
                code_rows=code_rows,
                provider_set_keys=None,
                source_trace_set_hash=source_trace_set_hash,
                network_names=network_names,
                limit=page_limit,
                offset=geo_rate_offset,
                descending=descending,
                scan_budget=geo_forward_limits.scan_budget,
            )
        except ForwardReadBudgetExceeded as exc:
            raise PTG2OnlineWorkBudgetExceeded("forward_scan") from exc
        if geo_page_rows is None:
            return None
        if len(geo_page_rows) != page_limit:
            raise PTG2ManifestArtifactError("PTG2 geo provider rate page is incomplete")
        serving_rows.extend(geo_page_rows)
        is_exhausted = geo_rate_offset + page_limit >= declared_rate_count
        page_start = 0
        while page_start < len(geo_page_rows):
            if (
                not descending
                and geo_boundary_price_key is not None
                and _manifest_response_row_order(geo_page_rows[page_start])[0] != geo_boundary_price_key
            ):
                is_geo_boundary_closed = True
                break
            batch_rows = _next_geo_provider_expansion_batch(
                geo_page_rows,
                page_start,
                geo_budget,
                maximum_possible_results=(
                    None if descending or geo_boundary_price_key is not None else geo_batch_result_limit
                ),
            )
            if not descending and geo_boundary_price_key is not None:
                batch_rows = list(
                    takewhile(
                        lambda rate_row: _manifest_response_row_order(rate_row)[0] == geo_boundary_price_key,
                        batch_rows,
                    )
                )
            if not batch_rows:
                is_geo_boundary_closed = True
                break
            if not await _is_geo_provider_expansion_batch_loaded(
                session,
                serving_tables,
                batch_rows,
                args,
                geo_budget,
                filtered_npis_by_set,
                matched_location_rows_by_npi,
            ):
                return None
            ranked_serving_rows.extend(batch_rows)
            page_start += len(batch_rows)
            filtered_ranking = await _rank_filtered_provider_expansion_prefix(
                session,
                serving_tables,
                _FilteredProviderExpansionRequest(
                    row_data=ranked_serving_rows,
                    args=args,
                    target_count=max(int(target_count), 1),
                    npis_by_set=filtered_npis_by_set,
                    geo_budget=geo_budget,
                    complete_price_key_boundary=not descending,
                    scan_to_exhaustion=descending,
                ),
            )
            rank_by_key, selected_npis, selected_provider_set_ids = filtered_ranking
            if not descending and geo_boundary_price_key is None and len(rank_by_key) >= target_count:
                boundary_rank = max(int(target_count), 1) - 1
                geo_boundary_price_key = next(
                    (
                        _manifest_response_row_order(serving_row)[0]
                        for serving_row in ranked_serving_rows
                        for npi in filtered_npis_by_set.get(
                            _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")) or "",
                            (),
                        )
                        if rank_by_key.get(
                            _provider_expansion_key(
                                serving_row,
                                npi=npi,
                            )
                        )
                        == boundary_rank
                    ),
                    None,
                )
                if geo_boundary_price_key is None:
                    raise PTG2ManifestArtifactError("PTG2 geo provider expansion lost its price boundary")
                rate_window = geo_budget.caps.rate_page_rows
            if (
                not descending
                and geo_boundary_price_key is not None
                and _manifest_response_row_order(ranked_serving_rows[-1])[0] != geo_boundary_price_key
            ):
                is_geo_boundary_closed = True
                break
            if not descending and geo_boundary_price_key is None:
                geo_batch_result_limit = min(
                    max(
                        geo_batch_result_limit * 2,
                        int(target_count) - len(rank_by_key),
                        1,
                    ),
                    geo_budget.maximum_candidate_members,
                )
        if descending:
            if is_exhausted:
                break
        elif is_exhausted or is_geo_boundary_closed:
            break
        geo_rate_offset += page_limit
        if not descending and geo_boundary_price_key is None:
            rate_window = min(
                geo_budget.caps.rate_page_rows,
                max(rate_window * 2, 1),
            )
        continue

    if geo_budget is not None:
        if selected_npis:
            completion_rows, provider_set_ids_by_npi = await _geo_provider_expansion_completion(
                session,
                serving_tables,
                _GeoProviderCompletionRequest(
                    code_rows=code_rows,
                    serving_rows=serving_rows,
                    selected_npis=selected_npis,
                    filtered_npis_by_set=filtered_npis_by_set,
                    source_trace_set_hash=source_trace_set_hash,
                    network_names=network_names,
                    descending=descending,
                    is_source_exhausted=(
                        oversized_geo_selection.exhausted
                        if use_oversized_geo_scope and oversized_geo_selection is not None
                        else len(serving_rows) == declared_rate_count
                    ),
                    budget=geo_budget,
                    forward_limits=geo_forward_limits,
                ),
            )
        else:
            completion_rows, provider_set_ids_by_npi = [], {}
    else:
        allowed_provider_set_keys: frozenset[int] | None = None
        if bool(getattr(serving_tables, "uses_v4_graph", False)) and selected_npis:
            code_scope_entries = await _shared_forward_entries_for_code_rows(
                session,
                serving_tables,
                code_rows,
            )
            allowed_provider_set_keys = frozenset(_incremental_code_scope_provider_set_keys(code_scope_entries))
            if not allowed_provider_set_keys:
                raise PTG2ManifestArtifactError("PTG2 V4 code scope is missing its provider sets")
        if allowed_provider_set_keys is None:
            provider_set_ids_by_npi = await _provider_set_ids_for_selected_npis(
                session,
                serving_tables,
                selected_npis,
            )
        else:
            provider_set_ids_by_npi = await _provider_set_ids_for_selected_npis(
                session,
                serving_tables,
                selected_npis,
                allowed_provider_set_keys=allowed_provider_set_keys,
            )
        completion_provider_set_ids = tuple(
            dict.fromkeys(
                provider_set_id for npi in selected_npis for provider_set_id in provider_set_ids_by_npi.get(npi, ())
            )
        )
        completion_provider_set_ids = tuple(dict.fromkeys((*completion_provider_set_ids, *selected_provider_set_ids)))
        provider_set_key_by_id = await _provider_set_keys_for_ids(
            session,
            serving_tables,
            completion_provider_set_ids,
        )
        if set(provider_set_key_by_id) != set(completion_provider_set_ids):
            raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion references an unknown provider set")
        completion_rows = await _merge_manifest_code_variant_rows(
            session,
            serving_tables,
            code_rows=code_rows,
            provider_set_keys=provider_set_key_by_id.values(),
            source_trace_set_hash=source_trace_set_hash,
            network_names=network_names,
            limit=None,
            offset=0,
            descending=descending,
        )
        if completion_rows is None:
            return None
    providers_by_set = await _selected_provider_rows_by_set(
        session,
        serving_tables,
        npis=selected_npis,
        provider_set_ids_by_npi=provider_set_ids_by_npi,
        args=args,
        snapshot_id=snapshot_id,
        matched_location_rows_by_npi=(matched_location_rows_by_npi if is_geo_filter_requested else None),
    )
    if providers_by_set is None:
        return None
    for provider_set_id in selected_provider_set_ids:
        providers_by_set.setdefault(provider_set_id, [])
    selection = _ProviderExpansionSelection(
        row_data=completion_rows,
        providers_by_set=providers_by_set,
        rank_by_key=rank_by_key,
        exhausted=(is_exhausted if geo_budget is not None else is_exhausted and len(rank_by_key) < target_count),
    )
    return _cache_provider_expansion_selection(cache_key, selection)


async def _procedure_details_for_rows(
    session,
    serving_rows: list[dict[str, Any]] | tuple[dict[str, Any], ...],
) -> dict[tuple[str, str], dict[str, Any]]:
    lookup_keys = sorted(
        key
        for key in {
            _catalog_key(
                serving_row.get("reported_code_system"),
                serving_row.get("reported_code"),
            )
            for serving_row in serving_rows
            if serving_row.get("reported_code_system") and serving_row.get("reported_code")
        }
        if key is not None
    )
    if not lookup_keys:
        return {}
    clauses: list[str] = []
    query_parameters_by_name: dict[str, Any] = {}
    for idx, (code_system, code) in enumerate(lookup_keys):
        clauses.append(f"(code_system = :code_system_{idx} AND code = :code_{idx})")
        query_parameters_by_name[f"code_system_{idx}"] = code_system
        query_parameters_by_name[f"code_{idx}"] = code
    catalog_relation = f"{PTG2_SCHEMA}.code_catalog"
    if getattr(session, "info", {}).get("api_reader_verified") is True:
        catalog_relation = qualified_relation_sql(PTG2_SCHEMA, "code_catalog")
    try:
        procedure_catalog_query = await _optional_ptg2_query(
            session,
            text(
                f"""
                SELECT code_system, code, display_name, short_description
                FROM {catalog_relation}
                WHERE {" OR ".join(clauses)}
                """
            ),
            query_parameters_by_name,
        )
    except ServiceUnavailable:
        raise
    except Exception:
        return {}
    return {
        (
            str(procedure_metadata.get("code_system") or ""),
            str(procedure_metadata.get("code") or ""),
        ): {
            "procedure_name": procedure_metadata.get("display_name"),
            "procedure_description": procedure_metadata.get("short_description")
            or procedure_metadata.get("display_name"),
        }
        for procedure_metadata in (_row_mapping(procedure_record) for procedure_record in procedure_catalog_query)
    }


async def _search_manifest_serving_table(
    session,
    snapshot_id: str,
    args: dict[str, Any],
    pagination,
    serving_tables: PTG2ServingTables,
    mode_value: str,
) -> dict[str, Any] | None:
    """Serve one strict shared V3 snapshot through sparse PostgreSQL reads."""

    _require_strict_shared_v3(serving_tables)
    requested_plan = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    requested_system = _normalize_code_system(args.get("code_system") or args.get("reported_code_system"))
    requested_code = (
        canonical_catalog_code(
            requested_system,
            args.get("code") or args.get("reported_code"),
        )
        if requested_system
        else str(args.get("code") or args.get("reported_code") or "").strip()
    )
    explicit_source_scope = bool(
        str(args.get("source_key") or "").strip() or str(args.get("snapshot_id") or "").strip()
    )
    if args.get("q") or not requested_code or (not requested_plan and not explicit_source_scope):
        return None

    unsupported_provider_filters = tuple(
        field for field in _UNSUPPORTED_PTG2_PROVIDER_FILTER_FIELDS if args.get(field) not in (None, "", "null")
    )
    if unsupported_provider_filters:
        raise PTG2ProviderFilterUnsupportedError(
            "Unsupported PTG2 provider filters: "
            + ", ".join(unsupported_provider_filters)
            + ". Use specialty, classification, taxonomy_code, or taxonomy_codes."
        )

    include_providers = _is_request_flag_enabled(
        args.get("include_providers"),
        default=True,
    )
    candidate_audit_npi = (
        _normalize_npi(args.get("npi")) if candidate_audit_access_from_args(args) is not None else None
    )
    requested_npi = _normalize_npi(args.get("npi"))
    has_geographic_filter = _has_location_filter(
        args,
        include_npi=False,
    )
    is_provider_filter_requested = _is_ptg2_provider_filter_requested(args)
    explicit_provider_filter_requested = bool(
        args.get("provider_sex_code") not in (None, "", "null")
        or args.get("taxonomy_code") not in (None, "", "null")
        or resolve_provider_specialty_filter(args).active
    )
    direct_npi_filter_requested = bool(
        requested_npi is not None and not has_geographic_filter and not is_provider_filter_requested
    )
    minimum_sources = parse_min_address_sources(args)
    direct_npi_filter_requested = direct_npi_filter_requested and not minimum_sources
    location_filter_requested = bool(
        has_geographic_filter or minimum_sources or (requested_npi is not None and not direct_npi_filter_requested)
    )
    price_filter_requested = any(
        args.get(field)
        for field in (
            "pos",
            "place_of_service",
            "service_code",
            "modifier",
            "modifiers",
            "billing_code_modifier",
            "rate",
            "negotiated_rate",
        )
    )
    args = normalize_address_source_order(args)
    requested_order = str(args.get("order_by") or "").strip().lower()
    requested_direction = str(args.get("order") or "asc").strip().lower()
    distance_order_fields = {"", "distance", "distance_miles"}
    location_requires_exhaustive = bool(
        location_filter_requested
        and (not include_providers or requested_order not in distance_order_fields or requested_direction == "desc")
    )
    uses_local_exhaustive_rate_scope = bool(
        requested_npi is None
        and location_requires_exhaustive
        and _uses_local_distance_rate_scope(
            serving_tables,
            args,
            {
                "require_exhaustive": location_requires_exhaustive,
                "require_provider_set_coverage": (location_requires_exhaustive and not include_providers),
            },
            None,
            None,
            _ptg2_manifest_location_match_limit() + 1,
        )
    )
    deferred_location_selection = bool(
        location_filter_requested and price_filter_requested and not uses_local_exhaustive_rate_scope
    )
    use_geo_rate_prefix_selection = _uses_geo_rate_prefix_selection(
        serving_tables,
        args,
        location_filter_requested=location_filter_requested,
        include_providers=include_providers,
        price_filter_requested=price_filter_requested,
        direct_npi_filter_requested=direct_npi_filter_requested,
    )
    effective_provider_order = requested_order or ("distance" if location_filter_requested else "total_allowed_amount")
    strict_cost_provider_expansion = bool(
        include_providers
        and not direct_npi_filter_requested
        and not price_filter_requested
        and effective_provider_order in _PTG2_COST_ORDER_FIELDS
        and (
            not location_filter_requested
            or (
                minimum_sources
                and not has_geographic_filter
                and bool(getattr(serving_tables, "uses_v4_graph", False))
                and serving_tables.provider_graph_v4_inferred_taxonomy_candidates is not None
            )
            or (
                requested_npi is None
                and bool(getattr(serving_tables, "uses_v4_graph", False))
                and isinstance(
                    serving_tables.provider_graph_v4_inferred_taxonomy_candidates,
                    Mapping,
                )
            )
        )
    )
    if (
        not include_providers
        and explicit_provider_filter_requested
        and requested_npi is None
        and not use_geo_rate_prefix_selection
    ):
        raise PTG2ProviderFilterScopeError(
            "Provider filters with include_providers=false require an NPI or supported cost-ordered geographic scope."
        )
    if direct_npi_filter_requested:
        rate_candidate_limit = (
            max(int(getattr(pagination, "offset", 0) or 0), 0) + max(int(getattr(pagination, "limit", 25) or 25), 1) + 1
        )
    else:
        rate_candidate_limit = _ptg2_manifest_rate_candidate_limit(
            args,
            pagination,
            expand_providers=include_providers,
            location_filter_requested=location_filter_requested,
        )
    # One NPI can participate in more serving rows than the provider-page size.
    # All matching rows must reach the merge so no price occurrence becomes
    # unreachable behind a pre-merge candidate cap.
    serving_row_limit = _ptg2_manifest_serving_row_limit(
        args,
        rate_candidate_limit,
        expand_providers=include_providers,
    )

    def no_match_response() -> dict[str, Any]:
        """Build the exact empty response for the current serving query."""
        return _shape_ptg2_manifest_response(
            {
                "items": [],
                "pagination": {
                    "total": 0,
                    "limit": pagination.limit,
                    "offset": pagination.offset,
                    "page": (pagination.offset // pagination.limit) + 1 if pagination.limit else 1,
                    "has_more": False,
                    "total_is_exact": True,
                    "total_lower_bound": 0,
                },
                "query": {
                    "plan_id": args.get("plan_id"),
                    "plan_external_id": args.get("plan_external_id"),
                    "plan_market_type": args.get("plan_market_type") or args.get("market_type") or None,
                    "source_key": args.get("source_key") or None,
                    "snapshot_id": snapshot_id,
                    "mode": mode_value,
                    "code": args.get("code") or None,
                    "code_system": args.get("code_system") or None,
                    "state": args.get("state") or None,
                    "city": args.get("city") or None,
                    "zip5": args.get("zip5") or None,
                    "lat": _request_value_or_none(args.get("lat")),
                    "long": _request_value_or_none(args.get("long")),
                    "radius_miles": _request_value_or_none(args.get("radius_miles")),
                    "npi": args.get("npi") or None,
                    "provider_sex_code": args.get("provider_sex_code") or None,
                    "source": "ptg2_db",
                    "serving_table": None,
                    "include_providers": include_providers,
                    "procedure_consolidation": "REPORTED_CODE",
                    "status": "no_match",
                },
            },
            args,
            database_evidence=serving_tables.database_evidence,
            storage_generation=str(serving_tables.storage_generation or ""),
        )

    async def load_code_rows() -> list[dict[str, Any]]:
        """Read and validate sealed metadata for the requested code."""
        from api.ptg2_code_scope import load_sealed_code_rows

        return await load_sealed_code_rows(session, serving_tables, args)

    uses_oversized_cost_ordered_geo_gate = _uses_oversized_cost_ordered_geo_gate(
        serving_tables,
        args,
        location_filter_requested=location_filter_requested,
        include_providers=include_providers,
        price_filter_requested=price_filter_requested,
        requested_npi=requested_npi,
        explicit_provider_filter_requested=explicit_provider_filter_requested,
    )
    code_rows: list[dict[str, Any]] | None = None
    if uses_oversized_cost_ordered_geo_gate:
        code_rows = await load_code_rows()
        if not code_rows:
            return None
        maximum_rate_rows = _v4_hot_prefix_limits(serving_tables).maximum_provider_expansion_rate_rows
        if _declared_geo_rate_count(code_rows) > maximum_rate_rows:
            raise PTG2LocationScopeError(
                "Cost-ordered geographic procedure search exceeds the sealed online rate-row limit.",
                allows_distance_retry=not explicit_provider_filter_requested,
            )

    location_providers_by_set: dict[str, list[dict[str, Any]]] = {}
    is_location_selection_exhausted = False
    location_candidate_count = 0
    provider_set_keys: list[int] | None = None
    explicit_npi_scope = await _version_three_explicit_npi_graph_scope(
        session,
        serving_tables,
        args,
    )
    if explicit_npi_scope is not None:
        if not explicit_npi_scope.provider_set_keys:
            return no_match_response()
        provider_set_keys = list(explicit_npi_scope.provider_set_keys)
    if (
        location_filter_requested
        and not deferred_location_selection
        and not use_geo_rate_prefix_selection
        and not strict_cost_provider_expansion
    ):
        location_matches = await _ptg2_manifest_location_provider_matches(
            session,
            serving_tables,
            args,
            candidate_limit=rate_candidate_limit,
            plan_id=requested_plan,
            snapshot_id=snapshot_id,
            source_key=serving_tables.source_key or args.get("source_key"),
            provider_set_keys=provider_set_keys,
            explicit_npi_scope=explicit_npi_scope,
            require_exhaustive=location_requires_exhaustive,
            require_provider_set_coverage=(location_requires_exhaustive and not include_providers),
        )
        if location_matches is None:
            return None
        provider_set_ids, location_providers_by_set = location_matches
        location_candidate_count = len(
            {
                int(provider["npi"])
                for providers in location_providers_by_set.values()
                for provider in providers
                if provider.get("npi") not in (None, "")
            }
        )
        is_location_selection_exhausted = (
            location_requires_exhaustive or location_candidate_count < rate_candidate_limit
        )
        if not provider_set_ids:
            return no_match_response()
        provider_set_key_by_id = await _provider_set_keys_for_ids(
            session,
            serving_tables,
            sorted(provider_set_ids),
        )
        if set(provider_set_key_by_id) != set(provider_set_ids):
            raise PTG2ManifestArtifactError("PTG2 shared graph references an unknown provider set")
        provider_set_keys = list(provider_set_key_by_id.values())
        if not provider_set_keys:
            return no_match_response()

    if code_rows is None:
        code_rows = await load_code_rows()
    if not code_rows:
        return None

    total: int | None = None
    if not location_filter_requested and not direct_npi_filter_requested:
        total = sum(int(code_row.get("rate_count") or 0) for code_row in code_rows)
        if total <= 0:
            return None

    network_names = serving_tables.network_names or []
    exact_provider_selection: _ProviderExpansionSelection | None = None
    exact_provider_materialization: _RankedProviderExpansionMaterialization | None = None
    geo_rate_selection: _GeoRateSelection | None = None
    if use_geo_rate_prefix_selection:
        try:
            geo_rate_selection = await _select_geo_filtered_rate_prefix(
                session,
                serving_tables,
                code_rows=code_rows,
                args=args,
                network_names=network_names,
                target_count=rate_candidate_limit,
                descending=_is_cost_order_descending(args),
            )
        except PTG2OnlineWorkBudgetExceeded as exc:
            if not location_filter_requested:
                raise
            raise PTG2LocationScopeError(
                "Cost-ordered geographic procedure search exceeds the sealed online work budget.",
                allows_distance_retry=not explicit_provider_filter_requested,
            ) from exc
        if geo_rate_selection is None:
            return None
        serving_rows = list(geo_rate_selection.row_data)
        is_location_selection_exhausted = geo_rate_selection.exhausted
    elif strict_cost_provider_expansion:
        try:
            exact_provider_selection = await _strict_cost_provider_expansion_selection(
                session,
                serving_tables,
                code_rows=code_rows,
                args=args,
                snapshot_id=snapshot_id,
                source_trace_set_hash=None,
                network_names=network_names,
                target_count=max(
                    int(pagination.offset) + int(pagination.limit) + 1,
                    1,
                ),
                descending=_is_cost_order_descending(args),
            )
        except PTG2OnlineWorkBudgetExceeded as exc:
            if not location_filter_requested:
                raise
            raise PTG2LocationScopeError(
                "Cost-ordered geographic procedure search exceeds the sealed online work budget.",
                allows_distance_retry=not explicit_provider_filter_requested,
            ) from exc
        if exact_provider_selection is None:
            return None
        exact_provider_materialization = _ranked_provider_expansion_materialization(exact_provider_selection)
        serving_rows = list(exact_provider_materialization.row_data)
        if location_filter_requested:
            is_location_selection_exhausted = exact_provider_selection.exhausted
    else:
        serving_rows = await _merge_manifest_code_variant_rows(
            session,
            serving_tables,
            code_rows=code_rows,
            provider_set_keys=provider_set_keys,
            source_trace_set_hash=None,
            network_names=network_names,
            limit=None if price_filter_requested else serving_row_limit,
            offset=(
                0
                if (
                    include_providers
                    or price_filter_requested
                    or location_filter_requested
                    or direct_npi_filter_requested
                )
                else int(pagination.offset)
            ),
            descending=_is_cost_order_descending(args),
        )
    if serving_rows is None:
        return None
    is_serving_row_selection_exhausted = (
        geo_rate_selection.exhausted
        if geo_rate_selection is not None
        else exact_provider_selection.exhausted
        if exact_provider_selection is not None
        else serving_row_limit is None or len(serving_rows) < int(serving_row_limit)
    )

    response_items: list[dict[str, Any]] = []
    if not serving_rows:
        return (
            no_match_response()
            if geo_rate_selection is not None
            or (
                exact_provider_selection is not None
                and location_filter_requested
                and exact_provider_selection.exhausted
            )
            else None
        )
    await _hydrate_provider_set_network_names(
        session,
        serving_tables,
        serving_rows,
    )
    source_provenance_by_key = (
        await _ptg2_source_provenance_for_rows(
            session,
            serving_tables,
            serving_rows,
            **(
                {"candidate_audit_access": candidate_audit_access_from_args(args)}
                if getattr(serving_tables, "physical_binding", None) is not None
                else {}
            ),
        )
        if _include_ptg2_sources(args)
        else {}
    )
    price_key_by_set_id = {
        _ptg2_manifest_id(serving_row.get("price_set_global_id_128")): int(serving_row.get("price_key"))
        for serving_row in serving_rows
        if serving_row.get("price_key") is not None and _ptg2_manifest_id(serving_row.get("price_set_global_id_128"))
    }
    prices_by_price_set = await _prices_for_price_sets(
        session,
        serving_tables,
        [_ptg2_manifest_id(serving_row.get("price_set_global_id_128")) for serving_row in serving_rows],
        price_key_by_set_id=price_key_by_set_id,
    )
    if price_filter_requested:
        prices_by_price_set = {
            price_set_id: _ptg2_manifest_filter_prices(prices, args)
            for price_set_id, prices in prices_by_price_set.items()
        }
        matching_price_set_ids = {price_set_id for price_set_id, prices in prices_by_price_set.items() if prices}
        serving_rows = [
            serving_row
            for serving_row in serving_rows
            if _ptg2_manifest_id(serving_row.get("price_set_global_id_128")) in matching_price_set_ids
        ]
        if not serving_rows:
            return no_match_response()
    if deferred_location_selection:
        filtered_provider_set_keys = {
            int(serving_row["_ptg_provider_set_key"])
            for serving_row in serving_rows
            if serving_row.get("_ptg_provider_set_key") is not None
        }
        if not filtered_provider_set_keys:
            raise PTG2ManifestArtifactError("PTG2 v3 price-filtered location rows are missing provider-set keys")
        location_matches = await _ptg2_manifest_location_provider_matches(
            session,
            serving_tables,
            args,
            candidate_limit=rate_candidate_limit,
            plan_id=requested_plan,
            snapshot_id=snapshot_id,
            source_key=serving_tables.source_key or args.get("source_key"),
            provider_set_keys=filtered_provider_set_keys,
            explicit_npi_scope=explicit_npi_scope,
            require_exhaustive=location_requires_exhaustive,
            require_provider_set_coverage=(location_requires_exhaustive and not include_providers),
        )
        if location_matches is None:
            return None
        provider_set_ids, location_providers_by_set = location_matches
        if not provider_set_ids:
            return no_match_response()
        location_candidate_count = len(
            {
                int(provider["npi"])
                for providers in location_providers_by_set.values()
                for provider in providers
                if provider.get("npi") not in (None, "")
            }
        )
        is_location_selection_exhausted = (
            location_requires_exhaustive or location_candidate_count < rate_candidate_limit
        )
        serving_rows = [
            serving_row
            for serving_row in serving_rows
            if _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")) in provider_set_ids
        ]
        if not serving_rows:
            raise PTG2ManifestArtifactError("PTG2 v3 location projection did not retain a matching serving row")
    retained_price_set_ids = {
        _ptg2_manifest_id(serving_row.get("price_set_global_id_128")) for serving_row in serving_rows
    }
    price_fields_by_price_set = {
        price_set_id: _price_response_fields(prices_by_price_set.get(price_set_id, []))
        for price_set_id in retained_price_set_ids
    }
    providers_by_set: dict[str, list[dict[str, Any]]] = {}
    should_materialize_providers = include_providers and exact_provider_materialization is None
    has_scoped_provider_materialization = (
        location_filter_requested
        or candidate_audit_npi is not None
        or (direct_npi_filter_requested and explicit_npi_scope is not None)
    )
    if should_materialize_providers and not has_scoped_provider_materialization:
        provider_set_ids = [
            _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")) for serving_row in serving_rows
        ]
        provider_rows_by_set = await _provider_rows_for_sets(
            session,
            serving_tables,
            provider_set_ids,
            limit_per_set=None,
            args={
                **args,
                "snapshot_id": snapshot_id,
                "source_key": serving_tables.source_key or args.get("source_key"),
            },
        )
        if provider_rows_by_set is None:
            return None
        providers_by_set = provider_rows_by_set
    if should_materialize_providers and location_filter_requested:
        providers_by_set = location_providers_by_set
    elif should_materialize_providers and candidate_audit_npi is not None:
        providers_by_set = _candidate_audit_provider_rows_by_set(
            candidate_npi=candidate_audit_npi,
            serving_rows=serving_rows,
        )
    elif should_materialize_providers and direct_npi_filter_requested and explicit_npi_scope is not None:
        exact_npi_provider_rows = await _exact_npi_provider_rows_by_set(
            session,
            serving_tables,
            npi=explicit_npi_scope.npi,
            serving_rows=serving_rows,
            args=args,
            snapshot_id=snapshot_id,
        )
        if exact_npi_provider_rows is None:
            return None
        providers_by_set = exact_npi_provider_rows
    billing_associations_by_set = await _billing_associations_for_exact_npi_request(
        session,
        serving_tables,
        include_providers=include_providers,
        explicit_npi_scope=explicit_npi_scope,
        serving_rows=serving_rows,
    )
    procedure_details = await _procedure_details_for_rows(
        session,
        serving_rows,
    )
    for serving_row in serving_rows:
        if (
            not include_providers
            and not price_filter_requested
            and not location_filter_requested
            and not direct_npi_filter_requested
            and len(response_items) >= int(pagination.limit)
        ):
            break
        reported_code = serving_row.get("reported_code")
        reported_system = serving_row.get("reported_code_system")
        provider_set_hash = _ptg2_manifest_id(serving_row.get("provider_set_global_id_128"))
        price_set_hash = _ptg2_manifest_id(serving_row.get("price_set_global_id_128"))
        rate_pack_hash = _ptg2_manifest_id(serving_row.get("serving_content_hash_128"))
        price_response_by_field = price_fields_by_price_set.get(
            price_set_hash,
            {"prices": [], "tic_prices": [], "price_summary": []},
        )
        procedure_detail = procedure_details.get(_catalog_key(reported_system, reported_code) or ("", ""), {})
        source_procedure_name = serving_row.get("source_procedure_name")
        source_procedure_description = serving_row.get("source_procedure_description")
        exact_source_fields = _exact_source_rate_fields(
            reported_code_system=reported_system,
            reported_code=reported_code,
            negotiation_arrangement=serving_row.get("negotiation_arrangement"),
            billing_code_type_version=serving_row.get("billing_code_type_version"),
            source_name=source_procedure_name,
            source_description=source_procedure_description,
            network_names=serving_row.get("network_names"),
            price_response_fields=price_response_by_field,
        )
        is_exact_source_mode = mode_value == PTG2_MODE_EXACT_SOURCE
        base_response_by_field = {
            "plan_id": serving_row.get("plan_id"),
            "plan_market_type": serving_row.get("plan_market_type"),
            "provider_ordinal": provider_set_hash,
            "provider_set_hash": provider_set_hash,
            "provider_set_hashes": [provider_set_hash] if provider_set_hash else [],
            "provider_name": "TiC provider set",
            "source_key": _logical_source_key(serving_tables, args),
            "source_artifact_key": int(serving_row["source_key"]),
            "snapshot_id": snapshot_id,
            "provider_count": serving_row.get("provider_count") or 0,
            "provider_set_count": 1 if provider_set_hash else 0,
            "procedure_code": reported_code,
            "hp_procedure_code": reported_code,
            **exact_source_fields,
            "procedure_name": (
                source_procedure_name
                if is_exact_source_mode
                else source_procedure_name or procedure_detail.get("procedure_name")
            ),
            "procedure_description": (
                source_procedure_description
                if is_exact_source_mode
                else source_procedure_description or procedure_detail.get("procedure_description")
            ),
            "catalog_procedure_name": procedure_detail.get("procedure_name"),
            "catalog_procedure_description": procedure_detail.get("procedure_description"),
            "service_code": reported_code,
            "service_code_system": reported_system or requested_system or "CPT",
            "billing_code": reported_code,
            "billing_code_type": reported_system,
            "price_set_hash": price_set_hash,
            "rate_pack_hash": rate_pack_hash,
            "_ptg_price_key": (int(serving_row["price_key"]) if serving_row.get("price_key") is not None else None),
            "source_trace": [],
            "confidence": {"network": "tic_rate_npi_tin", "location": "unknown"},
        }
        source_provenance = source_provenance_by_key.get(int(serving_row["source_key"]))
        if source_provenance is not None:
            base_response_by_field.update(_item_source_provenance(source_provenance))
        base_response_by_field["address_verification"] = _address_verification_payload(base_response_by_field, {}, {})
        _apply_address_display_policy(base_response_by_field, args)
        if not include_providers:
            response_items.append(base_response_by_field)
            continue
        provider_rows = (
            exact_provider_materialization.providers_for(serving_row)
            if exact_provider_materialization is not None
            else providers_by_set.get(
                _ptg2_manifest_id(serving_row.get("provider_set_global_id_128")),
                [],
            )
        )
        if not provider_rows and not location_filter_requested and not _is_ptg2_provider_filter_requested(args):
            response_item_by_field = dict(base_response_by_field)
            response_item_by_field["npi"] = None
            response_item_by_field["provider_expansion_status"] = "no_npi_members"
            response_items.append(response_item_by_field)
            continue
        for provider in provider_rows:
            response_item_by_field = dict(base_response_by_field)
            provider_fields = _request_local_provider_fields(provider)
            address_payload = provider_fields["address"]
            classifications = provider_fields["classifications"]
            specializations = provider_fields["specializations"]
            response_item_by_field.update(
                {
                    "provider_ordinal": provider.get("npi") or provider_set_hash,
                    "npi": provider.get("npi"),
                    "provider_name": provider.get("provider_name") or base_response_by_field["provider_name"],
                    "provider_sex_code": provider.get("provider_sex_code"),
                    "state": provider.get("state"),
                    "city": provider.get("city"),
                    "zip5": provider.get("zip5"),
                    "location_hash": provider.get("location_hash"),
                    "location_source": provider.get("location_source"),
                    "location_confidence_code": provider.get("location_confidence_code"),
                    "address": address_payload,
                    "taxonomy_codes": provider_fields["taxonomy_codes"],
                    "specialties": provider_fields["specialties"],
                    "primary_specialty": provider.get("primary_specialty"),
                    "classification": (classifications or [None])[0],
                    "classifications": classifications,
                    "specialization": provider.get("primary_specialization") or ((specializations or [None])[0]),
                    "primary_specialization": provider.get("primary_specialization"),
                    "specializations": specializations,
                    "distance_miles": provider.get("distance_miles"),
                    "zip_match_type": provider.get("zip_match_type"),
                    "anchor_zip5": provider.get("anchor_zip5"),
                    "zip_radius_miles": provider.get("zip_radius_miles"),
                }
            )
            _add_location_phone_fields(
                response_item_by_field,
                provider,
                address_payload,
            )
            _promote_address_provenance_fields(
                response_item_by_field,
                address_payload,
            )
            response_item_by_field["address_verification"] = _address_verification_payload(
                response_item_by_field,
                provider,
                address_payload,
            )
            _apply_address_display_policy(response_item_by_field, args)
            response_items.append(response_item_by_field)
    if not response_items:
        return None
    if include_providers:
        response_items = _merge_provider_rates_for_request(
            response_items,
            billing_associations_by_set,
        )
    if exact_provider_selection is not None:
        selected_items: list[dict[str, Any]] = []
        materialized_keys: set[_ProviderExpansionKey] = set()
        for response_item_by_field in response_items:
            item_key = _provider_expansion_key(
                response_item_by_field,
                npi=(
                    int(response_item_by_field["npi"]) if response_item_by_field.get("npi") not in (None, "") else None
                ),
            )
            rank = exact_provider_selection.rank_by_key.get(item_key)
            if rank is None:
                continue
            if not location_filter_requested:
                response_item_by_field["_ptg_provider_rank"] = rank
            selected_items.append(response_item_by_field)
            materialized_keys.add(item_key)
        if materialized_keys != set(exact_provider_selection.rank_by_key):
            raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion failed to materialize its selected page")
        response_items = selected_items
    response_items = _sort_ptg2_manifest_provider_items(
        response_items,
        args,
        location_filter_requested=location_filter_requested and include_providers,
    )
    total_items = len(response_items)
    requested_page_end = max(int(pagination.offset), 0) + max(
        int(pagination.limit),
        0,
    )
    membership_filter_requested = bool(location_filter_requested or direct_npi_filter_requested)
    membership_selection_exhausted = bool(direct_npi_filter_requested or is_location_selection_exhausted)
    if (
        membership_filter_requested
        and not (membership_selection_exhausted and is_serving_row_selection_exhausted)
        and total_items <= requested_page_end
    ):
        raise PTG2ManifestArtifactError("PTG2 provider traversal could not prove the requested page boundary")
    has_more_page_rows = False
    if include_providers or price_filter_requested or membership_filter_requested:
        start = max(int(pagination.offset), 0)
        end = start + max(int(pagination.limit), 0)
        response_items = response_items[start:end]
        has_more_page_rows = end < total_items
    elif total is not None:
        has_more_page_rows = (int(pagination.offset) + len(response_items)) < int(total)
    _hide_source_artifact_key_unless_requested(response_items, args)
    for response_item_by_field in response_items:
        response_item_by_field.pop("_ptg_price_key", None)
        response_item_by_field.pop("_ptg_provider_rank", None)
    return _shape_ptg2_manifest_response(
        {
            "items": response_items,
            "pagination": {
                "total": (
                    total_items
                    if include_providers or price_filter_requested or membership_filter_requested
                    else total
                    if total is not None
                    else int(pagination.offset) + len(response_items)
                ),
                **(
                    {
                        "total_is_exact": exact_provider_selection.exhausted,
                        "total_lower_bound": exact_provider_selection.total_lower_bound,
                    }
                    if exact_provider_selection is not None
                    else (
                        {
                            "total_is_exact": (membership_selection_exhausted and is_serving_row_selection_exhausted),
                            "total_lower_bound": total_items,
                        }
                        if membership_filter_requested
                        else (
                            {
                                "total_is_exact": True,
                                "total_lower_bound": total_items,
                            }
                            if include_providers or price_filter_requested
                            else {}
                        )
                    )
                ),
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": (pagination.offset // pagination.limit) + 1 if pagination.limit else 1,
                "has_more": has_more_page_rows,
            },
            "query": {
                "plan_id": args.get("plan_id"),
                "plan_external_id": args.get("plan_external_id"),
                "plan_market_type": args.get("plan_market_type") or args.get("market_type") or None,
                "source_key": args.get("source_key") or None,
                "snapshot_id": snapshot_id,
                "mode": mode_value,
                "code": args.get("code") or None,
                "code_system": args.get("code_system") or None,
                "state": args.get("state") or None,
                "city": args.get("city") or None,
                "zip5": args.get("zip5") or None,
                "lat": _request_value_or_none(args.get("lat")),
                "long": _request_value_or_none(args.get("long")),
                "radius_miles": _request_value_or_none(args.get("radius_miles")),
                "npi": args.get("npi") or None,
                "provider_sex_code": args.get("provider_sex_code") or None,
                "source": "ptg2_db",
                "serving_table": None,
                "include_providers": include_providers,
                "procedure_consolidation": "REPORTED_CODE",
            },
        },
        args,
        database_evidence=serving_tables.database_evidence,
        storage_generation=str(serving_tables.storage_generation or ""),
    )


async def _ptg2_source_provenance_for_rows(
    session: Any,
    serving_tables: PTG2ServingTables,
    serving_rows: Iterable[Mapping[str, Any]],
    *,
    candidate_audit_access: PTG2CandidateAuditAccess | None = None,
) -> dict[int, dict[str, Any]]:
    source_keys: set[int] = set()
    for serving_row in serving_rows:
        source_key = serving_row.get("source_artifact_key")
        if source_key is None:
            source_key = serving_row.get("source_key")
        if isinstance(source_key, bool) or source_key is None:
            raise PTG2ManifestArtifactError("PTG2 v3 serving row is missing exact source provenance")
        try:
            source_keys.add(int(source_key))
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 v3 serving row has an invalid source key") from exc
    read_options_by_name = (
        {"serving_tables": serving_tables, "candidate_audit_access": candidate_audit_access}
        if getattr(serving_tables, "physical_binding", None) is not None
        else {}
    )
    try:
        return await fetch_snapshot_source_provenance(
            session,
            schema_name=PTG2_SCHEMA,
            logical_snapshot_id=_required_logical_snapshot_id(serving_tables),
            source_keys=source_keys,
            expected_source_count=_required_source_count(serving_tables),
            **read_options_by_name,
        )
    except PTG2SharedBlockError as exc:
        raise PTG2ManifestArtifactError(str(exc)) from exc


def _logical_source_key(
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
) -> str | None:
    source_key = serving_tables.source_key or args.get("source_key")
    normalized = str(source_key or "").strip()
    return normalized or None


def _item_source_provenance(
    provenance: Mapping[str, Any],
) -> dict[str, Any]:
    source_key = provenance.get("source_key")
    if isinstance(source_key, bool) or source_key is None:
        raise PTG2ManifestArtifactError("PTG2 v3 source provenance is missing its dense artifact key")
    return {
        **{key: value for key, value in provenance.items() if key != "source_key"},
        "source_artifact_key": int(source_key),
    }


def _hide_source_artifact_key_unless_requested(
    items: Iterable[dict[str, Any]],
    args: Mapping[str, Any],
) -> None:
    if _include_ptg2_sources(dict(args)):
        return
    for item in items:
        item.pop("source_artifact_key", None)


def _row_price_response_fields(
    serving_row_by_field: Mapping[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    response_field_names = ("prices", "tic_prices", "price_summary")
    if all(field_name in serving_row_by_field for field_name in response_field_names):
        return {field_name: list(serving_row_by_field.get(field_name) or []) for field_name in response_field_names}
    return _price_response_fields(serving_row_by_field.get("prices") or [])


def _compact_provider_identity_fields(
    serving_row: Mapping[str, Any],
    args: Mapping[str, Any],
    address_payload: dict[str, Any],
    provider_set_hash: Any,
    specialties: list[Any],
    classifications: list[Any],
    specializations: list[Any],
) -> dict[str, Any]:
    """Shape provider identity, taxonomy, and address fields."""

    primary_specialty = serving_row.get("primary_specialty") or (specialties[0] if specialties else None)
    primary_specialization = serving_row.get("primary_specialization") or (
        specializations[0] if specializations else None
    )
    return {
        "npi": serving_row.get("npi") or args.get("npi"),
        "provider_ordinal": serving_row.get("provider_ordinal") or serving_row.get("npi") or provider_set_hash,
        "provider_name": serving_row.get("provider_name"),
        "plan_id": serving_row.get("plan_id"),
        "plan_market_type": serving_row.get("plan_market_type"),
        "state": serving_row.get("state"),
        "city": serving_row.get("city"),
        "zip5": serving_row.get("zip5"),
        "location_hash": serving_row.get("location_hash"),
        "location_source": serving_row.get("location_source"),
        "location_confidence_code": serving_row.get("location_confidence_code"),
        "address": address_payload,
        "taxonomy_codes": _coerce_json_payload(serving_row.get("taxonomy_codes"), []),
        "specialties": specialties,
        "primary_specialty": primary_specialty,
        "classification": classifications[0] if classifications else None,
        "classifications": classifications,
        "specialization": primary_specialization,
        "primary_specialization": primary_specialization,
        "specializations": specializations,
    }


def _compact_procedure_rate_fields(
    serving_row: Mapping[str, Any],
    provider_set_hash: Any,
    provider_set_hashes: list[Any],
) -> dict[str, Any]:
    """Shape procedure identity and negotiated-rate reference fields."""

    billing_code = serving_row.get("billing_code") or serving_row.get("reported_code")
    billing_system = serving_row.get("billing_code_type") or serving_row.get("reported_code_system")
    return {
        "procedure_code": serving_row.get("procedure_code"),
        "hp_procedure_code": serving_row.get("procedure_code"),
        "procedure_name": (
            serving_row.get("procedure_name")
            if "procedure_name" in serving_row
            else serving_row.get("procedure_display_name")
        ),
        "procedure_description": serving_row.get("procedure_description"),
        "billing_code_type_version": serving_row.get("billing_code_type_version"),
        "source_procedure_name": serving_row.get("source_procedure_name"),
        "source_procedure_description": serving_row.get("source_procedure_description"),
        "catalog_procedure_name": serving_row.get("catalog_procedure_name"),
        "catalog_procedure_description": serving_row.get("catalog_procedure_description"),
        "service_code": billing_code,
        "service_code_system": billing_system,
        "reported_code": serving_row.get("reported_code"),
        "reported_code_system": serving_row.get("reported_code_system"),
        "negotiation_arrangement": serving_row.get("negotiation_arrangement"),
        "billing_code": billing_code,
        "billing_code_type": billing_system,
        "provider_set_hash": provider_set_hash,
        "provider_set_hashes": provider_set_hashes or ([provider_set_hash] if provider_set_hash else []),
        "provider_count": serving_row.get("provider_count"),
        "provider_set_count": serving_row.get("provider_set_count"),
        "price_set_hash": serving_row.get("price_set_hash"),
        "rate_pack_hash": serving_row.get("rate_pack_hash") or serving_row.get("serving_rate_id"),
    }


def _compact_source_fields(
    serving_row: Mapping[str, Any],
    args: Mapping[str, Any],
) -> dict[str, Any]:
    """Shape source provenance and request snapshot fields."""

    return {
        "source_key": serving_row.get("source_key") or args.get("source_key"),
        "source_artifact_key": serving_row.get("source_artifact_key"),
        "source_type": serving_row.get("source_type"),
        "identity_kind": serving_row.get("identity_kind"),
        "identity_sha256": serving_row.get("identity_sha256"),
        "raw_container_sha256": serving_row.get("raw_container_sha256"),
        "logical_json_sha256": serving_row.get("logical_json_sha256"),
        "logical_hash_deferred": serving_row.get("logical_hash_deferred"),
        "source_trace_set_hash": serving_row.get("source_trace_set_hash"),
        "snapshot_id": serving_row.get("snapshot_id") or args.get("snapshot_id"),
        "network_names": _coerce_str_list_payload(serving_row.get("network_names")),
        "source_trace": _coerce_json_payload(
            _first_payload_value(
                serving_row.get("hydrated_source_trace"),
                serving_row.get("source_trace"),
            ),
            [],
        ),
        "confidence": serving_row.get("confidence") or {"network": "tic_rate_npi_tin"},
    }


def _apply_compact_location_fields(
    provider_item_by_field: dict[str, Any],
    serving_row_by_field: dict[str, Any],
    address_payload: dict[str, Any],
    args: dict[str, Any],
) -> None:
    """Attach optional geography, phones, and address verification."""

    for field_name in (
        "distance_miles",
        "zip_match_type",
        "anchor_zip5",
        "zip_radius_miles",
    ):
        field_value = serving_row_by_field.get(field_name)
        if field_value is not None:
            provider_item_by_field[field_name] = field_value
    _add_location_phone_fields(
        provider_item_by_field,
        serving_row_by_field,
        address_payload,
    )
    _promote_address_provenance_fields(provider_item_by_field, address_payload)
    provider_item_by_field["address_verification"] = _address_verification_payload(
        provider_item_by_field,
        serving_row_by_field,
        address_payload,
    )
    _apply_address_display_policy(provider_item_by_field, args)


def _finalize_compact_item(
    provider_item_by_field: dict[str, Any],
    args: Mapping[str, Any],
) -> dict[str, Any]:
    """Remove nulls while retaining explicit exact-source fields."""

    compact_item_by_field = {
        field_name: field_value for field_name, field_value in provider_item_by_field.items() if field_value is not None
    }
    if normalize_ptg2_mode(args.get("mode")) == "exact_source":
        for field_name in (
            "billing_code_type_version",
            "procedure_name",
            "procedure_description",
        ):
            compact_item_by_field[field_name] = provider_item_by_field[field_name]
    return compact_item_by_field


def _compact_item_from_row(
    serving_row_by_field: dict[str, Any],
    args: dict[str, Any],
) -> dict[str, Any]:
    """Shape one compact database row into the public provider payload."""

    price_response_by_field = _row_price_response_fields(serving_row_by_field)
    provider_set_hashes = _coerce_json_payload(
        serving_row_by_field.get("provider_set_hashes"),
        [],
    )
    provider_set_hash = serving_row_by_field.get("provider_set_hash") or (
        provider_set_hashes[0] if provider_set_hashes else None
    )
    specialties = _coerce_json_payload(
        serving_row_by_field.get("specialties"),
        [],
    )
    specializations = _coerce_json_payload(
        serving_row_by_field.get("specializations"),
        [],
    )
    classifications = _coerce_json_payload(
        serving_row_by_field.get("classifications"),
        [],
    )
    address_payload = _coerce_json_payload(
        serving_row_by_field.get("address_payload"),
        {},
    )
    if isinstance(address_payload, dict):
        _sanitize_address_contact_payload(address_payload)
    provider_item_by_field = {
        **_compact_provider_identity_fields(
            serving_row_by_field,
            args,
            address_payload,
            provider_set_hash,
            specialties,
            classifications,
            specializations,
        ),
        **_compact_procedure_rate_fields(
            serving_row_by_field,
            provider_set_hash,
            provider_set_hashes,
        ),
        **_compact_source_fields(serving_row_by_field, args),
        **price_response_by_field,
    }
    _apply_compact_location_fields(
        provider_item_by_field,
        serving_row_by_field,
        address_payload,
        args,
    )
    return _finalize_compact_item(provider_item_by_field, args)


async def search_ptg2_serving_table(
    session,
    snapshot_id: str,
    args: dict[str, Any],
    pagination,
    *,
    serving_tables: PTG2ServingTables | None = None,
) -> dict[str, Any] | None:
    """Serve a published snapshot through the strict shared V3 architecture."""

    mode_value = normalize_ptg2_mode(args.get("mode"))
    tables = await read_serving_tables(
        session,
        snapshot_id,
        serving_tables=serving_tables,
        candidate_audit_access=candidate_audit_access_from_args(args),
    )
    _require_strict_shared_v3(tables)
    resolved_args_by_name = dict(args)
    if tables.source_key and not resolved_args_by_name.get("source_key"):
        resolved_args_by_name["source_key"] = tables.source_key
    scope = v4_graph_request_scope if tables.uses_v4_graph else nullcontext
    with scope():
        return await _search_manifest_serving_table(
            session,
            snapshot_id,
            resolved_args_by_name,
            pagination,
            tables,
            mode_value,
        )


@dataclass(frozen=True)
class _ProviderProcedureRequest:
    """Raw public inputs for one provider reverse-index search."""

    npi: int
    args: dict[str, Any]
    pagination: Any
    snapshot_id: str
    serving_tables: PTG2ServingTables


@dataclass(frozen=True)
class _ProviderProcedureSearch:
    """Normalized exact search inputs after code and price resolution."""

    request: _ProviderProcedureRequest
    provider_set_ids: tuple[str, ...]
    requested_plan: str
    code_value: str
    q_text: str
    market_type: str
    code_context: Any
    price_filter_values_by_field: dict[str, Any]
    has_price_filter: bool
    requested_limit: int
    requested_offset: int
    sentinel_limit: int


@dataclass(frozen=True)
class _ProviderProcedureRows:
    """Exact reverse rows and pagination evidence before response shaping."""

    serving_rows: list[dict[str, Any]]
    prices_by_price_set: Mapping[str | None, Any]
    exact_total: int | None
    observed_total_lower_bound: int


@dataclass(frozen=True)
class _ProviderProcedureItemContext:
    """Request-scoped enrichment used to shape selected procedure rows."""

    source_provenance_by_key: Mapping[int, Any]
    procedure_details: Mapping[tuple[str, str], dict[str, Any]]
    provider_context: Mapping[str, Any]
    item_args_by_name: dict[str, Any]


@dataclass(frozen=True)
class _ProviderProcedurePage:
    """One bounded response page with exact or lower-bound totals."""

    response_items: list[dict[str, Any]]
    total: int
    has_more: bool
    is_total_exact: bool
    total_lower_bound: int


async def _provider_procedure_search(
    session,
    request: _ProviderProcedureRequest,
    provider_set_ids: tuple[str, ...],
) -> _ProviderProcedureSearch:
    """Normalize one provider procedure request without reading rate rows."""

    args = request.args
    requested_plan = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    code_value = str(args.get("code") or args.get("reported_code") or "").strip()
    q_text = str(args.get("q") or args.get("service_name") or "").strip().lower()
    market_type = str(args.get("plan_market_type") or "").strip().lower()
    code_context = await _resolve_ptg2_code_search_context(
        session,
        code=code_value,
        code_system=args.get("code_system"),
    )
    price_filter_params_by_name: dict[str, Any] = {}
    price_filter_values_by_field = _price_filter_clauses(
        args,
        price_filter_params_by_name,
    )[1]
    requested_limit = max(
        int(getattr(request.pagination, "limit", 25) or 25),
        1,
    )
    requested_offset = max(
        int(getattr(request.pagination, "offset", 0) or 0),
        0,
    )
    return _ProviderProcedureSearch(
        request=request,
        provider_set_ids=provider_set_ids,
        requested_plan=requested_plan,
        code_value=code_value,
        q_text=q_text,
        market_type=market_type,
        code_context=code_context,
        price_filter_values_by_field=price_filter_values_by_field,
        has_price_filter=bool(price_filter_values_by_field),
        requested_limit=requested_limit,
        requested_offset=requested_offset,
        sentinel_limit=requested_limit + 1,
    )


def _provider_procedure_reverse_query(
    search: _ProviderProcedureSearch,
) -> _VersionThreeReverseQuery:
    """Bind normalized inputs to one exact bounded reverse query."""

    request = search.request
    return _VersionThreeReverseQuery(
        provider_set_ids=search.provider_set_ids,
        requested_plan=search.requested_plan,
        code_value=search.code_value,
        code_system=request.args.get("code_system"),
        q_text=search.q_text,
        code_context=search.code_context,
        source_trace_set_hash=None,
        network_names=request.serving_tables.network_names or [],
        limit=None if search.has_price_filter else search.sentinel_limit,
        offset=0 if search.has_price_filter else search.requested_offset,
        apply_window=not search.has_price_filter,
        plan_market_type=search.market_type,
    )


async def _unfiltered_provider_procedure_rows(
    session,
    search: _ProviderProcedureSearch,
    reverse_query: _VersionThreeReverseQuery,
) -> _ProviderProcedureRows:
    """Read one sentinel page and hydrate its selected dense price sets."""

    reverse_selection = await _version_three_reverse_selection(
        session,
        search.request.serving_tables,
        reverse_query,
    )
    serving_rows = list(reverse_selection.rows)
    price_key_by_set_id = {
        _ptg2_manifest_id(serving_row.get("price_set_global_id_128")): int(serving_row.get("price_key"))
        for serving_row in serving_rows
        if serving_row.get("price_key") is not None and _ptg2_manifest_id(serving_row.get("price_set_global_id_128"))
    }
    prices_by_price_set = await _prices_for_price_sets(
        session,
        search.request.serving_tables,
        [_ptg2_manifest_id(serving_row.get("price_set_global_id_128")) for serving_row in serving_rows],
        price_key_by_set_id=price_key_by_set_id,
    )
    return _ProviderProcedureRows(
        serving_rows=serving_rows,
        prices_by_price_set=prices_by_price_set,
        exact_total=reverse_selection.total_row_count,
        observed_total_lower_bound=(search.requested_offset + len(serving_rows)),
    )


async def _provider_procedure_rows(
    session,
    search: _ProviderProcedureSearch,
) -> _ProviderProcedureRows:
    """Select filtered or sentinel reverse rows with equivalent totals."""

    reverse_query = _provider_procedure_reverse_query(search)
    if not search.has_price_filter:
        return await _unfiltered_provider_procedure_rows(
            session,
            search,
            reverse_query,
        )
    filtered_selection = await _version_three_filtered_reverse_selection(
        session,
        search.request.serving_tables,
        reverse_query,
        search.request.args,
        offset=search.requested_offset,
        limit=search.sentinel_limit,
    )
    return _ProviderProcedureRows(
        serving_rows=list(filtered_selection.rows),
        prices_by_price_set=dict(filtered_selection.prices_by_price_set),
        exact_total=filtered_selection.total_row_count,
        observed_total_lower_bound=filtered_selection.matched_rows_seen,
    )


async def _provider_procedure_item_context(
    session,
    search: _ProviderProcedureSearch,
    procedure_rows: _ProviderProcedureRows,
) -> _ProviderProcedureItemContext:
    """Load source, procedure, and provider enrichment for selected rows."""

    request = search.request
    await _hydrate_provider_set_network_names(
        session,
        request.serving_tables,
        procedure_rows.serving_rows,
    )
    source_provenance_by_key = (
        await _ptg2_source_provenance_for_rows(
            session,
            request.serving_tables,
            procedure_rows.serving_rows,
            **(
                {"candidate_audit_access": candidate_audit_access_from_args(request.args)}
                if getattr(request.serving_tables, "physical_binding", None) is not None
                else {}
            ),
        )
        if _include_ptg2_sources(request.args)
        else {}
    )
    procedure_details = await _procedure_details_for_rows(
        session,
        procedure_rows.serving_rows,
    )
    provider_context_rows = await _enriched_provider_rows_for_npis(
        session,
        npis=[request.npi],
        limit=1,
        plan_id=search.requested_plan or None,
        snapshot_id=request.snapshot_id,
        source_key=request.args.get("source_key") or None,
        **(
            {"min_address_sources": parse_min_address_sources(request.args)}
            if parse_min_address_sources(request.args)
            else {}
        ),
    )
    return _ProviderProcedureItemContext(
        source_provenance_by_key=source_provenance_by_key,
        procedure_details=procedure_details,
        provider_context=(provider_context_rows[0] if provider_context_rows else {"npi": request.npi}),
        item_args_by_name={
            **request.args,
            "snapshot_id": request.snapshot_id,
            "source_key": _logical_source_key(
                request.serving_tables,
                request.args,
            ),
        },
    )


def _provider_procedure_item(
    search: _ProviderProcedureSearch,
    procedure_rows: _ProviderProcedureRows,
    item_context: _ProviderProcedureItemContext,
    serving_row: Mapping[str, Any],
) -> dict[str, Any]:
    """Shape one exact provider procedure occurrence."""

    price_set_id = _ptg2_manifest_id(serving_row.get("price_set_global_id_128"))
    catalog_key = _catalog_key(
        serving_row.get("reported_code_system"),
        serving_row.get("reported_code"),
    ) or ("", "")
    source_provenance = item_context.source_provenance_by_key.get(int(serving_row["source_key"]))
    serving_row_with_trace_by_field = {
        **serving_row,
        **(
            _item_source_provenance(source_provenance)
            if source_provenance is not None
            else {"source_artifact_key": int(serving_row["source_key"])}
        ),
    }
    return _ptg2_manifest_provider_procedure_item(
        npi=search.request.npi,
        serving_data=serving_row_with_trace_by_field,
        prices=procedure_rows.prices_by_price_set.get(price_set_id, []),
        procedure_detail=item_context.procedure_details.get(catalog_key, {}),
        provider_context=item_context.provider_context,
        args=item_context.item_args_by_name,
    )


def _provider_procedure_page(
    search: _ProviderProcedureSearch,
    procedure_rows: _ProviderProcedureRows,
    response_items: list[dict[str, Any]],
) -> _ProviderProcedurePage:
    """Apply the sentinel page and retain exact or lower-bound totals."""

    has_more = len(response_items) > search.requested_limit
    response_items = response_items[: search.requested_limit]
    is_total_exact = procedure_rows.exact_total is not None
    total_lower_bound = (
        int(procedure_rows.exact_total)
        if is_total_exact
        else max(
            procedure_rows.observed_total_lower_bound,
            search.requested_offset + len(response_items),
        )
    )
    _hide_source_artifact_key_unless_requested(
        response_items,
        search.request.args,
    )
    return _ProviderProcedurePage(
        response_items=response_items,
        total=(int(procedure_rows.exact_total) if is_total_exact else total_lower_bound),
        has_more=has_more,
        is_total_exact=is_total_exact,
        total_lower_bound=total_lower_bound,
    )


def _provider_procedure_query_fields(
    request: _ProviderProcedureRequest,
    search: _ProviderProcedureSearch | None,
    *,
    status: str | None,
) -> dict[str, Any]:
    """Return the compatible public query echo for one reverse search."""

    args = request.args
    query_fields_by_name = {
        "npi": request.npi,
        "plan_id": args.get("plan_id") or None,
        "plan_external_id": args.get("plan_external_id") or None,
        "plan_market_type": (
            search.market_type if search is not None else str(args.get("plan_market_type") or "").strip().lower()
        )
        or None,
        "source_key": args.get("source_key") or None,
        "snapshot_id": request.snapshot_id,
        "mode": normalize_ptg2_mode(args.get("mode")),
        "code": (search.code_value if search is not None else args.get("code") or args.get("reported_code")) or None,
        "code_system": args.get("code_system") or None,
        "q": (search.q_text if search is not None else args.get("q") or args.get("service_name")) or None,
        "source": "ptg2_db",
        "serving_table": None,
        "provider_reverse_index": True,
        "status": status,
    }
    if search is not None:
        query_fields_by_name["price_filter"] = search.price_filter_values_by_field or None
        query_fields_by_name.update(_ptg2_code_query_fields(search.code_context, args))
    return query_fields_by_name


def _shape_provider_procedure_response(
    request: _ProviderProcedureRequest,
    page: _ProviderProcedurePage,
    search: _ProviderProcedureSearch | None,
) -> dict[str, Any]:
    """Shape one compatible provider-procedure response envelope."""

    pagination = request.pagination
    return _shape_ptg2_response(
        {
            "items": page.response_items,
            "pagination": {
                "total": page.total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": ((pagination.offset // pagination.limit) + 1 if pagination.limit else 1),
                "has_more": page.has_more,
                "total_is_exact": page.is_total_exact,
                "total_lower_bound": page.total_lower_bound,
            },
            "query": _provider_procedure_query_fields(
                request,
                search,
                status=None if page.total else "no_match",
            ),
        },
        request.args,
    )


async def _search_ptg2_manifest_provider_procedures(
    session,
    npi: int,
    args: dict[str, Any],
    pagination,
    *,
    snapshot_id: str,
    serving_tables: PTG2ServingTables,
) -> dict[str, Any] | None:
    """Search strict shared V3 procedures and prices for one provider NPI."""

    request = _ProviderProcedureRequest(
        npi=npi,
        args=args,
        pagination=pagination,
        snapshot_id=snapshot_id,
        serving_tables=serving_tables,
    )
    _require_strict_shared_v3(request.serving_tables)
    provider_set_ids = await _provider_sets_for_npi(session, request.serving_tables, request.npi)
    if not provider_set_ids:
        return _shape_provider_procedure_response(
            request,
            _ProviderProcedurePage(
                response_items=[],
                total=0,
                has_more=False,
                is_total_exact=True,
                total_lower_bound=0,
            ),
            None,
        )
    search = await _provider_procedure_search(session, request, tuple(provider_set_ids))
    procedure_rows = await _provider_procedure_rows(session, search)
    item_context = await _provider_procedure_item_context(session, search, procedure_rows)
    response_items = [
        _provider_procedure_item(
            search,
            procedure_rows,
            item_context,
            serving_row,
        )
        for serving_row in procedure_rows.serving_rows
    ]
    return _shape_provider_procedure_response(
        request,
        _provider_procedure_page(search, procedure_rows, response_items),
        search,
    )


async def _search_ptg2_provider_procedures_snapshot(
    session,
    npi: int,
    args: dict[str, Any],
    pagination,
    *,
    snapshot_id: str,
    serving_tables: PTG2ServingTables | None = None,
) -> dict[str, Any] | None:
    """Search one explicitly selected snapshot for a provider's procedures."""
    serving_tables = await read_serving_tables(
        session,
        snapshot_id,
        serving_tables=serving_tables,
        candidate_audit_access=candidate_audit_access_from_args(args),
    )
    _require_strict_shared_v3(serving_tables)
    resolved_args_by_name = dict(args)
    if serving_tables.source_key and not resolved_args_by_name.get("source_key"):
        resolved_args_by_name["source_key"] = serving_tables.source_key
    scope = v4_graph_request_scope if serving_tables.uses_v4_graph else nullcontext
    with scope():
        return await _search_ptg2_manifest_provider_procedures(
            session,
            npi,
            resolved_args_by_name,
            pagination,
            snapshot_id=snapshot_id,
            serving_tables=serving_tables,
        )


def _provider_procedure_sort_key(item: Mapping[str, Any]) -> tuple[Any, ...]:
    """Order a merged reverse lookup consistently with single-snapshot readers."""
    return (
        str(item.get("reported_code_system") or item.get("billing_code_type") or ""),
        str(item.get("reported_code") or item.get("billing_code") or ""),
        -int(item.get("provider_count") or 0),
        str(item.get("provider_set_hash") or ""),
        str(item.get("price_set_hash") or ""),
        str(item.get("network") or ""),
    )


def _ptg2_multi_network_concurrency() -> int:
    try:
        configured = int(
            os.getenv(
                _PTG2_MULTI_NETWORK_CONCURRENCY_ENV,
                _PTG2_MULTI_NETWORK_CONCURRENCY_DEFAULT,
            )
        )
    except TypeError, ValueError:
        configured = _PTG2_MULTI_NETWORK_CONCURRENCY_DEFAULT
    return max(1, min(configured, 32))


async def _gather_ptg2_network_reads(
    network_snapshots: list[tuple[str, str]],
    network_reader: Callable[[str, str], Awaitable[Any]],
) -> list[Any]:
    """Run immutable network reads concurrently without sharing a DB session."""
    semaphore = asyncio.Semaphore(_ptg2_multi_network_concurrency())

    async def run_bounded(source_key: str, snapshot_id: str):
        """Run one reader after obtaining a bounded concurrency slot."""
        async with semaphore:
            return await network_reader(source_key, snapshot_id)

    return list(
        await asyncio.gather(*(run_bounded(source_key, snapshot_id) for source_key, snapshot_id in network_snapshots))
    )


async def _search_provider_procedures_network(
    source_key: str,
    snapshot_id: str,
    npi: int,
    args: dict[str, Any],
    pagination,
    *,
    serving_tables: PTG2ServingTables | None = None,
    session=None,
) -> tuple[str, str, dict[str, Any] | None]:
    if session is not None:
        response = await _search_ptg2_provider_procedures_snapshot(
            session, npi, args, pagination, snapshot_id=snapshot_id, serving_tables=serving_tables
        )
        return source_key, snapshot_id, response
    async with sa_db.reader_session(independent=True) as network_session:
        response = await _search_ptg2_provider_procedures_snapshot(
            network_session,
            npi,
            args,
            pagination,
            snapshot_id=snapshot_id,
            serving_tables=serving_tables,
        )
    return source_key, snapshot_id, response


def _multi_provider_procedure_page(
    combined_items: list[dict[str, Any]],
    *,
    total_lower_bound: int,
    is_total_exact: bool,
    pagination: Any,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    combined_items.sort(key=_provider_procedure_sort_key)
    start = max(int(pagination.offset), 0)
    end = start + max(int(pagination.limit), 0)
    page_items = combined_items[start:end]
    has_more = len(combined_items) > end
    total_lower_bound = max(
        total_lower_bound,
        start + len(page_items) + int(has_more),
    )
    return page_items, {
        "total": total_lower_bound,
        "limit": pagination.limit,
        "offset": pagination.offset,
        "page": (pagination.offset // pagination.limit) + 1 if pagination.limit else 1,
        "has_more": has_more,
        "total_is_exact": is_total_exact,
        "total_lower_bound": total_lower_bound,
    }


def _shape_multi_provider_procedure_response(
    network_responses: list[tuple[str, str, dict[str, Any] | None]],
    network_snapshots: list[tuple[str, str]],
    args: dict[str, Any],
    pagination,
) -> dict[str, Any] | None:
    """Merge per-network procedure responses into one paginated API response."""
    combined_items: list[dict[str, Any]] = []
    matched_networks: list[dict[str, str]] = []
    total_lower_bound = 0
    is_combined_total_exact = True
    base_query_by_field: dict[str, Any] | None = None
    for source_key, snapshot_id, network_response_by_field in network_responses:
        if not network_response_by_field:
            continue
        if base_query_by_field is None:
            base_query_by_field = dict(network_response_by_field.get("query") or {})
        network_pagination = network_response_by_field.get("pagination") or {}
        total_lower_bound += int(
            network_pagination.get("total_lower_bound")
            if network_pagination.get("total_lower_bound") is not None
            else network_pagination.get("total") or 0
        )
        is_combined_total_exact = is_combined_total_exact and network_pagination.get("total_is_exact") is True
        network_items = network_response_by_field.get("items") or []
        if network_items:
            matched_networks.append({"source_key": source_key, "snapshot_id": snapshot_id})
        for network_procedure in network_items:
            tagged_procedure_by_field = dict(network_procedure)
            tagged_procedure_by_field.setdefault("network", source_key)
            combined_items.append(tagged_procedure_by_field)
    if base_query_by_field is None:
        return None
    page_items, pagination_by_field = _multi_provider_procedure_page(
        combined_items,
        total_lower_bound=total_lower_bound,
        is_total_exact=is_combined_total_exact,
        pagination=pagination,
    )
    base_query_by_field.update(
        source_key=None,
        snapshot_id=None,
        snapshots=[snapshot_id for _, snapshot_id in network_snapshots],
        networks=matched_networks,
        combined=True,
    )
    return _shape_ptg2_response(
        {
            "items": page_items,
            "pagination": pagination_by_field,
            "query": base_query_by_field,
        },
        args,
    )


async def _search_multi_ptg2_provider_procedures(
    session,
    npi: int,
    network_snapshots: list[tuple[str, str]],
    args: dict[str, Any],
    pagination,
    *,
    release_selection: PlanReleaseServingSelection | None = None,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any] | None:
    """Combine one provider's priced procedures across every plan network."""
    fetch_count = max(1, int(pagination.offset) + int(pagination.limit) + 1)
    sub_pagination = PaginationParams(page=1, limit=fetch_count, offset=0, source="page")

    bindings = contributing_bindings
    if bindings is None:
        bindings = release_selection.in_network_bindings if release_selection is not None else ()
    binding_by_network = {(binding.source_key, binding.snapshot_id): binding for binding in bindings}

    async def read_network(source_key: str, snapshot_id: str):
        """Keep managed reads on their pinned session and legacy reads independent."""
        network_args = args
        if release_selection is not None:
            binding = binding_by_network.get((source_key, snapshot_id))
            if binding is None:
                return source_key, snapshot_id, None
            network_args = binding_query_args(args, binding)
        serving_tables = (
            release_selection.serving_tables_for_snapshot(snapshot_id) if release_selection is not None else None
        )
        return await _search_provider_procedures_network(
            source_key,
            snapshot_id,
            npi,
            network_args,
            sub_pagination,
            serving_tables=serving_tables,
            **({"session": session} if current_network_address_scope() is not None else {}),
        )

    if current_network_address_scope() is not None:
        network_responses = [
            await read_network(source_key, snapshot_id) for source_key, snapshot_id in network_snapshots
        ]
    else:
        network_responses = await _gather_ptg2_network_reads(network_snapshots, read_network)
    response = _shape_multi_provider_procedure_response(
        network_responses,
        network_snapshots,
        args,
        pagination,
    )
    if release_selection is not None:
        return annotate_plan_release_response(response, release_selection, contributing_bindings=contributing_bindings)
    return response


def _plan_release_no_match_response(
    selection: PlanReleaseServingSelection,
    args: Mapping[str, Any],
    pagination,
    *,
    npi: int | None = None,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any]:
    """Represent a valid exact release with zero matching priced rows."""

    response_by_field = {
        "result_state": ("no_match_in_radius" if _has_location_filter(dict(args)) else "no_matching_rates"),
        "pricing_scope": "plan_scoped_ptg",
        "resolved": True,
        "items": [],
        "pagination": _empty_plan_release_pagination(pagination),
        "query": _plan_release_no_match_query(selection, args, npi=npi, contributing_bindings=contributing_bindings),
    }
    return (
        annotate_plan_release_response(response_by_field, selection, contributing_bindings=contributing_bindings)
        or response_by_field
    )


def _plan_release_response_or_no_match(
    response_by_field: dict[str, Any] | None,
    selection: PlanReleaseServingSelection,
    args: Mapping[str, Any],
    pagination,
    *,
    npi: int | None = None,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any]:
    """Keep matched data; normalize every valid empty release to no-match."""

    procedure_items = response_by_field.get("items") if isinstance(response_by_field, dict) else None
    pagination_by_field = response_by_field.get("pagination") if isinstance(response_by_field, dict) else None
    try:
        total = int(
            pagination_by_field.get("total")
            if isinstance(pagination_by_field, dict) and pagination_by_field.get("total") is not None
            else 0
        )
    except TypeError, ValueError:
        total = 0
    if response_by_field is None or (isinstance(procedure_items, list) and not procedure_items and total <= 0):
        return _plan_release_no_match_response(
            selection,
            args,
            pagination,
            npi=npi,
            contributing_bindings=contributing_bindings,
        )
    return (
        annotate_plan_release_response(response_by_field, selection, contributing_bindings=contributing_bindings)
        or response_by_field
    )


async def _search_plan_release_provider_procedures(
    session,
    npi: int,
    args: dict[str, Any],
    pagination,
    release_selection: PlanReleaseServingSelection,
) -> dict[str, Any]:
    release_bindings = await admitted_plan_release_bindings(session, release_selection)
    release_selection = await prepare_plan_release_bindings(session, release_selection, release_bindings)
    if not release_bindings:
        return _plan_release_no_match_response(
            release_selection, args, pagination, npi=npi, contributing_bindings=release_bindings
        )
    network_snapshots = [(binding.source_key, binding.snapshot_id) for binding in release_bindings]
    if len(release_bindings) > 1:
        response_by_field = await _search_multi_ptg2_provider_procedures(
            session,
            npi,
            network_snapshots,
            args,
            pagination,
            release_selection=release_selection,
            **({"contributing_bindings": release_bindings} if current_network_address_scope() is not None else {}),
        )
    else:
        binding = release_bindings[0]
        response_by_field = await _search_ptg2_provider_procedures_snapshot(
            session,
            npi,
            binding_query_args(args, binding),
            pagination,
            snapshot_id=binding.snapshot_id,
            serving_tables=release_selection.serving_tables_for_snapshot(binding.snapshot_id),
        )
    return _plan_release_response_or_no_match(
        response_by_field,
        release_selection,
        args,
        pagination,
        npi=npi,
        contributing_bindings=release_bindings,
    )


async def search_ptg2_provider_procedures(
    session,
    npi: int,
    args: dict[str, Any],
    pagination,
) -> dict[str, Any] | None:
    """Search one or every plan-network snapshot for a provider's procedures."""
    requested_release_id = str(args.get("plan_release_id") or "").strip()
    if requested_release_id:
        if has_conflicting_release_selectors(args):
            return None
        release_selection = await resolve_plan_release_serving(
            session,
            requested_release_id,
        )
        if release_selection is None:
            return None
        return await _search_plan_release_provider_procedures(
            session,
            npi,
            args,
            pagination,
            release_selection,
        )
    explicit_snapshot = str(args.get("snapshot_id") or "").strip()
    explicit_source = str(args.get("source_key") or "").strip()
    plan_scoped = bool(str(args.get("plan_id") or args.get("plan_external_id") or "").strip())
    if plan_scoped and not explicit_snapshot and not explicit_source:
        network_snapshots = await current_network_snapshots_for_plan(session, args)
        if len(network_snapshots) > 1:
            return await _search_multi_ptg2_provider_procedures(
                session,
                npi,
                network_snapshots,
                args,
                pagination,
            )
        if len(network_snapshots) == 1:
            snapshot_id = network_snapshots[0][1]
        else:
            return None
    else:
        snapshot_id = await resolve_current_ptg2_snapshot_id(session, args)
        if not snapshot_id:
            return None
    return await _search_ptg2_provider_procedures_snapshot(
        session,
        npi,
        args,
        pagination,
        snapshot_id=snapshot_id,
    )


def _ptg2_manifest_plan_code_values(args: dict[str, Any]) -> tuple[str, str | None, str] | None:
    requested_plan = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    requested_system = _normalize_code_system(args.get("code_system") or args.get("reported_code_system"))
    requested_code = (
        canonical_catalog_code(requested_system, args.get("code") or args.get("reported_code"))
        if requested_system
        else str(args.get("code") or args.get("reported_code") or "").strip()
    )
    if not requested_plan or not requested_code:
        return None
    return requested_plan, requested_system or None, requested_code


async def _has_ptg2_table_plan_code(
    session,
    serving_tables: PTG2ServingTables,
    *,
    requested_plan: str,
    requested_system: str | None,
    requested_code: str,
    plan_market_type: str = "",
) -> bool:
    _require_strict_shared_v3(serving_tables)
    scope_join_sql, code_filters, query_params_by_name, _ = _shared_v3_code_scope_sql(
        serving_tables,
        requested_plan=requested_plan,
        plan_market_type=plan_market_type,
    )
    code_filters.append("code_metadata.snapshot_key = :shared_snapshot_key")
    query_params_by_name["shared_snapshot_key"] = _required_shared_snapshot_key(serving_tables)
    _append_reported_code_value_filter(
        code_filters,
        query_params_by_name,
        column="code_metadata.reported_code",
        param_name="reported_code",
        values=_ptg2_reported_code_lookup_values(requested_system, requested_code),
    )
    _append_reported_code_system_filter(
        code_filters,
        query_params_by_name,
        column="code_metadata.reported_code_system",
        code_system=requested_system,
    )
    exists_result = await session.execute(
        text(
            f"""
            SELECT EXISTS (
                SELECT 1
                FROM {_shared_v3_code_table(serving_tables)} code_metadata
                {scope_join_sql}
                WHERE {" AND ".join(code_filters)}
                LIMIT 1
            )
            """
        ),
        query_params_by_name,
    )
    return bool(exists_result.scalar())


async def _has_snapshot_plan_code(
    session,
    snapshot_id: str,
    args: dict[str, Any],
    *,
    serving_tables: PTG2ServingTables | None = None,
) -> bool:
    """Fail closed when a bound shared snapshot cannot prove a requested route."""

    requested = _ptg2_manifest_plan_code_values(args)
    if requested is None:
        return True
    requested_plan, requested_system, requested_code = requested
    tables = await read_serving_tables(
        session,
        snapshot_id,
        serving_tables=serving_tables,
        candidate_audit_access=candidate_audit_access_from_args(args),
    )
    return await _has_ptg2_table_plan_code(
        session,
        tables,
        requested_plan=requested_plan,
        requested_system=requested_system,
        requested_code=requested_code,
        plan_market_type=args.get("plan_market_type") or args.get("market_type") or "",
    )


async def _search_one_ptg2_snapshot(
    session,
    snapshot_id: str,
    args: dict[str, Any],
    pagination,
    *,
    serving_tables: PTG2ServingTables | None = None,
) -> dict[str, Any] | None:
    db_payload = await search_ptg2_serving_table(
        session,
        snapshot_id,
        args,
        pagination,
        serving_tables=serving_tables,
    )
    if db_payload is not None:
        db_payload = await _enrich_ptg2_code_details(session, db_payload, args)
        return _shape_ptg2_response(db_payload, args)
    return None


async def _search_candidate_ptg2_snapshot(
    session,
    args: dict[str, Any],
    pagination,
    *,
    explicit_snapshot: str,
    explicit_source: str,
    candidate_audit_access: PTG2CandidateAuditAccess,
) -> dict[str, Any] | None:
    """Search one validated candidate without resolving its descriptor twice."""

    requested_plan_id = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    requested_market_type = str(args.get("plan_market_type") or args.get("market_type") or "").strip()
    if not candidate_audit_access.is_match(
        snapshot_id=explicit_snapshot,
        source_key=explicit_source,
        plan_id=requested_plan_id,
        plan_market_type=requested_market_type,
    ):
        return None
    serving_tables = await snapshot_serving_tables(
        session,
        candidate_audit_access.snapshot_id,
        candidate_audit_access=candidate_audit_access,
    )
    return await _search_one_ptg2_snapshot(
        session,
        candidate_audit_access.snapshot_id,
        args,
        pagination,
        serving_tables=serving_tables,
    )


def _cache_network_serving_tables(serving_tables: PTG2ServingTables) -> None:
    """Remember immutable sealed metadata after its strict database validation."""

    if serving_tables.physical_binding is not None:
        return
    snapshot_id = str(serving_tables.snapshot_id)
    _PTG2_NETWORK_SERVING_TABLES_CACHE[snapshot_id] = serving_tables
    _PTG2_NETWORK_SERVING_TABLES_CACHE.move_to_end(snapshot_id)
    while len(_PTG2_NETWORK_SERVING_TABLES_CACHE) > _PTG2_NETWORK_SERVING_TABLES_CACHE_MAX_ENTRIES:
        _PTG2_NETWORK_SERVING_TABLES_CACHE.popitem(last=False)


def _is_network_serving_tables_current(
    serving_tables: PTG2ServingTables,
    row_fields: Mapping[str, Any],
) -> bool:
    """Match a cached descriptor to its current published/sealed database chain."""

    if serving_tables.physical_binding is not None or row_fields.get("has_local_physical_binding"):
        return False
    try:
        snapshot_key = int(row_fields.get("snapshot_key"))
        layout_snapshot_key = int(row_fields.get("layout_snapshot_key"))
        layout_code_count = int(row_fields.get("layout_code_count"))
        layout_source_count = int(row_fields.get("layout_source_count"))
    except TypeError, ValueError:
        return False
    audit_sample = serving_tables.audit_sample or {}
    source_set = serving_tables.source_set or {}
    return (
        snapshot_key == serving_tables.shared_snapshot_key
        and str(row_fields.get("storage_generation") or "").strip().lower()
        == str(serving_tables.storage_generation or "").strip().lower()
        and layout_snapshot_key == serving_tables.shared_snapshot_key
        and layout_code_count == serving_tables.code_count
        and layout_source_count == serving_tables.source_count
        and str(row_fields.get("snapshot_coverage_scope_id") or "") == serving_tables.coverage_scope_id
        and str(row_fields.get("layout_coverage_scope_id") or "") == serving_tables.coverage_scope_id
        and str(row_fields.get("attested_coverage_scope_id") or "") == serving_tables.coverage_scope_id
        and str(row_fields.get("snapshot_plan_id") or "").strip() == serving_tables.plan_id
        and str(row_fields.get("snapshot_plan_market_type") or "").strip() == serving_tables.plan_market_type
        and str(row_fields.get("attested_source_key") or "").strip() == serving_tables.source_key
        and str(row_fields.get("attested_audit_sample_digest") or "") == str(audit_sample.get("sample_digest") or "")
        and str(row_fields.get("attested_source_set_digest") or "")
        == str(source_set.get("raw_container_sha256_digest") or "")
    )


async def _is_cached_network_serving_tables_current(
    session,
    serving_tables_by_snapshot_id: Mapping[str, PTG2ServingTables],
) -> bool:
    """Revalidate cached immutable metadata in one live database round trip."""

    snapshot_ids = tuple(serving_tables_by_snapshot_id)
    if not snapshot_ids:
        return True
    validation_result = await session.execute(
        text(_PTG2_NETWORK_SERVING_TABLES_REVALIDATION_SQL),
        {
            "snapshot_ids": list(snapshot_ids),
            "storage_generations": [
                PTG2_V3_SHARED_GENERATION,
                PTG2_V4_SHARED_GENERATION,
            ],
            "attestation_contracts": list(PTG2_CANDIDATE_ATTESTATION_SUPPORTED_CONTRACTS),
        },
    )
    validated_snapshot_ids: set[str] = set()
    for validation_row in validation_result:
        row_fields = _row_mapping(validation_row)
        snapshot_id = str(row_fields.get("snapshot_id") or "")
        serving_tables = serving_tables_by_snapshot_id.get(snapshot_id)
        if serving_tables is None or not _is_network_serving_tables_current(
            serving_tables,
            row_fields,
        ):
            return False
        validated_snapshot_ids.add(snapshot_id)
    return validated_snapshot_ids == set(snapshot_ids)


async def _network_tables_by_snapshot_id(
    session,
    network_snapshots: Sequence[tuple[str, str]],
) -> dict[str, PTG2ServingTables]:
    """Load or cheaply revalidate every published network snapshot descriptor."""

    snapshot_ids = tuple(dict.fromkeys(str(snapshot_id) for _, snapshot_id in network_snapshots))
    cached_tables_by_snapshot_id = {
        snapshot_id: _PTG2_NETWORK_SERVING_TABLES_CACHE[snapshot_id]
        for snapshot_id in snapshot_ids
        if snapshot_id in _PTG2_NETWORK_SERVING_TABLES_CACHE
    }
    cache_is_current = await _is_cached_network_serving_tables_current(
        session,
        cached_tables_by_snapshot_id,
    )
    if not cache_is_current:
        for snapshot_id in cached_tables_by_snapshot_id:
            _PTG2_NETWORK_SERVING_TABLES_CACHE.pop(snapshot_id, None)
        cached_tables_by_snapshot_id.clear()
    for snapshot_id in snapshot_ids:
        if snapshot_id in cached_tables_by_snapshot_id:
            _PTG2_NETWORK_SERVING_TABLES_CACHE.move_to_end(snapshot_id)
            continue
        serving_tables = await snapshot_serving_tables(session, snapshot_id)
        cached_tables_by_snapshot_id[snapshot_id] = serving_tables
        _cache_network_serving_tables(serving_tables)
    return cached_tables_by_snapshot_id


@dataclass(frozen=True)
class _FactorizedCardCandidateSelection:
    """One bounded, globally ordered provider candidate proof."""

    minimum_rate_by_npi: Mapping[int, Decimal]
    total_lower_bound: int
    total_is_exact: bool


@dataclass(frozen=True)
class _FactorizedFrozenProviderCell:
    """One nearest immutable provider cell selected for a release."""

    npi: int
    geo_cell: str
    fragment: Mapping[str, Any]


_FACTORIZED_CARD_MAX_WINDOW = 200


_FACTORIZED_CARD_PROVIDER_SET_LIMIT = 65_536


_FACTORIZED_CARD_MEMBERSHIP_LIMIT = 65_536


_FACTORIZED_CARD_RATE_VALUE_LIMIT = 1_048_576


_FACTORIZED_CARD_PROVIDER_FIELDS = (
    "npi",
    "provider_name",
    "entity_type_code",
    "credential",
    "taxonomy_code",
    "primary_specialty",
    "classification",
    "city",
    "state",
    "zip5",
)


def _uses_factorized_release_cards(
    args: Mapping[str, Any],
    pagination: Any,
) -> bool:
    """Select only the explicit compact provider-card request contract."""

    if str(args.get("view") or "").strip().lower() != "card":
        return False
    if not _is_request_flag_enabled(args.get("include_providers"), default=True):
        return False
    if normalize_ptg2_mode(args.get("mode")) == PTG2_MODE_EXACT_SOURCE:
        raise PlanPricingProjectionUnsupported("factorized view=card does not support exact_source mode")
    requested_offset = max(int(getattr(pagination, "offset", 0) or 0), 0)
    requested_limit = max(int(getattr(pagination, "limit", 25) or 25), 1)
    if requested_offset + requested_limit > _FACTORIZED_CARD_MAX_WINDOW:
        raise PlanPricingProjectionUnsupported("view=card requires offset + limit to be at most 200")
    has_zip = bool(str(args.get("zip5") or args.get("zip") or "").strip())
    has_latitude = args.get("lat") is not None
    has_longitude = args.get("long") is not None
    if has_latitude != has_longitude:
        raise PlanPricingProjectionUnsupported("factorized view=card requires both latitude and longitude")
    if not has_zip and not (has_latitude and has_longitude):
        raise PlanPricingProjectionUnsupported("factorized view=card requires ZIP5 or coordinates")
    if _is_cost_order_descending(args):
        raise PlanPricingProjectionUnsupported("factorized view=card currently supports ascending cost order only")
    return True


def _factorized_card_code_identity(
    args: Mapping[str, Any],
) -> tuple[str, str]:
    """Return the projection's canonical CPT/HCPCS-compatible identity."""

    code_identity = _plan_pricing_projection_code_identity(
        args.get("code_system"),
        args.get("code"),
    )
    if code_identity is None:
        raise PlanPricingProjectionUnsupported("factorized view=card requires code_system and code")
    return code_identity


def _factorized_card_frozen_taxonomy(
    args: Mapping[str, Any], *, provider_alias: str = "provider", minimum_score: int = 0, ownership_clause: str = ""
) -> tuple[str, dict[str, Any]]:
    """Bind stored taxonomy and exact address eligibility before card selection."""
    minimum_sources = parse_min_address_sources(args)
    parameters = {"min_address_sources": minimum_sources} if minimum_sources else {}
    clauses = []
    if minimum_sources or minimum_score:
        clauses.append(
            qualifying_cell_sql(
                provider_alias, minimum_sources, minimum_score=minimum_score, ownership_clause=ownership_clause
            )
        )
    rule = _inferred_provider_taxonomy_rule(dict(args))
    if rule is not None:
        parameters["taxonomy_codes"] = sorted(
            {str(code).strip().upper() for code in rule.taxonomy_codes if str(code).strip()}
        )
        clauses.append(
            f"{provider_alias}.entity_type_code = 1 AND EXISTS ("
            f"SELECT 1 FROM unnest({provider_alias}.taxonomy_codes) AS stored_taxonomy(taxonomy_code) "
            "WHERE UPPER(BTRIM(stored_taxonomy.taxonomy_code)) = ANY(CAST(:taxonomy_codes AS varchar[])))"
        )
    return ("AND " + " AND ".join(clauses) if clauses else ""), parameters


def _factorized_card_provider_fragment(
    provider_by_field: Mapping[str, Any],
) -> _FactorizedFrozenProviderCell:
    """Validate one immutable provider fragment before serving it."""

    raw_fragment = provider_by_field.get("fragment")
    if isinstance(raw_fragment, memoryview):
        raw_fragment = raw_fragment.tobytes()
    try:
        fragment_by_field = json.loads(raw_fragment)
    except (TypeError, ValueError, UnicodeDecodeError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing provider-cell fragment is invalid") from exc
    required_fields = set(_FACTORIZED_CARD_PROVIDER_FIELDS)
    if not isinstance(fragment_by_field, dict) or not required_fields.issubset(fragment_by_field):
        raise PTG2ManifestArtifactError("plan-pricing provider-cell fragment is incomplete")
    try:
        npi = int(provider_by_field["npi"])
    except (KeyError, TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing provider-cell NPI is invalid") from exc
    geo_cell = str(provider_by_field.get("geo_cell") or "")
    taxonomy_codes = {
        str(taxonomy_code or "").strip().upper() for taxonomy_code in provider_by_field.get("taxonomy_codes") or ()
    }
    fragment_taxonomy = str(fragment_by_field.get("taxonomy_code") or "").strip().upper()
    if (
        npi <= 0
        or fragment_by_field.get("npi") != npi
        or fragment_by_field.get("zip5") != geo_cell
        or fragment_by_field.get("entity_type_code") != provider_by_field.get("entity_type_code")
        or (fragment_taxonomy and fragment_taxonomy not in taxonomy_codes)
    ):
        raise PTG2ManifestArtifactError("plan-pricing provider-cell fragment disagrees with its key")
    return _FactorizedFrozenProviderCell(npi, geo_cell, fragment_by_field)


def _factorized_card_candidate_query(taxonomy_sql: str, *, binding_ordinals: tuple[int, ...] | None = None) -> Any:
    """Build one release-wide bounded candidate query."""

    binding_sql = (
        ""
        if binding_ordinals is None
        else "\n      AND binding_ordinal = ANY(CAST(:allowed_binding_ordinals AS integer[]))"
    )
    statement = text(
        _FACTORIZED_CARD_CANDIDATE_SQL.format(
            profile_table=_plan_pricing_projection_table("plan_pricing_rate_profile"),
            membership_table=_plan_pricing_projection_table("plan_pricing_provider_membership"),
            provider_table=_plan_pricing_projection_table("plan_pricing_provider_cell"),
            taxonomy_sql=taxonomy_sql,
            binding_sql=binding_sql,
        )
    )
    return (
        statement
        if binding_ordinals is None
        else statement.bindparams(_factorized_card_binding_parameter(binding_ordinals))
    )


def _factorized_card_candidate_metadata(
    candidate_rows: Sequence[Mapping[str, Any]],
) -> tuple[Mapping[str, Any], int, bool]:
    """Validate the one admission receipt repeated on candidate rows."""

    if not candidate_rows:
        raise PTG2ManifestArtifactError("plan-pricing candidate query returned no metadata")
    metadata_by_field = candidate_rows[0]
    metadata_field_names = (
        "total_lower_bound",
        "profile_exhausted",
        "unread_minimum_rate",
        "boundary_rate",
        "provider_set_count",
        "membership_count",
        "profiles_valid",
    )
    if any(
        any(
            candidate_by_field.get(field_name) != metadata_by_field.get(field_name)
            for field_name in metadata_field_names
        )
        for candidate_by_field in candidate_rows[1:]
    ):
        raise PTG2ManifestArtifactError("plan-pricing candidate metadata is inconsistent")
    try:
        provider_set_count = int(metadata_by_field.get("provider_set_count") or 0)
        membership_count = int(metadata_by_field.get("membership_count") or 0)
        total_lower_bound = int(metadata_by_field.get("total_lower_bound") or 0)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing candidate metadata is invalid") from exc
    if provider_set_count > _FACTORIZED_CARD_PROVIDER_SET_LIMIT:
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    if membership_count > _FACTORIZED_CARD_MEMBERSHIP_LIMIT:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    if metadata_by_field.get("profiles_valid") is not True:
        raise PTG2ManifestArtifactError("plan-pricing candidate rate profile is invalid")
    profile_exhausted = metadata_by_field.get("profile_exhausted")
    if not isinstance(profile_exhausted, bool):
        raise PTG2ManifestArtifactError("plan-pricing candidate exhaustion proof is invalid")
    return metadata_by_field, total_lower_bound, profile_exhausted


def _factorized_card_candidate_selection(
    candidate_rows: Sequence[Mapping[str, Any]],
    *,
    target_count: int,
    candidate_limit: int,
) -> _FactorizedCardCandidateSelection:
    """Validate candidate admission, tie completeness, and progressive total."""

    metadata, total_lower_bound, profile_exhausted = _factorized_card_candidate_metadata(candidate_rows)
    minimum_rate_by_npi: dict[int, Decimal] = {}
    for candidate_by_field in candidate_rows:
        if candidate_by_field.get("npi") is None:
            continue
        try:
            npi = int(candidate_by_field["npi"])
            minimum_rate = Decimal(candidate_by_field["minimum_rate"])
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise PTG2ManifestArtifactError("plan-pricing candidate query returned an invalid NPI") from exc
        if npi <= 0 or npi in minimum_rate_by_npi:
            raise PTG2ManifestArtifactError("plan-pricing candidate query returned an invalid NPI")
        minimum_rate_by_npi[npi] = minimum_rate
    if len(minimum_rate_by_npi) > candidate_limit:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    if total_lower_bound < len(minimum_rate_by_npi):
        raise PTG2ManifestArtifactError("plan-pricing candidate total is inconsistent")
    boundary_rate = metadata.get("boundary_rate")
    unread_rate = metadata.get("unread_minimum_rate")
    if not profile_exhausted and (
        boundary_rate is None
        or unread_rate is None
        or Decimal(unread_rate) <= Decimal(boundary_rate)
        or total_lower_bound < max(int(target_count), 1)
    ):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    return _FactorizedCardCandidateSelection(
        minimum_rate_by_npi,
        total_lower_bound,
        profile_exhausted,
    )


async def _factorized_card_candidates(
    session: Any,
    projection_id: str,
    code_identity: tuple[str, str],
    selected_geo_cells: Sequence[str],
    args: Mapping[str, Any],
    target_count: int,
    *,
    binding_ordinals: tuple[int, ...] | None = None,
) -> _FactorizedCardCandidateSelection:
    """Read one bounded candidate prefix across admitted release bindings."""
    if not selected_geo_cells or binding_ordinals == ():
        return _FactorizedCardCandidateSelection({}, 0, True)
    taxonomy_sql, taxonomy_parameters, _guard = await session_frozen_taxonomy(session, args)
    candidate_limit = max(_ptg2_manifest_location_match_limit(), target_count)
    candidate_result = await session.execute(
        _factorized_card_candidate_query(
            taxonomy_sql,
            **({"binding_ordinals": binding_ordinals} if binding_ordinals is not None else {}),
        ),
        {
            "projection_id": projection_id,
            "code_system": code_identity[0],
            "code": code_identity[1],
            "geo_cells": list(selected_geo_cells),
            "provider_set_limit": _FACTORIZED_CARD_PROVIDER_SET_LIMIT,
            "provider_set_probe_limit": _FACTORIZED_CARD_PROVIDER_SET_LIMIT + 1,
            "membership_limit": _FACTORIZED_CARD_MEMBERSHIP_LIMIT,
            "boundary_offset": max(int(target_count), 1) - 1,
            "candidate_probe_limit": candidate_limit + 1,
            **scoped_address_parameters(taxonomy_parameters),
        },
    )
    return _factorized_card_candidate_selection(
        candidate_result.mappings().all(),
        target_count=target_count,
        candidate_limit=candidate_limit,
    )


def _factorized_card_completion_query(taxonomy_sql: str, *, binding_ordinals: tuple[int, ...] | None = None) -> Any:
    """Build one exact selected-NPI completion and frozen-cell query."""

    binding_sql = (
        ""
        if binding_ordinals is None
        else "\n      AND member.binding_ordinal = ANY(CAST(:allowed_binding_ordinals AS integer[]))"
    )
    statement = text(
        _FACTORIZED_CARD_COMPLETION_SQL.format(
            profile_table=_plan_pricing_projection_table("plan_pricing_rate_profile"),
            membership_table=_plan_pricing_projection_table("plan_pricing_provider_membership"),
            provider_table=_plan_pricing_projection_table("plan_pricing_provider_cell"),
            taxonomy_sql=taxonomy_sql,
            binding_sql=binding_sql,
        )
    )
    return (
        statement
        if binding_ordinals is None
        else statement.bindparams(_factorized_card_binding_parameter(binding_ordinals))
    )


def _factorized_card_payload(
    completion_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate exact selected-NPI statistics and shape one compact card."""

    try:
        minimum_rate = Decimal(completion_by_field["minimum_rate"])
        maximum_rate = Decimal(completion_by_field["maximum_rate"])
        rate_count = int(completion_by_field["rate_count"])
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider rates are incomplete") from exc
    if minimum_rate < 0 or maximum_rate < minimum_rate or rate_count <= 0:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider rates are invalid")
    provider_cell = _factorized_card_provider_fragment(completion_by_field)
    payload_by_field = {
        field_name: provider_cell.fragment[field_name] for field_name in _FACTORIZED_CARD_PROVIDER_FIELDS
    }
    payload_by_field.update(
        {
            "minimum_negotiated_rate": _coerce_numeric_rate(minimum_rate),
            "maximum_negotiated_rate": _coerce_numeric_rate(maximum_rate),
            "rate_count": rate_count,
        }
    )
    return payload_by_field


def _factorized_card_completion_metadata(
    completion_rows: Sequence[Mapping[str, Any]],
) -> None:
    """Validate one repeated selected-profile admission receipt."""

    metadata_by_field = completion_rows[0]
    metadata_field_names = (
        "membership_count",
        "provider_set_count",
        "rate_value_count",
        "profiles_valid",
    )
    if any(
        any(
            completion_by_field.get(field_name) != metadata_by_field.get(field_name)
            for field_name in metadata_field_names
        )
        for completion_by_field in completion_rows[1:]
    ):
        raise PTG2ManifestArtifactError("plan-pricing selected-provider metadata is inconsistent")
    try:
        membership_count = int(metadata_by_field.get("membership_count") or 0)
        provider_set_count = int(metadata_by_field.get("provider_set_count") or 0)
        rate_value_count = int(metadata_by_field.get("rate_value_count") or 0)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider metadata is invalid") from exc
    if membership_count > _FACTORIZED_CARD_MEMBERSHIP_LIMIT:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    if provider_set_count > _FACTORIZED_CARD_PROVIDER_SET_LIMIT:
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    if rate_value_count > _FACTORIZED_CARD_RATE_VALUE_LIMIT:
        raise PTG2OnlineWorkBudgetExceeded("rate_values")
    if metadata_by_field.get("profiles_valid") is not True:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider rate profile is invalid")


def _factorized_card_completion_items(
    completion_rows: Sequence[Mapping[str, Any]],
    selected_npis: tuple[int, ...],
    expected_minimum_by_npi: Mapping[int, Decimal],
) -> list[dict[str, Any]]:
    """Validate completion admission, frozen cells, and exact minima."""

    if not completion_rows and selected_npis:
        raise PTG2ManifestArtifactError("plan-pricing selected-provider completion returned no rows")
    if not selected_npis:
        return []
    _factorized_card_completion_metadata(completion_rows)
    item_by_npi: dict[int, dict[str, Any]] = {}
    for completion_by_field in completion_rows:
        npi = int(completion_by_field["npi"])
        if npi in item_by_npi or npi not in selected_npis:
            raise PTG2ManifestArtifactError("plan-pricing selected-provider completion is inconsistent")
        payload_by_field = _factorized_card_payload(completion_by_field)
        if Decimal(completion_by_field["minimum_rate"]) != (expected_minimum_by_npi[npi]):
            raise PTG2ManifestArtifactError("plan-pricing selected-provider minimum changed during completion")
        item_by_npi[npi] = payload_by_field
    if set(item_by_npi) != set(selected_npis):
        raise PTG2ManifestArtifactError("plan-pricing selected-provider completion lost a provider")
    return sorted(
        item_by_npi.values(),
        key=lambda item: (
            Decimal(str(item["minimum_negotiated_rate"])),
            int(item["npi"]),
        ),
    )


async def _factorized_card_complete_selected_npis(
    session: Any,
    projection_id: str,
    code_identity: tuple[str, str],
    selected_geo_cells: Sequence[str],
    args: Mapping[str, Any],
    selected_npis: tuple[int, ...],
    expected_minimum_by_npi: Mapping[int, Decimal],
    *,
    binding_ordinals: tuple[int, ...] | None = None,
) -> list[dict[str, Any]]:
    """Complete selected NPIs once across admitted bindings and frozen cells."""
    if not selected_npis or binding_ordinals == ():
        return []
    taxonomy_sql, taxonomy_parameters, ownership_clause = await session_frozen_taxonomy(session, args)
    completion_result = await session.execute(
        _factorized_card_completion_query(
            taxonomy_sql,
            **({"binding_ordinals": binding_ordinals} if binding_ordinals is not None else {}),
        ),
        {
            "projection_id": projection_id,
            "code_system": code_identity[0],
            "code": code_identity[1],
            "selected_npis": list(selected_npis),
            "geo_cells": list(selected_geo_cells),
            "membership_limit": _FACTORIZED_CARD_MEMBERSHIP_LIMIT,
            "membership_probe_limit": _FACTORIZED_CARD_MEMBERSHIP_LIMIT + 1,
            "provider_set_limit": _FACTORIZED_CARD_PROVIDER_SET_LIMIT,
            "provider_set_probe_limit": (_FACTORIZED_CARD_PROVIDER_SET_LIMIT + 1),
            "rate_value_limit": _FACTORIZED_CARD_RATE_VALUE_LIMIT,
            **scoped_address_parameters(taxonomy_parameters),
        },
    )
    cards = _factorized_card_completion_items(
        completion_result.mappings().all(), selected_npis, expected_minimum_by_npi
    )
    return await qualifying_compact_offices(
        session, cards, parse_min_address_sources(args), ownership_clause=ownership_clause
    )


def _factorized_card_projection_id(
    release_selection: PlanReleaseServingSelection,
) -> str:
    """Require the exact attached factorized projection identity."""

    projection_id = str(release_selection.pricing_projection_id or "").strip()
    if (
        release_selection.pricing_projection_contract not in PLAN_PRICING_FACTORIZED_CONTRACTS
        or re.fullmatch(r"[0-9a-f]{64}", projection_id) is None
    ):
        raise PlanPricingProjectionUnavailable("the selected release has no compatible factorized projection")
    return projection_id


def _factorized_card_response(
    release_selection: PlanReleaseServingSelection,
    args: dict[str, Any],
    pagination: Any,
    card_items: list[dict[str, Any]],
    candidate_selection: _FactorizedCardCandidateSelection,
    *,
    has_geo_cells: bool,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any]:
    """Shape one compact page with progressive or exact total metadata."""

    start = max(int(getattr(pagination, "offset", 0) or 0), 0)
    limit = max(int(getattr(pagination, "limit", 25) or 25), 1)
    page_item_list = card_items[start : start + limit]
    query_by_field = _plan_release_no_match_query(release_selection, args, contributing_bindings=contributing_bindings)
    query_by_field |= _plan_pricing_projection_query(args, result_type="provider_cards")
    query_by_field.update(
        view="card",
        include_providers=True,
        projection_contract=wire_projection_contract(release_selection.pricing_projection_contract),
        source="plan_pricing_projection",
        status=("matched" if candidate_selection.minimum_rate_by_npi else "no_match"),
    )
    response_by_field = {
        "result_type": "provider_cards",
        "result_state": (
            "matched"
            if candidate_selection.minimum_rate_by_npi
            else ("no_matching_rates" if has_geo_cells else "no_match_in_radius")
        ),
        "pricing_scope": "plan_scoped_ptg",
        "resolved": True,
        "items": page_item_list,
        "pagination": {
            "total": candidate_selection.total_lower_bound,
            "total_is_exact": candidate_selection.total_is_exact,
            "total_lower_bound": candidate_selection.total_lower_bound,
            "limit": limit,
            "offset": start,
            "page": (start // limit) + 1,
            "has_more": start + len(page_item_list) < candidate_selection.total_lower_bound,
        },
        "query": query_by_field,
    }
    return (
        annotate_plan_release_response(
            response_by_field,
            release_selection,
            contributing_bindings=contributing_bindings,
        )
        or response_by_field
    )


async def _search_factorized_plan_release_cards(
    session: Any,
    args: dict[str, Any],
    pagination: Any,
    release_selection: PlanReleaseServingSelection,
) -> dict[str, Any]:
    """Serve compact cards with one source admission before both bounded reads."""

    projection_id = _factorized_card_projection_id(release_selection)
    code_identity = _factorized_card_code_identity(args)
    _uses_factorized_release_cards(args, pagination)
    _factorized_card_frozen_taxonomy(args)
    release_bindings = await admitted_plan_release_bindings(session, release_selection)
    binding_ordinals = tuple(binding.binding_ordinal for binding in release_bindings)
    binding_options = {"binding_ordinals": binding_ordinals} if current_network_address_scope() is not None else {}
    selected_geo_cells = await _plan_pricing_projection_geo_cells(session, args, result_type="provider_cards")
    target_count = max(
        int(getattr(pagination, "offset", 0) or 0) + int(getattr(pagination, "limit", 25) or 25) + 1,
        1,
    )
    from api.plan_pricing_geographic_cards import geographic_cards, legacy_factorized_cards

    if release_selection.pricing_projection_contract == FACTOR_CONTRACT:
        candidate_selection, card_items = await geographic_cards(
            session, release_selection, code_identity, selected_geo_cells, binding_ordinals, args, target_count
        )
    else:
        candidate_selection, card_items = await legacy_factorized_cards(
            session, projection_id, code_identity, selected_geo_cells, args, target_count, binding_options
        )
    return _factorized_card_response(
        release_selection,
        args,
        pagination,
        card_items,
        candidate_selection,
        has_geo_cells=bool(selected_geo_cells),
        contributing_bindings=release_bindings,
    )


async def _search_multi_ptg2_snapshots(
    session,
    network_snapshots: list[tuple[str, str]],
    args: dict[str, Any],
    pagination,
    *,
    release_selection: PlanReleaseServingSelection | None = None,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any] | None:
    """Union attributable network rows into one globally ordered plan page."""
    args = normalize_address_source_order(args)
    # Pull enough from each network to fill the requested page after the merge:
    # the global window [offset, offset+limit) could be satisfied entirely by a
    # single network, so fetch (offset+limit) rows from each, merge, then slice.
    fetch_count = max(1, int(pagination.offset) + int(pagination.limit))
    sub_pagination = PaginationParams(
        page=1,
        limit=fetch_count,
        offset=0,
        source=getattr(pagination, "source", "page"),
    )

    network_responses = await _read_multi_ptg2_snapshots(
        session,
        network_snapshots,
        args,
        sub_pagination,
        release_selection,
        **({"contributing_bindings": contributing_bindings} if contributing_bindings is not None else {}),
    )
    if network_responses is None:
        return None
    (
        combined_provider_items,
        total,
        base_query_by_field,
        matched_networks,
    ) = _combine_ptg2_network_results(network_responses)

    if base_query_by_field is None:
        # No network produced a payload, so behave like
        # the single-snapshot path returning no match.
        return None

    response_by_field = _multi_snapshot_response(
        combined_provider_items,
        base_query_by_field,
        network_snapshots,
        matched_networks,
        args,
        pagination,
        total,
        total_is_exact=_has_exact_network_totals(network_responses),
    )
    if release_selection is not None:
        return annotate_plan_release_response(
            response_by_field, release_selection, contributing_bindings=contributing_bindings
        )
    return response_by_field


def _multi_snapshot_response(
    combined_provider_items: list[dict[str, Any]],
    base_query_by_field: Mapping[str, Any],
    network_snapshots: Sequence[tuple[str, str]],
    matched_networks: list[dict[str, str]],
    args: Mapping[str, Any],
    pagination,
    total: int,
    *,
    total_is_exact: bool = False,
) -> dict[str, Any]:
    """Shape one globally ordered page from immutable network responses."""

    ordered_items = _sort_ptg2_manifest_provider_items(
        combined_provider_items,
        args,
        location_filter_requested=_has_location_filter(args),
    )
    start = max(int(pagination.offset), 0)
    end = start + max(int(pagination.limit), 0)
    page_items = ordered_items[start:end]
    query_by_field = {
        **base_query_by_field,
        "source_key": None,
        "snapshot_id": None,
        "snapshots": [snapshot_id for _, snapshot_id in network_snapshots],
        "networks": matched_networks,
        "combined": True,
    }
    return {
        "items": page_items,
        "pagination": {
            "total": total,
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": ((pagination.offset // pagination.limit) + 1 if pagination.limit else 1),
            "has_more": (int(pagination.offset) + len(page_items)) < total,
            "total_is_exact": total_is_exact,
            "total_lower_bound": total,
        },
        "query": query_by_field,
    }


def _combine_ptg2_network_results(
    network_responses: Iterable[tuple[str, str, dict[str, Any] | None]],
) -> tuple[
    list[dict[str, Any]],
    int,
    dict[str, Any] | None,
    list[dict[str, str]],
]:
    combined_provider_items: list[dict[str, Any]] = []
    total = 0
    base_query_by_field: dict[str, Any] | None = None
    matched_networks: list[dict[str, str]] = []
    for source_key, snapshot_id, network_response in network_responses:
        if not network_response:
            continue
        if base_query_by_field is None:
            base_query_by_field = dict(network_response.get("query") or {})
        page_info = network_response.get("pagination") or {}
        page_total = 0
        try:
            page_total = int(page_info.get("total") or 0)
        except TypeError, ValueError:
            page_total = 0
        total += page_total
        network_items = network_response.get("items") or []
        if network_items:
            matched_networks.append({"source_key": source_key, "snapshot_id": snapshot_id})
        for network_item in network_items:
            tagged_provider_item_by_field = dict(network_item)
            if source_key:
                tagged_provider_item_by_field.setdefault("network", source_key)
            combined_provider_items.append(tagged_provider_item_by_field)
    return (
        combined_provider_items,
        total,
        base_query_by_field,
        matched_networks,
    )


async def _read_multi_ptg2_snapshots(
    session,
    network_snapshots: Sequence[tuple[str, str]],
    args: dict[str, Any],
    sub_pagination: PaginationParams,
    release_selection: PlanReleaseServingSelection | None,
    *,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> list[tuple[str, str, dict[str, Any] | None]] | None:
    bindings = contributing_bindings
    if bindings is None:
        bindings = release_selection.in_network_bindings if release_selection is not None else ()
    binding_by_network = {(binding.source_key, binding.snapshot_id): binding for binding in bindings}
    if release_selection is None:
        serving_tables_by_snapshot_id = await _network_tables_by_snapshot_id(session, network_snapshots)
    else:
        if tuple(network_snapshots) != tuple(binding_by_network):
            return None
        serving_tables_by_snapshot_id = release_selection.network_tables_by_snapshot(contributing_bindings=bindings)
        if serving_tables_by_snapshot_id is None:
            return None
    network_responses = []
    for source_key, snapshot_id in network_snapshots:
        network_args = args
        if release_selection is not None:
            binding = binding_by_network.get((source_key, snapshot_id))
            if binding is None:
                return None
            network_args = binding_query_args(args, binding)
        network_response = await _search_one_ptg2_snapshot(
            session,
            snapshot_id,
            network_args,
            sub_pagination,
            serving_tables=serving_tables_by_snapshot_id[snapshot_id],
        )
        network_responses.append((source_key, snapshot_id, network_response))
    return network_responses


async def _search_established_plan_release_index(
    session,
    args: dict[str, Any],
    pagination,
    release_selection: PlanReleaseServingSelection,
) -> dict[str, Any] | None:
    """Serve the unchanged full or legacy-card release contract."""
    release_bindings = await admitted_plan_release_bindings(session, release_selection)
    release_selection = await prepare_plan_release_bindings(session, release_selection, release_bindings)
    serving_tables_by_snapshot_id = release_selection.network_tables_by_snapshot(contributing_bindings=release_bindings)
    if serving_tables_by_snapshot_id is None:
        return None
    if not release_bindings:
        return _plan_release_no_match_response(
            release_selection, args, pagination, contributing_bindings=release_bindings
        )
    network_snapshots = [(binding.source_key, binding.snapshot_id) for binding in release_bindings]
    if len(release_bindings) > 1:
        response_by_field = await _search_multi_ptg2_snapshots(
            session,
            network_snapshots,
            args,
            pagination,
            release_selection=release_selection,
            **({"contributing_bindings": release_bindings} if current_network_address_scope() is not None else {}),
        )
    else:
        binding = release_bindings[0]
        serving_tables = serving_tables_by_snapshot_id.get(binding.snapshot_id)
        if serving_tables is None:
            return None
        response_by_field = await _search_one_ptg2_snapshot(
            session,
            binding.snapshot_id,
            binding_query_args(args, binding),
            pagination,
            serving_tables=serving_tables,
        )
    return _plan_release_response_or_no_match(
        response_by_field,
        release_selection,
        args,
        pagination,
        contributing_bindings=release_bindings,
    )


async def _search_plan_release_index(
    session,
    args: dict[str, Any],
    pagination,
    release_selection: PlanReleaseServingSelection,
) -> dict[str, Any] | None:
    """Route one immutable release to factorized or established serving."""

    projection_contract = getattr(release_selection, "pricing_projection_contract", None)
    is_provider_card_request = str(args.get("view") or "").strip().lower() == "card" and _is_request_flag_enabled(
        args.get("include_providers"), default=True
    )
    if projection_contract in PLAN_PRICING_FACTORIZED_CONTRACTS and (_uses_factorized_release_cards(args, pagination)):
        return await _search_factorized_plan_release_cards(
            session,
            args,
            pagination,
            release_selection,
        )
    if is_provider_card_request and projection_contract not in {
        None,
        LEGACY_PLAN_PRICING_PROJECTION_CONTRACT,
        *PLAN_PRICING_FACTORIZED_CONTRACTS,
    }:
        raise PlanPricingProjectionUnavailable("the selected pricing projection contract is unsupported")
    return await _search_established_plan_release_index(
        session,
        args,
        pagination,
        release_selection,
    )


_RELEASE_SELECTION_UNSET = object()


async def _plan_release_route_selection(
    session,
    args: Mapping[str, Any],
    supplied_selection: PlanReleaseServingSelection | None | object,
) -> tuple[bool, PlanReleaseServingSelection | None]:
    """Resolve or validate the exact release selection for one route."""

    requested_release_id = str(args.get("plan_release_id") or "").strip()
    if not requested_release_id:
        return supplied_selection is not _RELEASE_SELECTION_UNSET, None
    if has_conflicting_release_selectors(args):
        return True, None
    if supplied_selection is _RELEASE_SELECTION_UNSET:
        return True, await resolve_plan_release_serving(
            session,
            requested_release_id,
        )
    if (
        not isinstance(supplied_selection, PlanReleaseServingSelection)
        or supplied_selection.plan_release_id != requested_release_id
    ):
        return True, None
    return True, supplied_selection


async def _search_selected_plan_release(
    session,
    args: dict[str, Any],
    pagination,
    selected_release: PlanReleaseServingSelection | None,
    import_context=None,
) -> dict[str, Any] | None:
    if import_context is not None:
        from api.custom_import_plan_pricing import search_imported_plan_providers

        return await search_imported_plan_providers(session, args, pagination, selected_release, import_context)
    if selected_release is None:
        return None
    em_distance_response = await search_plan_pricing_em_distance(
        session,
        selected_release,
        args,
        pagination,
    )
    if em_distance_response is not None:
        return em_distance_response
    projected_response = await search_plan_pricing_projection(
        session,
        selected_release,
        args,
        pagination,
    )
    if projected_response is not None:
        return projected_response
    if (
        selected_release.pricing_projection_contract in PLAN_PRICING_FACTORIZED_CONTRACTS
        and _uses_factorized_release_cards(args, pagination)
    ):
        return await _search_plan_release_index(
            session,
            args,
            pagination,
            selected_release,
        )
    if current_network_address_scope() is None and selected_release.network_tables_by_snapshot() is None:
        selected_release = await resolve_plan_release_serving(
            session,
            selected_release.plan_release_id,
        )
        if selected_release is None:
            return None
    return await _search_plan_release_index(
        session,
        args,
        pagination,
        selected_release,
    )


async def search_current_ptg2_index(
    session,
    args: dict[str, Any],
    pagination,
    *,
    release_selection: PlanReleaseServingSelection | None | object = (_RELEASE_SELECTION_UNSET),
    import_context=None,
) -> dict[str, Any] | None:
    """Resolve current plan snapshots and execute a single or multi-network query."""

    args = normalize_address_source_order(args)
    has_release_route, selected_release = await _plan_release_route_selection(
        session,
        args,
        release_selection,
    )
    if has_release_route:
        return await _search_selected_plan_release(
            session,
            args,
            pagination,
            selected_release,
            import_context=import_context,
        )
    if import_context is not None:
        raise PlanPricingProjectionUnavailable("imported plan queries require a pinned release")
    explicit_snapshot = str(args.get("snapshot_id") or "").strip()
    explicit_source = str(args.get("source_key") or "").strip()
    plan_scoped = bool(str(args.get("plan_id") or args.get("plan_external_id") or "").strip())
    candidate_audit_access = candidate_audit_access_from_args(args)
    if candidate_audit_access is not None:
        return await _search_candidate_ptg2_snapshot(
            session,
            args,
            pagination,
            explicit_snapshot=explicit_snapshot,
            explicit_source=explicit_source,
            candidate_audit_access=candidate_audit_access,
        )
    # Plan-scoped queries with no pinned snapshot/network fan out across every
    # network in the plan (a plan can be served by multiple networks, each with
    # its own snapshot) and combine results. A pinned snapshot_id or source_key,
    # or a non-plan query, stays on the original single-snapshot path untouched.
    if plan_scoped and not explicit_snapshot and not explicit_source:
        network_snapshots = await current_network_snapshots_for_plan(session, args)
        if len(network_snapshots) > 1:
            return await _search_multi_ptg2_snapshots(session, network_snapshots, args, pagination)
        if len(network_snapshots) == 1:
            return await _search_one_ptg2_snapshot(session, network_snapshots[0][1], args, pagination)
        # A plan without a published plan/source pointer has no safe snapshot.
        # Falling through to the global pointer can return another plan's rates.
        return None
    snapshot_id = await resolve_current_ptg2_snapshot_id(session, args)
    if not snapshot_id:
        return None
    return await _search_one_ptg2_snapshot(session, snapshot_id, args, pagination)

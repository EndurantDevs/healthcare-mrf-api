# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import base64
import contextlib
import contextvars
import copy
import csv
import datetime
import email as email
import hashlib
import hmac as hmac
import inspect as inspect
import io
import ipaddress as ipaddress
import json
import logging
import math
import os
import re
import shutil
import sqlite3
import ssl
import string
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping
from collections.abc import Sequence as Sequence
from dataclasses import asdict, dataclass, field, replace
from functools import partial
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import aiohttp
import asyncpg as asyncpg
from cryptography.fernet import Fernet as Fernet
from sqlalchemy import and_, case, func, literal, or_
from sqlalchemy.dialects import postgresql as postgresql
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError as SQLAlchemyError
from sqlalchemy.schema import CreateColumn as CreateColumn
from sqlalchemy.sql.sqltypes import JSON as SQLAlchemyJSON
from yarl import URL

from db.connection import ConnectionProxy
from db.models import (
    ImportRun,
    ProviderDirectoryAPIEndpoint,
    ProviderDirectoryBulkAcquisitionCheckpoint,
    ProviderDirectoryBulkOutputCheckpoint,
    ProviderDirectoryCanonicalResource,
    ProviderDirectoryCapability,
    ProviderDirectoryDatasetAffiliationOrganization,
    ProviderDirectoryDatasetInsurancePlan,
    ProviderDirectoryDatasetNetworkPlan,
    ProviderDirectoryDatasetRehydrationCheckpoint,
    ProviderDirectoryDatasetResource,
    ProviderDirectoryEndpoint,
    ProviderDirectoryEndpointDataset,
    ProviderDirectoryHealthcareService,
    ProviderDirectoryInsurancePlan,
    ProviderDirectoryLocation,
    ProviderDirectoryOrganization,
    ProviderDirectoryOrganizationAffiliation,
    ProviderDirectoryPaginationCheckpoint,
    ProviderDirectoryPractitioner,
    ProviderDirectoryPractitionerRole,
    ProviderDirectoryProfileBuildCheckpoint,
    ProviderDirectoryReverseLookupCheckpoint,
    ProviderDirectorySource,
    ProviderDirectorySourceResource,
    db,
)
from db.models import (
    ProviderDirectoryProfileCapacityLeaseConsumption as ProviderDirectoryProfileCapacityLeaseConsumption,
)
from db.models import (
    ProviderDirectoryProfileCapacityPreflightReceipt as ProviderDirectoryProfileCapacityPreflightReceipt,
)
from db.models import ProviderDirectoryProfileDeltaReceipt as ProviderDirectoryProfileDeltaReceipt
from db.models import ProviderDirectoryProfileServingGeneration as ProviderDirectoryProfileServingGeneration
from db.plan_release_storage import storage_relation as storage_relation
from process import provider_directory_address_overlay_keys as overlay_keys
from process import provider_directory_anthem as anthem
from process import provider_directory_anthem_partition as anthem_partition
from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process import provider_directory_bulk_parallel as bulk_parallel
from process import provider_directory_capped_partition as capped_partition
from process import provider_directory_christus as christus
from process import provider_directory_cigna as cigna
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_generic_source_adapters as source_adapters
from process import provider_directory_highmark as highmark
from process import provider_directory_humana as humana
from process import provider_directory_incremental_baseline as incremental_baseline
from process import provider_directory_kaiser as kaiser
from process import provider_directory_leaf_census as leaf_census
from process import provider_directory_molina as molina
from process import provider_directory_mvp as mvp
from process import provider_directory_network_traversal as network_traversal
from process import provider_directory_pacificsource as pacificsource
from process import provider_directory_postal_checkpoint as postal_checkpoint
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process import provider_directory_resource_retry as rest_retry
from process import provider_directory_selecthealth as selecthealth
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_source_selection as source_selection
from process import provider_directory_timestamp_recovery as timestamp_recovery
from process import provider_directory_uhc_scan as uhc_scan
from process.control_cancel import ImportCancelledError as ImportCancelledError
from process.control_cancel import raise_if_cancelled as raise_if_cancelled
from process.control_lifecycle import mark_control_run
from process.control_lifecycle import (
    suppress_control_run_heartbeat_persistence as suppress_control_run_heartbeat_persistence,
)
from process.ext import address_alias_sql as address_alias_sql
from process.ext import address_fast as address_fast
from process.ext.address_canon import resolve_into_archive as resolve_into_archive
from process.ext.address_format import ADDRESS_FORMAT_FUNCTION as ADDRESS_FORMAT_FUNCTION
from process.ext.address_format import ADDRESS_FORMAT_SOURCE as ADDRESS_FORMAT_SOURCE
from process.ext.address_format import ADDRESS_FORMAT_VERSION as ADDRESS_FORMAT_VERSION
from process.ext.contact_canon import canonicalize_batch as canonicalize_contact_batch
from process.ext.utils import ensure_database as ensure_database
from process.ext.utils import is_matching_host
from process.importers.provider_directory.acquisition import RESOURCE_ACCESS_PROBE_ORDER as RESOURCE_ACCESS_PROBE_ORDER
from process.importers.provider_directory.acquisition import ResourceFetchRequest as ResourceFetchRequest
from process.importers.provider_directory.acquisition import (
    _absolute_linked_reference_url as _absolute_linked_reference_url,
)
from process.importers.provider_directory.acquisition import _acquire_uhc_plan_graph as _acquire_uhc_plan_graph
from process.importers.provider_directory.acquisition import (
    _advance_uhc_plan_graph_collection as _advance_uhc_plan_graph_collection,
)
from process.importers.provider_directory.acquisition import (
    _aetna_resource_search_payload_error as _aetna_resource_search_payload_error,
)
from process.importers.provider_directory.acquisition import (
    _assert_last_updated_partition_candidate_proof as _assert_last_updated_partition_candidate_proof,
)
from process.importers.provider_directory.acquisition import (
    _assert_partition_proof_keysets as _assert_partition_proof_keysets,
)
from process.importers.provider_directory.acquisition import (
    _assert_partition_resource_ids_unique as _assert_partition_resource_ids_unique,
)
from process.importers.provider_directory.acquisition import (
    _assert_partition_stage_identity as _assert_partition_stage_identity,
)
from process.importers.provider_directory.acquisition import (
    _assert_partition_stream_hashes as _assert_partition_stream_hashes,
)
from process.importers.provider_directory.acquisition import _build_role_lookup_result as _build_role_lookup_result
from process.importers.provider_directory.acquisition import _bundle_entries as _bundle_entries
from process.importers.provider_directory.acquisition import _can_fetch_partition_url as _can_fetch_partition_url
from process.importers.provider_directory.acquisition import (
    _can_restart_terminal_census_checkpoint as _can_restart_terminal_census_checkpoint,
)
from process.importers.provider_directory.acquisition import _capability_resource_types as _capability_resource_types
from process.importers.provider_directory.acquisition import (
    _caresource_persisted_pre_count as _caresource_persisted_pre_count,
)
from process.importers.provider_directory.acquisition import (
    _caresource_proof_error_result as _caresource_proof_error_result,
)
from process.importers.provider_directory.acquisition import (
    _caresource_unique_candidate_count as _caresource_unique_candidate_count,
)
from process.importers.provider_directory.acquisition import (
    _checkpoint_non_bundle_retry_not_before as _checkpoint_non_bundle_retry_not_before,
)
from process.importers.provider_directory.acquisition import (
    _cigna_empty_collection_retry_delays as _cigna_empty_collection_retry_delays,
)
from process.importers.provider_directory.acquisition import (
    _completed_partition_fetch_result as _completed_partition_fetch_result,
)
from process.importers.provider_directory.acquisition import (
    _consume_linked_resource_tasks as _consume_linked_resource_tasks,
)
from process.importers.provider_directory.acquisition import _consume_partition_entries as _consume_partition_entries
from process.importers.provider_directory.acquisition import (
    _create_current_version_pre_count_proof as _create_current_version_pre_count_proof,
)
from process.importers.provider_directory.acquisition import (
    _credential_probe_short_circuit as _credential_probe_short_circuit,
)
from process.importers.provider_directory.acquisition import (
    _current_version_census_bundle_error as _current_version_census_bundle_error,
)
from process.importers.provider_directory.acquisition import (
    _current_version_census_candidate_parity_error as _current_version_census_candidate_parity_error,
)
from process.importers.provider_directory.acquisition import (
    _current_version_census_error_result as _current_version_census_error_result,
)
from process.importers.provider_directory.acquisition import (
    _current_version_census_fetch_mode as _current_version_census_fetch_mode,
)
from process.importers.provider_directory.acquisition import (
    _current_version_census_next_link as _current_version_census_next_link,
)
from process.importers.provider_directory.acquisition import (
    _current_version_census_pre_count_error as _current_version_census_pre_count_error,
)
from process.importers.provider_directory.acquisition import (
    _current_version_census_resume_error as _current_version_census_resume_error,
)
from process.importers.provider_directory.acquisition import (
    _current_version_census_resume_proof as _current_version_census_resume_proof,
)
from process.importers.provider_directory.acquisition import (
    _current_version_census_retry_delay_seconds as _current_version_census_retry_delay_seconds,
)
from process.importers.provider_directory.acquisition import (
    _dataset_proof_rows_by_dataset as _dataset_proof_rows_by_dataset,
)
from process.importers.provider_directory.acquisition import _dedupe_uhc_plan_graph_rows as _dedupe_uhc_plan_graph_rows
from process.importers.provider_directory.acquisition import (
    _enqueue_adaptive_partition_children as _enqueue_adaptive_partition_children,
)
from process.importers.provider_directory.acquisition import (
    _execute_partition_fetch_workers as _execute_partition_fetch_workers,
)
from process.importers.provider_directory.acquisition import (
    _fetch_caresource_census_count as _fetch_caresource_census_count,
)
from process.importers.provider_directory.acquisition import (
    _fetch_cooldown_checkpoint_page as _fetch_cooldown_checkpoint_page,
)
from process.importers.provider_directory.acquisition import (
    _fetch_current_version_census_count as _fetch_current_version_census_count,
)
from process.importers.provider_directory.acquisition import (
    _fetch_current_version_census_json as _fetch_current_version_census_json,
)
from process.importers.provider_directory.acquisition import (
    _fetch_current_version_census_json_once as _fetch_current_version_census_json_once,
)
from process.importers.provider_directory.acquisition import _fetch_json as _fetch_json
from process.importers.provider_directory.acquisition import _fetch_json_sync as _fetch_json_sync
from process.importers.provider_directory.acquisition import _fetch_json_with_options as _fetch_json_with_options
from process.importers.provider_directory.acquisition import (
    _fetch_last_updated_partition_count as _fetch_last_updated_partition_count,
)
from process.importers.provider_directory.acquisition import (
    _fetch_last_updated_partition_resource_rows as _fetch_last_updated_partition_resource_rows,
)
from process.importers.provider_directory.acquisition import (
    _fetch_last_updated_partition_window as _fetch_last_updated_partition_window,
)
from process.importers.provider_directory.acquisition import (
    _fetch_last_updated_window_page as _fetch_last_updated_window_page,
)
from process.importers.provider_directory.acquisition import (
    _fetch_linked_resource_reference as _fetch_linked_resource_reference,
)
from process.importers.provider_directory.acquisition import _fetch_linked_resource_row as _fetch_linked_resource_row
from process.importers.provider_directory.acquisition import _fetch_partition_page as _fetch_partition_page
from process.importers.provider_directory.acquisition import (
    _fetch_partition_plan_passes as _fetch_partition_plan_passes,
)
from process.importers.provider_directory.acquisition import _fetch_partition_url_chain as _fetch_partition_url_chain
from process.importers.provider_directory.acquisition import (
    _fetch_partition_window_for_pass as _fetch_partition_window_for_pass,
)
from process.importers.provider_directory.acquisition import (
    _fetch_partitioned_resource_rows as _fetch_partitioned_resource_rows,
)
from process.importers.provider_directory.acquisition import (
    _fetch_scan_practitioner_role_rows as _fetch_scan_practitioner_role_rows,
)
from process.importers.provider_directory.acquisition import (
    _fetch_scan_practitioner_role_rows_concurrent as _fetch_scan_practitioner_role_rows_concurrent,
)
from process.importers.provider_directory.acquisition import _fetch_source_json as _fetch_source_json
from process.importers.provider_directory.acquisition import _fetch_source_json_attempt as _fetch_source_json_attempt
from process.importers.provider_directory.acquisition import (
    _fetch_source_json_candidate as _fetch_source_json_candidate,
)
from process.importers.provider_directory.acquisition import _fetch_source_json_once as _fetch_source_json_once
from process.importers.provider_directory.acquisition import (
    _fetch_source_json_pinned_session as _fetch_source_json_pinned_session,
)
from process.importers.provider_directory.acquisition import _fetch_source_json_unpaced as _fetch_source_json_unpaced
from process.importers.provider_directory.acquisition import (
    _fetch_uhc_plan_graph_bundle as _fetch_uhc_plan_graph_bundle,
)
from process.importers.provider_directory.acquisition import (
    _fetch_uhc_plan_graph_collection as _fetch_uhc_plan_graph_collection,
)
from process.importers.provider_directory.acquisition import (
    _fetch_uhc_plan_graph_linked_rows as _fetch_uhc_plan_graph_linked_rows,
)
from process.importers.provider_directory.acquisition import (
    _fetch_uhc_plan_graph_network_shards as _fetch_uhc_plan_graph_network_shards,
)
from process.importers.provider_directory.acquisition import (
    _fetch_uhc_plan_graph_snapshot as _fetch_uhc_plan_graph_snapshot,
)
from process.importers.provider_directory.acquisition import (
    _fetch_valid_partition_bundle as _fetch_valid_partition_bundle,
)
from process.importers.provider_directory.acquisition import (
    _fhir_collection_search_resource_type as _fhir_collection_search_resource_type,
)
from process.importers.provider_directory.acquisition import (
    _finalize_uhc_plan_graph_stale_rows as _finalize_uhc_plan_graph_stale_rows,
)
from process.importers.provider_directory.acquisition import (
    _finish_caresource_opaque_cursor_census as _finish_caresource_opaque_cursor_census,
)
from process.importers.provider_directory.acquisition import (
    _finish_current_version_census as _finish_current_version_census,
)
from process.importers.provider_directory.acquisition import _finish_partition_fetch as _finish_partition_fetch
from process.importers.provider_directory.acquisition import (
    _flush_partition_resource_rows as _flush_partition_resource_rows,
)
from process.importers.provider_directory.acquisition import (
    _format_last_updated_partition_instant as _format_last_updated_partition_instant,
)
from process.importers.provider_directory.acquisition import (
    _has_cursor_mark_query_parameter as _has_cursor_mark_query_parameter,
)
from process.importers.provider_directory.acquisition import (
    _has_fhir_continuation_query as _has_fhir_continuation_query,
)
from process.importers.provider_directory.acquisition import _has_invalid_occurrence_ids as _has_invalid_occurrence_ids
from process.importers.provider_directory.acquisition import (
    _has_invalid_uhc_network_ref as _has_invalid_uhc_network_ref,
)
from process.importers.provider_directory.acquisition import (
    _has_partition_fingerprint_replay as _has_partition_fingerprint_replay,
)
from process.importers.provider_directory.acquisition import (
    _has_replay_sensitive_continuation as _has_replay_sensitive_continuation,
)
from process.importers.provider_directory.acquisition import (
    _has_uhc_plan_graph_row_conflict as _has_uhc_plan_graph_row_conflict,
)
from process.importers.provider_directory.acquisition import (
    _import_linked_resource_rows as _import_linked_resource_rows,
)
from process.importers.provider_directory.acquisition import (
    _import_uhc_plan_graph_source_group as _import_uhc_plan_graph_source_group,
)
from process.importers.provider_directory.acquisition import (
    _incomplete_last_updated_window_fetch as _incomplete_last_updated_window_fetch,
)
from process.importers.provider_directory.acquisition import _initialize_partition_plan as _initialize_partition_plan
from process.importers.provider_directory.acquisition import _is_bundle_payload as _is_bundle_payload
from process.importers.provider_directory.acquisition import _is_caresource_base as _is_caresource_base
from process.importers.provider_directory.acquisition import (
    _is_caresource_opaque_cursor_census as _is_caresource_opaque_cursor_census,
)
from process.importers.provider_directory.acquisition import (
    _is_current_version_census_enabled as _is_current_version_census_enabled,
)
from process.importers.provider_directory.acquisition import (
    _is_current_version_census_fetch_retryable as _is_current_version_census_fetch_retryable,
)
from process.importers.provider_directory.acquisition import _is_fhir_searchset_bundle as _is_fhir_searchset_bundle
from process.importers.provider_directory.acquisition import (
    _is_humana_continuation_token_url as _is_humana_continuation_token_url,
)
from process.importers.provider_directory.acquisition import (
    _is_last_updated_partition_census_complete as _is_last_updated_partition_census_complete,
)
from process.importers.provider_directory.acquisition import _is_lookup_deadline_elapsed as _is_lookup_deadline_elapsed
from process.importers.provider_directory.acquisition import (
    _is_partition_window_fetch_retryable as _is_partition_window_fetch_retryable,
)
from process.importers.provider_directory.acquisition import _is_prefetch_base_enabled as _is_prefetch_base_enabled
from process.importers.provider_directory.acquisition import (
    _is_rest_page_prefetch_eligible as _is_rest_page_prefetch_eligible,
)
from process.importers.provider_directory.acquisition import (
    _is_rest_page_prefetch_request_eligible as _is_rest_page_prefetch_request_eligible,
)
from process.importers.provider_directory.acquisition import (
    _is_rest_pagination_cooldown_failure as _is_rest_pagination_cooldown_failure,
)
from process.importers.provider_directory.acquisition import (
    _is_transient_source_fetch_failure as _is_transient_source_fetch_failure,
)
from process.importers.provider_directory.acquisition import (
    _is_trusted_fhir_pagination_url as _is_trusted_fhir_pagination_url,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_count_bundle_shape_error as _last_updated_count_bundle_shape_error,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_candidate_proof_counts as _last_updated_partition_candidate_proof_counts,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_checkpoint_payload as _last_updated_partition_checkpoint_payload,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_checkpoint_resource_type as _last_updated_partition_checkpoint_resource_type,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_completeness_diagnostic as _last_updated_partition_completeness_diagnostic,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_count_url as _last_updated_partition_count_url,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_failure_result as _last_updated_partition_failure_result,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_fingerprint_resource_type as _last_updated_partition_fingerprint_resource_type,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_fingerprint_row as _last_updated_partition_fingerprint_row,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_hash_identity as _last_updated_partition_hash_identity,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_initialization as _last_updated_partition_initialization,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_monotonic as _last_updated_partition_monotonic,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_parsed_rows as _last_updated_partition_parsed_rows,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_plan_from_checkpoint as _last_updated_partition_plan_from_checkpoint,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_resource_window_error as _last_updated_partition_resource_window_error,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_resume_from_checkpoint as _last_updated_partition_resume_from_checkpoint,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_retry_not_before as _last_updated_partition_retry_not_before,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_retry_resource_types as _last_updated_partition_retry_resource_types,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_retry_result as _last_updated_partition_retry_result,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_start_hash as _last_updated_partition_start_hash,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_unfiltered_count_url as _last_updated_partition_unfiltered_count_url,
)
from process.importers.provider_directory.acquisition import _last_updated_partition_url as _last_updated_partition_url
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_window_proof_hash as _last_updated_partition_window_proof_hash,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_window_hard_page_limit as _last_updated_window_hard_page_limit,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_window_page_failure as _last_updated_window_page_failure,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_window_page_failure_result as _last_updated_window_page_failure_result,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_window_stop_result as _last_updated_window_stop_result,
)
from process.importers.provider_directory.acquisition import (
    _legacy_partition_candidate_proof_counts as _legacy_partition_candidate_proof_counts,
)
from process.importers.provider_directory.acquisition import (
    _linked_endpoint_candidate_urls as _linked_endpoint_candidate_urls,
)
from process.importers.provider_directory.acquisition import (
    _linked_reference_candidates as _linked_reference_candidates,
)
from process.importers.provider_directory.acquisition import (
    _linked_resource_candidate_urls as _linked_resource_candidate_urls,
)
from process.importers.provider_directory.acquisition import _linked_resource_endpoint as _linked_resource_endpoint
from process.importers.provider_directory.acquisition import (
    _linked_resource_import_plan as _linked_resource_import_plan,
)
from process.importers.provider_directory.acquisition import _linked_resource_refs as _linked_resource_refs
from process.importers.provider_directory.acquisition import _linked_resource_row_buffer as _linked_resource_row_buffer
from process.importers.provider_directory.acquisition import _LinkedResourceRowBuffer as _LinkedResourceRowBuffer
from process.importers.provider_directory.acquisition import (
    _load_last_updated_partition_window_fingerprints as _load_last_updated_partition_window_fingerprints,
)
from process.importers.provider_directory.acquisition import (
    _load_last_updated_partition_window_proof as _load_last_updated_partition_window_proof,
)
from process.importers.provider_directory.acquisition import (
    _load_partition_output_batch as _load_partition_output_batch,
)
from process.importers.provider_directory.acquisition import _load_partition_pass_proof as _load_partition_pass_proof
from process.importers.provider_directory.acquisition import _load_partition_plan as _load_partition_plan
from process.importers.provider_directory.acquisition import _mark_partition_fetch_error as _mark_partition_fetch_error
from process.importers.provider_directory.acquisition import (
    _merge_uhc_plan_graph_bundle_rows as _merge_uhc_plan_graph_bundle_rows,
)
from process.importers.provider_directory.acquisition import (
    _molina_quota_retry_not_before as _molina_quota_retry_not_before,
)
from process.importers.provider_directory.acquisition import (
    _new_last_updated_partition_plan as _new_last_updated_partition_plan,
)
from process.importers.provider_directory.acquisition import _new_role_lookup_request as _new_role_lookup_request
from process.importers.provider_directory.acquisition import _new_role_lookup_state as _new_role_lookup_state
from process.importers.provider_directory.acquisition import _next_link as _next_link
from process.importers.provider_directory.acquisition import (
    _observe_next_partition_count as _observe_next_partition_count,
)
from process.importers.provider_directory.acquisition import (
    _observe_partition_census_value as _observe_partition_census_value,
)
from process.importers.provider_directory.acquisition import _observe_partition_counts as _observe_partition_counts
from process.importers.provider_directory.acquisition import (
    _observe_partition_post_census as _observe_partition_post_census,
)
from process.importers.provider_directory.acquisition import (
    _observe_partition_pre_census as _observe_partition_pre_census,
)
from process.importers.provider_directory.acquisition import _pace_source_request as _pace_source_request
from process.importers.provider_directory.acquisition import _page_token_query_value as _page_token_query_value
from process.importers.provider_directory.acquisition import _pagination_allowed_hosts as _pagination_allowed_hosts
from process.importers.provider_directory.acquisition import _pagination_host_key as _pagination_host_key
from process.importers.provider_directory.acquisition import _pagination_url_identity as _pagination_url_identity
from process.importers.provider_directory.acquisition import (
    _parse_practitioner_role_reverse_lookup_rows as _parse_practitioner_role_reverse_lookup_rows,
)
from process.importers.provider_directory.acquisition import (
    _parsed_current_version_census_entries as _parsed_current_version_census_entries,
)
from process.importers.provider_directory.acquisition import _partition_candidate_hashes as _partition_candidate_hashes
from process.importers.provider_directory.acquisition import (
    _partition_census_from_control as _partition_census_from_control,
)
from process.importers.provider_directory.acquisition import (
    _partition_checkpoint_control as _partition_checkpoint_control,
)
from process.importers.provider_directory.acquisition import (
    _partition_checkpoint_windows as _partition_checkpoint_windows,
)
from process.importers.provider_directory.acquisition import _partition_counts_from_row as _partition_counts_from_row
from process.importers.provider_directory.acquisition import (
    _partition_failure_from_state as _partition_failure_from_state,
)
from process.importers.provider_directory.acquisition import _partition_fingerprint_rows as _partition_fingerprint_rows
from process.importers.provider_directory.acquisition import _partition_occurrence_id as _partition_occurrence_id
from process.importers.provider_directory.acquisition import _partition_output_rows as _partition_output_rows
from process.importers.provider_directory.acquisition import (
    _partition_page_bounded_outcome as _partition_page_bounded_outcome,
)
from process.importers.provider_directory.acquisition import _partition_page_entries as _partition_page_entries
from process.importers.provider_directory.acquisition import _partition_page_next_result as _partition_page_next_result
from process.importers.provider_directory.acquisition import _partition_pass_failure as _partition_pass_failure
from process.importers.provider_directory.acquisition import _partition_pass_proof_rows as _partition_pass_proof_rows
from process.importers.provider_directory.acquisition import (
    _partition_plan_from_control as _partition_plan_from_control,
)
from process.importers.provider_directory.acquisition import (
    _partition_preflight_failure as _partition_preflight_failure,
)
from process.importers.provider_directory.acquisition import _partition_proof_row_fields as _partition_proof_row_fields
from process.importers.provider_directory.acquisition import (
    _partition_resource_bindings as _partition_resource_bindings,
)
from process.importers.provider_directory.acquisition import (
    _partition_stage_proof_fields as _partition_stage_proof_fields,
)
from process.importers.provider_directory.acquisition import (
    _partition_stream_expectations as _partition_stream_expectations,
)
from process.importers.provider_directory.acquisition import (
    _partition_window_retry_result as _partition_window_retry_result,
)
from process.importers.provider_directory.acquisition import (
    _persist_completed_partition_fetch as _persist_completed_partition_fetch,
)
from process.importers.provider_directory.acquisition import (
    _persist_current_version_post_count_failure as _persist_current_version_post_count_failure,
)
from process.importers.provider_directory.acquisition import (
    _persist_current_version_terminal_success as _persist_current_version_terminal_success,
)
from process.importers.provider_directory.acquisition import (
    _persist_fetched_partition_pass as _persist_fetched_partition_pass,
)
from process.importers.provider_directory.acquisition import _persist_partition_pass as _persist_partition_pass
from process.importers.provider_directory.acquisition import _post_json_sync as _post_json_sync
from process.importers.provider_directory.acquisition import (
    _prepare_caresource_pre_census as _prepare_caresource_pre_census,
)
from process.importers.provider_directory.acquisition import (
    _prepare_current_version_pre_census as _prepare_current_version_pre_census,
)
from process.importers.provider_directory.acquisition import _prepare_partition_fetch as _prepare_partition_fetch
from process.importers.provider_directory.acquisition import _prepare_partition_state as _prepare_partition_state
from process.importers.provider_directory.acquisition import (
    _probe_alohr_graphql_connector as _probe_alohr_graphql_connector,
)
from process.importers.provider_directory.acquisition import _probe_flush_every as _probe_flush_every
from process.importers.provider_directory.acquisition import _probe_metadata_candidate as _probe_metadata_candidate
from process.importers.provider_directory.acquisition import _probe_resource_access as _probe_resource_access
from process.importers.provider_directory.acquisition import _probe_source as _probe_source
from process.importers.provider_directory.acquisition import (
    _reconcile_partition_leaf_counts as _reconcile_partition_leaf_counts,
)
from process.importers.provider_directory.acquisition import (
    _record_partition_census_fetch as _record_partition_census_fetch,
)
from process.importers.provider_directory.acquisition import _record_partition_window as _record_partition_window
from process.importers.provider_directory.acquisition import (
    _record_resource_group_fetch_timing as _record_resource_group_fetch_timing,
)
from process.importers.provider_directory.acquisition import (
    _record_terminal_source_fetch_diagnostic as _record_terminal_source_fetch_diagnostic,
)
from process.importers.provider_directory.acquisition import (
    _record_uhc_plan_graph_completion as _record_uhc_plan_graph_completion,
)
from process.importers.provider_directory.acquisition import _reference_resource_key as _reference_resource_key
from process.importers.provider_directory.acquisition import (
    _report_resource_fetch_timing as _report_resource_fetch_timing,
)
from process.importers.provider_directory.acquisition import (
    _resolve_uhc_plan_graph_snapshot_links as _resolve_uhc_plan_graph_snapshot_links,
)
from process.importers.provider_directory.acquisition import (
    _resolved_aetna_commercial_next_url as _resolved_aetna_commercial_next_url,
)
from process.importers.provider_directory.acquisition import _resolved_fhir_next_url as _resolved_fhir_next_url
from process.importers.provider_directory.acquisition import _resolved_offset_next_url as _resolved_offset_next_url
from process.importers.provider_directory.acquisition import (
    _resource_access_probe_result as _resource_access_probe_result,
)
from process.importers.provider_directory.acquisition import _resource_access_probe_type as _resource_access_probe_type
from process.importers.provider_directory.acquisition import _resource_access_probe_url as _resource_access_probe_url
from process.importers.provider_directory.acquisition import (
    _resource_search_payload_error as _resource_search_payload_error,
)
from process.importers.provider_directory.acquisition import _rest_bundle_acquisition as _rest_bundle_acquisition
from process.importers.provider_directory.acquisition import _rest_page_prefetch_session as _rest_page_prefetch_session
from process.importers.provider_directory.acquisition import (
    _rest_pagination_cooldown_delay_seconds as _rest_pagination_cooldown_delay_seconds,
)
from process.importers.provider_directory.acquisition import (
    _restore_partition_pass_markers as _restore_partition_pass_markers,
)
from process.importers.provider_directory.acquisition import _restore_pass_one_proof as _restore_pass_one_proof
from process.importers.provider_directory.acquisition import _resume_partition_plan as _resume_partition_plan
from process.importers.provider_directory.acquisition import _retry_not_before_timestamp as _retry_not_before_timestamp
from process.importers.provider_directory.acquisition import (
    _retry_rest_pagination_after_cooldown as _retry_rest_pagination_after_cooldown,
)
from process.importers.provider_directory.acquisition import _role_lookup_page_limit as _role_lookup_page_limit
from process.importers.provider_directory.acquisition import (
    _row_linked_reference_candidates as _row_linked_reference_candidates,
)
from process.importers.provider_directory.acquisition import _row_reference_values as _row_reference_values
from process.importers.provider_directory.acquisition import _run_partition_fetch_worker as _run_partition_fetch_worker
from process.importers.provider_directory.acquisition import _run_role_lookup_tasks as _run_role_lookup_tasks
from process.importers.provider_directory.acquisition import _run_source_probe_batch as _run_source_probe_batch
from process.importers.provider_directory.acquisition import (
    _save_last_updated_partition_plan as _save_last_updated_partition_plan,
)
from process.importers.provider_directory.acquisition import (
    _saved_partition_retry_result as _saved_partition_retry_result,
)
from process.importers.provider_directory.acquisition import (
    _saved_partition_terminal_result as _saved_partition_terminal_result,
)
from process.importers.provider_directory.acquisition import (
    _scan_practitioner_role_reverse_lookup_concurrency as _scan_practitioner_role_reverse_lookup_concurrency,
)
from process.importers.provider_directory.acquisition import _seed_partition_root_count as _seed_partition_root_count
from process.importers.provider_directory.acquisition import (
    _should_continue_partition_chain as _should_continue_partition_chain,
)
from process.importers.provider_directory.acquisition import (
    _should_reduce_source_page_size as _should_reduce_source_page_size,
)
from process.importers.provider_directory.acquisition import (
    _should_restart_expired_pagination_checkpoint as _should_restart_expired_pagination_checkpoint,
)
from process.importers.provider_directory.acquisition import _should_use_uhc_plan_graph as _should_use_uhc_plan_graph
from process.importers.provider_directory.acquisition import _source_fetch_attempt_delay as _source_fetch_attempt_delay
from process.importers.provider_directory.acquisition import (
    _source_fetch_candidate_urls as _source_fetch_candidate_urls,
)
from process.importers.provider_directory.acquisition import (
    _source_fetch_response_class as _source_fetch_response_class,
)
from process.importers.provider_directory.acquisition import (
    _source_fetch_result_with_elapsed as _source_fetch_result_with_elapsed,
)
from process.importers.provider_directory.acquisition import (
    _source_fetch_result_with_payload_error as _source_fetch_result_with_payload_error,
)
from process.importers.provider_directory.acquisition import (
    _source_fetch_retry_attempts as _source_fetch_retry_attempts,
)
from process.importers.provider_directory.acquisition import (
    _source_fetch_retry_delay_seconds as _source_fetch_retry_delay_seconds,
)
from process.importers.provider_directory.acquisition import (
    _source_probe_hard_timeout_seconds as _source_probe_hard_timeout_seconds,
)
from process.importers.provider_directory.acquisition import (
    _source_proof_resource_scope as _source_proof_resource_scope,
)
from process.importers.provider_directory.acquisition import (
    _source_request_interval_seconds as _source_request_interval_seconds,
)
from process.importers.provider_directory.acquisition import _source_retry_after_seconds as _source_retry_after_seconds
from process.importers.provider_directory.acquisition import (
    _source_semantic_projection_as_of as _source_semantic_projection_as_of,
)
from process.importers.provider_directory.acquisition import (
    _split_partition_page_result as _split_partition_page_result,
)
from process.importers.provider_directory.acquisition import (
    _stage_last_updated_partition_window as _stage_last_updated_partition_window,
)
from process.importers.provider_directory.acquisition import (
    _store_last_updated_partition_window_fingerprints as _store_last_updated_partition_window_fingerprints,
)
from process.importers.provider_directory.acquisition import _store_partition_pass_proof as _store_partition_pass_proof
from process.importers.provider_directory.acquisition import (
    _stream_last_updated_partition_staged_rows as _stream_last_updated_partition_staged_rows,
)
from process.importers.provider_directory.acquisition import (
    _synthetic_offset_pagination_next_url as _synthetic_offset_pagination_next_url,
)
from process.importers.provider_directory.acquisition import (
    _synthetic_position_page_identity as _synthetic_position_page_identity,
)
from process.importers.provider_directory.acquisition import (
    _synthetic_position_resume_guard_error as _synthetic_position_resume_guard_error,
)
from process.importers.provider_directory.acquisition import (
    _synthetic_skip_pagination_next_url as _synthetic_skip_pagination_next_url,
)
from process.importers.provider_directory.acquisition import (
    _targeted_required_resource_probe as _targeted_required_resource_probe,
)
from process.importers.provider_directory.acquisition import (
    _terminal_source_fetch_diagnostic as _terminal_source_fetch_diagnostic,
)
from process.importers.provider_directory.acquisition import (
    _transient_source_retry_not_before as _transient_source_retry_not_before,
)
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_collection_result as _uhc_plan_graph_collection_result,
)
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_collection_url as _uhc_plan_graph_collection_url,
)
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_network_predicate_error as _uhc_plan_graph_network_predicate_error,
)
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_network_references as _uhc_plan_graph_network_references,
)
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_plan_failure_snapshot as _uhc_plan_graph_plan_failure_snapshot,
)
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_resource_diagnostic as _uhc_plan_graph_resource_diagnostic,
)
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_result_metadata as _uhc_plan_graph_result_metadata,
)
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_row_fingerprint as _uhc_plan_graph_row_fingerprint,
)
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_snapshot_fingerprint as _uhc_plan_graph_snapshot_fingerprint,
)
from process.importers.provider_directory.acquisition import _uhc_plan_graph_stats as _uhc_plan_graph_stats
from process.importers.provider_directory.acquisition import (
    _uhc_plan_graph_terminal_count_error as _uhc_plan_graph_terminal_count_error,
)
from process.importers.provider_directory.acquisition import (
    _unavailable_resource_timings as _unavailable_resource_timings,
)
from process.importers.provider_directory.acquisition import (
    _update_last_updated_partition_checkpoint as _update_last_updated_partition_checkpoint,
)
from process.importers.provider_directory.acquisition import (
    _upsert_dataset_resource_rows_on_connection as _upsert_dataset_resource_rows_on_connection,
)
from process.importers.provider_directory.acquisition import (
    _uses_v4_organization_partition as _uses_v4_organization_partition,
)
from process.importers.provider_directory.acquisition import (
    _v4_partition_candidate_hashes as _v4_partition_candidate_hashes,
)
from process.importers.provider_directory.acquisition import (
    _v4_partition_candidate_proof_counts as _v4_partition_candidate_proof_counts,
)
from process.importers.provider_directory.acquisition import (
    _v4_partition_candidate_proofs as _v4_partition_candidate_proofs,
)
from process.importers.provider_directory.acquisition import (
    _v4_partition_composition_errors as _v4_partition_composition_errors,
)
from process.importers.provider_directory.acquisition import _v4_partition_identity_set as _v4_partition_identity_set
from process.importers.provider_directory.acquisition import (
    _v4_partition_occurrence_records as _v4_partition_occurrence_records,
)
from process.importers.provider_directory.acquisition import _v4_partition_proof_counts as _v4_partition_proof_counts
from process.importers.provider_directory.acquisition import (
    _v4_partition_resource_bindings as _v4_partition_resource_bindings,
)
from process.importers.provider_directory.acquisition import _v4_partition_row_identity as _v4_partition_row_identity
from process.importers.provider_directory.acquisition import (
    _v4_partition_window_count_error as _v4_partition_window_count_error,
)
from process.importers.provider_directory.acquisition import (
    _validate_last_updated_partition_count_payload as _validate_last_updated_partition_count_payload,
)
from process.importers.provider_directory.acquisition import (
    _validated_last_updated_page_resources as _validated_last_updated_page_resources,
)
from process.importers.provider_directory.acquisition import (
    _validated_uhc_plan_graph_total as _validated_uhc_plan_graph_total,
)
from process.importers.provider_directory.acquisition import (
    _verified_partition_proof_counts as _verified_partition_proof_counts,
)
from process.importers.provider_directory.acquisition import (
    _write_last_updated_partition_fingerprint_rows as _write_last_updated_partition_fingerprint_rows,
)
from process.importers.provider_directory.acquisition import (
    _write_uhc_plan_graph_resources as _write_uhc_plan_graph_resources,
)
from process.importers.provider_directory.acquisition import fetch_resource_rows as fetch_resource_rows
from process.importers.provider_directory.acquisition.census import CARESOURCE_COUNT_REFUSED as CARESOURCE_COUNT_REFUSED
from process.importers.provider_directory.acquisition.census import _caresource_census_url as _caresource_census_url
from process.importers.provider_directory.acquisition.census import (
    _caresource_proof_failure as _caresource_proof_failure,
)
from process.importers.provider_directory.acquisition.census import (
    _is_caresource_count_refused as _is_caresource_count_refused,
)
from process.importers.provider_directory.acquisition.http_fetch import (
    _is_anonymous_source_url as _is_anonymous_source_url,
)
from process.importers.provider_directory.acquisition.http_fetch import (
    _is_empty_fhir_search_set as _is_empty_fhir_search_set,
)
from process.importers.provider_directory.acquisition.last_updated_plan import time_partition as time_partition
from process.importers.provider_directory.acquisition.partition_fetch import (
    _mark_partition_page_fetched as _mark_partition_page_fetched,
)
from process.importers.provider_directory.acquisition.partition_fetch import optum_pages as optum_pages
from process.importers.provider_directory.acquisition.probing import (
    _is_access_denied_outcome as _is_access_denied_outcome,
)
from process.importers.provider_directory.acquisition.resource_fetch_setup import cigna_partition as cigna_partition
from process.importers.provider_directory.artifact_sql import (
    _PUBLISH_VALIDATED_ARTIFACT_DATASET_SQL as _PUBLISH_VALIDATED_ARTIFACT_DATASET_SQL,
)
from process.importers.provider_directory.artifact_sql import (
    _address_corroboration_index_name as _address_corroboration_index_name,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_admission_seal_absent_sql as _artifact_admission_seal_absent_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_admission_seal_shape_valid_sql as _artifact_admission_seal_shape_valid_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_admission_seal_valid_sql as _artifact_admission_seal_valid_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_anchor_baseline_proof_sql as _artifact_anchor_baseline_proof_sql,
)
from process.importers.provider_directory.artifact_sql import _artifact_anchor_metadata as _artifact_anchor_metadata
from process.importers.provider_directory.artifact_sql import (
    _artifact_baseline_contract_sql as _artifact_baseline_contract_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_baseline_exists_sql as _artifact_baseline_exists_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_baseline_hash_identity_sql as _artifact_baseline_hash_identity_sql,
)
from process.importers.provider_directory.artifact_sql import _artifact_baseline_metadata as _artifact_baseline_metadata
from process.importers.provider_directory.artifact_sql import (
    _artifact_baseline_policy_guard_sql as _artifact_baseline_policy_guard_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_baseline_policy_sql as _artifact_baseline_policy_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_baseline_proof_fragments as _artifact_baseline_proof_fragments,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_baseline_proof_sql as _artifact_baseline_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_bounded_publication_metadata_sql as _artifact_bounded_publication_metadata_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_campaign_is_active_sql as _artifact_campaign_is_active_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_candidate_eligibility_ctes as _artifact_candidate_eligibility_ctes,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_candidate_eligibility_metadata_columns as _artifact_candidate_eligibility_metadata_columns,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_candidate_fallback_scope_sql as _artifact_candidate_fallback_scope_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_candidate_metadata_admitted_sql as _artifact_candidate_metadata_admitted_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_candidate_metadata_gate_sql as _artifact_candidate_metadata_gate_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_candidate_option_sql as _artifact_candidate_option_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_candidate_proof_sqls as _artifact_candidate_proof_sqls,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_candidate_universe_ctes as _artifact_candidate_universe_ctes,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_compact_subset_proof_sql as _artifact_compact_subset_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_completion_marker_sql as _artifact_completion_marker_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_content_proof_admitted_marker_sql as _artifact_content_proof_admitted_marker_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_content_proof_identity as _artifact_content_proof_identity,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_content_proof_resources as _artifact_content_proof_resources,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_content_proof_resources_sql as _artifact_content_proof_resources_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_content_proof_source_ids as _artifact_content_proof_source_ids,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_content_proof_valid_sql as _artifact_content_proof_valid_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_current_selection_metadata_sql as _artifact_current_selection_metadata_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_all_source_selection_sql as _artifact_dataset_all_source_selection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_endpoint_scope_sql as _artifact_dataset_endpoint_scope_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_explicit_selection_sql as _artifact_dataset_explicit_selection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_id_ranking_cte as _artifact_dataset_id_ranking_cte,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_option_projection_parts as _artifact_dataset_option_projection_parts,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_option_projection_sql as _artifact_dataset_option_projection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_options_cte as _artifact_dataset_options_cte,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_projection_sql as _artifact_dataset_projection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_proof_projection_sql as _artifact_dataset_proof_projection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_publication_statement as _artifact_dataset_publication_statement,
)
from process.importers.provider_directory.artifact_sql import _artifact_dataset_relation as _artifact_dataset_relation
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_resource_profile as _artifact_dataset_resource_profile,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_retained_resources as _artifact_dataset_retained_resources,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_row_identity as _artifact_dataset_row_identity,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_selection_scope_ctes as _artifact_dataset_selection_scope_ctes,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_explicit_candidate_ids_ctes as _artifact_explicit_candidate_ids_ctes,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_fence_dataset_base_cte as _artifact_fence_dataset_base_cte,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_fence_dataset_detail_ctes as _artifact_fence_dataset_detail_ctes,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_fence_dataset_projection_sql as _artifact_fence_dataset_projection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_fence_dataset_rows_cte as _artifact_fence_dataset_rows_cte,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_fence_dataset_rows_sql as _artifact_fence_dataset_rows_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_fence_dataset_sql_parts as _artifact_fence_dataset_sql_parts,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_fence_source_endpoints_sql as _artifact_fence_source_endpoints_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_flex_retained_resources as _artifact_flex_retained_resources,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_legacy_content_proof_valid_sql as _artifact_legacy_content_proof_valid_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_legacy_dataset_projection_sql as _artifact_legacy_dataset_projection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_legacy_metadata_is_bounded_sql as _artifact_legacy_metadata_is_bounded_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_legacy_subset_proof_sql as _artifact_legacy_subset_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_matched_anchor_sql as _artifact_matched_anchor_sql,
)
from process.importers.provider_directory.artifact_sql import _artifact_matched_proof_sql as _artifact_matched_proof_sql
from process.importers.provider_directory.artifact_sql import (
    _artifact_normalized_receipt_proof_identity as _artifact_normalized_receipt_proof_identity,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_normalized_receipt_resources as _artifact_normalized_receipt_resources,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_normalized_receipt_state_sql as _artifact_normalized_receipt_state_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_normalized_receipt_summary as _artifact_normalized_receipt_summary,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_normalized_resource_hash_contract_sql as _artifact_normalized_resource_hash_contract_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_normalized_text_scope_sql as _artifact_normalized_text_scope_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_optional_content_proof_sql as _artifact_optional_content_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_optional_metadata_fields_sql as _artifact_optional_metadata_fields_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_optional_metadata_sql as _artifact_optional_metadata_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_ordinary_proof_sql as _artifact_ordinary_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_preferred_candidate_ids_cte as _artifact_preferred_candidate_ids_cte,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_profile_absence_sql as _artifact_profile_absence_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_projected_content_proof_resources as _artifact_projected_content_proof_resources,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_projected_retained_resources as _artifact_projected_retained_resources,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_proof_hash_identity_sql as _artifact_proof_hash_identity_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_publication_identity_sql as _artifact_publication_identity_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_publication_metadata_hash_sql as _artifact_publication_metadata_hash_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_publication_parameters as _artifact_publication_parameters,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_publish_eligibility_metadata_columns as _artifact_publish_eligibility_metadata_columns,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_published_alias_reconciliation_join_sql as _artifact_published_alias_reconciliation_join_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_published_alias_scope_ctes as _artifact_published_alias_scope_ctes,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_raw_completion_proof_sql as _artifact_raw_completion_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_requested_candidate_endpoint_ids_cte as _artifact_requested_candidate_endpoint_ids_cte,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_requested_endpoint_ids_cte as _artifact_requested_endpoint_ids_cte,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_resource_batch_insert_sql as _artifact_resource_batch_insert_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_resource_batch_projection_sql as _artifact_resource_batch_projection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_resource_batch_select_sql as _artifact_resource_batch_select_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_resource_count_keys_sql as _artifact_resource_count_keys_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_resource_header_relation as _artifact_resource_header_relation,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_resource_input_relation as _artifact_resource_input_relation,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_reviewed_candidate_eligibility_sql as _artifact_reviewed_candidate_eligibility_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_reviewed_root_policy_sql as _artifact_reviewed_root_policy_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_safe_publication_metadata_sql as _artifact_safe_publication_metadata_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_seal_receipt_consistent_sql as _artifact_seal_receipt_consistent_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_selected_dataset_metadata_cte as _artifact_selected_dataset_metadata_cte,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_selected_dataset_projection_ctes as _artifact_selected_dataset_projection_ctes,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_selected_dataset_receipt_ctes as _artifact_selected_dataset_receipt_ctes,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_selected_endpoint_bindings_cte as _artifact_selected_endpoint_bindings_cte,
)
from process.importers.provider_directory.artifact_sql import _artifact_selection_receipt as _artifact_selection_receipt
from process.importers.provider_directory.artifact_sql import (
    _artifact_selection_receipt_update_sql as _artifact_selection_receipt_update_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_semantic_content_proof_valid_sql as _artifact_semantic_content_proof_valid_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_semantic_legacy_proof_sql as _artifact_semantic_legacy_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_semantic_scope_valid_sql as _artifact_semantic_scope_valid_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_semantic_union_valid_sql as _artifact_semantic_union_valid_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_serving_alias_exclusion_sql as _artifact_serving_alias_exclusion_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_single_root_coverage_sql as _artifact_single_root_coverage_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_source_contract_body_sql as _artifact_source_contract_body_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_source_contract_sql as _artifact_source_contract_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_source_id_list_sql as _artifact_source_id_list_sql,
)
from process.importers.provider_directory.artifact_sql import _artifact_source_policy_sql as _artifact_source_policy_sql
from process.importers.provider_directory.artifact_sql import (
    _artifact_source_summary_candidate_sql as _artifact_source_summary_candidate_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_standard_retained_resources as _artifact_standard_retained_resources,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_stored_content_proof_sql as _artifact_stored_content_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_admission_summary_sql as _artifact_subset_admission_summary_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_candidate_eligibility_sql as _artifact_subset_candidate_eligibility_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_completion_proof_authority_sql as _artifact_subset_completion_proof_authority_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_parent_coverage_sql as _artifact_subset_parent_coverage_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_parent_diagnostics_sql as _artifact_subset_parent_diagnostics_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_parent_pair_sql as _artifact_subset_parent_pair_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_parent_proof_sql as _artifact_subset_parent_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_parent_replay_sql as _artifact_subset_parent_replay_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_single_branch_sql as _artifact_subset_single_branch_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_single_root_proof_sql as _artifact_subset_single_root_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_source_fixed_sql as _artifact_subset_source_fixed_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_source_identity_sql as _artifact_subset_source_identity_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_source_resources_sql as _artifact_subset_source_resources_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_source_urls_sql as _artifact_subset_source_urls_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_subset_twin_branch_sql as _artifact_subset_twin_branch_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_twin_proof_equality_sql as _artifact_twin_proof_equality_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_validated_candidate_alias_join_sql as _artifact_validated_candidate_alias_join_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _drop_address_corroboration_sql as _drop_address_corroboration_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _legacy_publication_proof_sql as _legacy_publication_proof_sql,
)
from process.importers.provider_directory.artifact_sql import _location_candidates_cte as _location_candidates_cte
from process.importers.provider_directory.artifact_sql import _location_key_batch_ctes as _location_key_batch_ctes
from process.importers.provider_directory.artifact_sql import (
    _location_key_batch_update_sql as _location_key_batch_update_sql,
)
from process.importers.provider_directory.artifact_sql import _location_resolved_ctes as _location_resolved_ctes
from process.importers.provider_directory.artifact_sql import (
    _location_resolved_fields_sql as _location_resolved_fields_sql,
)
from process.importers.provider_directory.artifact_sql import _location_scope_clauses as _location_scope_clauses
from process.importers.provider_directory.artifact_sql import _location_seen_clause as _location_seen_clause
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_artifact_dataset_selection_sql as _provider_directory_artifact_dataset_selection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_artifact_payload_column_sql as _provider_directory_artifact_payload_column_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_artifact_projection_count_sql as _provider_directory_artifact_projection_count_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_artifact_projection_values as _provider_directory_artifact_projection_values,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_artifact_resource_insert_sql as _provider_directory_artifact_resource_insert_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_artifact_resource_select_sql as _provider_directory_artifact_resource_select_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_artifact_source_insert_sql as _provider_directory_artifact_source_insert_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_artifact_source_projection_sql as _provider_directory_artifact_source_projection_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_artifact_source_select_sql as _provider_directory_artifact_source_select_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_location_address_scope_sql as _provider_directory_location_address_scope_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_location_coordinate_batch_body as _provider_directory_location_coordinate_batch_body,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_location_coordinate_scopes as _provider_directory_location_coordinate_scopes,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_location_coordinate_sql_map as _provider_directory_location_coordinate_sql_map,
)
from process.importers.provider_directory.artifact_sql import (
    _provider_directory_location_coordinate_where_sql as _provider_directory_location_coordinate_where_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _sealed_artifact_selection_receipt_proof as _sealed_artifact_selection_receipt_proof,
)
from process.importers.provider_directory.artifact_sql import (
    _sealed_publication_proof_sql as _sealed_publication_proof_sql,
)
from process.importers.provider_directory.artifact_sql import (
    provider_directory_address_corroboration_select_sql as provider_directory_address_corroboration_select_sql,
)
from process.importers.provider_directory.artifact_sql import (
    provider_directory_address_corroboration_sql as provider_directory_address_corroboration_sql,
)
from process.importers.provider_directory.artifact_sql import (
    provider_directory_address_key_batch_sql as provider_directory_address_key_batch_sql,
)
from process.importers.provider_directory.artifact_sql import (
    provider_directory_location_address_key_batch_sql as provider_directory_location_address_key_batch_sql,
)
from process.importers.provider_directory.artifact_sql import (
    provider_directory_location_address_key_sql as provider_directory_location_address_key_sql,
)
from process.importers.provider_directory.artifact_sql import (
    provider_directory_location_coordinate_batch_sql as provider_directory_location_coordinate_batch_sql,
)
from process.importers.provider_directory.artifact_sql.corroboration_sql import overlay_schema as overlay_schema
from process.importers.provider_directory.artifacts import (
    _CANDIDATE_ARTIFACT_METRIC_BY_TARGET as _CANDIDATE_ARTIFACT_METRIC_BY_TARGET,
)
from process.importers.provider_directory.artifacts import (
    _PROFILE_DELTA_RECEIPT_INSERT_SQL as _PROFILE_DELTA_RECEIPT_INSERT_SQL,
)
from process.importers.provider_directory.artifacts import (
    _PROFILE_DELTA_SERVING_UPDATE_SQL as _PROFILE_DELTA_SERVING_UPDATE_SQL,
)
from process.importers.provider_directory.artifacts import (
    ProviderDirectoryArtifactBundle as ProviderDirectoryArtifactBundle,
)
from process.importers.provider_directory.artifacts import (
    _acquire_provider_directory_artifact_build_lock as _acquire_provider_directory_artifact_build_lock,
)
from process.importers.provider_directory.artifacts import (
    _acquire_provider_directory_artifact_cutover_lock as _acquire_provider_directory_artifact_cutover_lock,
)
from process.importers.provider_directory.artifacts import (
    _acquire_provider_directory_artifact_target_lock as _acquire_provider_directory_artifact_target_lock,
)
from process.importers.provider_directory.artifacts import (
    _add_profile_cutover_forecast_layouts as _add_profile_cutover_forecast_layouts,
)
from process.importers.provider_directory.artifacts import (
    _address_corroboration_network_metrics as _address_corroboration_network_metrics,
)
from process.importers.provider_directory.artifacts import (
    _address_corroboration_publication_metrics as _address_corroboration_publication_metrics,
)
from process.importers.provider_directory.artifacts import _admit_artifact_scope_totals as _admit_artifact_scope_totals
from process.importers.provider_directory.artifacts import (
    _aggregate_dataset_serving_relation_proofs as _aggregate_dataset_serving_relation_proofs,
)
from process.importers.provider_directory.artifacts import (
    _analyze_artifact_scope_table as _analyze_artifact_scope_table,
)
from process.importers.provider_directory.artifacts import _AppliedProfileDeltaRows as _AppliedProfileDeltaRows
from process.importers.provider_directory.artifacts import (
    _apply_locked_provider_directory_artifact_bundle as _apply_locked_provider_directory_artifact_bundle,
)
from process.importers.provider_directory.artifacts import (
    _apply_prepared_artifact_bundle_in_transaction as _apply_prepared_artifact_bundle_in_transaction,
)
from process.importers.provider_directory.artifacts import (
    _apply_profile_delta_target_rows as _apply_profile_delta_target_rows,
)
from process.importers.provider_directory.artifacts import (
    _apply_provider_directory_profile_delta as _apply_provider_directory_profile_delta,
)
from process.importers.provider_directory.artifacts import (
    _apply_provider_directory_profile_delta_rows as _apply_provider_directory_profile_delta_rows,
)
from process.importers.provider_directory.artifacts import (
    _artifact_candidate_proof_fields as _artifact_candidate_proof_fields,
)
from process.importers.provider_directory.artifacts import (
    _artifact_completion_state_from_row as _artifact_completion_state_from_row,
)
from process.importers.provider_directory.artifacts import _artifact_content_proof as _artifact_content_proof
from process.importers.provider_directory.artifacts import (
    _artifact_current_source_scope_hashes as _artifact_current_source_scope_hashes,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_authority_state_from_row as _artifact_dataset_authority_state_from_row,
)
from process.importers.provider_directory.artifacts import _artifact_dataset_for_source as _artifact_dataset_for_source
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_profile_violations as _artifact_dataset_profile_violations,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_profiles_from_row as _artifact_dataset_profiles_from_row,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_projection_batches as _artifact_dataset_projection_batches,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_root_policy as _artifact_dataset_root_policy,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_row_verification_fields as _artifact_dataset_row_verification_fields,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_rows_by_source as _artifact_dataset_rows_by_source,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_scoped_state_from_row as _artifact_dataset_scoped_state_from_row,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_selection_from_row as _artifact_dataset_selection_from_row,
)
from process.importers.provider_directory.artifacts import _artifact_dataset_source_ids as _artifact_dataset_source_ids
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_source_summary_source_ids as _artifact_dataset_source_summary_source_ids,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_state_from_row as _artifact_dataset_state_from_row,
)
from process.importers.provider_directory.artifacts import (
    _artifact_dataset_verification_fields as _artifact_dataset_verification_fields,
)
from process.importers.provider_directory.artifacts import (
    _artifact_eligible_validated_ids as _artifact_eligible_validated_ids,
)
from process.importers.provider_directory.artifacts import (
    _artifact_endpoint_selection_identity as _artifact_endpoint_selection_identity,
)
from process.importers.provider_directory.artifacts import (
    _artifact_expected_verified_status as _artifact_expected_verified_status,
)
from process.importers.provider_directory.artifacts import (
    _artifact_fence_dataset_row_identity as _artifact_fence_dataset_row_identity,
)
from process.importers.provider_directory.artifacts import _artifact_fence_dataset_rows as _artifact_fence_dataset_rows
from process.importers.provider_directory.artifacts import _artifact_fence_for_dataset as _artifact_fence_for_dataset
from process.importers.provider_directory.artifacts import (
    _artifact_fence_selection_identity as _artifact_fence_selection_identity,
)
from process.importers.provider_directory.artifacts import _artifact_payload_relation as _artifact_payload_relation
from process.importers.provider_directory.artifacts import (
    _artifact_promotion_alias_from_row as _artifact_promotion_alias_from_row,
)
from process.importers.provider_directory.artifacts import (
    _artifact_promotion_source_contract as _artifact_promotion_source_contract,
)
from process.importers.provider_directory.artifacts import (
    _artifact_publication_metadata_hash_from_row as _artifact_publication_metadata_hash_from_row,
)
from process.importers.provider_directory.artifacts import (
    _artifact_resource_dataset_exact_projection as _artifact_resource_dataset_exact_projection,
)
from process.importers.provider_directory.artifacts import (
    _artifact_resource_materialization_context as _artifact_resource_materialization_context,
)
from process.importers.provider_directory.artifacts import (
    _artifact_resource_projection_batch as _artifact_resource_projection_batch,
)
from process.importers.provider_directory.artifacts import (
    _artifact_retained_resources_from_row as _artifact_retained_resources_from_row,
)
from process.importers.provider_directory.artifacts import (
    _artifact_reviewed_root_policy as _artifact_reviewed_root_policy,
)
from process.importers.provider_directory.artifacts import _artifact_scope_alias_counts as _artifact_scope_alias_counts
from process.importers.provider_directory.artifacts import (
    _artifact_scope_consumption_owners as _artifact_scope_consumption_owners,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_materialization_plan as _artifact_scope_materialization_plan,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_owner_from_row as _artifact_scope_owner_from_row,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_owner_relation_names as _artifact_scope_owner_relation_names,
)
from process.importers.provider_directory.artifacts import _artifact_scope_owner_rows as _artifact_scope_owner_rows
from process.importers.provider_directory.artifacts import _artifact_scope_pk_names as _artifact_scope_pk_names
from process.importers.provider_directory.artifacts import _artifact_scope_pk_sql as _artifact_scope_pk_sql
from process.importers.provider_directory.artifacts import (
    _artifact_scope_prior_coordinates as _artifact_scope_prior_coordinates,
)
from process.importers.provider_directory.artifacts import _artifact_scope_prior_owner as _artifact_scope_prior_owner
from process.importers.provider_directory.artifacts import (
    _artifact_scope_projection_plan as _artifact_scope_projection_plan,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_projection_summary as _artifact_scope_projection_summary,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_recovery_coordinates as _artifact_scope_recovery_coordinates,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_recovery_heap_fingerprint as _artifact_scope_recovery_heap_fingerprint,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_recovery_index_phase as _artifact_scope_recovery_index_phase,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_recovery_pk_shape as _artifact_scope_recovery_pk_shape,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_relation_identities as _artifact_scope_relation_identities,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_resource_datasets as _artifact_scope_resource_datasets,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_resource_pairs as _artifact_scope_resource_pairs,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_resource_rows as _artifact_scope_resource_rows,
)
from process.importers.provider_directory.artifacts import (
    _artifact_scope_scratch_projection as _artifact_scope_scratch_projection,
)
from process.importers.provider_directory.artifacts import _artifact_scope_source as _artifact_scope_source
from process.importers.provider_directory.artifacts import _artifact_scope_tokens as _artifact_scope_tokens
from process.importers.provider_directory.artifacts import _artifact_selection_snapshot as _artifact_selection_snapshot
from process.importers.provider_directory.artifacts import (
    _artifact_source_contract_json_value as _artifact_source_contract_json_value,
)
from process.importers.provider_directory.artifacts import (
    _artifact_source_contract_metadata_value as _artifact_source_contract_metadata_value,
)
from process.importers.provider_directory.artifacts import (
    _artifact_source_identity_fields as _artifact_source_identity_fields,
)
from process.importers.provider_directory.artifacts import (
    _artifact_source_scope_batches as _artifact_source_scope_batches,
)
from process.importers.provider_directory.artifacts import (
    _artifact_source_verification_contract as _artifact_source_verification_contract,
)
from process.importers.provider_directory.artifacts import (
    _artifact_source_with_subset_contract as _artifact_source_with_subset_contract,
)
from process.importers.provider_directory.artifacts import (
    _artifact_subset_contract_from_metadata as _artifact_subset_contract_from_metadata,
)
from process.importers.provider_directory.artifacts import (
    _artifact_target_dependency_violation as _artifact_target_dependency_violation,
)
from process.importers.provider_directory.artifacts import (
    _artifact_verification_field_map as _artifact_verification_field_map,
)
from process.importers.provider_directory.artifacts import (
    _artifact_verification_source_ids as _artifact_verification_source_ids,
)
from process.importers.provider_directory.artifacts import (
    _ArtifactScopeBatchProjectionPlan as _ArtifactScopeBatchProjectionPlan,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_candidate_universe as _assert_artifact_candidate_universe,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_dataset_content_proof as _assert_artifact_dataset_content_proof,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_dataset_selection_state as _assert_artifact_dataset_selection_state,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_endpoint_consistency as _assert_artifact_endpoint_consistency,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_fence_selection_unchanged as _assert_artifact_fence_selection_unchanged,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_resource_batches as _assert_artifact_resource_batches,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_scope_native_not_null as _assert_artifact_scope_native_not_null,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_scope_prior_owner as _assert_artifact_scope_prior_owner,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_scope_projection as _assert_artifact_scope_projection,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_scope_recovery_identity as _assert_artifact_scope_recovery_identity,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_scope_recovery_layouts as _assert_artifact_scope_recovery_layouts,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_scope_recovery_unreferenced as _assert_artifact_scope_recovery_unreferenced,
)
from process.importers.provider_directory.artifacts import _assert_artifact_scope_usage as _assert_artifact_scope_usage
from process.importers.provider_directory.artifacts import (
    _assert_artifact_scope_usage_in_transaction as _assert_artifact_scope_usage_in_transaction,
)
from process.importers.provider_directory.artifacts import (
    _assert_artifact_source_batches as _assert_artifact_source_batches,
)
from process.importers.provider_directory.artifacts import (
    _assert_candidate_artifact_bundle_complete as _assert_candidate_artifact_bundle_complete,
)
from process.importers.provider_directory.artifacts import (
    _assert_candidate_artifact_metrics_complete as _assert_candidate_artifact_metrics_complete,
)
from process.importers.provider_directory.artifacts import (
    _assert_candidate_artifact_stage_relations_complete as _assert_candidate_artifact_stage_relations_complete,
)
from process.importers.provider_directory.artifacts import (
    _assert_cms_npd_dedicated_candidate_promotion as _assert_cms_npd_dedicated_candidate_promotion,
)
from process.importers.provider_directory.artifacts import (
    _assert_locked_artifact_endpoint_state as _assert_locked_artifact_endpoint_state,
)
from process.importers.provider_directory.artifacts import (
    _assert_locked_artifact_fence_aliases as _assert_locked_artifact_fence_aliases,
)
from process.importers.provider_directory.artifacts import (
    _assert_locked_artifact_fence_datasets as _assert_locked_artifact_fence_datasets,
)
from process.importers.provider_directory.artifacts import (
    _assert_locked_artifact_source_contract as _assert_locked_artifact_source_contract,
)
from process.importers.provider_directory.artifacts import (
    _assert_no_resource_npi_candidates as _assert_no_resource_npi_candidates,
)
from process.importers.provider_directory.artifacts import (
    _assert_no_snapshot_npi_candidates as _assert_no_snapshot_npi_candidates,
)
from process.importers.provider_directory.artifacts import (
    _assert_prior_artifact_scope_owners_terminal as _assert_prior_artifact_scope_owners_terminal,
)
from process.importers.provider_directory.artifacts import _assert_profile_delta_stage as _assert_profile_delta_stage
from process.importers.provider_directory.artifacts import (
    _assert_profile_selection_matches_artifact_fence as _assert_profile_selection_matches_artifact_fence,
)
from process.importers.provider_directory.artifacts import (
    _assert_provider_directory_artifact_build_fence as _assert_provider_directory_artifact_build_fence,
)
from process.importers.provider_directory.artifacts import (
    _assert_provider_directory_artifact_scope_capacity as _assert_provider_directory_artifact_scope_capacity,
)
from process.importers.provider_directory.artifacts import (
    _assert_provider_directory_artifact_target_dependencies as _assert_provider_directory_artifact_target_dependencies,
)
from process.importers.provider_directory.artifacts import (
    _assert_provider_directory_logged_relation as _assert_provider_directory_logged_relation,
)
from process.importers.provider_directory.artifacts import (
    _assert_provider_directory_profile_delta_identity as _assert_provider_directory_profile_delta_identity,
)
from process.importers.provider_directory.artifacts import (
    _assert_reviewed_activation_ready as _assert_reviewed_activation_ready,
)
from process.importers.provider_directory.artifacts import (
    _assert_uhc_flex_profile_fence_ready as _assert_uhc_flex_profile_fence_ready,
)
from process.importers.provider_directory.artifacts import (
    _assert_validated_publication_candidate_fence as _assert_validated_publication_candidate_fence,
)
from process.importers.provider_directory.artifacts import (
    _attach_aggregate_source_summary_proof as _attach_aggregate_source_summary_proof,
)
from process.importers.provider_directory.artifacts import (
    _attach_artifact_fence_metrics as _attach_artifact_fence_metrics,
)
from process.importers.provider_directory.artifacts import (
    _attach_profile_selection_result as _attach_profile_selection_result,
)
from process.importers.provider_directory.artifacts import (
    _attested_profile_publication_fence as _attested_profile_publication_fence,
)
from process.importers.provider_directory.artifacts import (
    _backfill_staged_location_coordinates as _backfill_staged_location_coordinates,
)
from process.importers.provider_directory.artifacts import (
    _best_effort_drop_address_corroboration_stage as _best_effort_drop_address_corroboration_stage,
)
from process.importers.provider_directory.artifacts import (
    _bind_validated_publication_candidate as _bind_validated_publication_candidate,
)
from process.importers.provider_directory.artifacts import (
    _build_address_corroboration_stage as _build_address_corroboration_stage,
)
from process.importers.provider_directory.artifacts import _build_artifact_scope_pk as _build_artifact_scope_pk
from process.importers.provider_directory.artifacts import _build_location_key_record as _build_location_key_record
from process.importers.provider_directory.artifacts import (
    _candidate_artifact_deferred_relations as _candidate_artifact_deferred_relations,
)
from process.importers.provider_directory.artifacts import (
    _candidate_artifact_skip_reason as _candidate_artifact_skip_reason,
)
from process.importers.provider_directory.artifacts import (
    _capture_address_corroboration_fence as _capture_address_corroboration_fence,
)
from process.importers.provider_directory.artifacts import (
    _capture_provider_directory_artifact_promotion_identities as _capture_provider_directory_artifact_promotion_identities,
)
from process.importers.provider_directory.artifacts import (
    _checked_serialized_metadata_payload_bytes as _checked_serialized_metadata_payload_bytes,
)
from process.importers.provider_directory.artifacts import (
    _cleanup_failed_artifact_scope as _cleanup_failed_artifact_scope,
)
from process.importers.provider_directory.artifacts import (
    _clear_promoted_endpoint_dataset_retry_state as _clear_promoted_endpoint_dataset_retry_state,
)
from process.importers.provider_directory.artifacts import (
    _collect_artifact_target_dependency_violations as _collect_artifact_target_dependency_violations,
)
from process.importers.provider_directory.artifacts import (
    _collect_provider_directory_artifact_stage as _collect_provider_directory_artifact_stage,
)
from process.importers.provider_directory.artifacts import (
    _configure_provider_directory_artifact_promotion as _configure_provider_directory_artifact_promotion,
)
from process.importers.provider_directory.artifacts import (
    _create_artifact_scope_layouts as _create_artifact_scope_layouts,
)
from process.importers.provider_directory.artifacts import (
    _create_artifact_scope_layouts_rows as _create_artifact_scope_layouts_rows,
)
from process.importers.provider_directory.artifacts import (
    _create_provider_directory_address_corroboration_indexes as _create_provider_directory_address_corroboration_indexes,
)
from process.importers.provider_directory.artifacts import (
    _create_provider_directory_artifact_scope_layout as _create_provider_directory_artifact_scope_layout,
)
from process.importers.provider_directory.artifacts import (
    _create_recovery_artifact_scope_layouts as _create_recovery_artifact_scope_layouts,
)
from process.importers.provider_directory.artifacts import (
    _current_artifact_dataset_source_summary_candidate as _current_artifact_dataset_source_summary_candidate,
)
from process.importers.provider_directory.artifacts import (
    _current_artifact_scope_owner as _current_artifact_scope_owner,
)
from process.importers.provider_directory.artifacts import _current_profile_dataset_map as _current_profile_dataset_map
from process.importers.provider_directory.artifacts import (
    _current_published_artifact_dataset_ids as _current_published_artifact_dataset_ids,
)
from process.importers.provider_directory.artifacts import (
    _cutover_provider_directory_artifact_sources as _cutover_provider_directory_artifact_sources,
)
from process.importers.provider_directory.artifacts import (
    _cutover_provider_directory_artifact_stage as _cutover_provider_directory_artifact_stage,
)
from process.importers.provider_directory.artifacts import (
    _dataset_affiliation_organization_aggregate_proof as _dataset_affiliation_organization_aggregate_proof,
)
from process.importers.provider_directory.artifacts import (
    _dataset_network_plan_aggregate_proof as _dataset_network_plan_aggregate_proof,
)
from process.importers.provider_directory.artifacts import (
    _delete_endpoint_dataset_retry_state as _delete_endpoint_dataset_retry_state,
)
from process.importers.provider_directory.artifacts import (
    _discover_provider_directory_artifact_scope_tables as _discover_provider_directory_artifact_scope_tables,
)
from process.importers.provider_directory.artifacts import (
    _drain_artifact_scope_cleanup as _drain_artifact_scope_cleanup,
)
from process.importers.provider_directory.artifacts import _drop_artifact_scope_tables as _drop_artifact_scope_tables
from process.importers.provider_directory.artifacts import (
    _execute_admitted_artifact_resource_batch as _execute_admitted_artifact_resource_batch,
)
from process.importers.provider_directory.artifacts import (
    _execute_artifact_resource_batch as _execute_artifact_resource_batch,
)
from process.importers.provider_directory.artifacts import (
    _execute_artifact_source_batch as _execute_artifact_source_batch,
)
from process.importers.provider_directory.artifacts import (
    _existing_artifact_dataset_source_summary as _existing_artifact_dataset_source_summary,
)
from process.importers.provider_directory.artifacts import (
    _expand_reviewed_artifact_promotion_aliases as _expand_reviewed_artifact_promotion_aliases,
)
from process.importers.provider_directory.artifacts import (
    _expected_artifact_fence_dataset_identity as _expected_artifact_fence_dataset_identity,
)
from process.importers.provider_directory.artifacts import (
    _fence_source_endpoint_tuples as _fence_source_endpoint_tuples,
)
from process.importers.provider_directory.artifacts import (
    _finalize_provider_directory_profile_delta_scratch as _finalize_provider_directory_profile_delta_scratch,
)
from process.importers.provider_directory.artifacts import (
    _finish_artifact_scope_indexes as _finish_artifact_scope_indexes,
)
from process.importers.provider_directory.artifacts import (
    _finish_provider_directory_artifact_delta_cutover as _finish_provider_directory_artifact_delta_cutover,
)
from process.importers.provider_directory.artifacts import (
    _finish_provider_directory_prepared_stage as _finish_provider_directory_prepared_stage,
)
from process.importers.provider_directory.artifacts import (
    _finish_provider_directory_profile_delta as _finish_provider_directory_profile_delta,
)
from process.importers.provider_directory.artifacts import (
    _generic_artifact_content_proof as _generic_artifact_content_proof,
)
from process.importers.provider_directory.artifacts import _has_address_canon_functions as _has_address_canon_functions
from process.importers.provider_directory.artifacts import (
    _has_dataset_publication_followup_trigger as _has_dataset_publication_followup_trigger,
)
from process.importers.provider_directory.artifacts import _has_location_key_change as _has_location_key_change
from process.importers.provider_directory.artifacts import (
    _has_nonnegative_profile_delta_counts as _has_nonnegative_profile_delta_counts,
)
from process.importers.provider_directory.artifacts import (
    _has_provider_directory_profile_delta_replay as _has_provider_directory_profile_delta_replay,
)
from process.importers.provider_directory.artifacts import (
    _has_validated_artifact_verification_profile as _has_validated_artifact_verification_profile,
)
from process.importers.provider_directory.artifacts import (
    _hydrate_legacy_artifact_dataset_rows as _hydrate_legacy_artifact_dataset_rows,
)
from process.importers.provider_directory.artifacts import (
    _insert_artifact_source_batch as _insert_artifact_source_batch,
)
from process.importers.provider_directory.artifacts import (
    _insert_profile_delta_receipt as _insert_profile_delta_receipt,
)
from process.importers.provider_directory.artifacts import (
    _insert_projected_artifact_resource_batch as _insert_projected_artifact_resource_batch,
)
from process.importers.provider_directory.artifacts import (
    _install_provider_directory_prepared_stage as _install_provider_directory_prepared_stage,
)
from process.importers.provider_directory.artifacts import (
    _is_artifact_bundle_promotion_committed as _is_artifact_bundle_promotion_committed,
)
from process.importers.provider_directory.artifacts import (
    _is_artifact_cursor_continuing as _is_artifact_cursor_continuing,
)
from process.importers.provider_directory.artifacts import (
    _is_artifact_fence_dataset_row_exact as _is_artifact_fence_dataset_row_exact,
)
from process.importers.provider_directory.artifacts import (
    _is_artifact_incumbent_superseded as _is_artifact_incumbent_superseded,
)
from process.importers.provider_directory.artifacts import (
    _is_artifact_resource_iteration_continuing as _is_artifact_resource_iteration_continuing,
)
from process.importers.provider_directory.artifacts import (
    _is_artifact_scope_recovery_referenced as _is_artifact_scope_recovery_referenced,
)
from process.importers.provider_directory.artifacts import (
    _is_artifact_source_endpoint_cutover_committed as _is_artifact_source_endpoint_cutover_committed,
)
from process.importers.provider_directory.artifacts import (
    _is_artifact_source_verification_profile_present as _is_artifact_source_verification_profile_present,
)
from process.importers.provider_directory.artifacts import (
    _is_dataset_relation_only_artifact_target as _is_dataset_relation_only_artifact_target,
)
from process.importers.provider_directory.artifacts import (
    _is_delta_affected_stage_incomplete as _is_delta_affected_stage_incomplete,
)
from process.importers.provider_directory.artifacts import (
    _is_delta_affected_stage_invalid as _is_delta_affected_stage_invalid,
)
from process.importers.provider_directory.artifacts import (
    _is_delta_evidence_stage_invalid as _is_delta_evidence_stage_invalid,
)
from process.importers.provider_directory.artifacts import (
    _is_delta_profile_stage_invalid as _is_delta_profile_stage_invalid,
)
from process.importers.provider_directory.artifacts import (
    _is_existing_source_summary_outcome_proof as _is_existing_source_summary_outcome_proof,
)
from process.importers.provider_directory.artifacts import (
    _is_expected_profile_followup_dataset as _is_expected_profile_followup_dataset,
)
from process.importers.provider_directory.artifacts import (
    _is_generic_catalog_authority_exact as _is_generic_catalog_authority_exact,
)
from process.importers.provider_directory.artifacts import (
    _is_generic_publication_authority_exact as _is_generic_publication_authority_exact,
)
from process.importers.provider_directory.artifacts import _is_initial_cutover_resolved as _is_initial_cutover_resolved
from process.importers.provider_directory.artifacts import (
    _is_legacy_twin_publication_authority_exact as _is_legacy_twin_publication_authority_exact,
)
from process.importers.provider_directory.artifacts import (
    _is_profile_delta_geometry_matching as _is_profile_delta_geometry_matching,
)
from process.importers.provider_directory.artifacts import (
    _is_profile_delta_receipt_matching as _is_profile_delta_receipt_matching,
)
from process.importers.provider_directory.artifacts import (
    _is_profile_delta_receipt_replay as _is_profile_delta_receipt_replay,
)
from process.importers.provider_directory.artifacts import (
    _is_profile_delta_serving_committed as _is_profile_delta_serving_committed,
)
from process.importers.provider_directory.artifacts import (
    _is_provider_directory_artifact_cutover_retryable as _is_provider_directory_artifact_cutover_retryable,
)
from process.importers.provider_directory.artifacts import (
    _is_provider_directory_artifact_promotion_committed as _is_provider_directory_artifact_promotion_committed,
)
from process.importers.provider_directory.artifacts import (
    _is_provider_directory_corroboration_artifact_published as _is_provider_directory_corroboration_artifact_published,
)
from process.importers.provider_directory.artifacts import (
    _is_provider_directory_dataset_cutover_committed as _is_provider_directory_dataset_cutover_committed,
)
from process.importers.provider_directory.artifacts import (
    _is_provider_directory_profile_delta_committed as _is_provider_directory_profile_delta_committed,
)
from process.importers.provider_directory.artifacts import (
    _is_retained_cutover_forecast_matching as _is_retained_cutover_forecast_matching,
)
from process.importers.provider_directory.artifacts import (
    _is_reviewed_publication_authority_exact as _is_reviewed_publication_authority_exact,
)
from process.importers.provider_directory.artifacts import (
    _is_reviewed_subset_source_metadata as _is_reviewed_subset_source_metadata,
)
from process.importers.provider_directory.artifacts import (
    _is_summary_relation_proof_exact as _is_summary_relation_proof_exact,
)
from process.importers.provider_directory.artifacts import _is_table_present as _is_table_present
from process.importers.provider_directory.artifacts import (
    _is_validated_publication_authority_exact as _is_validated_publication_authority_exact,
)
from process.importers.provider_directory.artifacts import (
    _is_validated_publication_identity_exact as _is_validated_publication_identity_exact,
)
from process.importers.provider_directory.artifacts import (
    _is_validated_publication_incumbent_exact as _is_validated_publication_incumbent_exact,
)
from process.importers.provider_directory.artifacts import _location_canonical_fields as _location_canonical_fields
from process.importers.provider_directory.artifacts import _location_key_inputs as _location_key_inputs
from process.importers.provider_directory.artifacts import (
    _lock_and_verify_artifact_dataset_fence as _lock_and_verify_artifact_dataset_fence,
)
from process.importers.provider_directory.artifacts import _lock_artifact_cutover_fence as _lock_artifact_cutover_fence
from process.importers.provider_directory.artifacts import _lock_artifact_fence_aliases as _lock_artifact_fence_aliases
from process.importers.provider_directory.artifacts import (
    _lock_artifact_fence_endpoint_advisories as _lock_artifact_fence_endpoint_advisories,
)
from process.importers.provider_directory.artifacts import (
    _lock_artifact_fence_endpoints as _lock_artifact_fence_endpoints,
)
from process.importers.provider_directory.artifacts import (
    _lock_dataset_serving_relation_build as _lock_dataset_serving_relation_build,
)
from process.importers.provider_directory.artifacts import (
    _lock_profile_delta_checkpoint as _lock_profile_delta_checkpoint,
)
from process.importers.provider_directory.artifacts import (
    _lock_profile_delta_relations as _lock_profile_delta_relations,
)
from process.importers.provider_directory.artifacts import (
    _lock_provider_directory_artifact_bundle_targets as _lock_provider_directory_artifact_bundle_targets,
)
from process.importers.provider_directory.artifacts import (
    _lock_provider_directory_artifact_live_tables as _lock_provider_directory_artifact_live_tables,
)
from process.importers.provider_directory.artifacts import (
    _lock_provider_directory_artifact_tables as _lock_provider_directory_artifact_tables,
)
from process.importers.provider_directory.artifacts import (
    _lock_source_publication_controls as _lock_source_publication_controls,
)
from process.importers.provider_directory.artifacts import _locked_artifact_dataset_ids as _locked_artifact_dataset_ids
from process.importers.provider_directory.artifacts import _locked_dataset_rows_by_id as _locked_dataset_rows_by_id
from process.importers.provider_directory.artifacts import (
    _locked_finalized_retry_cleanup_dataset_ids as _locked_finalized_retry_cleanup_dataset_ids,
)
from process.importers.provider_directory.artifacts import _log_artifact_resource_batch as _log_artifact_resource_batch
from process.importers.provider_directory.artifacts import (
    _match_provider_directory_artifact_promotion as _match_provider_directory_artifact_promotion,
)
from process.importers.provider_directory.artifacts import (
    _materialize_artifact_resource_waves as _materialize_artifact_resource_waves,
)
from process.importers.provider_directory.artifacts import (
    _materialize_artifact_scope_payload as _materialize_artifact_scope_payload,
)
from process.importers.provider_directory.artifacts import (
    _materialize_artifact_scope_plan as _materialize_artifact_scope_plan,
)
from process.importers.provider_directory.artifacts import (
    _materialize_artifact_scope_tables as _materialize_artifact_scope_tables,
)
from process.importers.provider_directory.artifacts import (
    _materialize_provider_directory_artifact_resource_dataset as _materialize_provider_directory_artifact_resource_dataset,
)
from process.importers.provider_directory.artifacts import (
    _materialize_provider_directory_artifact_resource_scope as _materialize_provider_directory_artifact_resource_scope,
)
from process.importers.provider_directory.artifacts import (
    _materialize_provider_directory_artifact_source_scope as _materialize_provider_directory_artifact_source_scope,
)
from process.importers.provider_directory.artifacts import _next_artifact_resource_id as _next_artifact_resource_id
from process.importers.provider_directory.artifacts import (
    _normalize_provider_directory_artifact_stages as _normalize_provider_directory_artifact_stages,
)
from process.importers.provider_directory.artifacts import (
    _observe_provider_directory_artifact_promotion_revisions as _observe_provider_directory_artifact_promotion_revisions,
)
from process.importers.provider_directory.artifacts import (
    _ordered_provider_directory_artifact_bundle as _ordered_provider_directory_artifact_bundle,
)
from process.importers.provider_directory.artifacts import _owned_artifact_scope_name as _owned_artifact_scope_name
from process.importers.provider_directory.artifacts import (
    _persist_provider_directory_profile_cutover_forecast as _persist_provider_directory_profile_cutover_forecast,
)
from process.importers.provider_directory.artifacts import (
    _populate_address_corroboration_stage as _populate_address_corroboration_stage,
)
from process.importers.provider_directory.artifacts import (
    _preflight_provider_directory_artifact_scope_capacity as _preflight_provider_directory_artifact_scope_capacity,
)
from process.importers.provider_directory.artifacts import (
    _prepare_artifact_bundle_from_fence as _prepare_artifact_bundle_from_fence,
)
from process.importers.provider_directory.artifacts import (
    _prepare_artifact_publication_fence as _prepare_artifact_publication_fence,
)
from process.importers.provider_directory.artifacts import (
    _prepare_profile_delta_capacity as _prepare_profile_delta_capacity,
)
from process.importers.provider_directory.artifacts import (
    _prepare_provider_directory_artifact_stage as _prepare_provider_directory_artifact_stage,
)
from process.importers.provider_directory.artifacts import (
    _prepared_address_corroboration_result as _prepared_address_corroboration_result,
)
from process.importers.provider_directory.artifacts import (
    _profile_cutover_actual_scalars as _profile_cutover_actual_scalars,
)
from process.importers.provider_directory.artifacts import _profile_cutover_forecast as _profile_cutover_forecast
from process.importers.provider_directory.artifacts import (
    _profile_cutover_forecast_payload as _profile_cutover_forecast_payload,
)
from process.importers.provider_directory.artifacts import _profile_cutover_hash_domain as _profile_cutover_hash_domain
from process.importers.provider_directory.artifacts import _profile_cutover_hashes as _profile_cutover_hashes
from process.importers.provider_directory.artifacts import _profile_cutover_layout_pair as _profile_cutover_layout_pair
from process.importers.provider_directory.artifacts import _profile_cutover_lock_count as _profile_cutover_lock_count
from process.importers.provider_directory.artifacts import (
    _profile_cutover_metadata_input as _profile_cutover_metadata_input,
)
from process.importers.provider_directory.artifacts import (
    _profile_cutover_metadata_layouts as _profile_cutover_metadata_layouts,
)
from process.importers.provider_directory.artifacts import (
    _profile_cutover_metadata_payload_bytes as _profile_cutover_metadata_payload_bytes,
)
from process.importers.provider_directory.artifacts import (
    _profile_cutover_metadata_projection as _profile_cutover_metadata_projection,
)
from process.importers.provider_directory.artifacts import (
    _profile_cutover_metadata_toast_counts as _profile_cutover_metadata_toast_counts,
)
from process.importers.provider_directory.artifacts import _profile_cutover_observation as _profile_cutover_observation
from process.importers.provider_directory.artifacts import (
    _profile_cutover_receipt_parts as _profile_cutover_receipt_parts,
)
from process.importers.provider_directory.artifacts import _profile_cutover_refs as _profile_cutover_refs
from process.importers.provider_directory.artifacts import (
    _profile_cutover_target_layouts as _profile_cutover_target_layouts,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_commit_receipt_values as _profile_delta_commit_receipt_values,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_cutover_actual as _profile_delta_cutover_actual,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_cutover_actual_values as _profile_delta_cutover_actual_values,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_cutover_wal_bytes as _profile_delta_cutover_wal_bytes,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_deletion_projection as _profile_delta_deletion_projection,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_evidence_deletion as _profile_delta_evidence_deletion,
)
from process.importers.provider_directory.artifacts import _profile_delta_locked_state as _profile_delta_locked_state
from process.importers.provider_directory.artifacts import (
    _profile_delta_profile_deletion as _profile_delta_profile_deletion,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_receipt_values as _profile_delta_receipt_values,
)
from process.importers.provider_directory.artifacts import _profile_delta_relation_refs as _profile_delta_relation_refs
from process.importers.provider_directory.artifacts import _profile_delta_relations as _profile_delta_relations
from process.importers.provider_directory.artifacts import (
    _profile_delta_serving_update_values as _profile_delta_serving_update_values,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_serving_values as _profile_delta_serving_values,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_target_bytes_after as _profile_delta_target_bytes_after,
)
from process.importers.provider_directory.artifacts import (
    _profile_delta_target_wal_start_lsn as _profile_delta_target_wal_start_lsn,
)
from process.importers.provider_directory.artifacts import (
    _profile_evidence_cutover_input as _profile_evidence_cutover_input,
)
from process.importers.provider_directory.artifacts import (
    _profile_target_cutover_input as _profile_target_cutover_input,
)
from process.importers.provider_directory.artifacts import (
    _profile_target_cutover_projection as _profile_target_cutover_projection,
)
from process.importers.provider_directory.artifacts import _profile_toast_chunk_sql as _profile_toast_chunk_sql
from process.importers.provider_directory.artifacts import (
    _profile_toast_column_queries as _profile_toast_column_queries,
)
from process.importers.provider_directory.artifacts import _ProfileDeltaLockedState as _ProfileDeltaLockedState
from process.importers.provider_directory.artifacts import _ProfileDeltaRelations as _ProfileDeltaRelations
from process.importers.provider_directory.artifacts import _ProfileDeltaTargetBytes as _ProfileDeltaTargetBytes
from process.importers.provider_directory.artifacts import (
    _project_artifact_batch_capacity as _project_artifact_batch_capacity,
)
from process.importers.provider_directory.artifacts import (
    _promote_provider_directory_artifact_bundle as _promote_provider_directory_artifact_bundle,
)
from process.importers.provider_directory.artifacts import (
    _promote_provider_directory_artifact_bundle_transaction as _promote_provider_directory_artifact_bundle_transaction,
)
from process.importers.provider_directory.artifacts import (
    _promote_provider_directory_artifact_datasets as _promote_provider_directory_artifact_datasets,
)
from process.importers.provider_directory.artifacts import (
    _promote_provider_directory_artifact_stage as _promote_provider_directory_artifact_stage,
)
from process.importers.provider_directory.artifacts import (
    _promote_provider_directory_artifact_stage_transaction as _promote_provider_directory_artifact_stage_transaction,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_active_artifact_dataset_transaction as _provider_directory_active_artifact_dataset_transaction,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_build_guard as _provider_directory_artifact_build_guard,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_bundle_context as _provider_directory_artifact_bundle_context,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_bundle_scope as _provider_directory_artifact_bundle_scope,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_dataset_from_row as _provider_directory_artifact_dataset_from_row,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_dataset_scope as _provider_directory_artifact_dataset_scope,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_promotion_readback as _provider_directory_artifact_promotion_readback,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_relation_scope as _provider_directory_artifact_relation_scope,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_resource_exact_projection as _provider_directory_artifact_resource_exact_projection,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_resource_types as _provider_directory_artifact_resource_types,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_batch_size as _provider_directory_artifact_scope_batch_size,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_exact_projection as _provider_directory_artifact_scope_exact_projection,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_guard as _provider_directory_artifact_scope_guard,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_projection as _provider_directory_artifact_scope_projection,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_row_limit as _provider_directory_artifact_scope_row_limit,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_table_name as _provider_directory_artifact_scope_table_name,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_table_prefix as _provider_directory_artifact_scope_table_prefix,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_table_sql as _provider_directory_artifact_scope_table_sql,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_workers as _provider_directory_artifact_scope_workers,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_source_exact_projection as _provider_directory_artifact_source_exact_projection,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_transaction_timeout_seconds as _provider_directory_artifact_transaction_timeout_seconds,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_database_pool_capacity as _provider_directory_database_pool_capacity,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_dataset_artifact_targets as _provider_directory_dataset_artifact_targets,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_dataset_followup as _provider_directory_dataset_followup,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_global_profile_followup as _provider_directory_global_profile_followup,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_positive_config as _provider_directory_positive_config,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_prepared_stage_relations as _provider_directory_prepared_stage_relations,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_current_wal_bytes as _provider_directory_profile_current_wal_bytes,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_cutover_layout_payload as _provider_directory_profile_cutover_layout_payload,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_cutover_receipt_identity as _provider_directory_profile_cutover_receipt_identity,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_delta_capacity_projection as _provider_directory_profile_delta_capacity_projection,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_delta_counts as _provider_directory_profile_delta_counts,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_delta_stage_identities as _provider_directory_profile_delta_stage_identities,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_replay_publish_metrics as _provider_directory_profile_replay_publish_metrics,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_resource_scope_fence as _provider_directory_profile_resource_scope_fence,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_selection_catalog as _provider_directory_profile_selection_catalog,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_toast_chunk_count as _provider_directory_profile_toast_chunk_count,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_relation_attribute as _provider_directory_relation_attribute,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_relation_oid as _provider_directory_relation_oid,
)
from process.importers.provider_directory.artifacts import (
    _publish_artifact_bundle_from_fence as _publish_artifact_bundle_from_fence,
)
from process.importers.provider_directory.artifacts import (
    _publish_attested_provider_directory_profile as _publish_attested_provider_directory_profile,
)
from process.importers.provider_directory.artifacts import (
    _publish_attested_provider_directory_profile_build as _publish_attested_provider_directory_profile_build,
)
from process.importers.provider_directory.artifacts import (
    _publish_current_attested_provider_directory_profile as _publish_current_attested_provider_directory_profile,
)
from process.importers.provider_directory.artifacts import (
    _publish_current_dataset_relation_artifacts as _publish_current_dataset_relation_artifacts,
)
from process.importers.provider_directory.artifacts import (
    _publish_provider_directory_dataset_artifacts as _publish_provider_directory_dataset_artifacts,
)
from process.importers.provider_directory.artifacts import (
    _publish_selected_provider_directory_artifacts as _publish_selected_provider_directory_artifacts,
)
from process.importers.provider_directory.artifacts import (
    _publish_validated_artifact_dataset as _publish_validated_artifact_dataset,
)
from process.importers.provider_directory.artifacts import (
    _reap_provider_directory_artifact_scope_tables as _reap_provider_directory_artifact_scope_tables,
)
from process.importers.provider_directory.artifacts import (
    _rebuild_current_dataset_serving_relations as _rebuild_current_dataset_serving_relations,
)
from process.importers.provider_directory.artifacts import (
    _rebuild_one_current_dataset_artifacts as _rebuild_one_current_dataset_artifacts,
)
from process.importers.provider_directory.artifacts import (
    _rebuild_one_current_dataset_relation_set as _rebuild_one_current_dataset_relation_set,
)
from process.importers.provider_directory.artifacts import (
    _record_artifact_promotion_metrics as _record_artifact_promotion_metrics,
)
from process.importers.provider_directory.artifacts import (
    _record_artifact_scope_metrics as _record_artifact_scope_metrics,
)
from process.importers.provider_directory.artifacts import (
    _record_current_dataset_publication_proof as _record_current_dataset_publication_proof,
)
from process.importers.provider_directory.artifacts import (
    _record_current_dataset_selection_receipt as _record_current_dataset_selection_receipt,
)
from process.importers.provider_directory.artifacts import (
    _record_current_dataset_serving_relation_proof as _record_current_dataset_serving_relation_proof,
)
from process.importers.provider_directory.artifacts import (
    _recover_provider_directory_artifact_scope as _recover_provider_directory_artifact_scope,
)
from process.importers.provider_directory.artifacts import (
    _recover_provider_directory_artifact_scope_rows as _recover_provider_directory_artifact_scope_rows,
)
from process.importers.provider_directory.artifacts import (
    _refresh_bundle_profile_delta_metrics as _refresh_bundle_profile_delta_metrics,
)
from process.importers.provider_directory.artifacts import (
    _refresh_current_artifact_dataset_source_summary as _refresh_current_artifact_dataset_source_summary,
)
from process.importers.provider_directory.artifacts import (
    _refresh_provider_directory_profile_delta_metrics as _refresh_provider_directory_profile_delta_metrics,
)
from process.importers.provider_directory.artifacts import (
    _release_provider_directory_artifact_build_lock as _release_provider_directory_artifact_build_lock,
)
from process.importers.provider_directory.artifacts import (
    _remove_provider_directory_artifact_stage as _remove_provider_directory_artifact_stage,
)
from process.importers.provider_directory.artifacts import (
    _remove_provider_directory_profile_delta_stages as _remove_provider_directory_profile_delta_stages,
)
from process.importers.provider_directory.artifacts import (
    _rename_address_corroboration_stage_indexes as _rename_address_corroboration_stage_indexes,
)
from process.importers.provider_directory.artifacts import (
    _replace_profile_delta_evidence as _replace_profile_delta_evidence,
)
from process.importers.provider_directory.artifacts import (
    _replace_profile_delta_profiles as _replace_profile_delta_profiles,
)
from process.importers.provider_directory.artifacts import (
    _replace_profile_target_windows as _replace_profile_target_windows,
)
from process.importers.provider_directory.artifacts import (
    _replace_terminal_artifact_scope as _replace_terminal_artifact_scope,
)
from process.importers.provider_directory.artifacts import (
    _reserve_artifact_scope_layout_wal as _reserve_artifact_scope_layout_wal,
)
from process.importers.provider_directory.artifacts import (
    _reserve_provider_directory_artifact_cutover_budget as _reserve_provider_directory_artifact_cutover_budget,
)
from process.importers.provider_directory.artifacts import (
    _resolve_initial_cutover_cancellation as _resolve_initial_cutover_cancellation,
)
from process.importers.provider_directory.artifacts import (
    _resolve_provider_directory_artifact_datasets as _resolve_provider_directory_artifact_datasets,
)
from process.importers.provider_directory.artifacts import (
    _resolve_provider_directory_profile_delta_replay as _resolve_provider_directory_profile_delta_replay,
)
from process.importers.provider_directory.artifacts import (
    _resolved_artifact_scope_resource_types as _resolved_artifact_scope_resource_types,
)
from process.importers.provider_directory.artifacts import (
    _retry_provider_directory_artifact_bundle_promotion as _retry_provider_directory_artifact_bundle_promotion,
)
from process.importers.provider_directory.artifacts import (
    _retry_provider_directory_artifact_promotion as _retry_provider_directory_artifact_promotion,
)
from process.importers.provider_directory.artifacts import (
    _reviewed_promotion_dataset_by_source_id as _reviewed_promotion_dataset_by_source_id,
)
from process.importers.provider_directory.artifacts import (
    _should_select_validated_artifacts as _should_select_validated_artifacts,
)
from process.importers.provider_directory.artifacts import (
    _source_contract_metadata_keys as _source_contract_metadata_keys,
)
from process.importers.provider_directory.artifacts import (
    _source_local_dataset_followup_if_current as _source_local_dataset_followup_if_current,
)
from process.importers.provider_directory.artifacts import (
    _source_local_profile_followup_if_current as _source_local_profile_followup_if_current,
)
from process.importers.provider_directory.artifacts import (
    _source_summary_candidate_from_metadata_record as _source_summary_candidate_from_metadata_record,
)
from process.importers.provider_directory.artifacts import _sql_coalesce as _sql_coalesce
from process.importers.provider_directory.artifacts import (
    _supersede_artifact_dataset_incumbent as _supersede_artifact_dataset_incumbent,
)
from process.importers.provider_directory.artifacts import (
    _swap_address_corroboration_stage as _swap_address_corroboration_stage,
)
from process.importers.provider_directory.artifacts import (
    _swap_profile_artifact_bundle as _swap_profile_artifact_bundle,
)
from process.importers.provider_directory.artifacts import (
    _tighten_provider_directory_artifact_cutover_timeout as _tighten_provider_directory_artifact_cutover_timeout,
)
from process.importers.provider_directory.artifacts import (
    _try_provider_directory_artifact_build_lock as _try_provider_directory_artifact_build_lock,
)
from process.importers.provider_directory.artifacts import _uhc_artifact_content_proof as _uhc_artifact_content_proof
from process.importers.provider_directory.artifacts import _unique_artifact_datasets as _unique_artifact_datasets
from process.importers.provider_directory.artifacts import (
    _update_profile_delta_serving_generation as _update_profile_delta_serving_generation,
)
from process.importers.provider_directory.artifacts import (
    _validate_artifact_finalized_content_proof as _validate_artifact_finalized_content_proof,
)
from process.importers.provider_directory.artifacts import (
    _validate_artifact_resource_batch_coordinate as _validate_artifact_resource_batch_coordinate,
)
from process.importers.provider_directory.artifacts import (
    _validate_artifact_resource_inserted_rows as _validate_artifact_resource_inserted_rows,
)
from process.importers.provider_directory.artifacts import (
    _validate_artifact_source_batch as _validate_artifact_source_batch,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_cutover_actual as _validate_profile_cutover_actual,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_cutover_budget as _validate_profile_cutover_budget,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_cutover_database as _validate_profile_cutover_database,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_cutover_semantics as _validate_profile_cutover_semantics,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_delta_checkpoint_completion as _validate_profile_delta_checkpoint_completion,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_delta_checkpoint_fields as _validate_profile_delta_checkpoint_fields,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_delta_checkpoint_geometry as _validate_profile_delta_checkpoint_geometry,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_delta_final_wal as _validate_profile_delta_final_wal,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_delta_relations as _validate_profile_delta_relations,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_delta_serving_state as _validate_profile_delta_serving_state,
)
from process.importers.provider_directory.artifacts import (
    _validate_profile_delta_total_wal as _validate_profile_delta_total_wal,
)
from process.importers.provider_directory.artifacts import (
    _validate_provider_directory_artifact_datasets as _validate_provider_directory_artifact_datasets,
)
from process.importers.provider_directory.artifacts import (
    _validated_artifact_dataset_ids as _validated_artifact_dataset_ids,
)
from process.importers.provider_directory.artifacts import (
    _validated_artifact_promotion_source as _validated_artifact_promotion_source,
)
from process.importers.provider_directory.artifacts import (
    _validated_existing_artifact_dataset_source_summary as _validated_existing_artifact_dataset_source_summary,
)
from process.importers.provider_directory.artifacts import (
    _verify_active_profile_selection_at_cutover as _verify_active_profile_selection_at_cutover,
)
from process.importers.provider_directory.artifacts import (
    _verify_provider_directory_artifact_dataset_fence as _verify_provider_directory_artifact_dataset_fence,
)
from process.importers.provider_directory.artifacts import (
    _yield_artifact_dataset_scope as _yield_artifact_dataset_scope,
)
from process.importers.provider_directory.artifacts import (
    backfill_provider_directory_location_coordinates as backfill_provider_directory_location_coordinates,
)
from process.importers.provider_directory.artifacts import (
    backfill_provider_directory_resource_id_npis as backfill_provider_directory_resource_id_npis,
)
from process.importers.provider_directory.artifacts import (
    ensure_provider_directory_published_source_alias as ensure_provider_directory_published_source_alias,
)
from process.importers.provider_directory.artifacts import (
    publish_provider_directory_address_corroboration_table as publish_provider_directory_address_corroboration_table,
)
from process.importers.provider_directory.artifacts import (
    publish_provider_directory_address_corroboration_view as publish_provider_directory_address_corroboration_view,
)
from process.importers.provider_directory.artifacts import (
    publish_provider_directory_location_address_keys as publish_provider_directory_location_address_keys,
)
from process.importers.provider_directory.artifacts import (
    resolve_provider_directory_artifact_repair_targets as resolve_provider_directory_artifact_repair_targets,
)
from process.importers.provider_directory.artifacts.artifact_locks import sa_text as sa_text
from process.importers.provider_directory.artifacts.bundle_cutover import profile_initial as profile_initial
from process.importers.provider_directory.artifacts.dataset_resolution import (
    named_source_editions as named_source_editions,
)
from process.importers.provider_directory.artifacts.fence_verification import cms_desired_fence as cms_desired_fence
from process.importers.provider_directory.artifacts.profile_delta_commit import profile_capacity as profile_capacity
from process.importers.provider_directory.artifacts.profile_delta_deletion import (
    profile_capacity_cutover as profile_capacity_cutover,
)
from process.importers.provider_directory.artifacts.scope_layout import (
    profile_artifact_layout as profile_artifact_layout,
)
from process.importers.provider_directory.artifacts.stage_promotion import (
    profile_artifact_custody as profile_artifact_custody,
)
from process.importers.provider_directory.artifacts.stage_promotion import serving_recovery as serving_recovery
from process.importers.provider_directory.bulk_export import (
    _accept_bulk_export_checkpoint as _accept_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _accept_checkpointed_bulk_start as _accept_checkpointed_bulk_start,
)
from process.importers.provider_directory.bulk_export import (
    _adopt_bulk_export_checkpoint as _adopt_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _assert_bulk_capability_refresh_manifest_contract as _assert_bulk_capability_refresh_manifest_contract,
)
from process.importers.provider_directory.bulk_export import (
    _assert_bulk_checkpoint_guard_owner as _assert_bulk_checkpoint_guard_owner,
)
from process.importers.provider_directory.bulk_export import (
    _assert_bulk_export_manifest_unchanged as _assert_bulk_export_manifest_unchanged,
)
from process.importers.provider_directory.bulk_export import (
    _assert_bulk_identity_encoding as _assert_bulk_identity_encoding,
)
from process.importers.provider_directory.bulk_export import (
    _assert_bulk_output_pool_capacity as _assert_bulk_output_pool_capacity,
)
from process.importers.provider_directory.bulk_export import (
    _assert_bulk_output_validator_unchanged as _assert_bulk_output_validator_unchanged,
)
from process.importers.provider_directory.bulk_export import (
    _assert_bulk_transaction_time_window as _assert_bulk_transaction_time_window,
)
from process.importers.provider_directory.bulk_export import (
    _begin_bulk_capability_refresh as _begin_bulk_capability_refresh,
)
from process.importers.provider_directory.bulk_export import _begin_bulk_export_output as _begin_bulk_export_output
from process.importers.provider_directory.bulk_export import (
    _bulk_acquisition_checkpoint_table_ref as _bulk_acquisition_checkpoint_table_ref,
)
from process.importers.provider_directory.bulk_export import _bulk_cancel_probe as _bulk_cancel_probe
from process.importers.provider_directory.bulk_export import (
    _bulk_capability_log_identity as _bulk_capability_log_identity,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_capability_output_update_sql as _bulk_capability_output_update_sql,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_capability_parent_update_sql as _bulk_capability_parent_update_sql,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_capability_refresh_attempt_limit as _bulk_capability_refresh_attempt_limit,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_capability_refresh_audit_payload as _bulk_capability_refresh_audit_payload,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_capability_refresh_output_pairs as _bulk_capability_refresh_output_pairs,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_checkpoint_completion_sql as _bulk_checkpoint_completion_sql,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_checkpoint_decryption_secrets as _bulk_checkpoint_decryption_secrets,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_checkpoint_error_update_sql as _bulk_checkpoint_error_update_sql,
)
from process.importers.provider_directory.bulk_export import _bulk_checkpoint_fernet as _bulk_checkpoint_fernet
from process.importers.provider_directory.bulk_export import (
    _bulk_checkpoint_identity_error as _bulk_checkpoint_identity_error,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_checkpoint_previous_secrets as _bulk_checkpoint_previous_secrets,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_checkpoint_primary_secret as _bulk_checkpoint_primary_secret,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_checkpoint_runtime_probe as _bulk_checkpoint_runtime_probe,
)
from process.importers.provider_directory.bulk_export import _bulk_checkpoint_status_url as _bulk_checkpoint_status_url
from process.importers.provider_directory.bulk_export import (
    _bulk_checkpoint_status_url_error as _bulk_checkpoint_status_url_error,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_checkpoint_worker_guard as _bulk_checkpoint_worker_guard,
)
from process.importers.provider_directory.bulk_export import _bulk_client_session as _bulk_client_session
from process.importers.provider_directory.bulk_export import _bulk_content_length as _bulk_content_length
from process.importers.provider_directory.bulk_export import _bulk_deadline_at as _bulk_deadline_at
from process.importers.provider_directory.bulk_export import (
    _bulk_export_checkpoint_identity as _bulk_export_checkpoint_identity,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_export_finished_poll_result as _bulk_export_finished_poll_result,
)
from process.importers.provider_directory.bulk_export import _bulk_export_log as _bulk_export_log
from process.importers.provider_directory.bulk_export import _bulk_export_log_poll_error as _bulk_export_log_poll_error
from process.importers.provider_directory.bulk_export import (
    _bulk_export_log_poll_http_error as _bulk_export_log_poll_http_error,
)
from process.importers.provider_directory.bulk_export import _bulk_export_log_url as _bulk_export_log_url
from process.importers.provider_directory.bulk_export import (
    _bulk_export_manifest_from_payload as _bulk_export_manifest_from_payload,
)
from process.importers.provider_directory.bulk_export import _bulk_export_now_utc as _bulk_export_now_utc
from process.importers.provider_directory.bulk_export import (
    _bulk_export_output_request_options as _bulk_export_output_request_options,
)
from process.importers.provider_directory.bulk_export import _bulk_export_output_urls as _bulk_export_output_urls
from process.importers.provider_directory.bulk_export import _bulk_export_payload_error as _bulk_export_payload_error
from process.importers.provider_directory.bulk_export import (
    _bulk_export_pending_deadline as _bulk_export_pending_deadline,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_export_pending_poll_times as _bulk_export_pending_poll_times,
)
from process.importers.provider_directory.bulk_export import _bulk_export_poll_context as _bulk_export_poll_context
from process.importers.provider_directory.bulk_export import _bulk_export_poll_manifest as _bulk_export_poll_manifest
from process.importers.provider_directory.bulk_export import _bulk_export_poll_outputs as _bulk_export_poll_outputs
from process.importers.provider_directory.bulk_export import (
    _bulk_export_poll_ready_result as _bulk_export_poll_ready_result,
)
from process.importers.provider_directory.bulk_export import _bulk_export_poll_settings as _bulk_export_poll_settings
from process.importers.provider_directory.bulk_export import _bulk_export_poll_timeout as _bulk_export_poll_timeout
from process.importers.provider_directory.bulk_export import (
    _bulk_export_retry_after_seconds as _bulk_export_retry_after_seconds,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_export_sleep_after_poll_wait as _bulk_export_sleep_after_poll_wait,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_export_source_request_options as _bulk_export_source_request_options,
)
from process.importers.provider_directory.bulk_export import _bulk_export_start_url as _bulk_export_start_url
from process.importers.provider_directory.bulk_export import _bulk_export_utc_datetime as _bulk_export_utc_datetime
from process.importers.provider_directory.bulk_export import _bulk_fetch_runtime_probes as _bulk_fetch_runtime_probes
from process.importers.provider_directory.bulk_export import (
    _bulk_guard_autocommit_connection as _bulk_guard_autocommit_connection,
)
from process.importers.provider_directory.bulk_export import _bulk_http_get_json as _bulk_http_get_json
from process.importers.provider_directory.bulk_export import _bulk_http_probe_output as _bulk_http_probe_output
from process.importers.provider_directory.bulk_export import _bulk_json_headers as _bulk_json_headers
from process.importers.provider_directory.bulk_export import (
    _bulk_manifest_audit_payload as _bulk_manifest_audit_payload,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_manifest_failure_result as _bulk_manifest_failure_result,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_manifest_from_checkpoint as _bulk_manifest_from_checkpoint,
)
from process.importers.provider_directory.bulk_export import _bulk_manifest_identity_map as _bulk_manifest_identity_map
from process.importers.provider_directory.bulk_export import _bulk_manifest_output_id as _bulk_manifest_output_id
from process.importers.provider_directory.bulk_export import _bulk_manifest_outputs as _bulk_manifest_outputs
from process.importers.provider_directory.bulk_export import (
    _bulk_manifest_payload_from_checkpoint as _bulk_manifest_payload_from_checkpoint,
)
from process.importers.provider_directory.bulk_export import _bulk_ndjson_headers as _bulk_ndjson_headers
from process.importers.provider_directory.bulk_export import _bulk_output_allowed_hosts as _bulk_output_allowed_hosts
from process.importers.provider_directory.bulk_export import _bulk_output_begin_sql as _bulk_output_begin_sql
from process.importers.provider_directory.bulk_export import (
    _bulk_output_checkpoint_error as _bulk_output_checkpoint_error,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_output_checkpoint_for_manifest_output as _bulk_output_checkpoint_for_manifest_output,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_output_checkpoint_table_ref as _bulk_output_checkpoint_table_ref,
)
from process.importers.provider_directory.bulk_export import _bulk_output_completion_sql as _bulk_output_completion_sql
from process.importers.provider_directory.bulk_export import _bulk_output_concurrency as _bulk_output_concurrency
from process.importers.provider_directory.bulk_export import _bulk_output_error_sql as _bulk_output_error_sql
from process.importers.provider_directory.bulk_export import _bulk_output_expiration as _bulk_output_expiration
from process.importers.provider_directory.bulk_export import _bulk_output_pool_capacity as _bulk_output_pool_capacity
from process.importers.provider_directory.bulk_export import _bulk_output_response_error as _bulk_output_response_error
from process.importers.provider_directory.bulk_export import _bulk_output_rows_written as _bulk_output_rows_written
from process.importers.provider_directory.bulk_export import _bulk_output_stream_request as _bulk_output_stream_request
from process.importers.provider_directory.bulk_export import _bulk_output_validator as _bulk_output_validator
from process.importers.provider_directory.bulk_export import (
    _bulk_output_validator_from_probe as _bulk_output_validator_from_probe,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_output_validator_proof as _bulk_output_validator_proof,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_output_validator_update_sql as _bulk_output_validator_update_sql,
)
from process.importers.provider_directory.bulk_export import (
    _bulk_response_error_for_request as _bulk_response_error_for_request,
)
from process.importers.provider_directory.bulk_export import _bulk_stream_error as _bulk_stream_error
from process.importers.provider_directory.bulk_export import _bulk_stream_options as _bulk_stream_options
from process.importers.provider_directory.bulk_export import _bulk_strong_etag as _bulk_strong_etag
from process.importers.provider_directory.bulk_export import _bulk_transport_error as _bulk_transport_error
from process.importers.provider_directory.bulk_export import _bulk_validator_expiration as _bulk_validator_expiration
from process.importers.provider_directory.bulk_export import _BulkCheckpointProbes as _BulkCheckpointProbes
from process.importers.provider_directory.bulk_export import _BulkOutputStreamContext as _BulkOutputStreamContext
from process.importers.provider_directory.bulk_export import _BulkOutputStreamState as _BulkOutputStreamState
from process.importers.provider_directory.bulk_export import _cancel_bulk_output_tasks as _cancel_bulk_output_tasks
from process.importers.provider_directory.bulk_export import (
    _checkpointed_bulk_export_manifest as _checkpointed_bulk_export_manifest,
)
from process.importers.provider_directory.bulk_export import (
    _checkpointed_bulk_fetch_options as _checkpointed_bulk_fetch_options,
)
from process.importers.provider_directory.bulk_export import (
    _checkpointed_bulk_fetch_result as _checkpointed_bulk_fetch_result,
)
from process.importers.provider_directory.bulk_export import (
    _checkpointed_bulk_stream_result as _checkpointed_bulk_stream_result,
)
from process.importers.provider_directory.bulk_export import (
    _claim_existing_bulk_export_checkpoint as _claim_existing_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _claim_failed_bulk_export_checkpoint as _claim_failed_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _clear_bulk_output_capability as _clear_bulk_output_capability,
)
from process.importers.provider_directory.bulk_export import (
    _collect_legacy_bulk_export_outputs as _collect_legacy_bulk_export_outputs,
)
from process.importers.provider_directory.bulk_export import (
    _complete_bulk_export_checkpoint as _complete_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _complete_bulk_export_output as _complete_bulk_export_output,
)
from process.importers.provider_directory.bulk_export import (
    _completed_bulk_output_error as _completed_bulk_output_error,
)
from process.importers.provider_directory.bulk_export import (
    _configured_bulk_stream_options as _configured_bulk_stream_options,
)
from process.importers.provider_directory.bulk_export import _consume_bulk_stream_chunk as _consume_bulk_stream_chunk
from process.importers.provider_directory.bulk_export import _decrypt_bulk_capability as _decrypt_bulk_capability
from process.importers.provider_directory.bulk_export import _encrypt_bulk_capability as _encrypt_bulk_capability
from process.importers.provider_directory.bulk_export import (
    _fail_unknown_bulk_export_acceptance as _fail_unknown_bulk_export_acceptance,
)
from process.importers.provider_directory.bulk_export import (
    _fetch_bulk_export_resource_rows as _fetch_bulk_export_resource_rows,
)
from process.importers.provider_directory.bulk_export import (
    _fetch_checkpointed_bulk_export_resource_rows as _fetch_checkpointed_bulk_export_resource_rows,
)
from process.importers.provider_directory.bulk_export import (
    _fetch_legacy_bulk_export_resource_rows as _fetch_legacy_bulk_export_resource_rows,
)
from process.importers.provider_directory.bulk_export import (
    _fetch_owned_checkpointed_bulk_resource_rows as _fetch_owned_checkpointed_bulk_resource_rows,
)
from process.importers.provider_directory.bulk_export import _fill_active_bulk_tasks as _fill_active_bulk_tasks
from process.importers.provider_directory.bulk_export import (
    _finalize_checkpointed_bulk_outputs as _finalize_checkpointed_bulk_outputs,
)
from process.importers.provider_directory.bulk_export import (
    _finish_checkpointed_bulk_output as _finish_checkpointed_bulk_output,
)
from process.importers.provider_directory.bulk_export import (
    _handle_bulk_export_pending_poll as _handle_bulk_export_pending_poll,
)
from process.importers.provider_directory.bulk_export import (
    _insert_accepted_bulk_checkpoint as _insert_accepted_bulk_checkpoint,
)
from process.importers.provider_directory.bulk_export import _is_allowed_bulk_output_url as _is_allowed_bulk_output_url
from process.importers.provider_directory.bulk_export import _is_bulk_domain_hostname as _is_bulk_domain_hostname
from process.importers.provider_directory.bulk_export import (
    _is_bulk_export_capability_refresh_error as _is_bulk_export_capability_refresh_error,
)
from process.importers.provider_directory.bulk_export import _is_bulk_export_enabled as _is_bulk_export_enabled
from process.importers.provider_directory.bulk_export import (
    _is_bulk_export_error_terminal as _is_bulk_export_error_terminal,
)
from process.importers.provider_directory.bulk_export import (
    _is_bulk_export_status_payload as _is_bulk_export_status_payload,
)
from process.importers.provider_directory.bulk_export import (
    _is_bulk_range_resume_enabled as _is_bulk_range_resume_enabled,
)
from process.importers.provider_directory.bulk_export import (
    _is_complete_bulk_output_proof as _is_complete_bulk_output_proof,
)
from process.importers.provider_directory.bulk_export import (
    _is_durable_bulk_checkpoint_context as _is_durable_bulk_checkpoint_context,
)
from process.importers.provider_directory.bulk_export import _is_safe_bulk_https_url as _is_safe_bulk_https_url
from process.importers.provider_directory.bulk_export import _is_same_bulk_url_origin as _is_same_bulk_url_origin
from process.importers.provider_directory.bulk_export import (
    _is_source_bulk_export_effective as _is_source_bulk_export_effective,
)
from process.importers.provider_directory.bulk_export import (
    _is_source_bulk_export_eligible as _is_source_bulk_export_eligible,
)
from process.importers.provider_directory.bulk_export import (
    _is_source_bulk_export_requested as _is_source_bulk_export_requested,
)
from process.importers.provider_directory.bulk_export import _legacy_bulk_cancel_probe as _legacy_bulk_cancel_probe
from process.importers.provider_directory.bulk_export import _legacy_bulk_export_outputs as _legacy_bulk_export_outputs
from process.importers.provider_directory.bulk_export import _legacy_bulk_export_result as _legacy_bulk_export_result
from process.importers.provider_directory.bulk_export import _LegacyBulkExportOutputs as _LegacyBulkExportOutputs
from process.importers.provider_directory.bulk_export import (
    _load_active_bulk_checkpoint as _load_active_bulk_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _load_bulk_export_checkpoint as _load_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _load_bulk_output_checkpoints as _load_bulk_output_checkpoints,
)
from process.importers.provider_directory.bulk_export import (
    _load_or_start_checkpointed_bulk_export as _load_or_start_checkpointed_bulk_export,
)
from process.importers.provider_directory.bulk_export import (
    _log_checkpointed_bulk_output as _log_checkpointed_bulk_output,
)
from process.importers.provider_directory.bulk_export import (
    _mark_bulk_checkpoint_accepted as _mark_bulk_checkpoint_accepted,
)
from process.importers.provider_directory.bulk_export import _next_bulk_export_poll_at as _next_bulk_export_poll_at
from process.importers.provider_directory.bulk_export import (
    _next_checkpointed_bulk_manifest as _next_checkpointed_bulk_manifest,
)
from process.importers.provider_directory.bulk_export import (
    _normalized_bulk_manifest_entries as _normalized_bulk_manifest_entries,
)
from process.importers.provider_directory.bulk_export import (
    _normalized_bulk_request_identity as _normalized_bulk_request_identity,
)
from process.importers.provider_directory.bulk_export import (
    _parsed_bulk_transaction_time as _parsed_bulk_transaction_time,
)
from process.importers.provider_directory.bulk_export import _pending_bulk_outputs as _pending_bulk_outputs
from process.importers.provider_directory.bulk_export import (
    _persist_bulk_capability_refresh as _persist_bulk_capability_refresh,
)
from process.importers.provider_directory.bulk_export import (
    _persist_bulk_export_manifest as _persist_bulk_export_manifest,
)
from process.importers.provider_directory.bulk_export import (
    _persist_bulk_export_next_poll_at as _persist_bulk_export_next_poll_at,
)
from process.importers.provider_directory.bulk_export import (
    _persist_bulk_manifest_outputs as _persist_bulk_manifest_outputs,
)
from process.importers.provider_directory.bulk_export import (
    _persist_bulk_output_validator as _persist_bulk_output_validator,
)
from process.importers.provider_directory.bulk_export import (
    _persist_checkpointed_bulk_output_progress as _persist_checkpointed_bulk_output_progress,
)
from process.importers.provider_directory.bulk_export import (
    _persist_ready_bulk_export_manifest as _persist_ready_bulk_export_manifest,
)
from process.importers.provider_directory.bulk_export import (
    _persist_refreshed_bulk_manifest as _persist_refreshed_bulk_manifest,
)
from process.importers.provider_directory.bulk_export import (
    _persist_refreshed_bulk_output as _persist_refreshed_bulk_output,
)
from process.importers.provider_directory.bulk_export import (
    _poll_bulk_capability_refresh_request as _poll_bulk_capability_refresh_request,
)
from process.importers.provider_directory.bulk_export import (
    _poll_checkpointed_bulk_export_manifest as _poll_checkpointed_bulk_export_manifest,
)
from process.importers.provider_directory.bulk_export import (
    _poll_legacy_bulk_export_outputs as _poll_legacy_bulk_export_outputs,
)
from process.importers.provider_directory.bulk_export import (
    _prepare_bulk_capability_refresh as _prepare_bulk_capability_refresh,
)
from process.importers.provider_directory.bulk_export import (
    _prepare_bulk_output_validators as _prepare_bulk_output_validators,
)
from process.importers.provider_directory.bulk_export import (
    _prepare_checkpointed_output_validators as _prepare_checkpointed_output_validators,
)
from process.importers.provider_directory.bulk_export import (
    _probe_and_persist_bulk_output_validator as _probe_and_persist_bulk_output_validator,
)
from process.importers.provider_directory.bulk_export import (
    _probe_bulk_capability_refresh_validators as _probe_bulk_capability_refresh_validators,
)
from process.importers.provider_directory.bulk_export import _read_bulk_output_response as _read_bulk_output_response
from process.importers.provider_directory.bulk_export import (
    _ready_legacy_bulk_export_outputs as _ready_legacy_bulk_export_outputs,
)
from process.importers.provider_directory.bulk_export import (
    _record_bulk_capability_refresh_error as _record_bulk_capability_refresh_error,
)
from process.importers.provider_directory.bulk_export import (
    _record_bulk_export_checkpoint_error as _record_bulk_export_checkpoint_error,
)
from process.importers.provider_directory.bulk_export import (
    _record_bulk_export_output_error as _record_bulk_export_output_error,
)
from process.importers.provider_directory.bulk_export import (
    _record_bulk_export_output_progress as _record_bulk_export_output_progress,
)
from process.importers.provider_directory.bulk_export import (
    _recover_failed_bulk_export_capability_checkpoint as _recover_failed_bulk_export_capability_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _refresh_bulk_export_rows_written as _refresh_bulk_export_rows_written,
)
from process.importers.provider_directory.bulk_export import (
    _refresh_checkpointed_bulk_export_capabilities as _refresh_checkpointed_bulk_export_capabilities,
)
from process.importers.provider_directory.bulk_export import (
    _release_bulk_export_reservation as _release_bulk_export_reservation,
)
from process.importers.provider_directory.bulk_export import (
    _repair_terminal_bulk_export_checkpoint as _repair_terminal_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _request_bulk_capability_refresh_for_options as _request_bulk_capability_refresh_for_options,
)
from process.importers.provider_directory.bulk_export import (
    _request_bulk_capability_refresh_manifest as _request_bulk_capability_refresh_manifest,
)
from process.importers.provider_directory.bulk_export import (
    _request_checkpointed_bulk_output as _request_checkpointed_bulk_output,
)
from process.importers.provider_directory.bulk_export import (
    _reserve_bulk_export_checkpoint as _reserve_bulk_export_checkpoint,
)
from process.importers.provider_directory.bulk_export import (
    _resolved_bulk_export_status_url as _resolved_bulk_export_status_url,
)
from process.importers.provider_directory.bulk_export import (
    _resume_checkpointed_bulk_outputs as _resume_checkpointed_bulk_outputs,
)
from process.importers.provider_directory.bulk_export import _retry_after_seconds as _retry_after_seconds
from process.importers.provider_directory.bulk_export import (
    _run_checkpointed_bulk_stream_cycles as _run_checkpointed_bulk_stream_cycles,
)
from process.importers.provider_directory.bulk_export import (
    _run_pending_bulk_output_tasks as _run_pending_bulk_output_tasks,
)
from process.importers.provider_directory.bulk_export import (
    _should_bulk_export_pre_stream_fallback as _should_bulk_export_pre_stream_fallback,
)
from process.importers.provider_directory.bulk_export import (
    _source_bulk_export_selection as _source_bulk_export_selection,
)
from process.importers.provider_directory.bulk_export import (
    _start_bulk_capability_refresh_request as _start_bulk_capability_refresh_request,
)
from process.importers.provider_directory.bulk_export import (
    _start_checkpointed_bulk_export as _start_checkpointed_bulk_export,
)
from process.importers.provider_directory.bulk_export import (
    _stored_bulk_output_validator as _stored_bulk_output_validator,
)
from process.importers.provider_directory.bulk_export import (
    _stream_bulk_export_output_rows as _stream_bulk_export_output_rows,
)
from process.importers.provider_directory.bulk_export import (
    _stream_bulk_output_response as _stream_bulk_output_response,
)
from process.importers.provider_directory.bulk_export import (
    _stream_checkpointed_bulk_outputs as _stream_checkpointed_bulk_outputs,
)
from process.importers.provider_directory.bulk_export import (
    _stream_one_checkpointed_bulk_output as _stream_one_checkpointed_bulk_output,
)
from process.importers.provider_directory.bulk_export import (
    _terminal_bulk_checkpoint_result as _terminal_bulk_checkpoint_result,
)
from process.importers.provider_directory.bulk_export import (
    _validate_and_persist_bulk_capabilities as _validate_and_persist_bulk_capabilities,
)
from process.importers.provider_directory.bulk_export import (
    _validated_bulk_capability_refresh_manifest as _validated_bulk_capability_refresh_manifest,
)
from process.importers.provider_directory.bulk_export import (
    _validated_bulk_output_checkpoints as _validated_bulk_output_checkpoints,
)
from process.importers.provider_directory.bulk_export import (
    _validated_bulk_transaction_time as _validated_bulk_transaction_time,
)
from process.importers.provider_directory.bulk_export import (
    _wait_for_bulk_export_poll_boundary as _wait_for_bulk_export_poll_boundary,
)
from process.importers.provider_directory.bulk_export import _write_owned_bulk_batch as _write_owned_bulk_batch
from process.importers.provider_directory.capacity import _INSERT_PROFILE_ADOPTION_SQL as _INSERT_PROFILE_ADOPTION_SQL
from process.importers.provider_directory.capacity import _PROFILE_ACTIVE_RUN_STATUSES as _PROFILE_ACTIVE_RUN_STATUSES
from process.importers.provider_directory.capacity import (
    _PROFILE_ADOPTION_ATTESTATION_FIELDS as _PROFILE_ADOPTION_ATTESTATION_FIELDS,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_AFFILIATION_RESOURCE_BUCKET_SCHEME as _PROFILE_AFFILIATION_RESOURCE_BUCKET_SCHEME,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_ATTRIBUTE_SQL as _PROFILE_CAPACITY_ATTRIBUTE_SQL,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_CONSTRAINT_SQL as _PROFILE_CAPACITY_CONSTRAINT_SQL,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_DATABASE_IDENTITY_SQL as _PROFILE_CAPACITY_DATABASE_IDENTITY_SQL,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_MUTATION_WINDOW as _PROFILE_CAPACITY_MUTATION_WINDOW,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_PREFLIGHT_LOCK_KEY as _PROFILE_CAPACITY_PREFLIGHT_LOCK_KEY,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_PREFLIGHT_RECEIPT_FIELDS as _PROFILE_CAPACITY_PREFLIGHT_RECEIPT_FIELDS,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_SETTINGS_SQL as _PROFILE_CAPACITY_SETTINGS_SQL,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_TARGET_ACTUAL_FIELDS as _PROFILE_CAPACITY_TARGET_ACTUAL_FIELDS,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_COMPACT_PROGRESS_PHASE as _PROFILE_COMPACT_PROGRESS_PHASE,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_EVIDENCE_PROGRESS_PHASE as _PROFILE_EVIDENCE_PROGRESS_PHASE,
)
from process.importers.provider_directory.capacity import _PROFILE_PARENT_PROGRESS_DONE as _PROFILE_PARENT_PROGRESS_DONE
from process.importers.provider_directory.capacity import (
    _PROFILE_PARENT_PROGRESS_TOTAL as _PROFILE_PARENT_PROGRESS_TOTAL,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_ROLE_RESOURCE_BUCKET_SCHEME as _PROFILE_ROLE_RESOURCE_BUCKET_SCHEME,
)
from process.importers.provider_directory.capacity import (
    _PROVIDER_DIRECTORY_PROFILE_BUCKET_SCHEMES_BY_FACT_TYPE as _PROVIDER_DIRECTORY_PROFILE_BUCKET_SCHEMES_BY_FACT_TYPE,
)
from process.importers.provider_directory.capacity import (
    _PROVIDER_DIRECTORY_PROFILE_DELTA_COMPATIBLE_STRATEGIES as _PROVIDER_DIRECTORY_PROFILE_DELTA_COMPATIBLE_STRATEGIES,
)
from process.importers.provider_directory.capacity import (
    _PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES as _PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES,
)
from process.importers.provider_directory.capacity import (
    PROVIDER_DIRECTORY_PROFILE_CAPACITY_PREFLIGHT_CONTRACT_ID as PROVIDER_DIRECTORY_PROFILE_CAPACITY_PREFLIGHT_CONTRACT_ID,
)
from process.importers.provider_directory.capacity import _admission_database_guard as _admission_database_guard
from process.importers.provider_directory.capacity import (
    _admit_provider_directory_profile_capacity as _admit_provider_directory_profile_capacity,
)
from process.importers.provider_directory.capacity import (
    _adopt_provider_directory_profile_serving_generation as _adopt_provider_directory_profile_serving_generation,
)
from process.importers.provider_directory.capacity import (
    _advance_provider_directory_profile_build_checkpoint as _advance_provider_directory_profile_build_checkpoint,
)
from process.importers.provider_directory.capacity import (
    _apply_provider_directory_profile_capacity_settings as _apply_provider_directory_profile_capacity_settings,
)
from process.importers.provider_directory.capacity import (
    _assert_admission_lock_projection as _assert_admission_lock_projection,
)
from process.importers.provider_directory.capacity import _assert_admission_run_toast as _assert_admission_run_toast
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_build_unconsumed as _assert_profile_capacity_build_unconsumed,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_consumption_replay as _assert_profile_capacity_consumption_replay,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_layout_bounds as _assert_profile_capacity_layout_bounds,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_native_guards as _assert_profile_capacity_native_guards,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_preflight_static_binding as _assert_profile_capacity_preflight_static_binding,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_receipt_body_binding as _assert_profile_capacity_receipt_body_binding,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_receipt_open as _assert_profile_capacity_receipt_open,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_receipt_serving as _assert_profile_capacity_receipt_serving,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_receipt_state as _assert_profile_capacity_receipt_state,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_receipt_storage as _assert_profile_capacity_receipt_storage,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_receipt_trigger_shape as _assert_profile_capacity_receipt_trigger_shape,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_run_unconsumed as _assert_profile_capacity_run_unconsumed,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_serving as _assert_profile_capacity_serving,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_trigger_shape as _assert_profile_capacity_trigger_shape,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_control_layout_identities as _assert_profile_control_layout_identities,
)
from process.importers.provider_directory.capacity import _assert_profile_stage_storage as _assert_profile_stage_storage
from process.importers.provider_directory.capacity import (
    _assert_provider_directory_profile_capacity_build as _assert_provider_directory_profile_capacity_build,
)
from process.importers.provider_directory.capacity import (
    _assert_provider_directory_profile_capacity_consumption as _assert_provider_directory_profile_capacity_consumption,
)
from process.importers.provider_directory.capacity import (
    _assert_provider_directory_profile_capacity_scratch as _assert_provider_directory_profile_capacity_scratch,
)
from process.importers.provider_directory.capacity import (
    _assert_provider_directory_profile_capacity_target as _assert_provider_directory_profile_capacity_target,
)
from process.importers.provider_directory.capacity import (
    _assert_provider_directory_profile_checkpoint_ready as _assert_provider_directory_profile_checkpoint_ready,
)
from process.importers.provider_directory.capacity import (
    _assert_provider_directory_profile_replay_receipt as _assert_provider_directory_profile_replay_receipt,
)
from process.importers.provider_directory.capacity import (
    _assert_provider_directory_profile_replay_serving as _assert_provider_directory_profile_replay_serving,
)
from process.importers.provider_directory.capacity import (
    _assert_provider_directory_profile_wal_budget as _assert_provider_directory_profile_wal_budget,
)
from process.importers.provider_directory.capacity import _assert_replay_database as _assert_replay_database
from process.importers.provider_directory.capacity import _assert_replay_owner as _assert_replay_owner
from process.importers.provider_directory.capacity import _assert_replay_timeline as _assert_replay_timeline
from process.importers.provider_directory.capacity import (
    _assert_terminal_profile_capacity_owners as _assert_terminal_profile_capacity_owners,
)
from process.importers.provider_directory.capacity import (
    _attach_profile_capacity_owned_captures as _attach_profile_capacity_owned_captures,
)
from process.importers.provider_directory.capacity import (
    _bind_initial_capacity_identity as _bind_initial_capacity_identity,
)
from process.importers.provider_directory.capacity import (
    _bootstrap_provider_directory_profile_serving_generation as _bootstrap_provider_directory_profile_serving_generation,
)
from process.importers.provider_directory.capacity import (
    _canonical_profile_adoption_result as _canonical_profile_adoption_result,
)
from process.importers.provider_directory.capacity import _canonical_profile_datasets as _canonical_profile_datasets
from process.importers.provider_directory.capacity import (
    _claim_profile_checkpoint_rows as _claim_profile_checkpoint_rows,
)
from process.importers.provider_directory.capacity import (
    _claim_provider_directory_profile_build_checkpoint as _claim_provider_directory_profile_build_checkpoint,
)
from process.importers.provider_directory.capacity import (
    _claim_provider_directory_profile_build_checkpoint_rows as _claim_provider_directory_profile_build_checkpoint_rows,
)
from process.importers.provider_directory.capacity import _committed_replay_result as _committed_replay_result
from process.importers.provider_directory.capacity import (
    _complete_profile_capacity_relation_class as _complete_profile_capacity_relation_class,
)
from process.importers.provider_directory.capacity import (
    _consume_admission_transaction as _consume_admission_transaction,
)
from process.importers.provider_directory.capacity import (
    _consume_admission_transaction_rows as _consume_admission_transaction_rows,
)
from process.importers.provider_directory.capacity import _consume_admission_values as _consume_admission_values
from process.importers.provider_directory.capacity import (
    _consume_profile_capacity_preflight_receipt as _consume_profile_capacity_preflight_receipt,
)
from process.importers.provider_directory.capacity import (
    _consume_provider_directory_profile_capacity_lease as _consume_provider_directory_profile_capacity_lease,
)
from process.importers.provider_directory.capacity import (
    _delete_provider_directory_profile_build_checkpoint as _delete_provider_directory_profile_build_checkpoint,
)
from process.importers.provider_directory.capacity import (
    _drop_profile_stages_for_reinitialize as _drop_profile_stages_for_reinitialize,
)
from process.importers.provider_directory.capacity import (
    _emit_profile_capacity_observation as _emit_profile_capacity_observation,
)
from process.importers.provider_directory.capacity import (
    _expected_profile_capacity_consumption as _expected_profile_capacity_consumption,
)
from process.importers.provider_directory.capacity import (
    _expected_profile_capacity_identity as _expected_profile_capacity_identity,
)
from process.importers.provider_directory.capacity import _geometry_execution_values as _geometry_execution_values
from process.importers.provider_directory.capacity import _geometry_postgres_values as _geometry_postgres_values
from process.importers.provider_directory.capacity import _geometry_relation_values as _geometry_relation_values
from process.importers.provider_directory.capacity import _geometry_selection_values as _geometry_selection_values
from process.importers.provider_directory.capacity import _insert_profile_adoption as _insert_profile_adoption
from process.importers.provider_directory.capacity import _is_canonical_profile_as_of as _is_canonical_profile_as_of
from process.importers.provider_directory.capacity import (
    _is_checkpoint_core_lineage_matching as _is_checkpoint_core_lineage_matching,
)
from process.importers.provider_directory.capacity import (
    _is_checkpoint_source_lineage_matching as _is_checkpoint_source_lineage_matching,
)
from process.importers.provider_directory.capacity import (
    _is_profile_build_checkpoint_lineage_matching as _is_profile_build_checkpoint_lineage_matching,
)
from process.importers.provider_directory.capacity import (
    _is_profile_build_checkpoint_reusable as _is_profile_build_checkpoint_reusable,
)
from process.importers.provider_directory.capacity import (
    _is_profile_build_stage_set_matching as _is_profile_build_stage_set_matching,
)
from process.importers.provider_directory.capacity import (
    _is_profile_checkpoint_geometry_matching as _is_profile_checkpoint_geometry_matching,
)
from process.importers.provider_directory.capacity import (
    _is_profile_checkpoint_reuse_identity_matching as _is_profile_checkpoint_reuse_identity_matching,
)
from process.importers.provider_directory.capacity import (
    _is_profile_checkpoint_state_progress_valid as _is_profile_checkpoint_state_progress_valid,
)
from process.importers.provider_directory.capacity import (
    _is_profile_copy_batch_required as _is_profile_copy_batch_required,
)
from process.importers.provider_directory.capacity import (
    _is_profile_serving_lineage_valid as _is_profile_serving_lineage_valid,
)
from process.importers.provider_directory.capacity import (
    _is_profile_serving_numeric_valid as _is_profile_serving_numeric_valid,
)
from process.importers.provider_directory.capacity import (
    _is_profile_stage_pair_matching as _is_profile_stage_pair_matching,
)
from process.importers.provider_directory.capacity import _is_reinit_stage_locked as _is_reinit_stage_locked
from process.importers.provider_directory.capacity import (
    _lock_profile_capacity_preflight_state as _lock_profile_capacity_preflight_state,
)
from process.importers.provider_directory.capacity import _lock_profile_capacity_run as _lock_profile_capacity_run
from process.importers.provider_directory.capacity import (
    _locked_profile_admission_serving_state as _locked_profile_admission_serving_state,
)
from process.importers.provider_directory.capacity import (
    _locked_profile_adoption_target_oids as _locked_profile_adoption_target_oids,
)
from process.importers.provider_directory.capacity import (
    _mark_profile_build_checkpoint_failed as _mark_profile_build_checkpoint_failed,
)
from process.importers.provider_directory.capacity import (
    _mark_profile_build_checkpoint_state as _mark_profile_build_checkpoint_state,
)
from process.importers.provider_directory.capacity import (
    _mark_profile_capacity_receipt_consumed as _mark_profile_capacity_receipt_consumed,
)
from process.importers.provider_directory.capacity import (
    _mark_provider_directory_profile_batch_progress as _mark_provider_directory_profile_batch_progress,
)
from process.importers.provider_directory.capacity import (
    _observe_profile_capacity_wave as _observe_profile_capacity_wave,
)
from process.importers.provider_directory.capacity import (
    _observed_profile_capacity_identity as _observed_profile_capacity_identity,
)
from process.importers.provider_directory.capacity import (
    _persist_or_replay_capacity_receipt as _persist_or_replay_capacity_receipt,
)
from process.importers.provider_directory.capacity import _profile_admission_binding as _profile_admission_binding
from process.importers.provider_directory.capacity import _profile_admission_geometry as _profile_admission_geometry
from process.importers.provider_directory.capacity import _profile_admission_identity as _profile_admission_identity
from process.importers.provider_directory.capacity import _profile_admission_inputs as _profile_admission_inputs
from process.importers.provider_directory.capacity import _profile_admission_result as _profile_admission_result
from process.importers.provider_directory.capacity import (
    _profile_admission_runtime_state as _profile_admission_runtime_state,
)
from process.importers.provider_directory.capacity import _profile_admission_workload as _profile_admission_workload
from process.importers.provider_directory.capacity import _profile_adoption_as_of as _profile_adoption_as_of
from process.importers.provider_directory.capacity import _profile_adoption_attestation as _profile_adoption_attestation
from process.importers.provider_directory.capacity import (
    _profile_adoption_attested_row_counts as _profile_adoption_attested_row_counts,
)
from process.importers.provider_directory.capacity import _profile_adoption_candidate as _profile_adoption_candidate
from process.importers.provider_directory.capacity import (
    _profile_adoption_candidate_from_legacy as _profile_adoption_candidate_from_legacy,
)
from process.importers.provider_directory.capacity import (
    _profile_adoption_candidate_serving_state as _profile_adoption_candidate_serving_state,
)
from process.importers.provider_directory.capacity import _profile_adoption_result_row as _profile_adoption_result_row
from process.importers.provider_directory.capacity import (
    _profile_adoption_target_presence as _profile_adoption_target_presence,
)
from process.importers.provider_directory.capacity import _profile_adoption_targets as _profile_adoption_targets
from process.importers.provider_directory.capacity import _profile_adoption_vectors as _profile_adoption_vectors
from process.importers.provider_directory.capacity import _profile_batch_detail_by_name as _profile_batch_detail_by_name
from process.importers.provider_directory.capacity import _profile_batch_execution as _profile_batch_execution
from process.importers.provider_directory.capacity import _profile_batch_plan_payload as _profile_batch_plan_payload
from process.importers.provider_directory.capacity import _profile_batch_plan_result as _profile_batch_plan_result
from process.importers.provider_directory.capacity import _profile_batch_window_sizes as _profile_batch_window_sizes
from process.importers.provider_directory.capacity import _profile_build_candidate as _profile_build_candidate
from process.importers.provider_directory.capacity import _profile_build_checkpoint_map as _profile_build_checkpoint_map
from process.importers.provider_directory.capacity import _profile_build_coordinates as _profile_build_coordinates
from process.importers.provider_directory.capacity import _profile_build_core_values as _profile_build_core_values
from process.importers.provider_directory.capacity import _profile_build_delta_values as _profile_build_delta_values
from process.importers.provider_directory.capacity import (
    _profile_build_identity_inputs as _profile_build_identity_inputs,
)
from process.importers.provider_directory.capacity import _profile_build_resume_as_of as _profile_build_resume_as_of
from process.importers.provider_directory.capacity import (
    _profile_build_target_coordinates as _profile_build_target_coordinates,
)
from process.importers.provider_directory.capacity import _profile_build_with_as_of as _profile_build_with_as_of
from process.importers.provider_directory.capacity import (
    _profile_capacity_authority_projection as _profile_capacity_authority_projection,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_database_row as _profile_capacity_database_row,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_existing_receipt_exemption as _profile_capacity_existing_receipt_exemption,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_expected_execution_identity as _profile_capacity_expected_execution_identity,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_expected_settings as _profile_capacity_expected_settings,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_index_groups as _profile_capacity_index_groups,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_index_page_union_bound as _profile_capacity_index_page_union_bound,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_measured_layout as _profile_capacity_measured_layout,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_mutation_window as _profile_capacity_mutation_window,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_named_layout as _profile_capacity_named_layout,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_native_guard_policy as _profile_capacity_native_guard_policy,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_observation_measurement as _profile_capacity_observation_measurement,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_observation_sample as _profile_capacity_observation_sample,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_observed_settings as _profile_capacity_observed_settings,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_clock as _profile_capacity_preflight_clock,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_existing_receipt as _profile_capacity_preflight_existing_receipt,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_fences as _profile_capacity_preflight_fences,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_geometry as _profile_capacity_preflight_geometry,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_receipt_layout as _profile_capacity_preflight_receipt_layout,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_receipt_ref as _profile_capacity_preflight_receipt_ref,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_receipt_values as _profile_capacity_preflight_receipt_values,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_serving as _profile_capacity_preflight_serving,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_serving_payload as _profile_capacity_preflight_serving_payload,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_snapshot as _profile_capacity_preflight_snapshot,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_stored_receipt as _profile_capacity_preflight_stored_receipt,
)
from process.importers.provider_directory.capacity import _profile_capacity_quiescence as _profile_capacity_quiescence
from process.importers.provider_directory.capacity import (
    _profile_capacity_quiescence_sql as _profile_capacity_quiescence_sql,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_receipt_context as _profile_capacity_receipt_context,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_receipt_issued_at as _profile_capacity_receipt_issued_at,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_relation_catalog as _profile_capacity_relation_catalog,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_relation_row as _profile_capacity_relation_row,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_remaining_ms as _profile_capacity_remaining_ms,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_storage_layout as _profile_capacity_storage_layout,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_structural_attributes as _profile_capacity_structural_attributes,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_structural_constraints as _profile_capacity_structural_constraints,
)
from process.importers.provider_directory.capacity import _profile_capacity_tablespaces as _profile_capacity_tablespaces
from process.importers.provider_directory.capacity import _profile_capacity_timeouts as _profile_capacity_timeouts
from process.importers.provider_directory.capacity import (
    _profile_checkpoint_relation_params as _profile_checkpoint_relation_params,
)
from process.importers.provider_directory.capacity import (
    _profile_compact_sql_contracts as _profile_compact_sql_contracts,
)
from process.importers.provider_directory.capacity import (
    _profile_context_vector_from_json as _profile_context_vector_from_json,
)
from process.importers.provider_directory.capacity import _profile_context_vector_hash as _profile_context_vector_hash
from process.importers.provider_directory.capacity import _profile_context_vector_json as _profile_context_vector_json
from process.importers.provider_directory.capacity import (
    _profile_control_artifact_batch_counts as _profile_control_artifact_batch_counts,
)
from process.importers.provider_directory.capacity import (
    _profile_control_deleted_toast_counts as _profile_control_deleted_toast_counts,
)
from process.importers.provider_directory.capacity import _profile_control_layouts as _profile_control_layouts
from process.importers.provider_directory.capacity import (
    _profile_control_metadata_mutations as _profile_control_metadata_mutations,
)
from process.importers.provider_directory.capacity import (
    _profile_control_wal_candidate as _profile_control_wal_candidate,
)
from process.importers.provider_directory.capacity import _profile_control_wal_plan as _profile_control_wal_plan
from process.importers.provider_directory.capacity import _profile_desired_identity as _profile_desired_identity
from process.importers.provider_directory.capacity import (
    _profile_evidence_sql_contracts as _profile_evidence_sql_contracts,
)
from process.importers.provider_directory.capacity import _profile_identity_batch_plan as _profile_identity_batch_plan
from process.importers.provider_directory.capacity import (
    _profile_identity_input_result as _profile_identity_input_result,
)
from process.importers.provider_directory.capacity import (
    _profile_legacy_replay_geometry as _profile_legacy_replay_geometry,
)
from process.importers.provider_directory.capacity import (
    _profile_materialization_identity as _profile_materialization_identity,
)
from process.importers.provider_directory.capacity import (
    _profile_metadata_wal_candidate as _profile_metadata_wal_candidate,
)
from process.importers.provider_directory.capacity import (
    _profile_primary_control_layouts as _profile_primary_control_layouts,
)
from process.importers.provider_directory.capacity import _profile_receipt_targets as _profile_receipt_targets
from process.importers.provider_directory.capacity import (
    _profile_reinitialize_stage_fields as _profile_reinitialize_stage_fields,
)
from process.importers.provider_directory.capacity import (
    _profile_relation_wal_candidate as _profile_relation_wal_candidate,
)
from process.importers.provider_directory.capacity import _profile_replay_lease_binding as _profile_replay_lease_binding
from process.importers.provider_directory.capacity import _profile_replay_owner_run_id as _profile_replay_owner_run_id
from process.importers.provider_directory.capacity import (
    _profile_replay_serving_values as _profile_replay_serving_values,
)
from process.importers.provider_directory.capacity import _profile_selection_lineage as _profile_selection_lineage
from process.importers.provider_directory.capacity import (
    _profile_serving_numeric_values as _profile_serving_numeric_values,
)
from process.importers.provider_directory.capacity import (
    _profile_serving_state_from_row as _profile_serving_state_from_row,
)
from process.importers.provider_directory.capacity import _profile_serving_text_values as _profile_serving_text_values
from process.importers.provider_directory.capacity import _profile_serving_vectors as _profile_serving_vectors
from process.importers.provider_directory.capacity import (
    _profile_source_vector_from_json as _profile_source_vector_from_json,
)
from process.importers.provider_directory.capacity import (
    _profile_wal_reservation_inputs as _profile_wal_reservation_inputs,
)
from process.importers.provider_directory.capacity import (
    _project_provider_directory_profile_scratch_window as _project_provider_directory_profile_scratch_window,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_admitted_capacity_geometry as _provider_directory_profile_admitted_capacity_geometry,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_adopted_plan_hash as _provider_directory_profile_adopted_plan_hash,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_adoption_result as _provider_directory_profile_adoption_result,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_batch_plan as _provider_directory_profile_batch_plan,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_build_id as _provider_directory_profile_build_id,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_build_plan as _provider_directory_profile_build_plan,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_build_ref as _provider_directory_profile_build_ref,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_acceptance_time as _provider_directory_profile_capacity_acceptance_time,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_admission as _provider_directory_profile_capacity_admission,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_artifact_workers as _provider_directory_profile_capacity_artifact_workers,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_consumption_identity as _provider_directory_profile_capacity_consumption_identity,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_database_identity as _provider_directory_profile_capacity_database_identity,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_geometry_identity as _provider_directory_profile_capacity_geometry_identity,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_metric_map as _provider_directory_profile_capacity_metric_map,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_preflight_receipt as _provider_directory_profile_capacity_preflight_receipt,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_relation_bytes as _provider_directory_profile_capacity_relation_bytes,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_relation_cap as _provider_directory_profile_capacity_relation_cap,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_relation_layout as _provider_directory_profile_capacity_relation_layout,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_status as _provider_directory_profile_capacity_status,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_transaction as _provider_directory_profile_capacity_transaction,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_checkpoint_array as _provider_directory_profile_checkpoint_array,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_checkpoint_oid as _provider_directory_profile_checkpoint_oid,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_checkpoint_ref as _provider_directory_profile_checkpoint_ref,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_checkpoint_state as _provider_directory_profile_checkpoint_state,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_committed_receipt as _provider_directory_profile_committed_receipt,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_committed_run_replay as _provider_directory_profile_committed_run_replay,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_compact_batches as _provider_directory_profile_compact_batches,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_compact_plan as _provider_directory_profile_compact_plan,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_compact_window_size as _provider_directory_profile_compact_window_size,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_control_metadata_input as _provider_directory_profile_control_metadata_input,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_control_operation_count as _provider_directory_profile_control_operation_count,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_delta_receipt_ref as _provider_directory_profile_delta_receipt_ref,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_delta_serving_state as _provider_directory_profile_delta_serving_state,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_delta_sources as _provider_directory_profile_delta_sources,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_evidence_batches as _provider_directory_profile_evidence_batches,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_evidence_plan as _provider_directory_profile_evidence_plan,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_evidence_window_size as _provider_directory_profile_evidence_window_size,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_max_wave_width as _provider_directory_profile_max_wave_width,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_npi_ranges as _provider_directory_profile_npi_ranges,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_overall_pct as _provider_directory_profile_overall_pct,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_plan_waves as _provider_directory_profile_plan_waves,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_relation_storage_fingerprint as _provider_directory_profile_relation_storage_fingerprint,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_replay_counts as _provider_directory_profile_replay_counts,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_replay_geometry as _provider_directory_profile_replay_geometry,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_replay_metrics as _provider_directory_profile_replay_metrics,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_replay_source_context as _provider_directory_profile_replay_source_context,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_replay_timestamp as _provider_directory_profile_replay_timestamp,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_resume_lineage_hash as _provider_directory_profile_resume_lineage_hash,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_serving_generation_ref as _provider_directory_profile_serving_generation_ref,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_serving_state as _provider_directory_profile_serving_state,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_source_context_vector as _provider_directory_profile_source_context_vector,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_source_vector as _provider_directory_profile_source_vector,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_source_vector_hash as _provider_directory_profile_source_vector_hash,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_source_vector_json as _provider_directory_profile_source_vector_json,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_sql_contract_digest as _provider_directory_profile_sql_contract_digest,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_sql_contract_hashes as _provider_directory_profile_sql_contract_hashes,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_stage_layout as _provider_directory_profile_stage_layout,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_stage_relation_identity as _provider_directory_profile_stage_relation_identity,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_window_size as _provider_directory_profile_window_size,
)
from process.importers.provider_directory.capacity import _replay_bound_consumption as _replay_bound_consumption
from process.importers.provider_directory.capacity import _replay_capacity_artifacts as _replay_capacity_artifacts
from process.importers.provider_directory.capacity import _replay_control_run as _replay_control_run
from process.importers.provider_directory.capacity import _replay_current_consumption as _replay_current_consumption
from process.importers.provider_directory.capacity import _replay_exact_receipt as _replay_exact_receipt
from process.importers.provider_directory.capacity import _replay_serving_state as _replay_serving_state
from process.importers.provider_directory.capacity import (
    _require_provider_directory_profile_stage_oid as _require_provider_directory_profile_stage_oid,
)
from process.importers.provider_directory.capacity import (
    _reserve_profile_capacity_growth as _reserve_profile_capacity_growth,
)
from process.importers.provider_directory.capacity import (
    _reserve_provider_directory_profile_wal_budget as _reserve_provider_directory_profile_wal_budget,
)
from process.importers.provider_directory.capacity import (
    _resolve_provider_directory_profile_build as _resolve_provider_directory_profile_build,
)
from process.importers.provider_directory.capacity import _set_profile_capacity_limits as _set_profile_capacity_limits
from process.importers.provider_directory.capacity import (
    _validate_profile_adoption_serving as _validate_profile_adoption_serving,
)
from process.importers.provider_directory.capacity import (
    _validate_profile_batch_plan_options as _validate_profile_batch_plan_options,
)
from process.importers.provider_directory.capacity import (
    _validate_profile_build_admission as _validate_profile_build_admission,
)
from process.importers.provider_directory.capacity import (
    _validate_profile_capacity_relation_row as _validate_profile_capacity_relation_row,
)
from process.importers.provider_directory.capacity import (
    _validate_profile_checkpoint_layout as _validate_profile_checkpoint_layout,
)
from process.importers.provider_directory.capacity import (
    _validate_profile_materialized_resource_scope as _validate_profile_materialized_resource_scope,
)
from process.importers.provider_directory.capacity import (
    _validate_profile_total_wal_budget as _validate_profile_total_wal_budget,
)
from process.importers.provider_directory.capacity import (
    _validate_provider_directory_profile_batch_scope as _validate_provider_directory_profile_batch_scope,
)
from process.importers.provider_directory.capacity import _validated_admission_run_id as _validated_admission_run_id
from process.importers.provider_directory.capacity import (
    _validated_profile_checkpoint_stage_names as _validated_profile_checkpoint_stage_names,
)
from process.importers.provider_directory.capacity import (
    _validated_quiescence_receipts as _validated_quiescence_receipts,
)
from process.importers.provider_directory.capacity import _verified_admission_lease as _verified_admission_lease
from process.importers.provider_directory.capacity import (
    _verified_provider_directory_profile_replay_lease as _verified_provider_directory_profile_replay_lease,
)
from process.importers.provider_directory.capacity import (
    provider_directory_profile_capacity_authority_projection as provider_directory_profile_capacity_authority_projection,
)
from process.importers.provider_directory.capacity import (
    provider_directory_profile_capacity_preflight as provider_directory_profile_capacity_preflight,
)
from process.importers.provider_directory.capacity.admission import (
    profile_capacity_runtime as profile_capacity_runtime,
)
from process.importers.provider_directory.capacity.admission import (
    profile_initial_contract as profile_initial_contract,
)
from process.importers.provider_directory.capacity.admission import profile_snapshot as profile_snapshot
from process.importers.provider_directory.capacity.batch_plan import profile_batch_geometry as profile_batch_geometry
from process.importers.provider_directory.capacity.batch_plan import (
    profile_compact_inventory as profile_compact_inventory,
)
from process.importers.provider_directory.capacity.catalog import (
    profile_capacity_projection as profile_capacity_projection,
)
from process.importers.provider_directory.capacity.checkpoints import (
    profile_capacity_operations as profile_capacity_operations,
)
from process.importers.provider_directory.capacity.observation import (
    profile_control_custody as profile_control_custody,
)
from process.importers.provider_directory.ingestion import (
    _DATASET_SERVING_RELATION_ROOT_UNSET as _DATASET_SERVING_RELATION_ROOT_UNSET,
)
from process.importers.provider_directory.ingestion import _UHC_CANONICAL_COUNT_FIELDS as _UHC_CANONICAL_COUNT_FIELDS
from process.importers.provider_directory.ingestion import (
    AFFILIATION_ORGANIZATION_PROOF_COUNT_FIELDS as AFFILIATION_ORGANIZATION_PROOF_COUNT_FIELDS,
)
from process.importers.provider_directory.ingestion import (
    DATASET_NETWORK_PLAN_COUNT_FIELDS as DATASET_NETWORK_PLAN_COUNT_FIELDS,
)
from process.importers.provider_directory.ingestion import ResourceGroupScanRunner as ResourceGroupScanRunner
from process.importers.provider_directory.ingestion import ResourceImportGroupResult as ResourceImportGroupResult
from process.importers.provider_directory.ingestion import ResourceImportRequest as ResourceImportRequest
from process.importers.provider_directory.ingestion import (
    _abandon_terminal_reviewed_subset_without_masking as _abandon_terminal_reviewed_subset_without_masking,
)
from process.importers.provider_directory.ingestion import _acquiring_uhc_metadata as _acquiring_uhc_metadata
from process.importers.provider_directory.ingestion import _admission_seal_parameters as _admission_seal_parameters
from process.importers.provider_directory.ingestion import (
    _adopt_pagination_checkpoint_owner as _adopt_pagination_checkpoint_owner,
)
from process.importers.provider_directory.ingestion import _affiliation_org_edge_ctes as _affiliation_org_edge_ctes
from process.importers.provider_directory.ingestion import (
    _affiliation_org_proof_select as _affiliation_org_proof_select,
)
from process.importers.provider_directory.ingestion import _affiliation_org_source_ctes as _affiliation_org_source_ctes
from process.importers.provider_directory.ingestion import (
    _alohr_graphql_checkpoint_locator as _alohr_graphql_checkpoint_locator,
)
from process.importers.provider_directory.ingestion import (
    _alohr_graphql_checkpoint_token as _alohr_graphql_checkpoint_token,
)
from process.importers.provider_directory.ingestion import _alohr_graphql_stream_specs as _alohr_graphql_stream_specs
from process.importers.provider_directory.ingestion import _alohr_resource_diagnostic as _alohr_resource_diagnostic
from process.importers.provider_directory.ingestion import (
    _assert_candidate_hash_contract_supported as _assert_candidate_hash_contract_supported,
)
from process.importers.provider_directory.ingestion import (
    _assert_candidate_reviewed_root_policy as _assert_candidate_reviewed_root_policy,
)
from process.importers.provider_directory.ingestion import (
    _assert_candidate_semantic_content_proof as _assert_candidate_semantic_content_proof,
)
from process.importers.provider_directory.ingestion import (
    _assert_endpoint_dataset_bulk_freshness as _assert_endpoint_dataset_bulk_freshness,
)
from process.importers.provider_directory.ingestion import (
    _assert_endpoint_dataset_resource_payload_hash as _assert_endpoint_dataset_resource_payload_hash,
)
from process.importers.provider_directory.ingestion import (
    _assert_endpoint_dataset_root_identity as _assert_endpoint_dataset_root_identity,
)
from process.importers.provider_directory.ingestion import (
    _assert_finalized_endpoint_dataset_replay as _assert_finalized_endpoint_dataset_replay,
)
from process.importers.provider_directory.ingestion import (
    _assert_locked_candidate_identity as _assert_locked_candidate_identity,
)
from process.importers.provider_directory.ingestion import (
    _assert_persisted_reviewed_root_policy as _assert_persisted_reviewed_root_policy,
)
from process.importers.provider_directory.ingestion import (
    _assert_persisted_reviewed_root_policy_fields as _assert_persisted_reviewed_root_policy_fields,
)
from process.importers.provider_directory.ingestion import (
    _assert_published_endpoint_dataset_replay as _assert_published_endpoint_dataset_replay,
)
from process.importers.provider_directory.ingestion import (
    _assert_serving_relation_complete as _assert_serving_relation_complete,
)
from process.importers.provider_directory.ingestion import (
    _assert_terminal_endpoint_dataset_proof as _assert_terminal_endpoint_dataset_proof,
)
from process.importers.provider_directory.ingestion import (
    _assert_twin_root_decision_policy as _assert_twin_root_decision_policy,
)
from process.importers.provider_directory.ingestion import (
    _assert_uhc_canonical_summary_counts as _assert_uhc_canonical_summary_counts,
)
from process.importers.provider_directory.ingestion import (
    _assert_uhc_relationship_summary_counts as _assert_uhc_relationship_summary_counts,
)
from process.importers.provider_directory.ingestion import (
    _base_finalized_replay_identity as _base_finalized_replay_identity,
)
from process.importers.provider_directory.ingestion import (
    _base_twin_root_content_proof as _base_twin_root_content_proof,
)
from process.importers.provider_directory.ingestion import (
    _baseline_retirement_identity_sql as _baseline_retirement_identity_sql,
)
from process.importers.provider_directory.ingestion import (
    _baseline_retirement_update_sql as _baseline_retirement_update_sql,
)
from process.importers.provider_directory.ingestion import _bounded_alohr_graphql_items as _bounded_alohr_graphql_items
from process.importers.provider_directory.ingestion import (
    _build_endpoint_dataset_candidate as _build_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _build_endpoint_dataset_serving_relations as _build_endpoint_dataset_serving_relations,
)
from process.importers.provider_directory.ingestion import (
    _build_endpoint_dataset_source_summary as _build_endpoint_dataset_source_summary,
)
from process.importers.provider_directory.ingestion import (
    _build_provider_directory_dataset_affiliation_organization as _build_provider_directory_dataset_affiliation_organization,
)
from process.importers.provider_directory.ingestion import (
    _build_provider_directory_dataset_network_plan as _build_provider_directory_dataset_network_plan,
)
from process.importers.provider_directory.ingestion import _build_uhc_endpoint_summary as _build_uhc_endpoint_summary
from process.importers.provider_directory.ingestion import (
    _can_advance_alohr_graphql_stream_page as _can_advance_alohr_graphql_stream_page,
)
from process.importers.provider_directory.ingestion import (
    _can_fetch_alohr_graphql_stream as _can_fetch_alohr_graphql_stream,
)
from process.importers.provider_directory.ingestion import (
    _can_reset_empty_pagination_checkpoint as _can_reset_empty_pagination_checkpoint,
)
from process.importers.provider_directory.ingestion import (
    _candidate_bound_checkpoint_context as _candidate_bound_checkpoint_context,
)
from process.importers.provider_directory.ingestion import (
    _candidate_content_proof_from_stored as _candidate_content_proof_from_stored,
)
from process.importers.provider_directory.ingestion import (
    _candidate_endpoint_dataset_content_proof as _candidate_endpoint_dataset_content_proof,
)
from process.importers.provider_directory.ingestion import _candidate_hash_fields as _candidate_hash_fields
from process.importers.provider_directory.ingestion import (
    _candidate_partition_initializations as _candidate_partition_initializations,
)
from process.importers.provider_directory.ingestion import (
    _candidate_resource_hash_contract as _candidate_resource_hash_contract,
)
from process.importers.provider_directory.ingestion import _candidate_resource_scope as _candidate_resource_scope
from process.importers.provider_directory.ingestion import _candidate_source_ids as _candidate_source_ids
from process.importers.provider_directory.ingestion import _candidate_subset_contract as _candidate_subset_contract
from process.importers.provider_directory.ingestion import (
    _candidate_verification_fields as _candidate_verification_fields,
)
from process.importers.provider_directory.ingestion import (
    _caresource_terminal_failure_details as _caresource_terminal_failure_details,
)
from process.importers.provider_directory.ingestion import _checkpoint_start_url_hash as _checkpoint_start_url_hash
from process.importers.provider_directory.ingestion import (
    _clear_checkpoint_dataset_resource_type as _clear_checkpoint_dataset_resource_type,
)
from process.importers.provider_directory.ingestion import (
    _clear_finalized_dataset_checkpoints as _clear_finalized_dataset_checkpoints,
)
from process.importers.provider_directory.ingestion import (
    _clear_finalized_endpoint_dataset_pagination_checkpoints as _clear_finalized_endpoint_dataset_pagination_checkpoints,
)
from process.importers.provider_directory.ingestion import (
    _clear_pagination_checkpoints as _clear_pagination_checkpoints,
)
from process.importers.provider_directory.ingestion import (
    _clear_uncheckpointed_endpoint_dataset_candidate as _clear_uncheckpointed_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _compact_subset_completion_proof as _compact_subset_completion_proof,
)
from process.importers.provider_directory.ingestion import (
    _compact_subset_replay_evidence as _compact_subset_replay_evidence,
)
from process.importers.provider_directory.ingestion import (
    _compatibility_storage_source_id as _compatibility_storage_source_id,
)
from process.importers.provider_directory.ingestion import (
    _compatible_pagination_resume_state as _compatible_pagination_resume_state,
)
from process.importers.provider_directory.ingestion import (
    _completed_endpoint_dataset_content_proof as _completed_endpoint_dataset_content_proof,
)
from process.importers.provider_directory.ingestion import (
    _content_proof_with_subset_completion as _content_proof_with_subset_completion,
)
from process.importers.provider_directory.ingestion import (
    _current_version_census_terminal_failure_details as _current_version_census_terminal_failure_details,
)
from process.importers.provider_directory.ingestion import (
    _dataset_affiliation_organization_edge_insert_sql as _dataset_affiliation_organization_edge_insert_sql,
)
from process.importers.provider_directory.ingestion import (
    _dataset_affiliation_organization_proof_sql as _dataset_affiliation_organization_proof_sql,
)
from process.importers.provider_directory.ingestion import (
    _dataset_insurance_plan_projection_insert_sql as _dataset_insurance_plan_projection_insert_sql,
)
from process.importers.provider_directory.ingestion import (
    _dataset_insurance_plan_projection_proof_select as _dataset_insurance_plan_projection_proof_select,
)
from process.importers.provider_directory.ingestion import (
    _dataset_insurance_plan_projection_proof_sql as _dataset_insurance_plan_projection_proof_sql,
)
from process.importers.provider_directory.ingestion import (
    _dataset_insurance_plan_projection_source_ctes as _dataset_insurance_plan_projection_source_ctes,
)
from process.importers.provider_directory.ingestion import _dataset_network_plan_count as _dataset_network_plan_count
from process.importers.provider_directory.ingestion import (
    _dataset_network_plan_edge_insert_sql as _dataset_network_plan_edge_insert_sql,
)
from process.importers.provider_directory.ingestion import (
    _dataset_network_plan_proof_sql as _dataset_network_plan_proof_sql,
)
from process.importers.provider_directory.ingestion import (
    _dataset_serving_relation_query_options as _dataset_serving_relation_query_options,
)
from process.importers.provider_directory.ingestion import _dataset_validation_metadata as _dataset_validation_metadata
from process.importers.provider_directory.ingestion import (
    _delete_matched_baseline_resource_rows as _delete_matched_baseline_resource_rows,
)
from process.importers.provider_directory.ingestion import _diagnostic_validation_proof as _diagnostic_validation_proof
from process.importers.provider_directory.ingestion import (
    _diagnostics_with_persisted_subset_replay as _diagnostics_with_persisted_subset_replay,
)
from process.importers.provider_directory.ingestion import (
    _embedded_twin_hash_contract_fields as _embedded_twin_hash_contract_fields,
)
from process.importers.provider_directory.ingestion import (
    _empty_pagination_checkpoint_restart_sql as _empty_pagination_checkpoint_restart_sql,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_acquisition_root as _endpoint_dataset_acquisition_root,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_admission_handoff as _endpoint_dataset_admission_handoff,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_bulk_transaction_times as _endpoint_dataset_bulk_transaction_times,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_content_hash as _endpoint_dataset_content_hash,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_content_page as _endpoint_dataset_content_page,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_content_proof as _endpoint_dataset_content_proof,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_expected_resources as _endpoint_dataset_expected_resources,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_hash_identity as _endpoint_dataset_hash_identity,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_hash_page_sql as _endpoint_dataset_hash_page_sql,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_publication_metadata as _endpoint_dataset_publication_metadata,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_selected_resources as _endpoint_dataset_selected_resources,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_source_summary as _endpoint_dataset_source_summary,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_source_summary_metadata as _endpoint_dataset_source_summary_metadata,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_source_summary_metrics_sql as _endpoint_dataset_source_summary_metrics_sql,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_validation_proofs as _endpoint_dataset_validation_proofs,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_validation_summary as _endpoint_dataset_validation_summary,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_verification_profile as _endpoint_dataset_verification_profile,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_id_for_source_records as _endpoint_id_for_source_records,
)
from process.importers.provider_directory.ingestion import (
    _existing_endpoint_dataset_finalized_selection as _existing_endpoint_dataset_finalized_selection,
)
from process.importers.provider_directory.ingestion import _expected_uhc_resource_count as _expected_uhc_resource_count
from process.importers.provider_directory.ingestion import _fetch_alohr_graphql_page as _fetch_alohr_graphql_page
from process.importers.provider_directory.ingestion import _fetch_alohr_graphql_stream as _fetch_alohr_graphql_stream
from process.importers.provider_directory.ingestion import _fetch_pagination_checkpoint as _fetch_pagination_checkpoint
from process.importers.provider_directory.ingestion import _finalize_alohr_checkpoints as _finalize_alohr_checkpoints
from process.importers.provider_directory.ingestion import (
    _finalize_alohr_graphql_stats as _finalize_alohr_graphql_stats,
)
from process.importers.provider_directory.ingestion import _finalize_alohr_stale_rows as _finalize_alohr_stale_rows
from process.importers.provider_directory.ingestion import (
    _finalize_candidate_and_clear_checkpoints as _finalize_candidate_and_clear_checkpoints,
)
from process.importers.provider_directory.ingestion import (
    _finalize_endpoint_dataset_candidate as _finalize_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _finalize_source_pagination_checkpoints as _finalize_source_pagination_checkpoints,
)
from process.importers.provider_directory.ingestion import (
    _finalized_endpoint_dataset_import_summary as _finalized_endpoint_dataset_import_summary,
)
from process.importers.provider_directory.ingestion import (
    _finalized_endpoint_dataset_metadata as _finalized_endpoint_dataset_metadata,
)
from process.importers.provider_directory.ingestion import (
    _finalized_endpoint_dataset_verification_fields as _finalized_endpoint_dataset_verification_fields,
)
from process.importers.provider_directory.ingestion import _finalized_replay_identity as _finalized_replay_identity
from process.importers.provider_directory.ingestion import (
    _fresh_pagination_resume_state as _fresh_pagination_resume_state,
)
from process.importers.provider_directory.ingestion import (
    _handle_incomplete_source_pagination as _handle_incomplete_source_pagination,
)
from process.importers.provider_directory.ingestion import (
    _has_expired_cursor_abandonment_evidence as _has_expired_cursor_abandonment_evidence,
)
from process.importers.provider_directory.ingestion import (
    _has_matching_pagination_checkpoint_identity as _has_matching_pagination_checkpoint_identity,
)
from process.importers.provider_directory.ingestion import (
    _import_alohr_graphql_source_group as _import_alohr_graphql_source_group,
)
from process.importers.provider_directory.ingestion import (
    _initialize_alohr_graphql_import_state as _initialize_alohr_graphql_import_state,
)
from process.importers.provider_directory.ingestion import (
    _initialize_endpoint_dataset_candidate as _initialize_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _is_endpoint_dataset_publishable as _is_endpoint_dataset_publishable,
)
from process.importers.provider_directory.ingestion import (
    _is_finalized_endpoint_dataset_candidate as _is_finalized_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _is_resource_diagnostic_acquisition_complete as _is_resource_diagnostic_acquisition_complete,
)
from process.importers.provider_directory.ingestion import (
    _last_updated_partition_terminal_failure_details as _last_updated_partition_terminal_failure_details,
)
from process.importers.provider_directory.ingestion import (
    _load_alohr_graphql_stream_state as _load_alohr_graphql_stream_state,
)
from process.importers.provider_directory.ingestion import (
    _load_or_initialize_pagination_checkpoint as _load_or_initialize_pagination_checkpoint,
)
from process.importers.provider_directory.ingestion import (
    _lock_endpoint_dataset_for_validation as _lock_endpoint_dataset_for_validation,
)
from process.importers.provider_directory.ingestion import (
    _lock_validated_candidate_sources as _lock_validated_candidate_sources,
)
from process.importers.provider_directory.ingestion import (
    _locked_current_endpoint_dataset_id as _locked_current_endpoint_dataset_id,
)
from process.importers.provider_directory.ingestion import (
    _locked_endpoint_dataset_candidate_record as _locked_endpoint_dataset_candidate_record,
)
from process.importers.provider_directory.ingestion import (
    _locked_twin_root_verification_decision as _locked_twin_root_verification_decision,
)
from process.importers.provider_directory.ingestion import (
    _mark_endpoint_dataset_candidate as _mark_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _mark_failed_endpoint_dataset_without_masking as _mark_failed_endpoint_dataset_without_masking,
)
from process.importers.provider_directory.ingestion import (
    _merge_alohr_resource_diagnostic as _merge_alohr_resource_diagnostic,
)
from process.importers.provider_directory.ingestion import _merge_stale_deleted_count as _merge_stale_deleted_count
from process.importers.provider_directory.ingestion import _network_plan_edge_ctes as _network_plan_edge_ctes
from process.importers.provider_directory.ingestion import _network_plan_proof_select as _network_plan_proof_select
from process.importers.provider_directory.ingestion import _network_plan_source_ctes as _network_plan_source_ctes
from process.importers.provider_directory.ingestion import (
    _outcome_resource_count_proof as _outcome_resource_count_proof,
)
from process.importers.provider_directory.ingestion import (
    _pagination_checkpoint_adoption_sql as _pagination_checkpoint_adoption_sql,
)
from process.importers.provider_directory.ingestion import (
    _pagination_checkpoint_observation_params as _pagination_checkpoint_observation_params,
)
from process.importers.provider_directory.ingestion import (
    _pagination_checkpoint_reset_sql as _pagination_checkpoint_reset_sql,
)
from process.importers.provider_directory.ingestion import (
    _pagination_checkpoint_table_ref as _pagination_checkpoint_table_ref,
)
from process.importers.provider_directory.ingestion import (
    _pagination_terminal_failure_details as _pagination_terminal_failure_details,
)
from process.importers.provider_directory.ingestion import (
    _persist_endpoint_dataset_validation as _persist_endpoint_dataset_validation,
)
from process.importers.provider_directory.ingestion import (
    _persisted_endpoint_dataset_verification_fields as _persisted_endpoint_dataset_verification_fields,
)
from process.importers.provider_directory.ingestion import (
    _persisted_verification_admission_fields as _persisted_verification_admission_fields,
)
from process.importers.provider_directory.ingestion import (
    _persisted_verification_generation_fields as _persisted_verification_generation_fields,
)
from process.importers.provider_directory.ingestion import (
    _plan_projection_proof_counts as _plan_projection_proof_counts,
)
from process.importers.provider_directory.ingestion import (
    _policy_finalized_replay_identity as _policy_finalized_replay_identity,
)
from process.importers.provider_directory.ingestion import (
    _prepare_endpoint_dataset_candidate as _prepare_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _prepare_resource_import_source_group as _prepare_resource_import_source_group,
)
from process.importers.provider_directory.ingestion import (
    _previous_endpoint_dataset_id as _previous_endpoint_dataset_id,
)
from process.importers.provider_directory.ingestion import (
    _provider_directory_progress_counts_snapshot as _provider_directory_progress_counts_snapshot,
)
from process.importers.provider_directory.ingestion import (
    _published_endpoint_dataset_import_summary as _published_endpoint_dataset_import_summary,
)
from process.importers.provider_directory.ingestion import (
    _published_endpoint_dataset_selection as _published_endpoint_dataset_selection,
)
from process.importers.provider_directory.ingestion import (
    _raise_if_resource_import_cancelled as _raise_if_resource_import_cancelled,
)
from process.importers.provider_directory.ingestion import _record_alohr_graphql_stream as _record_alohr_graphql_stream
from process.importers.provider_directory.ingestion import (
    _record_baseline_payload_retirement as _record_baseline_payload_retirement,
)
from process.importers.provider_directory.ingestion import (
    _replace_dataset_insurance_plan_projection as _replace_dataset_insurance_plan_projection,
)
from process.importers.provider_directory.ingestion import (
    _replace_dataset_serving_relation_edges as _replace_dataset_serving_relation_edges,
)
from process.importers.provider_directory.ingestion import (
    _replay_finalized_candidate_after_cancellation as _replay_finalized_candidate_after_cancellation,
)
from process.importers.provider_directory.ingestion import (
    _replay_finalized_candidate_and_clear_checkpoints as _replay_finalized_candidate_and_clear_checkpoints,
)
from process.importers.provider_directory.ingestion import _reset_pagination_checkpoint as _reset_pagination_checkpoint
from process.importers.provider_directory.ingestion import (
    _reset_unexpected_empty_pagination_checkpoint as _reset_unexpected_empty_pagination_checkpoint,
)
from process.importers.provider_directory.ingestion import (
    _resource_group_pagination_checkpoint_context as _resource_group_pagination_checkpoint_context,
)
from process.importers.provider_directory.ingestion import (
    _resource_import_failure_source_id as _resource_import_failure_source_id,
)
from process.importers.provider_directory.ingestion import (
    _resource_import_group_failure as _resource_import_group_failure,
)
from process.importers.provider_directory.ingestion import (
    _restart_empty_pagination_checkpoint as _restart_empty_pagination_checkpoint,
)
from process.importers.provider_directory.ingestion import (
    _resumable_candidate_verification_fields as _resumable_candidate_verification_fields,
)
from process.importers.provider_directory.ingestion import (
    _retain_and_abandon_terminal_failure as _retain_and_abandon_terminal_failure,
)
from process.importers.provider_directory.ingestion import (
    _retain_terminal_import_failure as _retain_terminal_import_failure,
)
from process.importers.provider_directory.ingestion import (
    _retire_matched_twin_root_baseline_payload as _retire_matched_twin_root_baseline_payload,
)
from process.importers.provider_directory.ingestion import (
    _rows_for_compatibility_source as _rows_for_compatibility_source,
)
from process.importers.provider_directory.ingestion import (
    _save_alohr_graphql_stream_page as _save_alohr_graphql_stream_page,
)
from process.importers.provider_directory.ingestion import _save_pagination_checkpoint as _save_pagination_checkpoint
from process.importers.provider_directory.ingestion import (
    _save_pagination_checkpoint_completeness as _save_pagination_checkpoint_completeness,
)
from process.importers.provider_directory.ingestion import (
    _select_endpoint_dataset_candidate as _select_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _select_resumable_endpoint_dataset_candidate as _select_resumable_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _serialized_artifact_selection_receipt as _serialized_artifact_selection_receipt,
)
from process.importers.provider_directory.ingestion import (
    _serialized_subset_completion_proof_pair as _serialized_subset_completion_proof_pair,
)
from process.importers.provider_directory.ingestion import (
    _server_issued_subset_source_scope_hash as _server_issued_subset_source_scope_hash,
)
from process.importers.provider_directory.ingestion import (
    _should_repair_empty_endpoint_dataset_orphan as _should_repair_empty_endpoint_dataset_orphan,
)
from process.importers.provider_directory.ingestion import _source_summary_counts as _source_summary_counts
from process.importers.provider_directory.ingestion import _source_summary_metric_count as _source_summary_metric_count
from process.importers.provider_directory.ingestion import (
    _source_summary_relation_edge_count as _source_summary_relation_edge_count,
)
from process.importers.provider_directory.ingestion import (
    _store_baseline_payload_retirement as _store_baseline_payload_retirement,
)
from process.importers.provider_directory.ingestion import (
    _store_dataset_validation_state as _store_dataset_validation_state,
)
from process.importers.provider_directory.ingestion import (
    _store_endpoint_dataset_verification_result as _store_endpoint_dataset_verification_result,
)
from process.importers.provider_directory.ingestion import (
    _store_validated_endpoint_dataset as _store_validated_endpoint_dataset,
)
from process.importers.provider_directory.ingestion import (
    _store_validated_endpoint_dataset_sql as _store_validated_endpoint_dataset_sql,
)
from process.importers.provider_directory.ingestion import (
    _stored_candidate_content_proof as _stored_candidate_content_proof,
)
from process.importers.provider_directory.ingestion import _subset_acquired_page_sql as _subset_acquired_page_sql
from process.importers.provider_directory.ingestion import (
    _subset_acquired_resource_hashes as _subset_acquired_resource_hashes,
)
from process.importers.provider_directory.ingestion import (
    _subset_admission_raw_metadata_sha256 as _subset_admission_raw_metadata_sha256,
)
from process.importers.provider_directory.ingestion import (
    _subset_admission_seal_metadata as _subset_admission_seal_metadata,
)
from process.importers.provider_directory.ingestion import (
    _subset_admission_summary_projection as _subset_admission_summary_projection,
)
from process.importers.provider_directory.ingestion import (
    _subset_dataset_coverage_metadata as _subset_dataset_coverage_metadata,
)
from process.importers.provider_directory.ingestion import _subset_replay_metadata as _subset_replay_metadata
from process.importers.provider_directory.ingestion import (
    _subset_resource_coverage_map as _subset_resource_coverage_map,
)
from process.importers.provider_directory.ingestion import (
    _subset_twin_content_proof_fields as _subset_twin_content_proof_fields,
)
from process.importers.provider_directory.ingestion import (
    _subset_unresolved_relation_counts as _subset_unresolved_relation_counts,
)
from process.importers.provider_directory.ingestion import (
    _twin_finalized_replay_identity as _twin_finalized_replay_identity,
)
from process.importers.provider_directory.ingestion import (
    _twin_root_common_acquisition_contract as _twin_root_common_acquisition_contract,
)
from process.importers.provider_directory.ingestion import _twin_root_content_proof as _twin_root_content_proof
from process.importers.provider_directory.ingestion import _twin_root_mismatch_fields as _twin_root_mismatch_fields
from process.importers.provider_directory.ingestion import _twin_root_scope_hash as _twin_root_scope_hash
from process.importers.provider_directory.ingestion import (
    _twin_root_source_acquisition_contract as _twin_root_source_acquisition_contract,
)
from process.importers.provider_directory.ingestion import (
    _twin_root_verification_decision as _twin_root_verification_decision,
)
from process.importers.provider_directory.ingestion import (
    _twin_root_verification_scope_hash as _twin_root_verification_scope_hash,
)
from process.importers.provider_directory.ingestion import _uhc_candidate_content_proof as _uhc_candidate_content_proof
from process.importers.provider_directory.ingestion import _uhc_candidate_summary_input as _uhc_candidate_summary_input
from process.importers.provider_directory.ingestion import (
    _uhc_endpoint_dataset_source_summary as _uhc_endpoint_dataset_source_summary,
)
from process.importers.provider_directory.ingestion import _uhc_summary_category_counts as _uhc_summary_category_counts
from process.importers.provider_directory.ingestion import _uhc_summary_mapping as _uhc_summary_mapping
from process.importers.provider_directory.ingestion import _update_subset_acquired_hash as _update_subset_acquired_hash
from process.importers.provider_directory.ingestion import (
    _validate_and_finalize_import_candidate as _validate_and_finalize_import_candidate,
)
from process.importers.provider_directory.ingestion import (
    _validate_artifact_selection_receipt_summary as _validate_artifact_selection_receipt_summary,
)
from process.importers.provider_directory.ingestion import (
    _validate_current_version_census_diagnostics as _validate_current_version_census_diagnostics,
)
from process.importers.provider_directory.ingestion import (
    _validate_dataset_serving_relation_preflight as _validate_dataset_serving_relation_preflight,
)
from process.importers.provider_directory.ingestion import (
    _validate_endpoint_dataset_candidate as _validate_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _validated_census_diagnostic_count as _validated_census_diagnostic_count,
)
from process.importers.provider_directory.ingestion import (
    _validated_dataset_affiliation_organization_proof as _validated_dataset_affiliation_organization_proof,
)
from process.importers.provider_directory.ingestion import (
    _validated_dataset_insurance_plan_projection_proof as _validated_dataset_insurance_plan_projection_proof,
)
from process.importers.provider_directory.ingestion import (
    _validated_dataset_network_plan_proof as _validated_dataset_network_plan_proof,
)
from process.importers.provider_directory.ingestion import (
    _validated_endpoint_bulk_transaction_times as _validated_endpoint_bulk_transaction_times,
)
from process.importers.provider_directory.ingestion import (
    _validated_endpoint_dataset_selection as _validated_endpoint_dataset_selection,
)
from process.importers.provider_directory.ingestion import (
    _validated_serving_relation_root as _validated_serving_relation_root,
)
from process.importers.provider_directory.ingestion import (
    _validated_stored_content_proof_metadata as _validated_stored_content_proof_metadata,
)
from process.importers.provider_directory.ingestion import (
    _validated_uhc_canonical_counts as _validated_uhc_canonical_counts,
)
from process.importers.provider_directory.ingestion import _validated_uhc_drop_counts as _validated_uhc_drop_counts
from process.importers.provider_directory.ingestion import (
    _validated_uhc_source_summary_metadata as _validated_uhc_source_summary_metadata,
)
from process.importers.provider_directory.ingestion import (
    _validated_uhc_summary_count_inputs as _validated_uhc_summary_count_inputs,
)
from process.importers.provider_directory.ingestion import (
    _verification_terminal_endpoint_dataset_selection as _verification_terminal_endpoint_dataset_selection,
)
from process.importers.provider_directory.ingestion import (
    _with_subset_admission_summary as _with_subset_admission_summary,
)
from process.importers.provider_directory.ingestion import _write_alohr_graphql_page as _write_alohr_graphql_page
from process.importers.provider_directory.ingestion import (
    build_provider_directory_dataset_serving_relations as build_provider_directory_dataset_serving_relations,
)
from process.importers.provider_directory.ingestion import import_resources as _import_resources_impl
from process.importers.provider_directory.ingestion.dataset_validation import subset_coverage as subset_coverage
from process.importers.provider_directory.ingestion.group_import import network_first as network_first
from process.importers.provider_directory.ingestion.resource_import import (
    import_completion_policy as import_completion_policy,
)
from process.importers.provider_directory.ingestion.resource_import import (
    incremental_probe as incremental_probe,
)
from process.importers.provider_directory.options import (
    _PROVIDER_DIRECTORY_SOURCE_SCOPE_FIELDS as _PROVIDER_DIRECTORY_SOURCE_SCOPE_FIELDS,
)
from process.importers.provider_directory.options import AlohrAppendCallback as AlohrAppendCallback
from process.importers.provider_directory.options import AlohrGraphQLImportOptions as AlohrGraphQLImportOptions
from process.importers.provider_directory.options import AlohrGraphQLImportState as AlohrGraphQLImportState
from process.importers.provider_directory.options import AlohrGraphQLStreamSpec as AlohrGraphQLStreamSpec
from process.importers.provider_directory.options import AlohrGraphQLStreamState as AlohrGraphQLStreamState
from process.importers.provider_directory.options import LinkedResourceRuntimeOptions as LinkedResourceRuntimeOptions
from process.importers.provider_directory.options import (
    ProviderDirectoryFhirCommandOptions as ProviderDirectoryFhirCommandOptions,
)
from process.importers.provider_directory.options import (
    ProviderDirectoryResourceWriteOptions as ProviderDirectoryResourceWriteOptions,
)
from process.importers.provider_directory.options import ResourceGroupScanOptions as ResourceGroupScanOptions
from process.importers.provider_directory.options import (
    ResourceImportControlPlaneFailure as ResourceImportControlPlaneFailure,
)
from process.importers.provider_directory.options import ResourceImportGroupFailure as ResourceImportGroupFailure
from process.importers.provider_directory.options import ResourceImportProgressFailure as ResourceImportProgressFailure
from process.importers.provider_directory.options import ResourceImportSourceDecision as ResourceImportSourceDecision
from process.importers.provider_directory.options import _clean_source_id_list as _clean_source_id_list
from process.importers.provider_directory.options import (
    _provider_directory_artifact_publication_source_scope as _provider_directory_artifact_publication_source_scope,
)
from process.importers.provider_directory.options import (
    _ProviderDirectoryFhirCommandOptions as _ProviderDirectoryFhirCommandOptions,
)
from process.importers.provider_directory.options import bind_command_signature as bind_command_signature
from process.importers.provider_directory.orchestration import (
    _ADDRESS_OVERLAY_ALIAS_VIOLATION_SQL as _ADDRESS_OVERLAY_ALIAS_VIOLATION_SQL,
)
from process.importers.provider_directory.orchestration import (
    ADDRESS_OVERLAY_COMPONENT_INSERT_TEMPLATES as ADDRESS_OVERLAY_COMPONENT_INSERT_TEMPLATES,
)
from process.importers.provider_directory.orchestration import (
    ADDRESS_OVERLAY_INSERT_SQL_TEMPLATE as ADDRESS_OVERLAY_INSERT_SQL_TEMPLATE,
)
from process.importers.provider_directory.orchestration import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_REQUIRED_TABLES as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_REQUIRED_TABLES,
)
from process.importers.provider_directory.orchestration import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CATALOG_SCAN_LIMIT as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CATALOG_SCAN_LIMIT,
)
from process.importers.provider_directory.orchestration import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_LIMIT as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_LIMIT,
)
from process.importers.provider_directory.orchestration import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_MIN_AGE_SECONDS as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_MIN_AGE_SECONDS,
)
from process.importers.provider_directory.orchestration import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_HISTORY_LIMIT as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_HISTORY_LIMIT,
)
from process.importers.provider_directory.orchestration import (
    PROVIDER_DIRECTORY_NETWORK_CATALOG_REQUIRED_TABLES as PROVIDER_DIRECTORY_NETWORK_CATALOG_REQUIRED_TABLES,
)
from process.importers.provider_directory.orchestration import (
    _address_alias_artifact_generation as _address_alias_artifact_generation,
)
from process.importers.provider_directory.orchestration import _address_alias_generation as _address_alias_generation
from process.importers.provider_directory.orchestration import (
    _address_overlay_alias_violation as _address_overlay_alias_violation,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_component_insert_sql as _address_overlay_component_insert_sql,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_contact_sql_context as _address_overlay_contact_sql_context,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_index_name as _address_overlay_index_name,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_missing_requirement as _address_overlay_missing_requirement,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_publish_result as _address_overlay_publish_result,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_query_params as _address_overlay_query_params,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_scope_sources as _address_overlay_scope_sources,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_sql_context as _address_overlay_sql_context,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_stage_catalog_rows as _address_overlay_stage_catalog_rows,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_stage_cleanup_counts as _address_overlay_stage_cleanup_counts,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_stage_owners as _address_overlay_stage_owners,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_stage_retention_status as _address_overlay_stage_retention_status,
)
from process.importers.provider_directory.orchestration import (
    _address_overlay_stage_table_name as _address_overlay_stage_table_name,
)
from process.importers.provider_directory.orchestration import (
    _backfill_address_overlay_stage_coordinates as _backfill_address_overlay_stage_coordinates,
)
from process.importers.provider_directory.orchestration import (
    _backfill_address_overlay_stage_formatted_addresses as _backfill_address_overlay_stage_formatted_addresses,
)
from process.importers.provider_directory.orchestration import (
    _backfill_address_overlay_stage_premise_keys as _backfill_address_overlay_stage_premise_keys,
)
from process.importers.provider_directory.orchestration import (
    _backfill_archive_openaddresses_coordinates as _backfill_archive_openaddresses_coordinates,
)
from process.importers.provider_directory.orchestration import (
    _build_provider_directory_address_overlay_stage as _build_provider_directory_address_overlay_stage,
)
from process.importers.provider_directory.orchestration import (
    _cleanup_orphan_address_overlay_stages as _cleanup_orphan_address_overlay_stages,
)
from process.importers.provider_directory.orchestration import (
    _copy_existing_address_overlay as _copy_existing_address_overlay,
)
from process.importers.provider_directory.orchestration import (
    _copy_existing_network_catalog as _copy_existing_network_catalog,
)
from process.importers.provider_directory.orchestration import (
    _create_address_overlay_stage_indexes as _create_address_overlay_stage_indexes,
)
from process.importers.provider_directory.orchestration import (
    _create_provider_directory_address_overlay_indexes as _create_provider_directory_address_overlay_indexes,
)
from process.importers.provider_directory.orchestration import (
    _create_provider_directory_network_catalog_indexes as _create_provider_directory_network_catalog_indexes,
)
from process.importers.provider_directory.orchestration import (
    _dataset_rehydrate_resource_types as _dataset_rehydrate_resource_types,
)
from process.importers.provider_directory.orchestration import (
    _dataset_rehydration_request as _dataset_rehydration_request,
)
from process.importers.provider_directory.orchestration import (
    _dataset_rehydration_runtime as _dataset_rehydration_runtime,
)
from process.importers.provider_directory.orchestration import (
    _dedupe_address_overlay_stage as _dedupe_address_overlay_stage,
)
from process.importers.provider_directory.orchestration import (
    _drop_address_overlay_stage_best_effort as _drop_address_overlay_stage_best_effort,
)
from process.importers.provider_directory.orchestration import (
    _drop_import_seen_stage_table as _drop_import_seen_stage_table,
)
from process.importers.provider_directory.orchestration import (
    _empty_network_catalog_scope as _empty_network_catalog_scope,
)
from process.importers.provider_directory.orchestration import (
    _ensure_import_seen_stage_table as _ensure_import_seen_stage_table,
)
from process.importers.provider_directory.orchestration import (
    _ensure_provider_directory_address_overlay_table as _ensure_provider_directory_address_overlay_table,
)
from process.importers.provider_directory.orchestration import (
    _ensure_provider_directory_import_seen_table as _ensure_provider_directory_import_seen_table,
)
from process.importers.provider_directory.orchestration import (
    _ensure_provider_directory_model_columns as _ensure_provider_directory_model_columns,
)
from process.importers.provider_directory.orchestration import (
    _ensure_provider_directory_network_catalog_populated as _ensure_provider_directory_network_catalog_populated,
)
from process.importers.provider_directory.orchestration import (
    _ensure_provider_directory_network_catalog_table as _ensure_provider_directory_network_catalog_table,
)
from process.importers.provider_directory.orchestration import (
    _ensure_provider_directory_source_column_types as _ensure_provider_directory_source_column_types,
)
from process.importers.provider_directory.orchestration import (
    _ensure_provider_directory_tables as _ensure_provider_directory_tables,
)
from process.importers.provider_directory.orchestration import (
    _expected_uhc_publication_identity as _expected_uhc_publication_identity,
)
from process.importers.provider_directory.orchestration import (
    _has_provider_directory_network_catalog_rows as _has_provider_directory_network_catalog_rows,
)
from process.importers.provider_directory.orchestration import (
    _hydrate_address_overlay_stage_from_archive as _hydrate_address_overlay_stage_from_archive,
)
from process.importers.provider_directory.orchestration import (
    _import_resources_with_source_http_session as _import_resources_with_source_http_session,
)
from process.importers.provider_directory.orchestration import (
    _is_address_corroboration_published as _is_address_corroboration_published,
)
from process.importers.provider_directory.orchestration import (
    _is_rehydration_output_replay_valid as _is_rehydration_output_replay_valid,
)
from process.importers.provider_directory.orchestration import (
    _location_archive_stage_table_name as _location_archive_stage_table_name,
)
from process.importers.provider_directory.orchestration import (
    _materialize_address_overlay_aliases as _materialize_address_overlay_aliases,
)
from process.importers.provider_directory.orchestration import (
    _network_catalog_index_name as _network_catalog_index_name,
)
from process.importers.provider_directory.orchestration import (
    _network_catalog_missing_requirement as _network_catalog_missing_requirement,
)
from process.importers.provider_directory.orchestration import (
    _network_catalog_scope_sources as _network_catalog_scope_sources,
)
from process.importers.provider_directory.orchestration import (
    _network_catalog_stage_table_name as _network_catalog_stage_table_name,
)
from process.importers.provider_directory.orchestration import (
    _no_scoped_address_overlay_sources_result as _no_scoped_address_overlay_sources_result,
)
from process.importers.provider_directory.orchestration import (
    _normalize_address_overlay_stage_countries as _normalize_address_overlay_stage_countries,
)
from process.importers.provider_directory.orchestration import (
    _populate_address_overlay_stage as _populate_address_overlay_stage,
)
from process.importers.provider_directory.orchestration import (
    _populate_network_catalog_stage as _populate_network_catalog_stage,
)
from process.importers.provider_directory.orchestration import (
    _prepare_import_seen_stage_lookup as _prepare_import_seen_stage_lookup,
)
from process.importers.provider_directory.orchestration import (
    _prepare_provider_directory_job_tables as _prepare_provider_directory_job_tables,
)
from process.importers.provider_directory.orchestration import (
    _prepared_address_overlay_result as _prepared_address_overlay_result,
)
from process.importers.provider_directory.orchestration import (
    _provider_directory_existing_index_names as _provider_directory_existing_index_names,
)
from process.importers.provider_directory.orchestration import (
    _provider_directory_location_archive_scope_sql as _provider_directory_location_archive_scope_sql,
)
from process.importers.provider_directory.orchestration import (
    _provider_directory_openaddresses_archive_backfill_sql as _provider_directory_openaddresses_archive_backfill_sql,
)
from process.importers.provider_directory.orchestration import (
    _publish_provider_directory_artifacts as _publish_provider_directory_artifacts,
)
from process.importers.provider_directory.orchestration import (
    _record_address_alias_artifact_generation as _record_address_alias_artifact_generation,
)
from process.importers.provider_directory.orchestration import (
    _rehydrate_prepared_dataset as _rehydrate_prepared_dataset,
)
from process.importers.provider_directory.orchestration import (
    _rehydration_completed_generation as _rehydration_completed_generation,
)
from process.importers.provider_directory.orchestration import (
    _rehydration_output_summaries as _rehydration_output_summaries,
)
from process.importers.provider_directory.orchestration import _reject_rehydration_upsert as _reject_rehydration_upsert
from process.importers.provider_directory.orchestration import (
    _rename_address_overlay_stage_indexes as _rename_address_overlay_stage_indexes,
)
from process.importers.provider_directory.orchestration import (
    _rename_network_catalog_stage_indexes as _rename_network_catalog_stage_indexes,
)
from process.importers.provider_directory.orchestration import (
    _rewrite_address_overlay_alias_rows as _rewrite_address_overlay_alias_rows,
)
from process.importers.provider_directory.orchestration import (
    _run_provider_directory_dataset_rehydrate as _run_provider_directory_dataset_rehydrate,
)
from process.importers.provider_directory.orchestration import _scope_source_rows as _scope_source_rows
from process.importers.provider_directory.orchestration import (
    _swap_address_overlay_stage as _swap_address_overlay_stage,
)
from process.importers.provider_directory.orchestration import (
    _swap_network_catalog_stage as _swap_network_catalog_stage,
)
from process.importers.provider_directory.orchestration import (
    _validate_rehydration_input as _validate_rehydration_input,
)
from process.importers.provider_directory.orchestration import (
    _verify_pinned_rehydration_digest as _verify_pinned_rehydration_digest,
)
from process.importers.provider_directory.orchestration import (
    address_overlay_coordinate_columns_sql as address_overlay_coordinate_columns_sql,
)
from process.importers.provider_directory.orchestration import (
    address_overlay_formatted_address_columns_sql as address_overlay_formatted_address_columns_sql,
)
from process.importers.provider_directory.orchestration import (
    address_overlay_member_column_sql as address_overlay_member_column_sql,
)
from process.importers.provider_directory.orchestration import (
    address_overlay_premise_key_column_sql as address_overlay_premise_key_column_sql,
)
from process.importers.provider_directory.orchestration import (
    address_overlay_telehealth_column_sql as address_overlay_telehealth_column_sql,
)
from process.importers.provider_directory.orchestration import (
    provider_directory_address_overlay_insert_sql as provider_directory_address_overlay_insert_sql,
)
from process.importers.provider_directory.orchestration import (
    provider_directory_address_overlay_table_sql as provider_directory_address_overlay_table_sql,
)
from process.importers.provider_directory.orchestration import (
    provider_directory_location_archive_stage_sql as provider_directory_location_archive_stage_sql,
)
from process.importers.provider_directory.orchestration import (
    provider_directory_network_catalog_insert_sql as provider_directory_network_catalog_insert_sql,
)
from process.importers.provider_directory.orchestration import (
    provider_directory_network_catalog_table_sql as provider_directory_network_catalog_table_sql,
)
from process.importers.provider_directory.orchestration import (
    publish_provider_directory_address_overlay as publish_provider_directory_address_overlay,
)
from process.importers.provider_directory.orchestration import (
    publish_provider_directory_location_archive as publish_provider_directory_location_archive,
)
from process.importers.provider_directory.orchestration import (
    publish_provider_directory_network_catalog as publish_provider_directory_network_catalog,
)
from process.importers.provider_directory.orchestration import (
    run_provider_directory_fhir_command as run_provider_directory_fhir_command,
)
from process.importers.provider_directory.orchestration import (
    run_provider_directory_fhir_data as _run_provider_directory_fhir_data_impl,
)
from process.importers.provider_directory.orchestration import shutdown as shutdown
from process.importers.provider_directory.orchestration import startup as startup
from process.importers.provider_directory.orchestration.address_overlay_publish import (
    _clean_address_overlay_components as _clean_address_overlay_components,
)
from process.importers.provider_directory.orchestration.address_overlay_publish import (
    overlay_batch as overlay_batch,
)
from process.importers.provider_directory.orchestration.dataset_rehydrate import (
    DEFAULT_DATASET_REHYDRATE_BATCH_SIZE as DEFAULT_DATASET_REHYDRATE_BATCH_SIZE,
)
from process.importers.provider_directory.orchestration.dataset_rehydrate import (
    uhc_publication_identity as uhc_publication_identity,
)
from process.importers.provider_directory.orchestration.run_import_stage import stage2_progress as stage2_progress
from process.importers.provider_directory.orchestration.worker_lifecycle import (
    _apply_provider_directory_refresh_preset as _apply_provider_directory_refresh_preset,
)
from process.importers.provider_directory.pagination import (
    _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY as _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY,
)
from process.importers.provider_directory.pagination import (
    BULK_EXPORT_DEFAULT_LEASE_SECONDS as BULK_EXPORT_DEFAULT_LEASE_SECONDS,
)
from process.importers.provider_directory.pagination import (
    BULK_EXPORT_DEFAULT_OUTPUT_CONCURRENCY as BULK_EXPORT_DEFAULT_OUTPUT_CONCURRENCY,
)
from process.importers.provider_directory.pagination import (
    BULK_EXPORT_MAX_LEASE_SECONDS as BULK_EXPORT_MAX_LEASE_SECONDS,
)
from process.importers.provider_directory.pagination import (
    BULK_EXPORT_MIN_LEASE_SECONDS as BULK_EXPORT_MIN_LEASE_SECONDS,
)
from process.importers.provider_directory.pagination import (
    DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS as DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS,
)
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES as DEFAULT_RESOURCES
from process.importers.provider_directory.pagination import DEFAULT_STREAM_BATCH_SIZE as DEFAULT_STREAM_BATCH_SIZE
from process.importers.provider_directory.pagination import (
    IDAHO_MEDICAID_LEGACY_PROVIDER_DIRECTORY_BASE as IDAHO_MEDICAID_LEGACY_PROVIDER_DIRECTORY_BASE,
)
from process.importers.provider_directory.pagination import (
    IDAHO_MEDICAID_PAGINATION_HOST as IDAHO_MEDICAID_PAGINATION_HOST,
)
from process.importers.provider_directory.pagination import (
    IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE as IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE,
)
from process.importers.provider_directory.pagination import (
    IDAHO_MEDICAID_RESOURCE_PROFILES as IDAHO_MEDICAID_RESOURCE_PROFILES,
)
from process.importers.provider_directory.pagination import (
    LAST_UPDATED_PARTITION_STRATEGY_VERSION as LAST_UPDATED_PARTITION_STRATEGY_VERSION,
)
from process.importers.provider_directory.pagination import (
    NEBRASKA_DHHS_PAGINATION_HOST as NEBRASKA_DHHS_PAGINATION_HOST,
)
from process.importers.provider_directory.pagination import (
    NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE as NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE,
)
from process.importers.provider_directory.pagination import (
    SYNTHETIC_POSITION_PAGE_GUARD_KEY as SYNTHETIC_POSITION_PAGE_GUARD_KEY,
)
from process.importers.provider_directory.pagination import (
    SYNTHETIC_POSITION_PAGE_GUARD_VERSION as SYNTHETIC_POSITION_PAGE_GUARD_VERSION,
)
from process.importers.provider_directory.pagination import BulkExportCheckpointIdentity as BulkExportCheckpointIdentity
from process.importers.provider_directory.pagination import BulkExportFetchOptions as BulkExportFetchOptions
from process.importers.provider_directory.pagination import BulkExportManifest as BulkExportManifest
from process.importers.provider_directory.pagination import BulkExportManifestOutput as BulkExportManifestOutput
from process.importers.provider_directory.pagination import BulkExportOutputValidator as BulkExportOutputValidator
from process.importers.provider_directory.pagination import BulkExportPollContext as BulkExportPollContext
from process.importers.provider_directory.pagination import BulkExportPollOptions as BulkExportPollOptions
from process.importers.provider_directory.pagination import BulkExportRuntimeOptions as BulkExportRuntimeOptions
from process.importers.provider_directory.pagination import BulkExportStreamOptions as BulkExportStreamOptions
from process.importers.provider_directory.pagination import BulkExportStreamState as BulkExportStreamState
from process.importers.provider_directory.pagination import BulkOutputRequest as BulkOutputRequest
from process.importers.provider_directory.pagination import BulkOutputResumeOptions as BulkOutputResumeOptions
from process.importers.provider_directory.pagination import CareSourceCensusFetch as CareSourceCensusFetch
from process.importers.provider_directory.pagination import (
    CareSourceOpaqueCursorOutcome as CareSourceOpaqueCursorOutcome,
)
from process.importers.provider_directory.pagination import CurrentVersionCensusFetch as CurrentVersionCensusFetch
from process.importers.provider_directory.pagination import CurrentVersionCensusOutcome as CurrentVersionCensusOutcome
from process.importers.provider_directory.pagination import (
    CurrentVersionCensusTerminalState as CurrentVersionCensusTerminalState,
)
from process.importers.provider_directory.pagination import EndpointDatasetCandidate as EndpointDatasetCandidate
from process.importers.provider_directory.pagination import (
    EndpointDatasetCandidateSelection as EndpointDatasetCandidateSelection,
)
from process.importers.provider_directory.pagination import EndpointDatasetContentProof as EndpointDatasetContentProof
from process.importers.provider_directory.pagination import (
    EndpointDatasetVerificationProfile as EndpointDatasetVerificationProfile,
)
from process.importers.provider_directory.pagination import EndpointDatasetWriteScope as EndpointDatasetWriteScope
from process.importers.provider_directory.pagination import LastUpdatedCensusRequest as LastUpdatedCensusRequest
from process.importers.provider_directory.pagination import (
    LastUpdatedCompletenessCensus as LastUpdatedCompletenessCensus,
)
from process.importers.provider_directory.pagination import LastUpdatedCountFetch as LastUpdatedCountFetch
from process.importers.provider_directory.pagination import LastUpdatedPartitionConfig as LastUpdatedPartitionConfig
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionInitialization as LastUpdatedPartitionInitialization,
)
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionPassProof as LastUpdatedPartitionPassProof,
)
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionProofCounts as LastUpdatedPartitionProofCounts,
)
from process.importers.provider_directory.pagination import LastUpdatedPartitionResume as LastUpdatedPartitionResume
from process.importers.provider_directory.pagination import LastUpdatedPartitionStage as LastUpdatedPartitionStage
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionStageOptions as LastUpdatedPartitionStageOptions,
)
from process.importers.provider_directory.pagination import LastUpdatedPartitionState as LastUpdatedPartitionState
from process.importers.provider_directory.pagination import LastUpdatedWindowFetch as LastUpdatedWindowFetch
from process.importers.provider_directory.pagination import (
    PartitionCandidateStageRequest as PartitionCandidateStageRequest,
)
from process.importers.provider_directory.pagination import (
    ProviderDirectoryPaginationTerminalFailure as ProviderDirectoryPaginationTerminalFailure,
)
from process.importers.provider_directory.pagination import (
    ScanPractitionerRoleFetchOptions as ScanPractitionerRoleFetchOptions,
)
from process.importers.provider_directory.pagination import UHCPlanGraphAcquisition as UHCPlanGraphAcquisition
from process.importers.provider_directory.pagination import UHCPlanGraphCollectionState as UHCPlanGraphCollectionState
from process.importers.provider_directory.pagination import UHCPlanGraphSnapshot as UHCPlanGraphSnapshot
from process.importers.provider_directory.pagination import (
    _bulk_checkpoint_lease_seconds as _bulk_checkpoint_lease_seconds,
)
from process.importers.provider_directory.pagination import (
    _BulkCapabilityRefreshProgress as _BulkCapabilityRefreshProgress,
)
from process.importers.provider_directory.pagination import (
    _current_version_census_page_count as _current_version_census_page_count,
)
from process.importers.provider_directory.pagination import (
    _CurrentVersionCensusTerminalProofRejected as _CurrentVersionCensusTerminalProofRejected,
)
from process.importers.provider_directory.pagination import (
    _is_idaho_medicaid_query_valid as _is_idaho_medicaid_query_valid,
)
from process.importers.provider_directory.pagination import (
    _pagination_checkpoint_guard_key as _pagination_checkpoint_guard_key,
)
from process.importers.provider_directory.pagination import (
    _PaginationCheckpointGuardDatabase as _PaginationCheckpointGuardDatabase,
)
from process.importers.provider_directory.pagination import (
    _PaginationCheckpointGuardLease as _PaginationCheckpointGuardLease,
)
from process.importers.provider_directory.pagination import (
    _PractitionerRoleReverseLookupRequest as _PractitionerRoleReverseLookupRequest,
)
from process.importers.provider_directory.pagination import _PublicBulkResolver as _PublicBulkResolver
from process.importers.provider_directory.pagination import (
    _resolved_current_version_census_continuation as _resolved_current_version_census_continuation,
)
from process.importers.provider_directory.pagination import (
    _resolved_current_version_census_page_url as _resolved_current_version_census_page_url,
)
from process.importers.provider_directory.pagination import (
    _resolved_idaho_medicaid_next_url as _resolved_idaho_medicaid_next_url,
)
from process.importers.provider_directory.pagination import _resolved_molina_next_url as _resolved_molina_next_url
from process.importers.provider_directory.pagination import (
    _sanitized_resource_diagnostics as _sanitized_resource_diagnostics,
)
from process.importers.provider_directory.pagination import _StreamedResourceRowBuffer as _StreamedResourceRowBuffer
from process.importers.provider_directory.pagination import (
    _synthetic_position_page_guard_completeness as _synthetic_position_page_guard_completeness,
)
from process.importers.provider_directory.pagination import (
    _synthetic_position_page_guard_error as _synthetic_position_page_guard_error,
)
from process.importers.provider_directory.pagination import (
    _synthetic_position_resume_guard as _synthetic_position_resume_guard,
)
from process.importers.provider_directory.pagination import _url_https_port as _url_https_port
from process.importers.provider_directory.pagination import (
    _validated_offset_pagination_parts as _validated_offset_pagination_parts,
)
from process.importers.provider_directory.pagination import (
    _validated_semantic_projection_as_of as _validated_semantic_projection_as_of,
)
from process.importers.provider_directory.projection import (
    _admit_affected_npi_projection as _admit_affected_npi_projection,
)
from process.importers.provider_directory.projection import (
    _advance_profile_evidence_batch_progress as _advance_profile_evidence_batch_progress,
)
from process.importers.provider_directory.projection import (
    _affected_npi_payload_transaction as _affected_npi_payload_transaction,
)
from process.importers.provider_directory.projection import (
    _affected_npi_projection_values as _affected_npi_projection_values,
)
from process.importers.provider_directory.projection import _analyze_affected_npi_stage as _analyze_affected_npi_stage
from process.importers.provider_directory.projection import (
    _assert_evidence_batch_storage as _assert_evidence_batch_storage,
)
from process.importers.provider_directory.projection import (
    _assert_profile_build_capacity_admitted as _assert_profile_build_capacity_admitted,
)
from process.importers.provider_directory.projection import (
    _assert_provider_directory_profile_bucket_index as _assert_provider_directory_profile_bucket_index,
)
from process.importers.provider_directory.projection import (
    _attach_profile_capacity_metrics as _attach_profile_capacity_metrics,
)
from process.importers.provider_directory.projection import (
    _attach_profile_delta_metrics as _attach_profile_delta_metrics,
)
from process.importers.provider_directory.projection import (
    _build_provider_directory_profile_stages as _build_provider_directory_profile_stages,
)
from process.importers.provider_directory.projection import (
    _capture_profile_evidence_preflight_reader as _capture_profile_evidence_preflight_reader,
)
from process.importers.provider_directory.projection import _compact_window_projections as _compact_window_projections
from process.importers.provider_directory.projection import _compact_worker_capture as _compact_worker_capture
from process.importers.provider_directory.projection import _compact_worker_wave_summary as _compact_worker_wave_summary
from process.importers.provider_directory.projection import (
    _consume_bounded_evidence_outcomes as _consume_bounded_evidence_outcomes,
)
from process.importers.provider_directory.projection import (
    _consume_profile_compact_worker_outcomes as _consume_profile_compact_worker_outcomes,
)
from process.importers.provider_directory.projection import (
    _consume_profile_evidence_worker_outcomes as _consume_profile_evidence_worker_outcomes,
)
from process.importers.provider_directory.projection import _evidence_window_projections as _evidence_window_projections
from process.importers.provider_directory.projection import _evidence_worker_capture as _evidence_worker_capture
from process.importers.provider_directory.projection import _execute_affected_npi_insert as _execute_affected_npi_insert
from process.importers.provider_directory.projection import (
    _execute_bounded_evidence_window as _execute_bounded_evidence_window,
)
from process.importers.provider_directory.projection import (
    _execute_bounded_profile_evidence_plan as _execute_bounded_profile_evidence_plan,
)
from process.importers.provider_directory.projection import _execute_compact_insert as _execute_compact_insert
from process.importers.provider_directory.projection import (
    _execute_owned_compact_payload as _execute_owned_compact_payload,
)
from process.importers.provider_directory.projection import (
    _execute_owned_profile_evidence_batch as _execute_owned_profile_evidence_batch,
)
from process.importers.provider_directory.projection import (
    _execute_profile_compact_checked_statement as _execute_profile_compact_checked_statement,
)
from process.importers.provider_directory.projection import (
    _execute_profile_evidence_batch as _execute_profile_evidence_batch,
)
from process.importers.provider_directory.projection import (
    _execute_profile_evidence_batch_statement as _execute_profile_evidence_batch_statement,
)
from process.importers.provider_directory.projection import (
    _execute_profile_evidence_insert_statement as _execute_profile_evidence_insert_statement,
)
from process.importers.provider_directory.projection import (
    _execute_provider_directory_profile_compact_batch as _execute_provider_directory_profile_compact_batch,
)
from process.importers.provider_directory.projection import (
    _execute_provider_directory_profile_compact_statement as _execute_provider_directory_profile_compact_statement,
)
from process.importers.provider_directory.projection import (
    _finalize_provider_directory_profile_stages as _finalize_provider_directory_profile_stages,
)
from process.importers.provider_directory.projection import (
    _finish_profile_evidence_window as _finish_profile_evidence_window,
)
from process.importers.provider_directory.projection import (
    _gather_provider_directory_profile_tasks as _gather_provider_directory_profile_tasks,
)
from process.importers.provider_directory.projection import (
    _has_provider_directory_profile_artifacts as _has_provider_directory_profile_artifacts,
)
from process.importers.provider_directory.projection import (
    _initialize_profile_evidence_plan as _initialize_profile_evidence_plan,
)
from process.importers.provider_directory.projection import _is_current_compact_worker as _is_current_compact_worker
from process.importers.provider_directory.projection import _is_current_evidence_worker as _is_current_evidence_worker
from process.importers.provider_directory.projection import _is_measured_compact_outcome as _is_measured_compact_outcome
from process.importers.provider_directory.projection import (
    _is_measured_evidence_outcome as _is_measured_evidence_outcome,
)
from process.importers.provider_directory.projection import (
    _is_native_preflight_reader_complete as _is_native_preflight_reader_complete,
)
from process.importers.provider_directory.projection import (
    _log_profile_evidence_batch_started as _log_profile_evidence_batch_started,
)
from process.importers.provider_directory.projection import (
    _mark_profile_build_failure_drained as _mark_profile_build_failure_drained,
)
from process.importers.provider_directory.projection import (
    _native_preflight_projection_entries as _native_preflight_projection_entries,
)
from process.importers.provider_directory.projection import _populate_affected_npi_delta as _populate_affected_npi_delta
from process.importers.provider_directory.projection import (
    _populate_affected_npi_sources as _populate_affected_npi_sources,
)
from process.importers.provider_directory.projection import _populate_affected_npi_stage as _populate_affected_npi_stage
from process.importers.provider_directory.projection import (
    _populate_affected_npi_windows as _populate_affected_npi_windows,
)
from process.importers.provider_directory.projection import (
    _populate_claimed_provider_directory_profile_stages as _populate_claimed_provider_directory_profile_stages,
)
from process.importers.provider_directory.projection import (
    _populate_provider_directory_profile_compact_stage as _populate_provider_directory_profile_compact_stage,
)
from process.importers.provider_directory.projection import (
    _populate_provider_directory_profile_evidence_stage as _populate_provider_directory_profile_evidence_stage,
)
from process.importers.provider_directory.projection import (
    _preflight_profile_compact_stage_capacity as _preflight_profile_compact_stage_capacity,
)
from process.importers.provider_directory.projection import (
    _preflight_profile_compact_window_capacity as _preflight_profile_compact_window_capacity,
)
from process.importers.provider_directory.projection import (
    _preflight_profile_evidence_stage_capacity as _preflight_profile_evidence_stage_capacity,
)
from process.importers.provider_directory.projection import (
    _preflight_profile_evidence_window_capacity as _preflight_profile_evidence_window_capacity,
)
from process.importers.provider_directory.projection import _prepare_profile_delta_stage as _prepare_profile_delta_stage
from process.importers.provider_directory.projection import (
    _prepare_profile_evidence_bucket_indexes as _prepare_profile_evidence_bucket_indexes,
)
from process.importers.provider_directory.projection import (
    _prepare_profile_full_swap_stages as _prepare_profile_full_swap_stages,
)
from process.importers.provider_directory.projection import (
    _prepare_provider_directory_profile_stages as _prepare_provider_directory_profile_stages,
)
from process.importers.provider_directory.projection import (
    _prepared_profile_delta_relation_values as _prepared_profile_delta_relation_values,
)
from process.importers.provider_directory.projection import (
    _prepared_profile_delta_selection_values as _prepared_profile_delta_selection_values,
)
from process.importers.provider_directory.projection import (
    _prepared_profile_delta_source_values as _prepared_profile_delta_source_values,
)
from process.importers.provider_directory.projection import (
    _profile_bucket_index_metrics as _profile_bucket_index_metrics,
)
from process.importers.provider_directory.projection import _profile_bucket_index_row as _profile_bucket_index_row
from process.importers.provider_directory.projection import _profile_compact_sql_args as _profile_compact_sql_args
from process.importers.provider_directory.projection import (
    _profile_compact_stage_context as _profile_compact_stage_context,
)
from process.importers.provider_directory.projection import _profile_compact_stage_refs as _profile_compact_stage_refs
from process.importers.provider_directory.projection import _profile_delta_metric_refs as _profile_delta_metric_refs
from process.importers.provider_directory.projection import (
    _profile_delta_preparation_context as _profile_delta_preparation_context,
)
from process.importers.provider_directory.projection import (
    _profile_evidence_batch_params as _profile_evidence_batch_params,
)
from process.importers.provider_directory.projection import (
    _profile_evidence_statement_capture as _profile_evidence_statement_capture,
)
from process.importers.provider_directory.projection import (
    _profile_evidence_transaction_capture as _profile_evidence_transaction_capture,
)
from process.importers.provider_directory.projection import _profile_evidence_window_end as _profile_evidence_window_end
from process.importers.provider_directory.projection import (
    _profile_owned_transaction_capture as _profile_owned_transaction_capture,
)
from process.importers.provider_directory.projection import (
    _profile_preflight_projection_capture as _profile_preflight_projection_capture,
)
from process.importers.provider_directory.projection import (
    _profile_preflight_reader_summary as _profile_preflight_reader_summary,
)
from process.importers.provider_directory.projection import _profile_projection_totals as _profile_projection_totals
from process.importers.provider_directory.projection import (
    _project_owned_profile_compact_batch as _project_owned_profile_compact_batch,
)
from process.importers.provider_directory.projection import (
    _project_owned_profile_evidence_batch as _project_owned_profile_evidence_batch,
)
from process.importers.provider_directory.projection import (
    _project_profile_evidence_batch as _project_profile_evidence_batch,
)
from process.importers.provider_directory.projection import (
    _project_profile_evidence_batch_with_capacity as _project_profile_evidence_batch_with_capacity,
)
from process.importers.provider_directory.projection import (
    _project_provider_directory_profile_compact_batch as _project_provider_directory_profile_compact_batch,
)
from process.importers.provider_directory.projection import (
    _provider_directory_profile_build_guards as _provider_directory_profile_build_guards,
)
from process.importers.provider_directory.projection import (
    _provider_directory_profile_frozen_wave_end as _provider_directory_profile_frozen_wave_end,
)
from process.importers.provider_directory.projection import (
    _provider_directory_profile_metrics as _provider_directory_profile_metrics,
)
from process.importers.provider_directory.projection import (
    _provider_directory_profile_window_end as _provider_directory_profile_window_end,
)
from process.importers.provider_directory.projection import (
    _ProviderDirectoryProfilePublishResult as _ProviderDirectoryProfilePublishResult,
)
from process.importers.provider_directory.projection import (
    _publish_provider_directory_profile_target as _publish_provider_directory_profile_target,
)
from process.importers.provider_directory.projection import (
    _record_compact_worker_outcome as _record_compact_worker_outcome,
)
from process.importers.provider_directory.projection import (
    _record_profile_compact_preflight_outcome as _record_profile_compact_preflight_outcome,
)
from process.importers.provider_directory.projection import (
    _record_profile_evidence_worker_outcome as _record_profile_evidence_worker_outcome,
)
from process.importers.provider_directory.projection import (
    _resolve_evidence_batch_projection as _resolve_evidence_batch_projection,
)
from process.importers.provider_directory.projection import (
    _retain_profile_preflight_native_outcomes as _retain_profile_preflight_native_outcomes,
)
from process.importers.provider_directory.projection import _run_profile_compact_window as _run_profile_compact_window
from process.importers.provider_directory.projection import _run_profile_evidence_window as _run_profile_evidence_window
from process.importers.provider_directory.projection import (
    _start_profile_evidence_window as _start_profile_evidence_window,
)
from process.importers.provider_directory.projection import (
    _validate_profile_bucket_index_shape as _validate_profile_bucket_index_shape,
)
from process.importers.provider_directory.projection import (
    _validate_profile_evidence_artifact_scope as _validate_profile_evidence_artifact_scope,
)
from process.importers.provider_directory.projection import (
    _validated_affected_npi_insert as _validated_affected_npi_insert,
)
from process.importers.provider_directory.projection import (
    publish_provider_directory_profile as publish_provider_directory_profile,
)
from process.importers.provider_directory.projection.affected_npi import (
    profile_payload_custody as profile_payload_custody,
)
from process.importers.provider_directory.projection.evidence_batch import profile_owned_wal as profile_owned_wal
from process.importers.provider_directory.projection.evidence_batch import (
    profile_statement_wal as profile_statement_wal,
)
from process.importers.provider_directory.publication import _PUBLISH_SCOPE_UNSET as _PUBLISH_SCOPE_UNSET
from process.importers.provider_directory.publication import ENDPOINT_DATASET_PUBLISHED as ENDPOINT_DATASET_PUBLISHED
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_LEGACY_IDENTIFIER_HEX_LENGTH as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_LEGACY_IDENTIFIER_HEX_LENGTH,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence as ProviderDirectoryArtifactBuildFence,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale as ProviderDirectoryArtifactBuildStale,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactCutoverConflict as ProviderDirectoryArtifactCutoverConflict,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactDataset as ProviderDirectoryArtifactDataset,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactDatasetFence as ProviderDirectoryArtifactDatasetFence,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactPromotionIdentity as ProviderDirectoryArtifactPromotionIdentity,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactPublishRequest as ProviderDirectoryArtifactPublishRequest,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryPreparedArtifactStage as ProviderDirectoryPreparedArtifactStage,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryPreparedProfileDelta as ProviderDirectoryPreparedProfileDelta,
)
from process.importers.provider_directory.publication import (
    _address_overlay_stage_owner_token as _address_overlay_stage_owner_token,
)
from process.importers.provider_directory.publication import (
    _ArtifactBaselineProofFragments as _ArtifactBaselineProofFragments,
)
from process.importers.provider_directory.publication import (
    _ArtifactBaselineProofOptions as _ArtifactBaselineProofOptions,
)
from process.importers.provider_directory.publication import (
    _ArtifactContentProofIdentity as _ArtifactContentProofIdentity,
)
from process.importers.provider_directory.publication import (
    _ArtifactDatasetProjectionOptions as _ArtifactDatasetProjectionOptions,
)
from process.importers.provider_directory.publication import _ArtifactPromotionEvidence as _ArtifactPromotionEvidence
from process.importers.provider_directory.publication import (
    _ArtifactResourceMaterializationContext as _ArtifactResourceMaterializationContext,
)
from process.importers.provider_directory.publication import (
    _ArtifactResourceMaterializationState as _ArtifactResourceMaterializationState,
)
from process.importers.provider_directory.publication import (
    _ArtifactScopeConsumptionOwner as _ArtifactScopeConsumptionOwner,
)
from process.importers.provider_directory.publication import (
    _ArtifactScopeMaterializationPlan as _ArtifactScopeMaterializationPlan,
)
from process.importers.provider_directory.publication import (
    _ArtifactScopeRecoveryCoordinate as _ArtifactScopeRecoveryCoordinate,
)
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.importers.provider_directory.publication import _coordinate_country_key_sql as _coordinate_country_key_sql
from process.importers.provider_directory.publication import (
    _coordinate_from_location_sql as _coordinate_from_location_sql,
)
from process.importers.provider_directory.publication import (
    _coordinate_pair_plausible_sql as _coordinate_pair_plausible_sql,
)
from process.importers.provider_directory.publication import _coordinate_text_sql as _coordinate_text_sql
from process.importers.provider_directory.publication import _identity_hash as _identity_hash
from process.importers.provider_directory.publication import (
    _is_address_overlay_stage_table_name as _is_address_overlay_stage_table_name,
)
from process.importers.provider_directory.publication import _json_default as _json_default
from process.importers.provider_directory.publication import _ProfileAdmissionGeometry as _ProfileAdmissionGeometry
from process.importers.provider_directory.publication import _ProfileAdmissionWorkload as _ProfileAdmissionWorkload
from process.importers.provider_directory.publication import _ProfileAdoptionCandidate as _ProfileAdoptionCandidate
from process.importers.provider_directory.publication import _ProfileAdoptionTargets as _ProfileAdoptionTargets
from process.importers.provider_directory.publication import (
    _ProfileCapacityPreflightServing as _ProfileCapacityPreflightServing,
)
from process.importers.provider_directory.publication import (
    _ProfileCapacityReceiptContext as _ProfileCapacityReceiptContext,
)
from process.importers.provider_directory.publication import _ProfileCompactStageContext as _ProfileCompactStageContext
from process.importers.provider_directory.publication import _ProfileCompactStageRefs as _ProfileCompactStageRefs
from process.importers.provider_directory.publication import _ProfileCutoverObservation as _ProfileCutoverObservation
from process.importers.provider_directory.publication import _ProfileCutoverRefs as _ProfileCutoverRefs
from process.importers.provider_directory.publication import (
    _ProfileMetadataCutoverInput as _ProfileMetadataCutoverInput,
)
from process.importers.provider_directory.publication import _ProfileTargetCutoverInput as _ProfileTargetCutoverInput
from process.importers.provider_directory.publication import (
    _ProfileTargetCutoverProjection as _ProfileTargetCutoverProjection,
)
from process.importers.provider_directory.publication import (
    _provider_directory_address_overlay_columns as _provider_directory_address_overlay_columns,
)
from process.importers.provider_directory.publication import (
    _provider_directory_address_overlay_source_columns as _provider_directory_address_overlay_source_columns,
)
from process.importers.provider_directory.publication import (
    _provider_directory_network_catalog_columns as _provider_directory_network_catalog_columns,
)
from process.importers.provider_directory.publication import (
    _provider_directory_network_catalog_scope_filter as _provider_directory_network_catalog_scope_filter,
)
from process.importers.provider_directory.publication import (
    _provider_directory_overlay_scope_filter as _provider_directory_overlay_scope_filter,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryArtifactScopeBatchProjection as _ProviderDirectoryArtifactScopeBatchProjection,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryArtifactScopeExactProjection as _ProviderDirectoryArtifactScopeExactProjection,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryArtifactScopeTableProjection as _ProviderDirectoryArtifactScopeTableProjection,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBatchExecution as _ProviderDirectoryProfileBatchExecution,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBatchPlan as _ProviderDirectoryProfileBatchPlan,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBatchPlanOptions as _ProviderDirectoryProfileBatchPlanOptions,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuild as _ProviderDirectoryProfileBuild,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuildCheckpointState as _ProviderDirectoryProfileBuildCheckpointState,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuildCoordinates as _ProviderDirectoryProfileBuildCoordinates,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileCapacityAdmission as _ProviderDirectoryProfileCapacityAdmission,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileCapacityLayout as _ProviderDirectoryProfileCapacityLayout,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileCompactBatch as _ProviderDirectoryProfileCompactBatch,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileCutoverCapacityForecast as _ProviderDirectoryProfileCutoverCapacityForecast,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileDatabaseCapacityIdentity as _ProviderDirectoryProfileDatabaseCapacityIdentity,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileDesiredIdentity as _ProviderDirectoryProfileDesiredIdentity,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileEvidenceBatch as _ProviderDirectoryProfileEvidenceBatch,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileEvidenceProjection as _ProviderDirectoryProfileEvidenceProjection,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileIdentityInputs as _ProviderDirectoryProfileIdentityInputs,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileMaterializationIdentity as _ProviderDirectoryProfileMaterializationIdentity,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileRelationStorageLayout as _ProviderDirectoryProfileRelationStorageLayout,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileServingState as _ProviderDirectoryProfileServingState,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileSourceContext as _ProviderDirectoryProfileSourceContext,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileWalTracker as _ProviderDirectoryProfileWalTracker,
)
from process.importers.provider_directory.publication import (
    _PublishedSourceReplacementFence as _PublishedSourceReplacementFence,
)
from process.importers.provider_directory.publication import _stable_identity_json as _stable_identity_json
from process.provider_directory_address_overlay_components import (
    ADDRESS_OVERLAY_COMPONENT_RESOURCE_TYPES as ADDRESS_OVERLAY_COMPONENT_RESOURCE_TYPES,
)
from process.provider_directory_address_overlay_components import (
    ADDRESS_OVERLAY_COMPONENT_SCOPE_TYPES as ADDRESS_OVERLAY_COMPONENT_SCOPE_TYPES,
)
from process.provider_directory_address_overlay_components import (
    ADDRESS_OVERLAY_COMPONENTS as ADDRESS_OVERLAY_COMPONENTS,
)
from process.provider_directory_address_overlay_components import (
    ADDRESS_OVERLAY_DUPLICATE_ORDER as ADDRESS_OVERLAY_DUPLICATE_ORDER,
)
from process.provider_directory_address_overlay_components import (
    address_overlay_alias_columns as address_overlay_alias_columns,
)
from process.provider_directory_address_overlay_components import (
    address_overlay_archive_coordinate_predicate as address_overlay_archive_coordinate_predicate,
)
from process.provider_directory_address_overlay_components import (
    address_overlay_component_select_sql as address_overlay_component_select_sql,
)
from process.provider_directory_address_overlay_components import (
    address_overlay_existing_select_sql as address_overlay_existing_select_sql,
)
from process.provider_directory_address_overlay_components import (
    address_overlay_formatted_columns as address_overlay_formatted_columns,
)
from process.provider_directory_admission_seal import (
    ADMISSION_GENERIC_PROOF_SUMMARY_KEY as ADMISSION_GENERIC_PROOF_SUMMARY_KEY,
)
from process.provider_directory_admission_seal import ADMISSION_KIND_GENERIC as ADMISSION_KIND_GENERIC
from process.provider_directory_admission_seal import (
    ADMISSION_KIND_UHC_CANONICAL as ADMISSION_KIND_UHC_CANONICAL,
)
from process.provider_directory_admission_seal import (
    ADMISSION_LEGACY_METADATA_MAX_BYTES,
    ADMISSION_LEGACY_SHARD_MAX_COUNT,
)
from process.provider_directory_admission_seal import (
    ADMISSION_SEAL_VERSION as ADMISSION_SEAL_VERSION,
)
from process.provider_directory_admission_seal import AdmissionSealError as AdmissionSealError
from process.provider_directory_admission_seal import ProviderDirectoryAdmissionSeal as ProviderDirectoryAdmissionSeal
from process.provider_directory_admission_seal import (
    admission_seal_from_validated_metadata as admission_seal_from_validated_metadata,
)
from process.provider_directory_artifact_scope_projection import (
    PARSED_PAYLOAD_JOIN as PARSED_PAYLOAD_JOIN,
)
from process.provider_directory_artifact_scope_projection import (
    PARSED_PAYLOAD_SQL as PARSED_PAYLOAD_SQL,
)
from process.provider_directory_backend_wal_diagnostic import BackendWalDiagnosticResult as BackendWalDiagnosticResult
from process.provider_directory_cms_npd_recovery import candidate_available_sql
from process.provider_directory_compact_source_migration import (
    initialize_source_candidate as initialize_source_candidate,
)
from process.provider_directory_compact_source_migration import prepare_retained_prefix as prepare_retained_prefix
from process.provider_directory_dataset_rehydrate import DatasetScope as DatasetScope
from process.provider_directory_dataset_rehydrate import RehydrationRequest as RehydrationRequest
from process.provider_directory_dataset_rehydrate import RehydrationRuntime as RehydrationRuntime
from process.provider_directory_endpoint_admission import (
    ProviderDirectoryEndpointIdentityError,
    _admit_provider_directory_endpoint_components,
)
from process.provider_directory_fetch_types import (
    MAX_RESOURCE_SCAN_CONCURRENCY,
    PaginationCheckpointContext,
    PartitionFetchState,
    ResourceFetchResult,
    ResourceScanConcurrencyOptions,
)
from process.provider_directory_fetch_types import LastUpdatedPartitionFetchOptions as LastUpdatedPartitionFetchOptions
from process.provider_directory_fetch_types import PaginationResumeState as PaginationResumeState
from process.provider_directory_fetch_types import PartitionChainRequest as PartitionChainRequest
from process.provider_directory_fetch_types import PartitionFetchOptions as PartitionFetchOptions
from process.provider_directory_fetch_types import PartitionPageFetchResult as PartitionPageFetchResult
from process.provider_directory_fetch_types import PartitionPageRequest as PartitionPageRequest
from process.provider_directory_fetch_types import RestPagePrefetchEligibility as RestPagePrefetchEligibility
from process.provider_directory_fetch_types import RestPagePrefetchState as RestPagePrefetchState
from process.provider_directory_fetch_types import RestPaginationCooldownResult as RestPaginationCooldownResult
from process.provider_directory_fetch_types import (
    validated_resource_scan_concurrency as _validated_resource_scan_concurrency,
)
from process.provider_directory_fhir_census_binding import CurrentVersionCensusContract as CurrentVersionCensusContract
from process.provider_directory_fhir_census_binding import (
    bind_current_version_census_contract as bind_current_version_census_contract,
)
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_census_binding import (
    current_version_census_count_url as current_version_census_count_url,
)
from process.provider_directory_fhir_census_binding import (
    validated_current_version_census_count_map as validated_current_version_census_count_map,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD,
    CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD,
    CURRENT_VERSION_CENSUS_START_URLS_FIELD,
    CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD,
    SERVER_ISSUED_SUBSET_RESOURCE_TYPES,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_CONTRACT_FIELD as CURRENT_VERSION_CENSUS_CONTRACT_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION as SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION,
)
from process.provider_directory_fhir_census_contract import (
    SERVER_ISSUED_SUBSET_SEMANTICS as SERVER_ISSUED_SUBSET_SEMANTICS,
)
from process.provider_directory_fhir_census_contract import (
    SERVER_ISSUED_SUBSET_SMILE_CONTINUATION_STRATEGY as SERVER_ISSUED_SUBSET_SMILE_CONTINUATION_STRATEGY,
)
from process.provider_directory_fhir_census_contract import (
    SERVER_ISSUED_SUBSET_TRAVERSAL_VERSION as SERVER_ISSUED_SUBSET_TRAVERSAL_VERSION,
)
from process.provider_directory_fhir_census_contract import CurrentVersionCensusRuntime as CurrentVersionCensusRuntime
from process.provider_directory_fhir_census_contract import (
    current_version_census_request as current_version_census_request,
)
from process.provider_directory_fhir_census_contract import (
    validate_current_version_census_runtime as validate_current_version_census_runtime,
)
from process.provider_directory_fhir_census_cursor import (
    CurrentVersionCensusContinuation as CurrentVersionCensusContinuation,
)
from process.provider_directory_fhir_census_cursor import (
    resolved_current_version_census_next_url as resolved_current_version_census_next_url,
)
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_BLOCKED_ERROR as CURRENT_VERSION_CENSUS_BLOCKED_ERROR,
)
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_FETCH_MODE,
    SERVER_ISSUED_SUBSET_FETCH_MODE,
)
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_RETRYABLE_ERROR as CURRENT_VERSION_CENSUS_RETRYABLE_ERROR,
)
from process.provider_directory_fhir_census_execution import (
    current_version_census_checkpoint_proof as current_version_census_checkpoint_proof,
)
from process.provider_directory_fhir_census_execution import (
    current_version_census_completed_proof as current_version_census_completed_proof,
)
from process.provider_directory_fhir_census_execution import (
    current_version_census_initial_proof as current_version_census_initial_proof,
)
from process.provider_directory_fhir_census_execution import (
    current_version_census_persisted_pre_count as current_version_census_persisted_pre_count,
)
from process.provider_directory_fhir_census_execution import (
    current_version_census_terminal_attempt_proof as current_version_census_terminal_attempt_proof,
)
from process.provider_directory_fhir_census_execution import (
    validate_census_page_entries as validate_census_page_entries,
)
from process.provider_directory_fhir_census_execution import (
    validated_current_version_census_completed_proof as validated_current_version_census_completed_proof,
)
from process.provider_directory_fhir_census_execution import (
    validated_current_version_census_resume_url as validated_current_version_census_resume_url,
)
from process.provider_directory_fhir_census_execution import (
    validated_current_version_census_total as validated_current_version_census_total,
)
from process.provider_directory_fhir_manual_catalog import (
    reviewed_manual_census_seed_rows as reviewed_manual_census_seed_rows,
)
from process.provider_directory_fhir_response import SOURCE_HTTP_REQUEST_SLOTS
from process.provider_directory_fhir_response import (
    has_operation_outcome_error as _has_operation_outcome_error,
)
from process.provider_directory_fhir_root_policy import (
    POLICY_PENDING_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_PENDING,
)
from process.provider_directory_fhir_root_policy import (
    POLICY_VERIFIED_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
)
from process.provider_directory_fhir_root_policy import (
    REVIEWED_ROOT_POLICY_METADATA_KEY,
    REVIEWED_ROOT_POLICY_VERSION,
    ReviewedRootPolicy,
    ordinary_reviewed_generation_reset_expression,
    ordinary_reviewed_generation_reset_sql,
    reviewed_root_policy_for_status,
)
from process.provider_directory_fhir_root_policy import (
    reviewed_root_policy_from_document as reviewed_root_policy_from_document,
)
from process.provider_directory_fhir_subset_activation_contract import (
    ACTIVATION_METADATA_KEY as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
)
from process.provider_directory_fhir_subset_activation_contract import (
    ACTIVATION_METADATA_KEY_V2 as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
)
from process.provider_directory_fhir_subset_activation_contract import (
    VERIFIED_STATUS as REVIEWED_SUBSET_VERIFIED_STATUS,
)
from process.provider_directory_fhir_subset_completion import (
    SERVER_ISSUED_SUBSET_REQUIRED_VERSION,
    validate_subset_completion_proof_pair,
    validate_subset_replay_evidence_pair,
)
from process.provider_directory_fhir_subset_completion import (
    build_subset_completion_proof as build_subset_completion_proof,
)
from process.provider_directory_fhir_subset_completion import (
    build_subset_replay_evidence as build_subset_replay_evidence,
)
from process.provider_directory_fhir_subset_completion import (
    canonical_payload_sha256 as subset_payload_sha256,
)
from process.provider_directory_fhir_subset_completion import (
    canonical_sha256 as subset_canonical_sha256,
)
from process.provider_directory_fhir_subset_identity import is_reviewed_subset_profile as is_reviewed_subset_profile
from process.provider_directory_fhir_subset_identity import (
    server_issued_subset_source_scope_payload as server_issued_subset_source_scope_payload,
)
from process.provider_directory_fhir_subset_identity import subset_activation_source_contract_payload
from process.provider_directory_generic_source_adapters import resource_scan_types as resource_scan_types
from process.provider_directory_generic_source_policy import is_source_storage_required
from process.provider_directory_generic_source_policy import require_source_selection as require_source_selection
from process.provider_directory_generic_source_policy import source_copy_executor as source_copy_executor
from process.provider_directory_generic_source_policy import (
    source_native_executor as _require_source_native_connection,
)
from process.provider_directory_identifier_policy import (
    CMS_NPD_PSEUDO_EIN_SYSTEM,
    CMS_NPD_SOURCE_ID,
)
from process.provider_directory_identifier_policy import (
    identifier_descriptor as _identifier_descriptor,
)
from process.provider_directory_identifier_policy import (
    identifier_value as _identifier_value,
)
from process.provider_directory_identifier_policy import (
    npi_from_resource_id as _npi_from_resource_id,
)
from process.provider_directory_identifier_policy import (
    resource_npi as _policy_resource_npi,
)
from process.provider_directory_identifier_policy import (
    tax_id as _tin,
)
from process.provider_directory_location_fallback import overlay_location_ref_context as overlay_location_ref_context
from process.provider_directory_organization_hash import (
    canonical_organization_payload,
    merge_organization_semantic_payloads,
)
from process.provider_directory_profile_capacity_attestation import (
    CapacityLeaseConsumptionBinding as CapacityLeaseConsumptionBinding,
)
from process.provider_directory_profile_capacity_attestation import (
    ProviderDirectoryCapacityLeaseError as ProviderDirectoryCapacityLeaseError,
)
from process.provider_directory_profile_capacity_attestation import (
    VerifiedDatabaseCapacityLease as VerifiedDatabaseCapacityLease,
)
from process.provider_directory_profile_capacity_attestation import (
    assert_database_capacity_lease_reservation as assert_database_capacity_lease_reservation,
)
from process.provider_directory_profile_capacity_attestation import (
    capacity_lease_consumption_values as capacity_lease_consumption_values,
)
from process.provider_directory_profile_capacity_attestation import (
    verify_database_capacity_lease as verify_database_capacity_lease,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_AUTHORITY_PROJECTION_CONTRACT_ID as CAPACITY_AUTHORITY_PROJECTION_CONTRACT_ID,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD as CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_PREFLIGHT_CONTRACT_ID as CAPACITY_PREFLIGHT_CONTRACT_ID,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_PREFLIGHT_REQUEST_CONTRACT_ID as CAPACITY_PREFLIGHT_REQUEST_CONTRACT_ID,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_QUIESCENCE_CONTRACT_ID as CAPACITY_QUIESCENCE_CONTRACT_ID,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_QUIESCENCE_DIGEST_DOMAIN as CAPACITY_QUIESCENCE_DIGEST_DOMAIN,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_SERVING_PREFLIGHT_CONTRACT_ID as CAPACITY_SERVING_PREFLIGHT_CONTRACT_ID,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_SERVING_PREFLIGHT_DIGEST_DOMAIN as CAPACITY_SERVING_PREFLIGHT_DIGEST_DOMAIN,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    ProfileCapacityAuthorityProjectionRequest as ProfileCapacityAuthorityProjectionRequest,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    ProviderDirectoryProfileCapacityPreflightError as ProviderDirectoryProfileCapacityPreflightError,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    ProviderDirectoryProfileCapacityPreflightRequest as ProviderDirectoryProfileCapacityPreflightRequest,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    assert_preflight_expiry as assert_preflight_expiry,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    canonical_capacity_limits_payload as canonical_capacity_limits_payload,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    canonical_preflight_json,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    capacity_limits_sha256 as capacity_limits_sha256,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    preflight_domain_sha256 as preflight_domain_sha256,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    profile_execution_identity_payload as profile_execution_identity_payload,
)
from process.provider_directory_profile_capacity_preflight_contract import utc_second_text as utc_second_text
from process.provider_directory_profile_runtime_observation import (
    assert_capacity_lease_matches_runtime_observation as assert_capacity_lease_matches_runtime_observation,
)
from process.provider_directory_profile_runtime_observation import (
    assert_runtime_observation_matches_geometry as assert_runtime_observation_matches_geometry,
)
from process.provider_directory_profile_runtime_observation import observe_profile_runtime as observe_profile_runtime
from process.provider_directory_profile_selection import (
    PROFILE_EXECUTION_CONTRACT_ID as PROFILE_EXECUTION_CONTRACT_ID,
)
from process.provider_directory_profile_selection import (
    PROFILE_SELECTION_ATTESTATION_CONTRACT_ID as PROFILE_SELECTION_ATTESTATION_CONTRACT_ID,
)
from process.provider_directory_profile_selection import (
    PROFILE_SELECTION_RESULT_CONTRACT_ID as PROFILE_SELECTION_RESULT_CONTRACT_ID,
)
from process.provider_directory_profile_selection import (
    PROFILE_SELECTION_RESULT_METRIC as PROFILE_SELECTION_RESULT_METRIC,
)
from process.provider_directory_profile_selection import (
    ProviderDirectoryProfileExecution,
)
from process.provider_directory_profile_selection import (
    ProviderDirectoryProfileSelectionError as ProviderDirectoryProfileSelectionError,
)
from process.provider_directory_profile_selection import (
    assert_profile_selection_current_in_transaction as assert_profile_selection_current_in_transaction,
)
from process.provider_directory_profile_selection import (
    assert_registered_profile_selection_current as assert_registered_profile_selection_current,
)
from process.provider_directory_profile_selection import profile_selection_result as profile_selection_result
from process.provider_directory_profile_selection import validated_profile_execution as validated_profile_execution
from process.provider_directory_profile_selection import (
    validated_profile_selection_attestation as validated_profile_selection_attestation,
)
from process.provider_directory_profile_selection_snapshot import (
    _source_context_digest,
)
from process.provider_directory_profile_uhc_flex import (
    annotate_uhc_flex_profile_dataset_readiness as annotate_uhc_flex_profile_dataset_readiness,
)
from process.provider_directory_profile_uhc_flex import (
    is_uhc_flex_fence_dataset_ready as is_uhc_flex_fence_dataset_ready,
)
from process.provider_directory_profile_uhc_flex import is_uhc_flex_profile_source as is_uhc_flex_profile_source
from process.provider_directory_profile_uhc_flex import (
    is_uhc_flex_publication_metadata_valid as is_uhc_flex_publication_metadata_valid,
)
from process.provider_directory_profile_uhc_flex import (
    load_uhc_flex_profile_dataset_readiness as load_uhc_flex_profile_dataset_readiness,
)
from process.provider_directory_profile_uhc_flex import (
    lock_uhc_flex_profile_publication as lock_uhc_flex_profile_publication,
)
from process.provider_directory_profile_uhc_flex import (
    uhc_flex_profile_expected_resources as uhc_flex_profile_expected_resources,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID as PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
    ProviderDirectoryProofStoreError,
    ProviderDirectoryStoredProofOptions,
    delete_dataset_proof_shards,
    validate_stored_dataset_proof_metadata,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_PROOF_SHARD_TABLE as PROVIDER_DIRECTORY_PROOF_SHARD_TABLE,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID as PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID as PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID,
)
from process.provider_directory_proof_store import build_dataset_proof_record as build_dataset_proof_record
from process.provider_directory_proof_store import build_stored_dataset_proof as build_stored_dataset_proof
from process.provider_directory_proof_store import decode_dataset_proof_record as decode_dataset_proof_record
from process.provider_directory_proof_store import (
    delete_dataset_resource_proof_shards as delete_dataset_resource_proof_shards,
)
from process.provider_directory_proof_store import ensure_dataset_proof_shard_table as ensure_dataset_proof_shard_table
from process.provider_directory_proof_store import persist_dataset_proof_shard as persist_dataset_proof_shard
from process.provider_directory_proof_store import reduce_dataset_proof_records as reduce_dataset_proof_records
from process.provider_directory_publication_catalog_authority import (
    bootstrap_catalog_authority as bootstrap_catalog_authority,
)
from process.provider_directory_refresh_preset import (
    PROVIDER_DIRECTORY_REFRESH_PRESETS,
)
from process.provider_directory_registry_network_metadata import (
    candidate_hash_metadata,
    candidate_registry_network_metadata,
)
from process.provider_directory_registry_network_metadata import (
    configured_fhir_network_metadata as configured_fhir_network_metadata,
)
from process.provider_directory_resource_hash import (
    DEFAULT_RESOURCE_HASH_CONTRACT,
    RESOURCE_HASH_CONTRACT_METADATA_KEY,
    RESOURCE_HASH_CONTRACTS,
    SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT,
    canonical_practitioner_payload,
    is_semantic_resource_hash_contract,
    merge_practitioner_semantic_payloads,
    persisted_resource_hash_contract,
    resource_content_hash_payload,
    resource_payload_sha256_for_contract,
)
from process.provider_directory_resource_hash import (
    LEGACY_RESOURCE_HASH_CONTRACT as LEGACY_RESOURCE_HASH_CONTRACT,
)
from process.provider_directory_resource_hash import is_resource_payload_hash_match as is_resource_payload_hash_match
from process.provider_directory_role_merge import merge_semantic_resource_payloads, merged_role_rows
from process.provider_directory_source_checkpoint_control import (
    RELEASE_BULK_CHECKPOINT_SQL as RELEASE_BULK_CHECKPOINT_SQL,
)
from process.provider_directory_source_checkpoint_control import (
    assert_bulk_checkpoint_guard_owner as assert_bulk_checkpoint_guard_owner,
)
from process.provider_directory_source_checkpoint_control import (
    bulk_checkpoint_worker_guard as bulk_checkpoint_worker_guard,
)
from process.provider_directory_source_checkpoint_control import persist_control_progress
from process.provider_directory_source_checkpoint_control import (
    require_checkpoint_executor as require_checkpoint_executor,
)
from process.provider_directory_source_checkpoint_control import (
    source_checkpoint_transaction as source_checkpoint_transaction,
)
from process.provider_directory_source_coverage import (
    INTEROPSTATION_MDHHS_PROVIDER_DIRECTORY_BASE,
    MICHIGAN_PROVIDER_DIRECTORY_BASE,
    MICHIGAN_SUPPORTED_RESOURCES,
    michigan_provider_directory_metadata,
)
from process.provider_directory_source_coverage import (
    acquisition_coverage_blocked_reason as acquisition_coverage_blocked_reason,
)
from process.provider_directory_source_selection import (
    resource_import_selection_metrics as _resource_import_selection_metrics,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_CONTRACT_ID as SOURCE_SUMMARY_CONTRACT_ID,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_CONTRACT_VERSION as SOURCE_SUMMARY_CONTRACT_VERSION,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID,
    SOURCE_SUMMARY_METADATA_KEY,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_FIELDS as SOURCE_SUMMARY_UHC_RETAINED_ONLY_DROP_FIELDS,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID as SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID,
)
from process.provider_directory_source_summary import (
    ProviderDirectorySourceSummaryBinding as ProviderDirectorySourceSummaryBinding,
)
from process.provider_directory_source_summary import (
    ProviderDirectorySourceSummaryError as ProviderDirectorySourceSummaryError,
)
from process.provider_directory_source_summary import build_source_summary as build_source_summary
from process.provider_directory_source_summary import (
    validate_fhir_source_summary as validate_fhir_source_summary,
)
from process.provider_directory_source_summary import (
    validate_semantic_source_summary as validate_semantic_source_summary,
)
from process.provider_directory_source_summary_sql import (
    source_summary_metrics_sql as source_summary_metrics_sql,
)
from process.provider_directory_time_partition import CountKind as CountKind
from process.provider_directory_time_partition import CountObservation as CountObservation
from process.provider_directory_time_partition import LastUpdatedWindowPage as LastUpdatedWindowPage
from process.provider_directory_time_partition import (
    PartitionPlan,
    PartitionPlanError,
    parse_utc_instant,
    partition_window_concurrency,
)
from process.provider_directory_time_partition import PlanStatus as PlanStatus
from process.provider_directory_time_partition import TimeWindow as TimeWindow
from process.provider_directory_time_partition import WindowPass as WindowPass
from process.provider_directory_time_partition import fingerprint_resource as fingerprint_resource
from process.provider_directory_time_partition import partition_window_slots as partition_window_slots
from process.provider_directory_time_partition import run_partition_passes as run_partition_passes
from process.provider_directory_validated_publication_contract import (
    AUTOMATIC_GENERIC_ADMISSION_PUBLICATION_POLICY as AUTOMATIC_GENERIC_ADMISSION_PUBLICATION_POLICY,
)
from process.provider_directory_validated_publication_contract import (
    AUTOMATIC_GENERIC_BOOTSTRAP_PUBLICATION_POLICY as AUTOMATIC_GENERIC_BOOTSTRAP_PUBLICATION_POLICY,
)
from process.provider_directory_validated_publication_contract import (
    AUTOMATIC_REVIEWED_SINGLE_ROOT_PUBLICATION_POLICY as AUTOMATIC_REVIEWED_SINGLE_ROOT_PUBLICATION_POLICY,
)
from process.provider_directory_validated_publication_contract import (
    AUTOMATIC_REVIEWED_TWIN_ROOT_PUBLICATION_POLICY as AUTOMATIC_REVIEWED_TWIN_ROOT_PUBLICATION_POLICY,
)
from process.provider_directory_validated_publication_contract import (
    AUTOMATIC_VALIDATED_PUBLICATION_POLICY as AUTOMATIC_VALIDATED_PUBLICATION_POLICY,
)
from process.provider_directory_validated_publication_contract import (
    ValidatedPublicationCandidate as ValidatedPublicationCandidate,
)
from process.provider_directory_validated_publication_contract import canonical_utc_timestamp as canonical_utc_timestamp
from process.provider_directory_validated_publication_contract import (
    validated_publication_candidate_from_params as validated_publication_candidate_from_params,
)
from process.provider_directory_validated_publication_contract import (
    validated_publication_source_status as validated_publication_source_status,
)
from process.provider_directory_validated_publication_policies import (
    REVIEWED_PUBLICATION_POLICIES as REVIEWED_PUBLICATION_POLICIES,
)
from process.uhc_canonical_proof import (
    UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY as UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY,
)
from process.uhc_canonical_proof import UhcCanonicalProofError as UhcCanonicalProofError
from process.uhc_canonical_proof import bind_uhc_canonical_content_proof as bind_uhc_canonical_content_proof
from process.uhc_canonical_proof import validate_uhc_canonical_content_proof as validate_uhc_canonical_content_proof
from process.uhc_final_publication_contract import (
    PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
    UhcFinalPublicationError,
    UhcFinalPublicationExpectation,
    validate_uhc_final_publication,
)
from process.uhc_flex_practitioner_contract import (
    UHC_FLEX_PRACTITIONER_SOURCE_ID,
)
from process.uhc_provider_quarantine_contract import UhcProviderQuarantineError as UhcProviderQuarantineError
from process.uhc_provider_quarantine_contract import (
    provider_quarantine_rejected_totals as provider_quarantine_rejected_totals,
)
from process.uhc_retained_summary_contract import (
    UHC_RETAINED_PUBLICATION_CONTRACT_ID as UHC_RETAINED_PUBLICATION_CONTRACT_ID,
)
from process.uhc_retained_summary_contract import (
    UHC_RETAINED_PUBLICATION_METADATA_KEY as UHC_RETAINED_PUBLICATION_METADATA_KEY,
)
from process.uhc_retained_summary_contract import UHC_RETAINED_SOURCE_ID as UHC_RETAINED_SOURCE_ID
from process.uhc_retained_summary_contract import (
    UHC_RETAINED_SUMMARY_INPUT_CONTRACT_ID as UHC_RETAINED_SUMMARY_INPUT_CONTRACT_ID,
)
from process.uhc_retained_summary_contract import (
    UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY as UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY,
)
from process.uhc_retained_summary_contract import UhcRetainedDatasetError as UhcRetainedDatasetError
from process.uhc_retained_summary_contract import validate_uhc_summary_input as validate_uhc_summary_input
from scripts.provider_directory_support_contract import (
    SupportDocumentationError,
    validate_blocker_registry,
)


def _render_provider_directory_sql(
    filename: str,
    replacements_by_token: dict[str, Any],
) -> str:
    """Render one Provider Directory SQL template with legacy framing."""

    return "\n" + profile_artifact._render_sql_template(filename, replacements_by_token) + "    "


_PROFILE_EVIDENCE_INSERT_SQL_CONTRACT = profile_artifact.profile_evidence_insert_sql
_PROFILE_EVIDENCE_COUNT_SQL_CONTRACT = profile_artifact.profile_evidence_count_sql
_PROFILE_INSERT_SQL_CONTRACT = profile_artifact.profile_insert_sql
_PROFILE_DELTA_INSERT_SQL_CONTRACT = profile_artifact.profile_delta_insert_sql
_PROFILE_COPY_EVIDENCE_SQL_CONTRACT = profile_artifact.copy_existing_evidence_sql
_PROFILE_COPY_PROFILES_SQL_CONTRACT = profile_artifact.copy_unaffected_profiles_sql
_PROFILE_AFFECTED_NPI_SOURCE_SQL_CONTRACT = profile_artifact.affected_npi_source_insert_sql
_PROFILE_AFFECTED_NPI_DELTA_SQL_CONTRACT = profile_artifact.affected_npi_delta_insert_sql


DEFAULT_SEED_DB_URL = "https://raw.githubusercontent.com/hltiunn/provider-directory-db/main/data/provider_directory.db"
LOGGER = logging.getLogger(__name__)
MAX_FHIR_JSON_BODY_BYTES = 20 * 1024 * 1024
READ_CHUNK_BYTES = 256 * 1024
DEFAULT_MAX_PAGE_COUNT = 1000
INDEPENDENCE_TIMESTAMP_RECOVERY_RESOURCES = frozenset({"HealthcareService", "Organization", "PractitionerRole"})
MIN_CREDIBLE_PROVIDER_AGE_YEARS = 18
MAX_CREDIBLE_PROVIDER_AGE_YEARS = 100
PLAN_NET_NETWORK_REFERENCE_EXTENSION_URLS = frozenset(
    {
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"),
        ("https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"),
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-ParticipatingNetwork-extension"),
    }
)
PLAN_NET_NEW_PATIENTS_EXTENSION_URLS = frozenset(
    url.lower()
    for url in {
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"),
        ("https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"),
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-NewPatients-extension"),
        ("https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-NewPatients-extension"),
    }
)
PLAN_NET_ACCEPTING_PATIENTS_CODES = frozenset(
    {
        "nopt",
        "newpt",
        "existptonly",
        "existptfam",
    }
)
PLAN_NET_DELIVERY_METHOD_EXTENSION_URLS = frozenset(
    url.lower()
    for url in {
        ("http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/delivery-method"),
        ("https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/delivery-method"),
    }
)
REVIEWED_TELEHEALTH_EXTENSION_URLS = frozenset(
    {
        "https://healthporta.com/fhir/provider-directory/telehealth",
    }
)
REVIEWED_ACCEPTING_MEDICAID_EXTENSION_URLS = frozenset(
    {
        "https://healthporta.com/fhir/provider-directory/accepting-medicaid",
    }
)
FHIR_FETCH_MODES = (
    frozenset({"rest_bundle", "rest_read", "bulk_ndjson", "graphql"}) | source_selection.DIRECTORY_FETCH_MODES
)
FHIR_RESOURCE_PATH_SEGMENTS = frozenset(resource_type.lower() for resource_type in DEFAULT_RESOURCES)
FHIR_RESOURCE_TEMPLATE_PATH_SEGMENTS = frozenset(("{resource}", "%7bresource%7d", "[parameters]", "%5bparameters%5d"))
FHIR_BASE_TRAILING_PATH_SEGMENTS = frozenset({"provider-directory", "providerdirectory"})
LINKED_RESOURCE_TYPES = frozenset(
    {
        "InsurancePlan",
        "Practitioner",
        "Organization",
        "Location",
        "HealthcareService",
        "Endpoint",
    }
)
LINKED_REFERENCE_FIELDS = {
    "InsurancePlan": {
        "Organization": ("owned_by_ref", "administered_by_ref", "network_refs"),
        "Location": ("coverage_area_refs",),
    },
    "PractitionerRole": {
        "Practitioner": ("practitioner_ref",),
        "Organization": ("organization_ref", "network_refs"),
        "Location": ("location_refs",),
        "HealthcareService": ("healthcare_service_refs",),
        "InsurancePlan": ("insurance_plan_refs",),
        "Endpoint": ("endpoint_refs",),
    },
    "Organization": {
        "Endpoint": ("endpoint_refs",),
    },
    "HealthcareService": {
        "Location": ("location_refs",),
        "Endpoint": ("endpoint_refs",),
    },
    "OrganizationAffiliation": {
        "Organization": ("organization_ref", "participating_organization_ref", "network_refs"),
        "Location": ("location_refs",),
        "HealthcareService": ("healthcare_service_refs",),
        "Endpoint": ("endpoint_refs",),
    },
}


def _provider_directory_proof_resource_scope(
    selected_resources: Iterable[str],
) -> tuple[str, ...]:
    """Return crawl roots plus the one-hop linked families they may retain."""

    proof_resources = set(selected_resources)
    for resource_type in tuple(proof_resources):
        proof_resources.update(LINKED_REFERENCE_FIELDS.get(resource_type, {}))
    return tuple(sorted(proof_resources))


RESOURCE_ENDPOINT_FIELDS = {
    "InsurancePlan": "endpoint_insurance_plan",
    "Practitioner": "endpoint_practitioner",
    "Organization": "endpoint_organization",
    "Location": "endpoint_location",
    "PractitionerRole": "endpoint_practitioner_role",
    "HealthcareService": "endpoint_healthcare_service",
    "OrganizationAffiliation": "endpoint_organization_affiliation",
    "Endpoint": "endpoint_endpoint",
}
PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_VIEW = "provider_directory_address_corroboration"
PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE = "provider_directory_network_catalog"
PROVIDER_DIRECTORY_NETWORK_CATALOG_STAGE_PREFIX = "provider_directory_network_catalog_stage"
PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE = "provider_directory_dataset_network_plan"
PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE = "provider_directory_dataset_insurance_plan"
PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY = "dataset_network_plan"
PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE = "provider_directory_dataset_affiliation_organization"
PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY = "dataset_affiliation_organization"
PROVIDER_DIRECTORY_ADMISSION_MUTABLE_METADATA_KEYS = frozenset(
    {
        PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY,
        PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY,
        PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
        SOURCE_SUMMARY_METADATA_KEY,
    }
)
PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_VERSION = 1
PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_VERSION = 1
PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE = "provider_directory_import_seen"
PROVIDER_DIRECTORY_IMPORT_SEEN_STAGE_PREFIX = "provider_directory_import_seen_stage"
SEMANTIC_PROJECTION_AS_OF_METADATA_KEY = "semantic_projection_as_of"
PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_INDEXES = (
    "pd_price_addr_corrob_lookup_idx",
    "pd_price_addr_corrob_active_lookup_idx",
    "pd_price_addr_corrob_source_snapshot_idx",
    "pd_price_addr_corrob_plan_pair_idx",
    "pd_price_addr_corrob_pd_source_idx",
    "pd_price_addr_corrob_network_names_gin",
)
PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS = 3
PROVIDER_DIRECTORY_ARTIFACT_BUILD_LOCK_ATTEMPTS = 3
PROVIDER_DIRECTORY_ARTIFACT_BUILD_LOCK_BACKOFF_SECONDS = 0.5
PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT = "500ms"
PROVIDER_DIRECTORY_ARTIFACT_FENCE_STATEMENT_TIMEOUT = "8s"
PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_STATEMENT_TIMEOUT = "1000ms"
PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_TRANSACTION_TIMEOUT_SECONDS = 2.0
PROVIDER_DIRECTORY_ARTIFACT_CANDIDATE_TRANSACTION_TIMEOUT_SECONDS = 12.0
PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_BACKOFF_SECONDS = 0.2
DEFAULT_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_MAX_PROJECTED_ROWS = 50_000_000
PROVIDER_DIRECTORY_PROFILE_ADMISSION_ROW_LOCK_COUNT = 3
PROVIDER_DIRECTORY_PROFILE_CUTOVER_FIXED_ROW_LOCK_COUNT = 6
DEFAULT_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_BATCH_SIZE = 100_000
DEFAULT_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_WORKERS = 3
ARTIFACT_SCOPE_WORKERS_OVERRIDE: int | None = None
MAX_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_WORKERS = 8
DEFAULT_PROVIDER_DIRECTORY_PROFILE_EVIDENCE_WINDOW_SIZE = 2
DEFAULT_PROVIDER_DIRECTORY_PROFILE_COMPACT_WINDOW_SIZE = 2
PROFILE_EVIDENCE_WORKERS_OVERRIDE: int | None = None
PROFILE_COMPACT_WORKERS_OVERRIDE: int | None = None
MAX_PROVIDER_DIRECTORY_PROFILE_WINDOW_SIZE = 2
PROVIDER_DIRECTORY_PROFILE_DELTA_PROMOTION_LOCK_TIMEOUT = "5s"
PROVIDER_DIRECTORY_PROFILE_DELTA_PROMOTION_STATEMENT_TIMEOUT = "15min"
PROVIDER_DIRECTORY_PROFILE_DELTA_PROMOTION_TIMEOUT_SECONDS = 16 * 60
PROVIDER_DIRECTORY_PROFILE_DEADLINE_COMMIT_RESERVE_MS = 1_000
PROVIDER_DIRECTORY_NETWORK_CATALOG_INDEX_SUFFIXES = (
    "source_network_idx",
    "source_idx",
    "network_key_idx",
    "issuer_network_key_idx",
    "name_idx",
)
PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS = (
    "dataset_network_plan",
    "dataset_affiliation_organization",
    "location_contacts",
    "location_coordinates",
    "resource_id_npis",
    "location_address_keys",
    "location_archive",
    "address_overlay",
    "profile",
    "network_catalog",
    "corroboration",
)
PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGET_ALIASES = {
    "all": PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS,
    "*": PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS,
    "addresses": (
        "location_contacts",
        "location_coordinates",
        "resource_id_npis",
        "location_address_keys",
        "location_archive",
        "address_overlay",
        "network_catalog",
        "corroboration",
    ),
    "address_artifacts": (
        "location_contacts",
        "location_coordinates",
        "location_address_keys",
        "location_archive",
        "address_overlay",
    ),
    "dataset_serving_relations": (
        "dataset_network_plan",
        "dataset_affiliation_organization",
    ),
    "location": (
        "location_contacts",
        "location_coordinates",
        "location_address_keys",
        "location_archive",
    ),
    "locations": (
        "location_contacts",
        "location_coordinates",
        "location_address_keys",
        "location_archive",
    ),
    "network": (
        "dataset_network_plan",
        "dataset_affiliation_organization",
        "network_catalog",
    ),
    "networks": (
        "dataset_network_plan",
        "dataset_affiliation_organization",
        "network_catalog",
    ),
    "profile_data": ("profile",),
    "profiles": ("profile",),
    "ptg_corroboration": ("corroboration",),
}
PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_ALTERNATIVES = {
    "dataset_network_plan": (frozenset({"InsurancePlan"}),),
    "dataset_affiliation_organization": (frozenset({"OrganizationAffiliation"}),),
    "location_contacts": (frozenset({"Location"}),),
    "location_coordinates": (frozenset({"Location"}),),
    "resource_id_npis": (
        frozenset({"Practitioner"}),
        frozenset({"Organization"}),
    ),
    "location_address_keys": (frozenset({"Location"}),),
    "location_archive": (
        frozenset({"Location"}),
        frozenset({"Organization"}),
    ),
    "address_overlay": (
        frozenset({"Location", "Practitioner", "PractitionerRole"}),
        frozenset({"Location", "Organization", "OrganizationAffiliation"}),
        frozenset({"Organization"}),
    ),
    "profile": (frozenset({"Practitioner"}),),
    "network_catalog": (
        frozenset({"InsurancePlan"}),
        frozenset({"PractitionerRole"}),
        frozenset({"OrganizationAffiliation"}),
    ),
    "corroboration": (
        frozenset({"InsurancePlan", "Location", "PractitionerRole"}),
        frozenset({"InsurancePlan", "Organization"}),
    ),
}
PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_TYPES = {
    "dataset_network_plan": frozenset({"InsurancePlan"}),
    "dataset_affiliation_organization": frozenset({"OrganizationAffiliation"}),
    "location_contacts": frozenset({"Location"}),
    "location_coordinates": frozenset({"Location"}),
    "resource_id_npis": frozenset({"Organization", "Practitioner"}),
    "location_address_keys": frozenset({"Location"}),
    "location_archive": frozenset({"Location", "Organization", "Practitioner"}),
    "address_overlay": frozenset(
        {
            "HealthcareService",
            "Location",
            "Organization",
            "OrganizationAffiliation",
            "Practitioner",
            "PractitionerRole",
        }
    ),
    "profile": frozenset(
        {
            "Endpoint",
            "HealthcareService",
            "Organization",
            "OrganizationAffiliation",
            "Practitioner",
            "PractitionerRole",
        }
    ),
    "network_catalog": frozenset(
        {
            "InsurancePlan",
            "Organization",
            "OrganizationAffiliation",
            "PractitionerRole",
        }
    ),
    "corroboration": frozenset(
        {
            "InsurancePlan",
            "Location",
            "Organization",
            "OrganizationAffiliation",
            "Practitioner",
            "PractitionerRole",
        }
    ),
}
PROVIDER_DIRECTORY_ARTIFACT_RESOURCE_TYPES = frozenset().union(
    *PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_TYPES.values()
)
PROVIDER_DIRECTORY_ARTIFACT_TARGET_PREREQUISITES = {
    "corroboration": ("address_overlay", "network_catalog"),
}
PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_SOURCE_BIT = 128
PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_PRIORITY = 6
PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_STAGE_PREFIX = "provider_directory_location_archive_stage"
PROVIDER_DIRECTORY_OPENADDRESSES_TABLE = "openaddresses_geocode"
DEFAULT_PROVIDER_DIRECTORY_OPENADDRESSES_COORD_TOLERANCE = 0.0005
RESOURCE_MODELS_BY_TYPE = {
    "InsurancePlan": ProviderDirectoryInsurancePlan,
    "Practitioner": ProviderDirectoryPractitioner,
    "Organization": ProviderDirectoryOrganization,
    "Location": ProviderDirectoryLocation,
    "PractitionerRole": ProviderDirectoryPractitionerRole,
    "HealthcareService": ProviderDirectoryHealthcareService,
    "OrganizationAffiliation": ProviderDirectoryOrganizationAffiliation,
    "Endpoint": ProviderDirectoryEndpoint,
}
RESOURCE_MODELS = tuple(RESOURCE_MODELS_BY_TYPE.values())
RESOURCE_TYPES_BY_MODEL = {model: resource_type for resource_type, model in RESOURCE_MODELS_BY_TYPE.items()}
SOURCE_MODELS = (
    ProviderDirectoryAPIEndpoint,
    ProviderDirectorySource,
    ProviderDirectoryCapability,
    ProviderDirectoryInsurancePlan,
    ProviderDirectoryPractitioner,
    ProviderDirectoryOrganization,
    ProviderDirectoryLocation,
    ProviderDirectoryPractitionerRole,
    ProviderDirectoryHealthcareService,
    ProviderDirectoryOrganizationAffiliation,
    ProviderDirectoryEndpoint,
)
CANONICAL_RESOURCE_MODELS = (
    ProviderDirectoryEndpointDataset,
    ProviderDirectoryDatasetResource,
    ProviderDirectoryDatasetInsurancePlan,
    ProviderDirectoryDatasetNetworkPlan,
    ProviderDirectoryDatasetAffiliationOrganization,
    ProviderDirectoryCanonicalResource,
    ProviderDirectorySourceResource,
    ProviderDirectoryDatasetRehydrationCheckpoint,
    ProviderDirectoryBulkAcquisitionCheckpoint,
    ProviderDirectoryBulkOutputCheckpoint,
    ProviderDirectoryPaginationCheckpoint,
    ProviderDirectoryProfileBuildCheckpoint,
    ProviderDirectoryReverseLookupCheckpoint,
)
USER_AGENT = "HealthPortaProviderDirectoryImporter/0.1 (+https://app.healthporta.com)"
ZIP5_RE = re.compile(r"(?<!\d)(\d{5})(?:-\d{4})?(?!\d)")
US_STATE_FIPS_TO_ABBR = {
    "01": "AL",
    "02": "AK",
    "04": "AZ",
    "05": "AR",
    "06": "CA",
    "08": "CO",
    "09": "CT",
    "10": "DE",
    "11": "DC",
    "12": "FL",
    "13": "GA",
    "15": "HI",
    "16": "ID",
    "17": "IL",
    "18": "IN",
    "19": "IA",
    "20": "KS",
    "21": "KY",
    "22": "LA",
    "23": "ME",
    "24": "MD",
    "25": "MA",
    "26": "MI",
    "27": "MN",
    "28": "MS",
    "29": "MO",
    "30": "MT",
    "31": "NE",
    "32": "NV",
    "33": "NH",
    "34": "NJ",
    "35": "NM",
    "36": "NY",
    "37": "NC",
    "38": "ND",
    "39": "OH",
    "40": "OK",
    "41": "OR",
    "42": "PA",
    "44": "RI",
    "45": "SC",
    "46": "SD",
    "47": "TN",
    "48": "TX",
    "49": "UT",
    "50": "VT",
    "51": "VA",
    "53": "WA",
    "54": "WV",
    "55": "WI",
    "56": "WY",
    "60": "AS",
    "66": "GU",
    "69": "MP",
    "72": "PR",
    "78": "VI",
}
US_STATE_ABBRS = tuple(US_STATE_FIPS_TO_ABBR[fips] for fips in sorted(US_STATE_FIPS_TO_ABBR))
PROVIDER_DIRECTORY_CREDENTIALS_JSON_ENV = "HLTHPRT_PROVIDER_DIRECTORY_CREDENTIALS_JSON"
PROVIDER_DIRECTORY_CREDENTIALS_FILE_ENV = "HLTHPRT_PROVIDER_DIRECTORY_CREDENTIALS_FILE"
DEFAULT_PROFILE_CLONE_CAPACITY_OBSERVATION_ENABLED = False
_PROVIDER_DIRECTORY_CREDENTIALS_FILE_OVERRIDE: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "provider_directory_credentials_file_override",
    default=None,
)
_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES: contextvars.ContextVar[dict[str, str | tuple[str, str]]] = (
    contextvars.ContextVar(
        "provider_directory_artifact_relation_overrides",
        default={},
    )
)
_PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE: contextvars.ContextVar[Any | None] = contextvars.ContextVar(
    "provider_directory_artifact_dataset_fence",
    default=None,
)
_PROVIDER_DIRECTORY_ARTIFACT_RESOURCE_SCOPE_SOURCE_IDS: contextvars.ContextVar[tuple[str, ...] | None] = (
    contextvars.ContextVar(
        "provider_directory_artifact_resource_scope_source_ids",
        default=None,
    )
)
_PROVIDER_DIRECTORY_ARTIFACT_BUNDLE: contextvars.ContextVar[Any | None] = contextvars.ContextVar(
    "provider_directory_artifact_bundle",
    default=None,
)
_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION: contextvars.ContextVar[ProviderDirectoryProfileExecution | None] = (
    contextvars.ContextVar(
        "provider_directory_profile_selection_execution",
        default=None,
    )
)
_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION: contextvars.ContextVar[Any | None] = contextvars.ContextVar(
    "provider_directory_profile_capacity_admission",
    default=None,
)
_PROFILE_COMPACT_STATEMENT_WAL = contextvars.ContextVar(
    "provider_directory_profile_compact_statement_wal", default=None
)
_PROFILE_EVIDENCE_STATEMENT_WAL: contextvars.ContextVar[Any | None] = contextvars.ContextVar(
    "provider_directory_profile_evidence_statement_wal",
    default=None,
)
_PROVIDER_DIRECTORY_IMPORT_PROGRESS_PCT: contextvars.ContextVar[Callable[[], float] | None] = contextvars.ContextVar(
    "provider_directory_import_progress_pct",
    default=None,
)
SECRET_ENV_PREFIX = "env:"
DEFAULT_FULL_REFRESH_MAX_PAGES = 10000
ENDPOINT_DATASET_HASH_BATCH_SIZE = 10000
DEFAULT_BULK_EXPORT_MAX_POLLS = 120
DEFAULT_BULK_EXPORT_POLL_SECONDS = 5
DEFAULT_LOCATION_ADDRESS_KEY_BATCH_SIZE = 50000
DEFAULT_LOCATION_ADDRESS_KEY_NATIVE_BATCH_SIZE = 250000
DEFAULT_LOCATION_COORDINATE_BATCH_SIZE = 50000
DEFAULT_PUBLISH_CORROBORATION_ENABLED = False
DEFAULT_REVERSE_LOOKUP_CHECKPOINT_FLUSH_ROWS = 250
DEFAULT_PARTITION_CHECKPOINT_FLUSH_ROWS = 25
DEFAULT_UHC_ROLE_POSTAL_PARTITIONS_ENABLED = True
DEFAULT_COPY_UPSERT_ENABLED = True
DEFAULT_SEEN_STAGE_ENABLED = True
DEFAULT_COPY_UPSERT_MIN_ROWS = 100
DEFAULT_SOURCE_FETCH_RETRY_ATTEMPTS = 3
DEFAULT_BULK_EXPORT_ENABLED = False
DEFAULT_ROLE_LOOKUP_CONCURRENCY = 16
DEFAULT_MAX_REVERSE_LOOKUP_PAGES = 0
DEFAULT_LINKED_RESOURCE_FLUSH_ROWS = 1000
DEFAULT_PROVIDER_DIRECTORY_TIMEOUT_SECONDS = 15
DEFAULT_PROVIDER_DIRECTORY_CONCURRENCY = 5
DEFAULT_LINKED_RESOURCE_DEADLINE_SECONDS = 0
DEFAULT_RESOURCE_DEADLINE_SECONDS = 0
DEFAULT_SOURCE_CONCURRENCY = 1
OAUTH_TOKEN_EXPIRY_SKEW_SECONDS = 60
_OAUTH_TOKEN_CACHE: dict[str, tuple[str, float]] = {}
FHIR_ONBOARDING_GATEWAY_HOSTS = {
    "apps.availity.com",
    "partners.centene.com",
}
CMS_NON_PUBLIC_PROVIDER_DIRECTORY_RE = re.compile(r"\bpublic\s*=\s*no\b", re.IGNORECASE)
CMS_SMA_ENDPOINT_DIRECTORY_URL = (
    "https://raw.githubusercontent.com/CMSgov/SMA-Endpoint-Directory/main/SMAEndpointDirectory.csv"
)
CMS_SMA_ENDPOINT_DIRECTORY_URL_ENV = "HLTHPRT_PROVIDER_DIRECTORY_CMS_SMA_ENDPOINT_DIRECTORY_URL"
CMS_SMA_ENDPOINT_DIRECTORY_SOURCE = "cms-sma-endpoint-directory"
CMS_SMA_CATALOG_VALIDATION_STATUS = "catalog_public"
CMS_SMA_CATALOG_IN_DEVELOPMENT_STATUS = "catalog_in_development"
CMS_SMA_TRACKED_PROVIDER_DIRECTORY_STATUSES = {"active", "in development"}
PROVIDER_DIRECTORY_CATALOG_BLOCKED_STATUS = "catalog_blocked"
PROVIDER_DIRECTORY_BLOCKER_REGISTRY_SOURCE = "provider-directory-blocker-registry"
PROVIDER_DIRECTORY_BLOCKER_REGISTRY_PATH = (
    Path(__file__).resolve().parents[1] / "specs/provider_directory_blocker_registry.json"
)
PROVIDER_DIRECTORY_ENDPOINT_ACQUISITION_MANIFEST_PATH = (
    Path(__file__).resolve().parents[1] / "specs/provider_directory_endpoint_acquisition_manifest.json"
)
PROVIDER_DIRECTORY_ACQUISITION_CLASSIFICATIONS = frozenset({"acquisition", "bulk_acquisition"})
PROVIDER_DIRECTORY_CATALOG_RETENTION_CLASSIFICATIONS = frozenset(
    {*PROVIDER_DIRECTORY_ACQUISITION_CLASSIFICATIONS, "manual_acquisition"}
)
URL_IN_TEXT_RE = re.compile(r"https?://[^\s<>\"')]+", re.IGNORECASE)
ALOHR_PUBLIC_PROVIDER_DIRECTORY_BASE = "https://alohr.esante.us/public/providers"
ALOHR_FHIR_PROVIDER_DIRECTORY_BASE = "https://fhir.alabamaonehealthrecord.com/csp/healthshare/hsods/fhir/r4"
ALOHR_GRAPHQL_URL = "https://api.esante.us/graphql"
ALOHR_TENANT_ID = "alohr"
ALOHR_PROVIDER_CHECKPOINT_RESOURCE = "ALOHRGraphQLProvider"
ALOHR_ORGANIZATION_CHECKPOINT_RESOURCE = "ALOHRGraphQLOrganization"
ALOHR_PROVIDER_GRAPHQL_ROOT = "providers"
ALOHR_PROVIDER_GRAPHQL_ITEM_ROOT = "providers"
ALOHR_ORGANIZATION_GRAPHQL_ROOT = "providerOrgs"
ALOHR_ORGANIZATION_GRAPHQL_ITEM_ROOT = "providerOrganizations"
ALOHR_GRAPHQL_RESOURCE_TYPES = (
    "Location",
    "Organization",
    "Practitioner",
    "PractitionerRole",
)
ALOHR_PROVIDER_QUERY = """
query ALOHR_PROVIDER_FIND($criteria: ProviderSearchCriteria, $nextToken: String) {
  providers(criteria: $criteria, nextToken: $nextToken) {
    providers {
      providerId
      firstName
      lastName
      npi
      phone
      email
      specialty
      specialtyDescription
      telehealth
      acceptingMedicaid
      languages
      address { street1 street2 city state zip county }
      addresses { type street1 street2 city state zip county }
    }
    nextToken
  }
}
"""
ALOHR_ORGANIZATION_QUERY = """
query ALOHR_ORG_FIND($criteria: ProviderOrgSearchCriteria, $nextToken: String) {
  providerOrgs(criteria: $criteria, nextToken: $nextToken) {
    providerOrganizations {
      orgId
      name
      npi
      specialty
      specialtyDescription
      addresses { type street1 street2 city state zip county }
      contacts { contacts { system value use } }
    }
    nextToken
  }
}
"""
ALOHR_PROBE_QUERY = """
query ALOHR_HEALTH {
  providers(criteria: {}) { nextToken }
}
"""
AETNA_PROVIDER_DIRECTORY_BASE = "https://apif1.aetna.com/fhir/v1/providerdirectory"
AETNA_PROVIDER_DIRECTORY_DATA_BASE = "https://apif1.aetna.com/fhir/v1/providerdirectorydata"
AETNA_PROVIDER_DIRECTORY_TOKEN_URL = "https://apif1.aetna.com/fhir/v1/fhirserver_auth/oauth2/token"
AETNA_PROVIDER_DIRECTORY_BASES = frozenset({AETNA_PROVIDER_DIRECTORY_BASE, AETNA_PROVIDER_DIRECTORY_DATA_BASE})
PROVIDER_DIRECTORY_BULK_EXPORT_ELIGIBLE_METADATA_KEY = "provider_directory_bulk_export_eligible"
# Add new proven Bulk Data sources through explicit metadata. This compatibility
# allowlist preserves established Aetna records created before that marker existed.
PROVIDER_DIRECTORY_BULK_EXPORT_ELIGIBLE_API_BASES = frozenset({AETNA_PROVIDER_DIRECTORY_DATA_BASE})
BULK_EXPORT_SELECTION_NOT_REQUESTED = "not_requested"
BULK_EXPORT_SELECTION_SOURCE_INELIGIBLE = "source_ineligible"
BULK_EXPORT_SELECTION_CHECKPOINT_REQUIRED = "checkpoint_required"
BULK_EXPORT_SELECTION_EFFECTIVE = "effective"
AETNA_COMMERCIAL_SUPPORTED_RESOURCES = tuple(
    resource_type for resource_type in DEFAULT_RESOURCES if resource_type != "Endpoint"
)
AETNA_COMMERCIAL_EXPECTED_NONEMPTY_RESOURCES = frozenset(
    {"InsurancePlan", "PractitionerRole", "Practitioner", "Organization", "Location"}
)
AETNA_MEDICAID_SUPPORTED_RESOURCES = tuple(
    resource_type for resource_type in DEFAULT_RESOURCES if resource_type not in {"HealthcareService", "Endpoint"}
)
AETNA_MEDICAID_TARGETED_QUERY_REQUIRED_ERROR = "aetna_medicaid_targeted_query_required_npi_or_name_and_location"
AETNA_RESOURCE_SEARCH_OPERATION_OUTCOME_ERROR = "aetna_resource_search_returned_operation_outcome"
RESOURCE_SEARCH_OPERATION_OUTCOME_ERROR = "provider_directory_resource_search_returned_operation_outcome"
CIGNA_AMBIGUOUS_EMPTY_CONTINUATION_ERROR = "provider_directory_ambiguous_empty_continuation"
CIGNA_PROVIDER_DIRECTORY_BASE = "https://fhir.cigna.com/ProviderDirectory/v1"
CIGNA_EXPECTED_NONEMPTY_RESOURCES = frozenset(
    resource_type for resource_type in DEFAULT_RESOURCES if resource_type != "Endpoint"
)
REST_PAGE_PREFETCH_PILOT_API_BASES = frozenset({CIGNA_PROVIDER_DIRECTORY_BASE, christus.API_BASE})
CIGNA_UNEXPECTED_EMPTY_RESOURCE_ERROR = "cigna_expected_nonempty_resource_returned_zero_rows"
CIGNA_EMPTY_COLLECTION_RETRY_DELAYS_SECONDS = (15.0, 30.0, 60.0, 120.0)
CARESOURCE_PROVIDER_DIRECTORY_BASE = (
    "https://orchestrateserver.caresource.careevolution.com/api/fhir/provider-directory"
)
CARESOURCE_PROVIDER_DIRECTORY_METADATA_URL = f"{CARESOURCE_PROVIDER_DIRECTORY_BASE}/metadata"
CARESOURCE_EXPECTED_NONEMPTY_RESOURCES = frozenset(
    {"InsurancePlan", "PractitionerRole", "Practitioner", "Organization", "Location"}
)
CARESOURCE_OPAQUE_CURSOR_STRATEGY_VERSION = "provider-directory-fhir-caresource-opaque-cursor-v1"
CARESOURCE_OPAQUE_CURSOR_FETCH_MODE = "caresource_opaque_cursor"
CARESOURCE_OPAQUE_CURSOR_BLOCKED_ERROR = "provider_directory_caresource_opaque_cursor_completeness_blocked"
CARESOURCE_OPAQUE_CURSOR_RETRYABLE_ERROR = "provider_directory_caresource_opaque_cursor_completeness_retryable"
EXPECTED_NONEMPTY_RESOURCE_ERROR = "provider_directory_expected_nonempty_resource_returned_zero_rows"
CENTENE_PARTNER_PORTAL_APIS_URL = "https://partners.centene.com/apis"
CENTENE_PROVIDER_DIRECTORY_BASE = "https://iopc-pd.api.centene.com/iopc/pd/fhir/providerdirectory"
CENTENE_PROVIDER_DIRECTORY_CALIFORNIA_BASE = "https://iopc-provider.api.centene.com/iopc/provider/ca"
CENTENE_STALE_GENERIC_BASE = "https://fhir.centene.com/provider-directory"
CENTENE_PROVIDER_DIRECTORY_DOC_URL = (
    "https://external-api.my.centene.com/partner-portal/files?"
    "url=OASFiles/docs/FHIR-ProviderDirectory-GettingStartedV7-PP-2026-06-25_20:40:13.md"
)
AMERIHEALTH_CARITAS_DOC_URL = "https://developer.amerihealthcaritas.com/dvp/v1/apidocumentation"
AMERIHEALTH_CARITAS_DOC_URL_ENV = "HLTHPRT_PROVIDER_DIRECTORY_AMERIHEALTH_CARITAS_CATALOG_URL"
AMERIHEALTH_CARITAS_PROVIDER_API_PREFIX = "https://api-ext.amerihealthcaritas.com"
AMERIHEALTH_CARITAS_STALE_GENERIC_BASE = "https://fhir.amerihealthcaritas.com/provider-directory"
AMERIHEALTH_CARITAS_CARRIER_ACQUISITION_PLAN_CODE = "0900"
AMERIHEALTH_CARITAS_CARRIER_ORG_NAME = "AmeriHealth Caritas"
AMERIHEALTH_CARITAS_CARRIER_PROVIDER_API_BASE = (
    f"{AMERIHEALTH_CARITAS_PROVIDER_API_PREFIX}/{AMERIHEALTH_CARITAS_CARRIER_ACQUISITION_PLAN_CODE}/provider-api"
)
CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL = (
    "https://www.cchealth.org/health-insurance/about-cchp-managed-care/apis-for-developers"
)
CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL_ENV = "HLTHPRT_PROVIDER_DIRECTORY_CONTRA_COSTA_CATALOG_URL"
CONTRA_COSTA_PROVIDER_DIRECTORY_BASE = "https://ihyml0v6d9.execute-api.us-east-1.amazonaws.com/hxprod"
CONTRA_COSTA_PROVIDER_DIRECTORY_METADATA_URL = f"{CONTRA_COSTA_PROVIDER_DIRECTORY_BASE}/metadata"
HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_BASE = "https://providerfhirapi.healthpartnersplans.com"
HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_METADATA_URL = f"{HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_BASE}/metadata"
HAP_PROVIDER_DIRECTORY_DOC_URL = "https://api.hap.org/providerdirectoryapi"
HAP_PROVIDER_DIRECTORY_BASE = "https://provider-directory-r4.api.hap.org"
HAP_PROVIDER_DIRECTORY_METADATA_URL = f"{HAP_PROVIDER_DIRECTORY_BASE}/metadata"
HAP_BLOCKED_PAGINATION_HOST = "fhir-prov-dir-r4.api.hap.org"
AMERIHEALTH_CARITAS_PLAN_CODES_BY_ALIAS = {
    "amerihealth caritas dc": "5400",
    "amerihealth caritas district of columbia": "5400",
    "amerihealth caritas de": "7100",
    "amerihealth caritas delaware": "7100",
    "amerihealth caritas la": "2100",
    "amerihealth caritas louisiana": "2100",
    "amerihealth caritas nc": "1200",
    "amerihealth caritas north carolina": "1200",
    "amerihealth caritas nh": "0900",
    "amerihealth caritas new hampshire": "0900",
    "amerihealth caritas oh": "7700",
    "amerihealth caritas ohio": "7700",
    "amerihealth caritas pa": "0500",
    "amerihealth caritas pennsylvania": "0500",
}
AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
UHC_INTEROPERABILITY_APIS_URL = "https://www.uhc.com/legal/interoperability-apis"
UHC_PROVIDER_DIRECTORY_BASE = "https://flex.optum.com/fhirpublic/R4"
UHC_PROVIDER_DIRECTORY_METADATA_URL = f"{UHC_PROVIDER_DIRECTORY_BASE}/metadata"
HUMANA_PROVIDER_DIRECTORY_BASE = humana.API_BASE
HUMANA_PROVIDER_DIRECTORY_METADATA_URL = f"{HUMANA_PROVIDER_DIRECTORY_BASE}/metadata"
IEHP_PROVIDER_DIRECTORY_BASE = "https://fhir.iehp.org/provider-directory"
IEHP_PROVIDER_DIRECTORY_METADATA_URL = f"{IEHP_PROVIDER_DIRECTORY_BASE}/metadata"
MOLINA_DEVELOPER_PORTAL_URL = "https://developer.interop.molinahealthcare.com"
MOLINA_PROVIDER_DIRECTORY_BASE = molina.API_BASE
MOLINA_PROVIDER_DIRECTORY_METADATA_URL = f"{MOLINA_PROVIDER_DIRECTORY_BASE}/metadata"
MOLINA_PAGINATION_HOST = molina.PAGINATION_HOST
TMHP_PROVIDER_DIRECTORY_BASE = "https://cmsinterop.tmhp.com/tmhp/fhir/pd/R4"
TMHP_PROVIDER_DIRECTORY_METADATA_URL = f"{TMHP_PROVIDER_DIRECTORY_BASE}/metadata"
NEBRASKA_DHHS_PROVIDER_DIRECTORY_METADATA_URL = f"{NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE}/metadata"
ARKANSAS_PROVIDER_DIRECTORY_BASE = "https://fite.ar-prd.gw02.abacusinsights.ai/provider-directory"
IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE = "https://fite.ia-prd.gw03.abacusinsights.ai/provider-directory"
PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE = "https://fite.pa-prd.gw03.abacusinsights.ai/provider-directory"
SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE = (
    "https://fhir.netsmartcloud.com/payer/provider-directory/v2/eb7b73e0-836a-4041-9c0c-753079b3518f"
)
SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE = (
    "https://fhir.netsmartcloud.com/payer/provider-directory/v2/1639ac79-9144-4699-a38b-eb956f258677"
)
EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE = (
    "https://fhir.netsmartcloud.com/payer/provider-directory/v2/e8c254e2-72ed-4654-8258-02a395017a2a"
)
EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE = (
    "https://fhir.netsmartcloud.com/provider/system-access/v2/e8c254e2-72ed-4654-8258-02a395017a2a"
)
EL_DORADO_COUNTY_DEVELOPER_RESOURCES_URL = (
    "https://www.eldoradocounty.ca.gov/Health-Well-Being/Behavioral-Health/Behavioral-Health-Resources"
)
EL_DORADO_COUNTY_PROVIDER_DIRECTORY_DOCUMENT_URL = (
    "https://www.eldoradocounty.ca.gov/files/assets/county/v/1/"
    "documents/health-amp-wellbeing/mental-health/"
    "el-dorado-patient-access_provider-directory-api-documentation_30april2026_1.pdf"
)
NETSMART_PROVIDER_DIRECTORY_BASES = frozenset(
    {
        SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE,
        SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE,
        EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE,
        EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE,
    }
)
DEVOTED_PROVIDER_DIRECTORY_BASE = "https://fhir.devoted.com/fhir"
REVIEWED_PRACTITIONER_ROLE_TIMEOUT_BASE = DEVOTED_PROVIDER_DIRECTORY_BASE
REVIEWED_PRACTITIONER_ROLE_TIMEOUT_MIN_SECONDS = 300
REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES = {
    "PractitionerRole": {
        "start": "1900-01-01T00:00:00Z",
        "end": "resolved_now",
        "ceiling": 3000,
        "minimum_width_seconds": 0.001,
        "boundary_precision_seconds": 0.001,
        "page_count": 1000,
        "maximum_pages_per_window": 4,
        "volatile_metadata_paths": [],
    }
}
SIMPRA_PROVIDER_DIRECTORY_BASE = "https://data.healthlx.com:8004/SIMPRA"
CAPITAL_BLUE_CROSS_PROVIDER_DIRECTORY_BASE = "https://providerdirectory-api.capbluecross.com/r4"
FLORIDA_BLUE_PROVIDER_DIRECTORY_BASE = "https://apigw.bcbsfl.com/interop/interop-developer-portal/emr/api/v1/fhir"
INDEPENDENCE_PROVIDER_DIRECTORY_BASE = "https://eapics.ibx.com/provider/v1/fhir"
REVIEWED_PROVIDER_DIRECTORY_CANDIDATE_SOURCE = "healthporta-reviewed-provider-directory-candidate"
FHIR_OFFSET_PAGINATION_BASES = frozenset(
    {TMHP_PROVIDER_DIRECTORY_BASE, NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE, kaiser.API_BASE}
)
FHIR_SYNTHETIC_SKIP_PAGINATION_BASES = frozenset(
    {
        ARKANSAS_PROVIDER_DIRECTORY_BASE,
        IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE,
        PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE,
    }
)
FHIR_SYNTHETIC_OFFSET_PAGINATION_BASES = NETSMART_PROVIDER_DIRECTORY_BASES
FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES = frozenset({source_selection.summacare.API_BASE})
REST_PAGE_PREFETCH_DETERMINISTIC_API_BASES = frozenset(
    FHIR_OFFSET_PAGINATION_BASES
    | FHIR_SYNTHETIC_SKIP_PAGINATION_BASES
    | FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES
    | {
        SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE,
        SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE,
    }
)
WASHINGTON_PROVIDER_DIRECTORY_BASE = "https://wa.fhir.mhbapp.com/pd/api/v1"
WYOMING_PROVIDER_DIRECTORY_BASE = "https://wy.fhir.mhbapp.com/pd/api/v1"
MAINE_PROVIDER_DIRECTORY_BASE = "https://maineproviderdirectory.verityanalytics.org/fhir"
MISSOURI_PROVIDER_DIRECTORY_BASE = "https://iox.mohealthnet.conduent.com/providerDirectory/api/R4"
PUBLIC_DIRECTORY_SEVEN_RESOURCES = tuple(
    resource_type for resource_type in DEFAULT_RESOURCES if resource_type != "Endpoint"
)
UHC_SUPPORTED_RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
MAINE_SUPPORTED_RESOURCES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
SCAN_DEVELOPER_PORTAL_URL = "https://developer.scanhealthplan.com"
SCAN_PROVIDER_DIRECTORY_BASE = "https://providerdirectory.scanhealthplan.com"
SCAN_PROVIDER_DIRECTORY_DOC_URL = "https://developer.scanhealthplan.com/default/documentation/providerdirectory"
SCAN_LAST_UPDATED_PARTITION_RESOURCES = {
    resource_type: {
        "start": "1900-01-01T00:00:00Z",
        "end": "resolved_now",
        "ceiling": 1000,
        "minimum_width_seconds": 1,
        "boundary_precision_seconds": 1,
        "page_count": 100,
        "volatile_metadata_paths": [],
    }
    for resource_type in DEFAULT_RESOURCES
}
SCAN_EXPECTED_NONEMPTY_RESOURCES = (
    "InsurancePlan",
    "PractitionerRole",
    "Practitioner",
    "Organization",
    "Location",
    "OrganizationAffiliation",
)
SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_ERROR = "scan_practitioner_role_requires_reverse_lookup"
SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_RESOURCES = ("Practitioner", "Organization", "Location")
SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_PARAMS = {
    "Practitioner": "practitioner",
    "Organization": "organization",
    "Location": "location",
}
UHC_PRACTITIONER_ROLE_REVERSE_LOOKUP_RESOURCES = ("Practitioner",)
UHC_PRACTITIONER_ROLE_REVERSE_LOOKUP_PARAMS = {
    "Practitioner": "practitioner",
}
SOURCE_RESOURCE_TIMEOUT_MIN_SECONDS = source_selection.resource_timeout_mins(sys.modules[__name__])
PROVIDER_DIRECTORY_RESOURCE_PAGE_COUNT_CAPS = source_selection.resource_page_count_caps(sys.modules[__name__])
PREFERRED_FULL_REFRESH_PAGE_COUNT_BY_BASE = source_selection.full_refresh_page_counts(sys.modules[__name__])
SOURCE_REQUEST_INTERVAL_SECONDS_BY_BASE = source_selection.request_interval_seconds_by_base(sys.modules[__name__])
SOURCE_RETRY_AFTER_FIELD = "_healthporta_retry_after"
SOURCE_FETCH_DIAGNOSTIC_FIELD = "_healthporta_source_fetch_diagnostic"
SOURCE_QUOTA_EXHAUSTED_ERROR = "provider_directory_source_quota_exhausted"
SOURCE_RETRY_NOT_BEFORE_METRIC = "provider_directory_retry_not_before"
SOURCE_HTTP_KEEPALIVE_ENV = "HLTHPRT_PROVIDER_DIRECTORY_REST_KEEPALIVE"
SOURCE_HTTP_PAGE_PREFETCH_DEFAULT: bool | None = None
DEFAULT_DETERMINISTIC_PAGE_PREFETCH_ENABLED = False
DEFAULT_SUBSET_PAGE_PREFETCH_ENABLED = False
SOURCE_RESOURCE_SCAN_CONCURRENCY_ENV = "HLTHPRT_PROVIDER_DIRECTORY_RESOURCE_SCAN_CONCURRENCY"
SOURCE_HTTP_KEEPALIVE_SECONDS = 60.0
SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS = 300
SOURCE_TRANSIENT_HTTP_STATUSES = frozenset({408, 423, 429, 500, 502, 503, 504})
CURRENT_VERSION_CENSUS_RETRYABLE_HTTP_STATUSES = frozenset({408, 423, 500, 502, 503, 504})
CURRENT_VERSION_CENSUS_RETRY_WAIT_TARGETS_SECONDS = (1.0, 2.0)
CURRENT_VERSION_CENSUS_RETRY_WAIT_BUDGET_SECONDS = 3.0
CURRENT_VERSION_CENSUS_RETRY_AFTER_MAX_SECONDS = 3.0
REST_PAGINATION_COOLDOWN_RETRY_CAP = 2
REST_PAGINATION_COOLDOWN_FALLBACK_SECONDS = 1.0
MOLINA_QUOTA_RESET_GRACE_SECONDS = 60
MOLINA_QUOTA_DURATION_PATTERN = re.compile(
    r"\breplenished\s+in\s+(\d{1,3}):(\d{2}):(\d{2})\b",
    re.IGNORECASE,
)
_SOURCE_HTTP_SESSION: contextvars.ContextVar[aiohttp.ClientSession | None] = contextvars.ContextVar(
    "provider_directory_source_http_session", default=None
)
_SOURCE_HTTP_PINNED_ANONYMOUS_SESSION: contextvars.ContextVar[aiohttp.ClientSession | None] = contextvars.ContextVar(
    "provider_directory_pinned_anonymous_source_http_session",
    default=None,
)
_REST_PAGE_PREFETCH_OVERRIDE: contextvars.ContextVar[bool | None] = contextvars.ContextVar(
    "provider_directory_rest_page_prefetch_override", default=None
)

STATE_EXPECTED_NONEMPTY_RESOURCES = frozenset({"Location", "Organization", "Practitioner", "PractitionerRole"})
IOWA_MEDICAID_EXPECTED_NONEMPTY_RESOURCES = frozenset({"Organization", "Practitioner", "PractitionerRole"})
EXPECTED_NONEMPTY_RESOURCES_BY_BASE = {
    ARKANSAS_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    CONTRA_COSTA_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    MAINE_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    MISSOURI_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    TMHP_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    UHC_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    WASHINGTON_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
    WYOMING_PROVIDER_DIRECTORY_BASE: STATE_EXPECTED_NONEMPTY_RESOURCES,
}
PRACTITIONER_ROLE_ZERO_RETRY_REASON = "zero_practitioner_role_with_practitioner_and_location_rows"
PRACTITIONER_ROLE_ZERO_RETRY_EMPTY_ERROR = "suspicious_zero_practitioner_role_rows_after_retry"
PAGINATION_CHECKPOINT_API_BASES = frozenset(
    {
        *highmark.API_BASES,
        anthem.API_BASE,
        AETNA_PROVIDER_DIRECTORY_DATA_BASE,
        ALOHR_FHIR_PROVIDER_DIRECTORY_BASE,
        ALOHR_PUBLIC_PROVIDER_DIRECTORY_BASE,
        ARKANSAS_PROVIDER_DIRECTORY_BASE,
        CARESOURCE_PROVIDER_DIRECTORY_BASE,
        CIGNA_PROVIDER_DIRECTORY_BASE,
        christus.API_BASE,
        kaiser.API_BASE,
        "https://api-bcbsal-prd.safhir.io/v1/api/provider-directory",
        *source_selection.BCBS_CHECKPOINT_API_BASES,
        "https://api.capitalbluecrossfhir.com/r4/public-ma",
        "https://api.capitalbluecrossfhir.com/r4/public-chip",
        FLORIDA_BLUE_PROVIDER_DIRECTORY_BASE,
        INDEPENDENCE_PROVIDER_DIRECTORY_BASE,
        HAP_PROVIDER_DIRECTORY_BASE,
        HUMANA_PROVIDER_DIRECTORY_BASE,
        IDAHO_MEDICAID_PROVIDER_DIRECTORY_BASE,
        IEHP_PROVIDER_DIRECTORY_BASE,
        IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE,
        MAINE_PROVIDER_DIRECTORY_BASE,
        MICHIGAN_PROVIDER_DIRECTORY_BASE,
        MISSOURI_PROVIDER_DIRECTORY_BASE,
        MOLINA_PROVIDER_DIRECTORY_BASE,
        pacificsource.API_BASE,
        NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE,
        PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE,
        SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE,
        SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE,
        EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE,
        DEVOTED_PROVIDER_DIRECTORY_BASE,
        selecthealth.API_BASE,
        SIMPRA_PROVIDER_DIRECTORY_BASE,
        CONTRA_COSTA_PROVIDER_DIRECTORY_BASE,
        TMHP_PROVIDER_DIRECTORY_BASE,
        UHC_PROVIDER_DIRECTORY_BASE,
        WASHINGTON_PROVIDER_DIRECTORY_BASE,
        WYOMING_PROVIDER_DIRECTORY_BASE,
    }
)
PAGINATION_CHECKPOINT_ACTIVE = "active"
PAGINATION_CHECKPOINT_COMPLETE = "complete"
PAGINATION_CHECKPOINT_ACQUISITION_ABANDONED = "acquisition_abandoned"
PAGINATION_CHECKPOINT_RECENT_URL_LIMIT = 64
PAGINATION_CHECKPOINT_STRATEGY_VERSION = "provider-directory-fhir-search-v2"
SYNTHETIC_POSITION_PAGINATION_STRATEGY_VERSION = (
    f"{PAGINATION_CHECKPOINT_STRATEGY_VERSION}+{SYNTHETIC_POSITION_PAGE_GUARD_VERSION}"
)
NETSMART_PAGE_INDEX_PAGINATION_STRATEGY_VERSION = (
    f"{SYNTHETIC_POSITION_PAGINATION_STRATEGY_VERSION}+netsmart-page-index-v1"
)
SYNTHETIC_ROW_OFFSET_PAGINATION_STRATEGY_VERSION = f"{SYNTHETIC_POSITION_PAGINATION_STRATEGY_VERSION}+row-offset-v1"
V4_ORGANIZATION_PARTITION_VOLATILE_PATHS = ("/meta/lastUpdated",)
LAST_UPDATED_PARTITION_METADATA_KEY = "provider_directory_last_updated_partition_acquisition"
LAST_UPDATED_PARTITION_CHECKPOINT_SUFFIX = "LastUpdatedPartition"
LAST_UPDATED_PARTITION_FETCH_MODE = "last_updated_partition"
LAST_UPDATED_PARTITION_BLOCKED_ERROR = "provider_directory_last_updated_partition_acquisition_blocked"
LAST_UPDATED_PARTITION_RETRYABLE_ERROR = "provider_directory_last_updated_partition_acquisition_retryable"
LAST_UPDATED_PARTITION_COUNT_ENVELOPE_RETRY_DELAYS_SECONDS = (0.25, 0.5)
PAGINATION_RESUME_REQUIRED_ERROR = "provider_directory_pagination_resume_required"
RESOURCE_FETCH_INCOMPLETE_ERROR = "provider_directory_resource_fetch_incomplete"
BULK_EXPORT_CHECKPOINT_STRATEGY_VERSION = "provider-directory-fhir-bulk-v1"
BULK_EXPORT_CHECKPOINT_STARTING = "starting"
BULK_EXPORT_CHECKPOINT_ACCEPTED = "accepted"
BULK_EXPORT_CHECKPOINT_MANIFEST_READY = "manifest_ready"
BULK_EXPORT_CHECKPOINT_STREAMING = "streaming"
BULK_EXPORT_CHECKPOINT_RETRYABLE = "retryable"
BULK_EXPORT_CHECKPOINT_COMPLETE = "complete"
BULK_EXPORT_CHECKPOINT_FAILED = "failed"
BULK_EXPORT_STATUS_DEADLINE_EXCEEDED = "bulk_export_status_deadline_exceeded"
BULK_EXPORT_FENCING_ERRORS = frozenset(
    {
        "bulk_export_checkpoint_worker_guard_lost",
        "bulk_export_checkpoint_ownership_lost",
        "bulk_export_output_ownership_lost",
    }
)
BULK_EXPORT_CAPABILITY_CIPHER_PREFIX = "fernet:v1:"
BULK_EXPORT_DEFAULT_MAX_AGE_SECONDS = 45 * 24 * 60 * 60
BULK_EXPORT_DEFAULT_FUTURE_SKEW_SECONDS = 15 * 60
BULK_EXPORT_OUTPUT_PENDING = "pending"
BULK_EXPORT_OUTPUT_STREAMING = "streaming"
BULK_EXPORT_OUTPUT_COMPLETE = "complete"
BULK_EXPORT_OUTPUT_FAILED = "failed"
BULK_EXPORT_MAX_OUTPUT_CONCURRENCY = 8
BULK_EXPORT_DEFAULT_CAPABILITY_REFRESH_ATTEMPTS = 64
BULK_EXPORT_MAX_CAPABILITY_REFRESH_ATTEMPTS = 256
BULK_EXPORT_CAPABILITY_REFRESH_ERRORS = frozenset(
    {
        "bulk_export_output_http_403",
        "bulk_export_output_http_404",
        "bulk_export_output_http_410",
        "bulk_export_output_url_expired",
    }
)
REQUESTED_SOURCE_IMPORT_EMPTY_ERROR = "provider_directory_requested_sources_not_selected_for_resource_import"
ENDPOINT_DATASET_ACQUIRING = "acquiring"
ENDPOINT_DATASET_INCOMPLETE = "incomplete"
ENDPOINT_DATASET_FAILED = "failed"
ENDPOINT_DATASET_ACQUISITION_ABANDONED = "acquisition_abandoned"
ENDPOINT_DATASET_ACQUISITION_RETIRED = "acquisition_retired"
ENDPOINT_DATASET_VALIDATED = "validated"
ENDPOINT_DATASET_SUPERSEDED = "superseded"
ENDPOINT_DATASET_VERIFICATION_BASELINE = "verification_baseline"
ENDPOINT_DATASET_VERIFICATION_MISMATCH = "verification_mismatch"
PROVIDER_DIRECTORY_TWIN_ROOT_PENDING = "pending_two_matching_exhaustive_acquisitions"
PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED = "verified_two_matching_exhaustive_acquisitions"
PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING = "pending_two_matching_reviewed_subset_acquisitions"
PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED = "verified_two_matching_reviewed_subset_acquisitions"
PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY = "provider_directory_verification_campaign_id"
PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY = "provider_directory_configured_endpoint_id"
REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID = {
    "cms-sma-iowa-reviewed-candidate": "provider-directory-iowa-2026-07-19-v1",
    "cms-sma-pennsylvania-reviewed-candidate": ("provider-directory-pennsylvania-2026-07-19-v1"),
    "san-bernardino-county-dbh-reviewed-candidate": ("provider-directory-san-bernardino-2026-07-19-v1"),
    "san-mateo-county-bhrs-reviewed-candidate": ("provider-directory-san-mateo-2026-07-19-v1"),
    "simpra-advantage-reviewed-candidate": ("provider-directory-simpra-2026-07-19-v1"),
}
LEGACY_REVIEWED_PARTITION_CAMPAIGN_ID = "provider-directory-reviewed-practitioner-role-partition-2026-08-17-v3"
TWIN_ROOT_VERIFICATION_METADATA_KEY = "twin_root_verification_v1"
SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY = "server_issued_subset_replay_evidence"
SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_SHA256_KEY = "server_issued_subset_replay_evidence_sha256"
SERVER_ISSUED_SUBSET_COVERAGE_KEY = "server_issued_subset_coverage"
PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY = "provider_directory_subset_admission_summary_v1"
PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_CONTRACT = "healthporta.provider-directory.subset-admission-summary.v1"
PROVIDER_DIRECTORY_FHIR_SOURCE_SUMMARY_SEMANTIC_CONTRACT_ID = SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID
PROVIDER_DIRECTORY_ARTIFACT_SELECTION_RECEIPT_CONTRACT_ID = (
    "healthporta.provider-directory.artifact-selection-receipt.v1"
)
PROVIDER_DIRECTORY_ARTIFACT_SELECTION_RECEIPT_MAX_BYTES = 64 * 1024
_ARTIFACT_SELECTION_RECEIPT_METADATA_KEYS = (
    "source_ids",
    "selected_resources",
    "expected_resources",
    RESOURCE_HASH_CONTRACT_METADATA_KEY,
    SEMANTIC_PROJECTION_AS_OF_METADATA_KEY,
    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
    PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
    SOURCE_SUMMARY_METADATA_KEY,
    "verification_campaign_id",
    "verification_source_scope_hash",
    REVIEWED_ROOT_POLICY_METADATA_KEY,
    "source_id",
    "dataset_id",
    "endpoint_id",
    "acquisition_root_run_id",
    "source_authority_id",
    "cohort_complete",
    "endpoint_collection_complete",
    "endpoint_complete",
    "admission_id",
    "admission_contract_id",
    "publication_acquisition_id",
    "attempt_id",
    "comparison_acquisition_id",
    "acquisition_operation_key",
    "retry_exhausted_count",
    "request_failure_coverage",
    "baseline_acquisition_id",
    "baseline_run_id",
    "operation_key",
    "publication_contract_id",
    "publication_kind",
    "rooted_graph_complete",
    "resource_counts",
    "root_variant",
    "root_source_id",
    "root_endpoint_id",
    "acquisition_source_id",
    "acquisition_endpoint_id",
    "practitioner_origin_source_id",
    "practitioner_origin_endpoint_id",
)
TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY = "verification_campaign_id"
TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY = "verification_source_scope_hash"
TWIN_ROOT_VERIFICATION_ROLE_KEY = "verification_role"
TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY = "verification_baseline_dataset_id"
TWIN_ROOT_BASELINE_CANDIDATE_ROLE = "baseline_candidate"
TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE = "verification_candidate"
TWIN_ROOT_VERIFICATION_SCOPE_VERSION = "provider-directory-twin-root-acquisition-contract-v2"
TWIN_ROOT_ACQUISITION_METADATA_KEYS = (
    "provider_directory_supported_resources",
    "provider_directory_fully_enumerable_resources",
    "provider_directory_expected_nonempty_resources",
    "provider_directory_resource_page_count_caps",
    "provider_directory_page_count_caps",
    "provider_directory_resource_page_count_cap",
    LAST_UPDATED_PARTITION_METADATA_KEY,
    "provider_directory_acquisition_enabled",
    "provider_directory_coverage_mode",
)
SERVER_ISSUED_SUBSET_ACQUISITION_METADATA_KEYS = (
    "provider_directory_manual_only",
    "provider_directory_server_issued_subset_resources",
    CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD,
    CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD,
    CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_START_URLS_FIELD,
)
ARTIFACT_SOURCE_CONTRACT_METADATA_KEYS = (
    "provider_directory_supported_resources",
    "provider_directory_fully_enumerable_resources",
    "provider_directory_resource_page_count_caps",
    LAST_UPDATED_PARTITION_METADATA_KEY,
    "provider_directory_acquisition_enabled",
    "provider_directory_coverage_mode",
)
SERVER_ISSUED_SUBSET_ARTIFACT_METADATA_KEYS = (
    "provider_directory_manual_only",
    "provider_directory_server_issued_subset_resources",
    CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD,
    CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD,
    CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_START_URLS_FIELD,
)
IMMUTABLE_ENDPOINT_DATASET_STATUSES = (
    ENDPOINT_DATASET_ACQUISITION_ABANDONED,
    ENDPOINT_DATASET_ACQUISITION_RETIRED,
    ENDPOINT_DATASET_VALIDATED,
    ENDPOINT_DATASET_PUBLISHED,
    ENDPOINT_DATASET_SUPERSEDED,
    ENDPOINT_DATASET_VERIFICATION_BASELINE,
    ENDPOINT_DATASET_VERIFICATION_MISMATCH,
)
FHIR_CONTINUATION_QUERY_NAMES = source_selection.FHIR_CONTINUATION_QUERY_NAMES


@dataclass(frozen=True)
class FHIRAcquisitionContext:
    self_url: str | None = None
    fetch_url: str | None = None
    fetch_mode: str | None = None
    semantic_projection_as_of: datetime.date | None = None

    def __post_init__(self) -> None:
        if self.fetch_mode is not None and self.fetch_mode not in FHIR_FETCH_MODES:
            raise ValueError(f"unsupported FHIR fetch mode: {self.fetch_mode}")
        if self.semantic_projection_as_of is not None and not isinstance(
            self.semantic_projection_as_of,
            datetime.date,
        ):
            raise ValueError("provider_directory_semantic_projection_as_of_invalid")


@dataclass(frozen=True)
class _ResourceImportCancellation:
    context: dict[str, Any] | None
    task: dict[str, Any] | None

    async def check(self) -> None:
        """Raise before an irreversible acquisition lifecycle transition."""
        await _raise_if_resource_import_cancelled(self.context, self.task)


@dataclass
class _PractitionerRoleReverseLookupState:
    """Shared counters and streaming output for concurrent role lookup workers."""

    result_model: type
    retained_resource_rows: list[dict[str, Any]]
    streamed_rows: _StreamedResourceRowBuffer
    retain_rows: bool
    page_limit: int
    seen_role_ids: set[str] | None = None
    seed_count: int = 0
    fetched_count: int = 0
    page_count: int = 0
    reverse_error_count: int = 0
    error_message: str | None = None
    is_hard_page_limit_reached: bool = False
    is_deadline_reached: bool = False
    has_next_url_remaining: bool = False
    completed_seed_rows: list[dict[str, Any]] = field(default_factory=list)
    state_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    writer_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    checkpoint_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def add_seed(self) -> None:
        """Count a queued reverse lookup seed."""
        async with self.state_lock:
            self.seed_count += 1

    async def mark_deadline_reached(self) -> None:
        """Record that unfinished reverse lookup work remains after deadline."""
        async with self.state_lock:
            self.is_deadline_reached = True
            self.has_next_url_remaining = True

    async def record_reverse_lookup_error(self, current_error: str) -> None:
        """Record the latest reverse lookup error with a running count."""
        async with self.state_lock:
            self.reverse_error_count += 1
            self.error_message = f"reverse_lookup_errors_{self.reverse_error_count}_last_{current_error}"

    async def add_completed_seed(
        self,
        request: _PractitionerRoleReverseLookupRequest,
        seed_resource_type: str,
        seed_resource_id: str,
    ) -> None:
        """Persist finished reverse lookup seeds in bounded batches for resumption."""
        if not request.options.resume_completed_seeds:
            return
        checkpoint_rows: list[dict[str, Any]] = []
        async with self.checkpoint_lock:
            self.completed_seed_rows.append(
                _reverse_lookup_checkpoint_row(
                    request.source,
                    seed_resource_type,
                    seed_resource_id,
                    request.options.run_id,
                )
            )
            if len(self.completed_seed_rows) >= _reverse_lookup_checkpoint_flush_rows():
                checkpoint_rows = list(self.completed_seed_rows)
                self.completed_seed_rows.clear()
        if checkpoint_rows:
            await _upsert_rows(ProviderDirectoryReverseLookupCheckpoint, checkpoint_rows)

    async def flush_completed_seed_rows(self) -> None:
        """Write checkpoints that did not fill a full streaming batch."""
        async with self.checkpoint_lock:
            checkpoint_rows = list(self.completed_seed_rows)
            self.completed_seed_rows.clear()
        if checkpoint_rows:
            await _upsert_rows(ProviderDirectoryReverseLookupCheckpoint, checkpoint_rows)

    async def has_reached_page_limit(self) -> bool:
        """Return whether the shared reverse lookup page limit has been reached."""
        async with self.state_lock:
            return self.is_hard_page_limit_reached

    async def add_practitioner_role_page(self, resource_rows: list[dict[str, Any]]) -> None:
        """Add parsed PractitionerRole rows and update shared page counters."""
        accepted_rows: list[dict[str, Any]] = []
        async with self.state_lock:
            self.page_count += 1
            if self.page_limit > 0 and self.page_count >= self.page_limit:
                self.is_hard_page_limit_reached = True
                self.has_next_url_remaining = True
            for row in resource_rows:
                role_id = _clean_text(row.get("resource_id"))
                if not role_id:
                    continue
                if self.seen_role_ids is not None and role_id in self.seen_role_ids:
                    continue
                if self.seen_role_ids is not None:
                    self.seen_role_ids.add(role_id)
                if self.retain_rows:
                    self.retained_resource_rows.append(row)
                self.fetched_count += 1
                accepted_rows.append(row)
        if not accepted_rows:
            return
        async with self.writer_lock:
            for row in accepted_rows:
                await self.streamed_rows.add(row)

    async def produce_seed_rows(
        self,
        request: _PractitionerRoleReverseLookupRequest,
        seed_queue: asyncio.Queue[tuple[str, str, str] | None],
        worker_count: int,
    ) -> None:
        """Queue Practitioner/Organization/Location seeds for reverse lookup workers."""
        try:
            async for seed in _iter_scan_practitioner_role_seed_rows(
                request.rows_by_resource,
                request.options,
            ):
                if request.options.cancel_ctx is not None:
                    await _raise_if_resource_import_cancelled(
                        request.options.cancel_ctx,
                        request.options.cancel_task,
                    )
                if _is_lookup_deadline_elapsed(request.deadline_at):
                    await self.mark_deadline_reached()
                    break
                await self.add_seed()
                await seed_queue.put(seed)
        finally:
            for _unused_worker_index in range(worker_count):
                await seed_queue.put(None)

    async def fetch_seed_rows(
        self,
        request: _PractitionerRoleReverseLookupRequest,
        seed_queue: asyncio.Queue[tuple[str, str, str] | None],
    ) -> None:
        """Consume queued seeds and fetch matching PractitionerRole pages."""
        while True:
            seed = await seed_queue.get()
            try:
                if seed is None:
                    return
                await self.fetch_seed_pages(request, seed)
            finally:
                seed_queue.task_done()

    async def fetch_seed_pages(
        self,
        request: _PractitionerRoleReverseLookupRequest,
        seed: tuple[str, str, str],
    ) -> None:
        """Fetch all PractitionerRole pages for one reverse lookup seed."""
        search_param, seed_resource_type, seed_resource_id = seed
        next_lookup_url = _scan_practitioner_role_reverse_lookup_url(
            request.source,
            search_param,
            seed_resource_type,
            seed_resource_id,
            page_count=request.options.page_count,
        )
        while next_lookup_url:
            if request.options.cancel_ctx is not None:
                await _raise_if_resource_import_cancelled(
                    request.options.cancel_ctx,
                    request.options.cancel_task,
                )
            if _is_lookup_deadline_elapsed(request.deadline_at):
                await self.mark_deadline_reached()
                return
            if await self.has_reached_page_limit():
                return
            status_code, bundle_payload, error, _elapsed = await _fetch_source_json(
                request.source,
                next_lookup_url,
                timeout=request.resource_timeout,
            )
            if status_code != 200 or error:
                await self.record_reverse_lookup_error(error or f"http_{status_code}")
                return
            if not bundle_payload or bundle_payload.get("resourceType") != "Bundle":
                await self.record_reverse_lookup_error("non_bundle_payload")
                return
            resource_rows = _parse_practitioner_role_reverse_lookup_rows(
                request.source["source_id"],
                bundle_payload,
                request.options.run_id,
                fetch_url=next_lookup_url,
            )
            await self.add_practitioner_role_page(resource_rows)
            next_link = _next_link(bundle_payload)
            try:
                next_lookup_url = _resolved_fhir_next_url(
                    request.source,
                    next_lookup_url,
                    next_link,
                )
            except ValueError as exc:
                await self.record_reverse_lookup_error(str(exc))
                return
            if await self.has_reached_page_limit():
                return
        await self.add_completed_seed(request, seed_resource_type, seed_resource_id)


def _schema() -> str:
    return os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"


def _reverse_lookup_checkpoint_flush_rows() -> int:
    return max(1, DEFAULT_REVERSE_LOOKUP_CHECKPOINT_FLUSH_ROWS)


def _partition_checkpoint_owner_run_id(
    source_record: dict[str, Any],
    run_id: str | None,
) -> str | None:
    return _clean_text(source_record.get("_partition_checkpoint_owner_run_id")) or _clean_text(run_id)


def _reverse_lookup_checkpoint_row(
    source: dict[str, Any],
    seed_resource_type: str,
    seed_resource_id: str,
    run_id: str | None,
) -> dict[str, Any]:
    canonical_api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if not canonical_api_base:
        raise ValueError("reverse lookup checkpoint requires a canonical API base")
    now = _now()
    return {
        "canonical_api_base": canonical_api_base,
        "seed_resource_type": seed_resource_type,
        "seed_resource_id": seed_resource_id,
        "last_completed_run_id": _partition_checkpoint_owner_run_id(source, run_id),
        "completed_at": now,
        "updated_at": now,
    }


def _reverse_lookup_checkpoint_exclusion_sql(
    options: ScanPractitionerRoleFetchOptions,
    resource_id_expr: str,
) -> str:
    """Exclude seeds already completed for the same canonical public endpoint."""
    canonical_api_base = _canonical_base(
        (options.source or {}).get("canonical_api_base") or (options.source or {}).get("api_base")
    )
    checkpoint_owner_run_id = _partition_checkpoint_owner_run_id(
        options.source or {},
        options.run_id,
    )
    if not options.resume_completed_seeds or not canonical_api_base or not checkpoint_owner_run_id:
        return ""
    checkpoint_ref = _qt(_schema(), ProviderDirectoryReverseLookupCheckpoint.__tablename__)
    return f"""
                   AND NOT EXISTS (
                       SELECT 1
                         FROM {checkpoint_ref} AS checkpoint
                        WHERE checkpoint.canonical_api_base = :checkpoint_canonical_api_base
                          AND checkpoint.last_completed_run_id = :checkpoint_owner_run_id
                          AND checkpoint.seed_resource_type = :resource_type
                          AND checkpoint.seed_resource_id = {resource_id_expr}
                   )
            """


async def _clear_reverse_lookup_checkpoints(
    source_record: dict[str, Any],
    *,
    seed_resource_type: str | None = None,
    run_id: str | None = None,
) -> int:
    """Start the next completed scan fresh after every seed finished once."""
    canonical_api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if not canonical_api_base:
        return 0
    seed_type_filter = "AND seed_resource_type = :seed_resource_type" if seed_resource_type else ""
    checkpoint_owner_run_id = _partition_checkpoint_owner_run_id(
        source_record,
        run_id,
    )
    owner_filter = "AND last_completed_run_id = :checkpoint_owner_run_id" if checkpoint_owner_run_id else ""
    query_params_by_name = {"canonical_api_base": canonical_api_base}
    if seed_resource_type:
        query_params_by_name["seed_resource_type"] = seed_resource_type
    if checkpoint_owner_run_id:
        query_params_by_name["checkpoint_owner_run_id"] = checkpoint_owner_run_id
    deleted_count = await db.status(
        f"""
        DELETE FROM {_qt(_schema(), ProviderDirectoryReverseLookupCheckpoint.__tablename__)}
         WHERE canonical_api_base = :canonical_api_base
           {seed_type_filter}
           {owner_filter};
        """,
        **query_params_by_name,
    )
    return int(deleted_count or 0)


def _reverse_lookup_checkpoint_source_ids(
    options: ScanPractitionerRoleFetchOptions,
) -> list[str]:
    return list(options.seed_source_ids or options.existing_seed_source_ids or ())


def _reverse_lookup_checkpoint_role_match_sql(
    role_alias: str,
    checkpoint_alias: str,
) -> str:
    practitioner_match = _sql_ref_matches_resource(
        f"{role_alias}.practitioner_ref",
        "Practitioner",
        f"{checkpoint_alias}.seed_resource_id",
    )
    organization_match = _sql_ref_matches_resource(
        f"{role_alias}.organization_ref",
        "Organization",
        f"{checkpoint_alias}.seed_resource_id",
    )
    location_match = _sql_ref_matches_resource(
        "location_ref.value",
        "Location",
        f"{checkpoint_alias}.seed_resource_id",
    )
    return f"""
        (
            ({checkpoint_alias}.seed_resource_type = 'Practitioner' AND {practitioner_match})
         OR ({checkpoint_alias}.seed_resource_type = 'Organization' AND {organization_match})
         OR (
                {checkpoint_alias}.seed_resource_type = 'Location'
            AND EXISTS (
                SELECT 1
                  FROM jsonb_array_elements_text(
                           COALESCE({role_alias}.location_refs::jsonb, '[]'::jsonb)
                       ) AS location_ref(value)
                 WHERE {location_match}
            )
         )
        )
    """


async def _mark_checkpointed_reverse_lookup_roles_seen(
    options: ScanPractitionerRoleFetchOptions,
) -> int:
    """Keep earlier reverse-lookup rows visible to stale cleanup during resumption."""
    if not options.resume_completed_seeds or not options.run_id:
        return 0
    source_ids = _reverse_lookup_checkpoint_source_ids(options)
    canonical_api_base = _canonical_base(
        (options.source or {}).get("canonical_api_base") or (options.source or {}).get("api_base")
    )
    checkpoint_owner_run_id = _partition_checkpoint_owner_run_id(
        options.source or {},
        options.run_id,
    )
    if not source_ids or not canonical_api_base or not checkpoint_owner_run_id:
        return 0
    role_ref = _qt(_schema(), ProviderDirectoryPractitionerRole.__tablename__)
    checkpoint_ref = _qt(_schema(), ProviderDirectoryReverseLookupCheckpoint.__tablename__)
    seen_ref = _qt(_schema(), options.seen_table or PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE)
    role_match_sql = _reverse_lookup_checkpoint_role_match_sql("role", "checkpoint")
    run_filter = "" if options.seen_table else "ON CONFLICT (run_id, resource_type, source_id, resource_id) DO NOTHING"
    await db.status(
        f"""
        UPDATE {role_ref} AS role
           SET last_seen_run_id = :run_id,
               updated_at = now()
          FROM {checkpoint_ref} AS checkpoint
         WHERE role.source_id = ANY(CAST(:source_ids AS varchar[]))
           AND checkpoint.canonical_api_base = :canonical_api_base
           AND checkpoint.last_completed_run_id = :checkpoint_owner_run_id
           AND {role_match_sql};
        """,
        run_id=options.run_id,
        source_ids=source_ids,
        canonical_api_base=canonical_api_base,
        checkpoint_owner_run_id=checkpoint_owner_run_id,
    )
    return int(
        await db.status(
            f"""
            INSERT INTO {seen_ref} (run_id, resource_type, source_id, resource_id)
            SELECT DISTINCT :run_id,
                            'PractitionerRole',
                            role.source_id,
                            role.resource_id
              FROM {role_ref} AS role
              JOIN {checkpoint_ref} AS checkpoint
                ON checkpoint.canonical_api_base = :canonical_api_base
               AND checkpoint.last_completed_run_id = :checkpoint_owner_run_id
               AND {role_match_sql}
             WHERE role.source_id = ANY(CAST(:source_ids AS varchar[]))
            {run_filter};
            """,
            run_id=options.run_id,
            source_ids=source_ids,
            canonical_api_base=canonical_api_base,
            checkpoint_owner_run_id=checkpoint_owner_run_id,
        )
        or 0
    )


def _postal_checkpoint_seen_params(
    source_record: dict[str, Any],
    source_ids: list[str],
    run_id: str | None,
) -> dict[str, Any] | None:
    canonical_api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    checkpoint_owner_run_id = _partition_checkpoint_owner_run_id(
        source_record,
        run_id,
    )
    if not run_id or not source_ids or not canonical_api_base or not checkpoint_owner_run_id:
        return None
    return {
        "run_id": run_id,
        "source_ids": source_ids,
        "canonical_api_base": canonical_api_base,
        "checkpoint_owner_run_id": checkpoint_owner_run_id,
        "checkpoint_type": _uhc_role_postal_checkpoint_type(source_record),
    }


async def _mark_postal_checkpointed_roles_seen(
    source_record: dict[str, Any],
    source_ids: list[str],
    run_id: str | None,
    seen_table: str | None,
) -> int:
    """Preserve prior ZIP-partition rows during a resumed stale-cleanup run."""
    query_params_by_name = _postal_checkpoint_seen_params(
        source_record,
        source_ids,
        run_id,
    )
    if query_params_by_name is None:
        return 0
    role_ref = _qt(_schema(), ProviderDirectoryPractitionerRole.__tablename__)
    checkpoint_ref = _qt(_schema(), ProviderDirectoryReverseLookupCheckpoint.__tablename__)
    seen_ref = _qt(_schema(), seen_table or PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE)
    checkpoint_exists_sql = f"""
        EXISTS (
            SELECT 1
              FROM {checkpoint_ref} AS checkpoint
             WHERE checkpoint.canonical_api_base = :canonical_api_base
               AND checkpoint.last_completed_run_id = :checkpoint_owner_run_id
               AND checkpoint.seed_resource_type = :checkpoint_type
        )
    """
    run_conflict_sql = "" if seen_table else "ON CONFLICT (run_id, resource_type, source_id, resource_id) DO NOTHING"
    await db.status(
        f"""
        UPDATE {role_ref} AS role
           SET last_seen_run_id = :run_id,
               updated_at = now()
         WHERE role.source_id = ANY(CAST(:source_ids AS varchar[]))
           AND {checkpoint_exists_sql};
        """,
        **query_params_by_name,
    )
    return int(
        await db.status(
            f"""
            INSERT INTO {seen_ref} (run_id, resource_type, source_id, resource_id)
            SELECT :run_id, 'PractitionerRole', role.source_id, role.resource_id
              FROM {role_ref} AS role
             WHERE role.source_id = ANY(CAST(:source_ids AS varchar[]))
               AND {checkpoint_exists_sql}
            {run_conflict_sql};
            """,
            **query_params_by_name,
        )
        or 0
    )


def _q(identifier: str) -> str:
    return '"' + str(identifier).replace('"', '""') + '"'


def _unscoped_qt(schema: str, table: str) -> str:
    """Return a qualified live relation without artifact scope routing."""
    return f"{_q(schema)}.{_q(table)}"


def _qt(schema: str, table: str) -> str:
    from process.provider_directory_source_storage_binding import source_relation_coordinates

    scoped_table = _PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.get().get(table, table)
    if not isinstance(scoped_table, str):
        return source_adapters.named_artifact_input_relation(sys.modules[__name__], table, scoped_table)
    return _unscoped_qt(*source_relation_coordinates(schema, table, scoped_table))


def _provider_directory_profile_target_coordinates(schema: str) -> dict[str, dict[str, str]]:
    """Resolve the existing logical Profile targets through normal source routing."""
    from process.provider_directory_source_storage_binding import source_relation_coordinates

    targets_by_role = {}
    overrides = _PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.get()
    for role, table in (
        ("evidence", profile_artifact.PROFILE_EVIDENCE_TABLE),
        ("profile", profile_artifact.PROFILE_TABLE),
    ):
        target_schema, name = source_relation_coordinates(schema, table, overrides.get(table, table))
        targets_by_role[role] = {"schema": target_schema, "name": name}
    return targets_by_role


def _provider_directory_index_elements_sql(model: Any, index: dict[str, Any]) -> str:
    elements: list[str] = []
    using = str(index.get("using") or "").strip().lower()
    table = getattr(model, "__table__", None)
    columns = getattr(table, "columns", {}) if table is not None else {}
    for raw_element in index.get("index_elements", ()) or ():
        element = str(raw_element)
        column = columns.get(element) if hasattr(columns, "get") else None
        column_type = getattr(column, "type", None)
        if (
            using == "gin"
            and column is not None
            and isinstance(column_type, SQLAlchemyJSON)
            and not isinstance(column_type, JSONB)
        ):
            elements.append(f"({_q(element)}::jsonb)")
        else:
            elements.append(element)
    return ", ".join(elements)


POSTGRES_IDENTIFIER_MAX_LENGTH = 63


def _bounded_identifier(name: str) -> str:
    """Return a deterministic PostgreSQL-safe identifier no longer than 63 bytes."""
    if len(name) <= POSTGRES_IDENTIFIER_MAX_LENGTH:
        return name
    digest = hashlib.sha1(name.encode("utf-8", errors="ignore")).hexdigest()[:8]
    trim_to = max(1, POSTGRES_IDENTIFIER_MAX_LENGTH - len(digest) - 1)
    return f"{name[:trim_to]}_{digest}"


def _sql_string_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _sql_ref_matches_resource(ref_expr: str, resource_type: str, resource_id_expr: str) -> str:
    return f"({_sql_reference_resource_id(ref_expr, resource_type)} = {resource_id_expr})"


def _sql_reference_resource_id(ref_expr: str, resource_type: str) -> str:
    return profile_artifact.fhir_reference_resource_id_sql(ref_expr, resource_type)


def _now() -> datetime.datetime:
    return datetime.datetime.utcnow()


def _normalize_import_id(raw: str | None) -> str:
    raw = raw or os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE")
    if raw:
        cleaned = "".join(ch for ch in str(raw) if ch.isalnum())
        if cleaned:
            return cleaned[:32]
    return _now().strftime("%Y%m%d%H%M%S")


def _clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _normalize_state_code(value: Any) -> str | None:
    text = _clean_text(value)
    if not text:
        return None
    upper = text.upper()
    if re.fullmatch(r"[A-Z]{2}", upper):
        return upper
    if re.fullmatch(r"\d{1,2}", upper):
        return US_STATE_FIPS_TO_ABBR.get(upper.zfill(2))
    return None


def _normalize_state_name(value: Any) -> str | None:
    text = _clean_text(value)
    if not text:
        return None
    if re.fullmatch(r"\d{1,2}", text):
        return _normalize_state_code(text)
    return text


def _normalize_country_code(value: Any) -> str | None:
    text = _clean_text(value)
    if not text:
        return None
    token = re.sub(r"[^A-Za-z0-9]+", "", text).upper()
    if token in {"US", "USA", "UNITEDSTATES", "UNITEDSTATESOFAMERICA", "840", "001"}:
        return "US"
    if re.fullmatch(r"[A-Z]{2}", token):
        return token
    return text.upper()


def _format_coordinate(value: float) -> str:
    return f"{value:.8f}".rstrip("0").rstrip(".")


def _is_plausible_us_coordinate_pair(latitude: float, longitude: float) -> bool:
    return (
        (24 <= latitude <= 50 and -125 <= longitude <= -66)
        or (51 <= latitude <= 72 and -180 <= longitude <= -129)
        or (18 <= latitude <= 23 and -161 <= longitude <= -154)
        or (17 <= latitude <= 19 and -68 <= longitude <= -64)
        or (13 <= latitude <= 16 and 144 <= longitude <= 146)
        or (-15 <= latitude <= -10 and -171 <= longitude <= -168)
    )


def _is_usable_coordinate_pair(latitude: float, longitude: float, country_code: str | None) -> bool:
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        return False
    if abs(latitude) < 0.0000001 and abs(longitude) < 0.0000001:
        return False
    if not country_code or country_code == "US":
        return _is_plausible_us_coordinate_pair(latitude, longitude)
    return True


def _parse_coordinate_number(value: Any) -> float | None:
    text = _clean_text(value)
    if not text:
        return None
    try:
        parsed = float(text)
    except TypeError, ValueError:
        return None
    if not math.isfinite(parsed):
        return None
    return parsed


def _normalize_fhir_position(
    position: dict[str, Any],
    *,
    country_code: str | None,
) -> tuple[str | None, str | None]:
    latitude = _parse_coordinate_number(position.get("latitude"))
    longitude = _parse_coordinate_number(position.get("longitude"))
    if latitude is None or longitude is None:
        return None, None

    candidates = [(latitude, longitude)]
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        candidates.extend((latitude / divisor, longitude / divisor) for divisor in (1_000_000, 10_000_000))

    for candidate_latitude, candidate_longitude in candidates:
        if _is_usable_coordinate_pair(candidate_latitude, candidate_longitude, country_code):
            return _format_coordinate(candidate_latitude), _format_coordinate(candidate_longitude)
    return None, None


def _state_fips_restore_sql(value_sql: str) -> str:
    cases = "\n".join(
        f"                    WHEN '{fips}' THEN '{abbr}'" for fips, abbr in sorted(US_STATE_FIPS_TO_ABBR.items())
    )
    cleaned = f"NULLIF(BTRIM(({value_sql})::varchar), '')"
    return f"""
        CASE
            WHEN {cleaned} ~ '^[0-9]{{1,2}}$' THEN
                CASE LPAD({cleaned}, 2, '0')
{cases}
                    ELSE NULL
                END
            ELSE {value_sql}
        END
    """


def _country_restore_sql(value_sql: str) -> str:
    cleaned = f"NULLIF(BTRIM(({value_sql})::varchar), '')"
    token = f"UPPER(REGEXP_REPLACE(COALESCE(({value_sql})::varchar, ''), '[^A-Za-z0-9]+', '', 'g'))"
    return f"""
        CASE
            WHEN {cleaned} IS NULL THEN NULL::varchar
            WHEN {token} IN ('US', 'USA', 'UNITEDSTATES', 'UNITEDSTATESOFAMERICA', '840', '001') THEN 'US'
            ELSE UPPER({cleaned})
        END
    """


def _country_restore_default_us_sql(value_sql: str) -> str:
    return f"COALESCE(NULLIF(({_country_restore_sql(value_sql)}), ''), 'US')"


def _bool_from_seed(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y"}:
        return True
    if text in {"0", "false", "no", "n"}:
        return False
    return None


def _canonical_base(api_base: str | None) -> str | None:
    text = _clean_text(api_base)
    if not text or text.upper() == "N/A":
        return None
    parsed = urllib.parse.urlsplit(text)
    if not parsed.scheme or not parsed.netloc:
        return text.rstrip("/")
    path = parsed.path.rstrip("/")
    return urllib.parse.urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), path, "", ""))


FHIR_URL_IDENTITY_MAX_LENGTH = 2048
FHIR_URL_IDENTITY_INPUT_MAX_LENGTH = 65536
FHIR_SENSITIVE_PATH_KEYS = frozenset(
    {
        "access-token",
        "access_token",
        "api-key",
        "api_key",
        "apikey",
        "authorization",
        "client-secret",
        "client_secret",
        "credential",
        "key",
        "password",
        "secret",
        "subscription-key",
        "subscription_key",
        "token",
    }
)


def _sanitized_fhir_url_path(path: str) -> str:
    """Remove matrix parameters and named credential path segments."""

    sanitized_segments: list[str] = []
    should_skip_credential_value = False
    for raw_segment in path.split("/"):
        segment = raw_segment.split(";", 1)[0]
        if should_skip_credential_value:
            should_skip_credential_value = False
            continue
        decoded = urllib.parse.unquote(segment).strip().lower()
        key, separator, _value = decoded.partition("=")
        if key in FHIR_SENSITIVE_PATH_KEYS:
            should_skip_credential_value = not separator
            continue
        sanitized_segments.append(segment)
    return "/".join(sanitized_segments)


def _sanitized_fhir_url_identity(url: str | None) -> str | None:
    """Return a persistence-safe URL identity without credentials or query values."""

    text = _clean_text(url)
    if not text or len(text) > FHIR_URL_IDENTITY_INPUT_MAX_LENGTH:
        return None
    try:
        parsed = urllib.parse.urlsplit(text)
        port = parsed.port
    except ValueError:
        return None
    sanitized_path = _sanitized_fhir_url_path(parsed.path)
    if parsed.scheme and not parsed.hostname:
        sanitized = urllib.parse.urlunsplit((parsed.scheme.lower(), "", sanitized_path, "", ""))
        return _profile_text(sanitized, max_length=FHIR_URL_IDENTITY_MAX_LENGTH)
    if not parsed.scheme or not parsed.hostname:
        return _profile_text(
            sanitized_path,
            max_length=FHIR_URL_IDENTITY_MAX_LENGTH,
        )
    hostname = parsed.hostname.lower()
    if ":" in hostname and not hostname.startswith("["):
        hostname = f"[{hostname}]"
    netloc = f"{hostname}:{port}" if port is not None else hostname
    sanitized = urllib.parse.urlunsplit((parsed.scheme.lower(), netloc, sanitized_path, "", ""))
    return _profile_text(sanitized, max_length=FHIR_URL_IDENTITY_MAX_LENGTH)


def _sanitized_fhir_meta_codings(value: Any) -> list[dict[str, Any]]:
    """Keep a bounded, replay-safe projection of FHIR Meta codings."""

    coding_values = [value] if isinstance(value, dict) else value
    if not isinstance(coding_values, list):
        return []
    codings: list[dict[str, Any]] = []
    for coding in coding_values[:32]:
        if not isinstance(coding, dict):
            continue
        coding_by_field = {
            "system": _sanitized_fhir_url_identity(coding.get("system")),
            "version": _profile_text(coding.get("version"), max_length=256),
            "code": _profile_text(coding.get("code"), max_length=256),
            "display": _profile_text(coding.get("display")),
            "userSelected": (coding.get("userSelected") if isinstance(coding.get("userSelected"), bool) else None),
        }
        cleaned_coding_by_field = {
            key: field_value for key, field_value in coding_by_field.items() if field_value is not None
        }
        if cleaned_coding_by_field:
            codings.append(cleaned_coding_by_field)
    return codings


def _sanitized_fhir_meta(value: Any) -> dict[str, Any] | None:
    """Return the reviewed subset of FHIR Meta without replayable URLs."""

    if not isinstance(value, dict):
        return None
    profile_values = value.get("profile")
    if isinstance(profile_values, str):
        profile_values = [profile_values]
    profiles = []
    if isinstance(profile_values, list):
        for profile in profile_values[:32]:
            sanitized = _sanitized_fhir_url_identity(profile)
            if sanitized:
                profiles.append(sanitized)
    meta_by_field = {
        "versionId": _profile_text(value.get("versionId"), max_length=256),
        "lastUpdated": _profile_text(value.get("lastUpdated"), max_length=64),
        "source": _sanitized_fhir_url_identity(value.get("source")),
        "profile": profiles or None,
        "security": _sanitized_fhir_meta_codings(value.get("security")) or None,
        "tag": _sanitized_fhir_meta_codings(value.get("tag")) or None,
    }
    cleaned_meta_by_field = {key: field_value for key, field_value in meta_by_field.items() if field_value is not None}
    return cleaned_meta_by_field or None


def _fhir_acquisition_fields(
    resource: dict[str, Any],
    acquisition: FHIRAcquisitionContext | None,
) -> dict[str, Any]:
    return {
        "fhir_meta": _sanitized_fhir_meta(resource.get("meta")),
        "fhir_self_url": _sanitized_fhir_url_identity(acquisition.self_url if acquisition else None),
        "fhir_fetch_url": _sanitized_fhir_url_identity(acquisition.fetch_url if acquisition else None),
        "fhir_fetch_mode": acquisition.fetch_mode if acquisition else None,
    }


def _parent_base_url(api_base: str) -> str | None:
    parsed = urllib.parse.urlsplit(api_base)
    if not parsed.scheme or not parsed.netloc:
        return None
    path = parsed.path.rstrip("/")
    if not path or path == "/":
        return None
    parent = path.rsplit("/", 1)[0] or ""
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parent.rstrip("/"), "", ""))


def _resource_or_metadata_parent_base(api_base: str | None) -> str | None:
    canonical = _canonical_base(api_base)
    if not canonical:
        return None
    parsed = urllib.parse.urlsplit(canonical)
    if not parsed.scheme or not parsed.netloc:
        return None
    segments = [segment for segment in parsed.path.strip("/").split("/") if segment]
    last_segment = segments[-1].lower() if segments else ""
    if (
        last_segment == "metadata"
        or last_segment in FHIR_RESOURCE_PATH_SEGMENTS
        or last_segment in FHIR_RESOURCE_TEMPLATE_PATH_SEGMENTS
    ):
        return _parent_base_url(canonical)
    return None


def _rebased_derived_endpoint_fields(
    row: dict[str, Any],
    endpoint_overrides: dict[str, Any],
    previous_api_base: str,
    normalized_api_base: str,
) -> dict[str, Any]:
    rebased_fields_by_name = dict(endpoint_overrides)
    normalized_fields_by_name = _source_override_endpoint_fields(normalized_api_base)
    previous_base = _canonical_base(previous_api_base)
    for endpoint_field, normalized_endpoint in normalized_fields_by_name.items():
        current_endpoint = (
            rebased_fields_by_name.get(endpoint_field)
            if endpoint_field in rebased_fields_by_name
            else row.get(endpoint_field)
        )
        canonical_endpoint = _canonical_base(current_endpoint)
        is_derived_from_previous = bool(
            previous_base
            and canonical_endpoint
            and (canonical_endpoint == previous_base or canonical_endpoint.startswith(previous_base.rstrip("/") + "/"))
        )
        if not canonical_endpoint or is_derived_from_previous:
            rebased_fields_by_name[endpoint_field] = normalized_endpoint
    return rebased_fields_by_name


def _append_unique(values: list[str], value: str | None) -> None:
    if value and value not in values:
        values.append(value)


def _candidate_base_urls(source_record: dict[str, Any]) -> list[str]:
    candidates: list[str] = []

    def add(raw_url: str | None) -> None:
        """Add one normalized candidate base URL without duplicates."""
        api_base = _canonical_base(raw_url)
        if not api_base:
            return
        parsed = urllib.parse.urlsplit(api_base)
        if not parsed.scheme or not parsed.netloc:
            return
        _append_unique(candidates, api_base)
        segments = [segment for segment in parsed.path.strip("/").split("/") if segment]
        last_segment = segments[-1].lower() if segments else ""
        if last_segment == "metadata":
            _append_unique(candidates, _parent_base_url(api_base))
            return
        if (
            last_segment in FHIR_RESOURCE_PATH_SEGMENTS
            or last_segment in FHIR_RESOURCE_TEMPLATE_PATH_SEGMENTS
            or last_segment in FHIR_BASE_TRAILING_PATH_SEGMENTS
        ):
            _append_unique(candidates, _parent_base_url(api_base))

    add(source_record.get("api_base"))
    for field_name in (
        "endpoint_insurance_plan",
        "endpoint_practitioner",
        "endpoint_practitioner_role",
        "endpoint_organization",
        "endpoint_organization_affiliation",
        "endpoint_location",
        "endpoint_healthcare_service",
        "endpoint_network",
        "endpoint_endpoint",
    ):
        add(source_record.get(field_name))
    return candidates


def _candidate_metadata_urls(
    source_record: dict[str, Any],
) -> list[tuple[str, str]]:
    if _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == humana.API_BASE:
        return [(humana.API_BASE, HUMANA_PROVIDER_DIRECTORY_METADATA_URL)]
    census_contract = current_version_census_contract(source_record)
    if census_contract is not None:
        api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
        if api_base is None:
            return []
        return [
            (api_base, f"{api_base}/metadata?_format=json"),
            (api_base, f"{api_base}/metadata"),
        ]
    metadata_url_pairs: list[tuple[str, str]] = []
    seen_metadata_urls: set[str] = set()
    metadata = _source_metadata(source_record)
    for explicit_url in (
        metadata.get("provider_directory_confirmed_metadata_url"),
        metadata.get("metadata_url"),
    ):
        metadata_url = _clean_text(explicit_url)
        if not metadata_url or metadata_url in seen_metadata_urls:
            continue
        metadata_base = _provider_directory_base_from_metadata_url(metadata_url)
        api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
        candidate_base = _canonical_base(metadata_base or api_base)
        if not candidate_base:
            continue
        metadata_url_pairs.append((candidate_base, metadata_url))
        seen_metadata_urls.add(metadata_url)
    for api_base in _candidate_base_urls(source_record):
        for candidate_url in (
            f"{api_base}/metadata?_format=json",
            f"{api_base}/metadata",
        ):
            if candidate_url in seen_metadata_urls:
                continue
            metadata_url_pairs.append((api_base, candidate_url))
            seen_metadata_urls.add(candidate_url)
    return metadata_url_pairs


def _is_placeholder_url(value: str | None) -> bool:
    text = (value or "").strip()
    if not text or text.upper() in {"N/A", "NA", "NONE", "NULL", "UNCONFIRMED", "TBD"}:
        return True
    lowered = text.lower()
    return (
        "may need query parameter" in lowered
        or "http 400" in lowered
        or "http 404" in lowered
        or "not a direct endpoint" in lowered
        or "unreachable" in lowered
    )


def _max_page_count() -> int:
    return max(1, DEFAULT_MAX_PAGE_COUNT)


def _bounded_page_count(page_count: int) -> int:
    return max(1, min(int(page_count or 1), _max_page_count()))


def _positive_int(value: Any) -> int | None:
    try:
        number = int(value)
    except TypeError, ValueError:
        return None
    return number if number > 0 else None


def _metadata_resource_page_count_cap(source: dict[str, Any], resource_type: str) -> int | None:
    metadata = _source_metadata(source)
    raw_caps = metadata.get("provider_directory_resource_page_count_caps") or metadata.get(
        "provider_directory_page_count_caps"
    )
    if isinstance(raw_caps, dict):
        for key in (resource_type, resource_type.lower()):
            if key in raw_caps and (cap := _positive_int(raw_caps.get(key))):
                return cap
    raw_resource = metadata.get("provider_directory_resource_page_count_cap")
    if isinstance(raw_resource, dict):
        for key in (resource_type, resource_type.lower()):
            if key in raw_resource and (cap := _positive_int(raw_resource.get(key))):
                return cap
    return None


def _source_resource_page_count(source: dict[str, Any], resource_type: str, page_count: int) -> int:
    bounded_count = _bounded_page_count(page_count)
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    hard_cap = PROVIDER_DIRECTORY_RESOURCE_PAGE_COUNT_CAPS.get((api_base or "", resource_type))
    metadata_cap = _metadata_resource_page_count_cap(source, resource_type)
    if api_base == anthem.API_BASE and resource_type == "PractitionerRole" and metadata_cap == 500:
        metadata_cap = anthem.PAGE_COUNT_CAPS[resource_type]
    caps = [cap for cap in (hard_cap, metadata_cap) if cap]
    if not caps:
        return bounded_count
    return max(1, min(bounded_count, min(caps)))


def _source_full_refresh_page_count(
    source: dict[str, Any],
    page_count: int,
    per_resource_limit: int,
    page_limit: int,
) -> int:
    if per_resource_limit > 0 or page_limit > 0:
        return page_count
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    preferred_count = PREFERRED_FULL_REFRESH_PAGE_COUNT_BY_BASE.get(api_base or "")
    if _is_amerihealth_caritas_provider_api_base(api_base):
        preferred_count = 250
    if not preferred_count:
        return page_count
    return max(page_count, _bounded_page_count(preferred_count))


def _source_resource_timeout(source: dict[str, Any], resource_type: str, timeout: int) -> int:
    base_timeout = max(int(timeout or 0), 1)
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    min_timeout = SOURCE_RESOURCE_TIMEOUT_MIN_SECONDS.get((api_base or "", resource_type))
    if min_timeout is None:
        return base_timeout
    return max(base_timeout, min_timeout)


def _source_supported_resource_types(source: dict[str, Any]) -> set[str] | None:
    configured_resources = _source_metadata(source).get("provider_directory_supported_resources")
    if not isinstance(configured_resources, list):
        api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
        if api_base == MAINE_PROVIDER_DIRECTORY_BASE:
            return set(MAINE_SUPPORTED_RESOURCES)
        return None
    return {
        resource_type
        for resource_type in (_clean_text(value) for value in configured_resources)
        if resource_type in DEFAULT_RESOURCES
    }


def _source_fully_enumerable_resource_types(
    source: dict[str, Any],
) -> set[str] | None:
    configured_resources = _source_metadata(source).get("provider_directory_fully_enumerable_resources")
    if not isinstance(configured_resources, list):
        return None
    return {
        resource_type
        for resource_type in (_clean_text(value) for value in configured_resources)
        if resource_type in DEFAULT_RESOURCES
    }


def _source_coverage_mode(source: dict[str, Any]) -> str | None:
    return _clean_text(_source_metadata(source).get("provider_directory_coverage_mode"))


PROVIDER_DIRECTORY_PROBE_ONLY_BLOCKED_REASON = "coverage_mode_probe_only"


def _last_updated_partition_resource_configs(
    source: dict[str, Any],
) -> dict[str, Any]:
    raw_config = _source_metadata(source).get(LAST_UPDATED_PARTITION_METADATA_KEY)
    if not isinstance(raw_config, dict) or raw_config.get("enabled") is not True:
        return {}
    resources = raw_config.get("resources")
    return dict(resources) if isinstance(resources, dict) else {}


def _partition_end_value(
    configured_end: Any,
) -> tuple[datetime.datetime | None, str]:
    if configured_end == "resolved_now":
        return None, "resolved_now"
    return parse_utc_instant(configured_end), "fixed"


def _partition_ceiling_value(raw_ceiling: Any) -> int:
    if isinstance(raw_ceiling, bool) or not isinstance(raw_ceiling, int) or raw_ceiling <= 0:
        raise ValueError("ceiling_must_be_positive_integer")
    return raw_ceiling


def _partition_width_value(raw_seconds: Any) -> datetime.timedelta:
    if isinstance(raw_seconds, bool) or not isinstance(raw_seconds, (int, float)) or raw_seconds <= 0:
        raise ValueError("minimum_width_seconds_must_be_positive")
    return datetime.timedelta(seconds=raw_seconds)


def _partition_boundary_precision_value(raw_seconds: Any) -> datetime.timedelta:
    if raw_seconds is None:
        return datetime.timedelta(microseconds=1)
    return _partition_width_value(raw_seconds)


def _partition_page_count(raw_page_count: Any, ceiling: int) -> int:
    if (
        isinstance(raw_page_count, bool)
        or not isinstance(raw_page_count, int)
        or raw_page_count <= 0
        or raw_page_count > ceiling
    ):
        raise ValueError("page_count_must_be_positive_and_at_most_ceiling")
    return raw_page_count


def _partition_maximum_pages(
    raw_maximum_pages: Any,
    ceiling: int,
) -> int | None:
    if raw_maximum_pages is None:
        return None
    if (
        isinstance(raw_maximum_pages, bool)
        or not isinstance(raw_maximum_pages, int)
        or raw_maximum_pages <= 0
        or raw_maximum_pages > ceiling
    ):
        raise ValueError("maximum_pages_per_window_invalid")
    return raw_maximum_pages


def _partition_volatile_paths(raw_paths: Any) -> tuple[str, ...]:
    if not isinstance(raw_paths, list) or not all(isinstance(path, str) for path in raw_paths):
        raise ValueError("volatile_metadata_paths_must_be_string_list")
    return tuple(raw_paths)


def _build_partition_config(
    resource_settings: dict[str, Any],
) -> LastUpdatedPartitionConfig:
    partition_start = parse_utc_instant(resource_settings["start"])
    partition_end, end_mode = _partition_end_value(resource_settings["end"])
    ceiling = _partition_ceiling_value(resource_settings["ceiling"])
    minimum_width = _partition_width_value(resource_settings["minimum_width_seconds"])
    boundary_precision = _partition_boundary_precision_value(resource_settings.get("boundary_precision_seconds"))
    page_count = _partition_page_count(
        resource_settings.get("page_count", min(100, ceiling)),
        ceiling,
    )
    volatile_paths = _partition_volatile_paths(resource_settings.get("volatile_metadata_paths", []))
    maximum_pages = _partition_maximum_pages(
        resource_settings.get("maximum_pages_per_window"),
        ceiling,
    )
    if partition_end is not None and partition_start >= partition_end:
        raise ValueError("start_must_precede_end")
    partition_config = LastUpdatedPartitionConfig(
        start=partition_start,
        end=partition_end,
        end_mode=end_mode,
        ceiling=ceiling,
        minimum_width=minimum_width,
        boundary_precision=boundary_precision,
        page_count=page_count,
        volatile_metadata_paths=volatile_paths,
        maximum_pages_per_window=maximum_pages,
        versioned_search_limit=capped_partition.search_limit(resource_settings, ceiling),
        census_mode=leaf_census.mode(resource_settings),
    )
    validation_end = partition_end or (partition_start + minimum_width)
    PartitionPlan.create(
        partition_start,
        validation_end,
        ceiling=ceiling,
        minimum_width=minimum_width,
        volatile_metadata_paths=volatile_paths,
        boundary_precision=boundary_precision,
    )
    return partition_config


def _last_updated_partition_config(
    source_record: dict[str, Any],
    resource_type: str,
) -> tuple[LastUpdatedPartitionConfig | None, str | None]:
    resource_settings = _last_updated_partition_resource_configs(source_record).get(resource_type)
    if resource_settings is None:
        return None, "resource_not_opted_in"
    if not isinstance(resource_settings, dict):
        return None, "resource_config_not_object"
    try:
        partition_config = _build_partition_config(resource_settings)
    except (KeyError, TypeError, ValueError, PartitionPlanError) as exc:
        detail = str(exc) or type(exc).__name__
        return None, f"invalid_config:{detail}"
    return partition_config, None


def _has_partition_configs_for_resources(
    source_record: dict[str, Any],
    requested_resource_types: list[str] | tuple[str, ...] | None,
) -> bool:
    if not requested_resource_types:
        return False
    return all(
        _last_updated_partition_config(source_record, resource_type)[0] is not None
        for resource_type in requested_resource_types
    )


def _resource_acquisition_blocked_reason(
    source_record: dict[str, Any],
    requested_resource_types: list[str] | tuple[str, ...] | None = None,
) -> str | None:
    """Return the catalog safety reason that forbids generic resource import."""
    return source_selection.acquisition_blocked_reason(sys.modules[__name__], source_record, requested_resource_types)


def _assert_resource_acquisition_allowed(
    source: dict[str, Any],
    requested_resource_types: list[str] | tuple[str, ...] | None = None,
) -> None:
    blocked_reason = _resource_acquisition_blocked_reason(
        source,
        requested_resource_types,
    )
    if blocked_reason is None:
        return
    source_id = _clean_text(source.get("source_id")) or "unknown-source"
    raise RuntimeError(f"provider_directory_resource_acquisition_blocked:{source_id}:{blocked_reason}")


def _is_aetna_medicaid_targeted_source(source: dict[str, Any]) -> bool:
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    return api_base == AETNA_PROVIDER_DIRECTORY_BASE and _source_coverage_mode(source) == "targeted"


def _is_aetna_medicaid_targeted_search(search_url: str) -> bool:
    parsed_url = urllib.parse.urlsplit(search_url)
    query_names = {
        query_name.lower().split(":", 1)[0]
        for query_name, _query_value in urllib.parse.parse_qsl(
            parsed_url.query,
            keep_blank_values=True,
        )
    }
    has_npi = bool({"identifier", "npi"}.intersection(query_names))
    has_name = bool({"name", "family", "given"}.intersection(query_names))
    has_location = bool(
        {
            "location",
            "address",
            "address-city",
            "address-state",
            "address-postalcode",
        }.intersection(query_names)
    )
    return has_npi or (has_name and has_location)


def _aetna_medicaid_targeted_search_error(
    source: dict[str, Any],
    search_urls: list[str],
) -> str | None:
    if not _is_aetna_medicaid_targeted_source(source):
        return None
    if search_urls and all(_is_aetna_medicaid_targeted_search(search_url) for search_url in search_urls):
        return None
    return AETNA_MEDICAID_TARGETED_QUERY_REQUIRED_ERROR


def _url_with_count(url: str, page_count: int) -> str:
    parsed = urllib.parse.urlsplit(url)
    query_items = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    if not any(key == "_count" for key, _value in query_items):
        query_items.append(("_count", str(_bounded_page_count(page_count))))
    query = urllib.parse.urlencode(query_items, doseq=True)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, query, parsed.fragment))


def _source_pagination_start_url(source: dict[str, Any], url: str) -> str:
    return source_selection.pagination_start_url(sys.modules[__name__], source, url)


def _resource_start_url(source_record: dict[str, Any], resource_type: str, *, page_count: int) -> str | None:
    supported_resource_types = _source_supported_resource_types(source_record)
    if supported_resource_types is not None and resource_type not in supported_resource_types:
        return None
    api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    # This collection rejects _count.
    if api_base == INDEPENDENCE_PROVIDER_DIRECTORY_BASE and resource_type == "Endpoint":
        return f"{api_base}/Endpoint"
    resource_page_count = _source_resource_page_count(
        source_record,
        resource_type,
        page_count,
    )
    endpoint_field = RESOURCE_ENDPOINT_FIELDS.get(resource_type)
    endpoint = _clean_text(source_record.get(endpoint_field)) if endpoint_field else None
    if api_base == anthem.API_BASE:
        return anthem.start_url(
            resource_type, resource_page_count, endpoint if endpoint and not _is_placeholder_url(endpoint) else None
        )
    census_contract = current_version_census_contract(source_record)
    if census_contract is not None:
        if resource_type not in census_contract.resources:
            return None
        return census_contract.start_url(resource_type, resource_page_count)
    if endpoint and not _is_placeholder_url(endpoint):
        parsed = urllib.parse.urlsplit(endpoint)
        if parsed.scheme and parsed.netloc:
            return _source_pagination_start_url(
                source_record,
                _url_with_count(endpoint, resource_page_count),
            )
        if api_base:
            return _source_pagination_start_url(
                source_record,
                _url_with_count(
                    urllib.parse.urljoin(api_base.rstrip("/") + "/", endpoint),
                    resource_page_count,
                ),
            )
    if not api_base:
        return None
    return _source_pagination_start_url(
        source_record,
        _url_with_count(f"{api_base}/{resource_type}", resource_page_count),
    )


SCAN_SEARCH_ALPHABET = tuple("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
# Optum treats blank and comma-only searches as unfiltered and returns HTTP 500
# for apostrophes. Space, hyphen, and period work after a nonempty prefix.
UHC_NAME_ROOT_ALPHABET = tuple(string.ascii_uppercase + string.digits)
UHC_TEXT_SEARCH_ALPHABET = tuple(string.ascii_uppercase + string.digits + " -.")
UHC_POSTAL_ROOT_ALPHABET = tuple("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
UHC_ADAPTIVE_PARTITION_TOTAL_CAP = 10000
UHC_ADAPTIVE_PARTITION_DEFAULT_MAX_PREFIX_LENGTH = 4
UHC_ROLE_POSTAL_CHECKPOINT_TYPE = "PractitionerRolePostalPrefix"
UHC_PARTITION_CHECKPOINT_TYPE = "UHCPartition"
UHC_PLAN_GRAPH_STRATEGY_VERSION = "provider-directory-uhc-plan-graph-v1"
UHC_PLAN_GRAPH_FETCH_MODE = "plan_graph"
UHC_PLAN_GRAPH_INCOMPLETE_ERROR = "provider_directory_uhc_plan_graph_incomplete"
UHC_PLAN_GRAPH_RESOURCE_TYPES = frozenset(UHC_SUPPORTED_RESOURCES)


def _scan_partition_values(resource_type: str) -> tuple[tuple[str, str], ...]:
    if resource_type == "Practitioner":
        two_letter_prefixes = tuple(
            ("family", first + second) for first in SCAN_SEARCH_ALPHABET for second in SCAN_SEARCH_ALPHABET
        )
        exact_single_letters = tuple(("family:exact", letter) for letter in SCAN_SEARCH_ALPHABET)
        apostrophe_prefixes = tuple(("family", letter + "'") for letter in SCAN_SEARCH_ALPHABET)
        return two_letter_prefixes + exact_single_letters + apostrophe_prefixes
    if resource_type == "Organization":
        letter_prefixes = tuple(
            ("name", first + second) for first in SCAN_SEARCH_ALPHABET for second in SCAN_SEARCH_ALPHABET
        )
        numeric_prefixes = tuple(("name", digit) for digit in "0123456789")
        return letter_prefixes + numeric_prefixes
    if resource_type == "Location":
        return tuple(("name", value) for value in SCAN_SEARCH_ALPHABET)
    return ()


def _uhc_provider_directory_partition_values(resource_type: str) -> tuple[tuple[str, str], ...]:
    if resource_type == "Practitioner":
        return tuple(("family", prefix) for prefix in UHC_NAME_ROOT_ALPHABET)
    if resource_type == "Organization":
        return tuple(("name", prefix) for prefix in UHC_NAME_ROOT_ALPHABET)
    if postal_param := uhc_scan.POSTAL_SEARCH_PARAMS.get(resource_type):
        return tuple((postal_param, prefix) for prefix in UHC_POSTAL_ROOT_ALPHABET)
    return ()


def _url_with_query_item(url: str, key: str, value: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    query_items = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    if not any(item_key == key for item_key, _item_value in query_items):
        query_items.append((key, value))
    query = urllib.parse.urlencode(query_items, doseq=True)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, query, parsed.fragment))


def _url_with_replaced_query_item(url: str, key: str, value: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    query_items = [
        (item_key, item_value)
        for item_key, item_value in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
        if item_key != key
    ]
    query_items.append((key, value))
    query = urllib.parse.urlencode(query_items, doseq=True)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, query, parsed.fragment))


def _bundle_total(payload: dict[str, Any]) -> int | None:
    total = payload.get("total")
    try:
        return int(total)
    except TypeError, ValueError:
        return None


def _uhc_query_prefix(query_by_name: dict[str, str], parameter_name: str) -> str | None:
    """Return a nonempty search prefix without stripping significant spaces."""
    value = query_by_name.get(parameter_name)
    return value if isinstance(value, str) and value else None


def _normalized_network_reference(reference: str) -> str | None:
    identity = _organization_reference_identity(reference)
    if not identity:
        return None
    _resource_type, resource_id = identity.split("/", 1)
    return f"Organization/{resource_id}"


def _insurance_plan_network_references(resource: dict[str, Any]) -> list[str]:
    """Collect direct and nested InsurancePlan network references."""
    references = list(_references(resource.get("network")))
    for field_name in ("plan", "coverage"):
        for entry in resource.get(field_name) or []:
            if isinstance(entry, dict):
                references.extend(_references(entry.get("network")))
    return list(dict.fromkeys(references))


def _uhc_adaptive_partition_child_urls(
    source_record: dict[str, Any],
    resource_type: str,
    url: str,
    bundle_payload: dict[str, Any],
) -> list[str]:
    api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base != UHC_PROVIDER_DIRECTORY_BASE:
        return []
    query_items = urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    query_by_name = dict(query_items)
    if _has_fhir_continuation_query(url):
        return []
    search_param = {"Practitioner": "family", "Organization": "name", **uhc_scan.POSTAL_SEARCH_PARAMS}.get(
        resource_type
    )
    total = _bundle_total(bundle_payload)
    prefix = _uhc_query_prefix(query_by_name, search_param or "")
    if not search_param or total is None or total < UHC_ADAPTIVE_PARTITION_TOTAL_CAP or not prefix:
        return []
    if resource_type in uhc_scan.POSTAL_SEARCH_PARAMS:
        child_prefixes = uhc_scan.postal_child_prefixes(prefix)
    elif len(prefix) < UHC_ADAPTIVE_PARTITION_DEFAULT_MAX_PREFIX_LENGTH:
        child_prefixes = [prefix + character for character in UHC_TEXT_SEARCH_ALPHABET]
    else:
        child_prefixes = []
    return [_url_with_replaced_query_item(url, search_param, child_prefix) for child_prefix in child_prefixes]


def _uhc_location_partition_predicate_error(
    source_record: dict[str, Any],
    resource_type: str,
    url: str,
    bundle_payload: dict[str, Any],
) -> str | None:
    return uhc_scan.location_partition_predicate_error(
        sys.modules[__name__], source_record, resource_type, url, bundle_payload
    )


def _uhc_exact_partition_entries(
    resource_type: str,
    partition_start_url: str,
    bundle_payload: dict[str, Any],
) -> list[dict[str, Any]] | None:
    """Keep exact parent-prefix rows while longer values move to child searches."""
    query_by_name = dict(
        urllib.parse.parse_qsl(
            urllib.parse.urlsplit(partition_start_url).query,
            keep_blank_values=True,
        )
    )
    search_param = {"Practitioner": "family", "Organization": "name"}.get(resource_type)
    if not search_param:
        return None
    expected_value = _uhc_query_prefix(query_by_name, search_param)
    exact_entries: list[dict[str, Any]] = []
    for entry in _bundle_entries(bundle_payload):
        resource = entry.get("resource")
        if not isinstance(resource, dict) or resource.get("resourceType") != resource_type:
            continue
        candidate_values: list[str | None]
        if resource_type == "Practitioner":
            candidate_values = [
                _clean_text(name.get("family")) for name in resource.get("name", []) if isinstance(name, dict)
            ]
        else:
            candidate_values = [
                _clean_text(resource.get("name")),
                *[_clean_text(alias) for alias in resource.get("alias", []) if isinstance(alias, str)],
            ]
        if expected_value is None:
            is_exact_match = any(not candidate_value for candidate_value in candidate_values)
        else:
            expected_casefold = expected_value.casefold()
            is_exact_match = any(
                candidate_value is not None and candidate_value.casefold() == expected_casefold
                for candidate_value in candidate_values
            )
        if is_exact_match:
            exact_entries.append(entry)
    return exact_entries


def _is_uhc_role_zip_cap_hit(
    source: dict[str, Any],
    resource_type: str,
    url: str,
    payload: dict[str, Any],
) -> bool:
    if resource_type != "PractitionerRole" or not _is_uhc_role_postal_partition_enabled(source):
        return False
    query_by_name = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query, keep_blank_values=True))
    if _has_fhir_continuation_query(url):
        return False
    prefix = _clean_text(query_by_name.get("location.address-postalcode"))
    return bool(
        prefix
        and not uhc_scan.postal_child_prefixes(prefix)
        and (_bundle_total(payload) or 0) >= UHC_ADAPTIVE_PARTITION_TOTAL_CAP
    )


def _is_uhc_partition_cap_exhausted(
    source_record: dict[str, Any],
    url: str,
    payload: dict[str, Any],
) -> bool:
    api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base != UHC_PROVIDER_DIRECTORY_BASE:
        return False
    return not _has_fhir_continuation_query(url) and (_bundle_total(payload) or 0) >= UHC_ADAPTIVE_PARTITION_TOTAL_CAP


def _is_uhc_role_postal_partition_enabled(source: dict[str, Any]) -> bool:
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if api_base != UHC_PROVIDER_DIRECTORY_BASE:
        return False
    return bool(DEFAULT_UHC_ROLE_POSTAL_PARTITIONS_ENABLED)


def _uhc_partition_residual_error(
    source_record: dict[str, Any],
    resource_type: str,
) -> str | None:
    api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base != UHC_PROVIDER_DIRECTORY_BASE:
        return None
    if resource_type == "PractitionerRole" and not _is_uhc_role_postal_partition_enabled(source_record):
        return None
    return {
        "Practitioner": "uhc_practitioner_name_residual_unverified",
        "PractitionerRole": "uhc_practitionerrole_residual_unverified",
        "Organization": "uhc_organization_name_residual_unverified",
        "Location": "uhc_location_state_residual_unverified",
    }.get(resource_type)


def _uhc_role_postal_checkpoint_type(
    source_record: dict[str, Any],
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> str:
    scoped_source_ids = source_ids or source_record.get("_partition_checkpoint_source_ids")
    if isinstance(scoped_source_ids, str):
        scoped_source_ids = (scoped_source_ids,)
    if not scoped_source_ids:
        scoped_source_ids = (_clean_text(source_record.get("source_id")) or "canonical",)
    scope_payload = "\x1f".join(sorted(set(scoped_source_ids)))
    scope_hash = hashlib.sha256(scope_payload.encode("utf-8")).hexdigest()[:16]
    return f"{UHC_ROLE_POSTAL_CHECKPOINT_TYPE}:{scope_hash}"


def _uhc_partition_checkpoint_type(
    source_record: dict[str, Any],
    resource_type: str,
) -> str | None:
    api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base != UHC_PROVIDER_DIRECTORY_BASE or resource_type not in {
        "Practitioner",
        "PractitionerRole",
        "Organization",
        "Location",
        "OrganizationAffiliation",
    }:
        return None
    if resource_type == "PractitionerRole" and not _is_uhc_role_postal_partition_enabled(source_record):
        return None
    if resource_type == "PractitionerRole":
        return _uhc_role_postal_checkpoint_type(source_record)
    role_checkpoint_type = _uhc_role_postal_checkpoint_type(source_record)
    scope_hash = role_checkpoint_type.rsplit(":", 1)[-1]
    return f"{UHC_PARTITION_CHECKPOINT_TYPE}:{resource_type}:{scope_hash}"


def _uhc_partition_identity(
    source_record: dict[str, Any],
    resource_type: str,
    request_url: str,
) -> str | None:
    api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base != UHC_PROVIDER_DIRECTORY_BASE:
        return None
    query_by_name = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(request_url).query, keep_blank_values=True))
    if _has_fhir_continuation_query(request_url):
        return None
    if resource_type == "PractitionerRole":
        if not _is_uhc_role_postal_partition_enabled(source_record):
            return None
        return _clean_text(query_by_name.get("location.address-postalcode"))
    partition_params = {
        "Practitioner": ("family",),
        "Organization": ("name",),
        "Location": ("address-postalcode",),
        "OrganizationAffiliation": ("location.address-postalcode",),
    }.get(resource_type)
    if not partition_params:
        return None
    identity_items = [
        (parameter_name, parameter_value)
        for parameter_name in partition_params
        if (parameter_value := _uhc_query_prefix(query_by_name, parameter_name))
    ]
    required_parameter_name = partition_params[0]
    if not identity_items or identity_items[0][0] != required_parameter_name:
        return None
    return urllib.parse.urlencode(identity_items)


def _uhc_role_postal_prefix(
    source_record: dict[str, Any],
    resource_type: str,
    request_url: str,
) -> str | None:
    if resource_type != "PractitionerRole":
        return None
    return _uhc_partition_identity(source_record, resource_type, request_url)


def _partition_checkpoint_flush_rows() -> int:
    return max(1, DEFAULT_PARTITION_CHECKPOINT_FLUSH_ROWS)


async def _load_partition_checkpoints(
    source_record: dict[str, Any],
    resource_type: str,
    run_id: str | None,
) -> set[str]:
    if not run_id:
        return set()
    canonical_api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    checkpoint_owner_run_id = _partition_checkpoint_owner_run_id(
        source_record,
        run_id,
    )
    checkpoint_type = _uhc_partition_checkpoint_type(source_record, resource_type)
    if not canonical_api_base or not checkpoint_owner_run_id or not checkpoint_type:
        return set()
    checkpoint_rows = await db.all(
        f"""
        SELECT seed_resource_id
          FROM {_qt(_schema(), ProviderDirectoryReverseLookupCheckpoint.__tablename__)}
         WHERE canonical_api_base = :canonical_api_base
           AND last_completed_run_id = :checkpoint_owner_run_id
           AND seed_resource_type = :seed_resource_type;
        """,
        canonical_api_base=canonical_api_base,
        checkpoint_owner_run_id=checkpoint_owner_run_id,
        seed_resource_type=checkpoint_type,
    )
    return {prefix for checkpoint_row in checkpoint_rows if (prefix := _clean_text(checkpoint_row[0]))}


async def _record_partition_checkpoint(
    state: PartitionFetchState,
    source_record: dict[str, Any],
    resource_type: str,
    request_url: str,
    run_id: str | None,
    *,
    pages_fetched: int = 0,
    rows_fetched: int = 0,
) -> None:
    await postal_checkpoint.record_partition(
        sys.modules[__name__],
        state,
        source_record,
        resource_type,
        request_url,
        run_id,
        pages_fetched=pages_fetched,
        rows_fetched=rows_fetched,
    )


async def _flush_partition_checkpoints(state: PartitionFetchState) -> None:
    await postal_checkpoint.flush_partitions(sys.modules[__name__], state)


def _partitioned_resource_start_urls(source: dict[str, Any], resource_type: str, *, page_count: int) -> list[str]:
    start_url = _resource_start_url(source, resource_type, page_count=page_count)
    if not start_url:
        return []
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if api_base == UHC_PROVIDER_DIRECTORY_BASE:
        partitions = _uhc_provider_directory_partition_values(resource_type)
        if not partitions:
            return [start_url]
        return [_url_with_query_item(start_url, key, value) for key, value in partitions]
    if api_base != SCAN_PROVIDER_DIRECTORY_BASE:
        return [start_url]
    partitions = _scan_partition_values(resource_type)
    if not partitions:
        return [start_url]
    return [_url_with_query_item(start_url, key, value) for key, value in partitions]


def _needs_practitioner_role_reverse_lookup(source: dict[str, Any], resource_type: str) -> bool:
    last_updated_config, _config_error = _last_updated_partition_config(
        source,
        resource_type,
    )
    return (
        resource_type == "PractitionerRole"
        and last_updated_config is None
        and not _is_uhc_role_postal_partition_enabled(source)
        and bool(_practitioner_role_reverse_lookup_resources(source))
    )


def _is_practitioner_role_reverse_lookup_planned(source: dict[str, Any], resources: list[str]) -> bool:
    reverse_lookup_resources = _practitioner_role_reverse_lookup_resources(source)
    return (
        _needs_practitioner_role_reverse_lookup(source, "PractitionerRole")
        and "PractitionerRole" in resources
        and any(resource in resources for resource in reverse_lookup_resources)
    )


def _practitioner_role_reverse_lookup_resources(source: dict[str, Any] | None) -> tuple[str, ...]:
    source = source or {}
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if api_base == SCAN_PROVIDER_DIRECTORY_BASE:
        return SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_RESOURCES
    if api_base == UHC_PROVIDER_DIRECTORY_BASE:
        return UHC_PRACTITIONER_ROLE_REVERSE_LOOKUP_RESOURCES
    return ()


def _practitioner_role_reverse_lookup_params(source: dict[str, Any] | None) -> dict[str, str]:
    source = source or {}
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if api_base == SCAN_PROVIDER_DIRECTORY_BASE:
        return SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_PARAMS
    if api_base == UHC_PROVIDER_DIRECTORY_BASE:
        return UHC_PRACTITIONER_ROLE_REVERSE_LOOKUP_PARAMS
    return {}


def _scan_practitioner_role_seed_rows(
    source: dict[str, Any] | None, rows_by_resource: dict[str, list[dict[str, Any]]]
) -> Iterator[tuple[str, str, str]]:
    seen_resource_keys: set[tuple[str, str]] = set()
    search_params = _practitioner_role_reverse_lookup_params(source)
    for resource_type in _practitioner_role_reverse_lookup_resources(source):
        search_param = search_params.get(resource_type)
        if not search_param:
            continue
        for row in rows_by_resource.get(resource_type, []):
            resource_id = _clean_text(row.get("resource_id"))
            if not resource_id:
                continue
            key = (resource_type, resource_id)
            if key in seen_resource_keys:
                continue
            seen_resource_keys.add(key)
            yield (search_param, resource_type, resource_id)


async def _iter_scan_practitioner_role_seed_rows(
    rows_by_resource: dict[str, list[dict[str, Any]]],
    options: ScanPractitionerRoleFetchOptions,
) -> AsyncIterator[tuple[str, str, str]]:
    if options.seed_stage_table and options.seed_source_ids:
        async for seed in _scan_role_stage_seeds(options):
            yield seed
        return
    in_memory_seed_count = 0
    for seed in _scan_practitioner_role_seed_rows(options.source, rows_by_resource):
        in_memory_seed_count += 1
        yield seed
    if in_memory_seed_count:
        return
    if options.existing_seed_source_ids:
        async for seed in _scan_role_db_seed_rows(options):
            yield seed
        return


async def _scan_role_stage_seeds(
    options: ScanPractitionerRoleFetchOptions,
) -> AsyncIterator[tuple[str, str, str]]:
    """Page reverse lookup seed resource ids from the current import stage."""
    stage_ref = _qt(_schema(), options.seed_stage_table or "")
    source_ids = list(options.seed_source_ids or ())
    page_size = max(1, options.seed_page_size)
    search_params = _practitioner_role_reverse_lookup_params(options.source)
    checkpoint_exclusion_sql = _reverse_lookup_checkpoint_exclusion_sql(options, "seed.resource_id")
    checkpoint_canonical_api_base = _canonical_base(
        (options.source or {}).get("canonical_api_base") or (options.source or {}).get("api_base")
    )
    checkpoint_owner_run_id = _partition_checkpoint_owner_run_id(
        options.source or {},
        options.run_id,
    )
    for resource_type in _practitioner_role_reverse_lookup_resources(options.source):
        search_param = search_params.get(resource_type)
        if not search_param:
            continue
        last_resource_id = ""
        while True:
            resource_rows = await db.all(
                f"""
                SELECT DISTINCT seed.resource_id
                  FROM {stage_ref} AS seed
                 WHERE seed.resource_type = :resource_type
                   AND seed.source_id = ANY(CAST(:source_ids AS varchar[]))
                   AND seed.resource_id > :last_resource_id
                   {checkpoint_exclusion_sql}
                 ORDER BY seed.resource_id
                 LIMIT :limit;
                """,
                resource_type=resource_type,
                source_ids=source_ids,
                last_resource_id=last_resource_id,
                limit=page_size,
                checkpoint_canonical_api_base=checkpoint_canonical_api_base,
                checkpoint_owner_run_id=checkpoint_owner_run_id,
            )
            if not resource_rows:
                break
            for resource_row in resource_rows:
                resource_id = _clean_text(resource_row[0])
                if not resource_id:
                    continue
                last_resource_id = resource_id
                yield (search_param, resource_type, resource_id)
            if len(resource_rows) < page_size:
                break


async def _scan_role_db_seed_rows(
    options: ScanPractitionerRoleFetchOptions,
) -> AsyncIterator[tuple[str, str, str]]:
    """Page reverse lookup seed resource ids from already imported source rows."""
    source_ids = list(options.existing_seed_source_ids or ())
    if not source_ids:
        return
    page_size = max(1, options.seed_page_size)
    search_params = _practitioner_role_reverse_lookup_params(options.source)
    checkpoint_exclusion_sql = _reverse_lookup_checkpoint_exclusion_sql(options, "seed.resource_id")
    checkpoint_canonical_api_base = _canonical_base(
        (options.source or {}).get("canonical_api_base") or (options.source or {}).get("api_base")
    )
    checkpoint_owner_run_id = _partition_checkpoint_owner_run_id(
        options.source or {},
        options.run_id,
    )
    seed_table_by_resource_type = {
        "Practitioner": "provider_directory_practitioner",
        "Organization": "provider_directory_organization",
        "Location": "provider_directory_location",
    }
    for resource_type in _practitioner_role_reverse_lookup_resources(options.source):
        search_param = search_params.get(resource_type)
        table_name = seed_table_by_resource_type.get(resource_type)
        if not search_param or not table_name:
            continue
        last_resource_id = ""
        while True:
            resource_rows = await db.all(
                f"""
                SELECT DISTINCT seed.resource_id
                  FROM {_qt(_schema(), table_name)} AS seed
                 WHERE seed.source_id = ANY(CAST(:source_ids AS varchar[]))
                   AND seed.resource_id > :last_resource_id
                   {checkpoint_exclusion_sql}
                 ORDER BY seed.resource_id
                 LIMIT :limit;
                """,
                resource_type=resource_type,
                source_ids=source_ids,
                last_resource_id=last_resource_id,
                limit=page_size,
                checkpoint_canonical_api_base=checkpoint_canonical_api_base,
                checkpoint_owner_run_id=checkpoint_owner_run_id,
            )
            if not resource_rows:
                break
            for resource_row in resource_rows:
                resource_id = _clean_text(resource_row[0])
                if not resource_id:
                    continue
                last_resource_id = resource_id
                yield (search_param, resource_type, resource_id)
            if len(resource_rows) < page_size:
                break


def _scan_practitioner_role_reverse_lookup_url(
    source: dict[str, Any],
    search_param: str,
    resource_type: str,
    resource_id: str,
    *,
    page_count: int,
) -> str | None:
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if not api_base:
        return None
    reference = f"{resource_type}/{resource_id}"
    return _url_with_query_params(
        f"{api_base}/PractitionerRole",
        {
            search_param: reference,
            "_count": str(_source_resource_page_count(source, "PractitionerRole", page_count)),
        },
    )


def _minimal_resource_id_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{"resource_id": resource_id} for row in rows if (resource_id := _clean_text(row.get("resource_id")))]


def _compact_linked_reference_rows(resource_type: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    reference_fields = tuple(
        field
        for fields_by_target in LINKED_REFERENCE_FIELDS.get(resource_type, {}).values()
        for field in fields_by_target
    )
    compact_rows: list[dict[str, Any]] = []
    for row in rows:
        resource_id = _clean_text(row.get("resource_id"))
        if not resource_id:
            continue
        compact_row_dict: dict[str, Any] = {"resource_id": resource_id}
        for field_name in reference_fields:
            value = row.get(field_name)
            if isinstance(value, list):
                compact_values = [_clean_text(item) for item in value if _clean_text(item)]
                if compact_values:
                    compact_row_dict[field_name] = compact_values
            elif cleaned := _clean_text(value):
                compact_row_dict[field_name] = cleaned
        compact_rows.append(compact_row_dict)
    return compact_rows


def _load_credentials_config() -> dict[str, Any]:
    config_by_name: dict[str, Any] = {}
    path = _clean_text(_PROVIDER_DIRECTORY_CREDENTIALS_FILE_OVERRIDE.get()) or _clean_text(
        os.getenv(PROVIDER_DIRECTORY_CREDENTIALS_FILE_ENV)
    )
    if path:
        try:
            payload = json.loads(Path(path).read_text(encoding="utf-8"))
            if isinstance(payload, dict):
                config_by_name.update(payload)
        except OSError, UnicodeDecodeError, json.JSONDecodeError:
            payload = None
    raw = _clean_text(os.getenv(PROVIDER_DIRECTORY_CREDENTIALS_JSON_ENV))
    if raw:
        try:
            payload = json.loads(raw)
            if isinstance(payload, dict):
                config_by_name.update(payload)
        except json.JSONDecodeError:
            payload = None
    return config_by_name


def _mapping(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value:
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _source_metadata(source: dict[str, Any]) -> dict[str, Any]:
    return _json_object(source.get("metadata_json"))


def _source_group_twin_root_verification_profile(
    source_records: list[dict[str, Any]],
) -> tuple[bool, str | None]:
    """Parse an explicit, alias-consistent reviewed-candidate generation."""
    profile = _source_group_reviewed_root_policy_profile(source_records)
    return profile.is_twin_root_required, profile.campaign_id


_ReviewedProfileKey = tuple[str | None, str | None, int | None, bool]


def _reviewed_source_profile_key(
    source_record: dict[str, Any],
) -> _ReviewedProfileKey:
    metadata = _source_metadata(source_record)
    has_status = "provider_directory_candidate_status" in metadata
    status = _clean_text(metadata.get("provider_directory_candidate_status"))
    campaign_id = _clean_text(metadata.get(PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY))
    if not has_status:
        if campaign_id:
            raise RuntimeError("provider_directory_endpoint_dataset_verification_campaign_unexpected")
        try:
            reviewed_root_policy_for_status(metadata, None)
        except ValueError as exc:
            raise RuntimeError(str(exc)) from exc
        return None, None, None, False
    valid_statuses = {
        PROVIDER_DIRECTORY_TWIN_ROOT_PENDING,
        PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED,
        PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING,
        PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED,
        PROVIDER_DIRECTORY_ROOT_POLICY_PENDING,
        PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
    }
    if status not in valid_statuses:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_status_invalid")
    if not campaign_id:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_campaign_required")
    is_policy_status = status in {
        PROVIDER_DIRECTORY_ROOT_POLICY_PENDING,
        PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
    }
    is_subset_status = status in {
        PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING,
        PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED,
        PROVIDER_DIRECTORY_ROOT_POLICY_PENDING,
        PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
    }
    if not is_subset_status:
        if REVIEWED_ROOT_POLICY_METADATA_KEY in metadata:
            raise RuntimeError("provider_directory_reviewed_root_policy_scope_invalid")
        return status, campaign_id, None, False
    try:
        root_policy = reviewed_root_policy_for_status(metadata, status)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    return status, campaign_id, root_policy.required_root_count, is_policy_status


def _verification_profile_from_key(
    profile_key: _ReviewedProfileKey,
) -> EndpointDatasetVerificationProfile:
    status, campaign_id, required_root_count, is_policy_status = profile_key
    reviewed_root_policy = (
        ReviewedRootPolicy(required_root_count) if is_policy_status and required_root_count is not None else None
    )
    is_pending = status in {
        PROVIDER_DIRECTORY_TWIN_ROOT_PENDING,
        PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING,
        PROVIDER_DIRECTORY_ROOT_POLICY_PENDING,
    }
    is_twin_root_required = bool(
        is_pending and (reviewed_root_policy.is_twin_root_required if reviewed_root_policy is not None else True)
    )
    is_deprecated_multi_root_profile = bool(
        status
        in {
            PROVIDER_DIRECTORY_TWIN_ROOT_PENDING,
            PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED,
            PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING,
            PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED,
        }
        or (reviewed_root_policy is not None and reviewed_root_policy.is_twin_root_required)
    )
    return EndpointDatasetVerificationProfile(
        is_twin_root_required=is_twin_root_required,
        campaign_id=campaign_id,
        reviewed_root_policy=reviewed_root_policy,
        is_deprecated_multi_root_profile=(is_deprecated_multi_root_profile),
    )


def _source_group_reviewed_root_policy_profile(
    source_records: list[dict[str, Any]],
) -> EndpointDatasetVerificationProfile:
    """Parse one alias-consistent campaign and immutable root policy."""

    profiles = {_reviewed_source_profile_key(source_record) for source_record in source_records}
    if len(profiles) > 1:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_profile_ambiguous")
    return _verification_profile_from_key(next(iter(profiles), (None, None, None, False)))


def _needs_source_group_twin_root_verification(
    source_records: list[dict[str, Any]],
) -> bool:
    return _source_group_twin_root_verification_profile(source_records)[0]


def _expected_nonempty_resource_types(source: dict[str, Any]) -> set[str]:
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if api_base == AETNA_PROVIDER_DIRECTORY_DATA_BASE:
        return set(AETNA_COMMERCIAL_EXPECTED_NONEMPTY_RESOURCES)
    if api_base == CIGNA_PROVIDER_DIRECTORY_BASE:
        return set(CIGNA_EXPECTED_NONEMPTY_RESOURCES)
    if _is_amerihealth_caritas_provider_api_base(api_base):
        return set(STATE_EXPECTED_NONEMPTY_RESOURCES)
    if api_base in EXPECTED_NONEMPTY_RESOURCES_BY_BASE:
        return set(EXPECTED_NONEMPTY_RESOURCES_BY_BASE[api_base])
    configured_resources = _source_metadata(source).get("provider_directory_expected_nonempty_resources")
    if not isinstance(configured_resources, list):
        return set()
    return {resource_type for resource_type in (_clean_text(value) for value in configured_resources) if resource_type}


def _fail_closed_on_unexpected_empty_resource(
    source: dict[str, Any],
    resource_type: str,
    result: ResourceFetchResult,
) -> ResourceFetchResult:
    if (
        resource_type not in _expected_nonempty_resource_types(source)
        or not result.complete
        or result.error
        or result.is_bounded
        or result.rows_fetched > 0
        or result.rows_written > 0
    ):
        return result
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    return replace(
        result,
        complete=False,
        error=(
            CIGNA_UNEXPECTED_EMPTY_RESOURCE_ERROR
            if api_base == CIGNA_PROVIDER_DIRECTORY_BASE
            else EXPECTED_NONEMPTY_RESOURCE_ERROR
        ),
    )


def _normalize_credential_key(value: Any) -> str:
    return str(value or "").strip().lower()


def _resolve_secret_text(value: Any) -> str | None:
    text = _clean_text(value)
    if not text:
        return None
    if text.startswith(SECRET_ENV_PREFIX):
        return _clean_text(os.getenv(text[len(SECRET_ENV_PREFIX) :]))
    return text


def _merge_credential_spec(base: dict[str, Any], overlay: dict[str, Any], *, matched_by: str) -> dict[str, Any]:
    merged_by_name = dict(base)
    headers_by_name = {**_mapping(base.get("headers")), **_mapping(overlay.get("headers"))}
    query_by_name = {
        **_mapping(base.get("query")),
        **_mapping(base.get("query_params")),
        **_mapping(overlay.get("query")),
        **_mapping(overlay.get("query_params")),
    }
    if headers_by_name:
        merged_by_name["headers"] = headers_by_name
    if query_by_name:
        merged_by_name["query_params"] = query_by_name
    for key in ("bearer_token", "api_key", "oauth2", "oauth", "enabled"):
        if key in overlay:
            merged_by_name[key] = overlay[key]
    matched_rules = list(merged_by_name.get("_matched_by") or [])
    matched_rules.append(matched_by)
    merged_by_name["_matched_by"] = matched_rules
    return merged_by_name


def _source_hosts(source: dict[str, Any]) -> set[str]:
    hosts: set[str] = set()
    for api_base in _candidate_base_urls(source):
        parsed = urllib.parse.urlsplit(api_base)
        if parsed.netloc:
            hosts.add(parsed.netloc.lower())
    return hosts


def _credential_api_base_candidates(
    canonical_api_base: str | None,
    metadata: dict[str, Any],
    normalized_api_bases: dict[str, Any],
) -> list[str]:
    candidate_api_bases: list[str] = []
    has_exact_aetna_base_rule = (
        canonical_api_base in AETNA_PROVIDER_DIRECTORY_BASES and canonical_api_base in normalized_api_bases
    )
    _append_unique(candidate_api_bases, canonical_api_base)
    if has_exact_aetna_base_rule:
        return candidate_api_bases
    for equivalent_base in metadata.get("provider_directory_equivalent_api_bases") or []:
        _append_unique(candidate_api_bases, _canonical_base(equivalent_base))
    if canonical_api_base == AETNA_PROVIDER_DIRECTORY_DATA_BASE:
        _append_unique(candidate_api_bases, AETNA_PROVIDER_DIRECTORY_BASE)
    elif canonical_api_base == AETNA_PROVIDER_DIRECTORY_BASE:
        _append_unique(candidate_api_bases, AETNA_PROVIDER_DIRECTORY_DATA_BASE)
    return candidate_api_bases


def _credential_spec_for_source(source_record: dict[str, Any]) -> dict[str, Any]:
    frozen = source_proxy.frozen_credentials(source_record)
    if frozen is not None:
        return frozen
    config = _load_credentials_config()
    if not config:
        return {}
    credential_spec_by_field: dict[str, Any] = {}
    defaults = _mapping(config.get("defaults") or config.get("default"))
    if defaults:
        credential_spec_by_field = _merge_credential_spec(credential_spec_by_field, defaults, matched_by="defaults")

    source_id = _clean_text(source_record.get("source_id"))
    canonical_api_base = _canonical_base(source_record.get("api_base") or source_record.get("canonical_api_base"))
    host = urllib.parse.urlsplit(canonical_api_base or "").netloc.lower()
    org_name = _normalize_credential_key(source_record.get("org_name"))
    metadata = _source_metadata(source_record)

    hosts = _mapping(config.get("hosts"))
    if host and host in {str(key).lower(): key for key in hosts}:
        key = {str(key).lower(): key for key in hosts}[host]
        credential_spec_by_field = _merge_credential_spec(
            credential_spec_by_field, _mapping(hosts.get(key)), matched_by=f"hosts:{host}"
        )

    api_bases = _mapping(config.get("api_bases") or config.get("apiBases"))
    api_base_key_lookup = {_canonical_base(str(key)) or str(key).rstrip("/"): key for key in api_bases}
    for candidate_api_base in _credential_api_base_candidates(
        canonical_api_base,
        metadata,
        api_base_key_lookup,
    ):
        if candidate_api_base and candidate_api_base in api_base_key_lookup:
            key = api_base_key_lookup[candidate_api_base]
            credential_spec_by_field = _merge_credential_spec(
                credential_spec_by_field,
                _mapping(api_bases.get(key)),
                matched_by=f"api_bases:{candidate_api_base}",
            )

    org_names = _mapping(config.get("org_names") or config.get("orgNames"))
    org_key_lookup = {_normalize_credential_key(key): key for key in org_names}
    if org_name and org_name in org_key_lookup:
        key = org_key_lookup[org_name]
        credential_spec_by_field = _merge_credential_spec(
            credential_spec_by_field, _mapping(org_names.get(key)), matched_by=f"org_names:{org_name}"
        )

    source_records = _mapping(config.get("sources"))
    if source_id and source_id in source_records:
        credential_spec_by_field = _merge_credential_spec(
            credential_spec_by_field, _mapping(source_records.get(source_id)), matched_by=f"sources:{source_id}"
        )
    if credential_spec_by_field.get("enabled") is False:
        return {}
    return credential_spec_by_field


def _is_url_within_api_base(url: str, api_base: str) -> bool:
    parsed_url = urllib.parse.urlsplit(url)
    parsed_base = urllib.parse.urlsplit(api_base)
    try:
        url_port = parsed_url.port or (443 if parsed_url.scheme.lower() == "https" else 80)
        base_port = parsed_base.port or (443 if parsed_base.scheme.lower() == "https" else 80)
    except ValueError:
        return False
    if (
        parsed_url.scheme.lower() != parsed_base.scheme.lower()
        or (parsed_url.hostname or "").lower() != (parsed_base.hostname or "").lower()
        or url_port != base_port
        or parsed_url.username is not None
        or parsed_url.password is not None
    ):
        return False
    base_path = parsed_base.path.rstrip("/")
    request_path = parsed_url.path.rstrip("/")
    return request_path == base_path or request_path.startswith(f"{base_path}/")


def _is_credential_allowed_for_url(source: dict[str, Any], url: str) -> bool:
    if source_selection.is_credentialed_rest_source(sys.modules[__name__], source):
        return source_selection.credentialed_rest_request_allowed(sys.modules[__name__], source, url)
    parsed = urllib.parse.urlsplit(url)
    if not parsed.netloc:
        return True
    canonical_api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if canonical_api_base in AETNA_PROVIDER_DIRECTORY_BASES:
        return _is_url_within_api_base(url, canonical_api_base)
    return parsed.netloc.lower() in _source_hosts(source)


def _api_key_header(spec: dict[str, Any]) -> tuple[str, str] | None:
    api_key = spec.get("api_key")
    if isinstance(api_key, dict):
        value = _resolve_secret_text(api_key.get("value") or api_key.get("key"))
        header = _resolve_secret_text(api_key.get("header") or api_key.get("name")) or "X-API-Key"
    else:
        value = _resolve_secret_text(api_key)
        header = "X-API-Key"
    if not value:
        return None
    return header, value


def _oauth2_spec(spec: dict[str, Any]) -> dict[str, Any]:
    raw = spec.get("oauth2") if "oauth2" in spec else spec.get("oauth")
    if isinstance(raw, dict):
        nested = _mapping(raw.get("client_credentials") or raw.get("clientCredentials"))
        return {**raw, **nested}
    return {}


def _oauth2_cache_key(oauth2: dict[str, Any]) -> str:
    parts = [
        _resolve_secret_text(oauth2.get("token_url") or oauth2.get("tokenUrl")) or "",
        _resolve_secret_text(oauth2.get("client_id") or oauth2.get("clientId")) or "",
        _resolve_secret_text(oauth2.get("scope")) or "",
        _resolve_secret_text(oauth2.get("audience")) or "",
    ]
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()


def _oauth2_token_request(
    oauth2: Mapping[str, Any],
) -> urllib.request.Request | None:
    """Build one client-credentials token request from resolved secrets."""
    token_url = _resolve_secret_text(oauth2.get("token_url") or oauth2.get("tokenUrl"))
    client_id = _resolve_secret_text(oauth2.get("client_id") or oauth2.get("clientId"))
    client_secret = _resolve_secret_text(oauth2.get("client_secret") or oauth2.get("clientSecret"))
    if not token_url or not client_id or not client_secret:
        return None
    form_by_name: dict[str, str] = {"grant_type": "client_credentials"}
    for field_name in ("scope", "audience", "resource"):
        resolved = _resolve_secret_text(oauth2.get(field_name))
        if resolved:
            form_by_name[field_name] = resolved
    for key, token_value in _mapping(oauth2.get("extra_params") or oauth2.get("extraParams")).items():
        resolved = _resolve_secret_text(token_value)
        if resolved:
            form_by_name[str(key)] = resolved

    auth_mode = (
        _clean_text(oauth2.get("auth") or oauth2.get("client_auth") or oauth2.get("clientAuth")) or "basic"
    ).lower()
    headers_by_name = {
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": USER_AGENT,
    }
    if auth_mode in {"body", "post", "client_secret_post"}:
        form_by_name["client_id"] = client_id
        form_by_name["client_secret"] = client_secret
    else:
        token = base64.b64encode(f"{client_id}:{client_secret}".encode("utf-8")).decode("ascii")
        headers_by_name["Authorization"] = f"Basic {token}"

    return urllib.request.Request(
        token_url,
        data=urllib.parse.urlencode(form_by_name).encode("utf-8"),
        headers=headers_by_name,
        method="POST",
    )


def _fetch_oauth2_client_token_sync(
    oauth2: dict[str, Any],
    *,
    timeout: int = 15,
) -> str | None:
    """Fetch oauth2 client credentials token sync for provider-directory ingestion."""
    request = _oauth2_token_request(oauth2)
    if request is None:
        return None
    cache_key = _oauth2_cache_key(oauth2)
    cached = _OAUTH_TOKEN_CACHE.get(cache_key)
    now = time.time()
    if cached and cached[1] > now:
        return cached[0]
    try:
        with source_selection.open_token_request(sys.modules[__name__], request, timeout=timeout) as response:
            payload_by_field = _decode_json_body(response.read(1024 * 1024))
    except Exception:
        return None
    if not payload_by_field:
        return None
    access_token = _clean_text(payload_by_field.get("access_token"))
    if not access_token:
        return None
    try:
        expires_in = int(payload_by_field.get("expires_in") or 3600)
    except Exception:
        expires_in = 3600
    _OAUTH_TOKEN_CACHE[cache_key] = (
        access_token,
        now + max(0, expires_in - OAUTH_TOKEN_EXPIRY_SKEW_SECONDS),
    )
    return access_token


def _credential_request_options_for_source(
    source_record: dict[str, Any], url: str, *, spec: dict[str, Any] | None = None
) -> dict[str, Any]:
    source_selection.require_qualification_url(sys.modules[__name__], url)
    spec = _credential_spec_for_source(source_record) if spec is None else spec
    if not spec or not _is_credential_allowed_for_url(source_record, url):
        return {"headers": {}, "query_params": {}, "descriptor": None}
    source_selection.require_credentialed_rest_spec(sys.modules[__name__], source_record, spec)
    headers_by_name: dict[str, str] = {}
    bearer = _resolve_secret_text(spec.get("bearer_token"))
    if bearer:
        headers_by_name["Authorization"] = f"Bearer {bearer}"
    elif _oauth2_spec(spec):
        oauth_token = _fetch_oauth2_client_token_sync(_oauth2_spec(spec))
        if oauth_token:
            headers_by_name["Authorization"] = f"Bearer {oauth_token}"
    api_key_header = _api_key_header(spec)
    if api_key_header:
        headers_by_name[api_key_header[0]] = api_key_header[1]
    for key, credential_value in _mapping(spec.get("headers")).items():
        resolved = _resolve_secret_text(credential_value)
        if resolved:
            headers_by_name[str(key)] = resolved
    query_params_by_name: dict[str, str] = {}
    for key, credential_value in _mapping(spec.get("query_params")).items():
        resolved = _resolve_secret_text(credential_value)
        if resolved:
            query_params_by_name[str(key)] = resolved
    descriptor_by_field = None
    if headers_by_name or query_params_by_name:
        descriptor_by_field = {
            "matched_by": list(spec.get("_matched_by") or []),
            "header_names": sorted(headers_by_name),
            "query_param_names": sorted(query_params_by_name),
        }
    return {"headers": headers_by_name, "query_params": query_params_by_name, "descriptor": descriptor_by_field}


def _has_source_declared_credentialed_access(source: dict[str, Any]) -> bool:
    if _bool_from_seed(source.get("requires_registration")) or _bool_from_seed(source.get("requires_api_key")):
        return True
    metadata = _source_metadata(source)
    note = _clean_text(metadata.get("note"))
    if note and CMS_NON_PUBLIC_PROVIDER_DIRECTORY_RE.search(note):
        return True
    auth_type = (_clean_text(source.get("auth_type")) or "").lower()
    if not auth_type or auth_type in {"n/a", "na", "none", "open", "public"}:
        return False
    return any(marker in auth_type for marker in ("oauth", "api key", "bearer", "token", "client credential"))


def _uses_source_known_onboarding_gateway(source: dict[str, Any]) -> bool:
    return (
        urllib.parse.urlsplit(
            _canonical_base(source.get("canonical_api_base") or source.get("api_base")) or ""
        ).netloc.lower()
        in FHIR_ONBOARDING_GATEWAY_HOSTS
    )


def _is_manual_only_source(source_record: Mapping[str, Any]) -> bool:
    """Return whether source transport is disabled pending manual admission."""

    return _source_metadata(dict(source_record)).get("provider_directory_manual_only") is True


def _source_rows_allowed_for_probe(
    source_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Exclude dormant manual sources before any metadata transport."""

    return [
        source_record
        for source_record in source_rows
        if (not _is_manual_only_source(source_record) or current_version_census_contract(source_record) is not None)
        and (
            not network_traversal.is_registered_origin(source_record)
            or (network_traversal.is_source(source_record) and is_source_storage_required())
        )
    ]


def _validate_current_version_census_source_transport(
    source_record: dict[str, Any],
) -> None:
    """Require anonymous reviewed transport before any census network call."""

    if current_version_census_contract(source_record) is None:
        return
    if _has_source_declared_credentialed_access(source_record) or _credential_spec_for_source(source_record):
        raise ValueError("provider_directory_current_version_census_credentials_forbidden")


def _initial_resource_import_source_decision(
    source_record: Mapping[str, Any],
    requested_resource_types: list[str] | None,
) -> ResourceImportSourceDecision | None:
    """Return a fail-closed decision before probe and auth evaluation."""
    return source_selection.initial_import_decision(sys.modules[__name__], source_record, requested_resource_types)


def _resource_import_source_decision(
    source_record: Mapping[str, Any],
    *,
    valid_source_ids: set[str] | None,
    open_only: bool,
    include_auth_required: bool,
    checkpoint_retry_ids: set[str],
    requested_resource_types: list[str] | None,
) -> ResourceImportSourceDecision:
    """Evaluate probe, authentication, and status admission for one source."""

    initial_decision = _initial_resource_import_source_decision(
        source_record,
        requested_resource_types,
    )
    if initial_decision is not None:
        return initial_decision
    auth_type = (_clean_text(source_record.get("auth_type")) or "").lower()
    validation = (_clean_text(source_record.get("last_validated_status")) or "").lower()
    source_id = source_record["source_id"]
    is_live_probe_valid = valid_source_ids is not None and source_id in valid_source_ids
    is_checkpoint_retry = source_id in checkpoint_retry_ids
    has_valid_probe = is_live_probe_valid or is_checkpoint_retry
    skip_metric = None
    if valid_source_ids is not None and not has_valid_probe:
        skip_metric = "source_import_skipped_probe_not_valid"
    elif open_only and auth_type not in {"open", "none", ""} and not has_valid_probe:
        skip_metric = "source_import_skipped_open_only"
    elif valid_source_ids is None and not is_checkpoint_retry:
        if not include_auth_required and validation == "auth_required":
            skip_metric = "source_import_skipped_auth_required_policy"
        allowed_statuses = {"", "valid"}
        if include_auth_required:
            allowed_statuses.add("auth_required")
        if skip_metric is None and validation not in allowed_statuses:
            skip_metric = "source_import_skipped_validation_status"
    return ResourceImportSourceDecision(
        skip_metric,
        None,
        validation,
        is_live_probe_valid,
        is_checkpoint_retry,
    )


def _select_resource_import_sources(
    source_rows: list[dict[str, Any]],
    *,
    valid_source_ids: set[str] | None,
    open_only: bool,
    include_auth_required: bool,
    checkpoint_retry_source_ids: set[str] | None = None,
    requested_resource_types: list[str] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Select runnable sources under probe, auth, and checkpoint policy."""
    selected_sources: list[dict[str, Any]] = []
    metrics = _resource_import_selection_metrics(len(source_rows))
    checkpoint_retry_ids = checkpoint_retry_source_ids or set()
    for source_record in source_rows:
        decision = _resource_import_source_decision(
            source_record,
            valid_source_ids=valid_source_ids,
            open_only=open_only,
            include_auth_required=include_auth_required,
            checkpoint_retry_ids=checkpoint_retry_ids,
            requested_resource_types=requested_resource_types,
        )
        if decision.skip_metric:
            metrics[decision.skip_metric] += 1
            if decision.blocked_reason:
                metrics[f"source_import_skipped_blocked_source_{decision.blocked_reason}"] += 1
            continue
        selected_sources.append(source_record)
        metrics["source_import_sources_selected"] += 1
        if decision.is_live_probe_valid:
            metrics["source_import_sources_selected_live_probe_valid"] += 1
        if decision.is_checkpoint_retry:
            metrics["source_import_sources_selected_checkpoint_retry"] += 1
        if _has_source_declared_credentialed_access(source_record):
            metrics["source_import_sources_selected_declared_credentialed"] += 1
        if decision.validation == "auth_required":
            metrics["source_import_sources_selected_auth_required_seed"] += 1
    return selected_sources, metrics


def _requested_source_import_empty_error(
    requested_source_ids: list[str],
    selection_metrics: dict[str, int],
) -> str:
    skip_counts_by_reason = {
        metric_name.removeprefix("source_import_skipped_"): metric_count
        for metric_name, metric_count in selection_metrics.items()
        if metric_name.startswith("source_import_skipped_") and metric_count
    }
    return (
        f"{REQUESTED_SOURCE_IMPORT_EMPTY_ERROR}: "
        f"source_ids={','.join(requested_source_ids)}; "
        f"skip_counts={json.dumps(skip_counts_by_reason, sort_keys=True)}"
    )


def _url_with_query_params(url: str, query_params_by_name: dict[str, str] | None) -> str:
    if not query_params_by_name:
        return url
    parsed = urllib.parse.urlsplit(url)
    query = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    query.extend((key, value) for key, value in query_params_by_name.items())
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, urllib.parse.urlencode(query), parsed.fragment)
    )


def _stable_source_id(row: dict[str, Any]) -> str:
    parts = [
        _clean_text(row.get("org_tin")) or "",
        _clean_text(row.get("org_name")) or "",
        _clean_text(row.get("plan_name")) or "",
        _canonical_base(row.get("api_base")) or "",
        _clean_text(row.get("source")) or "",
    ]
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:24]
    return f"pdfhir_{digest}"


def _source_override_endpoint_fields(api_base: str) -> dict[str, str]:
    return {
        endpoint_field: f"{api_base.rstrip('/')}/{resource_type}"
        for resource_type, endpoint_field in RESOURCE_ENDPOINT_FIELDS.items()
    }


def _payer_alias_key(value: Any) -> str:
    text = (_clean_text(value) or "").lower()
    return re.sub(r"[^a-z0-9]+", " ", text).strip()


def _aetna_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    if api_base == AETNA_PROVIDER_DIRECTORY_DATA_BASE:
        return None
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    api_path = parsed_api_base.path.lower()
    portal_url = (_clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (_clean_text(seed_row_by_field.get("source_url")) or "").lower()
    should_override = (
        api_base == "https://fhir-ehr.cerner.com/r4/aetna"
        or api_base == AETNA_PROVIDER_DIRECTORY_BASE
        or (api_host == "vteapif1.aetna.com" and "/fhirdirectory/" in api_path and "/patientaccess" in api_path)
        or "developerportal.aetna.com" in portal_url
        or "developerportal.aetna.com" in source_url
    )
    if not should_override:
        return None
    auth_type = _clean_text(seed_row_by_field.get("auth_type"))
    if (auth_type or "").strip().lower() in {"", "n/a", "na", "none", "open", "public"}:
        auth_type = "OAuth2/SMART"
    return {
        "api_base": AETNA_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": AETNA_PROVIDER_DIRECTORY_BASE,
        "requires_registration": True,
        "auth_type": auth_type,
        "last_validated_status": "auth_required",
        "endpoints": _source_override_endpoint_fields(AETNA_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "aetna_apif1_providerdirectory",
            "provider_directory_override_reason": (
                "Aetna developer portal metadata is open, but resource reads require OAuth client credentials."
            ),
            "provider_directory_confirmed_base": AETNA_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_token_url": (AETNA_PROVIDER_DIRECTORY_TOKEN_URL),
            "provider_directory_equivalent_api_bases": [
                AETNA_PROVIDER_DIRECTORY_DATA_BASE,
            ],
            "provider_directory_supported_resources": list(AETNA_MEDICAID_SUPPORTED_RESOURCES),
            "provider_directory_coverage_mode": "targeted",
            "provider_directory_fully_enumerable_resources": [],
            "provider_directory_previous_api_base": _clean_text(seed_row_by_field.get("api_base")),
        },
    }


def _aetna_provider_directory_data_seed_rows(*, source_query: str | None = None) -> list[dict[str, Any]]:
    commercial_seed_map = {
        "id": "aetna-provider-directory-commercial-medicare-bulk",
        "org_name": "Aetna",
        "plan_name": "Aetna Commercial and Medicare Provider Directory",
        "api_base": AETNA_PROVIDER_DIRECTORY_DATA_BASE,
        "auth_type": "OAuth2/SMART",
        "last_validated_status": "auth_required",
        "requires_registration": True,
        "source": "aetna-developer-portal",
        "source_detail": "official Aetna Commercial and Medicare Provider Directory FHIR server",
        "source_url": "https://developerportal.aetna.com/apis",
        "note": (
            "Supplemental Aetna source for Commercial and Medicare Provider Directory data. "
            "This base supports Bulk Data $export with OAuth2 client credentials."
        ),
        "metadata_json": {
            "provider_directory_override": "aetna_apif1_providerdirectorydata",
            "provider_directory_confirmed_base": AETNA_PROVIDER_DIRECTORY_DATA_BASE,
            "provider_directory_confirmed_token_url": AETNA_PROVIDER_DIRECTORY_TOKEN_URL,
            "provider_directory_equivalent_api_bases": [
                AETNA_PROVIDER_DIRECTORY_BASE,
            ],
            "provider_directory_supported_resources": list(AETNA_COMMERCIAL_SUPPORTED_RESOURCES),
            "provider_directory_coverage_mode": "full",
            "provider_directory_fully_enumerable_resources": list(AETNA_COMMERCIAL_SUPPORTED_RESOURCES),
            "provider_directory_resource_page_count_caps": {
                resource_type: 30 for resource_type in AETNA_COMMERCIAL_SUPPORTED_RESOURCES
            },
            "provider_directory_bulk_export_eligible": True,
            "provider_directory_bulk_export_omit_output_format": True,
            "provider_directory_bulk_export_auto_enabled": True,
            "provider_directory_bulk_export_output_hosts": [
                "storage.googleapis.com",
            ],
            "provider_directory_bulk_export_range_resume": True,
            "provider_directory_bulk_export_output_concurrency": 8,
            "provider_directory_expected_nonempty_resources": sorted(AETNA_COMMERCIAL_EXPECTED_NONEMPTY_RESOURCES),
        },
    }
    return [commercial_seed_map] if _is_seed_row_query_match(commercial_seed_map, source_query) else []


def _alohr_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (_clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (_clean_text(seed_row_by_field.get("source_url")) or "").lower()
    should_override = (
        api_base in {ALOHR_PUBLIC_PROVIDER_DIRECTORY_BASE, ALOHR_FHIR_PROVIDER_DIRECTORY_BASE}
        or "alohr.esante.us" in portal_url
        or "alohr.esante.us" in source_url
        or "developers.bcbsal.org" in portal_url
        or "developers.bcbsal.org" in source_url
    )
    if not should_override:
        return None
    return {
        "api_base": ALOHR_FHIR_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": ALOHR_FHIR_PROVIDER_DIRECTORY_BASE,
        "requires_registration": True,
        "auth_type": "OAuth2/SMART",
        "endpoints": _source_override_endpoint_fields(ALOHR_FHIR_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "alohr_healthshare_providerdirectory",
            "provider_directory_override_reason": (
                "ALOHR serves open CapabilityStatement metadata at its HealthShare FHIR base, "
                "FHIR resource reads require auth, and public provider search is available through "
                "the ALOHR GraphQL directory connector."
            ),
            "provider_directory_previous_api_base": _clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": ALOHR_FHIR_PROVIDER_DIRECTORY_BASE,
            "provider_directory_graphql_url": ALOHR_GRAPHQL_URL,
            "provider_directory_graphql_tenant_id": ALOHR_TENANT_ID,
        },
    }


def _cigna_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    return cigna.provider_directory_override(sys.modules[__name__], seed_row_by_field)


def _caresource_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    if api_base != CARESOURCE_PROVIDER_DIRECTORY_BASE:
        return None
    supported_resources = list(DEFAULT_RESOURCES)
    return {
        "api_base": CARESOURCE_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": CARESOURCE_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "requires_api_key": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(CARESOURCE_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "caresource_public_provider_directory",
            "provider_directory_override_reason": (
                "CareSource publishes anonymous R4 Provider Directory metadata and resources "
                "at its CareEvolution orchestration endpoint; the catalog auth label is stale."
            ),
            "provider_directory_previous_api_base": _clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": CARESOURCE_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_metadata_url": (CARESOURCE_PROVIDER_DIRECTORY_METADATA_URL),
            "provider_directory_supported_resources": supported_resources,
            "provider_directory_expected_nonempty_resources": sorted(CARESOURCE_EXPECTED_NONEMPTY_RESOURCES),
            "provider_directory_fully_enumerable_resources": supported_resources,
            "provider_directory_coverage_mode": "carrier_directory",
            "provider_directory_directory_scope": "carrier",
            "provider_directory_acquisition_enabled": True,
        },
    }


def _centene_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (_clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (_clean_text(seed_row_by_field.get("source_url")) or "").lower()
    source_detail = (_clean_text(seed_row_by_field.get("source_detail")) or "").lower()
    should_override = (
        api_base in {CENTENE_PARTNER_PORTAL_APIS_URL, CENTENE_PROVIDER_DIRECTORY_BASE, CENTENE_STALE_GENERIC_BASE}
        or "partners.centene.com/apis" in portal_url
        or "partners.centene.com/apis" in source_url
        or urllib.parse.urlsplit(api_base or "").netloc.lower() == "fhir.centene.com"
        or "partner portal" in source_detail
        and "centene" in source_detail
    )
    if not should_override:
        return None
    return source_selection.centene.seed_override(sys.modules[__name__], seed_row_by_field)


def _amerihealth_caritas_api_plan_code(api_base: str | None) -> str | None:
    parsed_api_base = urllib.parse.urlsplit(_canonical_base(api_base) or "")
    if parsed_api_base.netloc.lower() != "api-ext.amerihealthcaritas.com":
        return None
    path_match = re.fullmatch(
        r"/([^/]+)/provider-api",
        parsed_api_base.path.rstrip("/"),
        re.IGNORECASE,
    )
    return _clean_text(path_match.group(1)) if path_match else None


def _is_amerihealth_caritas_provider_api_base(api_base: str | None) -> bool:
    return bool(_amerihealth_caritas_api_plan_code(api_base))


def _amerihealth_caritas_plan_code(row: dict[str, Any]) -> str | None:
    api_plan_code = _amerihealth_caritas_api_plan_code(row.get("api_base"))
    if api_plan_code:
        return api_plan_code
    plan_name_key = _payer_alias_key(row.get("plan_name"))
    if plan_name_key in AMERIHEALTH_CARITAS_PLAN_CODES_BY_ALIAS:
        return AMERIHEALTH_CARITAS_PLAN_CODES_BY_ALIAS[plan_name_key]
    org_name_key = _payer_alias_key(row.get("org_name"))
    if org_name_key in AMERIHEALTH_CARITAS_PLAN_CODES_BY_ALIAS:
        return AMERIHEALTH_CARITAS_PLAN_CODES_BY_ALIAS[org_name_key]
    return None


def _amerihealth_caritas_provider_directory_base(plan_code: str) -> str:
    return f"{AMERIHEALTH_CARITAS_PROVIDER_API_PREFIX}/{plan_code}/provider-api"


def _amerihealth_caritas_override_metadata(
    seed_row: dict[str, Any],
    plan_code: str,
    alias_base: str,
    *,
    is_carrier_acquisition: bool,
) -> dict[str, Any]:
    """Build provenance while keeping carrier acquisition plan-neutral."""
    supported_resources = list(AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES)
    metadata = {
        "provider_directory_override": "amerihealth_caritas_api_ext_provider_api",
        "provider_directory_override_reason": (
            "AmeriHealth Caritas publishes plan-specific public Provider Directory FHIR bases "
            "at api-ext.amerihealthcaritas.com; seed rows can point at stale Availity or "
            "fhir.amerihealthcaritas.com paths."
        ),
        "provider_directory_previous_api_base": _clean_text(seed_row.get("api_base")),
        "provider_directory_confirmed_base": alias_base,
        "provider_directory_confirmed_metadata_url": f"{alias_base}/metadata",
        "provider_directory_confirmed_catalog_url": AMERIHEALTH_CARITAS_DOC_URL,
        "provider_directory_plan_code": (None if is_carrier_acquisition else plan_code),
        "provider_directory_supported_resources": supported_resources,
        "provider_directory_fully_enumerable_resources": (supported_resources if is_carrier_acquisition else []),
        "provider_directory_coverage_mode": ("carrier_directory" if is_carrier_acquisition else "probe_only"),
        "provider_directory_acquisition_enabled": is_carrier_acquisition,
    }
    if not is_carrier_acquisition:
        metadata["provider_directory_acquisition_blocked_reason"] = (
            "Exhaustive equivalence with the 0900 carrier directory is not "
            "established; this plan alias remains catalog/probe-only."
        )
        return metadata
    metadata.update(
        {
            "provider_directory_directory_scope": "carrier",
            "provider_directory_plan_provenance_neutralized": True,
            "provider_directory_original_alias": {
                "plan_code": plan_code,
                "org_name": _clean_text(seed_row.get("org_name")),
                "plan_name": _clean_text(seed_row.get("plan_name")),
                "api_base": alias_base,
            },
        }
    )
    return metadata


def _amerihealth_caritas_provider_directory_override(seed_row_by_field: dict[str, Any]) -> dict[str, Any] | None:
    """Resolve a catalog alias without assigning graph rows to its product."""
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (_clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (_clean_text(seed_row_by_field.get("source_url")) or "").lower()
    org_name = (_clean_text(seed_row_by_field.get("org_name")) or "").lower()
    plan_code = _amerihealth_caritas_plan_code(seed_row_by_field)
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    should_override = plan_code and (
        _is_amerihealth_caritas_provider_api_base(api_base)
        or "amerihealth caritas" in org_name
        or api_host in {"apps.availity.com", "fhir.amerihealthcaritas.com"}
        or is_matching_host(portal_url, "amerihealthcaritas.com")
        or is_matching_host(source_url, "amerihealthcaritas.com")
    )
    if not should_override or source_selection.subject_token_fhir.is_api_base(api_base):
        return None
    provider_base = _amerihealth_caritas_provider_directory_base(plan_code)
    is_carrier_acquisition = plan_code == AMERIHEALTH_CARITAS_CARRIER_ACQUISITION_PLAN_CODE
    return {
        "api_base": provider_base,
        "canonical_api_base": provider_base,
        "org_name": (
            AMERIHEALTH_CARITAS_CARRIER_ORG_NAME
            if is_carrier_acquisition
            else _clean_text(seed_row_by_field.get("org_name"))
        ),
        "plan_name": (None if is_carrier_acquisition else _clean_text(seed_row_by_field.get("plan_name"))),
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": ("valid" if is_carrier_acquisition else "probe_only"),
        "endpoints": _source_override_endpoint_fields(provider_base),
        "metadata": _amerihealth_caritas_override_metadata(
            seed_row_by_field,
            plan_code,
            provider_base,
            is_carrier_acquisition=is_carrier_acquisition,
        ),
    }


def _molina_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (_clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (_clean_text(seed_row_by_field.get("source_url")) or "").lower()
    org_name = (_clean_text(seed_row_by_field.get("org_name")) or "").lower()
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    api_path = parsed_api_base.path.lower()
    should_override = (
        api_base in {MOLINA_DEVELOPER_PORTAL_URL, MOLINA_PROVIDER_DIRECTORY_BASE}
        or (api_host == "fhir.molinahealthcare.com" and api_path.rstrip("/") == "/provider-directory")
        or "developer.interop.molinahealthcare.com" in portal_url
        or "developer.interop.molinahealthcare.com" in source_url
        or ("molina" in org_name and api_base == MOLINA_DEVELOPER_PORTAL_URL)
    )
    if not should_override:
        return None
    return {
        "api_base": MOLINA_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": MOLINA_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": {
            **_source_override_endpoint_fields(MOLINA_PROVIDER_DIRECTORY_BASE),
            "endpoint_insurance_plan": (f"{MOLINA_PROVIDER_DIRECTORY_BASE}/InsurancePlan?status:not=entered-in-error"),
            "endpoint_healthcare_service": (f"{MOLINA_PROVIDER_DIRECTORY_BASE}/HealthcareService?name:missing=false"),
            "endpoint_endpoint": f"{MOLINA_PROVIDER_DIRECTORY_BASE}/Endpoint?_id:missing=false",
        },
        "metadata": {
            "provider_directory_override": "molina_interop_providerdirectory",
            "provider_directory_override_reason": (
                "Molina's developer portal documents a public Provider Directory API, while the "
                "working FHIR metadata base is api.interop.molinahealthcare.com/providerdirectory; "
                "seed and retest rows can point at the portal or stale fhir.molinahealthcare.com host."
            ),
            "provider_directory_previous_api_base": _clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": MOLINA_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_catalog_url": MOLINA_DEVELOPER_PORTAL_URL,
            "provider_directory_confirmed_metadata_url": MOLINA_PROVIDER_DIRECTORY_METADATA_URL,
            "provider_directory_supported_resources": list(DEFAULT_RESOURCES),
            "provider_directory_resource_probe_caveat": (
                "Capability metadata omits collection routes that require explicit search parameters; "
                "all configured resource types retain the shared acquisition and pagination checks."
            ),
        },
    }


def _uhc_provider_directory_override_metadata(
    source_row: dict[str, Any],
) -> dict[str, Any]:
    """Build acquisition metadata for the public Optum FLEX endpoint."""
    return {
        "provider_directory_override": "uhc_flex_optum_fhirpublic_r4",
        "provider_directory_override_reason": (
            "UnitedHealthcare publishes Provider Directory Core metadata under the Optum FLEX "
            "public R4 FHIR base; seed rows can point at the UHC interoperability landing page."
        ),
        "provider_directory_previous_api_base": _clean_text(source_row.get("api_base")),
        "provider_directory_confirmed_base": UHC_PROVIDER_DIRECTORY_BASE,
        "provider_directory_confirmed_catalog_url": UHC_INTEROPERABILITY_APIS_URL,
        "provider_directory_confirmed_metadata_url": UHC_PROVIDER_DIRECTORY_METADATA_URL,
        "provider_directory_resource_page_count_caps": {"InsurancePlan": 1},
        "provider_directory_supported_resources": list(UHC_SUPPORTED_RESOURCES),
        "provider_directory_fully_enumerable_resources": list(UHC_SUPPORTED_RESOURCES),
        "provider_directory_coverage_mode": "carrier_directory",
        "provider_directory_directory_scope": "carrier",
        "provider_directory_acquisition_enabled": True,
        "provider_directory_expected_nonempty_resources": sorted(STATE_EXPECTED_NONEMPTY_RESOURCES),
    }


def _uhc_provider_directory_override(
    source_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Normalize UHC portal and stale hosts to the public FLEX base."""
    api_base = _canonical_base(source_row.get("api_base"))
    portal_url = (_clean_text(source_row.get("portal_url")) or "").lower()
    source_url = (_clean_text(source_row.get("source_url")) or "").lower()
    org_name = (_clean_text(source_row.get("org_name")) or "").lower()
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    api_path = parsed_api_base.path.lower()
    should_override = (
        api_base
        in {
            UHC_INTEROPERABILITY_APIS_URL,
            f"{UHC_INTEROPERABILITY_APIS_URL}/patient-access-api",
            UHC_PROVIDER_DIRECTORY_BASE,
        }
        or (api_host == "fhir.uhc.com" and api_path.rstrip("/") == "/v1/provider-directory")
        or "uhc.com/legal/interoperability-apis" in portal_url
        or "uhc.com/legal/interoperability-apis" in source_url
        or ("unitedhealthcare" in org_name and "uhc.com/legal/interoperability-apis" in (api_base or ""))
    )
    if not should_override:
        return None
    return {
        "api_base": UHC_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": UHC_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(UHC_PROVIDER_DIRECTORY_BASE),
        "metadata": _uhc_provider_directory_override_metadata(source_row),
    }


def _el_dorado_provider_directory_metadata(
    api_base: str | None,
) -> dict[str, Any]:
    """Record the current registered endpoint and bounded legacy evidence."""
    return {
        "provider_directory_override": ("el_dorado_registered_system_access_provider_directory"),
        "provider_directory_override_reason": (
            "The county's April 2026 documentation names the registered "
            "system-access endpoint. US-dev probes returned HTTP 200 for its "
            "CapabilityStatement and HTTP 401 for Practitioner. The older "
            "payer/provider-directory endpoint remains bounded evidence only."
        ),
        "provider_directory_previous_api_base": api_base,
        "provider_directory_confirmed_base": (EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE),
        "provider_directory_confirmed_metadata_url": (f"{EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE}/metadata"),
        "provider_directory_confirmed_catalog_url": (EL_DORADO_COUNTY_DEVELOPER_RESOURCES_URL),
        "provider_directory_confirmed_doc_url": (EL_DORADO_COUNTY_PROVIDER_DIRECTORY_DOCUMENT_URL),
        "provider_directory_documented_access_requirement": ("registration-approval"),
        "provider_directory_equivalent_api_bases": [EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE],
        "provider_directory_live_probe_checked_at": "2026-07-20",
        "provider_directory_documented_metadata_probe_status": 200,
        "provider_directory_documented_practitioner_probe_status": 401,
        "provider_directory_legacy_probe_base": (EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE),
        "provider_directory_legacy_metadata_probe_status": 200,
        "provider_directory_legacy_practitioner_probe_status": 200,
        "provider_directory_legacy_probe_scope": "bounded_only",
    }


def _el_dorado_provider_directory_override(
    source_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Prefer the registered county endpoint while preserving source identity."""
    api_base = _canonical_base(source_row.get("api_base"))
    if api_base not in {
        EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE,
        EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE,
    }:
        return None
    return {
        "api_base": EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE,
        "source_identity_api_base": (EL_DORADO_COUNTY_LEGACY_PROVIDER_DIRECTORY_BASE),
        "requires_registration": True,
        "auth_type": "oauth2",
        "last_validated_status": "auth_required",
        "endpoints": _source_override_endpoint_fields(EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE),
        "metadata": _el_dorado_provider_directory_metadata(api_base),
    }


def _michigan_provider_directory_override(
    source_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Normalize the Michigan relay and direct endpoint to its public upstream."""
    api_base = _canonical_base(source_row.get("api_base"))
    if api_base not in {
        INTEROPSTATION_MDHHS_PROVIDER_DIRECTORY_BASE,
        MICHIGAN_PROVIDER_DIRECTORY_BASE,
    }:
        return None
    return {
        "api_base": MICHIGAN_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": MICHIGAN_PROVIDER_DIRECTORY_BASE,
        "source_identity_api_base": INTEROPSTATION_MDHHS_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(MICHIGAN_PROVIDER_DIRECTORY_BASE),
        "metadata": michigan_provider_directory_metadata(_clean_text(source_row.get("api_base"))),
    }


def _washington_provider_directory_override(
    source_row: dict[str, Any],
) -> dict[str, Any] | None:
    """Keep Washington probeable without restarting its opaque cursor lineage."""
    api_base = _canonical_base(source_row.get("api_base"))
    if api_base != WASHINGTON_PROVIDER_DIRECTORY_BASE:
        return None
    return {
        "api_base": WASHINGTON_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": WASHINGTON_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(WASHINGTON_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "washington_probe_only",
            "provider_directory_override_reason": (
                "Washington exposes public FHIR samples, but its opaque HAPI cursor "
                "expires during full traversal and HealthcareService times out."
            ),
            "provider_directory_previous_api_base": _clean_text(source_row.get("api_base")),
            "provider_directory_confirmed_base": WASHINGTON_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_metadata_url": (f"{WASHINGTON_PROVIDER_DIRECTORY_BASE}/metadata"),
            "provider_directory_supported_resources": list(DEFAULT_RESOURCES),
            "provider_directory_fully_enumerable_resources": [],
            "provider_directory_coverage_mode": "probe_only",
            "provider_directory_acquisition_enabled": False,
            "provider_directory_acquisition_blocked_reason": (
                "Opaque cursors expire and restart from page one, checkpoint progress "
                "regresses, Bundle.total is unusable, and HealthcareService returns "
                "HTTP 504 even at _count=1. No exhaustive acquisition is verified."
            ),
        },
    }


def _state_public_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    return source_selection.state_public_provider_directory_override(sys.modules[__name__], seed_row_by_field)


def _maine_provider_directory_override(seed_row: dict[str, Any]) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row.get("api_base"))
    if api_base != MAINE_PROVIDER_DIRECTORY_BASE:
        return None
    return {
        "api_base": MAINE_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": MAINE_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(MAINE_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "maine_public_resource_subset",
            "provider_directory_override_reason": (
                "Maine exposes five Provider Directory collections anonymously while "
                "InsurancePlan, HealthcareService, and Endpoint remain access-gated."
            ),
            "provider_directory_previous_api_base": _clean_text(seed_row.get("api_base")),
            "provider_directory_confirmed_base": MAINE_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_metadata_url": (f"{MAINE_PROVIDER_DIRECTORY_BASE}/metadata"),
            "provider_directory_supported_resources": list(MAINE_SUPPORTED_RESOURCES),
            "provider_directory_expected_nonempty_resources": sorted(STATE_EXPECTED_NONEMPTY_RESOURCES),
            "provider_directory_resource_probe_caveat": (
                "Capability metadata advertises OAuth, but the configured five-resource "
                "subset is publicly readable; excluded collections return HTTP 403."
            ),
        },
    }


def _hap_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (_clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (_clean_text(seed_row_by_field.get("source_url")) or "").lower()
    org_key = _payer_alias_key(seed_row_by_field.get("org_name"))
    parsed_api_base = urllib.parse.urlsplit(api_base or "")
    api_host = parsed_api_base.netloc.lower()
    api_path = parsed_api_base.path.lower()
    should_override = (
        api_base in {HAP_PROVIDER_DIRECTORY_DOC_URL, HAP_PROVIDER_DIRECTORY_BASE}
        or (api_host == "api.hap.org" and api_path.rstrip("/") in {"/providerdirectoryapi", "/fhir/provider-directory"})
        or "api.hap.org/providerdirectoryapi" in portal_url
        or "api.hap.org/providerdirectoryapi" in source_url
        or org_key in {"hap", "health alliance plan"}
    )
    if not should_override:
        return None
    return {
        "api_base": HAP_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": HAP_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(HAP_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "hap_provider_directory_r4",
            "provider_directory_override_reason": (
                "HAP's developer portal publishes a public no-auth Provider Directory production "
                "base at provider-directory-r4.api.hap.org; seed rows can point at the docs page, "
                "a stale api.hap.org/fhir/provider-directory path, or contain only the HAP payer name."
            ),
            "provider_directory_previous_api_base": _clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": HAP_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_catalog_url": HAP_PROVIDER_DIRECTORY_DOC_URL,
            "provider_directory_confirmed_metadata_url": HAP_PROVIDER_DIRECTORY_METADATA_URL,
            "provider_directory_request_interval_seconds": 20,
            "provider_directory_supported_resources": [
                "InsurancePlan",
                "Location",
                "Organization",
                "Practitioner",
                "PractitionerRole",
            ],
        },
    }


def _has_exact_url_host(
    raw_text: str,
    expected_host: str,
    *,
    required_path_prefix: str = "",
) -> bool:
    """Return True when raw_text contains a URL or host token matching expected_host."""
    for raw_token in re.split(r"[\s(),;<>\"']+", raw_text):
        token = raw_token.rstrip(".,;:")
        if not token:
            continue
        candidate = token if "://" in token else f"https://{token}"
        try:
            parsed = urllib.parse.urlsplit(candidate)
        except ValueError:
            continue
        if (parsed.hostname or "").lower() != expected_host:
            continue
        if required_path_prefix and not parsed.path.lower().startswith(required_path_prefix):
            continue
        return True
    return False


def _humana_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (_clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (_clean_text(seed_row_by_field.get("source_url")) or "").lower()
    source_detail = (_clean_text(seed_row_by_field.get("source_detail")) or "").lower()
    should_override = (
        api_base == HUMANA_PROVIDER_DIRECTORY_BASE
        or api_base == humana.LEGACY_BASE
        or bool(api_base and api_base.startswith(f"{humana.LEGACY_BASE}/"))
        or any(
            _has_exact_url_host(url, "fhir.humana.com", required_path_prefix="/api") for url in (portal_url, source_url)
        )
        or ("humana" in source_detail and _has_exact_url_host(source_detail, "fhir.humana.com"))
    )
    if not should_override:
        return None
    return humana.gateway_override(sys.modules[__name__], seed_row_by_field)


def _iehp_provider_directory_override(seed_row: dict[str, Any]) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row.get("api_base"))
    org_name = (_clean_text(seed_row.get("org_name")) or "").lower()
    portal_url = (_clean_text(seed_row.get("portal_url")) or "").lower()
    source_url = (_clean_text(seed_row.get("source_url")) or "").lower()
    should_override = (
        bool(api_base and api_base.startswith(IEHP_PROVIDER_DIRECTORY_BASE))
        or "fhir.iehp.org/provider-directory" in portal_url
        or "fhir.iehp.org/provider-directory" in source_url
        or "inland empire health plan" in org_name
    )
    if not should_override:
        return None
    return {
        "api_base": IEHP_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": IEHP_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(IEHP_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "iehp_public_provider_directory",
            "provider_directory_override_reason": (
                "IEHP publishes one public R4 Provider Directory base; seed aliases can contain "
                "double-slash resource paths that return HTTP 400."
            ),
            "provider_directory_previous_api_base": _clean_text(seed_row.get("api_base")),
            "provider_directory_confirmed_base": IEHP_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_metadata_url": IEHP_PROVIDER_DIRECTORY_METADATA_URL,
            "provider_directory_supported_resources": [
                "HealthcareService",
                "InsurancePlan",
                "Location",
                "Organization",
                "Practitioner",
                "PractitionerRole",
            ],
        },
    }


def _scan_provider_directory_override(
    seed_row_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    api_base = _canonical_base(seed_row_by_field.get("api_base"))
    portal_url = (_clean_text(seed_row_by_field.get("portal_url")) or "").lower()
    source_url = (_clean_text(seed_row_by_field.get("source_url")) or "").lower()
    org_name = (_clean_text(seed_row_by_field.get("org_name")) or "").lower()
    should_override = (
        api_base in {SCAN_DEVELOPER_PORTAL_URL, SCAN_PROVIDER_DIRECTORY_BASE}
        or "developer.scanhealthplan.com" in portal_url
        or "developer.scanhealthplan.com" in source_url
        or ("scan health plan" in org_name and "developer.scanhealthplan.com" in (api_base or ""))
    )
    if not should_override:
        return None
    return {
        "api_base": SCAN_PROVIDER_DIRECTORY_BASE,
        "canonical_api_base": SCAN_PROVIDER_DIRECTORY_BASE,
        "requires_registration": False,
        "auth_type": "none",
        "last_validated_status": "valid",
        "endpoints": _source_override_endpoint_fields(SCAN_PROVIDER_DIRECTORY_BASE),
        "metadata": {
            "provider_directory_override": "scan_providerdirectory_intersystems",
            "provider_directory_override_reason": (
                "SCAN's developer portal embeds the Provider Directory OpenAPI spec with "
                "providerdirectory.scanhealthplan.com as the FHIR server."
            ),
            "provider_directory_previous_api_base": _clean_text(seed_row_by_field.get("api_base")),
            "provider_directory_confirmed_base": SCAN_PROVIDER_DIRECTORY_BASE,
            "provider_directory_confirmed_catalog_url": SCAN_DEVELOPER_PORTAL_URL,
            "provider_directory_confirmed_doc_url": SCAN_PROVIDER_DIRECTORY_DOC_URL,
            "provider_directory_coverage_mode": "probe_only",
            "provider_directory_fully_enumerable_resources": [],
            "provider_directory_acquisition_enabled": True,
            "provider_directory_expected_nonempty_resources": list(SCAN_EXPECTED_NONEMPTY_RESOURCES),
            LAST_UPDATED_PARTITION_METADATA_KEY: {
                "enabled": True,
                "resources": SCAN_LAST_UPDATED_PARTITION_RESOURCES,
            },
            "provider_directory_blocked_reason": (PROVIDER_DIRECTORY_PROBE_ONLY_BLOCKED_REASON),
        },
    }


def _source_seed_metadata(seed_row: dict[str, Any]) -> dict[str, Any]:
    metadata = {
        "external_seed_id": _clean_text(seed_row.get("id")),
        "note": _clean_text(seed_row.get("note")),
    }
    seed_metadata = _json_object(seed_row.get("metadata_json"))
    if seed_metadata:
        metadata.update(seed_metadata)
        metadata["external_seed_id"] = _clean_text(seed_row.get("id"))
        metadata["note"] = _clean_text(seed_row.get("note"))
    if _clean_text(seed_row.get("source")) == "amerihealth-caritas-developer-portal":
        metadata["provider_directory_replaces_stale_generic_api_bases"] = [AMERIHEALTH_CARITAS_STALE_GENERIC_BASE]
        metadata["provider_directory_confirmed_catalog_url"] = AMERIHEALTH_CARITAS_DOC_URL
    return metadata


def _source_seed_override(seed_row: dict[str, Any]) -> dict[str, Any] | None:
    override_builders = (
        _aetna_provider_directory_override,
        _alohr_provider_directory_override,
        _cigna_provider_directory_override,
        _caresource_provider_directory_override,
        _centene_provider_directory_override,
        _amerihealth_caritas_provider_directory_override,
        _molina_provider_directory_override,
        _uhc_provider_directory_override,
        _el_dorado_provider_directory_override,
        _michigan_provider_directory_override,
        _washington_provider_directory_override,
        _state_public_provider_directory_override,
        _maine_provider_directory_override,
        _hap_provider_directory_override,
        _humana_provider_directory_override,
        _iehp_provider_directory_override,
        _scan_provider_directory_override,
    )
    return next(
        (override for builder in override_builders if (override := builder(seed_row))),
        None,
    )


def _normalize_source_seed_base(
    seed_row: dict[str, Any],
    api_base: str | None,
    canonical_api_base: str | None,
    metadata: dict[str, Any],
    endpoint_overrides: dict[str, Any],
) -> tuple[str | None, str | None, dict[str, Any]]:
    parent_api_base = _resource_or_metadata_parent_base(api_base)
    if parent_api_base and _canonical_base(parent_api_base) != canonical_api_base:
        previous_api_base = api_base
        metadata.setdefault("provider_directory_previous_api_base", api_base)
        metadata["provider_directory_base_normalization"] = "resource_or_metadata_parent_base"
        metadata["provider_directory_confirmed_base"] = parent_api_base
        endpoint_overrides = _rebased_derived_endpoint_fields(
            seed_row,
            endpoint_overrides,
            previous_api_base,
            parent_api_base,
        )
        api_base = parent_api_base
        canonical_api_base = _canonical_base(parent_api_base)
    return api_base, canonical_api_base, endpoint_overrides


def _source_seed_endpoint_fields(seed_row: dict[str, Any], endpoint_overrides: dict[str, Any]) -> dict[str, str | None]:
    endpoint_fields = (
        "endpoint_insurance_plan",
        "endpoint_practitioner",
        "endpoint_practitioner_role",
        "endpoint_organization",
        "endpoint_organization_affiliation",
        "endpoint_location",
        "endpoint_healthcare_service",
        "endpoint_network",
        "endpoint_endpoint",
    )
    return {
        field_name: _clean_text(
            endpoint_overrides.get(field_name) if field_name in endpoint_overrides else seed_row.get(field_name)
        )
        for field_name in endpoint_fields
    }


def _source_seed_direct_fields(seed_row: dict[str, Any]) -> dict[str, Any]:
    clean_field_by_output = {
        "fhir_version": "fhir_version",
        "compliance_flag": "compliance_flag",
        "violation_type": "violation_type",
        "violation_detail": "violation_detail",
        "data_quality_flag": "data_quality_flag",
        "data_quality_sample_npi": "data_quality_sample_npi",
        "data_quality_practitioner_count": "data_quality_practitioner_count",
        "data_quality_checked": "data_quality_checked",
        "seed_source": "source",
        "seed_source_detail": "source_detail",
        "seed_source_url": "source_url",
        "seed_source_date": "source_date",
        "seed_row_id": "id",
        "id_provider_alt": "id_provider_alt",
        "team_status": "team_status",
    }
    bool_fields = (
        "is_medicare_advantage",
        "is_medicaid_mco",
        "is_chip",
        "is_qhp",
    )
    return {
        **{
            output_name: _clean_text(seed_row.get(seed_name))
            for output_name, seed_name in clean_field_by_output.items()
        },
        **{field_name: _bool_from_seed(seed_row.get(field_name)) for field_name in bool_fields},
    }


def _source_seed_override_fields(seed_row: dict[str, Any], override: dict[str, Any] | None) -> dict[str, Any]:
    return {
        "org_name": (
            override.get("org_name")
            if override and "org_name" in override
            else _clean_text(seed_row.get("org_name")) or "Unknown payer"
        ),
        "plan_name": (
            override.get("plan_name")
            if override and "plan_name" in override
            else _clean_text(seed_row.get("plan_name"))
        ),
        "requires_registration": (
            bool(override["requires_registration"])
            if override and "requires_registration" in override
            else bool(_bool_from_seed(seed_row.get("requires_registration")))
        ),
        "requires_api_key": (
            bool(override["requires_api_key"])
            if override and "requires_api_key" in override
            else bool(_bool_from_seed(seed_row.get("requires_api_key")))
        ),
        "auth_type": (override.get("auth_type") if override else _clean_text(seed_row.get("auth_type"))),
        "last_validated_status": (
            _clean_text(override.get("last_validated_status"))
            if override and "last_validated_status" in override
            else _clean_text(seed_row.get("last_validated_status"))
        ),
    }


def _source_row_from_seed(seed_row: dict[str, Any]) -> dict[str, Any]:
    """Run the source row from seed step within provider-directory ingestion."""
    now = _now()
    api_base = _clean_text(seed_row.get("api_base"))
    canonical_api_base = _canonical_base(api_base)
    metadata = _source_seed_metadata(seed_row)
    override = _source_seed_override(seed_row)
    if override:
        api_base = override["api_base"]
        canonical_api_base = override["canonical_api_base"]
        metadata = {**metadata, **override["metadata"]}
    endpoint_overrides = override.get("endpoints", {}) if override else {}
    api_base, canonical_api_base, endpoint_overrides = _normalize_source_seed_base(
        seed_row, api_base, canonical_api_base, metadata, endpoint_overrides
    )
    source_identity_api_base = (override.get("source_identity_api_base") if override else None) or api_base
    source_id = _stable_source_id(
        {
            **seed_row,
            "api_base": source_identity_api_base,
        }
    )
    return {
        "source_id": source_id,
        "org_tin": _clean_text(seed_row.get("org_tin")),
        **_source_seed_override_fields(seed_row, override),
        "portal_url": _clean_text(seed_row.get("portal_url")),
        "api_base": api_base,
        "canonical_api_base": canonical_api_base,
        **_source_seed_endpoint_fields(seed_row, endpoint_overrides),
        "last_validated": _clean_text(seed_row.get("last_validated")),
        **_source_seed_direct_fields(seed_row),
        "metadata_json": metadata,
        "created_at": now,
        "updated_at": now,
    }


def _resource_id(resource: dict[str, Any]) -> str:
    raw = _clean_text(resource.get("id"))
    if raw:
        return raw[:256]
    digest = hashlib.sha256(json.dumps(resource, sort_keys=True, default=str).encode("utf-8")).hexdigest()
    return f"generated-{digest[:48]}"


def _codings(values: Any) -> list[dict[str, Any]]:
    coding_rows: list[dict[str, Any]] = []
    if isinstance(values, dict):
        values = [values]
    if not isinstance(values, list):
        return coding_rows
    for value in values:
        if not isinstance(value, dict):
            continue
        concept_items: list[dict[str, Any]] = []
        for coding in value.get("coding") or []:
            if not isinstance(coding, dict):
                continue
            coding_item_by_field = {
                "system": _clean_text(coding.get("system")),
                "code": _clean_text(coding.get("code")),
                "display": _clean_text(coding.get("display")),
            }
            if any(coding_item_by_field.values()):
                concept_items.append(coding_item_by_field)
        text = _clean_text(value.get("text"))
        if text:
            if concept_items:
                concept_items[0]["text"] = text
            else:
                concept_items.append({"text": text})
        coding_rows.extend(concept_items)
    return coding_rows


def _references(values: Any) -> list[str]:
    if isinstance(values, dict):
        values = [values]
    refs: list[str] = []
    if not isinstance(values, list):
        return refs
    for value in values:
        if not isinstance(value, dict):
            continue
        ref = _clean_text(value.get("reference"))
        if ref:
            refs.append(ref)
    return refs


def _extension_references(resource: dict[str, Any], *extension_urls: str) -> list[str]:
    """Collect references from matching FHIR extensions, including nested extensions."""

    expected_urls = {url.strip().rstrip("/").lower() for url in extension_urls if url.strip()}
    references: list[str] = []

    def visit(raw_extensions: Any) -> None:
        """Append matching references while recursively traversing extensions."""

        extensions = [raw_extensions] if isinstance(raw_extensions, dict) else raw_extensions
        if not isinstance(extensions, list):
            return
        for extension in extensions:
            if not isinstance(extension, dict):
                continue
            extension_url = (_clean_text(extension.get("url")) or "").split("|", 1)[0]
            if extension_url.rstrip("/").lower() in expected_urls:
                references.extend(_references(extension.get("valueReference")))
            visit(extension.get("extension"))

    visit(resource.get("extension"))
    return list(dict.fromkeys(references))


def _organization_reference_identity(reference: str) -> str | None:
    """Return a stable identity for relative or absolute Organization references."""

    path_segments = [
        urllib.parse.unquote(segment) for segment in urllib.parse.urlsplit(reference).path.split("/") if segment
    ]
    for index, segment in enumerate(path_segments[:-1]):
        if segment.lower() != "organization":
            continue
        resource_id = path_segments[index + 1]
        if re.fullmatch(r"[A-Za-z0-9\-.]{1,64}", resource_id):
            return f"organization/{resource_id}"
    return None


def _network_references(resource: dict[str, Any]) -> list[str]:
    """Read and logically deduplicate PractitionerRole Plan-Net networks."""

    extension_references = [
        reference
        for reference in _extension_references(
            resource,
            *PLAN_NET_NETWORK_REFERENCE_EXTENSION_URLS,
        )
        if _organization_reference_identity(reference) is not None
    ]
    references: list[str] = []
    seen_identities: set[str] = set()
    for reference in _references(resource.get("network")) + extension_references:
        identity = _organization_reference_identity(reference) or f"raw:{reference}"
        if identity in seen_identities:
            continue
        seen_identities.add(identity)
        references.append(reference)
    return references


def _plan_net_accepting_patient_entry(extension: Any) -> dict[str, str] | None:
    """Normalize one Plan-Net NewPatients extension into its safe stored fields."""

    if not isinstance(extension, dict):
        return None
    extension_url = (_clean_text(extension.get("url")) or "").split("|", 1)[0]
    if extension_url.rstrip("/").lower() not in PLAN_NET_NEW_PATIENTS_EXTENSION_URLS:
        return None
    accepting_patient_code: str | None = None
    network_reference: str | None = None
    for nested_extension in extension.get("extension") or []:
        if not isinstance(nested_extension, dict):
            continue
        nested_url = _clean_text(nested_extension.get("url"))
        if nested_url == "acceptingPatients":
            codeable_concept = nested_extension.get("valueCodeableConcept")
            codings = codeable_concept.get("coding") if isinstance(codeable_concept, dict) else []
            for coding in codings or []:
                if not isinstance(coding, dict):
                    continue
                code = (_clean_text(coding.get("code")) or "").lower()
                if code in PLAN_NET_ACCEPTING_PATIENTS_CODES:
                    accepting_patient_code = code
                    break
        elif nested_url == "fromNetwork":
            network_reference = _first_reference(nested_extension.get("valueReference"))
    if not accepting_patient_code:
        return None
    normalized_entry_dict = {"code": accepting_patient_code}
    if network_reference:
        normalized_entry_dict["from_network_ref"] = network_reference
    return normalized_entry_dict


def _plan_net_accepting_patients(resource: dict[str, Any]) -> list[dict[str, str]]:
    """Return normalized Plan-Net NewPatients values without retaining arbitrary extensions."""

    return [
        normalized_entry
        for extension in resource.get("extension") or []
        if (normalized_entry := _plan_net_accepting_patient_entry(extension)) is not None
    ]


def _normalize_identifier_record(identifier: Any) -> dict[str, Any] | None:
    if not isinstance(identifier, dict):
        return None
    period = identifier.get("period") if isinstance(identifier.get("period"), dict) else {}
    identifier_map = {
        "use": _clean_text(identifier.get("use")),
        "type_codes": _codings(identifier.get("type")),
        "system": _clean_text(identifier.get("system")),
        "value": _clean_text(identifier.get("value")),
        "period_start": _clean_text(period.get("start")),
        "period_end": _clean_text(period.get("end")),
        "assigner_ref": _first_reference(identifier.get("assigner")),
        "assigner_display": _clean_text(
            identifier.get("assigner", {}).get("display") if isinstance(identifier.get("assigner"), dict) else None
        ),
    }
    return {key: value for key, value in identifier_map.items() if value not in (None, [], {})} or None


def _normalized_identifiers(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    return [normalized for identifier in value if (normalized := _normalize_identifier_record(identifier)) is not None]


def _normalized_insurance_plan_backbones(resource: dict[str, Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for plan in resource.get("plan") or []:
        if not isinstance(plan, dict):
            continue
        rows.append(
            {
                "identifiers": _normalized_identifiers(plan.get("identifier")),
                "type_codes": _codings(plan.get("type")),
                "coverage_area_refs": _references(plan.get("coverageArea")),
                "network_refs": _references(plan.get("network")),
            }
        )
    return rows


def _normalized_quantity(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    quantity_map = {
        "value": value.get("value"),
        "comparator": _clean_text(value.get("comparator")),
        "unit": _clean_text(value.get("unit")),
        "system": _clean_text(value.get("system")),
        "code": _clean_text(value.get("code")),
    }
    return {key: quantity_value for key, quantity_value in quantity_map.items() if quantity_value is not None} or None


def _normalized_insurance_plan_benefits(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    benefits: list[dict[str, Any]] = []
    for benefit in value:
        if not isinstance(benefit, dict):
            continue
        limits = []
        for limit in benefit.get("limit") or []:
            if not isinstance(limit, dict):
                continue
            limits.append(
                {
                    "value": _normalized_quantity(limit.get("value")),
                    "code_codes": _codings(limit.get("code")),
                }
            )
        benefits.append(
            {
                "type_codes": _codings(benefit.get("type")),
                "requirement": _clean_text(benefit.get("requirement")),
                "limits": limits,
            }
        )
    return benefits


def _normalized_insurance_plan_coverage(resource: dict[str, Any]) -> list[dict[str, Any]]:
    coverage_rows: list[dict[str, Any]] = []
    for coverage in resource.get("coverage") or []:
        if not isinstance(coverage, dict):
            continue
        coverage_rows.append(
            {
                "type_codes": _codings(coverage.get("type")),
                "network_refs": _references(coverage.get("network")),
                "benefits": _normalized_insurance_plan_benefits(coverage.get("benefit")),
            }
        )
    return coverage_rows


def _extension_url(extension: dict[str, Any]) -> str:
    return (_clean_text(extension.get("url")) or "").split("|", 1)[0].rstrip("/").lower()


def _reviewed_telehealth(resource: dict[str, Any]) -> list[dict[str, Any]]:
    from process.telehealth_location_modality import reviewed_telehealth_entries

    return reviewed_telehealth_entries(
        resource,
        extension_url_fn=_extension_url,
        codings_fn=_codings,
        clean_text_fn=_clean_text,
        telehealth_urls=REVIEWED_TELEHEALTH_EXTENSION_URLS,
        delivery_method_urls=PLAN_NET_DELIVERY_METHOD_EXTENSION_URLS,
    )


def _reviewed_boolean_extension(
    resource: dict[str, Any],
    extension_urls: frozenset[str],
) -> bool | None:
    values = {
        extension["valueBoolean"]
        for extension in resource.get("extension") or []
        if isinstance(extension, dict)
        and _extension_url(extension) in extension_urls
        and isinstance(extension.get("valueBoolean"), bool)
    }
    return next(iter(values)) if len(values) == 1 else None


def _practitioner_role_completeness_fields(
    resource: dict[str, Any],
) -> dict[str, Any]:
    new_patient_entries = _plan_net_accepting_patients(resource)
    return {
        "accepting_patients": new_patient_entries,
        "available_time": [entry for entry in resource.get("availableTime") or [] if isinstance(entry, dict)],
        "not_available": [entry for entry in resource.get("notAvailable") or [] if isinstance(entry, dict)],
        "availability_exceptions": _clean_text(resource.get("availabilityExceptions")),
        "new_patient_acceptance": new_patient_entries,
        "telehealth": _reviewed_telehealth(resource),
        "accepting_medicaid": _reviewed_boolean_extension(
            resource,
            REVIEWED_ACCEPTING_MEDICAID_EXTENSION_URLS,
        ),
    }


def _first_reference(value: Any) -> str | None:
    refs = _references(value)
    return refs[0] if refs else None


def _resource_npi(resource: dict[str, Any], *, source_id: str, allow_id_fallback: bool = True) -> int | None:
    resource_id = _resource_id(resource) if allow_id_fallback and source_id != CMS_NPD_SOURCE_ID else None
    return _policy_resource_npi(resource, source_id=source_id, resource_id=resource_id)


def _npi(resource: dict[str, Any]) -> int | None:
    """Retain the identifier-only helper for existing legacy callers."""
    return _resource_npi(resource, source_id="", allow_id_fallback=False)


def _telecom(resource: dict[str, Any]) -> list[dict[str, Any]]:
    telecom = resource.get("telecom") or []
    return [item for item in telecom if isinstance(item, dict)]


def _string_list(raw_values: Any) -> list[str]:
    if raw_values is None:
        return []
    if isinstance(raw_values, str):
        raw_values = [raw_values]
    if not isinstance(raw_values, list):
        return []
    return [text for item in raw_values if (text := _clean_text(item))]


def _phone(telecom: list[dict[str, Any]], *, system: str = "phone") -> str | None:
    for item in telecom:
        if _clean_text(item.get("system")) == system:
            return _clean_text(item.get("value"))
    return None


def _fax(telecom: list[dict[str, Any]]) -> str | None:
    return _phone(telecom, system="fax")


def _location_contact_fields(
    telephone_number: str | None,
    fax_number: str | None,
    country_code: str | None,
) -> dict[str, str | None]:
    canonical = canonicalize_contact_batch([(telephone_number, fax_number, country_code)])[0]
    phone_number = canonical.get("phone_number")
    fax_number_digits = canonical.get("fax_number_digits") or canonical.get("fax_number")
    phone_extension = canonical.get("phone_extension")
    fax_extension = canonical.get("fax_extension")
    return {
        "phone_number": phone_number if isinstance(phone_number, str) else None,
        "fax_number_digits": fax_number_digits if isinstance(fax_number_digits, str) else None,
        "phone_extension": phone_extension if isinstance(phone_extension, str) else None,
        "fax_extension": fax_extension if isinstance(fax_extension, str) else None,
    }


def _attach_location_contact_fields(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not rows:
        return rows
    canonical_rows = canonicalize_contact_batch(
        (
            row.get("telephone_number"),
            row.get("fax_number"),
            row.get("country_code") or "US",
        )
        for row in rows
    )
    for row, canonical in zip(rows, canonical_rows):
        phone_number = canonical.get("phone_number")
        fax_number_digits = canonical.get("fax_number_digits") or canonical.get("fax_number")
        phone_extension = canonical.get("phone_extension")
        fax_extension = canonical.get("fax_extension")
        row["phone_number"] = phone_number if isinstance(phone_number, str) else None
        row["fax_number_digits"] = fax_number_digits if isinstance(fax_number_digits, str) else None
        row["phone_extension"] = phone_extension if isinstance(phone_extension, str) else None
        row["fax_extension"] = fax_extension if isinstance(fax_extension, str) else None
    return rows


def _has_missing_location_contact_fields(rows: list[dict[str, Any]]) -> bool:
    contact_keys = ("phone_number", "phone_extension", "fax_number_digits", "fax_extension")
    return any(
        (row.get("telephone_number") or row.get("fax_number")) and any(key not in row for key in contact_keys)
        for row in rows
    )


def _contact_main_expr(expr: str) -> str:
    extension_pattern = "'[[:space:]]*(extension|ext\\.?|;ext=|#|x)[[:space:]]*[0-9]{1,16}[[:space:]]*$'"
    return f"regexp_replace(COALESCE({expr}, ''), {extension_pattern}, '', 'i')"


def _contact_digits_expr(expr: str) -> str:
    return f"regexp_replace({_contact_main_expr(expr)}, '[^0-9]', '', 'g')"


def _contact_country_key_expr(expr: str) -> str:
    return f"regexp_replace(upper(COALESCE({expr}, '')), '[^A-Z]', '', 'g')"


def _canonical_contact_number_expr(expr: str, country_expr: str = "country_code") -> str:
    digits = _contact_digits_expr(expr)
    country_key = _contact_country_key_expr(country_expr)
    default_us = f"({country_key} = '' OR {country_key} IN ('US', 'USA', 'UNITEDSTATES', 'UNITEDSTATESOFAMERICA'))"
    main = _contact_main_expr(expr)
    return (
        "CASE "
        f"WHEN {default_us} AND length({digits}) = 10 THEN {digits} "
        f"WHEN {default_us} AND length({digits}) = 11 AND left({digits}, 1) = '1' "
        f"THEN substring({digits} from 2) "
        f"WHEN BTRIM({main}) LIKE '+%' AND length({digits}) BETWEEN 8 AND 15 THEN {digits} "
        "ELSE NULL::varchar END"
    )


def _contact_pair_sql_context(
    context_prefix: str,
    telephone_expr: str,
    fax_expr: str,
    country_expr: str,
) -> dict[str, str]:
    """Build canonical phone and fax expressions for one SQL contact source."""
    return {
        f"{context_prefix}_phone_number_expr": _canonical_contact_number_expr(
            telephone_expr,
            country_expr,
        ),
        f"{context_prefix}_fax_number_expr": _canonical_contact_number_expr(
            fax_expr,
            country_expr,
        ),
    }


def _contact_extension_expr(expr: str) -> str:
    extension_pattern = "'(extension|ext\\.?|;ext=|#|x)[[:space:]]*[0-9]{1,16}[[:space:]]*$'"
    extract_pattern = "'^.*(extension|ext\\.?|;ext=|#|x)[[:space:]]*([0-9]{1,16})[[:space:]]*$'"
    return (
        "CASE "
        f"WHEN COALESCE({expr}, '') ~* {extension_pattern} "
        f"THEN NULLIF(regexp_replace(COALESCE({expr}, ''), {extract_pattern}, '\\2', 'i'), '')::varchar "
        "ELSE NULL::varchar END"
    )


def _name(resource: dict[str, Any]) -> tuple[str | None, list[str], str | None]:
    names = resource.get("name")
    if isinstance(names, dict):
        names = [names]
    if not isinstance(names, list) or not names:
        return None, [], _clean_text(resource.get("name"))
    first = next((item for item in names if isinstance(item, dict)), None)
    if not first:
        return None, [], None
    family = _clean_text(first.get("family"))
    given_names = [str(value) for value in first.get("given") or [] if _clean_text(value)]
    text = _clean_text(first.get("text"))
    if not text:
        parts = given_names + ([family] if family else [])
        text = " ".join(parts) if parts else None
    return family, given_names, text


def _profile_text(value: Any, *, max_length: int = 2048) -> str | None:
    text = _clean_text(value)
    return text[:max_length] if text else None


def _derived_age(
    birth_date_value: Any,
    *,
    as_of: datetime.date,
) -> tuple[int | None, str | None]:
    birth_date_text = _clean_text(birth_date_value)
    if not birth_date_text or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", birth_date_text):
        return None, None
    try:
        birth_date = datetime.date.fromisoformat(birth_date_text)
    except ValueError:
        return None, None
    age_years = as_of.year - birth_date.year - ((as_of.month, as_of.day) < (birth_date.month, birth_date.day))
    if not MIN_CREDIBLE_PROVIDER_AGE_YEARS <= age_years <= MAX_CREDIBLE_PROVIDER_AGE_YEARS:
        return None, None
    return age_years, as_of.isoformat()


def _full_fhir_date(value: Any) -> datetime.date | None:
    date_text = _clean_text(value)
    if not date_text:
        return None
    matched = re.match(r"^(\d{4}-\d{2}-\d{2})(?:$|T)", date_text)
    if not matched:
        return None
    try:
        return datetime.date.fromisoformat(matched.group(1))
    except ValueError:
        return None


def _derived_years_of_practice(
    qualification_value: Any,
    *,
    as_of: datetime.date,
    birth_date_value: Any = None,
) -> tuple[int | None, str | None, str | None, str | None]:
    if not isinstance(qualification_value, list):
        return None, None, None, None
    birth_date = _full_fhir_date(birth_date_value)
    candidate_start_dates: list[datetime.date] = []
    for qualification in qualification_value:
        if not isinstance(qualification, dict):
            continue
        period = qualification.get("period")
        if not isinstance(period, dict):
            continue
        start_date = _full_fhir_date(period.get("start"))
        if start_date is None or start_date > as_of:
            continue
        if birth_date is not None:
            age_at_start = (
                start_date.year
                - birth_date.year
                - ((start_date.month, start_date.day) < (birth_date.month, birth_date.day))
            )
            if age_at_start < 16:
                continue
        candidate_start_dates.append(start_date)
    if not candidate_start_dates:
        return None, None, None, None
    earliest_start = min(candidate_start_dates)
    years = as_of.year - earliest_start.year - ((as_of.month, as_of.day) < (earliest_start.month, earliest_start.day))
    if not 0 <= years <= 80:
        return None, None, None, None
    return (
        years,
        as_of.isoformat(),
        "FHIR Practitioner.qualification.period.start",
        earliest_start.isoformat(),
    )


def _practitioner_derived_profile_fields(
    resource: dict[str, Any],
    *,
    as_of: datetime.date,
) -> dict[str, Any]:
    """Return privacy-safe age and estimated practice-tenure fields."""
    age_years, age_as_of = _derived_age(
        resource.get("birthDate"),
        as_of=as_of,
    )
    (
        years_of_practice,
        years_of_practice_as_of,
        years_of_practice_basis,
        years_of_practice_start_date,
    ) = _derived_years_of_practice(
        resource.get("qualification"),
        as_of=as_of,
        birth_date_value=resource.get("birthDate"),
    )
    return {
        "age_years": age_years,
        "age_as_of": age_as_of,
        "years_of_practice": years_of_practice,
        "years_of_practice_as_of": years_of_practice_as_of,
        "years_of_practice_basis": years_of_practice_basis,
        "years_of_practice_start_date": years_of_practice_start_date,
    }


def _normalized_human_names(name_value: Any) -> list[dict[str, Any]]:
    names = [name_value] if isinstance(name_value, dict) else name_value
    if not isinstance(names, list):
        return []
    normalized_names: list[dict[str, Any]] = []
    for name in names:
        if not isinstance(name, dict):
            continue
        period = name.get("period") if isinstance(name.get("period"), dict) else {}
        profile_by_field = {
            "use": _profile_text(name.get("use"), max_length=32),
            "text": _profile_text(name.get("text"), max_length=512),
            "family": _profile_text(name.get("family"), max_length=256),
            "given": [
                text for given_value in name.get("given") or [] if (text := _profile_text(given_value, max_length=256))
            ],
            "prefix": [
                text
                for prefix_value in name.get("prefix") or []
                if (text := _profile_text(prefix_value, max_length=64))
            ],
            "suffix": [
                text
                for suffix_value in name.get("suffix") or []
                if (text := _profile_text(suffix_value, max_length=64))
            ],
            "period_start": _profile_text(period.get("start"), max_length=64),
            "period_end": _profile_text(period.get("end"), max_length=64),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            normalized_names.append(cleaned_by_field)
    return normalized_names


def _normalized_fhir_addresses(address_value: Any) -> list[dict[str, Any]]:
    addresses = [address_value] if isinstance(address_value, dict) else address_value
    if not isinstance(addresses, list):
        return []
    normalized_addresses: list[dict[str, Any]] = []
    for address in addresses:
        if not isinstance(address, dict):
            continue
        period = address.get("period") if isinstance(address.get("period"), dict) else {}
        profile_by_field = {
            "use": _profile_text(address.get("use"), max_length=32),
            "type": _profile_text(address.get("type"), max_length=32),
            "text": _profile_text(address.get("text"), max_length=1024),
            "line": [
                text for line_value in address.get("line") or [] if (text := _profile_text(line_value, max_length=512))
            ],
            "city": _profile_text(address.get("city"), max_length=256),
            "district": _profile_text(address.get("district"), max_length=256),
            "state": _profile_text(address.get("state"), max_length=128),
            "postal_code": _profile_text(address.get("postalCode"), max_length=32),
            "country": _profile_text(address.get("country"), max_length=128),
            "period_start": _profile_text(period.get("start"), max_length=64),
            "period_end": _profile_text(period.get("end"), max_length=64),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            normalized_addresses.append(cleaned_by_field)
    return normalized_addresses


def _normalized_qualifications(qualification_value: Any) -> list[dict[str, Any]]:
    if not isinstance(qualification_value, list):
        return []
    qualifications: list[dict[str, Any]] = []
    for qualification in qualification_value:
        if not isinstance(qualification, dict):
            continue
        period = qualification.get("period") if isinstance(qualification.get("period"), dict) else {}
        issuer = qualification.get("issuer") if isinstance(qualification.get("issuer"), dict) else {}
        profile_by_field = {
            "identifiers": _normalized_identifiers(qualification.get("identifier")),
            "code_codes": _codings(qualification.get("code")),
            "code_text": _profile_text(
                qualification.get("code", {}).get("text") if isinstance(qualification.get("code"), dict) else None,
                max_length=512,
            ),
            "period_start": _profile_text(period.get("start"), max_length=64),
            "period_end": _profile_text(period.get("end"), max_length=64),
            "issuer_ref": _profile_text(issuer.get("reference"), max_length=2048),
            "issuer_display": _profile_text(issuer.get("display"), max_length=512),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            qualifications.append(cleaned_by_field)
    return qualifications


def _normalized_communications(value: Any) -> list[dict[str, Any]]:
    communications = [value] if isinstance(value, dict) else value
    if not isinstance(communications, list):
        return []
    normalized_communications: list[dict[str, Any]] = []
    for communication in communications:
        if not isinstance(communication, dict):
            continue
        concept = communication.get("language") if isinstance(communication.get("language"), dict) else communication
        profile_by_field = {
            "codes": _codings(concept),
            "text": _profile_text(concept.get("text"), max_length=256),
            "preferred": communication.get("preferred") if isinstance(communication.get("preferred"), bool) else None,
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            normalized_communications.append(cleaned_by_field)
    return normalized_communications


def _safe_profile_photo_url(value: Any) -> str | None:
    url = _profile_text(value, max_length=2048)
    if not url:
        return None
    parsed = urllib.parse.urlsplit(url)
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        return None
    return url


def _normalized_photo_metadata(value: Any) -> list[dict[str, Any]]:
    attachments = [value] if isinstance(value, dict) else value
    if not isinstance(attachments, list):
        return []
    photos: list[dict[str, Any]] = []
    for attachment in attachments:
        if not isinstance(attachment, dict):
            continue
        profile_by_field = {
            "content_type": _profile_text(attachment.get("contentType"), max_length=128),
            "language": _profile_text(attachment.get("language"), max_length=64),
            "url": _safe_profile_photo_url(attachment.get("url")),
            "title": _profile_text(attachment.get("title"), max_length=512),
            "creation": _profile_text(attachment.get("creation"), max_length=64),
            "size": attachment.get("size")
            if isinstance(attachment.get("size"), int) and 0 <= attachment["size"] <= 100_000_000
            else None,
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            photos.append(cleaned_by_field)
    return photos


def _normalized_organization_contacts(value: Any) -> list[dict[str, Any]]:
    contacts = [value] if isinstance(value, dict) else value
    if not isinstance(contacts, list):
        return []
    normalized_contacts: list[dict[str, Any]] = []
    for contact in contacts:
        if not isinstance(contact, dict):
            continue
        profile_by_field = {
            "purpose_codes": _codings(contact.get("purpose")),
            "name": _normalized_human_names(contact.get("name")),
            "telecom": [item for item in contact.get("telecom") or [] if isinstance(item, dict)],
            "address": _normalized_fhir_addresses(contact.get("address")),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            normalized_contacts.append(cleaned_by_field)
    return normalized_contacts


def _normalized_service_eligibility(value: Any) -> list[dict[str, Any]]:
    eligibility = [value] if isinstance(value, dict) else value
    if not isinstance(eligibility, list):
        return []
    rows: list[dict[str, Any]] = []
    for entry in eligibility:
        if not isinstance(entry, dict):
            continue
        profile_by_field = {
            "code_codes": _codings(entry.get("code")),
            "comment": _profile_text(entry.get("comment"), max_length=2048),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            rows.append(cleaned_by_field)
    return rows


def _administrative_gender(resource: dict[str, Any]) -> str | None:
    gender = _clean_text(resource.get("gender"))
    return gender if gender in {"male", "female", "other", "unknown"} else None


def _period(resource: dict[str, Any]) -> tuple[str | None, str | None]:
    period = resource.get("period")
    if not isinstance(period, dict):
        return None, None
    return _clean_text(period.get("start")), _clean_text(period.get("end"))


def _address(resource: dict[str, Any]) -> dict[str, Any]:
    addresses = resource.get("address")
    if isinstance(addresses, dict):
        addresses = [addresses]
    first = next((address_entry for address_entry in addresses or [] if isinstance(address_entry, dict)), {})
    lines = [
        str(address_line_value).strip()
        for address_line_value in first.get("line") or []
        if _clean_text(address_line_value)
    ]
    postal_code = _clean_text(first.get("postalCode"))
    zip5 = None
    if postal_code:
        match = ZIP5_RE.search(postal_code)
        zip5 = match.group(1) if match else None
    city = _clean_text(first.get("city"))
    raw_state = _clean_text(first.get("state"))
    state = _normalize_state_name(raw_state)
    state_code = _normalize_state_code(raw_state)
    country_code = _normalize_country_code(first.get("country"))
    position = resource.get("position") if isinstance(resource.get("position"), dict) else {}
    latitude, longitude = _normalize_fhir_position(position, country_code=country_code)
    return {
        "first_line": lines[0] if lines else None,
        "second_line": lines[1] if len(lines) > 1 else None,
        "city_name": city,
        "state_name": state,
        "state_code": state_code,
        "postal_code": postal_code,
        "zip5": zip5,
        "city_norm": city.upper() if city else None,
        "country_code": country_code,
        "latitude": latitude,
        "longitude": longitude,
        "address_json": first if first else None,
    }


def _capability_resource_support(
    capability_payload: Mapping[str, Any],
) -> tuple[list[str], dict[str, list[str]]]:
    """Extract advertised resource types and their search parameters."""
    rest_resources: list[str] = []
    search_params_by_resource: dict[str, list[str]] = {}
    for rest in capability_payload.get("rest") or []:
        if not isinstance(rest, dict):
            continue
        for resource in rest.get("resource") or []:
            if not isinstance(resource, dict):
                continue
            resource_type = _clean_text(resource.get("type"))
            if not resource_type:
                continue
            rest_resources.append(resource_type)
            names = [
                str(search_parameter.get("name"))
                for search_parameter in resource.get("searchParam") or []
                if isinstance(search_parameter, dict) and _clean_text(search_parameter.get("name"))
            ]
            search_params_by_resource[resource_type] = names
    return rest_resources, search_params_by_resource


def parse_capability(
    source_record: dict[str, Any],
    capability_payload: dict[str, Any],
    probe: dict[str, Any],
) -> dict[str, Any]:
    """Parse capability into normalized provider-directory records."""
    rest_resources, search_params_by_resource = _capability_resource_support(capability_payload)
    software = capability_payload.get("software") if isinstance(capability_payload.get("software"), dict) else {}
    implementation = (
        capability_payload.get("implementation") if isinstance(capability_payload.get("implementation"), dict) else {}
    )
    digest = hashlib.sha256(json.dumps(capability_payload, sort_keys=True, default=str).encode("utf-8")).hexdigest()
    return {
        "source_id": source_record["source_id"],
        "api_base": source_record.get("api_base"),
        "metadata_url": probe.get("url"),
        "probe_status": probe["status"],
        "http_status": probe.get("http_status"),
        "response_time_ms": probe.get("response_time_ms"),
        "resource_type": _clean_text(capability_payload.get("resourceType")),
        "fhir_version": _clean_text(capability_payload.get("fhirVersion")),
        "software_name": _clean_text(software.get("name")),
        "software_version": _clean_text(software.get("version")),
        "implementation_url": _clean_text(implementation.get("url")),
        "formats": capability_payload.get("format") or [],
        "supported_resources": sorted(set(rest_resources)),
        "search_params": search_params_by_resource,
        "auth_required": probe["status"] == "auth_required",
        "error": probe.get("error"),
        "capability_hash": digest,
        "probed_at": _now(),
        "run_id": probe.get("run_id"),
        "metadata_json": {
            "publisher": _clean_text(capability_payload.get("publisher")),
            "date": _clean_text(capability_payload.get("date")),
            "kind": _clean_text(capability_payload.get("kind")),
        },
    }


def _fhir_resource_base_fields(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
    acquisition: FHIRAcquisitionContext | None,
    run_id: str | None,
) -> dict[str, Any]:
    observed_at = _now()
    return {
        "source_id": source_id,
        "resource_id": _resource_id(resource),
        "resource_url": _sanitized_fhir_url_identity(resource_url),
        **_fhir_acquisition_fields(resource, acquisition),
        "last_seen_run_id": run_id,
        "observed_at": observed_at,
        "updated_at": observed_at,
    }


def _parse_insurance_plan_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    period_start, period_end = _period(resource)
    plan = next(
        (resource_item for resource_item in resource.get("plan") or [] if isinstance(resource_item, dict)),
        {},
    )
    identifier = _identifier_value(plan, "planid", "plan-id", "hios", allow_systemless=True) or _identifier_value(
        resource, "plan", "hios", "formulary_id", allow_systemless=True
    )
    return ProviderDirectoryInsurancePlan, {
        **base,
        "plan_identifier": identifier,
        "product_identifiers": _normalized_identifiers(resource.get("identifier")),
        "plan_backbones": _normalized_insurance_plan_backbones(resource),
        "coverage": _normalized_insurance_plan_coverage(resource),
        "status": _clean_text(resource.get("status")),
        "name": _clean_text(resource.get("name")),
        "aliases": resource.get("alias") or [],
        "type_codes": _codings(resource.get("type")),
        "owned_by_ref": _first_reference(resource.get("ownedBy")),
        "administered_by_ref": _first_reference(resource.get("administeredBy")),
        "network_refs": _insurance_plan_network_references(resource),
        "coverage_area_refs": _references(resource.get("coverageArea")),
        "plan_json": plan or None,
        "period_start": period_start,
        "period_end": period_end,
    }


def _parse_practitioner_resource(
    resource: dict[str, Any],
    base: dict[str, Any],
    acquisition: FHIRAcquisitionContext | None,
) -> tuple[type, dict[str, Any]]:
    family, given, full_name = _name(resource)
    return ProviderDirectoryPractitioner, {
        **base,
        "npi": _resource_npi(resource, source_id=base["source_id"]),
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "names": _normalized_human_names(resource.get("name")),
        "family_name": family,
        "given_names": given,
        "full_name": full_name,
        "administrative_gender": _administrative_gender(resource),
        **_practitioner_derived_profile_fields(
            resource,
            as_of=(
                acquisition.semantic_projection_as_of
                if acquisition is not None and acquisition.semantic_projection_as_of is not None
                else base["observed_at"].date()
            ),
        ),
        "telecom": _telecom(resource),
        "addresses": _normalized_fhir_addresses(resource.get("address")),
        "qualification_codes": _codings(
            [
                resource_item.get("code")
                for resource_item in resource.get("qualification") or []
                if isinstance(resource_item, dict)
            ]
        ),
        "qualifications": _normalized_qualifications(resource.get("qualification")),
        "communication_codes": _codings(resource.get("communication")),
        "communications": _normalized_communications(resource.get("communication")),
        "photos": _normalized_photo_metadata(resource.get("photo")),
    }


def _parse_organization_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    return ProviderDirectoryOrganization, {
        **base,
        "npi": _resource_npi(resource, source_id=base["source_id"]),
        "tax_id": _tin(resource, source_id=base["source_id"]),
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "name": _clean_text(resource.get("name")),
        "aliases": resource.get("alias") or [],
        "type_codes": _codings(resource.get("type")),
        "telecom": _telecom(resource),
        "address_json": resource.get("address") or [],
        "contacts": _normalized_organization_contacts(resource.get("contact")),
        "part_of_ref": _first_reference(resource.get("partOf")),
        "endpoint_refs": _references(resource.get("endpoint")),
    }


def _parse_location_resource(
    resource: dict[str, Any],
    base: dict[str, Any],
    *,
    normalize_location_contacts: bool,
) -> tuple[type, dict[str, Any]]:
    telecom = _telecom(resource)
    address = _address(resource)
    telephone_number = _phone(telecom)
    fax_number = _fax(telecom)
    resource_row_map = {
        **base,
        "status": _clean_text(resource.get("status")),
        "name": _clean_text(resource.get("name")),
        "description": _profile_text(resource.get("description")),
        "mode": _clean_text(resource.get("mode")),
        "type_codes": _codings(resource.get("type")),
        "physical_type_codes": _codings(resource.get("physicalType")),
        "managing_organization_ref": _first_reference(resource.get("managingOrganization")),
        "telephone_number": telephone_number,
        "fax_number": fax_number,
        "telecom": telecom,
        "addresses": _normalized_fhir_addresses(resource.get("address")),
        "hours_of_operation": [
            hours_entry for hours_entry in resource.get("hoursOfOperation") or [] if isinstance(hours_entry, dict)
        ],
        "availability_exceptions": _profile_text(resource.get("availabilityExceptions")),
        "photos": _normalized_photo_metadata(resource.get("photo")),
        **{key: address_value for key, address_value in address.items() if key != "address_json"},
    }
    if normalize_location_contacts:
        resource_row_map.update(_location_contact_fields(telephone_number, fax_number, address.get("country_code")))
    return ProviderDirectoryLocation, resource_row_map


def _parse_practitioner_role_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    resource = selecthealth.normalize_practitioner_role_resource(resource)
    period_start, period_end = _period(resource)
    return ProviderDirectoryPractitionerRole, {
        **base,
        "npi": _resource_npi(resource, source_id=base["source_id"], allow_id_fallback=False),
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "practitioner_ref": _first_reference(resource.get("practitioner")),
        "organization_ref": _first_reference(resource.get("organization")),
        "location_refs": _references(resource.get("location")),
        "healthcare_service_refs": _references(resource.get("healthcareService")),
        "network_refs": _network_references(resource),
        "insurance_plan_refs": _references(resource.get("insurancePlan")),
        "endpoint_refs": _references(resource.get("endpoint")),
        "specialty_codes": _codings(resource.get("specialty")),
        "code_codes": _codings(resource.get("code")),
        "telecom": _telecom(resource),
        **_practitioner_role_completeness_fields(resource),
        "period_start": period_start,
        "period_end": period_end,
    }


def _parse_healthcare_service_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    return ProviderDirectoryHealthcareService, {
        **base,
        "provided_by_ref": _first_reference(resource.get("providedBy")),
        "accepting_patients": _plan_net_accepting_patients(resource),
        "npi": _resource_npi(resource, source_id=base["source_id"], allow_id_fallback=False),
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "name": _clean_text(resource.get("name")),
        "type_codes": _codings(resource.get("type")),
        "category_codes": _codings(resource.get("category")),
        "specialty_codes": _codings(resource.get("specialty")),
        "program_codes": _codings(resource.get("program")),
        "characteristic_codes": _codings(resource.get("characteristic")),
        "communication_codes": _codings(resource.get("communication")),
        "referral_method_codes": _codings(resource.get("referralMethod")),
        "service_provision_codes": _codings(resource.get("serviceProvisionCode")),
        "eligibility": _normalized_service_eligibility(resource.get("eligibility")),
        "appointment_required": resource.get("appointmentRequired")
        if isinstance(resource.get("appointmentRequired"), bool)
        else None,
        "location_refs": _references(resource.get("location")),
        "endpoint_refs": _references(resource.get("endpoint")),
        "telecom": _telecom(resource),
        "coverage_area_refs": _references(resource.get("coverageArea")),
        "available_time": [
            availability_entry
            for availability_entry in resource.get("availableTime") or []
            if isinstance(availability_entry, dict)
        ],
        "not_available": [
            exception_entry
            for exception_entry in resource.get("notAvailable") or []
            if isinstance(exception_entry, dict)
        ],
        "availability_exceptions": _profile_text(resource.get("availabilityExceptions")),
        "extra_details": _profile_text(resource.get("extraDetails")),
        "comment": _profile_text(resource.get("comment")),
        "photos": _normalized_photo_metadata(resource.get("photo")),
    }


def _parse_organization_affiliation_resource(
    resource: dict[str, Any], base: dict[str, Any]
) -> tuple[type, dict[str, Any]]:
    period_start, period_end = _period(resource)
    return ProviderDirectoryOrganizationAffiliation, {
        **base,
        "active": resource.get("active") if isinstance(resource.get("active"), bool) else None,
        "identifiers": _normalized_identifiers(resource.get("identifier")),
        "organization_ref": _first_reference(resource.get("organization")),
        "participating_organization_ref": _first_reference(resource.get("participatingOrganization")),
        "network_refs": _references(resource.get("network")),
        "insurance_plan_refs": _references(resource.get("insurancePlan")),
        "location_refs": _references(resource.get("location")),
        "healthcare_service_refs": _references(resource.get("healthcareService")),
        "endpoint_refs": _references(resource.get("endpoint")),
        "specialty_codes": _codings(resource.get("specialty")),
        "code_codes": _codings(resource.get("code")),
        "telecom": _telecom(resource),
        "period_start": period_start,
        "period_end": period_end,
    }


def _parse_endpoint_resource(resource: dict[str, Any], base: dict[str, Any]) -> tuple[type, dict[str, Any]]:
    period_start, period_end = _period(resource)
    connection_type = resource.get("connectionType") if isinstance(resource.get("connectionType"), dict) else {}
    contact = resource.get("contact") or []
    return ProviderDirectoryEndpoint, {
        **base,
        "status": _clean_text(resource.get("status")),
        "connection_type_system": _clean_text(connection_type.get("system")),
        "connection_type_code": _clean_text(connection_type.get("code")),
        "connection_type_display": _clean_text(connection_type.get("display")),
        "name": _clean_text(resource.get("name")),
        "managing_organization_ref": _first_reference(resource.get("managingOrganization")),
        "contact": ([item for item in contact if isinstance(item, dict)] if isinstance(contact, list) else []),
        "period_start": period_start,
        "period_end": period_end,
        "payload_type_codes": _codings(resource.get("payloadType")),
        "payload_mime_types": _string_list(resource.get("payloadMimeType")),
        "address": _clean_text(resource.get("address")),
        "header": _string_list(resource.get("header")),
    }


def parse_fhir_resource(
    source_id: str,
    resource: dict[str, Any],
    *,
    resource_url: str | None = None,
    acquisition: FHIRAcquisitionContext | None = None,
    run_id: str | None = None,
    normalize_location_contacts: bool = True,
) -> tuple[type, dict[str, Any]] | None:
    """Parse fhir resource into normalized provider-directory records."""
    resource, resource_url, acquisition = source_selection.normalize_resource_and_acquisition(
        sys.modules[__name__], source_id, resource, resource_url, acquisition
    )
    base = _fhir_resource_base_fields(source_id, resource, resource_url, acquisition, run_id)
    resource_type = resource.get("resourceType")
    if resource_type == "InsurancePlan":
        return _parse_insurance_plan_resource(resource, base)
    if resource_type == "Practitioner":
        return _parse_practitioner_resource(resource, base, acquisition)
    if resource_type == "Organization":
        return _parse_organization_resource(resource, base)
    if resource_type == "Location":
        return _parse_location_resource(
            resource,
            base,
            normalize_location_contacts=normalize_location_contacts,
        )
    if resource_type == "PractitionerRole":
        return _parse_practitioner_role_resource(resource, base)
    if resource_type == "HealthcareService":
        return _parse_healthcare_service_resource(resource, base)
    if resource_type == "OrganizationAffiliation":
        return _parse_organization_affiliation_resource(resource, base)
    if resource_type == "Endpoint":
        return _parse_endpoint_resource(resource, base)
    return None


def _uses_alohr_graphql_connector(source: dict[str, Any]) -> bool:
    api_base = _canonical_base(source.get("api_base") or source.get("canonical_api_base"))
    if api_base in {ALOHR_PUBLIC_PROVIDER_DIRECTORY_BASE, ALOHR_FHIR_PROVIDER_DIRECTORY_BASE}:
        return True
    metadata = source.get("metadata_json") if isinstance(source.get("metadata_json"), dict) else {}
    return metadata.get("provider_directory_graphql_tenant_id") == ALOHR_TENANT_ID


def _alohr_resource_id(prefix: str, *parts: Any) -> str:
    cleaned_parts = [_clean_text(part) or "" for part in parts]
    raw = "|".join(cleaned_parts)
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    candidate = _clean_text(parts[0]) if parts else None
    if candidate and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", candidate):
        return candidate if prefix == "" else f"{prefix}-{candidate}"
    return f"{prefix}-{digest}" if prefix else digest


def _alohr_npi(value: Any) -> int | None:
    text = _clean_text(value)
    if not text or not text.isdigit():
        return None
    try:
        return int(text)
    except Exception:
        return None


def _alohr_telecom(*telecom_items: Any) -> list[dict[str, Any]]:
    telecom_rows: list[dict[str, Any]] = []
    for telecom_item_by_field in telecom_items:
        if not telecom_item_by_field:
            continue
        if isinstance(telecom_item_by_field, list):
            nested_telecom_items = telecom_item_by_field
        elif isinstance(telecom_item_by_field, dict):
            contacts = telecom_item_by_field.get("contacts")
            nested_telecom_items = (
                [contacts] if isinstance(contacts, dict) else contacts if isinstance(contacts, list) else []
            )
        else:
            telecom_value = _clean_text(telecom_item_by_field)
            if telecom_value:
                system = "email" if "@" in telecom_value else "phone"
                telecom_rows.append({"system": system, "value": telecom_value})
            continue
        for nested in nested_telecom_items:
            if not isinstance(nested, dict):
                continue
            system = _clean_text(nested.get("system"))
            telecom_value = _clean_text(nested.get("value"))
            if system and telecom_value:
                telecom_rows.append(
                    {
                        "system": system,
                        "value": telecom_value,
                        "use": _clean_text(nested.get("use")),
                    }
                )
    deduped_telecom_rows: list[dict[str, Any]] = []
    seen_telecom_keys: set[tuple[str | None, str | None, str | None]] = set()
    for telecom_item_by_field in telecom_rows:
        key = (
            telecom_item_by_field.get("system"),
            telecom_item_by_field.get("value"),
            telecom_item_by_field.get("use"),
        )
        if key in seen_telecom_keys:
            continue
        seen_telecom_keys.add(key)
        deduped_telecom_rows.append(
            {key: telecom_value for key, telecom_value in telecom_item_by_field.items() if telecom_value is not None}
        )
    return deduped_telecom_rows


def _alohr_specialty_codings(code: Any, display: Any) -> list[dict[str, Any]]:
    clean_code = _clean_text(code)
    clean_display = _clean_text(display)
    if not clean_code and not clean_display:
        return []
    coding_by_field: dict[str, Any] = {}
    if clean_code:
        coding_by_field.update({"system": "http://nucc.org/provider-taxonomy", "code": clean_code})
    if clean_display:
        coding_by_field["display"] = clean_display
    return [coding_by_field]


def _alohr_address_items(address_item_by_field: dict[str, Any]) -> list[dict[str, Any]]:
    raw_addresses = (
        address_item_by_field.get("addresses") if isinstance(address_item_by_field.get("addresses"), list) else []
    )
    if not raw_addresses and isinstance(address_item_by_field.get("address"), dict):
        raw_addresses = [address_item_by_field["address"]]
    addresses: list[dict[str, Any]] = []
    seen_address_keys: set[tuple[str | None, ...]] = set()
    for raw in raw_addresses:
        if not isinstance(raw, dict):
            continue
        street1 = _clean_text(raw.get("street1"))
        street2 = _clean_text(raw.get("street2"))
        city = _clean_text(raw.get("city"))
        state = _clean_text(raw.get("state"))
        zip_code = _clean_text(raw.get("zip"))
        if not any((street1, city, state, zip_code)):
            continue
        key = (street1, street2, city, state, zip_code)
        if key in seen_address_keys:
            continue
        seen_address_keys.add(key)
        address_by_field: dict[str, Any] = {
            "use": _clean_text(raw.get("type")) or "work",
            "line": [address_value for address_value in (street1, street2) if address_value],
            "city": city,
            "state": state,
            "postalCode": zip_code,
            "country": "US",
        }
        if _clean_text(raw.get("county")):
            address_by_field["district"] = _clean_text(raw.get("county"))
        addresses.append(address_by_field)
    return addresses


def _alohr_location_resource(
    owner_id: str, owner_name: str | None, address: dict[str, Any], telecom: list[dict[str, Any]]
) -> dict[str, Any]:
    address_key = json.dumps(address, sort_keys=True)
    resource_id = _alohr_resource_id("loc", owner_id, address_key)
    return {
        "resourceType": "Location",
        "id": resource_id,
        "status": "active",
        "name": owner_name,
        "address": address,
        "telecom": telecom,
    }


def _append_alohr_parsed_resource(
    rows_by_model: dict[type, list[dict[str, Any]]],
    source_id: str,
    resource: dict[str, Any],
    *,
    run_id: str | None,
    semantic_projection_as_of: str | None = None,
) -> None:
    resource_type = _clean_text(resource.get("resourceType")) or "Resource"
    resource_id = _resource_id(resource)
    parsed = parse_fhir_resource(
        source_id,
        resource,
        resource_url=(f"urn:healthporta:provider-directory:alohr:{resource_type}:{resource_id}"),
        acquisition=FHIRAcquisitionContext(
            fetch_url=ALOHR_GRAPHQL_URL,
            fetch_mode="graphql",
            semantic_projection_as_of=(
                datetime.date.fromisoformat(_validated_semantic_projection_as_of(semantic_projection_as_of))
                if semantic_projection_as_of is not None
                else None
            ),
        ),
        run_id=run_id,
        normalize_location_contacts=resource.get("resourceType") != "Location",
    )
    if parsed:
        model, parsed_resource_row = parsed
        rows_by_model.setdefault(model, []).append(parsed_resource_row)


def _alohr_reviewed_boolean_extensions(
    provider: dict[str, Any],
) -> list[dict[str, Any]]:
    """Map only explicit ALOHR booleans into reviewed local extensions."""

    extensions = []
    for extension_url, value in (
        (
            "https://healthporta.com/fhir/provider-directory/telehealth",
            provider.get("telehealth"),
        ),
        (
            "https://healthporta.com/fhir/provider-directory/accepting-medicaid",
            provider.get("acceptingMedicaid"),
        ),
    ):
        if isinstance(value, bool):
            extensions.append({"url": extension_url, "valueBoolean": value})
    return extensions


def _alohr_provider_role_resource(
    provider: dict[str, Any],
    provider_id: str,
    location_refs: list[dict[str, str]],
    specialty: list[dict[str, Any]],
    telecom: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build one role without requiring an address-backed Location."""

    return {
        "resourceType": "PractitionerRole",
        "id": _alohr_resource_id(
            "role",
            provider_id,
            ",".join(ref["reference"] for ref in location_refs),
        ),
        "active": True,
        "practitioner": {"reference": f"Practitioner/{provider_id}"},
        "location": location_refs,
        "specialty": [{"coding": specialty}] if specialty else [],
        "telecom": telecom,
        "extension": _alohr_reviewed_boolean_extensions(provider),
    }


def _alohr_practitioner_resource(
    provider: dict[str, Any],
    provider_id: str,
    full_name: str,
    telecom: list[dict[str, Any]],
    specialty: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build one normalized Practitioner from an ALOHR provider."""

    first_name = _clean_text(provider.get("firstName"))
    npi = _clean_text(provider.get("npi"))
    identifiers = [{"system": "http://hl7.org/fhir/sid/us-npi", "value": npi}] if npi else []
    return {
        "resourceType": "Practitioner",
        "id": provider_id,
        "active": True,
        "identifier": identifiers,
        "name": [
            {
                "family": _clean_text(provider.get("lastName")),
                "given": [first_name] if first_name else [],
                "text": full_name or None,
            }
        ],
        "telecom": telecom,
        "qualification": ([{"code": {"coding": specialty}}] if specialty else []),
        "communication": [
            {"coding": [{"display": language}]} for language in provider.get("languages") or [] if _clean_text(language)
        ],
    }


def _append_alohr_provider_rows(
    rows_by_model: dict[type, list[dict[str, Any]]],
    source_id: str,
    provider: dict[str, Any],
    *,
    run_id: str | None,
    semantic_projection_as_of: str | None = None,
) -> None:
    """Append normalized Practitioner, Location, and role rows for ALOHR."""

    provider_id = _clean_text(provider.get("providerId")) or _alohr_resource_id(
        "prac", provider.get("npi"), provider.get("firstName"), provider.get("lastName")
    )
    full_name = " ".join(
        provider_value
        for provider_value in (_clean_text(provider.get("firstName")), _clean_text(provider.get("lastName")))
        if provider_value
    )
    telecom = _alohr_telecom(provider.get("phone"), provider.get("email"))
    specialty = _alohr_specialty_codings(provider.get("specialty"), provider.get("specialtyDescription"))
    practitioner_by_field = _alohr_practitioner_resource(
        provider,
        provider_id,
        full_name,
        telecom,
        specialty,
    )
    _append_alohr_parsed_resource(
        rows_by_model,
        source_id,
        practitioner_by_field,
        run_id=run_id,
        semantic_projection_as_of=semantic_projection_as_of,
    )
    location_refs: list[dict[str, str]] = []
    for address in _alohr_address_items(provider):
        location = _alohr_location_resource(provider_id, full_name or provider_id, address, telecom)
        _append_alohr_parsed_resource(
            rows_by_model,
            source_id,
            location,
            run_id=run_id,
            semantic_projection_as_of=semantic_projection_as_of,
        )
        location_refs.append({"reference": f"Location/{location['id']}"})
    role = _alohr_provider_role_resource(
        provider,
        provider_id,
        location_refs,
        specialty,
        telecom,
    )
    _append_alohr_parsed_resource(
        rows_by_model,
        source_id,
        role,
        run_id=run_id,
        semantic_projection_as_of=semantic_projection_as_of,
    )


def _append_alohr_organization_rows(
    rows_by_model: dict[type, list[dict[str, Any]]],
    source_id: str,
    organization: dict[str, Any],
    *,
    run_id: str | None,
    semantic_projection_as_of: str | None = None,
) -> None:
    org_id = _clean_text(organization.get("orgId")) or _alohr_resource_id(
        "org", organization.get("npi"), organization.get("name")
    )
    contacts = []
    for organization_item_by_field in organization.get("contacts") or []:
        if isinstance(organization_item_by_field, dict):
            contacts.extend(organization_item_by_field.get("contacts") or [])
    contacts.extend(organization.get("organizationContact") or [])
    telecom = _alohr_telecom(contacts)
    specialty = _alohr_specialty_codings(organization.get("specialty"), organization.get("specialtyDescription"))
    identifiers = []
    if _clean_text(organization.get("npi")):
        identifiers.append({"system": "http://hl7.org/fhir/sid/us-npi", "value": _clean_text(organization.get("npi"))})
    organization_resource_by_field = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "identifier": identifiers,
        "name": _clean_text(organization.get("name")),
        "type": [{"coding": specialty}] if specialty else [],
        "telecom": telecom,
        "address": _alohr_address_items(organization),
    }
    _append_alohr_parsed_resource(
        rows_by_model,
        source_id,
        organization_resource_by_field,
        run_id=run_id,
        semantic_projection_as_of=semantic_projection_as_of,
    )
    for address in _alohr_address_items(organization):
        location = _alohr_location_resource(org_id, _clean_text(organization.get("name")) or org_id, address, telecom)
        _append_alohr_parsed_resource(
            rows_by_model,
            source_id,
            location,
            run_id=run_id,
            semantic_projection_as_of=semantic_projection_as_of,
        )


def _profile_source_authority_from_row(
    source_id: str,
    source_row_map: Mapping[str, Any],
) -> str | None:
    """Validate the optional reviewed authority projected by source SQL."""

    authority_id = source_row_map.get("authority_id")
    expected_authority_id = profile_artifact.profile_reviewed_source_authority_id(source_id)
    if (
        authority_id is not None
        and (not isinstance(authority_id, str) or authority_id != authority_id.strip() or not authority_id)
    ) or authority_id != expected_authority_id:
        raise RuntimeError("provider_directory_profile_source_context_invalid:" + source_id + ":authority_id")
    return authority_id


def _profile_source_context_from_row(
    source_row: Any,
) -> _ProviderDirectoryProfileSourceContext | None:
    """Decode the exact source columns emitted into Profile evidence."""
    source_row_map = _pagination_checkpoint_row_mapping(source_row)
    source_id = _clean_text(source_row_map.get("source_id"))
    if not source_id:
        return None
    endpoint_id = _clean_text(source_row_map.get("endpoint_id"))
    if endpoint_id is None:
        raise RuntimeError("provider_directory_profile_source_context_invalid:" + source_id + ":endpoint_id")
    context_value_by_field: dict[str, str | None] = {}
    for field_name in ("canonical_api_base", "org_name", "plan_name"):
        if field_name not in source_row_map:
            raise RuntimeError("provider_directory_profile_source_context_missing:" + source_id + ":" + field_name)
        raw_value = source_row_map.get(field_name)
        if (field_name == "org_name" and raw_value is None) or (
            raw_value is not None and not isinstance(raw_value, str)
        ):
            raise RuntimeError("provider_directory_profile_source_context_invalid:" + source_id + ":" + field_name)
        context_value_by_field[field_name] = raw_value
    authority_id = _profile_source_authority_from_row(
        source_id,
        source_row_map,
    )
    return _ProviderDirectoryProfileSourceContext(
        source_id=source_id,
        endpoint_id=endpoint_id,
        canonical_api_base=context_value_by_field["canonical_api_base"],
        org_name=context_value_by_field["org_name"],
        plan_name=context_value_by_field["plan_name"],
        authority_id=authority_id,
    )


async def _provider_directory_profile_scope_source_ids(
    schema: str,
    allowed_source_ids: set[str],
    *,
    expected_source_context_digest: str | None = None,
) -> tuple[
    list[str],
    list[str],
    tuple[_ProviderDirectoryProfileSourceContext, ...],
]:
    """Resolve retained aliases and exact emitted context for selected ones."""
    configured_source_ids = list(profile_artifact.configured_profile_source_ids())
    source_rows = await db.all(
        profile_artifact.profile_scope_source_ids_sql(_qt(schema, ProviderDirectorySource.__tablename__)),
        configured_source_ids=configured_source_ids,
    )
    source_context_by_id: dict[
        str,
        _ProviderDirectoryProfileSourceContext,
    ] = {}
    for source_row in source_rows:
        source_context = _profile_source_context_from_row(source_row)
        if source_context is None:
            continue
        if source_context.source_id in source_context_by_id:
            raise RuntimeError("provider_directory_profile_source_context_ambiguous:" + source_context.source_id)
        source_context_by_id[source_context.source_id] = source_context
    retained_source_ids = sorted(source_context_by_id)
    selected_source_ids = [source_id for source_id in retained_source_ids if source_id in allowed_source_ids]
    selected_source_contexts = tuple(source_context_by_id[source_id] for source_id in selected_source_ids)
    if expected_source_context_digest is None:
        _assert_attested_profile_source_contexts(selected_source_contexts)
    elif (
        _source_context_digest([asdict(source_context) for source_context in selected_source_contexts])
        != expected_source_context_digest
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_source_context_adoption_changed")
    return (
        selected_source_ids,
        retained_source_ids,
        selected_source_contexts,
    )


def _assert_attested_profile_source_contexts(
    source_contexts: tuple[_ProviderDirectoryProfileSourceContext, ...],
) -> None:
    """Reject staged source labels that do not match the active proof."""

    execution = _PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION.get()
    if execution is None:
        return
    source_context_digest = _source_context_digest([asdict(source_context) for source_context in source_contexts])
    if source_context_digest != execution.attestation.source_context_digest:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_source_context_attestation_changed")


async def _rename_provider_directory_profile_indexes(
    schema: str,
    stage_table: str,
    *,
    target_table: str,
    evidence: bool,
) -> None:
    suffixes = profile_artifact.PROFILE_EVIDENCE_INDEX_SUFFIXES if evidence else profile_artifact.PROFILE_INDEX_SUFFIXES
    for suffix in suffixes:
        stage_index = profile_artifact.profile_index_name(
            stage_table,
            suffix,
        )
        target_index = profile_artifact.profile_index_name(
            target_table,
            suffix,
        )
        await db.status(f"ALTER INDEX {_unscoped_qt(schema, stage_index)} RENAME TO {_q(target_index)};")


async def _rename_provider_directory_profile_table_indexes(
    schema: str,
    stage_table: str,
) -> None:
    await _rename_provider_directory_profile_indexes(
        schema,
        stage_table,
        target_table=profile_artifact.PROFILE_TABLE,
        evidence=False,
    )


async def _rename_provider_directory_profile_evidence_indexes(
    schema: str,
    stage_table: str,
) -> None:
    await _rename_provider_directory_profile_indexes(
        schema,
        stage_table,
        target_table=profile_artifact.PROFILE_EVIDENCE_TABLE,
        evidence=True,
    )


async def _provider_directory_profile_stage_metrics(
    schema: str,
    evidence_stage: str,
    profile_stage: str,
    source_ids: list[str],
) -> dict[str, Any]:
    evidence_ref = _unscoped_qt(schema, evidence_stage)
    profile_ref = _unscoped_qt(schema, profile_stage)
    return {
        "enabled_source_ids": source_ids,
        "evidence_rows": int(await db.scalar(f"SELECT count(*) FROM {evidence_ref};") or 0),
        "selected_evidence_rows": int(
            await db.scalar(
                f"""
                SELECT count(*)
                  FROM {evidence_ref}
                 WHERE source_id = ANY(CAST(:source_ids AS varchar[]));
                """,
                source_ids=source_ids,
            )
            or 0
        ),
        "profile_rows": int(await db.scalar(f"SELECT count(*) FROM {profile_ref};") or 0),
    }


async def _remove_provider_directory_profile_stage_table(
    schema: str,
    stage_table: str,
) -> None:
    stage_ref = _unscoped_qt(schema, stage_table)
    try:
        await db.status(f"DROP TABLE IF EXISTS {stage_ref};")
    except Exception:
        LOGGER.warning(
            "Failed to clean Provider Directory profile stage %s",
            stage_ref,
            exc_info=True,
        )


_PROFILE_CAPACITY_RELATION_SQL = """
    SELECT relation.oid::bigint AS relation_oid,
           namespace.nspname::text AS schema_name,
           relation.relname::text AS relation_name,
           relation.relkind::text AS relkind,
           relation.relpersistence::text AS relpersistence,
           table_am.amname::text AS table_am,
           relation.relreplident::text AS relreplident,
           relation.reltoastrelid::bigint AS toast_oid,
           relation.reltablespace::bigint AS tablespace_oid,
           COALESCE(
               NULLIF(relation.reltablespace, 0),
               database_row.dattablespace
           )::bigint AS effective_tablespace_oid,
           relation.relfilenode::bigint AS relfilenode,
           COALESCE(to_jsonb(relation.reloptions), '[]'::jsonb)
               AS reloptions,
           relation.relrowsecurity,
           relation.relforcerowsecurity,
           relation.relispartition,
           (
               SELECT count(*)::bigint
                 FROM pg_trigger AS trigger_row
                WHERE trigger_row.tgrelid = relation.oid
                  AND NOT trigger_row.tgisinternal
           ) AS user_trigger_count,
           (
               SELECT count(*)::bigint
                 FROM pg_rewrite AS rewrite_row
                WHERE rewrite_row.ev_class = relation.oid
           ) AS rule_count,
           (
               SELECT count(*)::bigint
                 FROM pg_inherits AS inheritance
                WHERE inheritance.inhrelid = relation.oid
                   OR inheritance.inhparent = relation.oid
           ) AS inheritance_count,
           toast_relation.relkind::text AS toast_relkind,
           toast_relation.relpersistence::text
               AS toast_relpersistence,
           toast_am.amname::text AS toast_am,
           toast_relation.reltablespace::bigint
               AS toast_tablespace_oid,
           COALESCE(
               NULLIF(toast_relation.reltablespace, 0),
               database_row.dattablespace
           )::bigint AS toast_effective_tablespace_oid,
           toast_relation.relfilenode::bigint
               AS toast_relfilenode,
           COALESCE(
               to_jsonb(toast_relation.reloptions),
               '[]'::jsonb
           ) AS toast_reloptions
      FROM pg_class AS relation
      JOIN pg_namespace AS namespace
        ON namespace.oid = relation.relnamespace
      JOIN pg_database AS database_row
        ON database_row.datname = current_database()
      JOIN pg_am AS table_am ON table_am.oid = relation.relam
      LEFT JOIN pg_class AS toast_relation
        ON toast_relation.oid = relation.reltoastrelid
      LEFT JOIN pg_am AS toast_am
        ON toast_am.oid = toast_relation.relam
     WHERE relation.oid = CAST(:relation_oid AS oid);
"""
_PROFILE_CAPACITY_INDEX_SQL = """
    SELECT index_row.indrelid::bigint AS relation_oid,
           index_row.indexrelid::bigint AS index_oid,
           index_relation.relname::text AS index_name,
           index_relation.relfilenode::bigint AS relfilenode,
           index_relation.reltablespace::bigint AS tablespace_oid,
           COALESCE(
               NULLIF(index_relation.reltablespace, 0),
               database_row.dattablespace
           )::bigint AS effective_tablespace_oid,
           index_am.amname::text AS index_am,
           COALESCE(
               to_jsonb(index_relation.reloptions),
               '[]'::jsonb
           ) AS reloptions,
           index_row.indnatts,
           index_row.indnkeyatts,
           index_row.indisunique,
           index_row.indnullsnotdistinct,
           index_row.indisprimary,
           index_row.indisexclusion,
           index_row.indimmediate,
           index_row.indisclustered,
           index_row.indisvalid,
           index_row.indcheckxmin,
           index_row.indisready,
           index_row.indislive,
           index_row.indisreplident,
           index_row.indkey::text AS indkey,
           index_row.indcollation::text AS indcollation,
           index_row.indclass::text AS indclass,
           index_row.indoption::text AS indoption,
           COALESCE(
               pg_get_expr(
                   index_row.indexprs,
                   index_row.indrelid,
                   true
               ),
               ''
           ) AS index_expressions,
           COALESCE(
               pg_get_expr(
                   index_row.indpred,
                   index_row.indrelid,
                   true
               ),
               ''
           ) AS index_predicate,
           pg_relation_size(
               index_row.indexrelid,
               'main'
           )::bigint AS main_bytes
      FROM pg_index AS index_row
      JOIN pg_class AS index_relation
        ON index_relation.oid = index_row.indexrelid
      JOIN pg_am AS index_am ON index_am.oid = index_relation.relam
      JOIN pg_database AS database_row
        ON database_row.datname = current_database()
     WHERE index_row.indrelid = ANY(CAST(:relation_oids AS oid[]))
     ORDER BY index_row.indrelid, index_row.indexrelid;
"""
_PROFILE_CAPACITY_TRIGGER_SQL = """
    SELECT trigger_row.tgrelid::bigint AS relation_oid,
           trigger_row.tgname::text AS trigger_name,
           trigger_row.tgtype,
           trigger_row.tgenabled::text AS trigger_enabled,
           trigger_row.tgfoid::bigint AS trigger_function_oid,
           trigger_function.prosrc::text
               AS trigger_function_source,
           pg_get_functiondef(trigger_row.tgfoid)
               AS trigger_function_definition,
           pg_get_triggerdef(
               trigger_row.oid,
               true
           ) AS trigger_definition
      FROM pg_trigger AS trigger_row
      JOIN pg_proc AS trigger_function
        ON trigger_function.oid = trigger_row.tgfoid
     WHERE trigger_row.tgrelid = ANY(CAST(:relation_oids AS oid[]))
       AND NOT trigger_row.tgisinternal
     ORDER BY trigger_row.tgrelid, trigger_row.tgname;
"""


def _profile_capacity_structural_indexes(
    indexes: list[dict[str, Any]],
    relation_oid: int,
) -> list[dict[str, Any]]:
    if not indexes or any(
        index.get("index_am") != "btree"
        or index.get("indisvalid") is not True
        or index.get("indisready") is not True
        or index.get("indislive") is not True
        for index in indexes
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_index_shape_unsupported")
    structural_indexes = []
    excluded_fields = {
        "relation_oid",
        "index_oid",
        "index_name",
        "relfilenode",
        "tablespace_oid",
        "main_bytes",
    }
    for index in indexes:
        index_shape_by_name = {
            field_name: field_value for field_name, field_value in index.items() if field_name not in excluded_fields
        }
        index_shape_by_name["relation_kind"] = "main" if int(index["relation_oid"]) == relation_oid else "toast"
        structural_indexes.append(index_shape_by_name)
    return sorted(
        structural_indexes,
        key=lambda index_shape: json.dumps(
            index_shape,
            sort_keys=True,
            separators=(",", ":"),
        ),
    )


def _profile_capacity_fingerprint_payloads(
    relation_map: Mapping[str, Any],
    attributes: list[dict[str, Any]],
    indexes: list[dict[str, Any]],
    constraints: list[dict[str, Any]],
    triggers: list[dict[str, Any]],
    relation_oid: int,
) -> tuple[dict[str, Any], dict[str, Any]]:
    structural_relation_by_name = {
        field_name: relation_map.get(field_name)
        for field_name in (
            "table_am",
            "relreplident",
            "reloptions",
            "relrowsecurity",
            "relforcerowsecurity",
            "toast_am",
            "toast_reloptions",
        )
    }
    structural_payload_by_field = {
        "contract": "provider-directory-relation-structure-v2",
        "relation": structural_relation_by_name,
        "attributes": _profile_capacity_structural_attributes(
            attributes,
            relation_oid,
        ),
        "indexes": _profile_capacity_structural_indexes(
            indexes,
            relation_oid,
        ),
        "constraints": _profile_capacity_structural_constraints(
            constraints,
            relation_oid,
        ),
    }
    exact_payload_by_field = {
        "contract": "provider-directory-relation-identity-v2",
        "relation": dict(relation_map),
        "attributes": attributes,
        "indexes": [
            {field_name: field_value for field_name, field_value in index.items() if field_name != "main_bytes"}
            for index in indexes
        ],
        "constraints": constraints,
        "triggers": triggers,
    }
    return exact_payload_by_field, structural_payload_by_field


_PROFILE_CAPACITY_NUMERIC_RELATION_SQL = """SELECT c.oid::bigint AS relation_oid, n.nspname AS schema_name,
                  c.relname AS relation_name, NULLIF(c.reltoastrelid,0)::bigint AS toast_oid,
                  c.relkind::text AS relkind, c.relpersistence::text AS relpersistence,
                  am.amname AS table_am, c.relreplident::text AS relreplident,
                  c.relrowsecurity,c.relforcerowsecurity,c.relispartition,
                  t.relkind::text AS toast_relkind,t.relpersistence::text AS toast_relpersistence,
                  tam.amname AS toast_am,
                  (SELECT count(*) FROM pg_trigger g WHERE g.tgrelid=c.oid AND NOT g.tgisinternal) AS user_trigger_count,
                  (SELECT count(*) FROM pg_rewrite r WHERE r.ev_class=c.oid) AS rule_count,
                  (SELECT count(*) FROM pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid) AS inheritance_count
             FROM pg_class AS c JOIN pg_namespace AS n ON n.oid=c.relnamespace
             LEFT JOIN pg_am AS am ON am.oid=c.relam LEFT JOIN pg_class t ON t.oid=c.reltoastrelid
             LEFT JOIN pg_am tam ON tam.oid=t.relam WHERE c.oid=CAST(:relation_oid AS oid)"""


async def _reap_stale_provider_directory_profile_builds(
    schema: str,
    *,
    current_build_id: str,
) -> int:
    """Remove exact logged stages for superseded Profile build lineages."""
    checkpoint_ref = _provider_directory_profile_checkpoint_ref(schema)
    capacity_admission = _provider_directory_profile_capacity_admission()
    checkpoint_rows = await db.all(
        f"SELECT * FROM {checkpoint_ref} WHERE build_id <> :current_build_id ORDER BY created_at, build_id;",
        current_build_id=current_build_id,
    )
    if capacity_admission is not None:
        for checkpoint_summary in checkpoint_rows:
            checkpoint_map = _pagination_checkpoint_row_mapping(checkpoint_summary)
            stale_build_id = _clean_text(checkpoint_map.get("build_id"))
            if not stale_build_id or stale_build_id == current_build_id:
                continue
            has_cleanup_marker = "[provider_directory_failed_profile_cleanup_v1" in (
                _clean_text(checkpoint_map.get("last_error")) or ""
            )
            if not has_cleanup_marker:
                raise RuntimeError("provider_directory_profile_stale_build_present_during_capacity_admission")
            from process.provider_directory_profile_failed_cleanup import validate_disposed_checkpoint

            await validate_disposed_checkpoint(sys.modules[__name__], schema, checkpoint_map)
            evidence_stage, profile_stage, affected_npi_stage = _validated_profile_checkpoint_stage_names(
                checkpoint_map
            )
            stage_tables = [profile_stage, evidence_stage]
            if affected_npi_stage is not None:
                stage_tables.append(affected_npi_stage)
            present_stages = [
                await _provider_directory_profile_stage_relation_identity(
                    schema,
                    stage_table,
                )
                for stage_table in stage_tables
            ]
            if any(present_stages):
                raise RuntimeError("provider_directory_profile_disposed_checkpoint_stage_present")
        return 0
    reaped_count = 0
    for checkpoint_summary in checkpoint_rows:
        stale_build_id = _clean_text(_pagination_checkpoint_row_mapping(checkpoint_summary).get("build_id"))
        if not stale_build_id or stale_build_id == current_build_id:
            continue
        async with db.transaction():
            checkpoint_row = await db.first(
                f"SELECT * FROM {checkpoint_ref} WHERE build_id = :build_id FOR UPDATE;",
                build_id=stale_build_id,
            )
            if checkpoint_row is None:
                continue
            checkpoint_map = _pagination_checkpoint_row_mapping(checkpoint_row)
            evidence_stage, profile_stage, affected_npi_stage = _validated_profile_checkpoint_stage_names(
                checkpoint_map
            )
            stage_tables = [profile_stage, evidence_stage]
            if affected_npi_stage is not None:
                stage_tables.append(affected_npi_stage)
            has_cleanup_marker = "[provider_directory_failed_profile_cleanup_v1" in (
                _clean_text(checkpoint_map.get("last_error")) or ""
            )
            if has_cleanup_marker:
                present_stages = [
                    await _provider_directory_profile_stage_relation_identity(
                        schema,
                        stage_table,
                    )
                    for stage_table in stage_tables
                ]
                if not any(present_stages):
                    continue
                raise RuntimeError("provider_directory_profile_disposed_checkpoint_stage_present")
            await _assert_profile_capacity_build_unconsumed(stale_build_id)
            locked_stages: list[str] = []
            for stage_table in stage_tables:
                identity = await _provider_directory_profile_stage_relation_identity(schema, stage_table)
                if identity is None:
                    continue
                if identity[1:] != ("r", "p"):
                    raise RuntimeError("provider_directory_profile_stale_stage_shape_invalid")
                await db.status(f"LOCK TABLE {_unscoped_qt(schema, stage_table)} IN ACCESS EXCLUSIVE MODE;")
                await _provider_directory_profile_stage_layout(schema, stage_table, lock_relation=False)
                locked_stages.append(stage_table)
            for stage_table in locked_stages:
                await db.status(f"DROP TABLE {_unscoped_qt(schema, stage_table)} RESTRICT;")
            deleted_count = await db.status(
                f"DELETE FROM {checkpoint_ref} "
                "WHERE build_id = :build_id "
                "AND evidence_stage = :evidence_stage "
                "AND profile_stage = :profile_stage "
                "AND affected_npi_stage IS NOT DISTINCT FROM :affected_npi_stage "
                "AND resume_lineage_hash = :resume_lineage_hash "
                "AND owner_run_id IS NOT DISTINCT FROM :owner_run_id;",
                build_id=stale_build_id,
                evidence_stage=evidence_stage,
                profile_stage=profile_stage,
                affected_npi_stage=affected_npi_stage,
                resume_lineage_hash=checkpoint_map["resume_lineage_hash"],
                owner_run_id=checkpoint_map.get("owner_run_id"),
            )
            if _coerce_rowcount(deleted_count) != 1:
                raise RuntimeError("provider_directory_profile_stale_checkpoint_delete_lost")
            reaped_count += 1
    return reaped_count


def _provider_directory_profile_bucket_relations(
    fact_type: str | None,
) -> tuple[str, ...]:
    role_relation = ProviderDirectoryPractitionerRole.__tablename__
    affiliation_relation = ProviderDirectoryOrganizationAffiliation.__tablename__
    if fact_type == "affiliation":
        return (role_relation,)
    if fact_type == "organization":
        return (role_relation, affiliation_relation)
    if fact_type == "plan_membership":
        return (affiliation_relation,)
    return ()


def _provider_directory_profile_bucket_expression() -> str:
    return (
        "MOD(hashtextextended("
        f"{_q('resource_id')}, 0) & 9223372036854775807, "
        f"{profile_artifact.PROFILE_AFFILIATION_ROLE_BUCKETS})"
    )


def _provider_directory_profile_bucket_index_sql(
    schema: str,
    scope_table: str,
) -> tuple[str, str]:
    index_name = profile_artifact.profile_index_name(
        scope_table,
        "profile_bucket_idx",
    )
    return (
        index_name,
        f"CREATE INDEX {_q(index_name)} "
        f"ON {_unscoped_qt(schema, scope_table)} "
        f"({_q('source_id')}, "
        f"({_provider_directory_profile_bucket_expression()}));",
    )


async def _provider_directory_profile_temp_bytes() -> int | None:
    try:
        raw_value = await db.scalar(
            "SELECT temp_bytes::bigint FROM pg_stat_database WHERE datname = current_database();"
        )
        return int(raw_value) if raw_value is not None else None
    except Exception:
        LOGGER.debug(
            "Provider Directory Profile temp-byte stats unavailable",
            exc_info=True,
        )
        return None


async def _prepare_provider_directory_profile_bucket_index(
    schema: str,
    relation_name: str,
) -> dict[str, Any] | None:
    """Verify the bucket index built on the empty artifact layout."""

    admission = _provider_directory_profile_capacity_admission()
    if admission is not None:
        async with _provider_directory_profile_capacity_transaction():
            return await _assert_provider_directory_profile_bucket_index(
                schema,
                relation_name,
                lock_relation=True,
            )
    return await _assert_provider_directory_profile_bucket_index(
        schema,
        relation_name,
        lock_relation=False,
    )


_PROFILE_BUCKET_INDEX_IDENTITY_SQL = """
        SELECT table_relation.oid::bigint AS table_oid,
               table_relation.relkind::text AS table_kind,
               table_relation.relpersistence::text
                   AS table_persistence,
               index_relation.oid::bigint AS index_oid,
               index_am.amname::text AS index_am,
               index_row.indnatts,
               index_row.indnkeyatts,
               index_row.indisunique,
               index_row.indnullsnotdistinct,
               index_row.indisprimary,
               index_row.indisexclusion,
               index_row.indimmediate,
               index_row.indisclustered,
               index_row.indisvalid,
               index_row.indcheckxmin,
               index_row.indisready,
               index_row.indislive,
               index_row.indisreplident,
               pg_get_indexdef(
                   index_row.indexrelid,
                   1,
                   true
               ) AS first_key,
               pg_get_indexdef(
                   index_row.indexrelid,
                   2,
                   true
               ) AS second_key,
               COALESCE(
                   pg_get_expr(
                       index_row.indpred,
                       index_row.indrelid,
                       true
                   ),
                   ''
               ) AS index_predicate,
               pg_relation_size(index_relation.oid)::bigint
                   AS index_bytes
          FROM pg_class AS table_relation
          JOIN pg_namespace AS table_namespace
            ON table_namespace.oid = table_relation.relnamespace
          JOIN pg_index AS index_row
            ON index_row.indrelid = table_relation.oid
          JOIN pg_class AS index_relation
            ON index_relation.oid = index_row.indexrelid
          JOIN pg_am AS index_am ON index_am.oid = index_relation.relam
         WHERE table_namespace.nspname = :schema_name
           AND table_relation.relname = :table_name
           AND index_relation.relname = :index_name;
        """


def _dedupe_rows_by_primary_key(primary_keys: list[str], rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows_by_primary_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        primary_key_values = tuple(row.get(primary_key) for primary_key in primary_keys)
        if any(value is None for value in primary_key_values):
            continue
        rows_by_primary_key[primary_key_values] = row
    return list(rows_by_primary_key.values())


def _max_rows_per_statement(column_count: int) -> int:
    return max(1, min(500, 30000 // max(column_count, 1)))


def _is_copy_upsert_enabled() -> bool:
    return bool(DEFAULT_COPY_UPSERT_ENABLED)


def _is_seen_stage_enabled() -> bool:
    return bool(DEFAULT_SEEN_STAGE_ENABLED)


def _copy_upsert_min_rows() -> int:
    return max(int(DEFAULT_COPY_UPSERT_MIN_ROWS), 1)


def _transaction_session_options(
    transaction_session: Any | None,
) -> dict[str, Any]:
    """Return optional transaction binding without changing normal call shape."""
    if transaction_session is None:
        return {}
    return {"transaction_session": transaction_session}


def _bound_upsert_session() -> Any | None:
    """Return the task-local transaction session when one is active."""
    transaction_binding = db._transaction_binding()
    return transaction_binding.session if transaction_binding is not None else None


def _normalized_endpoint_dataset_ids(
    dataset_ids: Iterable[str],
) -> list[str]:
    return sorted({cleaned_dataset_id for dataset_id in dataset_ids if (cleaned_dataset_id := _clean_text(dataset_id))})


def _endpoint_dataset_statuses_by_id(
    parent_rows: Iterable[Any],
) -> dict[str, str | None]:
    status_by_dataset_id: dict[str, str | None] = {}
    for parent_row in parent_rows:
        row_mapping = parent_row._mapping if hasattr(parent_row, "_mapping") else parent_row
        dataset_id = _clean_text(row_mapping.get("dataset_id"))
        if dataset_id:
            status_by_dataset_id[dataset_id] = _clean_text(row_mapping.get("status"))
    return status_by_dataset_id


async def _lock_mutable_endpoint_dataset_resource_parents(
    database_executor: Any,
    dataset_ids: Iterable[str],
) -> list[str]:
    """Share-lock exact dataset parents and reject sealed or missing rows."""
    selected_dataset_ids = _normalized_endpoint_dataset_ids(dataset_ids)
    if not selected_dataset_ids:
        return []
    parent_rows = await database_executor.all(
        f"""
        SELECT dataset_id, status
          FROM {_qt(_schema(), ProviderDirectoryEndpointDataset.__tablename__)}
         WHERE dataset_id = ANY(CAST(:dataset_ids AS varchar[]))
         ORDER BY dataset_id
         FOR SHARE;
        """,
        dataset_ids=selected_dataset_ids,
    )
    status_by_dataset_id = _endpoint_dataset_statuses_by_id(parent_rows)
    missing_dataset_ids = [dataset_id for dataset_id in selected_dataset_ids if dataset_id not in status_by_dataset_id]
    if missing_dataset_ids:
        raise RuntimeError(
            "provider_directory_endpoint_dataset_resource_parent_missing:" + ",".join(missing_dataset_ids)
        )
    immutable_parents = [
        (dataset_id, status_by_dataset_id[dataset_id])
        for dataset_id in selected_dataset_ids
        if status_by_dataset_id[dataset_id] in IMMUTABLE_ENDPOINT_DATASET_STATUSES
    ]
    if immutable_parents:
        immutable_details = ",".join(f"{dataset_id}={status}" for dataset_id, status in immutable_parents)
        raise RuntimeError("provider_directory_endpoint_dataset_resource_parent_immutable:" + immutable_details)
    return selected_dataset_ids


@contextlib.asynccontextmanager
async def _mutable_endpoint_dataset_resource_mutation(
    dataset_ids: Iterable[str],
    *,
    database_connection: Any | None = None,
) -> AsyncIterator[Any]:
    """Fence one child mutation in its caller's or a new transaction."""
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(db):
        selected_dataset_ids = _normalized_endpoint_dataset_ids(dataset_ids)
        if database_connection is not None:
            database_connection = await _require_source_native_connection(database_connection)
            await _lock_mutable_endpoint_dataset_resource_parents(
                database_connection,
                selected_dataset_ids,
            )
            yield database_connection
            return
        await _lock_mutable_endpoint_dataset_resource_parents(
            db,
            selected_dataset_ids,
        )
        yield db


def _location_address_key_batch_size() -> int:
    return max(int(DEFAULT_LOCATION_ADDRESS_KEY_BATCH_SIZE), 1)


def _location_coordinate_batch_size() -> int:
    return max(int(DEFAULT_LOCATION_COORDINATE_BATCH_SIZE), 1)


def _short_error(err: BaseException) -> str:
    message = str(getattr(err, "orig", err)).replace("\n", " ").strip()
    if len(message) > 240:
        return f"{message[:240]}..."
    return message


def _stage_table_name() -> str:
    return f"pd_stage_{os.getpid()}_{time.time_ns()}"


def _import_seen_stage_table_name(run_id: str) -> str:
    digest = hashlib.sha1(run_id.encode("utf-8", errors="ignore")).hexdigest()[:16]
    return f"{PROVIDER_DIRECTORY_IMPORT_SEEN_STAGE_PREFIX}_{digest}"


def _json_columns(table) -> set[str]:
    json_column_names: set[str] = set()
    for column in table.columns:
        type_name = column.type.__class__.__name__.upper()
        if "JSON" in type_name:
            json_column_names.add(column.name)
    return json_column_names


def _strip_postgres_nuls(value: Any) -> Any:
    if isinstance(value, str):
        return value.replace("\x00", "") if "\x00" in value else value
    if isinstance(value, list):
        return [_strip_postgres_nuls(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_strip_postgres_nuls(item) for item in value)
    if isinstance(value, dict):
        return {_strip_postgres_nuls(key): _strip_postgres_nuls(item) for key, item in value.items()}
    return value


def _copy_record(row: dict[str, Any], columns: list[str], json_columns: set[str]) -> tuple[Any, ...]:
    values: list[Any] = []
    for column in columns:
        value = _strip_postgres_nuls(row.get(column))
        if value is not None and column in json_columns:
            value = json.dumps(value, sort_keys=True, default=_json_default)
        values.append(value)
    return tuple(values)


PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS = frozenset({"last_seen_run_id", "observed_at", "updated_at"})
PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS = frozenset(
    {
        "last_probe_status",
        "last_probe_status_code",
        "last_probe_error",
        "last_probe_run_id",
        "last_probed_at",
    }
)
PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS = (
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "state_code",
    "postal_code",
    "country_code",
)


def _should_preserve_null_location_address_key(table) -> bool:
    return table.name == ProviderDirectoryLocation.__tablename__


def _location_address_key_update_expression(table, excluded):
    raw_address_changed = or_(
        *(
            getattr(table.c, column).is_distinct_from(getattr(excluded, column))
            for column in PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS
        )
    )
    return case(
        (excluded.address_key.isnot(None), excluded.address_key),
        (raw_address_changed, None),
        else_=table.c.address_key,
    )


def _location_address_key_update_sql(
    *,
    target_prefix: str,
    incoming_prefix: str,
) -> str:
    raw_address_changed = " OR ".join(
        f"{target_prefix}.{_q(column)} IS DISTINCT FROM {incoming_prefix}.{_q(column)}"
        for column in PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS
    )
    address_key = _q("address_key")
    return (
        f"CASE "
        f"WHEN {incoming_prefix}.{address_key} IS NOT NULL THEN {incoming_prefix}.{address_key} "
        f"WHEN {raw_address_changed} THEN NULL "
        f"ELSE {target_prefix}.{address_key} "
        f"END"
    )


def _preserved_source_activation_expression(
    target_metadata: Any,
    merged_metadata: Any,
) -> Any:
    """Keep an existing sealed activation marker across catalog upserts."""

    activation_marker = target_metadata.op("->")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY))
    activation_marker_v2 = target_metadata.op("->")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2))
    root_policy = target_metadata.op("->")(literal(REVIEWED_ROOT_POLICY_METADATA_KEY))
    preserved_activation = func.jsonb_build_object(
        literal("provider_directory_candidate_status"),
        literal(REVIEWED_SUBSET_VERIFIED_STATUS),
        literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY),
        activation_marker,
    )
    preserved_activation_v2 = func.jsonb_build_object(
        literal("provider_directory_candidate_status"),
        literal(PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED),
        literal(REVIEWED_ROOT_POLICY_METADATA_KEY),
        root_policy,
        literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2),
        activation_marker_v2,
    )
    return case(
        (
            func.jsonb_typeof(activation_marker) == literal("object"),
            merged_metadata.op("-")(literal(REVIEWED_ROOT_POLICY_METADATA_KEY))
            .op("-")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2))
            .op("||")(preserved_activation),
        ),
        (
            func.jsonb_typeof(activation_marker_v2) == literal("object"),
            merged_metadata.op("-")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY)).op("||")(preserved_activation_v2),
        ),
        else_=merged_metadata,
    )


def _preserved_source_activation_sql(
    target_metadata: str,
    merged_metadata: str,
) -> str:
    """Render COPY-upsert parity for sealed activation preservation."""

    activation_key = REVIEWED_SUBSET_ACTIVATION_METADATA_KEY
    activation_key_v2 = REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2
    root_policy_key = REVIEWED_ROOT_POLICY_METADATA_KEY
    return (
        "CASE WHEN pg_catalog.jsonb_typeof("
        f"{target_metadata} -> '{activation_key}') = 'object' "
        f"THEN (({merged_metadata}) - "
        f"'{root_policy_key}' - '{activation_key_v2}') || "
        "pg_catalog.jsonb_build_object("
        "'provider_directory_candidate_status', "
        f"'{REVIEWED_SUBSET_VERIFIED_STATUS}', "
        f"'{activation_key}', {target_metadata} -> '{activation_key}') "
        "WHEN pg_catalog.jsonb_typeof("
        f"{target_metadata} -> '{activation_key_v2}') = 'object' "
        f"THEN (({merged_metadata}) - '{activation_key}') || "
        "pg_catalog.jsonb_build_object("
        "'provider_directory_candidate_status', "
        f"'{PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED}', "
        f"'{root_policy_key}', {target_metadata} -> '{root_policy_key}', "
        f"'{activation_key_v2}', {target_metadata} -> '{activation_key_v2}') "
        f"ELSE {merged_metadata} END"
    )


def _preserved_source_reviewed_root_policy_expression(
    target_metadata: Any,
    merged_metadata: Any,
) -> Any:
    """Keep the audited campaign policy across catalog upserts."""

    policy = target_metadata.op("->")(literal(REVIEWED_ROOT_POLICY_METADATA_KEY))
    candidate_status = target_metadata.op("->>")(literal("provider_directory_candidate_status"))
    preserved_policy = func.jsonb_build_object(
        literal(REVIEWED_ROOT_POLICY_METADATA_KEY),
        policy,
    )
    preserved_policy_and_status = func.jsonb_build_object(
        literal(REVIEWED_ROOT_POLICY_METADATA_KEY),
        policy,
        literal("provider_directory_candidate_status"),
        candidate_status,
    )
    has_policy = func.jsonb_typeof(policy) == literal("object")
    return case(
        (
            and_(
                has_policy,
                candidate_status.in_(
                    (
                        literal(PROVIDER_DIRECTORY_ROOT_POLICY_PENDING),
                        literal(PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED),
                    )
                ),
            ),
            merged_metadata.op("||")(preserved_policy_and_status),
        ),
        (
            has_policy,
            merged_metadata.op("||")(preserved_policy),
        ),
        else_=merged_metadata,
    )


def _preserved_source_reviewed_root_policy_sql(
    target_metadata: str,
    merged_metadata: str,
) -> str:
    """Render COPY-upsert parity for campaign-policy preservation."""

    policy_key = REVIEWED_ROOT_POLICY_METADATA_KEY
    status_key = "provider_directory_candidate_status"
    policy = f"{target_metadata} -> '{policy_key}'"
    status = f"{target_metadata} ->> '{status_key}'"
    preserved_policy = f"pg_catalog.jsonb_build_object('{policy_key}', {policy})"
    preserved_policy_and_status = f"pg_catalog.jsonb_build_object('{policy_key}', {policy}, '{status_key}', {status})"
    return (
        "CASE WHEN pg_catalog.jsonb_typeof("
        f"{policy}) = 'object' AND {status} IN ("
        f"'{PROVIDER_DIRECTORY_ROOT_POLICY_PENDING}', "
        f"'{PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED}') "
        f"THEN ({merged_metadata}) || {preserved_policy_and_status} "
        "WHEN pg_catalog.jsonb_typeof("
        f"{policy}) = 'object' "
        f"THEN ({merged_metadata}) || {preserved_policy} "
        f"ELSE {merged_metadata} END"
    )


def _pending_policy_generation_reset_expression(
    target_metadata: Any,
    incoming_metadata: Any,
) -> Any:
    """Recognize one explicit unactivated policy-two to policy-one reset."""

    campaign_key = literal(PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY)
    status_key = literal("provider_directory_candidate_status")
    policy_key = literal(REVIEWED_ROOT_POLICY_METADATA_KEY)
    target_campaign = target_metadata.op("->>")(campaign_key)
    incoming_campaign = incoming_metadata.op("->>")(campaign_key)

    def _policy(required_root_count: int) -> Any:
        return func.jsonb_build_object(
            literal("policy_version"),
            literal(REVIEWED_ROOT_POLICY_VERSION),
            literal("required_root_count"),
            literal(required_root_count),
        )

    return and_(
        func.nullif(target_campaign, literal("")).isnot(None),
        func.nullif(incoming_campaign, literal("")).isnot(None),
        incoming_campaign.is_distinct_from(target_campaign),
        target_metadata.op("->>")(status_key) == literal(PROVIDER_DIRECTORY_ROOT_POLICY_PENDING),
        target_metadata.op("->")(policy_key) == _policy(2),
        incoming_metadata.op("->>")(status_key) == literal(PROVIDER_DIRECTORY_ROOT_POLICY_PENDING),
        incoming_metadata.op("->")(policy_key) == _policy(1),
        target_metadata.op("?")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY)) == literal(False),
        target_metadata.op("?")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2)) == literal(False),
        incoming_metadata.op("?")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY)) == literal(False),
        incoming_metadata.op("?")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2)) == literal(False),
    )


def _pending_policy_generation_reset_sql(
    target_metadata: str,
    incoming_metadata: str,
) -> str:
    """Render COPY-upsert parity for the closed pending reset."""

    campaign_key = PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY
    status_key = "provider_directory_candidate_status"
    policy_key = REVIEWED_ROOT_POLICY_METADATA_KEY
    activation_key = REVIEWED_SUBSET_ACTIVATION_METADATA_KEY
    activation_key_v2 = REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2

    def _policy(required_root_count: int) -> str:
        return (
            "pg_catalog.jsonb_build_object("
            f"'policy_version', '{REVIEWED_ROOT_POLICY_VERSION}', "
            f"'required_root_count', {required_root_count})"
        )

    return (
        f"NULLIF({target_metadata} ->> '{campaign_key}', '') IS NOT NULL "
        f"AND NULLIF({incoming_metadata} ->> '{campaign_key}', '') "
        "IS NOT NULL "
        f"AND {incoming_metadata} ->> '{campaign_key}' IS DISTINCT FROM "
        f"{target_metadata} ->> '{campaign_key}' "
        f"AND {target_metadata} ->> '{status_key}' = "
        f"'{PROVIDER_DIRECTORY_ROOT_POLICY_PENDING}' "
        f"AND {target_metadata} -> '{policy_key}' = {_policy(2)} "
        f"AND {incoming_metadata} ->> '{status_key}' = "
        f"'{PROVIDER_DIRECTORY_ROOT_POLICY_PENDING}' "
        f"AND {incoming_metadata} -> '{policy_key}' = {_policy(1)} "
        f"AND NOT ({target_metadata} ? '{activation_key}') "
        f"AND NOT ({target_metadata} ? '{activation_key_v2}') "
        f"AND NOT ({incoming_metadata} ? '{activation_key}') "
        f"AND NOT ({incoming_metadata} ? '{activation_key_v2}')"
    )


def _ordinary_partition_generation_reset_expression(
    target_metadata: Any,
    incoming_metadata: Any,
) -> Any:
    """Retire legacy reviewed twin-root profiles without changing transport."""

    return ordinary_reviewed_generation_reset_expression(sys.modules[__name__], target_metadata, incoming_metadata)


def _ordinary_partition_generation_reset_sql(
    target_metadata: str,
    incoming_metadata: str,
) -> str:
    """Render COPY-upsert parity for legacy reviewed twin-root resets."""

    return ordinary_reviewed_generation_reset_sql(sys.modules[__name__], target_metadata, incoming_metadata)


def _source_generation_metadata_without_state_expression(metadata: Any) -> Any:
    """Remove only mutable reviewed-generation state before a closed reset."""

    return (
        metadata.op("-")(literal("provider_directory_candidate_status"))
        .op("-")(literal(PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY))
        .op("-")(literal(REVIEWED_ROOT_POLICY_METADATA_KEY))
        .op("-")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY))
        .op("-")(literal(REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2))
    )


def _source_generation_metadata_without_state_sql(metadata: str) -> str:
    """Render the reviewed-generation state scrub for COPY upserts."""

    return (
        f"(({metadata}) - 'provider_directory_candidate_status' "
        f"- '{PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY}' "
        f"- '{REVIEWED_ROOT_POLICY_METADATA_KEY}' "
        f"- '{REVIEWED_SUBSET_ACTIVATION_METADATA_KEY}' "
        f"- '{REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2}')"
    )


def _source_metadata_update_expression(table, excluded_value):
    target_metadata = func.coalesce(table.c.metadata_json.cast(JSONB), func.jsonb_build_object())
    incoming_metadata = func.coalesce(excluded_value.cast(JSONB), func.jsonb_build_object())
    generation_reset = or_(
        _pending_policy_generation_reset_expression(
            target_metadata,
            incoming_metadata,
        ),
        _ordinary_partition_generation_reset_expression(
            target_metadata,
            incoming_metadata,
        ),
    )
    retired_replay = _ordinary_partition_generation_reset_expression(incoming_metadata, target_metadata)
    policy_preserved_metadata = _preserved_source_reviewed_root_policy_expression(
        target_metadata,
        target_metadata.op("||")(incoming_metadata),
    )
    preserved_metadata = _preserved_source_activation_expression(
        target_metadata,
        policy_preserved_metadata,
    )
    effective_metadata = case(
        (
            generation_reset,
            _source_generation_metadata_without_state_expression(target_metadata).op("||")(incoming_metadata),
        ),
        else_=preserved_metadata,
    )
    update = case(
        (
            func.coalesce(
                incoming_metadata.op("->>")(literal("provider_directory_acquisition_enabled")),
                literal("false"),
            )
            == literal("true"),
            effective_metadata.op("-")(literal("provider_directory_acquisition_blocked_reason")),
        ),
        else_=effective_metadata,
    )
    return kaiser.retired_metadata_expression(
        target_metadata, incoming_metadata, case((retired_replay, target_metadata), else_=update)
    )


def _effective_update_expression(table, statement, column: str):
    excluded_value = getattr(statement.excluded, column)
    if table.name == ProviderDirectoryCanonicalResource.__tablename__ and column == "payload_json":
        return case(
            (excluded_value.isnot(None), excluded_value),
            (
                table.c.payload_hash.is_distinct_from(statement.excluded.payload_hash),
                None,
            ),
            else_=table.c.payload_json,
        )
    if table.name == ProviderDirectoryCanonicalResource.__tablename__ and column == "first_seen_run_id":
        return func.coalesce(table.c.first_seen_run_id, excluded_value)
    if table.name == ProviderDirectoryAPIEndpoint.__tablename__ and column in {"first_seen_at", "created_at"}:
        return func.coalesce(getattr(table.c, column), excluded_value)
    if table.name == ProviderDirectorySource.__tablename__ and column == "endpoint_id":
        return kaiser.retired_endpoint_expression(table, statement.excluded)
    if table.name == ProviderDirectorySource.__tablename__ and column == "metadata_json":
        return _source_metadata_update_expression(table, excluded_value)
    if table.name == ProviderDirectorySource.__tablename__ and column in PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS:
        return case(
            (statement.excluded.last_probe_status.is_(None), getattr(table.c, column)),
            else_=excluded_value,
        )
    if column == "address_key" and _should_preserve_null_location_address_key(table):
        return _location_address_key_update_expression(table, statement.excluded)
    return excluded_value


def _source_metadata_update_sql(
    column: str,
    *,
    target_prefix: str,
    incoming_prefix: str,
) -> str:
    quoted = _q(column)
    target_metadata = f"COALESCE({target_prefix}.{quoted}::jsonb, '{{}}'::jsonb)"
    incoming_metadata = f"COALESCE({incoming_prefix}.{quoted}::jsonb, '{{}}'::jsonb)"
    merged_metadata = f"{target_metadata} || {incoming_metadata}"
    policy_preserved_metadata = _preserved_source_reviewed_root_policy_sql(
        target_metadata,
        merged_metadata,
    )
    preserved_metadata = _preserved_source_activation_sql(
        target_metadata,
        policy_preserved_metadata,
    )
    retired_replay = _ordinary_partition_generation_reset_sql(incoming_metadata, target_metadata)
    generation_reset = (
        f"({_pending_policy_generation_reset_sql(target_metadata, incoming_metadata)}) "
        "OR ("
        f"{_ordinary_partition_generation_reset_sql(target_metadata, incoming_metadata)})"
    )
    effective_metadata = (
        f"CASE WHEN {generation_reset} "
        f"THEN {_source_generation_metadata_without_state_sql(target_metadata)} "
        f"|| {incoming_metadata} ELSE {preserved_metadata} END"
    )
    return kaiser.retired_metadata_sql(
        target_metadata,
        incoming_metadata,
        (
            f"CASE WHEN ({retired_replay}) THEN {target_metadata} "
            "ELSE CASE WHEN COALESCE("
            f"{incoming_prefix}.{quoted}::jsonb ->> "
            "'provider_directory_acquisition_enabled', 'false') = 'true' "
            f"THEN ({effective_metadata}) - "
            "'provider_directory_acquisition_blocked_reason' "
            f"ELSE {effective_metadata} END END"
        ),
    )


def _effective_update_sql(table, column: str, *, target_prefix: str, incoming_prefix: str) -> str:
    if table.name == ProviderDirectoryCanonicalResource.__tablename__ and column == "payload_json":
        payload_json = _q("payload_json")
        payload_hash = _q("payload_hash")
        return (
            "CASE "
            f"WHEN {incoming_prefix}.{payload_json} IS NOT NULL "
            f"THEN {incoming_prefix}.{payload_json} "
            f"WHEN {target_prefix}.{payload_hash} IS DISTINCT FROM "
            f"{incoming_prefix}.{payload_hash} THEN NULL "
            f"ELSE {target_prefix}.{payload_json} END"
        )
    if table.name == ProviderDirectoryCanonicalResource.__tablename__ and column == "first_seen_run_id":
        return f"COALESCE({target_prefix}.{_q(column)}, {incoming_prefix}.{_q(column)})"
    if table.name == ProviderDirectoryAPIEndpoint.__tablename__ and column in {"first_seen_at", "created_at"}:
        return f"COALESCE({target_prefix}.{_q(column)}, {incoming_prefix}.{_q(column)})"
    if table.name == ProviderDirectorySource.__tablename__ and column == "endpoint_id":
        return kaiser.retired_endpoint_sql(target_prefix, incoming_prefix)
    if table.name == ProviderDirectorySource.__tablename__ and column == "metadata_json":
        return _source_metadata_update_sql(
            column,
            target_prefix=target_prefix,
            incoming_prefix=incoming_prefix,
        )
    if table.name == ProviderDirectorySource.__tablename__ and column in PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS:
        quoted = _q(column)
        probe_status = _q("last_probe_status")
        return (
            f"CASE WHEN {incoming_prefix}.{probe_status} IS NULL "
            f"THEN {target_prefix}.{quoted} "
            f"ELSE {incoming_prefix}.{quoted} "
            f"END"
        )
    if column == "address_key" and _should_preserve_null_location_address_key(table):
        return _location_address_key_update_sql(
            target_prefix=target_prefix,
            incoming_prefix=incoming_prefix,
        )
    return f"{incoming_prefix}.{_q(column)}"


async def _clear_resource_rows_seen(run_id: str | None) -> int:
    """Retire legacy seen rows; detached snapshots never write that shared ledger."""
    if not run_id:
        return 0
    from process.provider_directory_generic_source_policy import _FACTORY

    factory = _FACTORY.get()
    if getattr(factory, "storage_binding", None) is not None:
        factory._require_current_policy()
        return 0
    return int(
        await db.status(
            f"""
            DELETE FROM {_qt(_schema(), PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE)}
             WHERE run_id = CAST(:run_id AS varchar);
            """,
            run_id=run_id,
        )
        or 0
    )


def _canonical_resource_payload(row: dict[str, Any]) -> dict[str, Any]:
    return {
        key: value if key == "resource_id" else compact_v2.strip_payload_value_nuls(value)
        for key, value in row.items()
        if key not in {"source_id", "last_seen_run_id", "observed_at", "updated_at", "_acquired_resource_sha256"}
    }


def _resource_payload_for_contract(
    model: type,
    resource_row_by_field: dict[str, Any],
    resource_hash_contract: str,
) -> dict[str, Any]:
    payload_by_field = _canonical_resource_payload(resource_row_by_field)
    if model is ProviderDirectoryPractitioner and is_semantic_resource_hash_contract(resource_hash_contract):
        return canonical_practitioner_payload(payload_by_field)
    if model is ProviderDirectoryOrganization and resource_hash_contract == SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT:
        return canonical_organization_payload(payload_by_field)
    return payload_by_field


def _merge_resource_payload_for_contract(
    model: type,
    first_payload: dict[str, Any],
    second_payload: dict[str, Any],
    resource_hash_contract: str,
) -> dict[str, Any]:
    if is_semantic_resource_hash_contract(resource_hash_contract):
        resource_type = RESOURCE_TYPES_BY_MODEL.get(model)
        if resource_type is not None:
            first_payload = uhc_scan.align_replayed_resource_id_tag(
                sys.modules[__name__], resource_type, first_payload, second_payload
            )
        if model is ProviderDirectoryPractitioner:
            return merge_practitioner_semantic_payloads(first_payload, second_payload)
        if (
            model is ProviderDirectoryOrganization
            and resource_hash_contract == SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
        ):
            return merge_organization_semantic_payloads(first_payload, second_payload)
        return merge_semantic_resource_payloads(first_payload, second_payload)
    return second_payload


def _canonical_compatibility_resource_row(
    api_base: str,
    resource_type: str,
    resource_id: str,
    payload_by_field: dict[str, Any],
    observation_by_field: dict[str, Any],
    run_id: str | None,
    store_payload: bool,
    resource_hash_contract: str,
) -> dict[str, Any]:
    """Build one compatibility row from its selected observation."""

    observed_at = observation_by_field.get("observed_at") or _now()
    return {
        "canonical_api_base": api_base,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "resource_url": payload_by_field.get("resource_url"),
        "fhir_meta": payload_by_field.get("fhir_meta"),
        "fhir_self_url": payload_by_field.get("fhir_self_url"),
        "fhir_fetch_url": payload_by_field.get("fhir_fetch_url"),
        "fhir_fetch_mode": payload_by_field.get("fhir_fetch_mode"),
        "payload_hash": resource_payload_sha256_for_contract(
            payload_by_field,
            resource_hash_contract,
            resource_type=resource_type,
        ),
        "payload_json": payload_by_field if store_payload else None,
        "first_seen_run_id": run_id,
        "last_seen_run_id": run_id,
        "observed_at": observed_at,
        "updated_at": observation_by_field.get("updated_at") or observed_at,
    }


def _canonical_resource_rows(
    model,
    resource_rows: list[dict[str, Any]],
    *,
    canonical_api_base: str | None,
    run_id: str | None,
    store_payload: bool = True,
    resource_hash_contract: str = DEFAULT_RESOURCE_HASH_CONTRACT,
) -> list[dict[str, Any]]:
    """Build deterministic compatibility rows under one hash contract."""

    resource_type = RESOURCE_TYPES_BY_MODEL.get(model)
    api_base = _canonical_base(canonical_api_base)
    if not resource_type or not api_base:
        return []
    payload_by_resource_id: dict[str, dict[str, Any]] = {}
    observation_by_resource_id: dict[str, dict[str, Any]] = {}
    for resource_row_by_field in resource_rows:
        resource_id = _clean_text(resource_row_by_field.get("resource_id"))
        if not resource_id:
            continue
        incoming_payload = _resource_payload_for_contract(
            model,
            resource_row_by_field,
            resource_hash_contract,
        )
        existing_payload = payload_by_resource_id.get(resource_id)
        payload_by_resource_id[resource_id] = (
            _merge_resource_payload_for_contract(
                model,
                existing_payload,
                incoming_payload,
                resource_hash_contract,
            )
            if existing_payload is not None
            else incoming_payload
        )
        observation_by_resource_id[resource_id] = resource_row_by_field
    resource_rows_by_id: dict[str, dict[str, Any]] = {}
    for resource_id, payload_by_field in payload_by_resource_id.items():
        resource_rows_by_id[resource_id] = _canonical_compatibility_resource_row(
            api_base,
            resource_type,
            resource_id,
            payload_by_field,
            observation_by_resource_id[resource_id],
            run_id,
            store_payload,
            resource_hash_contract,
        )
    return list(resource_rows_by_id.values())


def _validated_acquired_resource_sha256(
    resource_row_by_field: dict[str, Any],
    resource_hash_contract: str,
) -> str | None:
    """Validate one optional raw-resource commitment."""

    acquired_resource_sha256 = resource_row_by_field.get("_acquired_resource_sha256")
    if acquired_resource_sha256 is not None and (
        type(acquired_resource_sha256) is not str or re.fullmatch(r"[0-9a-f]{64}", acquired_resource_sha256) is None
    ):
        raise ValueError("provider_directory_subset_acquired_content_invalid")
    if acquired_resource_sha256 is not None and is_semantic_resource_hash_contract(resource_hash_contract):
        raise ValueError("provider_directory_subset_resource_hash_contract_invalid")
    return acquired_resource_sha256


def _dataset_payloads_by_resource_id(
    model: type,
    resource_rows: list[dict[str, Any]],
    resource_hash_contract: str,
) -> tuple[dict[str, dict[str, Any]], dict[str, str | None]]:
    """Merge repeated identities and bind their raw-resource commitments."""

    payload_by_resource_id: dict[str, dict[str, Any]] = {}
    acquired_hash_by_resource_id: dict[str, str | None] = {}
    for resource_row_by_field in resource_rows:
        resource_id = _clean_text(resource_row_by_field.get("resource_id"))
        if not resource_id:
            continue
        acquired_sha256 = _validated_acquired_resource_sha256(
            resource_row_by_field,
            resource_hash_contract,
        )
        incoming_payload = _resource_payload_for_contract(
            model,
            resource_row_by_field,
            resource_hash_contract,
        )
        existing_payload = payload_by_resource_id.get(resource_id)
        payload_by_resource_id[resource_id] = (
            _merge_resource_payload_for_contract(
                model,
                existing_payload,
                incoming_payload,
                resource_hash_contract,
            )
            if existing_payload is not None
            else incoming_payload
        )
        if resource_id in acquired_hash_by_resource_id:
            if acquired_hash_by_resource_id[resource_id] != acquired_sha256:
                raise ValueError("provider_directory_subset_acquired_content_conflict")
        else:
            acquired_hash_by_resource_id[resource_id] = acquired_sha256
    return payload_by_resource_id, acquired_hash_by_resource_id


def _retained_dataset_resource_record(
    dataset_id: str,
    resource_type: str,
    resource_id: str,
    payload_by_field: dict[str, Any],
    acquired_resource_sha256: str | None,
    resource_hash_contract: str,
) -> dict[str, Any]:
    """Build one retained row under its exact persisted hash contract."""

    payload_hash = (
        subset_payload_sha256(resource_content_hash_payload(payload_by_field))
        if acquired_resource_sha256 is not None
        else resource_payload_sha256_for_contract(
            payload_by_field,
            resource_hash_contract,
            resource_type=resource_type,
        )
    )
    return {
        "dataset_id": dataset_id,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": payload_hash,
        "payload_json": payload_by_field,
        "acquired_resource_sha256": acquired_resource_sha256,
    }


def _endpoint_dataset_resource_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    *,
    dataset_id: str | None,
    resource_hash_contract: str,
) -> list[dict[str, Any]]:
    """Build deduplicated retained rows with exact contract hashes."""

    resource_type = RESOURCE_TYPES_BY_MODEL.get(model)
    if not dataset_id or not resource_type:
        return []
    if resource_hash_contract not in RESOURCE_HASH_CONTRACTS:
        raise ValueError("provider_directory_resource_hash_contract_invalid")
    payload_by_resource_id, acquired_hash_by_resource_id = _dataset_payloads_by_resource_id(
        model, resource_rows, resource_hash_contract
    )
    resource_by_id: dict[str, dict[str, Any]] = {}
    for resource_id, payload_by_field in payload_by_resource_id.items():
        resource_by_id[resource_id] = _retained_dataset_resource_record(
            dataset_id,
            resource_type,
            resource_id,
            payload_by_field,
            acquired_hash_by_resource_id[resource_id],
            resource_hash_contract,
        )
    return [resource_by_id[resource_id] for resource_id in sorted(resource_by_id)]


def materialize_provider_directory_dataset_fhir_resource(
    *,
    source_id: str,
    dataset_id: str,
    resource: dict[str, Any],
    run_id: str,
    semantic_projection_as_of: str,
    resource_hash_contract: str = SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT,
) -> dict[str, Any]:
    """Normalize one raw FHIR witness into one source-neutral dataset row."""

    projection_date = datetime.date.fromisoformat(_validated_semantic_projection_as_of(semantic_projection_as_of))
    parsed = parse_fhir_resource(
        source_id,
        resource,
        acquisition=FHIRAcquisitionContext(
            semantic_projection_as_of=projection_date,
        ),
        run_id=run_id,
    )
    if parsed is None:
        raise ValueError("provider_directory_dataset_fhir_resource_unsupported")
    model, parsed_row = parsed
    retained_rows = _endpoint_dataset_resource_rows(
        model,
        [parsed_row],
        dataset_id=dataset_id,
        resource_hash_contract=resource_hash_contract,
    )
    if len(retained_rows) != 1:
        raise ValueError("provider_directory_dataset_fhir_resource_invalid")
    return retained_rows[0]


def _upsert_changed_row_predicate(table, statement, columns: list[str], primary_keys: list[str]):
    payload_columns = [
        column
        for column in columns
        if column not in primary_keys and column not in PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS
    ]
    if not payload_columns:
        return None
    predicates = []
    for column in payload_columns:
        current_value = getattr(table.c, column)
        excluded_value = _effective_update_expression(table, statement, column)
        if isinstance(current_value.type, SQLAlchemyJSON):
            current_value = current_value.cast(JSONB)
            excluded_value = excluded_value.cast(JSONB)
        predicates.append(current_value.is_distinct_from(excluded_value))
    return or_(*predicates)


def _copy_upsert_changed_where_sql(table, columns: list[str], primary_keys: list[str]) -> str:
    payload_columns = [
        column
        for column in columns
        if column not in primary_keys and column not in PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS
    ]
    predicates: list[str] = []
    json_columns = _json_columns(table)
    target_table = _q(table.name)
    for column in payload_columns:
        quoted = _q(column)
        excluded_sql = _effective_update_sql(
            table,
            column,
            target_prefix=target_table,
            incoming_prefix="EXCLUDED",
        )
        if column in json_columns:
            predicates.append(f"{target_table}.{quoted}::jsonb IS DISTINCT FROM {excluded_sql}::jsonb")
        else:
            predicates.append(f"{target_table}.{quoted} IS DISTINCT FROM {excluded_sql}")
    return " OR ".join(predicates)


def _copy_stage_primary_key_join_sql(
    primary_keys: list[str],
    *,
    target_alias: str = "target_row",
    stage_alias: str = "stage_row",
) -> str:
    return " AND ".join(f"{target_alias}.{_q(column)} = {stage_alias}.{_q(column)}" for column in primary_keys)


def _copy_stage_changed_where_sql(
    table,
    columns: list[str],
    primary_keys: list[str],
    *,
    target_alias: str = "target_row",
    stage_alias: str = "stage_row",
) -> str:
    payload_columns = [
        column
        for column in columns
        if column not in primary_keys and column not in PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS
    ]
    missing_predicate = f"{target_alias}.{_q(primary_keys[0])} IS NULL"
    predicates = [missing_predicate]
    json_columns = _json_columns(table)
    for column in payload_columns:
        quoted = _q(column)
        incoming_sql = _effective_update_sql(
            table,
            column,
            target_prefix=target_alias,
            incoming_prefix=stage_alias,
        )
        if column in json_columns:
            predicates.append(f"{target_alias}.{quoted}::jsonb IS DISTINCT FROM {incoming_sql}::jsonb")
        else:
            predicates.append(f"{target_alias}.{quoted} IS DISTINCT FROM {incoming_sql}")
    return " OR ".join(predicates)


async def _upsert_rows_values(
    model,
    normalized: list[dict[str, Any]],
    columns: list[str],
    primary_keys: list[str],
    *,
    skip_unchanged: bool,
    transaction_session: Any | None = None,
) -> int:
    if model.__table__.info.get("managed_immutable_storage"):
        raise RuntimeError("provider_directory_generic_source_isolated_copy_required")
    if not normalized:
        return 0
    max_rows_per_statement = _max_rows_per_statement(len(columns))
    if len(normalized) > max_rows_per_statement:
        total = 0
        transaction_options = _transaction_session_options(transaction_session)
        for offset in range(0, len(normalized), max_rows_per_statement):
            total += await _upsert_rows_values(
                model,
                normalized[offset : offset + max_rows_per_statement],
                columns,
                primary_keys,
                skip_unchanged=skip_unchanged,
                **transaction_options,
            )
        return total
    table = model.__table__
    statement = pg_insert(table).values(normalized)
    updates_by_column = {
        column.name: _effective_update_expression(table, statement, column.name)
        for column in table.columns
        if column.name not in primary_keys
    }
    update_where = _upsert_changed_row_predicate(table, statement, columns, primary_keys) if skip_unchanged else None
    statement = statement.on_conflict_do_update(
        index_elements=primary_keys,
        set_=updates_by_column,
        where=update_where,
    )
    if transaction_session is not None:
        await transaction_session.execute(statement)
    else:
        async with db.session() as session:
            await session.execute(statement)
    return len(normalized)


@contextlib.asynccontextmanager
async def _copy_upsert_connection(transaction_session: Any | None):
    """Yield a COPY-capable connection inside the requested transaction."""
    if transaction_session is None:
        async with db.acquire() as acquired_connection:
            yield acquired_connection
        return
    transaction_connection = await transaction_session.connection()
    raw_connection = await transaction_connection.get_raw_connection()
    yield ConnectionProxy(db, transaction_connection, raw_connection)


def _copy_upsert_conflict_sql(
    table: Any,
    columns: list[str],
    primary_keys: list[str],
    *,
    skip_unchanged: bool,
) -> str:
    update_columns = [column for column in columns if column not in primary_keys]
    if update_columns:
        target_table = _q(table.name)
        conflict_sql = "DO UPDATE SET " + ", ".join(
            f"{_q(column)} = "
            f"{_effective_update_sql(table, column, target_prefix=target_table, incoming_prefix='EXCLUDED')}"
            for column in update_columns
        )
        update_where = _copy_upsert_changed_where_sql(table, columns, primary_keys) if skip_unchanged else ""
        if update_where:
            conflict_sql = f"{conflict_sql} WHERE {update_where}"
        return conflict_sql
    return "DO NOTHING"


def _copy_upsert_select_sql(
    table: Any,
    columns: list[str],
    primary_keys: list[str],
    *,
    quoted_stage: str,
    target_ref: str,
    skip_unchanged: bool,
) -> str:
    quoted_columns = ", ".join(_q(column) for column in columns)
    select_sql = f"SELECT {quoted_columns}\n            FROM {quoted_stage}"
    if not skip_unchanged:
        return select_sql
    stage_alias = "stage_row"
    target_alias = "target_row"
    changed_where = _copy_stage_changed_where_sql(
        table,
        columns,
        primary_keys,
        target_alias=target_alias,
        stage_alias=stage_alias,
    )
    primary_key_join = _copy_stage_primary_key_join_sql(
        primary_keys,
        target_alias=target_alias,
        stage_alias=stage_alias,
    )
    select_columns = ", ".join(f"{stage_alias}.{_q(column)}" for column in columns)
    return f"""
        SELECT {select_columns}
        FROM {quoted_stage} AS {stage_alias}
        LEFT JOIN {target_ref} AS {target_alias}
          ON {primary_key_join}
        WHERE {changed_where}
        """


async def _copy_upsert_rows(
    model,
    normalized_rows: list[dict[str, Any]],
    columns: list[str],
    primary_keys: list[str],
    *,
    skip_unchanged: bool,
    transaction_session: Any | None = None,
    ignore_conflicts: bool = False,
) -> int:
    """Copy upsert rows into the destination tables."""
    if model.__table__.info.get("managed_immutable_storage"):
        raise RuntimeError("provider_directory_generic_source_isolated_copy_required")
    table = model.__table__
    schema = table.schema or _schema()
    stage_table = _stage_table_name()
    target_ref = _qt(schema, table.name)
    quoted_stage = _q(stage_table)
    quoted_columns = ", ".join(_q(column) for column in columns)
    quoted_conflict = ", ".join(_q(column) for column in primary_keys)
    conflict_sql = (
        "DO NOTHING"
        if ignore_conflicts
        else _copy_upsert_conflict_sql(table, columns, primary_keys, skip_unchanged=skip_unchanged)
    )
    select_sql = _copy_upsert_select_sql(
        table, columns, primary_keys, quoted_stage=quoted_stage, target_ref=target_ref, skip_unchanged=skip_unchanged
    )
    json_columns = _json_columns(table)
    copy_records = [_copy_record(normalized_row, columns, json_columns) for normalized_row in normalized_rows]
    async with _copy_upsert_connection(transaction_session) as conn:
        await conn.status(
            f"""
            CREATE TEMP TABLE {quoted_stage}
            (LIKE {target_ref} INCLUDING DEFAULTS) ON COMMIT DROP;
            """
        )
        raw_conn = conn.raw_connection
        driver_conn = getattr(raw_conn, "driver_connection", raw_conn)
        copy_method = getattr(driver_conn, "copy_records_to_table", None)
        if copy_method is None:
            raise NotImplementedError("active database driver lacks copy_records_to_table")
        await copy_method(stage_table, columns=columns, records=copy_records)
        if skip_unchanged:
            await conn.status(f"ANALYZE {quoted_stage};")
        await conn.status(
            f"""
            INSERT INTO {target_ref} ({quoted_columns})
            {select_sql}
            ON CONFLICT ({quoted_conflict}) {conflict_sql};
            """
        )
    return len(normalized_rows)


async def _upsert_rows(
    model,
    resource_rows: list[dict[str, Any]],
    *,
    skip_unchanged: bool = False,
) -> int:
    if not resource_rows:
        return 0
    if model is ProviderDirectoryLocation and _has_missing_location_contact_fields(resource_rows):
        resource_rows = _attach_location_contact_fields(resource_rows)
    table = model.__table__
    columns = [column.name for column in table.columns]
    primary_keys = [column.name for column in table.primary_key.columns]
    resource_rows = _dedupe_rows_by_primary_key(primary_keys, resource_rows)
    if not resource_rows:
        return 0
    normalized_rows = [{key: resource_row.get(key) for key in columns} for resource_row in resource_rows]
    if model is ProviderDirectoryDatasetResource and _bound_upsert_session() is None:
        async with db.transaction():
            return await _upsert_normalized_rows(
                model,
                normalized_rows,
                columns,
                primary_keys,
                skip_unchanged=skip_unchanged,
            )
    return await _upsert_normalized_rows(
        model,
        normalized_rows,
        columns,
        primary_keys,
        skip_unchanged=skip_unchanged,
    )


async def _upsert_normalized_rows(
    model,
    normalized_rows: list[dict[str, Any]],
    columns: list[str],
    primary_keys: list[str],
    *,
    skip_unchanged: bool,
) -> int:
    """Apply one normalized upsert inside its already selected boundary."""
    if model.__table__.info.get("managed_immutable_storage"):
        raise RuntimeError("provider_directory_generic_source_isolated_copy_required")
    transaction_session = _bound_upsert_session()
    transaction_options = _transaction_session_options(transaction_session)
    if _is_copy_upsert_enabled() and len(normalized_rows) >= _copy_upsert_min_rows():
        try:
            return await _copy_upsert_rows(
                model,
                normalized_rows,
                columns,
                primary_keys,
                skip_unchanged=skip_unchanged,
                **transaction_options,
            )
        except Exception as exc:  # pragma: no cover - exercised on driver-specific fallback paths
            print(f"Provider Directory COPY upsert fallback for {model.__tablename__}: {_short_error(exc)}")
    return await _upsert_rows_values(
        model,
        normalized_rows,
        columns,
        primary_keys,
        skip_unchanged=skip_unchanged,
        **transaction_options,
    )


def _status_row_count(status: Any) -> int:
    if isinstance(status, int):
        return status
    if not status:
        return 0
    match = re.search(r"(\d+)(?!.*\d)", str(status))
    return int(match.group(1)) if match else 0


def provider_directory_location_contact_backfill_sql(schema: str) -> str:
    """Build SQL for provider directory location contact backfill."""
    table_ref = _qt(schema, ProviderDirectoryLocation.__tablename__)
    phone_number = _canonical_contact_number_expr("loc.telephone_number", "loc.country_code")
    phone_extension = _contact_extension_expr("loc.telephone_number")
    fax_number_digits = _canonical_contact_number_expr("loc.fax_number", "loc.country_code")
    fax_extension = _contact_extension_expr("loc.fax_number")
    return f"""
        WITH computed AS (
            SELECT loc.source_id,
                   loc.resource_id,
                   {phone_number}::varchar AS phone_number,
                   {phone_extension}::varchar AS phone_extension,
                   {fax_number_digits}::varchar AS fax_number_digits,
                   {fax_extension}::varchar AS fax_extension
              FROM {table_ref} AS loc
             WHERE NULLIF(BTRIM(COALESCE(loc.telephone_number, '')), '') IS NOT NULL
                OR NULLIF(BTRIM(COALESCE(loc.fax_number, '')), '') IS NOT NULL
        )
        UPDATE {table_ref} AS target
           SET phone_number = computed.phone_number,
               phone_extension = computed.phone_extension,
               fax_number_digits = computed.fax_number_digits,
               fax_extension = computed.fax_extension,
               updated_at = now()
          FROM computed
         WHERE target.source_id = computed.source_id
           AND target.resource_id = computed.resource_id
           AND (
                target.phone_number IS DISTINCT FROM computed.phone_number
             OR target.phone_extension IS DISTINCT FROM computed.phone_extension
             OR target.fax_number_digits IS DISTINCT FROM computed.fax_number_digits
             OR target.fax_extension IS DISTINCT FROM computed.fax_extension
           );
    """


async def backfill_provider_directory_location_contacts(*, run_id: str | None = None) -> dict[str, Any]:
    """Backfill provider directory location contacts for existing provider-directory rows."""
    from process.provider_directory_artifact_scratch_inputs import active_scratch_inputs
    from process.provider_directory_cms_preparation import active_nonprofile_sql_transaction

    if (
        active_scratch_inputs(sys.modules[__name__]) is not None
        or ProviderDirectoryLocation.__tablename__ not in _PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.get()
    ):
        from process.provider_directory_output_contact_backfill import backfill_location_contacts

        summary_by_name = await backfill_location_contacts(sys.modules[__name__], run_id=run_id)
    else:
        async with active_nonprofile_sql_transaction(sys.modules[__name__]):
            await _ensure_provider_directory_tables()
            updated = _status_row_count(await db.status(provider_directory_location_contact_backfill_sql(_schema())))
        summary_by_name = {"location_contact_rows_updated": updated}
    print("PROVIDER_DIRECTORY_CONTACT_BACKFILL_DONE\t" + json.dumps(summary_by_name, sort_keys=True, default=str))
    return summary_by_name


def _canonical_backfill_resource_sql(resource_type: str, table_name: str) -> tuple[str, str]:
    """Build SQL for canonical backfill resource."""
    schema = _schema()
    source_ref = _qt(schema, "provider_directory_source")
    resource_ref = _qt(schema, table_name)
    canonical_ref = _qt(schema, ProviderDirectoryCanonicalResource.__tablename__)
    edge_ref = _qt(schema, ProviderDirectorySourceResource.__tablename__)
    canonical_target = _q(ProviderDirectoryCanonicalResource.__tablename__)
    edge_target = _q(ProviderDirectorySourceResource.__tablename__)
    resource_type_literal = _sql_string_literal(resource_type)
    payload_sql = "(to_jsonb(r) - 'source_id' - 'last_seen_run_id' - 'observed_at' - 'updated_at')"
    base_sql = "COALESCE(NULLIF(src.canonical_api_base, ''), NULLIF(src.api_base, ''))"
    rows_where = (
        f"{base_sql} IS NOT NULL AND NULLIF(r.source_id, '') IS NOT NULL AND NULLIF(r.resource_id, '') IS NOT NULL"
    )
    canonical_sql = _render_provider_directory_sql(
        "provider_directory_canonical_resource_backfill.sql",
        {
            "CANONICAL_REF": canonical_ref,
            "BASE_SQL": base_sql,
            "RESOURCE_TYPE_SQL": resource_type_literal,
            "PAYLOAD_SQL": payload_sql,
            "RESOURCE_REF": resource_ref,
            "SOURCE_REF": source_ref,
            "ROWS_WHERE_SQL": rows_where,
            "CANONICAL_TARGET": canonical_target,
        },
    )
    edge_sql = _render_provider_directory_sql(
        "provider_directory_source_resource_backfill.sql",
        {
            "EDGE_REF": edge_ref,
            "BASE_SQL": base_sql,
            "RESOURCE_TYPE_SQL": resource_type_literal,
            "RESOURCE_REF": resource_ref,
            "SOURCE_REF": source_ref,
            "ROWS_WHERE_SQL": rows_where,
        },
    )
    return canonical_sql, edge_sql


async def backfill_provider_directory_canonical_resources(
    *,
    resources: Any = None,
) -> dict[str, Any]:
    """Backfill both canonical snapshots through one bounded native publication."""
    from process.provider_directory_output_canonical_backfill import backfill_canonical_resources

    summary_by_name = await backfill_canonical_resources(sys.modules[__name__], resources=resources)
    print("PROVIDER_DIRECTORY_CANONICAL_BACKFILL_DONE\t" + json.dumps(summary_by_name, sort_keys=True, default=str))
    return summary_by_name


def _seed_rows_from_sqlite(
    path: Path, *, limit: int | None = None, source_query: str | None = None
) -> list[dict[str, Any]]:
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    try:
        sql = "SELECT * FROM payers"
        params: list[Any] = []
        if source_query:
            sql += " WHERE lower(org_name) LIKE ? OR lower(plan_name) LIKE ?"
            needle = f"%{source_query.lower()}%"
            params.extend([needle, needle])
        sql += " ORDER BY id"
        if limit and limit > 0:
            sql += " LIMIT ?"
            params.append(limit)
        return [dict(row) for row in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _is_seed_row_query_match(row: dict[str, Any], source_query: str | None) -> bool:
    query = _clean_text(source_query)
    if not query:
        return True
    needle = query.lower()
    return any(needle in (_clean_text(row.get(field)) or "").lower() for field in ("org_name", "plan_name"))


def _has_importable_seed_override(row: dict[str, Any]) -> bool:
    source_row = _source_row_from_seed(row)
    metadata = source_row.get("metadata_json") or {}
    if not metadata.get("provider_directory_override"):
        return False
    validation = (_clean_text(source_row.get("last_validated_status")) or "").lower()
    return validation in {"", "valid", "auth_required"}


def _has_recoverable_seed_base(row: dict[str, Any]) -> bool:
    if _has_importable_seed_override(row):
        return True
    source_row = _source_row_from_seed(row)
    metadata = source_row.get("metadata_json") or {}
    return metadata.get("provider_directory_base_normalization") == "resource_or_metadata_parent_base"


class _AmeriHealthCaritasCatalogParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._in_cell = False
        self._cell_text: list[str] = []
        self._row: list[str] = []
        self._row_links: list[str] = []
        self.rows: list[tuple[list[str], list[str]]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Capture catalog link metadata from an opening HTML tag."""
        if tag in {"td", "th"}:
            self._in_cell = True
            self._cell_text = []
        if tag == "a" and self._in_cell:
            href = dict(attrs).get("href")
            if href:
                self._row_links.append(href)

    def handle_data(self, data: str) -> None:
        """Accumulate visible catalog text for the active link."""
        if self._in_cell:
            self._cell_text.append(data)

    def handle_endtag(self, tag: str) -> None:
        """Finalize the active catalog link when its HTML tag closes."""
        if tag in {"td", "th"} and self._in_cell:
            self._row.append(" ".join(" ".join(self._cell_text).split()))
            self._cell_text = []
            self._in_cell = False
        if tag == "tr" and self._row:
            self.rows.append((self._row, self._row_links))
            self._row = []
            self._row_links = []


class _HtmlLinkParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._href: str | None = None
        self._text: list[str] = []
        self.links: list[tuple[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Capture candidate URLs from an opening HTML tag."""
        if tag != "a" or self._href is not None:
            return
        href = dict(attrs).get("href")
        if not href:
            return
        self._href = href
        self._text = []

    def handle_data(self, data: str) -> None:
        """Accumulate visible text for the active HTML link."""
        if self._href is not None:
            self._text.append(data)

    def handle_endtag(self, tag: str) -> None:
        """Finalize the active HTML link when its tag closes."""
        if tag != "a" or self._href is None:
            return
        self.links.append((" ".join(" ".join(self._text).split()), self._href))
        self._href = None
        self._text = []


def _provider_api_base_from_url(url: str | None) -> str | None:
    text = _clean_text(url)
    if not text or "/provider-api" not in text:
        return None
    prefix = text.split("/provider-api", 1)[0]
    return _canonical_base(f"{prefix}/provider-api")


def _provider_directory_base_from_metadata_url(url: str | None) -> str | None:
    text = _clean_text(url)
    if not text:
        return None
    parsed = urllib.parse.urlsplit(text)
    if not parsed.scheme or not parsed.netloc:
        return None
    path = parsed.path.rstrip("/")
    if not path.lower().endswith("/metadata"):
        return None
    base_path = path[: -len("/metadata")].rstrip("/")
    if not base_path:
        return None
    return _canonical_base(urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, base_path, "", "")))


def _extract_urls_from_text(value: str | None) -> list[str]:
    text = (_clean_text(value) or "").replace("\xa0", " ")
    urls: list[str] = []
    for match in URL_IN_TEXT_RE.finditer(text):
        url = match.group(0).strip().rstrip(".,;")
        if url and url not in urls:
            urls.append(url)
    return urls


def _resource_type_from_provider_directory_url(url: str | None) -> str | None:
    canonical = _canonical_base(url)
    if not canonical:
        return None
    parsed = urllib.parse.urlsplit(canonical)
    segments = [segment for segment in parsed.path.strip("/").split("/") if segment]
    if not segments:
        return None
    resource_type_by_key = {resource_type.lower(): resource_type for resource_type in DEFAULT_RESOURCES}
    return resource_type_by_key.get(segments[-1].lower())


def _provider_directory_base_from_catalog_url(url: str | None) -> str | None:
    canonical = _canonical_base(url)
    if not canonical:
        return None
    return _resource_or_metadata_parent_base(canonical) or canonical


def _base_path(value: str | None) -> str:
    parsed = urllib.parse.urlsplit(value or "")
    return parsed.path.rstrip("/").lower()


def _is_cms_sma_base_pair_related(left: str | None, right: str | None) -> bool:
    left_base = _canonical_base(left)
    right_base = _canonical_base(right)
    if not left_base or not right_base:
        return False
    left_parts = urllib.parse.urlsplit(left_base)
    right_parts = urllib.parse.urlsplit(right_base)
    if left_parts.netloc.lower() != right_parts.netloc.lower():
        return False
    left_path = _base_path(left_base)
    right_path = _base_path(right_base)
    return (
        left_path == right_path
        or not left_path
        or not right_path
        or left_path.startswith(f"{right_path}/")
        or right_path.startswith(f"{left_path}/")
    )


def _cms_sma_selected_api_base(production_base: str, capability_bases: list[str]) -> str:
    for capability_base in capability_bases:
        if _is_cms_sma_base_pair_related(production_base, capability_base):
            return capability_base
    return production_base


def _cms_sma_header_key(value: str | None) -> str:
    return re.sub(r"[^a-z0-9]+", " ", (_clean_text(value) or "").lower()).strip()


def _cms_sma_column_index(
    headers: list[str],
    keys: set[str],
    *,
    start: int = 0,
) -> int | None:
    for index, value in enumerate(headers[start:], start=start):
        if _cms_sma_header_key(value) in keys:
            return index
    return None


def _cms_sma_cell(row: list[str], index: int | None) -> str | None:
    if index is None or index >= len(row):
        return None
    return _clean_text(row[index])


@dataclass(frozen=True)
class _CmsSmaColumnIndex:
    state: int
    source_date: int | None
    production: int
    status: int
    capability: int | None
    public: int
    refresh: int | None
    version: int | None


@dataclass(frozen=True)
class _CmsSmaRowContext:
    state: str
    status: str | None
    public_value: str | None
    validation_status: str
    source_date: str | None
    refresh: str | None
    fhir_version: str | None


def _cms_sma_columns(csv_rows: list[list[str]]) -> _CmsSmaColumnIndex | None:
    section_headers, field_headers = csv_rows[:2]
    provider_start = next(
        (
            index
            for index, cell_value in enumerate(section_headers)
            if _cms_sma_header_key(cell_value) == "provider directory endpoint information"
        ),
        0,
    )
    indices = _CmsSmaColumnIndex(
        state=_cms_sma_column_index(field_headers, {"state"}) or 0,
        source_date=_cms_sma_column_index(
            field_headers,
            {"information as of date date completing the survey"},
        ),
        production=_cms_sma_column_index(
            field_headers,
            {"provider directory production base url"},
            start=provider_start,
        )
        or 0,
        status=_cms_sma_column_index(field_headers, {"status drop down list"}, start=provider_start) or 0,
        capability=_cms_sma_column_index(field_headers, {"fhir capability statement link"}, start=provider_start),
        public=_cms_sma_column_index(
            field_headers,
            {"is the api public y n drop down list"},
            start=provider_start,
        )
        or 0,
        refresh=_cms_sma_column_index(
            field_headers,
            {"data refresh frequency e g real time hourly daily weekly monthly"},
            start=provider_start,
        ),
        version=_cms_sma_column_index(field_headers, {"fhir version drop down list"}, start=provider_start),
    )
    required_indices = (
        _cms_sma_column_index(field_headers, {"state"}),
        _cms_sma_column_index(
            field_headers,
            {"provider directory production base url"},
            start=provider_start,
        ),
        _cms_sma_column_index(field_headers, {"status drop down list"}, start=provider_start),
        _cms_sma_column_index(
            field_headers,
            {"is the api public y n drop down list"},
            start=provider_start,
        ),
    )
    return indices if all(index is not None for index in required_indices) else None


def _cms_sma_row_context(csv_row: list[str], columns: _CmsSmaColumnIndex) -> _CmsSmaRowContext | None:
    state = _cms_sma_cell(csv_row, columns.state)
    status = _cms_sma_cell(csv_row, columns.status)
    public_value = _cms_sma_cell(csv_row, columns.public)
    status_key = (status or "").strip().lower()
    if not state or status_key not in CMS_SMA_TRACKED_PROVIDER_DIRECTORY_STATUSES:
        return None
    if not (public_value or "").strip().lower().startswith("y"):
        return None
    validation_status = (
        CMS_SMA_CATALOG_VALIDATION_STATUS if status_key == "active" else CMS_SMA_CATALOG_IN_DEVELOPMENT_STATUS
    )
    return _CmsSmaRowContext(
        state=state,
        status=status,
        public_value=public_value,
        validation_status=validation_status,
        source_date=_cms_sma_cell(csv_row, columns.source_date),
        refresh=_cms_sma_cell(csv_row, columns.refresh),
        fhir_version=_cms_sma_cell(csv_row, columns.version),
    )


def _cms_sma_group_for(
    groups_by_base: dict[str, dict[str, Any]],
    api_base: str,
    capability_url_by_base: dict[str, str],
) -> dict[str, Any]:
    group = groups_by_base.setdefault(
        api_base,
        {
            "api_base": api_base,
            "endpoints": {},
            "equivalent_api_bases": [],
            "metadata_url": None,
        },
    )
    for capability_base, capability_url in capability_url_by_base.items():
        if _is_cms_sma_base_pair_related(api_base, capability_base):
            group["metadata_url"] = group["metadata_url"] or capability_url
            _append_unique(group["equivalent_api_bases"], capability_base)
    return group


def _cms_sma_endpoint_groups(csv_row: list[str], columns: _CmsSmaColumnIndex) -> dict[str, dict[str, Any]]:
    production_urls = _extract_urls_from_text(_cms_sma_cell(csv_row, columns.production))
    capability_urls = _extract_urls_from_text(_cms_sma_cell(csv_row, columns.capability))
    capability_bases: list[str] = []
    capability_url_by_base: dict[str, str] = {}
    for capability_url in capability_urls:
        capability_base = _provider_directory_base_from_metadata_url(capability_url)
        if capability_base:
            _append_unique(capability_bases, capability_base)
            capability_url_by_base.setdefault(capability_base, capability_url)
    groups_by_base: dict[str, dict[str, Any]] = {}
    for production_url in production_urls:
        production_base = _provider_directory_base_from_catalog_url(production_url)
        if not production_base:
            continue
        api_base = _cms_sma_selected_api_base(production_base, capability_bases)
        group = _cms_sma_group_for(groups_by_base, api_base, capability_url_by_base)
        _append_unique(group["equivalent_api_bases"], production_base)
        _append_unique(group["equivalent_api_bases"], production_url)
        resource_type = _resource_type_from_provider_directory_url(production_url)
        endpoint_field = RESOURCE_ENDPOINT_FIELDS.get(resource_type or "")
        if endpoint_field and endpoint_field not in group["endpoints"]:
            group["endpoints"][endpoint_field] = production_url
    if groups_by_base:
        return groups_by_base
    for capability_base in capability_bases:
        group = _cms_sma_group_for(groups_by_base, capability_base, capability_url_by_base)
        group["metadata_url"] = group["metadata_url"] or capability_url_by_base.get(capability_base)
    return groups_by_base


def _cms_sma_catalog_record(
    context: _CmsSmaRowContext,
    group: dict[str, Any],
    source_url: str,
) -> dict[str, Any]:
    api_base = group["api_base"]
    state_key = re.sub(r"[^a-z0-9]+", "-", context.state.lower()).strip("-")
    digest = hashlib.sha1(f"{context.state}|{api_base}".encode("utf-8")).hexdigest()[:8]
    metadata = {
        "provider_directory_source_catalog": CMS_SMA_ENDPOINT_DIRECTORY_SOURCE,
        "provider_directory_confirmed_catalog_url": source_url,
        "provider_directory_catalog_status": context.status,
        "provider_directory_catalog_public": context.public_value,
        "provider_directory_equivalent_api_bases": group["equivalent_api_bases"],
    }
    if group["metadata_url"]:
        metadata["provider_directory_confirmed_metadata_url"] = group["metadata_url"]
    seed_row_by_field = {
        "id": f"cms-sma-{state_key}-{digest}",
        "org_name": f"State of {context.state}",
        "plan_name": f"{context.state} Medicaid Provider Directory",
        "api_base": api_base,
        "auth_type": "none",
        "last_validated_status": context.validation_status,
        "requires_registration": False,
        "fhir_version": context.fhir_version,
        "source": CMS_SMA_ENDPOINT_DIRECTORY_SOURCE,
        "source_detail": (f"CMS SMA Endpoint Directory public Provider Directory row state={context.state}"),
        "source_url": source_url,
        "source_date": context.source_date,
        "note": (
            "Catalog-discovered public Provider Directory endpoint from the CMS State "
            "Medicaid Agency Endpoint Directory; live probe validation controls "
            "resource import."
        ),
        "metadata_json": metadata,
        **group["endpoints"],
    }
    if context.refresh:
        seed_row_by_field["data_quality_checked"] = context.refresh
    return seed_row_by_field


def _cms_sma_seed_rows_from_csv(
    csv_text: str,
    *,
    source_query: str | None = None,
    source_url: str = CMS_SMA_ENDPOINT_DIRECTORY_URL,
) -> list[dict[str, Any]]:
    """Run the cms sma endpoint directory seed rows from csv step within provider-directory ingestion."""
    csv_rows = list(csv.reader(io.StringIO(csv_text)))
    if len(csv_rows) < 2 or not (columns := _cms_sma_columns(csv_rows)):
        return []
    seed_rows: list[dict[str, Any]] = []
    for csv_row in csv_rows[2:]:
        context = _cms_sma_row_context(csv_row, columns)
        if not context:
            continue
        for group in _cms_sma_endpoint_groups(csv_row, columns).values():
            seed_row_by_field = _cms_sma_catalog_record(context, group, source_url)
            if _is_seed_row_query_match(seed_row_by_field, source_query):
                seed_rows.append(seed_row_by_field)
    return seed_rows


def _external_splash_target_url(href: str | None, *, source_url: str) -> str | None:
    text = _clean_text(href)
    if not text:
        return None
    absolute = urllib.parse.urljoin(source_url, text)
    parsed = urllib.parse.urlsplit(absolute)
    params = urllib.parse.parse_qs(parsed.query)
    for key in ("splash", "url"):
        values = params.get(key)
        if values:
            return values[0]
    return absolute


def _amerihealth_seed_rows_from_catalog_html(
    html_text: str,
    *,
    source_query: str | None = None,
    source_url: str = AMERIHEALTH_CARITAS_DOC_URL,
    source_date: str | None = None,
) -> list[dict[str, Any]]:
    parser = _AmeriHealthCaritasCatalogParser()
    parser.feed(html_text)
    seed_rows: list[dict[str, Any]] = []
    seen_plan_keys: set[tuple[str, str, str]] = set()
    for cells, links in parser.rows:
        if len(cells) < 2 or cells[0].strip().lower() == "planid":
            continue
        plan_code = _clean_text(cells[0])
        plan_name = _clean_text(cells[1])
        provider_base = next(
            (base for href in links if (base := _provider_api_base_from_url(href))),
            None,
        )
        if not plan_code or not plan_name or not provider_base:
            continue
        key = (plan_code.lower(), _payer_alias_key(plan_name), provider_base)
        if key in seen_plan_keys:
            continue
        seen_plan_keys.add(key)
        seed_row_by_field = {
            "id": f"amerihealth-caritas-{plan_code.lower()}-{hashlib.sha1(plan_name.encode('utf-8')).hexdigest()[:8]}",
            "org_name": "AmeriHealth Caritas",
            "plan_name": plan_name,
            "api_base": provider_base,
            "auth_type": "none",
            "last_validated_status": "valid",
            "requires_registration": False,
            "source": "amerihealth-caritas-developer-portal",
            "source_detail": f"official AmeriHealth Caritas Provider Directory API plan_code={plan_code}",
            "source_url": source_url,
            "source_date": source_date,
            "note": "Supplemental Provider Directory source from AmeriHealth Caritas developer portal.",
            "metadata_json": {
                "provider_directory_confirmed_base": provider_base,
                "provider_directory_confirmed_catalog_url": source_url,
                "provider_directory_confirmed_metadata_url": f"{provider_base}/metadata",
                "provider_directory_plan_code": plan_code,
                "provider_directory_supported_resources": list(AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES),
            },
        }
        if _is_seed_row_query_match(seed_row_by_field, source_query):
            seed_rows.append(seed_row_by_field)
    return seed_rows


def _read_text_from_path_or_url(path: str | None, url: str, *, timeout: int) -> tuple[str, str]:
    clean_path = _clean_text(path)
    if clean_path:
        return Path(clean_path).read_text(encoding="utf-8"), clean_path
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read().decode("utf-8", errors="replace"), url


def _seed_rows_from_amerihealth_caritas_catalog(
    *,
    source_query: str | None = None,
    timeout: int = 30,
    catalog_path: str | None = None,
    catalog_url: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    url = (
        _clean_text(catalog_url)
        or _clean_text(os.getenv(AMERIHEALTH_CARITAS_DOC_URL_ENV))
        or AMERIHEALTH_CARITAS_DOC_URL
    )
    text, source = _read_text_from_path_or_url(catalog_path, url, timeout=timeout)
    rows = _amerihealth_seed_rows_from_catalog_html(
        text,
        source_query=source_query,
        source_url=source,
    )
    return rows, {"source": source, "rows": len(rows)}


def _contra_costa_seed_row(
    provider_base: str,
    *,
    source_url: str,
    source_date: str | None = None,
    note_suffix: str | None = None,
) -> dict[str, Any]:
    note = "Supplemental Provider Directory source from Contra Costa Health APIs for Developers page."
    if note_suffix:
        note = f"{note} {note_suffix}"
    return {
        "id": f"contra-costa-health-plan-{hashlib.sha1(provider_base.encode('utf-8')).hexdigest()[:8]}",
        "org_name": "Contra Costa Health Plan",
        "plan_name": "Contra Costa Health Plan Provider Directory",
        "api_base": provider_base,
        "auth_type": "none",
        "last_validated_status": "valid",
        "requires_registration": False,
        "is_medicaid_mco": True,
        "source": "contra-costa-health-developer-page",
        "source_detail": "official Contra Costa Health Provider Directory API base URL",
        "source_url": source_url,
        "source_date": source_date,
        "note": note,
        "metadata_json": {
            "provider_directory_confirmed_base": provider_base,
            "provider_directory_supported_resources": list(PUBLIC_DIRECTORY_SEVEN_RESOURCES),
            "provider_directory_expected_nonempty_resources": sorted(STATE_EXPECTED_NONEMPTY_RESOURCES),
            "provider_directory_pagination_mode": "opaque_next_link_token",
        },
    }


def _contra_costa_seed_rows_from_html(
    html_text: str,
    *,
    source_query: str | None = None,
    source_url: str = CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL,
    source_date: str | None = None,
) -> list[dict[str, Any]]:
    parser = _HtmlLinkParser()
    parser.feed(html_text)
    rows: list[dict[str, Any]] = []
    seen_plan_keys: set[str] = set()
    for label, href in parser.links:
        label_key = re.sub(r"[^a-z0-9]+", "", (_clean_text(label) or "").lower())
        if "providerdirectoryapibaseurl" not in label_key:
            continue
        target_url = _external_splash_target_url(href, source_url=source_url)
        provider_base = _provider_directory_base_from_metadata_url(target_url)
        if not provider_base or provider_base in seen_plan_keys:
            continue
        seen_plan_keys.add(provider_base)
        row = _contra_costa_seed_row(provider_base, source_url=source_url, source_date=source_date)
        if _is_seed_row_query_match(row, source_query):
            rows.append(row)
    return rows


def _contra_costa_fallback_seed_rows(
    *,
    source_query: str | None = None,
    source_url: str = CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL,
) -> list[dict[str, Any]]:
    row = _contra_costa_seed_row(
        CONTRA_COSTA_PROVIDER_DIRECTORY_BASE,
        source_url=source_url,
        note_suffix=(
            "The official page can block automated fetches, so the importer retains the "
            "confirmed public metadata base as a fallback."
        ),
    )
    return [row] if _is_seed_row_query_match(row, source_query) else []


def _seed_rows_from_contra_costa_catalog(
    *,
    source_query: str | None = None,
    timeout: int = 30,
    catalog_path: str | None = None,
    catalog_url: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    url = (
        _clean_text(catalog_url)
        or _clean_text(os.getenv(CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL_ENV))
        or CONTRA_COSTA_PROVIDER_DIRECTORY_DOC_URL
    )
    try:
        text, catalog_source = _read_text_from_path_or_url(
            catalog_path,
            url,
            timeout=timeout,
        )
    except Exception as exc:
        seed_rows = _contra_costa_fallback_seed_rows(
            source_query=source_query,
            source_url=url,
        )
        return seed_rows, {
            "source": url,
            "rows": len(seed_rows),
            "fallback": True,
            "error": _short_error(exc),
        }
    seed_rows = _contra_costa_seed_rows_from_html(
        text,
        source_query=source_query,
        source_url=catalog_source,
    )
    if seed_rows:
        return seed_rows, {"source": catalog_source, "rows": len(seed_rows)}
    seed_rows = _contra_costa_fallback_seed_rows(
        source_query=source_query,
        source_url=catalog_source,
    )
    return seed_rows, {
        "source": catalog_source,
        "rows": len(seed_rows),
        "fallback": True,
    }


def _cms_sma_seed_rows(
    *,
    source_query: str | None = None,
    timeout: int = 30,
    catalog_path: str | None = None,
    catalog_url: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    url = (
        _clean_text(catalog_url)
        or _clean_text(os.getenv(CMS_SMA_ENDPOINT_DIRECTORY_URL_ENV))
        or CMS_SMA_ENDPOINT_DIRECTORY_URL
    )
    text, source = _read_text_from_path_or_url(catalog_path, url, timeout=timeout)
    rows = _cms_sma_seed_rows_from_csv(
        text,
        source_query=source_query,
        source_url=source,
    )
    return rows, {"source": source, "rows": len(rows)}


def _provider_directory_blocker_seed_rows(*, source_query: str | None = None) -> list[dict[str, Any]]:
    try:
        registry = json.loads(PROVIDER_DIRECTORY_BLOCKER_REGISTRY_PATH.read_text(encoding="utf-8"))
        registry_entries = validate_blocker_registry(registry)
    except (OSError, json.JSONDecodeError, SupportDocumentationError) as exc:
        raise RuntimeError("Provider Directory blocker registry is invalid") from exc
    blocker_rows = []
    for registry_entry in registry_entries:
        source_url = _clean_text(registry_entry.get("source_url"))
        blocked_reason = _clean_text(registry_entry.get("reason"))
        access_requirement = _clean_text(registry_entry.get("access_requirement"))
        row_id = _clean_text(registry_entry.get("id"))
        org_name = _clean_text(registry_entry.get("display_name"))
        plan_name = _clean_text(registry_entry.get("plan_name"))
        blocker_rows.append(
            {
                "id": row_id,
                "org_name": org_name,
                "plan_name": plan_name,
                "api_base": None,
                "auth_type": access_requirement.replace("-", " "),
                "last_validated_status": PROVIDER_DIRECTORY_CATALOG_BLOCKED_STATUS,
                "requires_registration": registry_entry.get("requires_registration") is True,
                "source": PROVIDER_DIRECTORY_BLOCKER_REGISTRY_SOURCE,
                "source_detail": _clean_text(registry_entry.get("source_detail")),
                "source_url": source_url,
                "note": _clean_text(registry_entry.get("note")),
                "metadata_json": {
                    "provider_directory_blocked": True,
                    "provider_directory_blocked_reason": blocked_reason,
                    "provider_directory_blocked_operational_status": registry_entry["operational_status"],
                    "provider_directory_blocked_acquisition_method": registry_entry["acquisition_method"],
                    "provider_directory_documented_resources": registry_entry["documented_resources"],
                    "provider_directory_live_verification": registry_entry["live_verification"],
                    "provider_directory_reviewed_at": registry_entry["reviewed_at"],
                    "provider_directory_confirmed_catalog_url": source_url,
                },
            }
        )
    return [blocker_record for blocker_record in blocker_rows if _is_seed_row_query_match(blocker_record, source_query)]


def _health_partners_plans_seed_rows(*, source_query: str | None = None) -> list[dict[str, Any]]:
    seed_row_by_field = {
        "id": "health-partners-plans-provider-directory",
        "org_name": "Health Partners Plans",
        "plan_name": "Health Partners Plans Provider Directory",
        "api_base": HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_BASE,
        "auth_type": "none",
        "last_validated_status": "valid",
        "requires_registration": False,
        "source": "health-partners-plans-fhir-root",
        "source_detail": "official Health Partners Plans public Provider Directory FHIR server",
        "source_url": HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_BASE,
        "note": "Supplemental Provider Directory source from the Health Partners Plans public FHIR server.",
    }
    return [seed_row_by_field] if _is_seed_row_query_match(seed_row_by_field, source_query) else []


def _capital_blue_cross_product_seed_rows() -> list[dict[str, Any]]:
    """Use the product metadata through the existing supplemental catalog loader."""
    return source_selection.capital_blue_cross_product_seed_rows(sys.modules[__name__])


@dataclass(frozen=True)
class _ReviewedCandidateSeed:
    row_id: str
    org_name: str
    plan_name: str
    api_base: str
    source_url: str
    resources: tuple[str, ...]
    expected_nonempty_resources: tuple[str, ...]
    seed_source: str = REVIEWED_PROVIDER_DIRECTORY_CANDIDATE_SOURCE
    requires_registration: bool = False
    acquisition_enabled: bool = True
    acquisition_blocked_reason: str | None = None
    candidate_status: str | None = None
    last_updated_partition_resources: dict[str, Any] | None = None


def _reviewed_candidate_metadata(candidate: _ReviewedCandidateSeed) -> dict[str, Any]:
    """Build one reviewed seed profile and reject ambiguous enabled states."""
    metadata = {
        "provider_directory_override": "reviewed_candidate_acquisition",
        "provider_directory_confirmed_base": candidate.api_base,
        "provider_directory_confirmed_metadata_url": f"{candidate.api_base}/metadata",
        "provider_directory_confirmed_catalog_url": candidate.source_url,
        "provider_directory_supported_resources": list(candidate.resources),
        "provider_directory_resource_page_count_caps": {resource_type: 100 for resource_type in candidate.resources},
        "provider_directory_expected_nonempty_resources": list(candidate.expected_nonempty_resources),
    }
    if candidate.last_updated_partition_resources is not None:
        metadata[LAST_UPDATED_PARTITION_METADATA_KEY] = {
            "enabled": True,
            "resources": copy.deepcopy(candidate.last_updated_partition_resources),
        }
    if candidate.acquisition_enabled:
        metadata.update(
            {
                "provider_directory_fully_enumerable_resources": list(candidate.resources),
                "provider_directory_coverage_mode": "full",
                "provider_directory_acquisition_enabled": True,
            }
        )
        if candidate.candidate_status is None:
            if (
                candidate.last_updated_partition_resources != REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES
                and candidate.row_id not in REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID
            ):
                raise RuntimeError("provider_directory_reviewed_candidate_campaign_missing")
            return metadata
        campaign_id = REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID.get(candidate.row_id)
        if not campaign_id:
            raise RuntimeError("provider_directory_reviewed_candidate_campaign_missing")
        metadata[PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY] = campaign_id
        metadata["provider_directory_candidate_status"] = candidate.candidate_status
        return metadata
    metadata.update(
        {
            "provider_directory_fully_enumerable_resources": [],
            "provider_directory_coverage_mode": "probe_only",
            "provider_directory_acquisition_enabled": False,
            "provider_directory_blocked_reason": PROVIDER_DIRECTORY_PROBE_ONLY_BLOCKED_REASON,
            "provider_directory_acquisition_blocked_reason": (
                candidate.acquisition_blocked_reason
                or (
                    "Exact broad census requests return OperationOutcome, so the "
                    "strict ranged-only completeness contract is not implemented."
                )
            ),
        }
    )
    return metadata


def _reviewed_candidate_row(candidate: _ReviewedCandidateSeed) -> dict[str, Any]:
    acquisition_summary = (
        "with historical review evidence"
        if candidate.acquisition_enabled
        else "with acquisition blocked by an incomplete census contract"
    )
    note_prefix = (
        "Acquisition controls are configured for candidate verification only; "
        if candidate.acquisition_enabled
        else "Acquisition remains disabled and fail-closed; "
    )
    return {
        "id": candidate.row_id,
        "org_name": candidate.org_name,
        "plan_name": candidate.plan_name,
        "api_base": candidate.api_base,
        "auth_type": "none",
        "last_validated_status": "valid",
        "requires_registration": candidate.requires_registration,
        "source": candidate.seed_source,
        "source_detail": (f"HealthPorta-reviewed public Provider Directory candidate {acquisition_summary}"),
        "source_url": candidate.source_url,
        "note": (note_prefix + "the source is not runnable in the public manifest or published to Profile."),
        "metadata_json": _reviewed_candidate_metadata(candidate),
    }


def _reviewed_provider_directory_candidate_seed_rows(
    *,
    source_query: str | None = None,
) -> list[dict[str, Any]]:
    """Return reviewed seeds that remain unpublished Provider Directory candidates."""

    state_resources = tuple(DEFAULT_RESOURCES)
    county_expected_resources = (
        "PractitionerRole",
        "Practitioner",
        "Organization",
        "Location",
        "HealthcareService",
    )
    reviewed_rows = [
        _reviewed_candidate_row(
            _ReviewedCandidateSeed(
                row_id="cms-sma-iowa-reviewed-candidate",
                org_name="State of Iowa",
                plan_name="Iowa Medicaid Provider Directory",
                api_base=IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE,
                source_url=CMS_SMA_ENDPOINT_DIRECTORY_URL,
                seed_source=CMS_SMA_ENDPOINT_DIRECTORY_SOURCE,
                resources=state_resources,
                expected_nonempty_resources=tuple(sorted(IOWA_MEDICAID_EXPECTED_NONEMPTY_RESOURCES)),
            )
        ),
        _reviewed_candidate_row(
            _ReviewedCandidateSeed(
                row_id="cms-sma-pennsylvania-reviewed-candidate",
                org_name="State of Pennsylvania",
                plan_name="Pennsylvania Medicaid Provider Directory",
                api_base=PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE,
                source_url=CMS_SMA_ENDPOINT_DIRECTORY_URL,
                seed_source=CMS_SMA_ENDPOINT_DIRECTORY_SOURCE,
                resources=state_resources,
                expected_nonempty_resources=tuple(sorted(STATE_EXPECTED_NONEMPTY_RESOURCES)),
            )
        ),
        _reviewed_candidate_row(
            _ReviewedCandidateSeed(
                row_id="san-bernardino-county-dbh-reviewed-candidate",
                org_name="San Bernardino County Department of Behavioral Health",
                plan_name="San Bernardino County Behavioral Health Provider Directory",
                api_base=SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE,
                source_url="https://wp.sbcounty.gov/dbh/developersapis/",
                resources=state_resources,
                expected_nonempty_resources=county_expected_resources,
            )
        ),
        _reviewed_candidate_row(
            _ReviewedCandidateSeed(
                row_id="san-mateo-county-bhrs-reviewed-candidate",
                org_name=("San Mateo County Behavioral Health and Recovery Services"),
                plan_name="San Mateo County Behavioral Health Provider Directory",
                api_base=SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE,
                source_url="https://www.smchealth.org/node/6722",
                resources=state_resources,
                expected_nonempty_resources=county_expected_resources,
            )
        ),
        _reviewed_candidate_row(
            _ReviewedCandidateSeed(
                row_id="el-dorado-county-behavioral-health-reviewed-candidate",
                org_name="El Dorado County Behavioral Health",
                plan_name="El Dorado County Behavioral Health Provider Directory",
                api_base=EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE,
                source_url=EL_DORADO_COUNTY_DEVELOPER_RESOURCES_URL,
                resources=state_resources,
                expected_nonempty_resources=county_expected_resources,
                requires_registration=True,
                acquisition_enabled=False,
                acquisition_blocked_reason=(
                    "The April 2026 county documentation requires organization registration "
                    "and approval, and the documented resource endpoint returns HTTP 401 "
                    "without that access. Exhaustive acquisition is disabled until approved "
                    "credentials are configured."
                ),
            )
        ),
        _reviewed_candidate_row(
            _ReviewedCandidateSeed(
                row_id="devoted-health-reviewed-candidate",
                org_name="Devoted Health",
                plan_name="Devoted Health Provider Directory",
                api_base=DEVOTED_PROVIDER_DIRECTORY_BASE,
                source_url="https://www.devoted.com/developers/",
                resources=PUBLIC_DIRECTORY_SEVEN_RESOURCES,
                expected_nonempty_resources=PUBLIC_DIRECTORY_SEVEN_RESOURCES,
                last_updated_partition_resources=(REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES),
            )
        ),
        _reviewed_candidate_row(
            _ReviewedCandidateSeed(
                row_id="simpra-advantage-reviewed-candidate",
                org_name="Simpra Advantage",
                plan_name="Simpra Advantage Provider Directory",
                api_base=SIMPRA_PROVIDER_DIRECTORY_BASE,
                source_url="https://simpra.healthlx.com/developers",
                resources=AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES,
                expected_nonempty_resources=AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES,
            )
        ),
        _reviewed_candidate_row(
            _ReviewedCandidateSeed(
                row_id="capital-blue-cross-reviewed-candidate",
                org_name="Capital Blue Cross",
                plan_name="Capital Blue Cross Provider Directory",
                api_base=CAPITAL_BLUE_CROSS_PROVIDER_DIRECTORY_BASE,
                source_url=(
                    "https://www.capbluecross.com/wps/portal/cap/about/developer/provider-directory-api-access-guide"
                ),
                resources=tuple(DEFAULT_RESOURCES),
                expected_nonempty_resources=PUBLIC_DIRECTORY_SEVEN_RESOURCES,
                acquisition_enabled=False,
            )
        ),
    ]
    return [
        candidate_record
        for candidate_record in reviewed_rows
        if _is_seed_row_query_match(candidate_record, source_query)
    ]


def _loaded_supplemental_catalog(
    loader: Callable[[], tuple[list[dict[str, Any]], dict[str, Any]]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    try:
        return loader()
    except Exception as failure:
        return [], {"rows": 0, "error": _short_error(failure)}


def _remote_supplemental_catalogs(
    *,
    source_query: str | None,
    timeout: int,
    amerihealth_catalog_path: str | None,
    amerihealth_catalog_url: str | None,
    contra_costa_catalog_path: str | None,
    contra_costa_catalog_url: str | None,
    cms_catalog_path: str | None,
    cms_catalog_url: str | None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    remote_rows: list[dict[str, Any]] = []
    metrics_by_catalog: dict[str, Any] = {}
    loaders_by_catalog = {
        "amerihealth_caritas": lambda: _seed_rows_from_amerihealth_caritas_catalog(
            source_query=source_query,
            timeout=timeout,
            catalog_path=amerihealth_catalog_path,
            catalog_url=amerihealth_catalog_url,
        ),
        "contra_costa": lambda: _seed_rows_from_contra_costa_catalog(
            source_query=source_query,
            timeout=timeout,
            catalog_path=contra_costa_catalog_path,
            catalog_url=contra_costa_catalog_url,
        ),
        "cms_sma_endpoint_directory": lambda: _cms_sma_seed_rows(
            source_query=source_query,
            timeout=timeout,
            catalog_path=cms_catalog_path,
            catalog_url=cms_catalog_url,
        ),
    }
    for catalog_name, loader in loaders_by_catalog.items():
        catalog_rows, catalog_metrics = _loaded_supplemental_catalog(loader)
        remote_rows.extend(catalog_rows)
        metrics_by_catalog[catalog_name] = catalog_metrics
    return remote_rows, metrics_by_catalog


def _seed_rows_from_supplemental_catalogs(
    *,
    source_query: str | None = None,
    timeout: int = 30,
    amerihealth_caritas_catalog_path: str | None = None,
    amerihealth_caritas_catalog_url: str | None = None,
    contra_costa_catalog_path: str | None = None,
    contra_costa_catalog_url: str | None = None,
    cms_sma_endpoint_directory_path: str | None = None,
    cms_sma_endpoint_directory_url: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Build rows from supplemental catalogs used to seed provider-directory discovery."""
    supplemental_rows: list[dict[str, Any]] = []
    metrics_by_name: dict[str, Any] = {"catalogs": {}}
    candidate_rows = _reviewed_provider_directory_candidate_seed_rows(source_query=source_query)
    supplemental_rows.extend(candidate_rows)
    metrics_by_name["catalogs"]["reviewed_provider_directory_candidates"] = {
        "source": REVIEWED_PROVIDER_DIRECTORY_CANDIDATE_SOURCE,
        "rows": len(candidate_rows),
    }
    remote_rows, remote_metrics_by_catalog = _remote_supplemental_catalogs(
        source_query=source_query,
        timeout=timeout,
        amerihealth_catalog_path=amerihealth_caritas_catalog_path,
        amerihealth_catalog_url=amerihealth_caritas_catalog_url,
        contra_costa_catalog_path=contra_costa_catalog_path,
        contra_costa_catalog_url=contra_costa_catalog_url,
        cms_catalog_path=cms_sma_endpoint_directory_path,
        cms_catalog_url=cms_sma_endpoint_directory_url,
    )
    supplemental_rows.extend(remote_rows)
    metrics_by_name["catalogs"].update(remote_metrics_by_catalog)
    baked_rows, baked_metrics = source_selection.baked_seed_rows(sys.modules[__name__], source_query=source_query)
    supplemental_rows.extend(baked_rows)
    metrics_by_name["catalogs"].update(baked_metrics)
    metrics_by_name["rows"] = len(supplemental_rows)
    return supplemental_rows, metrics_by_name


def _read_provider_directory_retest_results(path: Path) -> tuple[Any, list[Any]]:
    return source_selection.read_retest_results(path)


def _seed_rows_from_retest_results(path: Path, *, source_query: str | None = None) -> list[dict[str, Any]]:
    """Load normalized Provider Directory seed rows from a retest report."""
    retest_document, retest_results = _read_provider_directory_retest_results(path)
    seed_rows: list[dict[str, Any]] = []
    allowed_classifications = {"valid", "valid_non_fhir", "auth_required"}
    for index, result_record in enumerate(retest_results):
        if not isinstance(result_record, dict):
            continue
        classification = (_clean_text(result_record.get("classification")) or "").lower()
        api_base = _clean_text(result_record.get("api_base"))
        org_name = _clean_text(result_record.get("org_name"))
        if not api_base or not org_name:
            continue
        is_auth_required = classification == "auth_required"
        seed_by_field = {
            "id": _clean_text(result_record.get("payer_id")) or f"retest-{index}",
            "org_name": org_name,
            "plan_name": _clean_text(result_record.get("plan_name")) or "Provider Directory Retest",
            "api_base": api_base,
            "auth_type": (
                "open"
                if classification == "valid"
                else _clean_text(result_record.get("auth_type"))
                or ("OAuth2 Client Credentials" if is_auth_required else "none")
            ),
            "last_validated_status": classification,
            "requires_registration": is_auth_required,
            "fhir_version": _clean_text(result_record.get("fhir_version")),
            "source": "provider-directory-db-retest",
            "note": "Supplemental source from provider-directory-db retest_results.json",
            "source_detail": (
                f"retest classification={classification}; status_code={result_record.get('status_code')}"
            ),
            "source_url": _clean_text(result_record.get("url")),
            "source_date": (
                _clean_text(retest_document.get("tested_at")) if isinstance(retest_document, dict) else None
            ),
        }
        if classification not in allowed_classifications and not _has_recoverable_seed_base(seed_by_field):
            continue
        if _is_seed_row_query_match(seed_by_field, source_query):
            seed_rows.append(seed_by_field)
    return seed_rows


def _append_unique_metadata_value(metadata: dict[str, Any], key: str, value: str | None) -> None:
    clean_value = _clean_text(value)
    if not clean_value:
        return
    values = metadata.get(key)
    if not isinstance(values, list):
        values = []
    if clean_value not in values:
        values.append(clean_value)
    metadata[key] = values


def _merge_skipped_source_row_metadata(target: dict[str, Any], skipped: dict[str, Any]) -> None:
    target_metadata_by_name = target.setdefault("metadata_json", {})
    if not isinstance(target_metadata_by_name, dict):
        target_metadata_by_name = {}
        target["metadata_json"] = target_metadata_by_name
    skipped_metadata = skipped.get("metadata_json") if isinstance(skipped.get("metadata_json"), dict) else {}
    target_base = _canonical_base(target.get("canonical_api_base") or target.get("api_base"))
    for raw_base in (
        skipped.get("api_base"),
        skipped.get("canonical_api_base"),
        skipped_metadata.get("provider_directory_previous_api_base"),
        skipped_metadata.get("provider_directory_confirmed_base"),
    ):
        base = _canonical_base(raw_base)
        if base and base != target_base:
            _append_unique_metadata_value(target_metadata_by_name, "provider_directory_equivalent_api_bases", base)
    skipped_override = _clean_text(skipped_metadata.get("provider_directory_override"))
    if skipped_override:
        _append_unique_metadata_value(target_metadata_by_name, "provider_directory_merged_overrides", skipped_override)


def _dedupe_source_rows(source_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    deduped_source_rows: list[dict[str, Any]] = []
    seen_source_ids: set[str] = set()
    seen_source_keys: set[tuple[str, str, str]] = set()
    seen_org_base_keys: set[tuple[str, str]] = set()
    rows_by_source_id: dict[str, dict[str, Any]] = {}
    rows_by_source_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    rows_by_org_base_key: dict[tuple[str, str], dict[str, Any]] = {}
    for source_row_by_field in source_rows:
        source_id = _clean_text(source_row_by_field.get("source_id"))
        org_name_key = (_clean_text(source_row_by_field.get("org_name")) or "").lower()
        plan_name_key = (_clean_text(source_row_by_field.get("plan_name")) or "").lower()
        api_base_key = (
            _canonical_base(source_row_by_field.get("canonical_api_base") or source_row_by_field.get("api_base")) or ""
        )
        source_key = (org_name_key, plan_name_key, api_base_key)
        org_base_key = (org_name_key, api_base_key)
        is_retest = source_row_by_field.get("seed_source") == "provider-directory-db-retest"
        if source_id and source_id in seen_source_ids:
            _merge_skipped_source_row_metadata(rows_by_source_id[source_id], source_row_by_field)
            continue
        if is_retest and (source_key in seen_source_keys or org_base_key in seen_org_base_keys):
            # The duplicate-key guard guarantees one retained row.
            retained = rows_by_source_key.get(source_key) or rows_by_org_base_key[org_base_key]
            _merge_skipped_source_row_metadata(retained, source_row_by_field)
            continue
        if source_id:
            seen_source_ids.add(source_id)
            rows_by_source_id[source_id] = source_row_by_field
        if is_retest:
            seen_source_keys.add(source_key)
            rows_by_source_key[source_key] = source_row_by_field
        if org_name_key and api_base_key:
            seen_org_base_keys.add(org_base_key)
            rows_by_org_base_key[org_base_key] = source_row_by_field
        deduped_source_rows.append(source_row_by_field)
    return deduped_source_rows


def _download_seed_db(seed_db_url: str, destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    request = urllib.request.Request(seed_db_url, headers={"User-Agent": USER_AGENT})
    tmp = destination.with_suffix(destination.suffix + ".tmp")
    with urllib.request.urlopen(request, timeout=120) as response, tmp.open("wb") as handle:
        shutil.copyfileobj(response, handle)
    tmp.replace(destination)
    return destination


def _resolve_seed_db(
    seed_db_path: str | None, seed_db_url: str | None
) -> tuple[Path | None, tempfile.TemporaryDirectory | None]:
    if seed_db_path:
        return Path(seed_db_path), None
    if not seed_db_url:
        seed_db_url = os.getenv("HLTHPRT_PROVIDER_DIRECTORY_SEED_DB_URL", DEFAULT_SEED_DB_URL)
    tmpdir = tempfile.TemporaryDirectory()
    path = Path(tmpdir.name) / "provider_directory.db"
    return _download_seed_db(seed_db_url, path), tmpdir


def _download_retest_results(retest_results_url: str, destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    request = urllib.request.Request(retest_results_url, headers={"User-Agent": USER_AGENT})
    tmp = destination.with_suffix(destination.suffix + ".tmp")
    with urllib.request.urlopen(request, timeout=120) as response, tmp.open("wb") as handle:
        shutil.copyfileobj(response, handle)
    tmp.replace(destination)
    return destination


def _resolve_retest_results(
    retest_results_path: str | None,
    retest_results_url: str | None,
) -> tuple[Path | None, tempfile.TemporaryDirectory | None]:
    if retest_results_path:
        return Path(retest_results_path), None
    if not retest_results_url:
        retest_results_url = os.getenv("HLTHPRT_PROVIDER_DIRECTORY_RETEST_RESULTS_URL")
    if not retest_results_url:
        return None, None
    tmpdir = tempfile.TemporaryDirectory()
    path = Path(tmpdir.name) / "retest_results.json"
    return _download_retest_results(retest_results_url, path), tmpdir


def _ssl_context(*, require_verified: bool = False) -> ssl.SSLContext:
    is_tls_verified = require_verified or os.getenv(
        "HLTHPRT_PROVIDER_DIRECTORY_TLS_VERIFY",
        "true",
    ).lower() not in {"0", "false", "no"}
    context = ssl.create_default_context()
    if not is_tls_verified:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    return context


def _is_source_http_keepalive_enabled() -> bool:
    return os.getenv(SOURCE_HTTP_KEEPALIVE_ENV, "false").lower() in {
        "1",
        "true",
        "yes",
    }


def _source_http_client_session(
    *,
    require_verified_tls: bool = False,
    request_concurrency: int = 100,
    source_concurrency: int = 1,
) -> aiohttp.ClientSession:
    """Create a REST client without adding cookies or compression."""
    if type(request_concurrency) is not int or not 1 <= request_concurrency <= 100:
        raise ValueError("provider_directory_request_concurrency_invalid")
    if type(source_concurrency) is not int or source_concurrency < 1:
        raise ValueError("provider_directory_source_concurrency_invalid")
    connector = aiohttp.TCPConnector(
        ssl=_ssl_context(require_verified=require_verified_tls),
        limit=min(100, source_concurrency * request_concurrency),
        limit_per_host=request_concurrency,
        keepalive_timeout=SOURCE_HTTP_KEEPALIVE_SECONDS,
        ttl_dns_cache=300,
    )
    return aiohttp.ClientSession(
        connector=connector,
        auto_decompress=False,
        cookie_jar=aiohttp.DummyCookieJar(),
        skip_auto_headers={"Accept-Encoding"},
    )


@contextlib.asynccontextmanager
async def _source_http_session_scope(
    *,
    force: bool = False,
    require_verified_tls: bool = False,
    request_concurrency: int = 100,
    source_concurrency: int = 1,
) -> AsyncIterator[None]:
    """Reuse bounded REST connections for one resource-import run."""
    if not force and not _is_source_http_keepalive_enabled():
        yield
        return
    async with _source_http_client_session(
        require_verified_tls=require_verified_tls,
        request_concurrency=request_concurrency,
        source_concurrency=source_concurrency,
    ) as session:
        session_token = _SOURCE_HTTP_SESSION.set(session)
        slots_token = SOURCE_HTTP_REQUEST_SLOTS.set({})
        credential_locks_token = source_selection.CREDENTIAL_REQUEST_LOCKS.set({})
        try:
            yield
        finally:
            source_selection.CREDENTIAL_REQUEST_LOCKS.reset(credential_locks_token)
            SOURCE_HTTP_REQUEST_SLOTS.reset(slots_token)
            _SOURCE_HTTP_SESSION.reset(session_token)


def _source_error_payload_text(payload: dict[str, Any] | None) -> str:
    """Return normalized status text without retaining an upstream response body."""
    if not isinstance(payload, dict):
        return ""
    text_values = [
        payload.get("message"),
        payload.get("error"),
        payload.get("detail"),
    ]
    for issue_dict in payload.get("issue") or []:
        if not isinstance(issue_dict, dict):
            continue
        details_dict = issue_dict.get("details")
        text_values.append(issue_dict.get("diagnostics"))
        if isinstance(details_dict, dict):
            text_values.append(details_dict.get("text"))
    return " ".join(clean_value for clean_value in (_clean_text(value) for value in text_values) if clean_value).lower()


def _is_call_volume_quota_payload(payload: dict[str, Any] | None) -> bool:
    payload_text = _source_error_payload_text(payload)
    return "out of call volume quota" in payload_text


def _is_molina_quota_response(
    source_record: dict[str, Any],
    status_code: int | None,
    fhir_payload: dict[str, Any] | None,
) -> bool:
    api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    if api_base != MOLINA_PROVIDER_DIRECTORY_BASE or not _is_call_volume_quota_payload(fhir_payload):
        return False
    if status_code == 403:
        return True
    if status_code != 200 or not isinstance(fhir_payload, dict):
        return False
    return bool(
        fhir_payload.get("resourceType") == "OperationOutcome"
        or str(fhir_payload.get("statusCode") or "").strip() == "403"
    )


def _classify_http(
    status_code: int | None,
    error: str | None,
    payload: dict[str, Any] | None,
    provider_directory_source: dict[str, Any] | None = None,
) -> str:
    if error:
        lower = error.lower()
        if "timeout" in lower or "timed out" in lower:
            return "timeout"
        if "ssl" in lower or "certificate" in lower:
            return "ssl_error"
        if "name or service not known" in lower or "getaddrinfo" in lower:
            return "dns_failure"
        return "unreachable"
    if provider_directory_source and _is_molina_quota_response(provider_directory_source, status_code, payload):
        return "quota_exhausted"
    if status_code == 200:
        return "valid" if payload and payload.get("resourceType") == "CapabilityStatement" else "valid_non_fhir"
    if status_code in {401, 403}:
        return "auth_required"
    if status_code == 404:
        return "not_found"
    if status_code and 400 <= status_code < 500:
        return "client_error"
    if status_code and 500 <= status_code < 600:
        return "server_error"
    return f"http_{status_code}" if status_code else "unreachable"


def _decode_json_body(body: bytes) -> dict[str, Any] | None:
    try:
        payload = json.loads(body.decode("utf-8-sig", errors="replace"))
    except Exception:
        return None
    return payload if isinstance(payload, dict) else None


def _read_response_body_with_deadline(
    response: Any,
    *,
    timeout: int,
    max_bytes: int = MAX_FHIR_JSON_BODY_BYTES,
) -> bytes:
    deadline = time.monotonic() + max(1, timeout)
    chunks: list[bytes] = []
    total = 0
    while total < max_bytes:
        if time.monotonic() > deadline:
            raise TimeoutError(f"response body read exceeded {timeout}s")
        chunk = response.read(min(READ_CHUNK_BYTES, max_bytes - total))
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks)


async def _read_source_http_response_body(
    response: aiohttp.ClientResponse,
    *,
    timeout: int,
    max_bytes: int,
) -> bytes:
    """Read one bounded response while preserving the post-header deadline."""
    chunks: list[bytes] = []
    total = 0
    async with asyncio.timeout(max(1, timeout)):
        while total < max_bytes:
            chunk = await response.content.read(min(READ_CHUNK_BYTES, max_bytes - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
    return b"".join(chunks)


def _source_http_payload_with_retry_after(
    payload_by_field: dict[str, Any] | None,
    headers_by_name: Mapping[str, str],
) -> dict[str, Any] | None:
    retry_after = _clean_text(headers_by_name.get("Retry-After"))
    if not retry_after:
        return payload_by_field
    payload_by_field = dict(payload_by_field or {})
    payload_by_field[SOURCE_RETRY_AFTER_FIELD] = retry_after
    return payload_by_field


async def _read_source_http_payload(
    response: aiohttp.ClientResponse,
    *,
    timeout: int,
    allow_gzip: bool = False,
) -> dict[str, Any] | None:
    """Read JSON while retaining status metadata when an error body stalls."""
    return await fhir_response.read_source_http_payload(
        sys.modules[__name__], response, timeout=timeout, allow_gzip=allow_gzip
    )


def _source_http_redirect_result(
    exc: aiohttp.TooManyRedirects,
    *,
    started: float,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Return a deterministic redirect result without retaining its URL."""
    last_response = exc.history[-1] if exc.history else None
    elapsed_ms = int((time.monotonic() - started) * 1000)
    if last_response is None:
        return None, None, type(exc).__name__, elapsed_ms
    payload_by_field = _source_http_payload_with_retry_after(
        None,
        last_response.headers,
    )
    return last_response.status, payload_by_field, None, elapsed_ms


async def _fetch_json_with_source_session(
    session: aiohttp.ClientSession,
    url: str,
    *,
    timeout: int,
    allow_redirects: bool = True,
    preserve_url_bytes: bool = False,
    proxy_options: dict[str, Any] | None = None,
    extra_headers: dict[str, str] | None = None,
    allow_gzip: bool = False,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch FHIR JSON through a persistent source session."""
    return await fhir_response.fetch_session_json(
        sys.modules[__name__],
        session,
        url,
        timeout=timeout,
        options_by_name={
            "allow_redirects": allow_redirects,
            "preserve_url_bytes": preserve_url_bytes,
            "proxy_options": proxy_options,
            "extra_headers": extra_headers,
            "allow_gzip": allow_gzip,
        },
    )


async def _fetch_resource_rows(
    source_record: dict[str, Any],
    resource_type: str,
    *,
    per_resource_limit: int,
    page_limit: int,
    page_count: int,
    timeout: int,
    run_id: str | None,
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]] | None = None,
    row_batch_size: int = DEFAULT_STREAM_BATCH_SIZE,
    retain_rows: bool = True,
    cancel_ctx: dict[str, Any] | None = None,
    cancel_task: dict[str, Any] | None = None,
    bulk_export: bool = False,
    bulk_export_max_pending_seconds: int = (DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS),
    deadline_seconds: int = 0,
    pagination_checkpoint: PaginationCheckpointContext | None = None,
    deferred_materialization: bool = False,
    timing_progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> ResourceFetchResult | None:
    """Fetch resource rows for provider-directory ingestion."""
    return await fetch_resource_rows(
        ResourceFetchRequest(
            source_record=source_record,
            resource_type=resource_type,
            per_resource_limit=per_resource_limit,
            page_limit=page_limit,
            page_count=page_count,
            timeout=timeout,
            run_id=run_id,
            row_batch_handler=row_batch_handler,
            row_batch_size=row_batch_size,
            retain_rows=retain_rows,
            cancel_ctx=cancel_ctx,
            cancel_task=cancel_task,
            bulk_export=bulk_export,
            bulk_export_max_pending_seconds=bulk_export_max_pending_seconds,
            deadline_seconds=deadline_seconds,
            pagination_checkpoint=pagination_checkpoint,
            deferred_materialization=deferred_materialization,
            timing_progress_callback=timing_progress_callback,
        )
    )


def _empty_resource_stats() -> dict[str, Any]:
    """Return zeroed resource accounting for a source with no acquired rows."""

    return {
        "sources_attempted": 0,
        "sources_completed": 0,
        "sources_bounded": 0,
        "sources_failed": 0,
        "sources_empty": 0,
        "bulk_export_requested_sources": 0,
        "bulk_export_eligible_sources": 0,
        "bulk_export_ineligible_sources": 0,
        "bulk_export_checkpoint_blocked_sources": 0,
        "bulk_export_rest_fallback_sources": 0,
        "bulk_export_sources": 0,
        "plan_graph_complete_sources": 0,
        "collection_complete_sources": 0,
        "pages_fetched": 0,
        "rows_fetched": 0,
        "source_fetch_elapsed_ms": 0,
        "stream_write_elapsed_seconds": 0.0,
        "checkpoint_persist_elapsed_seconds": 0.0,
        "page_prefetch_eligible_sources": 0,
        "page_prefetch_started": 0,
        "page_prefetch_consumed": 0,
        "page_prefetch_discarded": 0,
        "page_prefetch_wait_seconds": 0.0,
        "pagination_cooldown_retries": 0,
        "pagination_cooldown_wait_seconds": 0.0,
        "pagination_cooldown_recovered_sources": 0,
        "pagination_cooldown_exhausted_sources": 0,
        "pagination_cooldown_deadline_blocked_sources": 0,
        "last_updated_partition_sources": 0,
        "last_updated_completeness_verified_sources": 0,
        "last_updated_unfiltered_pre": 0,
        "last_updated_ranged_root_pre": 0,
        "last_updated_exact_leaf_count_sum": 0,
        "last_updated_pass1_unique": 0,
        "last_updated_pass2_unique": 0,
        "last_updated_staged_candidate_count": 0,
        "last_updated_ranged_root_post": 0,
        "last_updated_unfiltered_post": 0,
        "caresource_opaque_cursor_sources": 0,
        "timestamp_recovery_traversal_completed_sources": 0,
        "caresource_opaque_cursor_verified_sources": 0,
        "caresource_opaque_cursor_pre_count": 0,
        "caresource_opaque_cursor_processed_rows": 0,
        "caresource_opaque_cursor_unique_candidate_rows": 0,
        "caresource_opaque_cursor_post_count": 0,
        "current_version_census_sources": 0,
        "current_version_census_verified_sources": 0,
        "current_version_census_pre_count": 0,
        "current_version_census_processed_rows": 0,
        "current_version_census_unique_candidate_rows": 0,
        "current_version_census_post_count": 0,
        **_empty_subset_resource_stats(),
    }


def _empty_subset_resource_stats() -> dict[str, int]:
    """Return explicit subset accounting without exact-census aliases."""

    return {
        "server_issued_subset_sources": 0,
        "server_issued_subset_verified_sources": 0,
        "server_issued_subset_traversal_completed_sources": 0,
        "server_issued_subset_advertised_pre": 0,
        "server_issued_subset_advertised_post": 0,
        "server_issued_subset_returned_unique": 0,
        "server_issued_subset_deficit": 0,
    }


def _bulk_export_mode_metrics(
    requested: bool,
    resource_fetch_stats: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    effective_resource_fetches = _resource_fetch_metric_total(
        resource_fetch_stats,
        "bulk_export_sources",
    )
    return {
        "requested": requested,
        "effective": effective_resource_fetches > 0,
        "requested_resource_fetches": _resource_fetch_metric_total(
            resource_fetch_stats,
            "bulk_export_requested_sources",
        ),
        "effective_resource_fetches": effective_resource_fetches,
        "ineligible_resource_fetches": _resource_fetch_metric_total(
            resource_fetch_stats,
            "bulk_export_ineligible_sources",
        ),
        "checkpoint_blocked_resource_fetches": _resource_fetch_metric_total(
            resource_fetch_stats, "bulk_export_checkpoint_blocked_sources"
        ),
        "rest_fallback_resource_fetches": _resource_fetch_metric_total(
            resource_fetch_stats, "bulk_export_rest_fallback_sources"
        ),
    }


def _resource_fetch_metric_total(
    resource_fetch_stats: dict[str, dict[str, Any]],
    metric_name: str,
) -> int:
    """Sum one numeric fetch metric across resource types."""
    return sum(int(fetch_stats.get(metric_name) or 0) for fetch_stats in resource_fetch_stats.values())


def _record_pagination_cooldown_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
) -> None:
    """Accumulate the bounded REST cooldown outcome for one fetch."""
    resource_stats["pagination_cooldown_retries"] += fetch_result.pagination_cooldown_retries
    resource_stats["pagination_cooldown_wait_seconds"] += fetch_result.pagination_cooldown_wait_seconds
    if fetch_result.is_pagination_cooldown_recovered:
        resource_stats["pagination_cooldown_recovered_sources"] += 1
    if fetch_result.is_pagination_cooldown_exhausted:
        resource_stats["pagination_cooldown_exhausted_sources"] += 1
    if fetch_result.is_pagination_cooldown_deadline_blocked:
        resource_stats["pagination_cooldown_deadline_blocked_sources"] += 1


def _record_last_updated_partition_stats(resource_stats: dict[str, Any], fetch_result: ResourceFetchResult) -> None:
    capped_partition.record_stats(sys.modules[__name__], resource_stats, fetch_result)


def _record_caresource_opaque_cursor_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
) -> None:
    if fetch_result.fetch_mode != CARESOURCE_OPAQUE_CURSOR_FETCH_MODE:
        return
    resource_stats["caresource_opaque_cursor_sources"] += 1
    proof = fetch_result.fetch_diagnostic
    if not isinstance(proof, dict) or proof.get("verified") is not True:
        return
    resource_stats["caresource_opaque_cursor_verified_sources"] += 1
    for proof_field in (
        "pre_count",
        "processed_rows",
        "unique_candidate_rows",
        "post_count",
    ):
        proof_value = proof.get(proof_field)
        if isinstance(proof_value, int) and not isinstance(proof_value, bool):
            resource_stats[f"caresource_opaque_cursor_{proof_field}"] += proof_value


def _record_current_version_census_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
) -> None:
    if fetch_result.fetch_mode == SERVER_ISSUED_SUBSET_FETCH_MODE:
        resource_stats["server_issued_subset_sources"] += 1
        proof_by_field = fetch_result.fetch_diagnostic
        if not isinstance(proof_by_field, dict) or proof_by_field.get("verified") is not True:
            return
        resource_stats["server_issued_subset_verified_sources"] += 1
        for proof_field in (
            "advertised_pre",
            "advertised_post",
            "returned_unique",
            "deficit",
        ):
            proof_value = proof_by_field.get(proof_field)
            if type(proof_value) is int:
                resource_stats[f"server_issued_subset_{proof_field}"] += proof_value
        return
    if fetch_result.fetch_mode != CURRENT_VERSION_CENSUS_FETCH_MODE:
        return
    resource_stats["current_version_census_sources"] += 1
    proof_by_field = fetch_result.fetch_diagnostic
    if not isinstance(proof_by_field, dict) or proof_by_field.get("verified") is not True:
        return
    resource_stats["current_version_census_verified_sources"] += 1
    for proof_field in (
        "pre_count",
        "processed_rows",
        "unique_candidate_rows",
        "post_count",
    ):
        proof_value = proof_by_field.get(proof_field)
        if isinstance(proof_value, int) and not isinstance(proof_value, bool):
            resource_stats[f"current_version_census_{proof_field}"] += proof_value


def _record_page_prefetch_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
) -> None:
    """Accumulate nonsecret speculative-page lifecycle metrics."""
    if fetch_result.page_prefetch_eligible:
        resource_stats["page_prefetch_eligible_sources"] += 1
    resource_stats["page_prefetch_started"] += fetch_result.page_prefetch_started
    resource_stats["page_prefetch_consumed"] += fetch_result.page_prefetch_consumed
    resource_stats["page_prefetch_discarded"] += fetch_result.page_prefetch_discarded
    resource_stats["page_prefetch_wait_seconds"] += fetch_result.page_prefetch_wait_seconds


def _record_bulk_export_fetch_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
    bulk_export_selection: str | None,
) -> None:
    """Accumulate Bulk selection and REST fallback metrics."""

    if fetch_result.fetch_mode in {"bulk_export", "checkpointed_bulk_export"}:
        resource_stats["bulk_export_sources"] += 1
    requested_selections = {
        BULK_EXPORT_SELECTION_SOURCE_INELIGIBLE,
        BULK_EXPORT_SELECTION_CHECKPOINT_REQUIRED,
        BULK_EXPORT_SELECTION_EFFECTIVE,
    }
    if bulk_export_selection in requested_selections:
        resource_stats["bulk_export_requested_sources"] += 1
    if bulk_export_selection == BULK_EXPORT_SELECTION_SOURCE_INELIGIBLE:
        resource_stats["bulk_export_ineligible_sources"] += 1
    elif bulk_export_selection == BULK_EXPORT_SELECTION_CHECKPOINT_REQUIRED:
        resource_stats["bulk_export_checkpoint_blocked_sources"] += 1
    elif bulk_export_selection == BULK_EXPORT_SELECTION_EFFECTIVE:
        resource_stats["bulk_export_eligible_sources"] += 1
    if bulk_export_selection in requested_selections and fetch_result.fetch_mode in {
        "paged",
        "partitioned_paged",
        "checkpoint_complete",
    }:
        resource_stats["bulk_export_rest_fallback_sources"] += 1


def _record_resource_fetch_stats(
    resource_stats_by_type: dict[str, dict[str, Any]],
    resource_type: str,
    fetch_result: ResourceFetchResult,
    *,
    bulk_export_selection: str | None = None,
) -> None:
    """Accumulate one resource fetch's nonsecret operational metrics."""
    resource_stats = resource_stats_by_type.setdefault(
        resource_type,
        _empty_resource_stats(),
    )
    resource_stats["sources_attempted"] += 1
    resource_stats["pages_fetched"] += fetch_result.pages_fetched
    resource_stats["rows_fetched"] += fetch_result.rows_fetched
    resource_stats["source_fetch_elapsed_ms"] += fetch_result.source_fetch_elapsed_ms
    resource_stats["stream_write_elapsed_seconds"] += fetch_result.stream_write_elapsed_seconds
    resource_stats["checkpoint_persist_elapsed_seconds"] += fetch_result.checkpoint_persist_elapsed_seconds
    _record_page_prefetch_stats(resource_stats, fetch_result)
    _record_pagination_cooldown_stats(resource_stats, fetch_result)
    if fetch_result.complete:
        resource_stats["sources_completed"] += 1
        if fetch_result.fetch_mode == timestamp_recovery.FETCH_MODE:
            resource_stats["timestamp_recovery_traversal_completed_sources"] += 1
        elif fetch_result.fetch_mode == SERVER_ISSUED_SUBSET_FETCH_MODE:
            resource_stats["server_issued_subset_traversal_completed_sources"] += 1
        else:
            resource_stats["collection_complete_sources"] += 1
    if fetch_result.is_bounded:
        resource_stats["sources_bounded"] += 1
    if fetch_result.error:
        resource_stats["sources_failed"] += 1
    if fetch_result.complete and fetch_result.rows_fetched == 0:
        resource_stats["sources_empty"] += 1
    _record_last_updated_partition_stats(resource_stats, fetch_result)
    _record_caresource_opaque_cursor_stats(resource_stats, fetch_result)
    _record_current_version_census_stats(resource_stats, fetch_result)
    _record_bulk_export_fetch_stats(
        resource_stats,
        fetch_result,
        bulk_export_selection,
    )


def _is_resource_fetch_complete_for_publish(result: ResourceFetchResult) -> bool:
    """Delegate completion accounting to the shared response checks."""
    return fhir_response.is_resource_fetch_complete_for_publish(sys.modules[__name__], result)


def _record_resource_completion(
    completion: dict[str, set[str]] | None, resource_type: str, source_ids: list[str], result: ResourceFetchResult
) -> None:
    """Delegate completion accounting to the shared response checks."""
    return fhir_response.record_resource_completion(
        sys.modules[__name__], completion, resource_type, source_ids, result
    )


def _resource_fetch_timing_diagnostic(fetch_result: ResourceFetchResult) -> dict[str, Any]:
    """Return transport, persistence, and prefetch timings and counts."""
    return fhir_response.resource_fetch_timing_diagnostic(sys.modules[__name__], fetch_result)


def _resource_fetch_completeness_diagnostics(fetch_result: ResourceFetchResult) -> dict[str, Any]:
    """Return mode-specific completeness proof fields."""
    return fhir_response.resource_fetch_completeness_diagnostics(sys.modules[__name__], fetch_result)


def _sanitized_server_issued_subset_execution_proof(proof_by_field: Any) -> dict[str, Any] | None:
    """Exclude root-specific opaque-hop hashes from status diagnostics."""
    return fhir_response.sanitized_server_issued_subset_execution_proof(sys.modules[__name__], proof_by_field)


def _server_issued_subset_internal_replay_evidence(proof_by_field: Any) -> dict[str, Any] | None:
    """Retain token-inclusive replay hashes only for sealed dataset evidence."""
    return fhir_response.server_issued_subset_internal_replay_evidence(sys.modules[__name__], proof_by_field)


def _server_issued_subset_coverage(proof_by_field: Any) -> dict[str, Any] | None:
    """Return safe resource-level coverage without implying absent targets."""
    return fhir_response.server_issued_subset_coverage(sys.modules[__name__], proof_by_field)


def _resource_fetch_diagnostic(fetch_result: ResourceFetchResult, *, rows_written: int) -> dict[str, Any]:
    """Return one resource fetch's nonsecret operational diagnostics."""
    return fhir_response.resource_fetch_diagnostic(sys.modules[__name__], fetch_result, rows_written=rows_written)


def _safe_source_fetch_diagnostic(fetch_result: ResourceFetchResult) -> dict[str, Any] | None:
    """Hide source transport detail for reviewed cursor proof modes."""
    return fhir_response.safe_source_fetch_diagnostic(sys.modules[__name__], fetch_result)


async def _update_source_resource_import_metadata(
    source_ids: list[str],
    *,
    run_id: str | None,
    diagnostics: dict[str, dict[str, Any]],
) -> None:
    if not run_id or not source_ids or not diagnostics:
        return
    payload = {
        "run_id": run_id,
        "observed_at": _now().isoformat(timespec="seconds") + "Z",
        "resources": _sanitized_resource_diagnostics(diagnostics),
    }
    payload_json = json.dumps(payload, sort_keys=True, default=str)
    for source_id in source_ids:
        await db.status(
            f"""
            UPDATE {_qt(_schema(), "provider_directory_source")}
               SET metadata_json = COALESCE(metadata_json::jsonb, '{{}}'::jsonb)
                                   || jsonb_build_object('last_resource_import', CAST(:payload AS jsonb)),
                   updated_at = now()
             WHERE source_id = :source_id;
            """,
            payload=payload_json,
            source_id=source_id,
        )


def _resource_rows_with_location_contacts(
    model: type,
    resource_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Populate retained Location contact fields before either write mode."""

    if model is ProviderDirectoryLocation and _has_missing_location_contact_fields(resource_rows):
        return _attach_location_contact_fields(resource_rows)
    return resource_rows


def _assert_practitioner_semantic_projection_as_of(
    model: type,
    resource_rows: list[dict[str, Any]],
    resource_hash_contract: str,
    semantic_projection_as_of: str | None,
) -> None:
    """Fence every v3 derived profile value to the immutable root date."""

    if model is not ProviderDirectoryPractitioner or not is_semantic_resource_hash_contract(resource_hash_contract):
        return
    expected_as_of = _validated_semantic_projection_as_of(semantic_projection_as_of)
    for resource_row_by_field in resource_rows:
        age_projection = (
            resource_row_by_field.get("age_years"),
            resource_row_by_field.get("age_as_of"),
        )
        practice_projection = (
            resource_row_by_field.get("years_of_practice"),
            resource_row_by_field.get("years_of_practice_as_of"),
            resource_row_by_field.get("years_of_practice_basis"),
            resource_row_by_field.get("years_of_practice_start_date"),
        )
        if any(projection_value is None for projection_value in age_projection) and any(
            projection_value is not None for projection_value in age_projection
        ):
            raise ValueError("provider_directory_semantic_age_projection_incomplete")
        if any(projection_value is None for projection_value in practice_projection) and any(
            projection_value is not None for projection_value in practice_projection
        ):
            raise ValueError("provider_directory_semantic_practice_projection_incomplete")
        for observed_as_of in (
            age_projection[1],
            practice_projection[1],
        ):
            if observed_as_of is not None and observed_as_of != expected_as_of:
                raise ValueError("provider_directory_semantic_projection_as_of_mismatch")


async def _persist_endpoint_dataset_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    dataset_id: str | None,
    *,
    resource_hash_contract: str,
    semantic_projection_as_of: str | None,
) -> list[dict[str, Any]]:
    """Prepare purely, then append observations and page proof within the original publisher transaction."""
    from process.provider_directory_generic_source_completion import persist_ordered_endpoint_dataset_rows

    return await persist_ordered_endpoint_dataset_rows(
        sys.modules[__name__],
        model,
        resource_rows,
        dataset_id,
        resource_hash_contract=resource_hash_contract,
        semantic_projection_as_of=semantic_projection_as_of,
    )


def _validated_endpoint_dataset_resource_scope(
    raw_scope: Any,
) -> tuple[str, ...]:
    """Return one canonical list of supported resource families."""

    if (
        type(raw_scope) is not list
        or not raw_scope
        or not all(
            isinstance(resource_type, str)
            and resource_type == resource_type.strip()
            and resource_type in DEFAULT_RESOURCES
            for resource_type in raw_scope
        )
        or len(set(raw_scope)) != len(raw_scope)
        or raw_scope != sorted(raw_scope)
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return tuple(raw_scope)


def _endpoint_dataset_parent_metadata(
    parent_by_field: Mapping[str, Any],
) -> Mapping[str, Any]:
    """Decode one parent metadata object without normalizing its identity."""

    metadata = parent_by_field.get("publication_metadata_json")
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except json.JSONDecodeError as error:
            raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid") from error
    if not isinstance(metadata, Mapping):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return metadata


def _endpoint_dataset_parent_selected_resources(
    parent_by_field: Mapping[str, Any],
) -> tuple[str, ...]:
    """Return the crawl-root scope committed by one parent."""

    metadata = _endpoint_dataset_parent_metadata(parent_by_field)
    return _validated_endpoint_dataset_resource_scope(metadata.get("selected_resources"))


def _endpoint_dataset_parent_proof_resource_scope(
    parent_by_field: Mapping[str, Any],
    resource_hash_contract: str,
) -> tuple[str, ...] | None:
    """Return the exact v3 proof closure while preserving old contracts."""

    if not is_semantic_resource_hash_contract(resource_hash_contract):
        raw_metadata = parent_by_field.get("publication_metadata_json")
        if raw_metadata is None:
            return None
        metadata = _endpoint_dataset_parent_metadata(parent_by_field)
        if PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY in metadata:
            raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
        return None
    metadata = _endpoint_dataset_parent_metadata(parent_by_field)
    selected_resources = _endpoint_dataset_parent_selected_resources(parent_by_field)
    proof_resource_scope = _validated_endpoint_dataset_resource_scope(
        metadata.get(PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY)
    )
    if not set(selected_resources).issubset(proof_resource_scope):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return proof_resource_scope


async def _lock_endpoint_dataset_resource_family(database_executor: Any, dataset_id: str, resource_type: str) -> None:
    """Require the publisher; the immutable header/candidate lifecycle fences writes."""
    from process.provider_directory_generic_source_adapters import require_source_transaction

    require_source_transaction()


def _validated_semantic_dataset_payload(
    dataset_row_by_field: Mapping[str, Any],
    resource_type: str,
    resource_hash_contract: str,
) -> dict[str, Any]:
    """Return semantic payload only when its contract hash is valid."""

    payload_by_field = dataset_row_by_field.get("payload_json")
    if not isinstance(payload_by_field, dict):
        raise RuntimeError("provider_directory_semantic_resource_payload_invalid")
    if dataset_row_by_field.get("acquired_resource_sha256") is not None:
        raise RuntimeError("provider_directory_semantic_resource_subset_invalid")
    expected_payload_hash = resource_payload_sha256_for_contract(
        payload_by_field,
        resource_hash_contract,
        resource_type=resource_type,
    )
    if dataset_row_by_field.get("payload_hash") != expected_payload_hash:
        raise RuntimeError("provider_directory_semantic_resource_payload_hash_mismatch")
    return payload_by_field


def _merged_semantic_dataset_payload(
    resource_type: str,
    first_payload: Mapping[str, Any],
    second_payload: Mapping[str, Any],
    resource_hash_contract: str,
) -> dict[str, Any]:
    """Merge only the reviewed semantic shape for one repeated identity."""

    if resource_type == "Practitioner":
        return merge_practitioner_semantic_payloads(
            first_payload,
            second_payload,
        )
    if resource_type == "Organization" and resource_hash_contract == SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT:
        return merge_organization_semantic_payloads(
            first_payload,
            second_payload,
        )
    return merge_semantic_resource_payloads(first_payload, second_payload)


@dataclass(frozen=True)
class _EndpointDatasetBatchIdentity:
    dataset_id: str
    resource_type: str


def _endpoint_dataset_batch_identity(
    incoming_dataset_rows: list[dict[str, Any]],
    dataset_id: str | None,
) -> _EndpointDatasetBatchIdentity:
    """Require one dataset and one resource family per mutable batch."""

    resolved_dataset_ids = {
        _clean_text(dataset_row_by_field.get("dataset_id")) for dataset_row_by_field in incoming_dataset_rows
    }
    if dataset_id is not None:
        resolved_dataset_ids.add(dataset_id)
    if None in resolved_dataset_ids or len(resolved_dataset_ids) != 1:
        raise RuntimeError("provider_directory_semantic_union_dataset_scope_invalid")
    resource_types = {
        _clean_text(dataset_row_by_field.get("resource_type")) for dataset_row_by_field in incoming_dataset_rows
    }
    if None in resource_types or len(resource_types) != 1:
        raise RuntimeError("provider_directory_semantic_resource_type_scope_invalid")
    resolved_dataset_id = next(iter(resolved_dataset_ids))
    resource_type = next(iter(resource_types))
    assert resolved_dataset_id is not None
    assert resource_type is not None
    return _EndpointDatasetBatchIdentity(
        dataset_id=resolved_dataset_id,
        resource_type=resource_type,
    )


def _incoming_semantic_dataset_rows_by_id(
    incoming_dataset_rows: list[dict[str, Any]],
    resource_type: str,
    resource_hash_contract: str,
    semantic_projection_as_of: str | None,
) -> dict[str, dict[str, Any]]:
    """Validate and index one duplicate-free v3 resource-family batch."""

    incoming_by_id: dict[str, dict[str, Any]] = {}
    for incoming_dataset_row in incoming_dataset_rows:
        resource_id = _clean_text(incoming_dataset_row.get("resource_id"))
        if resource_id is None:
            raise RuntimeError("provider_directory_semantic_resource_identity_invalid")
        incoming_payload = _validated_semantic_dataset_payload(
            incoming_dataset_row,
            resource_type,
            resource_hash_contract,
        )
        if resource_type == "Practitioner":
            _assert_practitioner_semantic_projection_as_of(
                ProviderDirectoryPractitioner,
                [incoming_payload],
                resource_hash_contract,
                semantic_projection_as_of,
            )
        if resource_id in incoming_by_id:
            raise RuntimeError("provider_directory_semantic_resource_batch_duplicate")
        incoming_by_id[resource_id] = incoming_dataset_row
    return incoming_by_id


async def _accumulated_endpoint_dataset_rows(
    database_executor: Any,
    incoming_dataset_rows: list[dict[str, Any]],
    *,
    dataset_id: str | None = None,
    resource_hash_contract: str | None,
    semantic_projection_as_of: str | None = None,
) -> list[dict[str, Any]]:
    """Prepare observations purely; complete-key union happens after intake closes."""
    from process.provider_directory_generic_source_adapters import require_source_transaction

    require_source_transaction()
    if not incoming_dataset_rows:
        return incoming_dataset_rows
    if resource_hash_contract not in RESOURCE_HASH_CONTRACTS:
        raise RuntimeError("provider_directory_resource_hash_contract_required")
    identity = _endpoint_dataset_batch_identity(incoming_dataset_rows, dataset_id)
    if is_semantic_resource_hash_contract(resource_hash_contract):
        _incoming_semantic_dataset_rows_by_id(
            incoming_dataset_rows, identity.resource_type, resource_hash_contract, semantic_projection_as_of
        )
    return incoming_dataset_rows


async def _upsert_deferred_resource_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    *,
    dataset_id: str | None,
    track_seen: bool,
    resource_hash_contract: str | None = None,
    semantic_projection_as_of: str | None = None,
) -> int:
    """Retain a checkpointed FHIR batch without compatibility materialization."""

    if not resource_rows:
        return 0
    if not dataset_id:
        raise ValueError("provider_directory_deferred_typed_materialization_dataset_required")
    if track_seen:
        raise ValueError("provider_directory_deferred_typed_materialization_seen_tracking_unsupported")
    if resource_hash_contract is None:
        raise ValueError("provider_directory_resource_hash_contract_required")
    resource_rows = _resource_rows_with_location_contacts(model, resource_rows)
    dataset_rows = await _persist_endpoint_dataset_rows(
        model,
        resource_rows,
        dataset_id,
        resource_hash_contract=resource_hash_contract,
        semantic_projection_as_of=semantic_projection_as_of,
    )
    return len(dataset_rows)


def _endpoint_dataset_write_scope(
    source_record: Mapping[str, Any],
    dataset_id: str | None = None,
) -> EndpointDatasetWriteScope | None:
    """Build one complete dataset-write scope from prepared source state."""

    resolved_dataset_id = _clean_text(dataset_id or source_record.get("_endpoint_dataset_id"))
    if not resolved_dataset_id:
        return None
    return EndpointDatasetWriteScope(
        dataset_id=resolved_dataset_id,
        resource_hash_contract=source_record.get("_resource_hash_contract"),
        semantic_projection_as_of=source_record.get("_semantic_projection_as_of"),
    )


@dataclass(frozen=True)
class _ResourceWriteIdentity:
    dataset_id: str | None
    resource_hash_contract: str
    semantic_projection_as_of: str | None


def _resolved_resource_write_identity(
    options: ProviderDirectoryResourceWriteOptions,
) -> _ResourceWriteIdentity:
    """Resolve and validate one write's dataset-scoped hash identity."""

    dataset_scope = options.dataset_scope
    if dataset_scope is not None and options.resource_hash_contract not in {
        None,
        dataset_scope.resource_hash_contract,
    }:
        raise ValueError("provider_directory_resource_hash_contract_scope_mismatch")
    if dataset_scope is not None and options.semantic_projection_as_of not in {
        None,
        dataset_scope.semantic_projection_as_of,
    }:
        raise ValueError("provider_directory_semantic_projection_scope_mismatch")
    resource_hash_contract = (
        dataset_scope.resource_hash_contract
        if dataset_scope
        else options.resource_hash_contract or TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT
    )
    projection_as_of = dataset_scope.semantic_projection_as_of if dataset_scope else options.semantic_projection_as_of
    if resource_hash_contract not in RESOURCE_HASH_CONTRACTS:
        raise ValueError("provider_directory_resource_hash_contract_invalid")
    if is_semantic_resource_hash_contract(resource_hash_contract):
        projection_as_of = _validated_semantic_projection_as_of(projection_as_of)
    return _ResourceWriteIdentity(
        dataset_id=dataset_scope.dataset_id if dataset_scope else None,
        resource_hash_contract=resource_hash_contract,
        semantic_projection_as_of=projection_as_of,
    )


def _prepared_resource_write_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    options: ProviderDirectoryResourceWriteOptions,
    write_identity: _ResourceWriteIdentity,
) -> list[dict[str, Any]]:
    """Apply deterministic derivations and enforce the projection date."""

    prepared_rows = (
        _resource_rows_with_location_contacts(model, resource_rows)
        if options.derive_location_contacts
        else resource_rows
    )
    if (
        model is ProviderDirectoryOrganization
        and write_identity.resource_hash_contract == SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
    ):
        prepared_rows = [
            canonical_organization_payload(resource_row_by_field) for resource_row_by_field in prepared_rows
        ]
    _assert_practitioner_semantic_projection_as_of(
        model,
        prepared_rows,
        write_identity.resource_hash_contract,
        write_identity.semantic_projection_as_of,
    )
    return prepared_rows


async def _persist_compatible_resource_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    options: ProviderDirectoryResourceWriteOptions,
    write_identity: _ResourceWriteIdentity,
) -> int:
    """Persist isolated SOURCE; serving compatibility rows use completed stages."""

    if write_identity.dataset_id is None:
        raise RuntimeError("provider_directory_output_snapshot_dataset_scope_required")
    dataset_rows = await _persist_endpoint_dataset_rows(
        model,
        resource_rows,
        write_identity.dataset_id,
        resource_hash_contract=write_identity.resource_hash_contract,
        semantic_projection_as_of=(write_identity.semantic_projection_as_of),
    )
    return len(dataset_rows)


async def _upsert_resource_rows(
    model: type,
    resource_rows: list[dict[str, Any]],
    *,
    options: ProviderDirectoryResourceWriteOptions,
) -> int:
    """Persist one FHIR batch with its durable dataset proof shard."""

    if not resource_rows:
        return 0
    if options.dataset_scope is None:
        raise RuntimeError("provider_directory_output_snapshot_dataset_scope_required")
    write_identity = _resolved_resource_write_identity(options)
    prepared_rows = _prepared_resource_write_rows(
        model,
        resource_rows,
        options,
        write_identity,
    )
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(db):
        return await _persist_compatible_resource_rows(
            model,
            prepared_rows,
            options,
            write_identity,
        )


async def _delete_stale_rows_with_seen_table(
    model: type,
    source_id: str,
    run_id: str,
    resource_type: str,
    seen_table: str | None,
) -> int:
    seen_ref = _qt(
        _schema(),
        seen_table or PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE,
    )
    run_filter = "AND seen.run_id = CAST(:run_id AS varchar)" if not seen_table else ""
    await db.status(
        f"""
        DELETE FROM {_qt(_schema(), ProviderDirectorySourceResource.__tablename__)} AS edge
         WHERE edge.source_id = :source_id
           AND edge.resource_type = :resource_type
           AND NOT EXISTS (
                SELECT 1
                  FROM {seen_ref} AS seen
                 WHERE seen.resource_type = :resource_type
                   {run_filter}
                   AND seen.source_id = edge.source_id
                   AND seen.resource_id = edge.resource_id
           );
        """,
        source_id=source_id,
        run_id=run_id,
        resource_type=resource_type,
    )
    return int(
        await db.status(
            f"""
            DELETE FROM {_qt(_schema(), model.__tablename__)} AS resource
             WHERE resource.source_id = :source_id
               AND NOT EXISTS (
                    SELECT 1
                      FROM {seen_ref} AS seen
                     WHERE seen.resource_type = :resource_type
                       {run_filter}
                       AND seen.source_id = resource.source_id
                       AND seen.resource_id = resource.resource_id
               );
            """,
            source_id=source_id,
            run_id=run_id,
            resource_type=resource_type,
        )
        or 0
    )


async def _delete_stale_resource_rows(
    model: type,
    source_id: str,
    run_id: str | None,
    *,
    use_seen_table: bool = False,
    seen_table: str | None = None,
) -> int:
    """Delete stale resource rows after a successful snapshot refresh."""
    if not run_id:
        return 0
    resource_type = RESOURCE_TYPES_BY_MODEL.get(model)
    if (use_seen_table or seen_table) and resource_type:
        return await _delete_stale_rows_with_seen_table(
            model,
            source_id,
            run_id,
            resource_type,
            seen_table,
        )
    if resource_type:
        await db.status(
            f"""
            DELETE FROM {_qt(_schema(), ProviderDirectorySourceResource.__tablename__)}
             WHERE source_id = :source_id
               AND resource_type = :resource_type
               AND last_seen_run_id IS DISTINCT FROM :run_id;
            """,
            source_id=source_id,
            run_id=run_id,
            resource_type=resource_type,
        )
    return int(
        await db.status(
            f"""
            DELETE FROM {_qt(_schema(), model.__tablename__)}
             WHERE source_id = :source_id
               AND last_seen_run_id IS DISTINCT FROM :run_id;
            """,
            source_id=source_id,
            run_id=run_id,
        )
        or 0
    )


SOURCE_CATALOG_STALE_TABLE_MODELS = (
    *RESOURCE_MODELS,
    ProviderDirectoryCapability,
    ProviderDirectorySourceResource,
)


def _is_source_catalog_stale_cleanup_enabled(
    *,
    stale_cleanup: bool,
    full_refresh: bool,
    source_query: str | None,
    limit: int | None,
    requested_source_ids: list[str] | tuple[str, ...] | None = None,
    retest_results_configured: bool = True,
) -> bool:
    return bool(
        stale_cleanup
        and full_refresh
        and not source_query
        and not limit
        and not requested_source_ids
        and retest_results_configured
    )


def _configured_catalog_protected_source_ids(
    task: dict[str, Any], catalog_source_rows: Iterable[Mapping[str, Any]] = ()
) -> list[str]:
    """Return explicit and manifest-pinned acquisition source IDs to retain."""
    configured_source_ids = _clean_source_id_list(
        task.get("protected_source_ids") or task.get("provider_directory_protected_source_ids")
    )
    try:
        manifest = json.loads(PROVIDER_DIRECTORY_ENDPOINT_ACQUISITION_MANIFEST_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("provider_directory_acquisition_manifest_unavailable") from exc
    entries = manifest.get("entries") if isinstance(manifest, dict) else None
    if not isinstance(entries, list):
        raise RuntimeError("provider_directory_acquisition_manifest_invalid")
    for entry in entries:
        if not isinstance(entry, dict):
            raise RuntimeError("provider_directory_acquisition_manifest_invalid")
        if entry.get("classification") in PROVIDER_DIRECTORY_CATALOG_RETENTION_CLASSIFICATIONS:
            configured_source_ids.extend(_clean_source_id_list(entry.get("source_ids")))
    configured_source_ids.extend(
        source_id
        for row in catalog_source_rows
        if _canonical_base(row.get("canonical_api_base") or row.get("api_base")) == anthem.API_BASE
        and (source_id := _clean_text(row.get("source_id")))
    )
    return sorted(set(configured_source_ids))


async def _delete_stale_provider_directory_source_catalog(
    current_source_ids: list[str],
    *,
    protected_source_ids: list[str] | tuple[str, ...] | None = None,
) -> dict[str, Any]:
    """Delete stale catalog rows only after every protected alias is verified."""
    retained_source_ids = sorted(
        {cleaned_source_id for source_id in current_source_ids if (cleaned_source_id := _clean_text(source_id))}
    )
    protected_ids = sorted(
        {_clean_text(source_id) for source_id in protected_source_ids or () if _clean_text(source_id)}
    )
    existing_protected_ids, missing_protected_ids = await _resolve_protected_catalog_source_ids(protected_ids)
    if missing_protected_ids:
        return {"deleted": {}, "protected_source_ids_missing": missing_protected_ids}
    retained_source_ids = sorted(set(retained_source_ids).union(existing_protected_ids))
    if not retained_source_ids:
        return {"deleted": {}, "protected_source_ids_missing": []}
    deleted_rows = await _delete_source_catalog_rows_except(retained_source_ids)
    return {"deleted": deleted_rows, "protected_source_ids_missing": []}


async def _resolve_protected_catalog_source_ids(
    protected_source_ids: list[str],
) -> tuple[set[str], list[str]]:
    """Resolve every protected alias or report the exact missing IDs."""
    if not protected_source_ids:
        return set(), []
    protected_source_records = await db.all(
        f"""
        SELECT source_id
          FROM {_qt(_schema(), ProviderDirectorySource.__tablename__)}
         WHERE source_id = ANY(CAST(:source_ids AS varchar[]));
        """,
        source_ids=protected_source_ids,
    )
    existing_source_ids = {
        source_id
        for source_record in protected_source_records
        if (source_id := _clean_text(source_record.get("source_id")))
    }
    missing_source_ids = sorted(set(protected_source_ids) - existing_source_ids)
    return existing_source_ids, missing_source_ids


async def _delete_source_catalog_rows_except(
    retained_source_ids: list[str],
) -> dict[str, int]:
    """Delete source-catalog rows not owned by the retained aliases."""
    query_params_by_name = {"source_ids": sorted(source_selection.RETAINED_SOURCE_IDS.union(retained_source_ids))}
    deleted_row_counts_by_table: dict[str, int] = {}
    predicate = "NOT (source_id = ANY(CAST(:source_ids AS varchar[])))"
    for model in SOURCE_CATALOG_STALE_TABLE_MODELS:
        count = int(
            await db.status(
                f"""
                DELETE FROM {_qt(_schema(), model.__tablename__)}
                 WHERE {predicate};
                """,
                **query_params_by_name,
            )
            or 0
        )
        if count:
            deleted_row_counts_by_table[model.__tablename__] = count
    source_count = int(
        await db.status(
            f"""
            DELETE FROM {_qt(_schema(), ProviderDirectorySource.__tablename__)}
             WHERE {predicate};
            """,
            **query_params_by_name,
        )
        or 0
    )
    if source_count:
        deleted_row_counts_by_table[ProviderDirectorySource.__tablename__] = source_count
    return deleted_row_counts_by_table


def _selected_resources(resources_input: Any) -> list[str]:
    if resources_input is None:
        return list(DEFAULT_RESOURCES)
    if isinstance(resources_input, str):
        resources_input = resources_input.strip()
        if not resources_input:
            return list(DEFAULT_RESOURCES)
        if resources_input.startswith(("[", "{")):
            try:
                resources_input = json.loads(resources_input)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    "Provider Directory FHIR resources must be a valid JSON array or comma-separated string"
                ) from exc
            if not isinstance(resources_input, list):
                raise ValueError("Provider Directory FHIR resources JSON value must be an array")
    selected_resources = []
    if isinstance(resources_input, (list, tuple)):
        for index, resource_name in enumerate(resources_input):
            if not isinstance(resource_name, str):
                raise ValueError(
                    "Provider Directory FHIR resource at index "
                    f"{index} must be a string, got {type(resource_name).__name__}"
                )
            resource_name = resource_name.strip()
            if not resource_name:
                raise ValueError(f"Provider Directory FHIR resource at index {index} must not be empty")
            selected_resources.append(resource_name)
    elif isinstance(resources_input, str):
        for resource_name in resources_input.split(","):
            resource_name = resource_name.strip()
            if resource_name:
                selected_resources.append(resource_name)
    else:
        raise ValueError(
            "Provider Directory FHIR resources must be a list, tuple, JSON array, "
            f"or comma-separated string, got {type(resources_input).__name__}"
        )
    allowed_resource_names = set(DEFAULT_RESOURCES)
    unknown = sorted(set(selected_resources) - allowed_resource_names)
    if unknown:
        raise ValueError(f"Unsupported Provider Directory FHIR resources: {', '.join(unknown)}")
    return selected_resources


def _source_resource_fetch_order(
    source: dict[str, Any],
    requested_resources: list[str],
) -> list[str]:
    """Return the requested resources in the order appropriate for one source."""
    priority = _source_metadata(source).get("provider_directory_resource_fetch_order")
    if priority is not None:
        if (
            not isinstance(priority, list)
            or any(not isinstance(item, str) or item not in DEFAULT_RESOURCES for item in priority)
            or len(set(priority)) != len(priority)
        ):
            raise ValueError("provider_directory_resource_fetch_order_invalid")
        return [item for item in priority if item in requested_resources] + [
            item for item in requested_resources if item not in priority
        ]
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if api_base != CIGNA_PROVIDER_DIRECTORY_BASE:
        return list(requested_resources)
    foundational_resources = [
        resource_type for resource_type in requested_resources if resource_type != "PractitionerRole"
    ]
    practitioner_role_resources = [
        resource_type for resource_type in requested_resources if resource_type == "PractitionerRole"
    ]
    return foundational_resources + practitioner_role_resources


def _has_parallel_resource_transport(
    source_record: dict[str, Any],
    resource_types: tuple[str, ...],
    page_count: int,
    *,
    minimum_resources: int = 2,
) -> bool:
    return bulk_parallel.has_parallel_rest_transport(
        sys.modules[__name__], source_record, resource_types, page_count, minimum_resources=minimum_resources
    )


def _has_bound_resource_scan_checkpoint(
    source_record: dict[str, Any],
    checkpoint_context: Any,
) -> bool:
    """Require one candidate-bound checkpoint identity for the source group."""
    if not isinstance(checkpoint_context, PaginationCheckpointContext):
        return False
    scoped_source_ids = source_record.get("_partition_checkpoint_source_ids")
    if isinstance(scoped_source_ids, str):
        scoped_source_ids = (scoped_source_ids,)
    if not scoped_source_ids:
        scoped_source_ids = (source_record.get("source_id"),)
    normalized_source_ids = tuple(
        sorted({source_id for raw_source_id in scoped_source_ids if (source_id := _clean_text(raw_source_id))})
    )
    return bool(
        normalized_source_ids
        and checkpoint_context.source_ids == normalized_source_ids
        and checkpoint_context.source_scope_hash
        and checkpoint_context.owner_run_id
        and checkpoint_context.acquisition_root_run_id
        and checkpoint_context.endpoint_id
        and checkpoint_context.dataset_id
        and checkpoint_context.lineage_verified
        and _clean_text(source_record.get("_endpoint_id")) == checkpoint_context.endpoint_id
        and _clean_text(source_record.get("_endpoint_dataset_id")) == checkpoint_context.dataset_id
    )


def _effective_resource_scan_concurrency(
    source_record: dict[str, Any],
    options: ResourceScanConcurrencyOptions,
) -> int:
    return bulk_parallel.effective_resource_concurrency(sys.modules[__name__], source_record, options)


def _source_resource_scan_concurrency(source_record: dict[str, Any]) -> int:
    """Apply an optional lower source cap to the explicit request concurrency."""
    configured = _source_metadata(source_record).get("provider_directory_resource_scan_concurrency")
    return MAX_RESOURCE_SCAN_CONCURRENCY if configured is None else _validated_resource_scan_concurrency(configured)


def _partition_window_concurrency(source_record: dict[str, Any], request_url: str) -> int:
    return partition_window_concurrency(sys.modules[__name__], source_record, request_url)


def _is_bool_or_default(value: Any, default: bool) -> bool:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y", "on"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    return bool(value)


def _is_publish_corroboration_enabled(value: Any) -> bool:
    return _is_bool_or_default(value, DEFAULT_PUBLISH_CORROBORATION_ENABLED)


def _provider_directory_publish_artifact_targets(raw_targets: Any) -> set[str] | None:
    if raw_targets in (None, ""):
        return None
    if isinstance(raw_targets, str):
        target_values = raw_targets.split(",")
    elif isinstance(raw_targets, (bytes, bytearray, dict)) or not hasattr(raw_targets, "__iter__"):
        target_values = (raw_targets,)
    else:
        target_values = raw_targets

    selected_targets: set[str] = set()
    for target_candidate in target_values:
        target_text = _clean_text(target_candidate)
        if not target_text:
            continue
        normalized = target_text.strip().lower().replace("-", "_").replace(" ", "_")
        expanded = PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGET_ALIASES.get(normalized)
        if expanded is not None:
            selected_targets.update(expanded)
            continue
        if normalized not in PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS:
            raise ValueError(
                "Unsupported Provider Directory publish_artifacts_targets value "
                f"{target_text!r}; expected one of "
                f"{', '.join(PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS)}"
            )
        selected_targets.add(normalized)
    return selected_targets or None


def is_provider_directory_publish_target_enabled(targets: set[str] | None, target: str) -> bool:
    """Return whether a publish artifact target should be emitted for this task."""
    return targets is None or target in targets


def _provider_directory_publish_target_skipped() -> dict[str, Any]:
    return {"skipped": True, "reason": "target_not_requested"}


def _int_or_default(value: Any, default: int) -> int:
    if value is None or value == "":
        return default
    return int(value)


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return int(value)


def _linked_resource_flush_rows() -> int:
    return DEFAULT_LINKED_RESOURCE_FLUSH_ROWS


def _partition_fetch_concurrency() -> int:
    return max(1, _env_int("HLTHPRT_PROVIDER_DIRECTORY_PARTITION_CONCURRENCY", 16))


PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG = 10
PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES = 20
PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE = 30
PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT = 40
PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH = 50
PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS = {
    PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG: "provider-directory-catalog",
    PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES: "provider-directory-sources",
    PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE: "provider-directory-probe",
    PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT: "provider-directory-import",
    PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH: "provider-directory-publish",
}
PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL = "_progress_stage_id"
PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL = "_progress_stage_ordinal"
PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL = "_progress_counters"


def _provider_directory_import_progress_pct() -> float:
    """Return the current outer import percentage for a nested operation."""
    progress_pct = _PROVIDER_DIRECTORY_IMPORT_PROGRESS_PCT.get()
    if progress_pct is None:
        return 0.0
    return max(0.0, min(float(progress_pct()), 100.0))


@contextlib.asynccontextmanager
async def _provider_directory_import_progress_scope(
    progress_pct: Callable[[], float],
    cleanup: Callable[[], Awaitable[None]],
) -> AsyncIterator[None]:
    """Bind nested progress and clear group activity after every exit."""
    progress_pct_token = _PROVIDER_DIRECTORY_IMPORT_PROGRESS_PCT.set(progress_pct)
    try:
        yield
    finally:
        _PROVIDER_DIRECTORY_IMPORT_PROGRESS_PCT.reset(progress_pct_token)
        await cleanup()


def _provider_directory_progress_details(
    details: Mapping[str, Any] | None = None,
    *,
    stage_id: str | None = None,
    stage_ordinal: int | None = None,
    counters: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Attach typed presentation fields to an internal detail mapping."""
    progress_details_by_name = dict(details or {})
    if stage_id is not None:
        progress_details_by_name[PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL] = stage_id
    if stage_ordinal is not None:
        progress_details_by_name[PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL] = int(stage_ordinal)
    if counters is not None:
        progress_details_by_name[PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL] = dict(counters)
    return progress_details_by_name


def _apply_provider_directory_progress_presentation(
    progress_by_name: dict[str, Any],
    progress_details_by_name: dict[str, Any],
) -> None:
    """Move internal stage fields into the public progress payload."""
    stage_id = _clean_text(progress_details_by_name.pop(PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL, None))
    stage_ordinal = progress_details_by_name.pop(
        PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL,
        None,
    )
    counters = progress_details_by_name.pop(
        PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL,
        None,
    )
    if stage_ordinal is not None:
        progress_by_name["stage_ordinal"] = int(stage_ordinal)
        stage_id = stage_id or PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS.get(int(stage_ordinal))
    if stage_id is not None:
        progress_by_name["stage_id"] = stage_id
    if counters is not None:
        progress_by_name["counters"] = dict(counters)


def _profile_progress_payload(
    phase: str,
    done: int,
    total: int,
    overall_pct: float | None,
    message: str,
    details: Mapping[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build normalized progress and remaining detail mappings."""
    progress_details_by_name = dict(details or {})
    progress_unit = _clean_text(progress_details_by_name.pop("_progress_unit", None)) or "steps"
    progress_by_name = {
        "unit": progress_unit,
        "done": done,
        "total": total,
        "pct": (round((done / total) * 100, 2) if overall_pct is None else round(max(0.0, min(overall_pct, 100.0)), 2)),
        "phase": phase,
        "message": message,
    }
    _apply_provider_directory_progress_presentation(
        progress_by_name,
        progress_details_by_name,
    )
    if progress_details_by_name:
        progress_by_name["detail"] = progress_details_by_name
    return progress_by_name, progress_details_by_name


async def _reserve_profile_progress(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    phase: str,
    done: int,
    message: str,
    progress_by_name: Mapping[str, Any],
    details_by_name: Mapping[str, Any],
    metrics: Mapping[str, Any] | None,
) -> None:
    """Reserve the exact signed control-row WAL for one progress write."""
    phase_name = "evidence" if phase == _PROFILE_EVIDENCE_PROGRESS_PHASE else "profile"
    is_phase_start = done == int(details_by_name.get("resumed_from_batch") or 0)
    operation_name = f"{phase_name}_progress_start" if is_phase_start else f"{phase_name}_import_run_progress"
    _checked_serialized_metadata_payload_bytes(
        {
            "status": "running",
            "phase_detail": phase,
            "progress_message": message,
            "progress": progress_by_name,
            "metrics": metrics,
        },
        fixed_row_overhead=4_096,
    )
    await _reserve_provider_directory_profile_wal_budget(
        admission,
        control_operation_counts={operation_name: 1},
    )


async def _is_admitted_profile_progress_written(
    run_id: str,
    admission: _ProviderDirectoryProfileCapacityAdmission,
    *,
    phase: str,
    message: str,
    progress_by_name: Mapping[str, Any],
    metrics: Mapping[str, Any] | None,
) -> bool:
    """Lock the signed import-run layout and persist one progress row."""
    async with _provider_directory_profile_capacity_transaction(
        reuse_borrowed=True,
        control_identity=("import_run_progress", run_id, phase, progress_by_name, metrics),
    ):
        import_run_ref = _unscoped_qt(_schema(), ImportRun.__tablename__)
        await db.status(f"LOCK TABLE {import_run_ref} IN ACCESS SHARE MODE;")
        await _profile_capacity_named_layout(admission.geometry, "import_run")
        return await mark_control_run(
            run_id,
            status="running",
            phase_detail=phase,
            progress_message=message,
            progress=dict(progress_by_name),
            metrics=dict(metrics) if metrics is not None else None,
        )


async def _persist_provider_directory_progress(
    run_id: str,
    admission: _ProviderDirectoryProfileCapacityAdmission | None,
    *,
    phase: str,
    message: str,
    progress_by_name: Mapping[str, Any],
    metrics: Mapping[str, Any] | None,
) -> None:
    """Persist one progress row and enforce signed ownership when admitted."""
    if admission is not None:
        marked = await _is_admitted_profile_progress_written(
            run_id,
            admission,
            phase=phase,
            message=message,
            progress_by_name=progress_by_name,
            metrics=metrics,
        )
    else:
        marked = await persist_control_progress(
            mark_control_run,
            run_id,
            status="running",
            phase_detail=phase,
            progress_message=message,
            progress=dict(progress_by_name),
            metrics=dict(metrics) if metrics is not None else None,
        )
    if admission is not None and marked is not True:
        raise RuntimeError("provider_directory_profile_capacity_progress_ownership_lost")


def _is_profile_progress_phase_admitted(
    admission: _ProviderDirectoryProfileCapacityAdmission | None,
    phase: str,
) -> bool:
    """Return whether this progress phase may write under admission."""
    return admission is None or phase in {
        _PROFILE_EVIDENCE_PROGRESS_PHASE,
        _PROFILE_COMPACT_PROGRESS_PHASE,
    }


async def _mark_provider_directory_progress(
    run_id: str | None,
    *,
    phase: str,
    done: int,
    total: int,
    overall_pct: float | None = None,
    message: str,
    details: dict[str, Any] | None = None,
    metrics: dict[str, Any] | None = None,
) -> None:
    """Persist one bounded progress observation for the active run."""

    if not run_id:
        return
    capacity_admission = _provider_directory_profile_capacity_admission()
    if not _is_profile_progress_phase_admitted(capacity_admission, phase):
        # The signed Profile ledger owns only its bounded nested progress
        # writes. Outer publishing progress remains in memory and the control
        # wrapper records the terminal state after admitted execution.
        return
    rest_retry.update_metrics(sys.modules[__name__], metrics)
    total = max(total, 1)
    done = max(0, min(done, total))
    progress_by_name, progress_details_by_name = _profile_progress_payload(
        phase,
        done,
        total,
        overall_pct,
        message,
        details,
    )
    if capacity_admission is not None:
        await _reserve_profile_progress(
            capacity_admission,
            phase,
            done,
            message,
            progress_by_name,
            progress_details_by_name,
            metrics,
        )
    try:
        await _persist_provider_directory_progress(
            run_id,
            capacity_admission,
            phase=phase,
            message=message,
            progress_by_name=progress_by_name,
            metrics=metrics,
        )
    except Exception as exc:
        if _provider_directory_profile_capacity_admission() is not None:
            raise RuntimeError("provider_directory_profile_capacity_progress_update_failed") from exc
        print(f"Provider Directory progress update failed: {type(exc).__name__}: {exc}")


def _can_limit_accept_more(current: int, limit: int) -> bool:
    return limit <= 0 or current < limit


def _alohr_graphql_acquisition_contract(
    source: dict[str, Any],
) -> dict[str, Any] | None:
    if not _uses_alohr_graphql_connector(source):
        return None
    return {
        "transport": "graphql",
        "url": ALOHR_GRAPHQL_URL,
        "tenant_header": "tenantId",
        "tenant_id": ALOHR_TENANT_ID,
        "streams": [
            {
                "root": ALOHR_PROVIDER_GRAPHQL_ROOT,
                "item_root": ALOHR_PROVIDER_GRAPHQL_ITEM_ROOT,
                "query_sha256": hashlib.sha256(ALOHR_PROVIDER_QUERY.encode("utf-8")).hexdigest(),
            },
            {
                "root": ALOHR_ORGANIZATION_GRAPHQL_ROOT,
                "item_root": ALOHR_ORGANIZATION_GRAPHQL_ITEM_ROOT,
                "query_sha256": hashlib.sha256(ALOHR_ORGANIZATION_QUERY.encode("utf-8")).hexdigest(),
            },
        ],
    }


def _resource_endpoint_signature(source: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    """Keep alias grouping bound to each source's effective continuation policy."""
    return source_selection.resource_endpoint_signature(sys.modules[__name__], source)


def _resource_import_group_key(source: dict[str, Any]) -> tuple[str, str, tuple[tuple[str, str], ...]]:
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if not api_base:
        return source.get("source_id") or "", "", ()
    proxy_run = source_proxy.current_run()
    if source_selection.is_anonymous_directory_source(sys.modules[__name__], source):
        credential_descriptor_by_field = None
    elif api_base in source_selection.API_KEY_HEADERS:
        credential_descriptor_by_field = {
            "header_names": [source_selection.API_KEY_HEADERS[api_base]],
            "query_param_names": [],
        }
    elif proxy_run is not None and source.get("source_id") in proxy_run.descriptors:
        credential_descriptor_by_field = proxy_run.descriptors[source["source_id"]]
    else:
        credential_descriptor_by_field = _credential_request_options_for_source(source, f"{api_base}/metadata")[
            "descriptor"
        ]
    return (
        api_base,
        json.dumps(credential_descriptor_by_field or {}, sort_keys=True, default=str),
        _resource_endpoint_signature(source),
    )


def _provider_directory_endpoint_metadata(
    endpoint_signature_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    connector_contract_json = endpoint_signature_by_field.get("connector_acquisition_contract")
    connector_contract = json.loads(connector_contract_json) if connector_contract_json else None
    census_identity_json = endpoint_signature_by_field.get("current_version_census_identity")
    census_identity = json.loads(census_identity_json) if census_identity_json else None
    endpoint_metadata_by_field = {
        "identity_version": (
            "resource-import-group-v3"
            if census_identity is not None
            else ("resource-import-group-v2" if connector_contract is not None else "resource-import-group-v1")
        )
    }
    if connector_contract is not None:
        endpoint_metadata_by_field["connector_acquisition_contract"] = connector_contract
    if census_identity is not None:
        endpoint_metadata_by_field["current_version_census_identity"] = census_identity
    return endpoint_metadata_by_field


def _provider_directory_api_endpoint_row(
    source_record: dict[str, Any],
    *,
    observed_at: datetime.datetime | None = None,
) -> dict[str, Any] | None:
    from process.delta_dental_directory_producer import SOURCE_ID, observed_endpoint_row

    if source_record.get("source_id") == SOURCE_ID:
        return observed_endpoint_row(source_record, observed_at or _now())
    try:
        api_base, credential_json, endpoint_signature_items = _resource_import_group_key(source_record)
    except TypeError, UnicodeError, ValueError:
        return None
    if not api_base or not endpoint_signature_items:
        return None
    try:
        admitted_fields = _admit_provider_directory_endpoint_components(
            canonical_api_base=api_base,
            credential_descriptor_json=json.loads(credential_json or "{}"),
            endpoint_signature_json=dict(endpoint_signature_items),
        )
    except ProviderDirectoryEndpointIdentityError, TypeError, ValueError:
        return None
    endpoint_signature_by_field = admitted_fields["endpoint_signature_json"]
    now = observed_at or _now()
    return {
        "endpoint_id": admitted_fields["endpoint_id"],
        "canonical_api_base": admitted_fields["canonical_api_base"],
        "credential_descriptor_hash": admitted_fields["credential_descriptor_hash"],
        "endpoint_signature_hash": admitted_fields["endpoint_signature_hash"],
        "credential_descriptor_json": admitted_fields["credential_descriptor_json"],
        "endpoint_signature_json": endpoint_signature_by_field,
        "first_seen_at": now,
        "last_seen_at": now,
        "metadata_json": _provider_directory_endpoint_metadata(endpoint_signature_by_field),
        "created_at": now,
        "updated_at": now,
    }


def _attach_provider_directory_endpoint_ids(
    source_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    endpoint_rows_by_id: dict[str, dict[str, Any]] = {}
    observed_at = _now()
    for source_row in source_rows:
        endpoint_row = _provider_directory_api_endpoint_row(
            source_row,
            observed_at=observed_at,
        )
        configured_endpoint_id = endpoint_row["endpoint_id"] if endpoint_row is not None else None
        source_row["endpoint_id"] = configured_endpoint_id
        source_metadata = _json_object(source_row.get("metadata_json"))
        source_metadata[PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY] = configured_endpoint_id
        source_row["metadata_json"] = source_metadata
        if endpoint_row is not None:
            endpoint_rows_by_id[endpoint_row["endpoint_id"]] = endpoint_row
    return list(endpoint_rows_by_id.values())


async def _upsert_provider_directory_source_rows(
    source_rows: list[dict[str, Any]],
    *,
    require_reviewed_subset_generation: bool = False,
) -> int:
    endpoint_rows = _attach_provider_directory_endpoint_ids(source_rows)

    async def upsert_and_require_generation() -> int:
        """Persist one source generation inside the selected boundary."""
        if endpoint_rows:
            await _upsert_rows(ProviderDirectoryAPIEndpoint, endpoint_rows)
        await _upsert_rows(ProviderDirectorySource, source_rows)
        await incremental_baseline.sync_provider_directory_source_flags(db, _schema(), source_rows)
        if require_reviewed_subset_generation:
            await _assert_persisted_reviewed_subset_generations(source_rows)
        return len(endpoint_rows)

    if not require_reviewed_subset_generation:
        return await upsert_and_require_generation()
    async with db.transaction():
        return await upsert_and_require_generation()


_REVIEWED_PARTITION_GENERATION_METADATA_KEYS = tuple(
    dict.fromkeys(
        (
            "provider_directory_candidate_status",
            PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY,
            *TWIN_ROOT_ACQUISITION_METADATA_KEYS,
            PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY,
            REVIEWED_ROOT_POLICY_METADATA_KEY,
            REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
            REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
        )
    )
)

_REVIEWED_SUBSET_GENERATION_METADATA_KEYS = (
    "provider_directory_candidate_status",
    REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
    REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
)


def _is_reviewed_subset_generation_exact(
    expected_source: Mapping[str, Any],
    persisted_source: Mapping[str, Any],
) -> bool:
    """Compare one pending reviewed subset generation fail closed."""

    expected_metadata = _source_metadata(dict(expected_source))
    persisted_metadata = _json_object(persisted_source.get("metadata_json"))
    expected_pending_status = (
        PROVIDER_DIRECTORY_ROOT_POLICY_PENDING
        if REVIEWED_ROOT_POLICY_METADATA_KEY in expected_metadata
        else PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING
    )
    if (
        expected_metadata.get("provider_directory_candidate_status") != expected_pending_status
        or any(
            key in expected_metadata
            for key in (
                REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
                REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
            )
        )
        or any(
            (key in expected_metadata) != (key in persisted_metadata)
            or expected_metadata.get(key) != persisted_metadata.get(key)
            for key in _REVIEWED_SUBSET_GENERATION_METADATA_KEYS
        )
    ):
        return False
    try:
        return subset_activation_source_contract_payload(expected_source) == subset_activation_source_contract_payload(
            persisted_source
        )
    except ValueError:
        return False


async def _assert_persisted_reviewed_subset_generations(
    source_rows: list[dict[str, Any]],
) -> None:
    """Require the bound reviewed generation before any source request."""

    expected_sources = [
        source_record
        for source_record in source_rows
        if (contract := current_version_census_contract(source_record)) is not None
        and contract.is_server_issued_subset_v3
    ]
    if len(expected_sources) != 1:
        raise RuntimeError("provider_directory_reviewed_subset_generation_persistence_mismatch")
    expected_source = expected_sources[0]
    persisted_rows = await db.all(
        f"""
        SELECT source_id, endpoint_id, canonical_api_base,
               requires_registration, requires_api_key, auth_type,
               metadata_json
          FROM {_qt(_schema(), ProviderDirectorySource.__tablename__)}
         WHERE source_id = :source_id
         ORDER BY endpoint_id
         LIMIT 2
        """,
        source_id=expected_source.get("source_id"),
    )
    persisted_sources = [
        dict(
            persisted_source_record._mapping
            if hasattr(persisted_source_record, "_mapping")
            else persisted_source_record
        )
        for persisted_source_record in persisted_rows
    ]
    if len(persisted_sources) != 1 or not _is_reviewed_subset_generation_exact(
        expected_source,
        persisted_sources[0],
    ):
        raise RuntimeError("provider_directory_reviewed_subset_generation_persistence_mismatch")


def _is_reviewed_partition_generation_exact(
    expected_source: Mapping[str, Any],
    persisted_source: Mapping[str, Any],
) -> bool:
    """Compare one persisted reviewed partition generation fail closed."""

    expected_metadata = _source_metadata(dict(expected_source))
    persisted_metadata = _json_object(persisted_source.get("metadata_json"))
    expected_partition_by_field = {
        "enabled": True,
        "resources": REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES,
    }
    if expected_metadata.get(LAST_UPDATED_PARTITION_METADATA_KEY) != expected_partition_by_field or any(
        key in expected_metadata
        for key in (
            "provider_directory_candidate_status",
            PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY,
            REVIEWED_ROOT_POLICY_METADATA_KEY,
            REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
            REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
        )
    ):
        return False
    if any(
        (key in expected_metadata) != (key in persisted_metadata)
        or expected_metadata.get(key) != persisted_metadata.get(key)
        for key in _REVIEWED_PARTITION_GENERATION_METADATA_KEYS
    ):
        return False
    return bool(
        persisted_source.get("source_id") == expected_source.get("source_id")
        and persisted_source.get("endpoint_id") == expected_source.get("endpoint_id")
        and _canonical_base(persisted_source.get("canonical_api_base"))
        == _canonical_base(expected_source.get("canonical_api_base"))
    )


async def _assert_persisted_reviewed_partition_generations(
    source_rows: list[dict[str, Any]],
) -> None:
    """Read back each new reviewed generation before probe or acquisition."""

    expected_sources = [
        source_record
        for source_record in source_rows
        if _source_metadata(source_record).get(LAST_UPDATED_PARTITION_METADATA_KEY)
        == {
            "enabled": True,
            "resources": REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES,
        }
    ]
    for expected_source in expected_sources:
        persisted_rows = await db.all(
            f"""
            SELECT source_id, endpoint_id, canonical_api_base, metadata_json
              FROM {_qt(_schema(), ProviderDirectorySource.__tablename__)}
             WHERE source_id = :source_id
             ORDER BY endpoint_id
             LIMIT 2
            """,
            source_id=expected_source.get("source_id"),
        )
        persisted_sources = [
            dict(
                persisted_source_record._mapping
                if hasattr(persisted_source_record, "_mapping")
                else persisted_source_record
            )
            for persisted_source_record in persisted_rows
        ]
        if len(persisted_sources) != 1 or not _is_reviewed_partition_generation_exact(
            expected_source,
            persisted_sources[0],
        ):
            raise RuntimeError("provider_directory_reviewed_partition_generation_persistence_mismatch")


def _group_resource_import_sources(
    sources: list[dict[str, Any]],
    *,
    linked_resource_limit: int,
) -> list[list[dict[str, Any]]]:
    groups_by_key: dict[
        tuple[str, str, tuple[tuple[str, str], ...]],
        list[dict[str, Any]],
    ] = {}
    ordered_groups: list[list[dict[str, Any]]] = []
    for source in sources:
        key = _resource_import_group_key(source)
        if key not in groups_by_key:
            groups_by_key[key] = []
            ordered_groups.append(groups_by_key[key])
        groups_by_key[key].append(source)
    return [
        sorted(
            source_group,
            key=lambda source_record: _clean_text(source_record.get("source_id")) or "",
        )
        for source_group in ordered_groups
    ]


def _validate_provider_directory_endpoint_scope(
    source_records: list[dict[str, Any]],
    requested_scope: str | None,
) -> str | None:
    return source_selection.validate_endpoint_scope(sys.modules[__name__], source_records, requested_scope)


def _compatibility_storage_source(
    source_group: list[dict[str, Any]],
) -> dict[str, Any]:
    source_records = [source_record for source_record in source_group if _clean_text(source_record.get("source_id"))]
    if not source_records:
        raise ValueError("resource import group has no source identity")
    return min(
        source_records,
        key=lambda source_record: _clean_text(source_record.get("source_id")) or "",
    )


def _scoped_partition_source_record(
    source_group: list[dict[str, Any]],
    source_ids: list[str],
) -> dict[str, Any]:
    source_by_name = dict(_compatibility_storage_source(source_group))
    source_by_name["_partition_checkpoint_source_ids"] = tuple(source_ids)
    return source_by_name


def _is_pagination_checkpoint_mode_enabled(
    *,
    run_id: str | None,
    full_refresh: bool,
    resource_limit: int,
    page_limit: int,
    stream_batch_size: int,
    stale_cleanup: bool,
    publish_artifacts: bool,
) -> bool:
    return bool(
        run_id
        and full_refresh
        and resource_limit <= 0
        and page_limit <= 0
        and stream_batch_size > 0
        and not stale_cleanup
        and not publish_artifacts
    )


def _pagination_checkpoint_root_run_id(
    run_id: str,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None,
) -> str:
    """Validate and return the immutable checkpoint acquisition root."""
    if retry_of_run_id:
        if not pagination_root_run_id:
            raise ValueError("provider_directory_pagination_retry_root_missing")
        return pagination_root_run_id
    if pagination_root_run_id and pagination_root_run_id != run_id:
        raise ValueError("provider_directory_pagination_fresh_root_mismatch")
    return run_id


def _validate_current_version_census_lineage(
    run_id: str | None,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None,
) -> None:
    """Reject ambiguous reviewed traversal lineage before database access."""

    if run_id is None:
        raise ValueError("provider_directory_current_version_census_run_id_required")
    if retry_of_run_id is None:
        _pagination_checkpoint_root_run_id(
            run_id,
            None,
            pagination_root_run_id,
        )
        return
    if retry_of_run_id == run_id or pagination_root_run_id is None or pagination_root_run_id == run_id:
        raise ValueError("provider_directory_current_version_census_retry_lineage_invalid")
    _pagination_checkpoint_root_run_id(
        run_id,
        retry_of_run_id,
        pagination_root_run_id,
    )


def _pagination_checkpoint_strategy_version(
    canonical_api_base: str | None,
    last_updated_partition_config: dict[str, Any],
    *,
    is_opaque_cursor_census: bool = False,
) -> str:
    """Select the checkpoint compatibility contract for one endpoint."""
    if canonical_api_base == bcbs_minnesota.API_BASE:
        return bcbs_minnesota.STRATEGY_VERSION
    if canonical_api_base == CARESOURCE_PROVIDER_DIRECTORY_BASE or is_opaque_cursor_census:
        return CARESOURCE_OPAQUE_CURSOR_STRATEGY_VERSION
    if last_updated_partition_config:
        return LAST_UPDATED_PARTITION_STRATEGY_VERSION
    if canonical_api_base == UHC_PROVIDER_DIRECTORY_BASE:
        return UHC_PLAN_GRAPH_STRATEGY_VERSION
    if synthetic_strategy := source_selection.synthetic_checkpoint_strategy(sys.modules[__name__], canonical_api_base):
        return synthetic_strategy
    return PAGINATION_CHECKPOINT_STRATEGY_VERSION


def _pagination_checkpoint_scope_identity(
    source_record: dict[str, Any], source_ids: list[str], *, include_location_zip_plan: bool = True
) -> tuple[str, str] | None:
    """Return the endpoint strategy/source identity shared by root retries."""
    canonical_api_base = _canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    last_updated_partition_config = _last_updated_partition_resource_configs(source_record)
    census_contract = current_version_census_contract(source_record)
    is_opaque_cursor_census = _source_metadata(source_record).get("provider_directory_opaque_cursor_census") is True
    supports_checkpoint = (
        canonical_api_base in PAGINATION_CHECKPOINT_API_BASES
        or _is_amerihealth_caritas_provider_api_base(canonical_api_base)
        or bool(last_updated_partition_config)
        or census_contract is not None
        or is_opaque_cursor_census
        or isinstance(_source_metadata(source_record).get("provider_directory_network_snapshot"), dict)
        or source_selection.search_directory_adapter(source_record)
    )
    if not (source_ids and supports_checkpoint and canonical_api_base):
        return None
    strategy_version = (
        census_contract.strategy_version
        if census_contract is not None
        else _pagination_checkpoint_strategy_version(
            canonical_api_base, last_updated_partition_config, is_opaque_cursor_census=is_opaque_cursor_census
        )
    )
    scope_payload_dict = {
        "strategy_version": strategy_version,
        "source_ids": sorted(set(source_ids)),
        "resource_group": _resource_import_group_key(source_record),
    }
    if (
        include_location_zip_plan
        and canonical_api_base == UHC_PROVIDER_DIRECTORY_BASE
        and (zip_plan := uhc_scan.location_plan_identity(sys.modules[__name__], source_record))
    ):
        scope_payload_dict["location_zip_plan"] = zip_plan
    if _source_metadata(source_record).get("provider_directory_network_snapshot") is not None:
        scope_payload_dict["network_snapshot"] = _source_metadata(source_record)["provider_directory_network_snapshot"]
    if _source_metadata(source_record).get("provider_directory_pagination_same_collection") is True:
        scope_payload_dict["pagination_same_collection"] = True
    if last_updated_partition_config:
        scope_payload_dict["last_updated_partition_config"] = last_updated_partition_config
    if census_contract is not None:
        scope_payload_dict["current_version_census_identity"] = census_contract.identity()
    scope_payload = json.dumps(scope_payload_dict, sort_keys=True, separators=(",", ":"), default=str)
    return canonical_api_base, hashlib.sha256(scope_payload.encode("utf-8")).hexdigest()


def _pagination_checkpoint_context(
    source_record: dict[str, Any],
    source_ids: list[str],
    *,
    run_id: str | None,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None = None,
    restart_expired_current_census_slice: bool = True,
    allow_retained_pagination_reset: bool = True,
) -> PaginationCheckpointContext | None:
    """Build the durable acquisition identity for one checkpointed source group."""
    scope_identity = _pagination_checkpoint_scope_identity(source_record, source_ids)
    if not run_id or scope_identity is None:
        return None
    acquisition_root_run_id = _pagination_checkpoint_root_run_id(
        run_id,
        retry_of_run_id,
        pagination_root_run_id,
    )
    canonical_api_base, source_scope_hash = scope_identity
    return PaginationCheckpointContext(
        canonical_api_base=canonical_api_base,
        source_scope_hash=source_scope_hash,
        source_ids=tuple(sorted(set(source_ids))),
        owner_run_id=run_id,
        retry_of_run_id=retry_of_run_id,
        acquisition_root_run_id=acquisition_root_run_id,
        restart_expired_current_census_slice=restart_expired_current_census_slice,
        allow_retained_pagination_reset=allow_retained_pagination_reset,
    )


async def _open_pagination_checkpoint_guard_connection() -> Any:
    if db.engine is None:
        await db.connect()
    assert db.engine is not None
    return await db.engine.connect()


async def _discard_pagination_guard_connection(guard_connection: Any) -> None:
    """Invalidate one uncertain guard backend before returning it to the pool."""

    with contextlib.suppress(BaseException):
        await guard_connection.invalidate()
    with contextlib.suppress(BaseException):
        await guard_connection.close()


@contextlib.asynccontextmanager
async def _pagination_checkpoint_worker_guard(
    context: PaginationCheckpointContext | None,
) -> AsyncIterator[_PaginationCheckpointGuardLease | None]:
    """Serialize all writes and checkpoint changes for one FHIR endpoint."""
    if context is None:
        yield None
        return
    from process.provider_directory_generic_source_policy import is_source_storage_required, source_checkpoint_guard

    if is_source_storage_required():
        async with source_checkpoint_guard(db) as (connection, transaction):
            async with _pagination_checkpoint_connection_guard(context, connection, transaction) as lease:
                yield lease
        return
    connection = await _open_pagination_checkpoint_guard_connection()
    async with _pagination_checkpoint_connection_guard(context, connection) as lease:
        yield lease


@contextlib.asynccontextmanager
async def _pagination_checkpoint_connection_guard(context, guard_connection, transaction=None):
    """Retain one session lock while its bounded store transactions commit."""
    lock_key = _pagination_checkpoint_guard_key(context)
    guard_database = _PaginationCheckpointGuardDatabase(
        db,
        guard_connection,
        None,
    )
    try:
        await guard_database.scalar(
            "SELECT pg_advisory_lock(hashtextextended(:lock_key, 0));",
            lock_key=lock_key,
        )
        await guard_connection.commit()
    except asyncio.CancelledError:
        await _discard_pagination_guard_connection(guard_connection)
        raise
    except Exception as exc:
        await _discard_pagination_guard_connection(guard_connection)
        raise RuntimeError("provider_directory_pagination_checkpoint_guard_unavailable") from exc
    guard_lease = _PaginationCheckpointGuardLease(
        context=context,
        database=db if transaction is not None else guard_database,
        transaction=transaction,
    )
    try:
        yield guard_lease
    finally:
        try:
            await guard_database.scalar(
                "SELECT pg_advisory_unlock(hashtextextended(:lock_key, 0));",
                lock_key=lock_key,
            )
            await guard_connection.commit()
        except asyncio.CancelledError:
            await _discard_pagination_guard_connection(guard_connection)
            raise
        except Exception:
            await _discard_pagination_guard_connection(guard_connection)
        else:
            if transaction is None:
                try:
                    await guard_connection.close()
                except asyncio.CancelledError:
                    await _discard_pagination_guard_connection(guard_connection)
                    raise
                except Exception:
                    await _discard_pagination_guard_connection(guard_connection)
        finally:
            guard_lease.is_held = False


def _pagination_url_hash(url: str) -> str:
    identity = _pagination_url_identity(url)
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _json_text_list(value: Any) -> list[str]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return []
    if not isinstance(value, list):
        return []
    return [text for item in value if (text := _clean_text(item))]


def _pagination_checkpoint_row_mapping(row: Any) -> dict[str, Any]:
    if row is None:
        return {}
    if hasattr(row, "_mapping"):
        return dict(row._mapping)
    return dict(row)


def _endpoint_dataset_candidate_id(
    endpoint_id: str,
    selected_resources: tuple[str, ...],
    owner_key: str,
) -> str:
    identity_payload_map = {
        "endpoint_id": endpoint_id,
        "owner_key": owner_key,
        "selected_resources": selected_resources,
    }
    return f"pdds_{_identity_hash(identity_payload_map)}"


def _checkpoint_candidate_dataset_sql() -> str:
    """Return the root-fenced checkpoint candidate lookup."""
    return f"""
        WITH checkpoint AS (
            SELECT dataset_id, owner_run_id, updated_at
              FROM {_qt(_schema(), ProviderDirectoryPaginationCheckpoint.__tablename__)}
             WHERE canonical_api_base = :canonical_api_base
               AND source_scope_hash = :source_scope_hash
               AND acquisition_root_run_id = :acquisition_root_run_id
               AND (
                    owner_run_id = :expected_owner_run_id
                    OR CAST(:allow_ancestor_owner AS boolean)
                   )
            UNION ALL
            SELECT dataset_id, owner_run_id, updated_at
              FROM {_bulk_acquisition_checkpoint_table_ref()}
             WHERE canonical_api_base = :canonical_api_base
               AND source_scope_hash = :source_scope_hash
               AND acquisition_root_run_id = :acquisition_root_run_id
               AND (
                    owner_run_id = :expected_owner_run_id
                    OR CAST(:allow_ancestor_owner AS boolean)
                   )
        )
        SELECT checkpoint.dataset_id
          FROM checkpoint
          JOIN {_qt(_schema(), ProviderDirectoryEndpointDataset.__tablename__)} AS dataset
            ON dataset.dataset_id = checkpoint.dataset_id
         WHERE dataset.endpoint_id = :endpoint_id
           AND dataset.is_current = false
           AND dataset.acquisition_root_run_id = :acquisition_root_run_id
           AND dataset.status = ANY(CAST(:resumable_statuses AS varchar[]))
           AND COALESCE(
                dataset.publication_metadata_json::jsonb -> 'selected_resources',
                '[]'::jsonb
               ) = CAST(:selected_resources AS jsonb)
         ORDER BY (checkpoint.owner_run_id = :expected_owner_run_id) DESC,
                  checkpoint.updated_at DESC
         LIMIT 1;
        """


async def _checkpoint_candidate_dataset_id(
    context: PaginationCheckpointContext | None,
    endpoint_id: str,
    selected_resources: tuple[str, ...],
) -> str | None:
    """Resolve the resumable dataset proven by this root and source scope."""
    if context is None or not context.acquisition_root_run_id:
        return None
    expected_owner_run_id = context.retry_of_run_id or context.owner_run_id
    async with profile_scope_copy.source_read_transaction(sys.modules[__name__]):
        checkpoint_row = await db.first(
            _checkpoint_candidate_dataset_sql(),
            canonical_api_base=context.canonical_api_base,
            source_scope_hash=context.source_scope_hash,
            acquisition_root_run_id=context.acquisition_root_run_id,
            expected_owner_run_id=expected_owner_run_id,
            allow_ancestor_owner=context.retry_of_run_id is not None,
            endpoint_id=endpoint_id,
            resumable_statuses=[
                ENDPOINT_DATASET_ACQUIRING,
                ENDPOINT_DATASET_INCOMPLETE,
                ENDPOINT_DATASET_FAILED,
                ENDPOINT_DATASET_VALIDATED,
            ],
            selected_resources=json.dumps(selected_resources),
        )
    return _clean_text(_pagination_checkpoint_row_mapping(checkpoint_row).get("dataset_id"))


async def _endpoint_dataset_state(dataset_id: str) -> dict[str, Any]:
    async with profile_scope_copy.source_read_transaction(sys.modules[__name__]):
        row = await db.first(
            f"""
            SELECT dataset_id, endpoint_id, import_run_id,
                   acquisition_root_run_id, status,
                   is_current, previous_dataset_id, dataset_hash, resource_count,
                   validated_at, published_at,
                   publication_metadata_json, completion_proof_required_version,
                   completion_proof_json, completion_proof_sha256
              FROM {_qt(_schema(), ProviderDirectoryEndpointDataset.__tablename__)}
             WHERE dataset_id = :dataset_id;
            """,
            dataset_id=dataset_id,
        )
    return _pagination_checkpoint_row_mapping(row)


def _dataset_resource_hash_contract(
    dataset_map: Mapping[str, Any],
) -> str:
    """Select the immutable hash contract for one existing or fresh root."""

    if not dataset_map:
        return DEFAULT_RESOURCE_HASH_CONTRACT
    raw_metadata = dataset_map.get("publication_metadata_json")
    if raw_metadata is None:
        metadata = None
    elif isinstance(raw_metadata, Mapping):
        metadata = raw_metadata
    elif isinstance(raw_metadata, str):
        try:
            decoded_metadata = json.loads(raw_metadata)
        except json.JSONDecodeError as exc:
            raise RuntimeError("provider_directory_resource_hash_contract_invalid") from exc
        if not isinstance(decoded_metadata, dict):
            raise RuntimeError("provider_directory_resource_hash_contract_invalid")
        metadata = decoded_metadata
    else:
        raise RuntimeError("provider_directory_resource_hash_contract_invalid")
    try:
        return persisted_resource_hash_contract(metadata)
    except ValueError as exc:
        raise RuntimeError("provider_directory_resource_hash_contract_invalid") from exc


def _dataset_semantic_projection_as_of(
    dataset_map: Mapping[str, Any],
    resource_hash_contract: str,
) -> str | None:
    """Create or recover the immutable v3 derived-field date."""

    if not is_semantic_resource_hash_contract(resource_hash_contract):
        return None
    if not dataset_map:
        return _now().date().isoformat()
    metadata = _json_object(dataset_map.get("publication_metadata_json"))
    return _validated_semantic_projection_as_of(metadata.get(SEMANTIC_PROJECTION_AS_OF_METADATA_KEY))


def _resource_hash_contract_proof_scope(
    selected_resources: Iterable[str],
    resource_hash_contract: str,
) -> tuple[str, ...] | None:
    """Derive the proof-bearing resource closure only for semantic v3."""

    if not is_semantic_resource_hash_contract(resource_hash_contract):
        return None
    return _provider_directory_proof_resource_scope(selected_resources)


def _candidate_proof_resource_scope(
    candidate: EndpointDatasetCandidate,
) -> tuple[str, ...] | None:
    if not is_semantic_resource_hash_contract(candidate.resource_hash_contract):
        if candidate.proof_resource_scope is not None:
            raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
        return None
    proof_resource_scope = (
        candidate.proof_resource_scope
        if candidate.proof_resource_scope is not None
        else _provider_directory_proof_resource_scope(candidate.selected_resources)
    )
    if (
        proof_resource_scope != tuple(sorted(set(proof_resource_scope)))
        or not set(candidate.selected_resources).issubset(proof_resource_scope)
        or not set(proof_resource_scope).issubset(DEFAULT_RESOURCES)
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return proof_resource_scope


def _dataset_proof_resource_scope(
    dataset_map: Mapping[str, Any],
    selected_resources: Iterable[str],
    resource_hash_contract: str,
) -> tuple[str, ...] | None:
    """Validate a persisted proof closure against its deterministic roots."""

    persisted_scope = _endpoint_dataset_parent_proof_resource_scope(
        dataset_map,
        resource_hash_contract,
    )
    if is_semantic_resource_hash_contract(resource_hash_contract) and (
        _endpoint_dataset_parent_selected_resources(dataset_map) != tuple(sorted(set(selected_resources)))
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return persisted_scope


def _selection_with_semantic_projection_as_of(
    selection: EndpointDatasetCandidateSelection,
    dataset_map: Mapping[str, Any],
    selected_resources: Iterable[str],
) -> EndpointDatasetCandidateSelection:
    """Bind one selection to its persisted or fresh v3 projection date."""

    return replace(
        selection,
        semantic_projection_as_of=_dataset_semantic_projection_as_of(
            dataset_map,
            selection.resource_hash_contract,
        ),
        proof_resource_scope=(
            _dataset_proof_resource_scope(
                dataset_map,
                selected_resources,
                selection.resource_hash_contract,
            )
            if dataset_map
            else _resource_hash_contract_proof_scope(
                selected_resources,
                selection.resource_hash_contract,
            )
        ),
    )


async def _current_endpoint_dataset_id(
    endpoint_id: str,
    *,
    exclude_dataset_id: str,
) -> str | None:
    """Read the serving predecessor through the ordinary catalog credentials."""
    from process.provider_directory_generic_source_adapters import current_endpoint_dataset_record

    predecessor = await current_endpoint_dataset_record(
        sys.modules[__name__], endpoint_id, exclude_dataset_id=exclude_dataset_id
    )
    return _clean_text(predecessor.get("dataset_id"))


async def _has_empty_locked_candidate(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> bool:
    """Lock a candidate and reject stale or unproven orphan reuse."""
    existing_candidate = await connection.first(
        f"""
        SELECT dataset_id, endpoint_id, acquisition_root_run_id, status,
               is_current, publication_metadata_json,
               completion_proof_required_version, import_run_id, resource_count,
               published_at, validated_at, dataset_hash, completion_proof_json,
               completion_proof_sha256, candidate_storage_json
          FROM {_qt(_schema(), ProviderDirectoryEndpointDataset.__tablename__)}
         WHERE dataset_id = :dataset_id
         FOR UPDATE;
        """,
        dataset_id=candidate.dataset_id,
    )
    if existing_candidate is not None and not candidate.reused_from_checkpoint and not candidate.repair_empty_orphan:
        raise RuntimeError("provider_directory_endpoint_dataset_active_conflict")
    existing_candidate_map = _pagination_checkpoint_row_mapping(existing_candidate)
    if existing_candidate_map and (
        existing_candidate_map.get("is_current") is True
        or _clean_text(existing_candidate_map.get("status")) in IMMUTABLE_ENDPOINT_DATASET_STATUSES
        or _clean_text(existing_candidate_map.get("acquisition_root_run_id")) != candidate.acquisition_root_run_id
        or existing_candidate_map.get("completion_proof_required_version")
        != candidate.completion_proof_required_version
        or _dataset_resource_hash_contract(existing_candidate_map) != candidate.resource_hash_contract
        or _dataset_semantic_projection_as_of(
            existing_candidate_map,
            candidate.resource_hash_contract,
        )
        != candidate.semantic_projection_as_of
        or _dataset_proof_resource_scope(
            existing_candidate_map,
            candidate.selected_resources,
            candidate.resource_hash_contract,
        )
        != _candidate_proof_resource_scope(candidate)
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_candidate_stale")
    from process.provider_directory_source_failure_control import has_verified_empty_orphan

    return await has_verified_empty_orphan(sys.modules[__name__], existing_candidate_map, candidate)


def _assert_empty_orphan_candidate_identity(
    existing_candidate_map: dict[str, Any],
    candidate: EndpointDatasetCandidate,
    *,
    expected_status: str = ENDPOINT_DATASET_ACQUIRING,
) -> None:
    """Require an empty orphan row to retain its exact acquisition identity."""
    from process.provider_directory_source_failure_control import assert_empty_orphan_candidate_identity

    assert_empty_orphan_candidate_identity(sys.modules[__name__], existing_candidate_map, candidate, expected_status)


def _empty_orphan_expected_metadata(
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    expected_metadata_by_field = {
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "selected_resources": list(candidate.selected_resources),
        "source_ids": list(candidate.source_ids),
        "requires_twin_root_verification": (candidate.requires_twin_root_verification),
        TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY: candidate.verification_campaign_id,
        TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY: (candidate.verification_source_scope_hash),
        TWIN_ROOT_VERIFICATION_ROLE_KEY: candidate.verification_role,
        TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY: (candidate.verification_baseline_dataset_id),
        "completion_proof_required_version": (candidate.completion_proof_required_version),
        SEMANTIC_PROJECTION_AS_OF_METADATA_KEY: (candidate.semantic_projection_as_of),
        PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY: (
            list(proof_resource_scope)
            if (proof_resource_scope := _candidate_proof_resource_scope(candidate)) is not None
            else None
        ),
    }
    if candidate.reviewed_root_policy is not None:
        expected_metadata_by_field[REVIEWED_ROOT_POLICY_METADATA_KEY] = candidate.reviewed_root_policy.document()
        if not candidate.reviewed_root_policy.is_twin_root_required:
            expected_metadata_by_field.pop(
                TWIN_ROOT_VERIFICATION_ROLE_KEY,
                None,
            )
            expected_metadata_by_field.pop(
                TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY,
                None,
            )
    return expected_metadata_by_field


async def _assert_empty_endpoint_dataset_orphan(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> None:
    if not candidate.repair_empty_orphan:
        return
    orphan_counts = await connection.first(
        f"""
        SELECT
          (SELECT count(*)
             FROM {_qt(_schema(), ProviderDirectoryDatasetResource.__tablename__)}
            WHERE dataset_id = :dataset_id) AS resource_count,
          (SELECT count(*)
             FROM {_pagination_checkpoint_table_ref()}
            WHERE dataset_id = :dataset_id
              AND acquisition_root_run_id = :acquisition_root_run_id)
            AS pagination_checkpoint_count,
          (SELECT count(*)
             FROM {_bulk_acquisition_checkpoint_table_ref()}
            WHERE dataset_id = :dataset_id
              AND acquisition_root_run_id = :acquisition_root_run_id)
            AS bulk_checkpoint_count;
        """,
        dataset_id=candidate.dataset_id,
        acquisition_root_run_id=candidate.acquisition_root_run_id,
    )
    orphan_count_map = _pagination_checkpoint_row_mapping(orphan_counts)
    if any(
        int(orphan_count_map.get(count_name) or 0)
        for count_name in (
            "resource_count",
            "pagination_checkpoint_count",
            "bulk_checkpoint_count",
        )
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_orphan_not_empty")


def _validated_subset_coverage_root(
    metadata: Mapping[str, Any],
    completion_proof: Mapping[str, Any],
    completion_sha256: str,
) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """Validate fixed coverage identity and return both resource maps."""

    coverage = metadata.get(SERVER_ISSUED_SUBSET_COVERAGE_KEY)
    expected_fields = {
        "cutoff",
        "scope",
        "advertised_pre",
        "advertised_post",
        "returned_unique",
        "deficit",
        "resources",
        "traversal_complete",
        "twin_state",
        "proof_sha256",
        "unresolved_reference_count",
        "unresolved_reference_counts",
        "missing_target_semantics",
        "absence_semantics",
        "publication_state_at_completion",
    }
    resources = coverage.get("resources") if isinstance(coverage, Mapping) else None
    twin_verification = metadata.get(TWIN_ROOT_VERIFICATION_METADATA_KEY)
    expected_twin_state = twin_verification.get("result") if isinstance(twin_verification, Mapping) else "not_required"
    if (
        not isinstance(coverage, Mapping)
        or set(coverage) != expected_fields
        or coverage.get("cutoff") != completion_proof["cutoff"]
        or coverage.get("scope") != "server_issued_traversal_subset"
        or coverage.get("traversal_complete") is not True
        or coverage.get("twin_state") != expected_twin_state
        or coverage.get("proof_sha256") != completion_sha256
        or coverage.get("missing_target_semantics") != "preserved_not_synthesized"
        or coverage.get("absence_semantics") != "unknown_under_subset"
        or coverage.get("publication_state_at_completion") != "not_published"
        or not isinstance(resources, Mapping)
        or set(resources) != set(SERVER_ISSUED_SUBSET_RESOURCE_TYPES)
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")
    return coverage, resources


def _validate_subset_coverage_totals(
    coverage: Mapping[str, Any],
    completion_resources: Mapping[str, Any],
) -> None:
    """Require aggregate counters to equal their per-resource totals."""

    for count_name in (
        "advertised_pre",
        "advertised_post",
        "returned_unique",
        "deficit",
    ):
        if coverage.get(count_name) != sum(resource[count_name] for resource in completion_resources.values()):
            raise ValueError("provider_directory_subset_coverage_invalid")


def _validate_subset_resource_geometry(
    geometry: Any,
    resource_proof: Mapping[str, Any],
) -> None:
    """Bind sanitized page geometry to one canonical resource proof."""

    expected_fields = {
        "pages",
        "logical_terminal_offset",
        "sparse_pages",
        "empty_pages",
        "page_entry_counts_sha256",
        "geometry_sha256",
    }
    if (
        not isinstance(geometry, Mapping)
        or set(geometry) != expected_fields
        or geometry.get("pages") != resource_proof["pages"]
        or geometry.get("logical_terminal_offset") != resource_proof["logical_terminal_offset"]
        or geometry.get("sparse_pages") != resource_proof["sparse_pages"]
        or geometry.get("empty_pages") != resource_proof["empty_pages"]
        or geometry.get("page_entry_counts_sha256") != subset_canonical_sha256(resource_proof["page_entry_counts"])
        or geometry.get("geometry_sha256") != resource_proof["geometry_sha256"]
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")


def _validate_subset_resource_continuation(
    continuation: Any,
    resource_proof: Mapping[str, Any],
) -> None:
    """Bind sanitized continuation geometry to one canonical proof."""

    if (
        not isinstance(continuation, Mapping)
        or set(continuation) != {"validated_hops", "chain_sha256"}
        or continuation.get("validated_hops") != resource_proof["pages"] - 1
        or continuation.get("chain_sha256") != resource_proof["continuation_shape_chain_sha256"]
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")


def _validate_subset_resource_coverage(
    resource_coverage: Any,
    resource_proof: Mapping[str, Any],
    cutoff: str,
    *,
    expected_twin_state: str = "pending_matching_reviewed_root",
) -> None:
    """Validate one resource's safe coverage projection."""

    expected_fields = {
        "cutoff",
        "scope",
        "advertised_pre",
        "advertised_post",
        "returned_unique",
        "deficit",
        "geometry",
        "continuation",
        "twin_state",
        "proof_state",
        "unresolved_reference_count",
        "absence_semantics",
    }
    if (
        not isinstance(resource_coverage, Mapping)
        or set(resource_coverage) != expected_fields
        or resource_coverage.get("cutoff") != cutoff
        or resource_coverage.get("scope") != "server_issued_traversal_subset"
        or any(
            resource_coverage.get(count_name) != resource_proof[count_name]
            for count_name in ("advertised_pre", "advertised_post", "returned_unique", "deficit")
        )
        or resource_coverage.get("absence_semantics") != "unknown_under_subset"
        or resource_coverage.get("twin_state") != expected_twin_state
        or resource_coverage.get("proof_state") != "resource_terminal_verified"
        or resource_coverage.get("unresolved_reference_count") is not None
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")
    _validate_subset_resource_geometry(resource_coverage.get("geometry"), resource_proof)
    _validate_subset_resource_continuation(resource_coverage.get("continuation"), resource_proof)


def _validate_subset_unresolved_coverage(
    coverage: Mapping[str, Any],
) -> None:
    """Validate the optional exact unresolved-reference accounting."""

    unresolved_count = coverage.get("unresolved_reference_count")
    unresolved_counts = coverage.get("unresolved_reference_counts")
    if (unresolved_count is None) != (unresolved_counts is None):
        raise ValueError("provider_directory_subset_coverage_invalid")
    if unresolved_counts is not None and (
        not isinstance(unresolved_counts, Mapping)
        or set(unresolved_counts)
        != {
            PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY,
            PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY,
        }
        or any(type(count) is not int or count < 0 for count in unresolved_counts.values())
        or unresolved_count != sum(unresolved_counts.values())
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")


def _validate_subset_dataset_coverage(
    metadata: Mapping[str, Any],
    completion_proof: Mapping[str, Any],
    completion_sha256: str,
) -> None:
    """Bind sanitized status coverage to the canonical completion proof."""

    coverage, resources = _validated_subset_coverage_root(metadata, completion_proof, completion_sha256)
    completion_resources = completion_proof["resources"]
    _validate_subset_coverage_totals(coverage, completion_resources)
    for resource_type, resource_proof in completion_resources.items():
        _validate_subset_resource_coverage(
            resources.get(resource_type),
            resource_proof,
            completion_proof["cutoff"],
            expected_twin_state=(
                "not_required" if coverage.get("twin_state") == "not_required" else "pending_matching_reviewed_root"
            ),
        )
    _validate_subset_unresolved_coverage(coverage)


def _validated_parent_subset_completion_pair(
    dataset_map: Mapping[str, Any],
) -> tuple[dict[str, Any], str] | None:
    """Validate the direct parent marker and atomic canonical proof pair."""

    marker = dataset_map.get("completion_proof_required_version")
    proof_json = dataset_map.get("completion_proof_json")
    proof_sha256 = dataset_map.get("completion_proof_sha256")
    if marker is None:
        if proof_json is not None or proof_sha256 is not None:
            raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
        return None
    if marker != SERVER_ISSUED_SUBSET_REQUIRED_VERSION:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
    try:
        completion_proof, completion_sha256 = validate_subset_completion_proof_pair(proof_json, proof_sha256)
        metadata = _json_object(dataset_map.get("publication_metadata_json"))
        validate_subset_replay_evidence_pair(
            metadata.get(SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY),
            metadata.get(SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_SHA256_KEY),
            completion_proof,
            completion_sha256,
        )
        _validate_subset_dataset_coverage(
            metadata,
            completion_proof,
            completion_sha256,
        )
    except ValueError as exc:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid") from exc
    return completion_proof, completion_sha256


def _validated_persisted_subset_completion_pair(
    dataset_map: Mapping[str, Any],
    embedded_proof: Mapping[str, Any],
    metadata: Mapping[str, Any],
) -> tuple[dict[str, Any], str] | None:
    completion_pair = _validated_parent_subset_completion_pair(dataset_map)
    if completion_pair is None:
        if (
            embedded_proof.get("completion_proof") is not None
            or embedded_proof.get("completion_proof_sha256") is not None
        ):
            raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
        return None
    completion_proof, completion_sha256 = completion_pair
    dataset_proof = completion_proof["dataset"]
    if (
        embedded_proof.get("completion_proof") != completion_proof
        or embedded_proof.get("completion_proof_sha256") != completion_sha256
        or completion_proof["campaign_id"] != metadata.get(TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY)
        or dataset_proof["hash"] != dataset_map.get("dataset_hash")
        or dataset_proof["count"] != dataset_map.get("resource_count")
        or dataset_proof["resource_hashes"] != embedded_proof.get("resource_hashes")
        or dataset_proof["resource_counts"] != embedded_proof.get("resource_counts")
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
    return completion_proof, completion_sha256


def _validated_finalized_stored_proof(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate the sealed shard proof bound to one finalized dataset."""

    dataset_id = _clean_text(dataset_map.get("dataset_id"))
    endpoint_id = _clean_text(dataset_map.get("endpoint_id"))
    acquisition_root_run_id = _clean_text(dataset_map.get("acquisition_root_run_id"))
    source_ids = metadata.get("source_ids")
    selected_resources = metadata.get("selected_resources")
    if (
        dataset_id is None
        or endpoint_id is None
        or acquisition_root_run_id is None
        or type(source_ids) is not list
        or type(selected_resources) is not list
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
    resource_hash_contract = _dataset_resource_hash_contract(dataset_map)
    try:
        return validate_stored_dataset_proof_metadata(
            metadata.get(PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY),
            dataset_id=dataset_id,
            endpoint_id=endpoint_id,
            acquisition_root_run_id=acquisition_root_run_id,
            source_ids=source_ids,
            selected_resources=selected_resources,
            options=ProviderDirectoryStoredProofOptions(
                proof_resource_scope=_dataset_proof_resource_scope(
                    dataset_map,
                    selected_resources,
                    resource_hash_contract,
                ),
                expected_resource_hash_contract=resource_hash_contract,
                expected_semantic_projection_as_of=(
                    _dataset_semantic_projection_as_of(
                        dataset_map,
                        resource_hash_contract,
                    )
                ),
            ),
        )
    except ProviderDirectoryProofStoreError as exc:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid") from exc


def _is_finalized_subset_content_exact(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
    completion_proof: Mapping[str, Any],
    stored_proof: Mapping[str, Any],
) -> bool:
    """Return whether direct, shard, and parent commitments are identical."""

    completion_dataset = completion_proof["dataset"]
    return bool(
        completion_proof["campaign_id"] == metadata.get(TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY)
        and completion_dataset["hash"] == dataset_map.get("dataset_hash")
        and completion_dataset["count"] == dataset_map.get("resource_count")
        and completion_dataset["hash"] == stored_proof.get("dataset_hash")
        and completion_dataset["count"] == stored_proof.get("resource_count")
        and completion_dataset["resource_hashes"] == stored_proof.get("resource_hashes")
        and completion_dataset["resource_counts"] == stored_proof.get("resource_counts")
    )


def _validate_finalized_subset_completion_pair(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
) -> None:
    """Require a valid direct v3 pair on every finalized replay path."""

    completion_pair = _validated_parent_subset_completion_pair(dataset_map)
    if completion_pair is None:
        return
    completion_proof, _completion_sha256 = completion_pair
    stored_proof = _validated_finalized_stored_proof(
        dataset_map,
        metadata,
    )
    if not _is_finalized_subset_content_exact(
        dataset_map,
        metadata,
        completion_proof,
        stored_proof,
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")


def _is_finalized_semantic_outcome_exact(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
    stored_proof: Mapping[str, Any],
) -> bool:
    """Return whether the finalized row and outcome bind the sealed proof."""

    outcome_proof = metadata.get(PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY)
    return bool(
        isinstance(outcome_proof, Mapping)
        and outcome_proof.get("complete") is True
        and type(outcome_proof.get("version")) is int
        and outcome_proof.get("version") == 1
        and _is_nonnegative_resource_count(outcome_proof.get("resource_count"))
        and _is_nonnegative_resource_count(dataset_map.get("resource_count"))
        and _is_nonnegative_resource_count(stored_proof.get("resource_count"))
        and _is_nonnegative_resource_count_map(outcome_proof.get("resource_counts"))
        and _is_nonnegative_resource_count_map(stored_proof.get("resource_counts"))
        and outcome_proof.get("dataset_id") == dataset_map.get("dataset_id")
        and outcome_proof.get("endpoint_id") == dataset_map.get("endpoint_id")
        and outcome_proof.get("acquisition_root_run_id") == dataset_map.get("acquisition_root_run_id")
        and outcome_proof.get("source_ids") == metadata.get("source_ids")
        and outcome_proof.get("selected_resources") == metadata.get("selected_resources")
        and outcome_proof.get("dataset_hash") == dataset_map.get("dataset_hash") == stored_proof.get("dataset_hash")
        and outcome_proof.get("resource_count")
        == dataset_map.get("resource_count")
        == stored_proof.get("resource_count")
        and outcome_proof.get("resource_counts") == stored_proof.get("resource_counts")
    )


def _is_finalized_semantic_twin_proof_exact(
    metadata: Mapping[str, Any],
    stored_proof: Mapping[str, Any],
) -> bool:
    """Return whether an optional embedded twin proof matches the seal."""

    verification = metadata.get(TWIN_ROOT_VERIFICATION_METADATA_KEY)
    if verification is None:
        return True
    if not isinstance(verification, Mapping):
        return False
    embedded_proof = verification.get("proof")
    return bool(
        isinstance(embedded_proof, Mapping)
        and _is_embedded_twin_hash_contract_exact(
            embedded_proof,
            stored_proof.get(RESOURCE_HASH_CONTRACT_METADATA_KEY),
        )
        and _is_nonnegative_resource_count(embedded_proof.get("resource_count"))
        and _is_nonnegative_resource_count(stored_proof.get("resource_count"))
        and _is_nonnegative_resource_count_map(embedded_proof.get("resource_counts"))
        and _is_nonnegative_resource_count_map(stored_proof.get("resource_counts"))
        and embedded_proof.get("dataset_hash") == stored_proof.get("dataset_hash")
        and embedded_proof.get("resource_count") == stored_proof.get("resource_count")
        and embedded_proof.get("resource_hashes") == stored_proof.get("resource_hashes")
        and embedded_proof.get("resource_counts") == stored_proof.get("resource_counts")
    )


def _is_embedded_twin_hash_contract_exact(
    embedded_proof: Mapping[str, Any],
    resource_hash_contract: Any,
) -> bool:
    """Bind v4 twin proofs while preserving frozen v1-v3 proof shapes."""

    if resource_hash_contract == SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT:
        return embedded_proof.get(RESOURCE_HASH_CONTRACT_METADATA_KEY) == (SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)
    return RESOURCE_HASH_CONTRACT_METADATA_KEY not in embedded_proof


def _is_nonnegative_resource_count(value: Any) -> bool:
    """Return whether a proof count is a strict nonnegative JSON integer."""

    return type(value) is int and value >= 0


def _is_nonnegative_resource_count_map(value: Any) -> bool:
    """Return whether every per-family proof count is a strict integer."""

    return bool(
        isinstance(value, Mapping)
        and all(
            isinstance(resource_type, str) and _is_nonnegative_resource_count(resource_count)
            for resource_type, resource_count in value.items()
        )
    )


def _validate_finalized_content_proof(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
) -> None:
    """Bind finalized subset or semantic proof to every replay path."""

    _validate_finalized_subset_completion_pair(dataset_map, metadata)
    if not is_semantic_resource_hash_contract(_dataset_resource_hash_contract(dataset_map)):
        return
    stored_proof = _validated_finalized_stored_proof(dataset_map, metadata)
    if not _is_finalized_semantic_outcome_exact(
        dataset_map,
        metadata,
        stored_proof,
    ) or not _is_finalized_semantic_twin_proof_exact(
        metadata,
        stored_proof,
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")


@dataclass(frozen=True)
class _TwinRootDatasetProofState:
    metadata: Any
    verification: Any
    proof: Any
    semantic_projection_as_of: str | None
    stored_proof_resource_scope: list[str] | None
    proof_resource_count: int
    dataset_resource_count: int


def _twin_root_dataset_proof_state(
    dataset_map: dict[str, Any],
) -> _TwinRootDatasetProofState:
    """Recover the normalized fields used by twin-root identity checks."""

    metadata = dataset_map.get("publication_metadata_json")
    verification = metadata.get(TWIN_ROOT_VERIFICATION_METADATA_KEY) if isinstance(metadata, dict) else None
    proof = verification.get("proof") if isinstance(verification, dict) else None
    resource_hash_contract = _dataset_resource_hash_contract(dataset_map)
    projection_as_of = _dataset_semantic_projection_as_of(
        dataset_map,
        resource_hash_contract,
    )
    selected_resources = metadata.get("selected_resources") if isinstance(metadata, dict) else ()
    proof_resource_scope = _dataset_proof_resource_scope(
        dataset_map,
        selected_resources,
        resource_hash_contract,
    )
    try:
        proof_resource_count = int(proof.get("resource_count") or 0)
        dataset_resource_count = int(dataset_map.get("resource_count") or 0)
    except AttributeError, TypeError, ValueError:
        proof_resource_count = -1
        dataset_resource_count = -2
    return _TwinRootDatasetProofState(
        metadata=metadata,
        verification=verification,
        proof=proof,
        semantic_projection_as_of=projection_as_of,
        stored_proof_resource_scope=(list(proof_resource_scope) if proof_resource_scope is not None else None),
        proof_resource_count=proof_resource_count,
        dataset_resource_count=dataset_resource_count,
    )


def _is_twin_root_proof_lineage_exact(
    dataset_map: dict[str, Any],
    proof_state: _TwinRootDatasetProofState,
    verification_role: str,
    admission_role: str,
) -> bool:
    """Return whether roles and immutable dataset lineage match."""

    metadata = proof_state.metadata
    verification = proof_state.verification
    proof = proof_state.proof
    if not all(isinstance(document, dict) for document in (metadata, verification, proof)):
        return False
    return bool(
        verification.get("role") == verification_role
        and verification.get("admission_role") == admission_role
        and metadata.get(TWIN_ROOT_VERIFICATION_ROLE_KEY) == admission_role
        and _clean_text(metadata.get(TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY))
        and _clean_text(metadata.get(TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY))
        and proof.get(TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY) == metadata.get(TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY)
        and proof.get(TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY) == metadata.get(TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY)
        and _clean_text(proof.get("endpoint_id")) == _clean_text(dataset_map.get("endpoint_id"))
        and _clean_text(proof.get("acquisition_root_run_id")) == _clean_text(dataset_map.get("acquisition_root_run_id"))
        and proof.get("source_ids") == metadata.get("source_ids")
        and proof.get("selected_resources") == metadata.get("selected_resources")
        and proof.get("expected_resources") == metadata.get("expected_resources")
    )


def _is_twin_root_proof_hash_exact(
    dataset_map: dict[str, Any],
    proof_state: _TwinRootDatasetProofState,
) -> bool:
    """Return whether proof scope, date, hashes, and count all match."""

    metadata = proof_state.metadata
    proof = proof_state.proof
    if not isinstance(metadata, dict) or not isinstance(proof, dict):
        return False
    resource_hash_contract = _dataset_resource_hash_contract(dataset_map)
    return bool(
        _is_embedded_twin_hash_contract_exact(
            proof,
            resource_hash_contract,
        )
        and metadata.get(PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY)
        == proof_state.stored_proof_resource_scope
        and proof.get(PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY) == proof_state.stored_proof_resource_scope
        and metadata.get(SEMANTIC_PROJECTION_AS_OF_METADATA_KEY) == proof_state.semantic_projection_as_of
        and proof.get(SEMANTIC_PROJECTION_AS_OF_METADATA_KEY) == proof_state.semantic_projection_as_of
        and isinstance(proof.get("resource_hashes"), dict)
        and isinstance(proof.get("resource_counts"), dict)
        and _clean_text(proof.get("dataset_hash")) == _clean_text(dataset_map.get("dataset_hash"))
        and proof_state.proof_resource_count == proof_state.dataset_resource_count
    )


def _twin_root_dataset_proof(
    dataset_map: dict[str, Any],
    *,
    verification_role: str,
    admission_role: str,
) -> dict[str, Any]:
    """Validate and return one persisted twin-root proof identity."""

    proof_state = _twin_root_dataset_proof_state(dataset_map)
    if not _is_twin_root_proof_lineage_exact(
        dataset_map,
        proof_state,
        verification_role,
        admission_role,
    ) or not _is_twin_root_proof_hash_exact(dataset_map, proof_state):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
    _validate_finalized_content_proof(
        dataset_map,
        proof_state.metadata,
    )
    _validated_persisted_subset_completion_pair(
        dataset_map,
        proof_state.proof,
        proof_state.metadata,
    )
    return proof_state.proof


def _twin_root_baseline_proof(
    dataset_map: dict[str, Any],
) -> dict[str, Any]:
    try:
        proof = _twin_root_dataset_proof(
            dataset_map,
            verification_role="baseline",
            admission_role=TWIN_ROOT_BASELINE_CANDIDATE_ROLE,
        )
    except RuntimeError as exc:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_invalid") from exc
    metadata = dataset_map["publication_metadata_json"]
    verification = metadata[TWIN_ROOT_VERIFICATION_METADATA_KEY]
    if (
        metadata.get(TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY) is not None
        or verification.get("result") != "baseline_recorded"
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_invalid")
    return proof


def _assert_matched_twin_root_dataset_proof(
    dataset_map: dict[str, Any],
) -> None:
    _twin_root_dataset_proof(
        dataset_map,
        verification_role=TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE,
        admission_role=TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE,
    )
    metadata = dataset_map["publication_metadata_json"]
    verification = metadata[TWIN_ROOT_VERIFICATION_METADATA_KEY]
    if (
        verification.get("result") != "matched"
        or verification.get("mismatch_fields") != []
        or _clean_text(verification.get("baseline_dataset_id"))
        != _clean_text(metadata.get(TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY))
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_match_invalid")


def _assert_compatible_twin_root_baseline(
    candidate: EndpointDatasetCandidate,
    dataset_map: dict[str, Any],
) -> None:
    """Require one baseline to match every persisted twin-root identity."""
    proof = _twin_root_baseline_proof(dataset_map)
    if dataset_map.get("completion_proof_required_version") != (candidate.completion_proof_required_version):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")
    baseline_hash_contract = _dataset_resource_hash_contract(dataset_map)
    baseline_proof_resource_scope = _dataset_proof_resource_scope(
        dataset_map,
        candidate.selected_resources,
        baseline_hash_contract,
    )
    expected_identity_by_field = {
        "endpoint_id": candidate.endpoint_id,
        "source_ids": list(candidate.source_ids),
        "selected_resources": list(candidate.selected_resources),
        **_embedded_twin_hash_contract_fields(baseline_hash_contract),
        **(
            {PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY: list(baseline_proof_resource_scope)}
            if baseline_proof_resource_scope is not None
            else {}
        ),
        "expected_resources": list(candidate.expected_resources),
        TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY: (candidate.verification_campaign_id),
        TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY: (candidate.verification_source_scope_hash),
        SEMANTIC_PROJECTION_AS_OF_METADATA_KEY: (
            _dataset_semantic_projection_as_of(
                dataset_map,
                baseline_hash_contract,
            )
        ),
    }
    if any(
        proof.get(field_name) != expected_value for field_name, expected_value in expected_identity_by_field.items()
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")


def _locked_endpoint_verification_state_sql(dataset_ref: str) -> str:
    """Select and lock the first state that constrains twin-root admission."""
    baseline_count_sql = _endpoint_verification_baseline_count_sql(dataset_ref)
    state_filter_sql = _locked_endpoint_verification_filter_sql(dataset_ref)
    return f"""
        SELECT dataset.dataset_id, dataset.endpoint_id,
               dataset.acquisition_root_run_id, dataset.status,
               dataset.dataset_hash, dataset.resource_count,
               CASE
                   WHEN CAST(:include_twin_states AS boolean)
                   THEN dataset.publication_metadata_json::jsonb
                   ELSE NULL::jsonb
               END AS publication_metadata_json,
               completion_proof_required_version,
               CASE
                   WHEN CAST(:include_twin_states AS boolean)
                   THEN dataset.completion_proof_json::jsonb
                   ELSE NULL::jsonb
               END AS completion_proof_json,
               completion_proof_sha256,
               CASE
                   WHEN CAST(:include_twin_states AS boolean)
                   THEN ({baseline_count_sql})
                   ELSE 0::bigint
               END AS verification_baseline_count
          FROM {dataset_ref} AS dataset
         WHERE dataset.endpoint_id = :endpoint_id
           AND dataset.dataset_id <> :dataset_id
           AND {candidate_available_sql("dataset", _schema(), dataset_relation=dataset_ref)}
           AND ({state_filter_sql})
         ORDER BY CASE
                    WHEN dataset.status = :verification_baseline_status
                    THEN 1 ELSE 0
                  END,
                  dataset.created_at
         LIMIT 1
         FOR UPDATE;
        """


def _endpoint_verification_baseline_count_sql(dataset_ref: str) -> str:
    return f"""
        SELECT count(*)
          FROM {dataset_ref} AS baseline
         WHERE baseline.endpoint_id = :endpoint_id
           AND baseline.dataset_id <> :dataset_id
           AND baseline.is_current = false
           AND baseline.status = :verification_baseline_status
           AND baseline.publication_metadata_json::jsonb
                 ->> '{TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY}'
                 = :verification_campaign_id
           AND baseline.publication_metadata_json::jsonb
                 ->> '{TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY}'
                 = :verification_source_scope_hash
    """


def _locked_endpoint_verification_filter_sql(dataset_ref: str, *, private_metadata: bool = False) -> str:
    terminal_successor_sql = _terminal_twin_successor_filter_sql(dataset_ref)
    validated_candidate_sql = (
        "true" if private_metadata else _validated_endpoint_candidate_blocks_admission_sql(dataset_ref)
    )
    return f"""
        (
            dataset.is_current = false
        AND dataset.status = ANY(CAST(:endpoint_wide_statuses AS varchar[]))
        )
        OR (
            CASE
                WHEN NOT CAST(:include_twin_states AS boolean)
                 AND dataset.is_current = false
                 AND dataset.status = ANY(
                         CAST(:non_twin_statuses AS varchar[])
                     )
                THEN ({validated_candidate_sql})
                ELSE false
            END
        )
        OR (
            CASE
                WHEN CAST(:include_twin_states AS boolean) THEN (
                    dataset.publication_metadata_json::jsonb
                        ->> '{TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY}'
                        = :verification_campaign_id
                    AND dataset.publication_metadata_json::jsonb
                        ->> '{TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY}'
                        = :verification_source_scope_hash
                    AND (
                        (
                            dataset.is_current = false
                        AND dataset.status = ANY(
                            CAST(:twin_generation_statuses AS varchar[])
                        )
                        )
                        OR ({terminal_successor_sql})
                    )
                )
                ELSE false
            END
        )
    """


def _is_ordinary_endpoint_candidate(candidate: EndpointDatasetCandidate) -> bool:
    """Require a fresh singleton candidate with no reviewed profile state."""
    return bool(
        len(candidate.source_ids) == 1
        and candidate.expected_resources
        and candidate.previous_dataset_id
        and not candidate.requires_twin_root_verification
        and not candidate.already_validated
        and not candidate.already_published
        and all(
            value is None
            for value in (
                candidate.reviewed_root_policy,
                candidate.verification_campaign_id,
                candidate.verification_source_scope_hash,
                candidate.verification_role,
                candidate.verification_baseline_dataset_id,
                candidate.verification_terminal_status,
                candidate.verification_terminal_metadata,
                candidate.validated_metadata,
                candidate.published_metadata,
                candidate.completion_proof_required_version,
                candidate.subset_contract,
            )
        )
    )


def _retired_partition_source_contract_sql(source_metadata: str) -> str:
    """Require the exact ordinary successor profile for the retired source."""
    expected_partition = _sql_string_literal(
        json.dumps(
            {
                "enabled": True,
                "resources": REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES,
            },
            sort_keys=True,
        )
    )
    expected_resources = "to_jsonb(CAST(:candidate_expected_resources AS varchar[]))"
    absent_keys = (
        "provider_directory_candidate_status",
        PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY,
        REVIEWED_ROOT_POLICY_METADATA_KEY,
        REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
        REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
    )
    resource_contract = " AND ".join(
        f"({source_metadata} -> '{key}') @> {expected_resources} AND "
        f"{expected_resources} @> ({source_metadata} -> '{key}')"
        for key in (
            "provider_directory_supported_resources",
            "provider_directory_fully_enumerable_resources",
        )
    )
    return f"""
        {source_metadata} ->> 'provider_directory_override' =
            'reviewed_candidate_acquisition'
        AND {source_metadata} -> 'provider_directory_acquisition_enabled' =
            'true'::jsonb
        AND {source_metadata} ->> 'provider_directory_coverage_mode' = 'full'
        AND {source_metadata} -> '{LAST_UPDATED_PARTITION_METADATA_KEY}' =
            {expected_partition}::jsonb
        AND {resource_contract}
        AND {" AND ".join(f"NOT ({source_metadata} ? '{key}')" for key in absent_keys)}
    """


def _retired_partition_source_profile_sql(source_ref: str, metadata: str) -> str:
    """Bind the retired evidence to one exact ordinary source alias."""
    source_metadata = "retired_source.metadata_json::jsonb"
    configured_endpoint = f"NULLIF({source_metadata} ->> '{PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY}', '')"
    alias_configured_endpoint = (
        f"NULLIF(endpoint_alias.metadata_json::jsonb ->> '{PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY}', '')"
    )
    return f"""
        EXISTS (
            SELECT 1
              FROM {source_ref} AS retired_source
             WHERE retired_source.source_id = :candidate_source_id
               AND {metadata} -> 'source_ids' = jsonb_build_array(:candidate_source_id)
               AND retired_source.endpoint_id = dataset.endpoint_id
               AND {configured_endpoint} = dataset.endpoint_id
               AND ({_retired_partition_source_contract_sql(source_metadata)})
               AND NOT EXISTS (
                    SELECT 1
                      FROM {source_ref} AS endpoint_alias
                     WHERE endpoint_alias.source_id <> retired_source.source_id
                       AND (
                            endpoint_alias.endpoint_id = dataset.endpoint_id
                            OR {alias_configured_endpoint} = dataset.endpoint_id
                       )
               )
        )
    """


def _retired_partition_predecessor_sql(dataset_ref: str) -> str:
    """Bind the fresh and retained candidates to valid endpoint history."""
    current_status = ENDPOINT_DATASET_PUBLISHED
    return f"""
        EXISTS (
            SELECT 1 FROM {dataset_ref} AS current_incumbent
             WHERE current_incumbent.endpoint_id = dataset.endpoint_id
               AND current_incumbent.dataset_id = :expected_previous_dataset_id
               AND current_incumbent.status = '{current_status}'
               AND current_incumbent.is_current = true
               AND current_incumbent.published_at IS NOT NULL
               AND current_incumbent.superseded_at IS NULL
        )
        AND EXISTS (
            SELECT 1 FROM {dataset_ref} AS stale_predecessor
             WHERE stale_predecessor.endpoint_id = dataset.endpoint_id
               AND stale_predecessor.dataset_id = dataset.previous_dataset_id
               AND stale_predecessor.published_at IS NOT NULL
               AND (
                    (stale_predecessor.status = '{current_status}'
                     AND stale_predecessor.is_current = true
                     AND stale_predecessor.superseded_at IS NULL)
                    OR (stale_predecessor.status = '{ENDPOINT_DATASET_SUPERSEDED}'
                        AND stale_predecessor.is_current = false
                        AND stale_predecessor.superseded_at IS NOT NULL
                        AND stale_predecessor.superseded_at >= stale_predecessor.published_at)
               )
        )
    """


def _retired_partition_candidate_nonblocking_sql(dataset_ref: str) -> str:
    """Recognize one obsolete twin generation after its source reset."""
    metadata = "dataset.publication_metadata_json::jsonb"
    source_ref = _qt(_schema(), ProviderDirectorySource.__tablename__)
    return f"""
        CAST(:ordinary_candidate AS boolean)
        AND dataset.completion_proof_required_version IS NULL
        AND dataset.completion_proof_json IS NULL
        AND dataset.completion_proof_sha256 IS NULL
        AND dataset.validated_at IS NOT NULL
        AND dataset.published_at IS NULL
        AND dataset.superseded_at IS NULL
        AND {metadata} ->> '{TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY}' =
            '{LEGACY_REVIEWED_PARTITION_CAMPAIGN_ID}'
        AND {metadata} -> 'requires_twin_root_verification' = 'true'::jsonb
        AND {metadata} ->> '{TWIN_ROOT_VERIFICATION_ROLE_KEY}' =
            '{TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE}'
        AND NULLIF(
            {metadata} ->> '{TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY}', ''
        ) IS NOT NULL
        AND NOT ({metadata} ? '{REVIEWED_ROOT_POLICY_METADATA_KEY}')
        AND ({_retired_partition_predecessor_sql(dataset_ref)})
        AND ({_retired_partition_source_profile_sql(source_ref, metadata)})
    """


def _validated_endpoint_candidate_blocks_admission_sql(
    dataset_ref: str | None = None,
) -> str:
    """Ignore only proven-invalid or exactly retired legacy evidence."""

    dataset_ref = dataset_ref or _qt(_schema(), ProviderDirectoryEndpointDataset.__tablename__)
    metadata = "legacy_candidate.metadata"
    proof_valid = _artifact_content_proof_valid_sql(
        metadata,
        "COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)",
    )
    retired_partition = _retired_partition_candidate_nonblocking_sql(dataset_ref)
    return f"""
        CASE
            WHEN ({retired_partition}) THEN false
            WHEN ({_artifact_admission_seal_shape_valid_sql()}) THEN true
            WHEN NOT ({_artifact_admission_seal_absent_sql()})
              OR dataset.artifact_selection_receipt_json IS NOT NULL
            THEN true
            ELSE (
                WITH legacy_candidate AS MATERIALIZED (
                    SELECT {_artifact_safe_publication_metadata_sql()}
                               AS metadata
                )
                SELECT CASE
                    WHEN legacy_candidate.metadata IS NULL THEN true
                    WHEN NOT ({_artifact_legacy_metadata_is_bounded_sql(metadata)})
                    THEN true
                    ELSE ({proof_valid}) IS TRUE
                END
                  FROM legacy_candidate
            )
        END
    """


def _terminal_twin_successor_filter_sql(dataset_ref: str) -> str:
    return f"""
        dataset.status = ANY(CAST(:terminal_successor_statuses AS varchar[]))
        AND dataset.publication_metadata_json::jsonb
                ->> '{TWIN_ROOT_VERIFICATION_ROLE_KEY}'
                = :verification_candidate_role
        AND EXISTS (
            SELECT 1
              FROM {dataset_ref} AS terminal_baseline
             WHERE terminal_baseline.dataset_id =
                   dataset.publication_metadata_json::jsonb
                     ->> '{TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY}'
               AND terminal_baseline.endpoint_id = dataset.endpoint_id
               AND terminal_baseline.is_current = false
               AND terminal_baseline.status = :verification_baseline_status
               AND terminal_baseline.publication_metadata_json::jsonb
                     ->> '{TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY}'
                     = :verification_campaign_id
               AND terminal_baseline.publication_metadata_json::jsonb
                     ->> '{TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY}'
                     = :verification_source_scope_hash
        )
    """


async def _locked_endpoint_verification_state(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    """Keep canonical SQL admission and private application validation on their own actors."""
    from process.provider_directory_generic_source_policy import current_source_storage_binding

    dataset_ref = _qt(_schema(), ProviderDirectoryEndpointDataset.__tablename__)
    parameters_by_name = dict(
        endpoint_id=candidate.endpoint_id,
        dataset_id=candidate.dataset_id,
        verification_baseline_status=ENDPOINT_DATASET_VERIFICATION_BASELINE,
        include_twin_states=candidate.requires_twin_root_verification,
        verification_campaign_id=candidate.verification_campaign_id or "",
        verification_source_scope_hash=(candidate.verification_source_scope_hash or ""),
        verification_candidate_role=TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE,
        ordinary_candidate=_is_ordinary_endpoint_candidate(candidate),
        candidate_source_id=(candidate.source_ids[0] if len(candidate.source_ids) == 1 else ""),
        candidate_expected_resources=sorted(candidate.expected_resources),
        expected_previous_dataset_id=candidate.previous_dataset_id or "",
        endpoint_wide_statuses=[
            ENDPOINT_DATASET_ACQUIRING,
            ENDPOINT_DATASET_INCOMPLETE,
        ],
        non_twin_statuses=[
            ENDPOINT_DATASET_VALIDATED,
        ],
        twin_generation_statuses=[
            ENDPOINT_DATASET_VALIDATED,
            ENDPOINT_DATASET_VERIFICATION_BASELINE,
            ENDPOINT_DATASET_VERIFICATION_MISMATCH,
        ],
        terminal_successor_statuses=[
            ENDPOINT_DATASET_FAILED,
            ENDPOINT_DATASET_PUBLISHED,
            ENDPOINT_DATASET_SUPERSEDED,
        ],
    )
    if current_source_storage_binding() is not None:
        return await _locked_private_verification_state(connection, dataset_ref, parameters_by_name)
    state_record = await connection.first(_locked_endpoint_verification_state_sql(dataset_ref), **parameters_by_name)
    return _pagination_checkpoint_row_mapping(state_record)


def _private_verification_state_sql(dataset_ref: str) -> str:
    """Lock one private contender with bounded metadata and native-only predicates."""
    from process.provider_directory_source_candidate_admission import DISPOSED_PRIVATE_CANDIDATE_SQL

    receipt_present = (
        f"NOT ({_artifact_admission_seal_absent_sql()}) OR dataset.artifact_selection_receipt_json IS NOT NULL"
    )
    return f"""
        SELECT dataset.dataset_id, dataset.endpoint_id, dataset.import_run_id, dataset.acquisition_root_run_id,
               dataset.status, dataset.dataset_hash, dataset.resource_count,
               ({receipt_present}) AS has_admission_receipt, {DISPOSED_PRIVATE_CANDIDATE_SQL} AS disposed_candidate,
               ({_retired_partition_candidate_nonblocking_sql(dataset_ref)}) AS retired_candidate,
               CASE WHEN CAST(:include_twin_states AS boolean) THEN dataset.publication_metadata_json::jsonb
                   WHEN ({receipt_present}) THEN NULL::jsonb
                   WHEN octet_length(dataset.publication_metadata_json::text)
                        <= {ADMISSION_LEGACY_METADATA_MAX_BYTES}
                   THEN dataset.publication_metadata_json::jsonb
                   ELSE NULL::jsonb
               END AS publication_metadata_json,
               dataset.completion_proof_required_version,
               CASE WHEN CAST(:include_twin_states AS boolean)
                    THEN dataset.completion_proof_json::jsonb ELSE NULL::jsonb
               END AS completion_proof_json,
               dataset.completion_proof_sha256,
               CASE WHEN CAST(:include_twin_states AS boolean)
                    THEN ({_endpoint_verification_baseline_count_sql(dataset_ref)}) ELSE 0::bigint
               END AS verification_baseline_count
          FROM {dataset_ref} AS dataset
         WHERE dataset.endpoint_id = :endpoint_id
           AND dataset.dataset_id <> :dataset_id
           AND dataset.dataset_id <> ALL(CAST(:rejected_dataset_ids AS varchar[]))
           AND {candidate_available_sql("dataset", _schema(), dataset_relation=dataset_ref)}
           AND ({_locked_endpoint_verification_filter_sql(dataset_ref, private_metadata=True)})
         ORDER BY CASE WHEN dataset.status = :verification_baseline_status THEN 1 ELSE 0 END,
                  dataset.created_at
         LIMIT 1 FOR UPDATE;
    """


def _is_private_candidate_blocking(state_by_field: dict[str, Any]) -> bool:
    """Ignore only a bounded, provably invalid unsealed private content proof."""
    if state_by_field["retired_candidate"] is True or state_by_field.get("disposed_candidate") is True:
        return False
    metadata = state_by_field["publication_metadata_json"]
    if state_by_field["has_admission_receipt"] or not isinstance(metadata, Mapping):
        return True
    if PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY not in metadata:
        return True
    proof_by_field = metadata[PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY]
    shards = proof_by_field.get("shards") if isinstance(proof_by_field, Mapping) else None
    if isinstance(shards, list) and len(shards) > ADMISSION_LEGACY_SHARD_MAX_COUNT:
        return True
    dataset_by_field = dict(state_by_field)
    dataset_by_field["acquisition_root_run_id"] = (
        state_by_field["acquisition_root_run_id"] or state_by_field["import_run_id"]
    )
    try:
        proof_by_field = _validated_finalized_stored_proof(dataset_by_field, metadata)
    except RuntimeError, ValueError, TypeError:
        return False
    return (
        proof_by_field["dataset_hash"] == state_by_field["dataset_hash"]
        and proof_by_field["resource_count"] == state_by_field["resource_count"]
    )


async def _locked_private_verification_state(connection, dataset_ref, parameters_by_name):
    """Keep each examined contender locked while selecting the first blocking state."""
    import sys

    from process.provider_directory_source_candidate_admission import locked_private_verification_state

    return await locked_private_verification_state(sys.modules[__name__], connection, dataset_ref, parameters_by_name)


def _compatible_twin_root_baseline(
    candidate: EndpointDatasetCandidate,
    state: dict[str, Any],
) -> dict[str, Any] | None:
    if not state:
        return None
    if (
        _clean_text(state.get("status")) != ENDPOINT_DATASET_VERIFICATION_BASELINE
        or int(state.get("verification_baseline_count") or 0) != 1
        or _clean_text(state.get("acquisition_root_run_id")) == candidate.acquisition_root_run_id
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_active_conflict")
    _assert_compatible_twin_root_baseline(candidate, state)
    return state


def _candidate_with_locked_twin_root_admission(
    candidate: EndpointDatasetCandidate,
    state: dict[str, Any],
) -> EndpointDatasetCandidate:
    if not (candidate.verification_campaign_id and candidate.verification_source_scope_hash):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_identity_required")
    if candidate.verification_role is None:
        baseline = _compatible_twin_root_baseline(candidate, state)
        if baseline is None:
            return replace(
                candidate,
                verification_role=TWIN_ROOT_BASELINE_CANDIDATE_ROLE,
            )
        baseline_hash_contract = _dataset_resource_hash_contract(baseline)
        return replace(
            candidate,
            verification_role=TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE,
            verification_baseline_dataset_id=_clean_text(baseline.get("dataset_id")),
            resource_hash_contract=baseline_hash_contract,
            semantic_projection_as_of=_dataset_semantic_projection_as_of(
                baseline,
                baseline_hash_contract,
            ),
            proof_resource_scope=_dataset_proof_resource_scope(
                baseline,
                candidate.selected_resources,
                baseline_hash_contract,
            ),
        )
    if candidate.verification_role == TWIN_ROOT_BASELINE_CANDIDATE_ROLE:
        if candidate.verification_baseline_dataset_id or state:
            raise RuntimeError("provider_directory_endpoint_dataset_verification_admission_mismatch")
        return candidate
    if candidate.verification_role != TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_role_invalid")
    baseline = _compatible_twin_root_baseline(candidate, state)
    if baseline is None or _clean_text(baseline.get("dataset_id")) != candidate.verification_baseline_dataset_id:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_admission_mismatch")
    _assert_twin_root_resource_hash_contract(candidate, baseline)
    return candidate


def _assert_twin_root_resource_hash_contract(
    candidate: EndpointDatasetCandidate,
    baseline: Mapping[str, Any],
) -> None:
    """Prevent one twin campaign from mixing content-hash contracts."""

    baseline_hash_contract = _dataset_resource_hash_contract(baseline)
    if baseline_hash_contract != candidate.resource_hash_contract:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")
    if (
        _dataset_semantic_projection_as_of(
            baseline,
            baseline_hash_contract,
        )
        != candidate.semantic_projection_as_of
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")
    if _dataset_proof_resource_scope(
        baseline,
        candidate.selected_resources,
        baseline_hash_contract,
    ) != _candidate_proof_resource_scope(candidate):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")


async def _assert_no_conflicting_endpoint_candidate(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> EndpointDatasetCandidate:
    state = await _locked_endpoint_verification_state(connection, candidate)
    if candidate.requires_twin_root_verification:
        admitted_candidate = _candidate_with_locked_twin_root_admission(
            candidate,
            state,
        )
        _assert_candidate_hash_contract_supported(admitted_candidate)
        return admitted_candidate
    if state:
        raise RuntimeError("provider_directory_endpoint_dataset_active_conflict")
    _assert_candidate_hash_contract_supported(candidate)
    return candidate


def _endpoint_dataset_candidate_upsert_sql() -> str:
    return f"""
        INSERT INTO {_qt(_schema(), ProviderDirectoryEndpointDataset.__tablename__)} AS candidate (
            dataset_id, endpoint_id, import_run_id, acquisition_root_run_id,
            previous_dataset_id, status, is_current, resource_count,
            created_at, publication_metadata_json,
            completion_proof_required_version
        ) VALUES (
            :dataset_id, :endpoint_id, :import_run_id,
            :acquisition_root_run_id, :previous_dataset_id, :status,
            false, 0, now() AT TIME ZONE 'UTC', CAST(:publication_metadata_json AS jsonb),
            :completion_proof_required_version
        )
        ON CONFLICT (dataset_id) DO UPDATE SET
            import_run_id = EXCLUDED.import_run_id,
            previous_dataset_id = COALESCE(
                candidate.previous_dataset_id,
                EXCLUDED.previous_dataset_id
            ),
            completion_proof_required_version =
                candidate.completion_proof_required_version,
            status = CASE
                WHEN candidate.is_current
                  OR candidate.status = ANY(
                      CAST(:immutable_statuses AS varchar[])
                  )
                THEN candidate.status
                ELSE EXCLUDED.status
            END,
            publication_metadata_json = CASE
                WHEN candidate.is_current
                  OR candidate.status = ANY(
                      CAST(:immutable_statuses AS varchar[])
                  )
                THEN candidate.publication_metadata_json
                ELSE EXCLUDED.publication_metadata_json
            END;
        """


async def _upsert_endpoint_dataset_candidate(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    metadata: dict[str, Any],
) -> None:
    await connection.status(
        _endpoint_dataset_candidate_upsert_sql(),
        dataset_id=candidate.dataset_id,
        endpoint_id=candidate.endpoint_id,
        import_run_id=candidate.import_run_id,
        acquisition_root_run_id=candidate.acquisition_root_run_id,
        previous_dataset_id=candidate.previous_dataset_id,
        status=ENDPOINT_DATASET_ACQUIRING,
        immutable_statuses=list(IMMUTABLE_ENDPOINT_DATASET_STATUSES),
        publication_metadata_json=json.dumps(metadata, sort_keys=True),
        completion_proof_required_version=(candidate.completion_proof_required_version),
    )


def _candidate_hash_metadata(
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    """Return optional v3 hash identity fields for candidate metadata."""
    return candidate_hash_metadata(
        _candidate_proof_resource_scope(candidate),
        candidate.semantic_projection_as_of,
        PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
        SEMANTIC_PROJECTION_AS_OF_METADATA_KEY,
    )


def _endpoint_dataset_candidate_metadata(
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    """Build the immutable acquisition identity stored on a candidate."""
    metadata = {
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "selected_resources": list(candidate.selected_resources),
        "expected_resources": list(candidate.expected_resources),
        "source_ids": list(candidate.source_ids),
        "requires_twin_root_verification": (candidate.requires_twin_root_verification),
        TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY: (candidate.verification_campaign_id),
        TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY: (candidate.verification_source_scope_hash),
        TWIN_ROOT_VERIFICATION_ROLE_KEY: candidate.verification_role,
        TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY: (candidate.verification_baseline_dataset_id),
        "completion_proof_required_version": (candidate.completion_proof_required_version),
        RESOURCE_HASH_CONTRACT_METADATA_KEY: (candidate.resource_hash_contract),
        **_candidate_hash_metadata(candidate),
        **candidate_registry_network_metadata(candidate, _schema()),
        **({"source_release": candidate.source_release} if candidate.source_release is not None else {}),
        **({"delta_positive_observation_v1": candidate.delta_observation} if candidate.delta_observation else {}),
    }
    if candidate.reviewed_root_policy is not None:
        metadata[REVIEWED_ROOT_POLICY_METADATA_KEY] = candidate.reviewed_root_policy.document()
        if not candidate.reviewed_root_policy.is_twin_root_required:
            metadata.pop(TWIN_ROOT_VERIFICATION_ROLE_KEY, None)
            metadata.pop(
                TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY,
                None,
            )
    return metadata


async def _lock_endpoint_dataset_candidate_admission(
    connection: Any,
    endpoint_id: str,
) -> None:
    await source_adapters.lock_endpoint_dataset_candidate_admission(sys.modules[__name__], connection, endpoint_id)


async def _reset_new_endpoint_candidate(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    partition_initializations: tuple[LastUpdatedPartitionInitialization, ...],
) -> None:
    """Restart by advancing a control cutoff, preserving append-only input storage."""
    from process.provider_directory_generic_source_storage import reset_generic_source_family

    if candidate.reused_from_checkpoint:
        return
    await reset_generic_source_family(db, sys.modules[__name__], candidate)
    await delete_dataset_proof_shards(connection, _schema(), candidate.dataset_id)
    context = candidate.checkpoint_context
    if partition_initializations and not isinstance(context, PaginationCheckpointContext):
        raise RuntimeError("provider_directory_last_updated_partition_checkpoint_context_missing")
    for initialization in partition_initializations:
        await _reset_pagination_checkpoint(
            context,
            initialization.checkpoint_resource_type,
            initialization.checkpoint_payload,
            initialization.start_url_hash,
            database_connection=connection,
        )


async def _ensure_endpoint_dataset_candidate(
    candidate: EndpointDatasetCandidate,
    partition_initializations: tuple[LastUpdatedPartitionInitialization, ...] = (),
) -> EndpointDatasetCandidate:
    """Prepare one immutable acquisition and private input group as its publisher."""
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(db):
        from process.provider_directory_generic_source_adapters import require_source_transaction
        from process.provider_directory_generic_source_storage import prepare_generic_source_candidate
        from process.provider_directory_source_failure_control import should_prepare_candidate

        require_source_transaction()
        from process.provider_directory_generic_source_adapters import require_generic_source_layout

        await require_generic_source_layout(sys.modules[__name__])
        async with db.acquire() as connection:
            await _lock_endpoint_dataset_candidate_admission(connection, candidate.endpoint_id)
            has_empty_isolated_storage = await _has_empty_locked_candidate(connection, candidate)
            if not has_empty_isolated_storage:
                await _assert_empty_endpoint_dataset_orphan(connection, candidate)
            candidate = await _assert_no_conflicting_endpoint_candidate(connection, candidate)
            metadata = _endpoint_dataset_candidate_metadata(candidate)
            await _upsert_endpoint_dataset_candidate(connection, candidate, metadata)
            if should_prepare_candidate(sys.modules[__name__], candidate, has_empty_isolated_storage):
                await prepare_generic_source_candidate(db, sys.modules[__name__], candidate)
                await _reset_new_endpoint_candidate(connection, candidate, partition_initializations)
        return candidate


async def _import_resources(
    source_records: list[dict[str, Any]],
    *,
    resources: list[str],
    per_resource_limit: int,
    page_limit: int,
    page_count: int,
    timeout: int,
    run_id: str | None,
    linked_resource_limit: int = 0,
    linked_resource_concurrency: int = 5,
    linked_resource_deadline_seconds: int = 0,
    resource_deadline_seconds: int = 0,
    linked_counts: dict[str, int] | None = None,
    resource_fetch_stats: dict[str, dict[str, Any]] | None = None,
    source_candidate_handoffs: dict[str, dict[str, Any]] | None = None,
    resource_completion: dict[str, set[str]] | None = None,
    resource_retry_not_before: dict[str, str] | None = None,
    stale_counts: dict[str, int] | None = None,
    stale_cleanup: bool = False,
    stream_batch_size: int = 0,
    source_concurrency: int = 1,
    resource_scan_concurrency: int = 1,
    bulk_export: bool = False,
    bulk_export_max_pending_seconds: int = DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS,
    cancel_ctx: dict[str, Any] | None = None,
    cancel_task: dict[str, Any] | None = None,
    progress_callback: Callable[[int, int, dict[str, int], dict[str, Any] | None], Awaitable[None]] | None = None,
    preserve_seen_stage: bool = False,
    is_pagination_checkpointing_enabled: bool = False,
    defer_typed_materialization: bool = False,
    retry_of_run_id: str | None = None,
    pagination_root_run_id: str | None = None,
    pagination_resume_required: set[str] | None = None,
    provider_directory_endpoint_scope: str | None = None,
    require_complete_resources: bool = False,
    restart_expired_current_census_slice: bool = True,
    allow_retained_pagination_reset: bool = True,
    import_completion: dict[str, Any] | None = None,
) -> dict[str, int]:
    """Import resources into the provider-directory snapshot."""
    return await _import_resources_impl(
        ResourceImportRequest(
            source_records=source_records,
            resources=resources,
            per_resource_limit=per_resource_limit,
            page_limit=page_limit,
            page_count=page_count,
            timeout=timeout,
            run_id=run_id,
            linked_resource_limit=linked_resource_limit,
            linked_resource_concurrency=linked_resource_concurrency,
            linked_resource_deadline_seconds=linked_resource_deadline_seconds,
            resource_deadline_seconds=resource_deadline_seconds,
            linked_counts=linked_counts,
            resource_fetch_stats=resource_fetch_stats,
            source_candidate_handoffs=source_candidate_handoffs,
            resource_completion=resource_completion,
            resource_retry_not_before=resource_retry_not_before,
            stale_counts=stale_counts,
            stale_cleanup=stale_cleanup,
            stream_batch_size=stream_batch_size,
            source_concurrency=source_concurrency,
            resource_scan_concurrency=resource_scan_concurrency,
            bulk_export=bulk_export,
            bulk_export_max_pending_seconds=bulk_export_max_pending_seconds,
            cancel_ctx=cancel_ctx,
            cancel_task=cancel_task,
            progress_callback=progress_callback,
            preserve_seen_stage=preserve_seen_stage,
            is_pagination_checkpointing_enabled=is_pagination_checkpointing_enabled,
            defer_typed_materialization=defer_typed_materialization,
            retry_of_run_id=retry_of_run_id,
            pagination_root_run_id=pagination_root_run_id,
            pagination_resume_required=pagination_resume_required,
            provider_directory_endpoint_scope=provider_directory_endpoint_scope,
            require_complete_resources=require_complete_resources,
            restart_expired_current_census_slice=restart_expired_current_census_slice,
            allow_retained_pagination_reset=allow_retained_pagination_reset,
            import_completion=import_completion,
        )
    )


async def process_provider_directory_fhir_data(
    ctx: dict[str, Any],
    task: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run provider-directory discovery, import, and publication."""
    from process.delta_dental_directory_worker import specialized_source_task

    if (specialized := specialized_source_task(sys.modules[__name__], ctx, task)) is not None:
        return await specialized
    return await _run_provider_directory_fhir_data_impl(ctx, task)


process_data = process_provider_directory_fhir_data
process_data.__name__ = "process_data"
main = run_provider_directory_fhir_command
main.__name__ = "main"


# Stable private names retained for callers and monkeypatched contract tests.
_insert_address_overlay_components = partial(overlay_keys.insert_components, sys.modules[__name__])
_assert_no_provider_directory_resource_id_npi_backfill_candidates = _assert_no_resource_npi_candidates
_assert_provider_directory_artifact_resource_projection_batches = _assert_artifact_resource_batches
_assert_provider_directory_artifact_scope_exact_capacity = _assert_artifact_scope_projection
_assert_provider_directory_artifact_scope_observed_capacity = _assert_artifact_scope_usage
_assert_provider_directory_artifact_source_projection_batches = _assert_artifact_source_batches
_assert_provider_directory_profile_capacity_serving_state = _assert_profile_capacity_serving
_assert_provider_directory_profile_delta_stage_content = _assert_profile_delta_stage
_assert_provider_directory_profile_stage_storage_identity = _assert_profile_stage_storage
_execute_provider_directory_profile_affected_npi_insert = _execute_affected_npi_insert
_is_provider_directory_profile_delta_receipt_matching = _is_profile_delta_receipt_matching
_lock_provider_directory_profile_capacity_control_run = _lock_profile_capacity_run
_populate_provider_directory_profile_affected_npi_stage = _populate_affected_npi_stage
_provider_directory_artifact_fence_locked_dataset_ids = _locked_artifact_dataset_ids
_provider_directory_profile_control_wal_plan_input = _profile_control_wal_plan
_provider_directory_profile_cutover_row_lock_count = _profile_cutover_lock_count
_provider_directory_profile_delta_receipt_static_values = _profile_delta_receipt_values
_provider_directory_profile_replay_receipt_owner_run_id = _profile_replay_owner_run_id
_provider_directory_profile_serving_state_from_row = _profile_serving_state_from_row
_provider_directory_profile_source_context_vector_from_json = _profile_context_vector_from_json
_provider_directory_profile_source_context_vector_hash = _profile_context_vector_hash
_provider_directory_profile_source_context_vector_json = _profile_context_vector_json
_provider_directory_profile_source_vector_from_json = _profile_source_vector_from_json

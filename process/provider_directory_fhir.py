# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import base64 as base64
import contextlib
import contextvars
import copy as copy
import csv as csv
import datetime as datetime
import email as email
import hashlib
import hmac as hmac
import inspect as inspect
import io as io
import ipaddress as ipaddress
import json
import logging
import math as math
import os
import re
import shutil as shutil
import sqlite3 as sqlite3
import ssl
import string as string
import sys
import tempfile as tempfile
import time
import urllib as urllib
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from collections.abc import Iterator as Iterator
from collections.abc import Sequence as Sequence
from dataclasses import asdict
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from dataclasses import replace as replace
from functools import partial
from html.parser import HTMLParser as HTMLParser
from pathlib import Path
from typing import Any

import aiohttp
import asyncpg as asyncpg
from cryptography.fernet import Fernet as Fernet
from sqlalchemy import and_ as and_
from sqlalchemy import case as case
from sqlalchemy import func as func
from sqlalchemy import literal as literal
from sqlalchemy import or_ as or_
from sqlalchemy.dialects import postgresql as postgresql
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import SQLAlchemyError as SQLAlchemyError
from sqlalchemy.schema import CreateColumn as CreateColumn
from sqlalchemy.sql.sqltypes import JSON as SQLAlchemyJSON
from yarl import URL

from db.connection import ConnectionProxy as ConnectionProxy
from db.models import ImportRun as ImportRun
from db.models import (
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
from process import provider_directory_christus as christus
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_generic_source_adapters as source_adapters
from process import provider_directory_highmark as highmark
from process import provider_directory_humana as humana
from process import provider_directory_kaiser as kaiser
from process import provider_directory_molina as molina
from process import provider_directory_mvp as mvp
from process import provider_directory_pacificsource as pacificsource
from process import provider_directory_profile as profile_artifact
from process import provider_directory_selecthealth as selecthealth
from process import provider_directory_source_selection as source_selection
from process.control_cancel import ImportCancelledError as ImportCancelledError
from process.control_cancel import raise_if_cancelled as raise_if_cancelled
from process.control_lifecycle import mark_control_run as mark_control_run
from process.control_lifecycle import (
    suppress_control_run_heartbeat_persistence as suppress_control_run_heartbeat_persistence,
)
from process.ext import address_alias_sql as address_alias_sql
from process.ext import address_fast as address_fast
from process.ext.address_canon import resolve_into_archive as resolve_into_archive
from process.ext.address_format import ADDRESS_FORMAT_FUNCTION as ADDRESS_FORMAT_FUNCTION
from process.ext.address_format import ADDRESS_FORMAT_SOURCE as ADDRESS_FORMAT_SOURCE
from process.ext.address_format import ADDRESS_FORMAT_VERSION as ADDRESS_FORMAT_VERSION
from process.ext.utils import ensure_database as ensure_database
from process.ext.utils import is_matching_host as is_matching_host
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
from process.importers.provider_directory.candidate_seeds import (
    _PROFILE_BUCKET_INDEX_IDENTITY_SQL as _PROFILE_BUCKET_INDEX_IDENTITY_SQL,
)
from process.importers.provider_directory.candidate_seeds import (
    PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS as PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS,
)
from process.importers.provider_directory.candidate_seeds import (
    PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS as PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS,
)
from process.importers.provider_directory.candidate_seeds import (
    PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS as PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS,
)
from process.importers.provider_directory.candidate_seeds import (
    _amerihealth_seed_rows_from_catalog_html as _amerihealth_seed_rows_from_catalog_html,
)
from process.importers.provider_directory.candidate_seeds import (
    _AmeriHealthCaritasCatalogParser as _AmeriHealthCaritasCatalogParser,
)
from process.importers.provider_directory.candidate_seeds import (
    _append_unique_metadata_value as _append_unique_metadata_value,
)
from process.importers.provider_directory.candidate_seeds import _base_path as _base_path
from process.importers.provider_directory.candidate_seeds import _bound_upsert_session as _bound_upsert_session
from process.importers.provider_directory.candidate_seeds import (
    _canonical_backfill_resource_sql as _canonical_backfill_resource_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _canonical_compatibility_resource_row as _canonical_compatibility_resource_row,
)
from process.importers.provider_directory.candidate_seeds import (
    _canonical_resource_payload as _canonical_resource_payload,
)
from process.importers.provider_directory.candidate_seeds import _canonical_resource_rows as _canonical_resource_rows
from process.importers.provider_directory.candidate_seeds import (
    _capital_blue_cross_product_seed_rows as _capital_blue_cross_product_seed_rows,
)
from process.importers.provider_directory.candidate_seeds import _clear_resource_rows_seen as _clear_resource_rows_seen
from process.importers.provider_directory.candidate_seeds import _cms_sma_catalog_record as _cms_sma_catalog_record
from process.importers.provider_directory.candidate_seeds import _cms_sma_cell as _cms_sma_cell
from process.importers.provider_directory.candidate_seeds import _cms_sma_column_index as _cms_sma_column_index
from process.importers.provider_directory.candidate_seeds import _cms_sma_columns as _cms_sma_columns
from process.importers.provider_directory.candidate_seeds import _cms_sma_endpoint_groups as _cms_sma_endpoint_groups
from process.importers.provider_directory.candidate_seeds import _cms_sma_group_for as _cms_sma_group_for
from process.importers.provider_directory.candidate_seeds import _cms_sma_header_key as _cms_sma_header_key
from process.importers.provider_directory.candidate_seeds import _cms_sma_row_context as _cms_sma_row_context
from process.importers.provider_directory.candidate_seeds import _cms_sma_seed_rows as _cms_sma_seed_rows
from process.importers.provider_directory.candidate_seeds import (
    _cms_sma_seed_rows_from_csv as _cms_sma_seed_rows_from_csv,
)
from process.importers.provider_directory.candidate_seeds import (
    _cms_sma_selected_api_base as _cms_sma_selected_api_base,
)
from process.importers.provider_directory.candidate_seeds import _CmsSmaColumnIndex as _CmsSmaColumnIndex
from process.importers.provider_directory.candidate_seeds import _CmsSmaRowContext as _CmsSmaRowContext
from process.importers.provider_directory.candidate_seeds import (
    _contra_costa_fallback_seed_rows as _contra_costa_fallback_seed_rows,
)
from process.importers.provider_directory.candidate_seeds import _contra_costa_seed_row as _contra_costa_seed_row
from process.importers.provider_directory.candidate_seeds import (
    _contra_costa_seed_rows_from_html as _contra_costa_seed_rows_from_html,
)
from process.importers.provider_directory.candidate_seeds import _copy_record as _copy_record
from process.importers.provider_directory.candidate_seeds import (
    _copy_stage_changed_where_sql as _copy_stage_changed_where_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _copy_stage_primary_key_join_sql as _copy_stage_primary_key_join_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _copy_upsert_changed_where_sql as _copy_upsert_changed_where_sql,
)
from process.importers.provider_directory.candidate_seeds import _copy_upsert_conflict_sql as _copy_upsert_conflict_sql
from process.importers.provider_directory.candidate_seeds import _copy_upsert_connection as _copy_upsert_connection
from process.importers.provider_directory.candidate_seeds import _copy_upsert_min_rows as _copy_upsert_min_rows
from process.importers.provider_directory.candidate_seeds import _copy_upsert_rows as _copy_upsert_rows
from process.importers.provider_directory.candidate_seeds import _copy_upsert_select_sql as _copy_upsert_select_sql
from process.importers.provider_directory.candidate_seeds import (
    _dataset_payloads_by_resource_id as _dataset_payloads_by_resource_id,
)
from process.importers.provider_directory.candidate_seeds import (
    _dedupe_rows_by_primary_key as _dedupe_rows_by_primary_key,
)
from process.importers.provider_directory.candidate_seeds import _dedupe_source_rows as _dedupe_source_rows
from process.importers.provider_directory.candidate_seeds import _download_retest_results as _download_retest_results
from process.importers.provider_directory.candidate_seeds import _download_seed_db as _download_seed_db
from process.importers.provider_directory.candidate_seeds import (
    _effective_update_expression as _effective_update_expression,
)
from process.importers.provider_directory.candidate_seeds import _effective_update_sql as _effective_update_sql
from process.importers.provider_directory.candidate_seeds import (
    _endpoint_dataset_resource_rows as _endpoint_dataset_resource_rows,
)
from process.importers.provider_directory.candidate_seeds import (
    _endpoint_dataset_statuses_by_id as _endpoint_dataset_statuses_by_id,
)
from process.importers.provider_directory.candidate_seeds import (
    _external_splash_target_url as _external_splash_target_url,
)
from process.importers.provider_directory.candidate_seeds import _extract_urls_from_text as _extract_urls_from_text
from process.importers.provider_directory.candidate_seeds import (
    _has_importable_seed_override as _has_importable_seed_override,
)
from process.importers.provider_directory.candidate_seeds import (
    _has_recoverable_seed_base as _has_recoverable_seed_base,
)
from process.importers.provider_directory.candidate_seeds import (
    _health_partners_plans_seed_rows as _health_partners_plans_seed_rows,
)
from process.importers.provider_directory.candidate_seeds import _HtmlLinkParser as _HtmlLinkParser
from process.importers.provider_directory.candidate_seeds import (
    _import_seen_stage_table_name as _import_seen_stage_table_name,
)
from process.importers.provider_directory.candidate_seeds import (
    _is_cms_sma_base_pair_related as _is_cms_sma_base_pair_related,
)
from process.importers.provider_directory.candidate_seeds import _is_copy_upsert_enabled as _is_copy_upsert_enabled
from process.importers.provider_directory.candidate_seeds import _is_seed_row_query_match as _is_seed_row_query_match
from process.importers.provider_directory.candidate_seeds import _is_seen_stage_enabled as _is_seen_stage_enabled
from process.importers.provider_directory.candidate_seeds import _json_columns as _json_columns
from process.importers.provider_directory.candidate_seeds import (
    _loaded_supplemental_catalog as _loaded_supplemental_catalog,
)
from process.importers.provider_directory.candidate_seeds import (
    _location_address_key_batch_size as _location_address_key_batch_size,
)
from process.importers.provider_directory.candidate_seeds import (
    _location_address_key_update_expression as _location_address_key_update_expression,
)
from process.importers.provider_directory.candidate_seeds import (
    _location_address_key_update_sql as _location_address_key_update_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _location_coordinate_batch_size as _location_coordinate_batch_size,
)
from process.importers.provider_directory.candidate_seeds import (
    _lock_mutable_endpoint_dataset_resource_parents as _lock_mutable_endpoint_dataset_resource_parents,
)
from process.importers.provider_directory.candidate_seeds import _max_rows_per_statement as _max_rows_per_statement
from process.importers.provider_directory.candidate_seeds import (
    _merge_resource_payload_for_contract as _merge_resource_payload_for_contract,
)
from process.importers.provider_directory.candidate_seeds import (
    _merge_skipped_source_row_metadata as _merge_skipped_source_row_metadata,
)
from process.importers.provider_directory.candidate_seeds import (
    _mutable_endpoint_dataset_resource_mutation as _mutable_endpoint_dataset_resource_mutation,
)
from process.importers.provider_directory.candidate_seeds import (
    _normalized_endpoint_dataset_ids as _normalized_endpoint_dataset_ids,
)
from process.importers.provider_directory.candidate_seeds import (
    _ordinary_partition_generation_reset_expression as _ordinary_partition_generation_reset_expression,
)
from process.importers.provider_directory.candidate_seeds import (
    _ordinary_partition_generation_reset_sql as _ordinary_partition_generation_reset_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _pending_policy_generation_reset_expression as _pending_policy_generation_reset_expression,
)
from process.importers.provider_directory.candidate_seeds import (
    _pending_policy_generation_reset_sql as _pending_policy_generation_reset_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _prepare_provider_directory_profile_bucket_index as _prepare_provider_directory_profile_bucket_index,
)
from process.importers.provider_directory.candidate_seeds import (
    _preserved_source_activation_expression as _preserved_source_activation_expression,
)
from process.importers.provider_directory.candidate_seeds import (
    _preserved_source_activation_sql as _preserved_source_activation_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _preserved_source_reviewed_root_policy_expression as _preserved_source_reviewed_root_policy_expression,
)
from process.importers.provider_directory.candidate_seeds import (
    _preserved_source_reviewed_root_policy_sql as _preserved_source_reviewed_root_policy_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _provider_api_base_from_url as _provider_api_base_from_url,
)
from process.importers.provider_directory.candidate_seeds import (
    _provider_directory_base_from_catalog_url as _provider_directory_base_from_catalog_url,
)
from process.importers.provider_directory.candidate_seeds import (
    _provider_directory_base_from_metadata_url as _provider_directory_base_from_metadata_url,
)
from process.importers.provider_directory.candidate_seeds import (
    _provider_directory_blocker_seed_rows as _provider_directory_blocker_seed_rows,
)
from process.importers.provider_directory.candidate_seeds import (
    _provider_directory_profile_bucket_expression as _provider_directory_profile_bucket_expression,
)
from process.importers.provider_directory.candidate_seeds import (
    _provider_directory_profile_bucket_index_sql as _provider_directory_profile_bucket_index_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _provider_directory_profile_bucket_relations as _provider_directory_profile_bucket_relations,
)
from process.importers.provider_directory.candidate_seeds import (
    _provider_directory_profile_temp_bytes as _provider_directory_profile_temp_bytes,
)
from process.importers.provider_directory.candidate_seeds import (
    _read_provider_directory_retest_results as _read_provider_directory_retest_results,
)
from process.importers.provider_directory.candidate_seeds import (
    _read_text_from_path_or_url as _read_text_from_path_or_url,
)
from process.importers.provider_directory.candidate_seeds import (
    _reap_stale_provider_directory_profile_builds as _reap_stale_provider_directory_profile_builds,
)
from process.importers.provider_directory.candidate_seeds import (
    _remote_supplemental_catalogs as _remote_supplemental_catalogs,
)
from process.importers.provider_directory.candidate_seeds import _resolve_retest_results as _resolve_retest_results
from process.importers.provider_directory.candidate_seeds import _resolve_seed_db as _resolve_seed_db
from process.importers.provider_directory.candidate_seeds import (
    _resource_payload_for_contract as _resource_payload_for_contract,
)
from process.importers.provider_directory.candidate_seeds import (
    _resource_type_from_provider_directory_url as _resource_type_from_provider_directory_url,
)
from process.importers.provider_directory.candidate_seeds import (
    _retained_dataset_resource_record as _retained_dataset_resource_record,
)
from process.importers.provider_directory.candidate_seeds import (
    _reviewed_candidate_metadata as _reviewed_candidate_metadata,
)
from process.importers.provider_directory.candidate_seeds import _reviewed_candidate_row as _reviewed_candidate_row
from process.importers.provider_directory.candidate_seeds import (
    _reviewed_provider_directory_candidate_seed_rows as _reviewed_provider_directory_candidate_seed_rows,
)
from process.importers.provider_directory.candidate_seeds import _ReviewedCandidateSeed as _ReviewedCandidateSeed
from process.importers.provider_directory.candidate_seeds import (
    _seed_rows_from_amerihealth_caritas_catalog as _seed_rows_from_amerihealth_caritas_catalog,
)
from process.importers.provider_directory.candidate_seeds import (
    _seed_rows_from_contra_costa_catalog as _seed_rows_from_contra_costa_catalog,
)
from process.importers.provider_directory.candidate_seeds import (
    _seed_rows_from_retest_results as _seed_rows_from_retest_results,
)
from process.importers.provider_directory.candidate_seeds import _seed_rows_from_sqlite as _seed_rows_from_sqlite
from process.importers.provider_directory.candidate_seeds import (
    _seed_rows_from_supplemental_catalogs as _seed_rows_from_supplemental_catalogs,
)
from process.importers.provider_directory.candidate_seeds import _short_error as _short_error
from process.importers.provider_directory.candidate_seeds import (
    _should_preserve_null_location_address_key as _should_preserve_null_location_address_key,
)
from process.importers.provider_directory.candidate_seeds import (
    _source_generation_metadata_without_state_expression as _source_generation_metadata_without_state_expression,
)
from process.importers.provider_directory.candidate_seeds import (
    _source_generation_metadata_without_state_sql as _source_generation_metadata_without_state_sql,
)
from process.importers.provider_directory.candidate_seeds import (
    _source_metadata_update_expression as _source_metadata_update_expression,
)
from process.importers.provider_directory.candidate_seeds import (
    _source_metadata_update_sql as _source_metadata_update_sql,
)
from process.importers.provider_directory.candidate_seeds import _stage_table_name as _stage_table_name
from process.importers.provider_directory.candidate_seeds import _status_row_count as _status_row_count
from process.importers.provider_directory.candidate_seeds import _strip_postgres_nuls as _strip_postgres_nuls
from process.importers.provider_directory.candidate_seeds import (
    _transaction_session_options as _transaction_session_options,
)
from process.importers.provider_directory.candidate_seeds import (
    _upsert_changed_row_predicate as _upsert_changed_row_predicate,
)
from process.importers.provider_directory.candidate_seeds import _upsert_normalized_rows as _upsert_normalized_rows
from process.importers.provider_directory.candidate_seeds import _upsert_rows as _upsert_rows
from process.importers.provider_directory.candidate_seeds import _upsert_rows_values as _upsert_rows_values
from process.importers.provider_directory.candidate_seeds import (
    _validated_acquired_resource_sha256 as _validated_acquired_resource_sha256,
)
from process.importers.provider_directory.candidate_seeds import (
    backfill_provider_directory_canonical_resources as backfill_provider_directory_canonical_resources,
)
from process.importers.provider_directory.candidate_seeds import (
    backfill_provider_directory_location_contacts as backfill_provider_directory_location_contacts,
)
from process.importers.provider_directory.candidate_seeds import (
    materialize_provider_directory_dataset_fhir_resource as materialize_provider_directory_dataset_fhir_resource,
)
from process.importers.provider_directory.candidate_seeds import (
    provider_directory_location_contact_backfill_sql as provider_directory_location_contact_backfill_sql,
)
from process.importers.provider_directory.candidate_seeds.copy_upsert import (
    _require_source_native_connection as _require_source_native_connection,
)
from process.importers.provider_directory.candidate_seeds.copy_upsert import pg_insert as pg_insert
from process.importers.provider_directory.candidate_seeds.resource_rows import compact_v2 as compact_v2
from process.importers.provider_directory.candidate_seeds.resource_rows import (
    subset_payload_sha256 as subset_payload_sha256,
)
from process.importers.provider_directory.candidate_seeds.upsert_expressions import (
    REVIEWED_SUBSET_ACTIVATION_METADATA_KEY as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
)
from process.importers.provider_directory.candidate_seeds.upsert_expressions import (
    REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2 as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
)
from process.importers.provider_directory.candidate_seeds.upsert_expressions import (
    REVIEWED_SUBSET_VERIFIED_STATUS as REVIEWED_SUBSET_VERIFIED_STATUS,
)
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
from process.importers.provider_directory.endpoint_verification import (
    _REVIEWED_PARTITION_GENERATION_METADATA_KEYS as _REVIEWED_PARTITION_GENERATION_METADATA_KEYS,
)
from process.importers.provider_directory.endpoint_verification import (
    _REVIEWED_SUBSET_GENERATION_METADATA_KEYS as _REVIEWED_SUBSET_GENERATION_METADATA_KEYS,
)
from process.importers.provider_directory.endpoint_verification import (
    PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL as PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL,
)
from process.importers.provider_directory.endpoint_verification import (
    PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG as PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG,
)
from process.importers.provider_directory.endpoint_verification import (
    PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL as PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL,
)
from process.importers.provider_directory.endpoint_verification import (
    PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS as PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS,
)
from process.importers.provider_directory.endpoint_verification import (
    PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT as PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT,
)
from process.importers.provider_directory.endpoint_verification import (
    PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL as PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL,
)
from process.importers.provider_directory.endpoint_verification import (
    PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE as PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE,
)
from process.importers.provider_directory.endpoint_verification import (
    PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH as PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH,
)
from process.importers.provider_directory.endpoint_verification import (
    PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES as PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES,
)
from process.importers.provider_directory.endpoint_verification import (
    SOURCE_CATALOG_STALE_TABLE_MODELS as SOURCE_CATALOG_STALE_TABLE_MODELS,
)
from process.importers.provider_directory.endpoint_verification import (
    _accumulated_endpoint_dataset_rows as _accumulated_endpoint_dataset_rows,
)
from process.importers.provider_directory.endpoint_verification import (
    _alohr_graphql_acquisition_contract as _alohr_graphql_acquisition_contract,
)
from process.importers.provider_directory.endpoint_verification import (
    _apply_provider_directory_progress_presentation as _apply_provider_directory_progress_presentation,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_compatible_twin_root_baseline as _assert_compatible_twin_root_baseline,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_empty_endpoint_dataset_orphan as _assert_empty_endpoint_dataset_orphan,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_empty_orphan_candidate_identity as _assert_empty_orphan_candidate_identity,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_matched_twin_root_dataset_proof as _assert_matched_twin_root_dataset_proof,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_no_conflicting_endpoint_candidate as _assert_no_conflicting_endpoint_candidate,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_persisted_reviewed_partition_generations as _assert_persisted_reviewed_partition_generations,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_persisted_reviewed_subset_generations as _assert_persisted_reviewed_subset_generations,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_practitioner_semantic_projection_as_of as _assert_practitioner_semantic_projection_as_of,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_twin_root_resource_hash_contract as _assert_twin_root_resource_hash_contract,
)
from process.importers.provider_directory.endpoint_verification import (
    _attach_provider_directory_endpoint_ids as _attach_provider_directory_endpoint_ids,
)
from process.importers.provider_directory.endpoint_verification import (
    _bulk_export_mode_metrics as _bulk_export_mode_metrics,
)
from process.importers.provider_directory.endpoint_verification import _can_limit_accept_more as _can_limit_accept_more
from process.importers.provider_directory.endpoint_verification import (
    _candidate_hash_metadata as _candidate_hash_metadata,
)
from process.importers.provider_directory.endpoint_verification import (
    _candidate_proof_resource_scope as _candidate_proof_resource_scope,
)
from process.importers.provider_directory.endpoint_verification import (
    _candidate_with_locked_twin_root_admission as _candidate_with_locked_twin_root_admission,
)
from process.importers.provider_directory.endpoint_verification import (
    _checkpoint_candidate_dataset_id as _checkpoint_candidate_dataset_id,
)
from process.importers.provider_directory.endpoint_verification import (
    _checkpoint_candidate_dataset_sql as _checkpoint_candidate_dataset_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _compatibility_storage_source as _compatibility_storage_source,
)
from process.importers.provider_directory.endpoint_verification import (
    _compatible_twin_root_baseline as _compatible_twin_root_baseline,
)
from process.importers.provider_directory.endpoint_verification import (
    _configured_catalog_protected_source_ids as _configured_catalog_protected_source_ids,
)
from process.importers.provider_directory.endpoint_verification import (
    _current_endpoint_dataset_id as _current_endpoint_dataset_id,
)
from process.importers.provider_directory.endpoint_verification import (
    _dataset_proof_resource_scope as _dataset_proof_resource_scope,
)
from process.importers.provider_directory.endpoint_verification import (
    _dataset_resource_hash_contract as _dataset_resource_hash_contract,
)
from process.importers.provider_directory.endpoint_verification import (
    _dataset_semantic_projection_as_of as _dataset_semantic_projection_as_of,
)
from process.importers.provider_directory.endpoint_verification import (
    _delete_source_catalog_rows_except as _delete_source_catalog_rows_except,
)
from process.importers.provider_directory.endpoint_verification import (
    _delete_stale_provider_directory_source_catalog as _delete_stale_provider_directory_source_catalog,
)
from process.importers.provider_directory.endpoint_verification import (
    _delete_stale_resource_rows as _delete_stale_resource_rows,
)
from process.importers.provider_directory.endpoint_verification import (
    _delete_stale_rows_with_seen_table as _delete_stale_rows_with_seen_table,
)
from process.importers.provider_directory.endpoint_verification import (
    _discard_pagination_guard_connection as _discard_pagination_guard_connection,
)
from process.importers.provider_directory.endpoint_verification import (
    _effective_resource_scan_concurrency as _effective_resource_scan_concurrency,
)
from process.importers.provider_directory.endpoint_verification import (
    _empty_orphan_expected_metadata as _empty_orphan_expected_metadata,
)
from process.importers.provider_directory.endpoint_verification import _empty_resource_stats as _empty_resource_stats
from process.importers.provider_directory.endpoint_verification import (
    _empty_subset_resource_stats as _empty_subset_resource_stats,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_batch_identity as _endpoint_dataset_batch_identity,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_candidate_id as _endpoint_dataset_candidate_id,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_candidate_metadata as _endpoint_dataset_candidate_metadata,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_candidate_upsert_sql as _endpoint_dataset_candidate_upsert_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_parent_metadata as _endpoint_dataset_parent_metadata,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_parent_proof_resource_scope as _endpoint_dataset_parent_proof_resource_scope,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_parent_selected_resources as _endpoint_dataset_parent_selected_resources,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_state as _endpoint_dataset_state,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_write_scope as _endpoint_dataset_write_scope,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_verification_baseline_count_sql as _endpoint_verification_baseline_count_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _EndpointDatasetBatchIdentity as _EndpointDatasetBatchIdentity,
)
from process.importers.provider_directory.endpoint_verification import (
    _ensure_endpoint_dataset_candidate as _ensure_endpoint_dataset_candidate,
)
from process.importers.provider_directory.endpoint_verification import _env_int as _env_int
from process.importers.provider_directory.endpoint_verification import (
    _group_resource_import_sources as _group_resource_import_sources,
)
from process.importers.provider_directory.endpoint_verification import (
    _has_bound_resource_scan_checkpoint as _has_bound_resource_scan_checkpoint,
)
from process.importers.provider_directory.endpoint_verification import (
    _has_empty_locked_candidate as _has_empty_locked_candidate,
)
from process.importers.provider_directory.endpoint_verification import (
    _has_parallel_resource_transport as _has_parallel_resource_transport,
)
from process.importers.provider_directory.endpoint_verification import (
    _incoming_semantic_dataset_rows_by_id as _incoming_semantic_dataset_rows_by_id,
)
from process.importers.provider_directory.endpoint_verification import _int_or_default as _int_or_default
from process.importers.provider_directory.endpoint_verification import (
    _is_admitted_profile_progress_written as _is_admitted_profile_progress_written,
)
from process.importers.provider_directory.endpoint_verification import _is_bool_or_default as _is_bool_or_default
from process.importers.provider_directory.endpoint_verification import (
    _is_embedded_twin_hash_contract_exact as _is_embedded_twin_hash_contract_exact,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_finalized_semantic_outcome_exact as _is_finalized_semantic_outcome_exact,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_finalized_semantic_twin_proof_exact as _is_finalized_semantic_twin_proof_exact,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_finalized_subset_content_exact as _is_finalized_subset_content_exact,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_nonnegative_resource_count as _is_nonnegative_resource_count,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_nonnegative_resource_count_map as _is_nonnegative_resource_count_map,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_ordinary_endpoint_candidate as _is_ordinary_endpoint_candidate,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_pagination_checkpoint_mode_enabled as _is_pagination_checkpoint_mode_enabled,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_private_candidate_blocking as _is_private_candidate_blocking,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_profile_progress_phase_admitted as _is_profile_progress_phase_admitted,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_publish_corroboration_enabled as _is_publish_corroboration_enabled,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_resource_fetch_complete_for_publish as _is_resource_fetch_complete_for_publish,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_reviewed_partition_generation_exact as _is_reviewed_partition_generation_exact,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_reviewed_subset_generation_exact as _is_reviewed_subset_generation_exact,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_source_catalog_stale_cleanup_enabled as _is_source_catalog_stale_cleanup_enabled,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_twin_root_proof_hash_exact as _is_twin_root_proof_hash_exact,
)
from process.importers.provider_directory.endpoint_verification import (
    _is_twin_root_proof_lineage_exact as _is_twin_root_proof_lineage_exact,
)
from process.importers.provider_directory.endpoint_verification import _json_text_list as _json_text_list
from process.importers.provider_directory.endpoint_verification import (
    _linked_resource_flush_rows as _linked_resource_flush_rows,
)
from process.importers.provider_directory.endpoint_verification import (
    _lock_endpoint_dataset_candidate_admission as _lock_endpoint_dataset_candidate_admission,
)
from process.importers.provider_directory.endpoint_verification import (
    _lock_endpoint_dataset_resource_family as _lock_endpoint_dataset_resource_family,
)
from process.importers.provider_directory.endpoint_verification import (
    _locked_endpoint_verification_filter_sql as _locked_endpoint_verification_filter_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _locked_endpoint_verification_state as _locked_endpoint_verification_state,
)
from process.importers.provider_directory.endpoint_verification import (
    _locked_endpoint_verification_state_sql as _locked_endpoint_verification_state_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _locked_private_verification_state as _locked_private_verification_state,
)
from process.importers.provider_directory.endpoint_verification import (
    _mark_provider_directory_progress as _mark_provider_directory_progress,
)
from process.importers.provider_directory.endpoint_verification import (
    _merged_semantic_dataset_payload as _merged_semantic_dataset_payload,
)
from process.importers.provider_directory.endpoint_verification import (
    _open_pagination_checkpoint_guard_connection as _open_pagination_checkpoint_guard_connection,
)
from process.importers.provider_directory.endpoint_verification import (
    _pagination_checkpoint_connection_guard as _pagination_checkpoint_connection_guard,
)
from process.importers.provider_directory.endpoint_verification import (
    _pagination_checkpoint_context as _pagination_checkpoint_context,
)
from process.importers.provider_directory.endpoint_verification import (
    _pagination_checkpoint_root_run_id as _pagination_checkpoint_root_run_id,
)
from process.importers.provider_directory.endpoint_verification import (
    _pagination_checkpoint_row_mapping as _pagination_checkpoint_row_mapping,
)
from process.importers.provider_directory.endpoint_verification import (
    _pagination_checkpoint_scope_identity as _pagination_checkpoint_scope_identity,
)
from process.importers.provider_directory.endpoint_verification import (
    _pagination_checkpoint_strategy_version as _pagination_checkpoint_strategy_version,
)
from process.importers.provider_directory.endpoint_verification import (
    _pagination_checkpoint_worker_guard as _pagination_checkpoint_worker_guard,
)
from process.importers.provider_directory.endpoint_verification import _pagination_url_hash as _pagination_url_hash
from process.importers.provider_directory.endpoint_verification import (
    _partition_fetch_concurrency as _partition_fetch_concurrency,
)
from process.importers.provider_directory.endpoint_verification import (
    _partition_window_concurrency as _partition_window_concurrency,
)
from process.importers.provider_directory.endpoint_verification import (
    _persist_compatible_resource_rows as _persist_compatible_resource_rows,
)
from process.importers.provider_directory.endpoint_verification import (
    _persist_endpoint_dataset_rows as _persist_endpoint_dataset_rows,
)
from process.importers.provider_directory.endpoint_verification import (
    _persist_provider_directory_progress as _persist_provider_directory_progress,
)
from process.importers.provider_directory.endpoint_verification import (
    _prepared_resource_write_rows as _prepared_resource_write_rows,
)
from process.importers.provider_directory.endpoint_verification import (
    _private_verification_state_sql as _private_verification_state_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _profile_progress_payload as _profile_progress_payload,
)
from process.importers.provider_directory.endpoint_verification import (
    _provider_directory_api_endpoint_row as _provider_directory_api_endpoint_row,
)
from process.importers.provider_directory.endpoint_verification import (
    _provider_directory_endpoint_metadata as _provider_directory_endpoint_metadata,
)
from process.importers.provider_directory.endpoint_verification import (
    _provider_directory_import_progress_pct as _provider_directory_import_progress_pct,
)
from process.importers.provider_directory.endpoint_verification import (
    _provider_directory_import_progress_scope as _provider_directory_import_progress_scope,
)
from process.importers.provider_directory.endpoint_verification import (
    _provider_directory_progress_details as _provider_directory_progress_details,
)
from process.importers.provider_directory.endpoint_verification import (
    _provider_directory_publish_artifact_targets as _provider_directory_publish_artifact_targets,
)
from process.importers.provider_directory.endpoint_verification import (
    _provider_directory_publish_target_skipped as _provider_directory_publish_target_skipped,
)
from process.importers.provider_directory.endpoint_verification import (
    _record_bulk_export_fetch_stats as _record_bulk_export_fetch_stats,
)
from process.importers.provider_directory.endpoint_verification import (
    _record_caresource_opaque_cursor_stats as _record_caresource_opaque_cursor_stats,
)
from process.importers.provider_directory.endpoint_verification import (
    _record_current_version_census_stats as _record_current_version_census_stats,
)
from process.importers.provider_directory.endpoint_verification import (
    _record_last_updated_partition_stats as _record_last_updated_partition_stats,
)
from process.importers.provider_directory.endpoint_verification import (
    _record_page_prefetch_stats as _record_page_prefetch_stats,
)
from process.importers.provider_directory.endpoint_verification import (
    _record_pagination_cooldown_stats as _record_pagination_cooldown_stats,
)
from process.importers.provider_directory.endpoint_verification import (
    _record_resource_completion as _record_resource_completion,
)
from process.importers.provider_directory.endpoint_verification import (
    _record_resource_fetch_stats as _record_resource_fetch_stats,
)
from process.importers.provider_directory.endpoint_verification import (
    _reserve_profile_progress as _reserve_profile_progress,
)
from process.importers.provider_directory.endpoint_verification import (
    _reset_new_endpoint_candidate as _reset_new_endpoint_candidate,
)
from process.importers.provider_directory.endpoint_verification import (
    _resolve_protected_catalog_source_ids as _resolve_protected_catalog_source_ids,
)
from process.importers.provider_directory.endpoint_verification import (
    _resolved_resource_write_identity as _resolved_resource_write_identity,
)
from process.importers.provider_directory.endpoint_verification import (
    _resource_endpoint_signature as _resource_endpoint_signature,
)
from process.importers.provider_directory.endpoint_verification import (
    _resource_fetch_completeness_diagnostics as _resource_fetch_completeness_diagnostics,
)
from process.importers.provider_directory.endpoint_verification import (
    _resource_fetch_diagnostic as _resource_fetch_diagnostic,
)
from process.importers.provider_directory.endpoint_verification import (
    _resource_fetch_metric_total as _resource_fetch_metric_total,
)
from process.importers.provider_directory.endpoint_verification import (
    _resource_fetch_timing_diagnostic as _resource_fetch_timing_diagnostic,
)
from process.importers.provider_directory.endpoint_verification import (
    _resource_hash_contract_proof_scope as _resource_hash_contract_proof_scope,
)
from process.importers.provider_directory.endpoint_verification import (
    _resource_import_group_key as _resource_import_group_key,
)
from process.importers.provider_directory.endpoint_verification import (
    _resource_rows_with_location_contacts as _resource_rows_with_location_contacts,
)
from process.importers.provider_directory.endpoint_verification import _ResourceWriteIdentity as _ResourceWriteIdentity
from process.importers.provider_directory.endpoint_verification import (
    _retired_partition_candidate_nonblocking_sql as _retired_partition_candidate_nonblocking_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _retired_partition_predecessor_sql as _retired_partition_predecessor_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _retired_partition_source_contract_sql as _retired_partition_source_contract_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _retired_partition_source_profile_sql as _retired_partition_source_profile_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _safe_source_fetch_diagnostic as _safe_source_fetch_diagnostic,
)
from process.importers.provider_directory.endpoint_verification import (
    _sanitized_server_issued_subset_execution_proof as _sanitized_server_issued_subset_execution_proof,
)
from process.importers.provider_directory.endpoint_verification import (
    _scoped_partition_source_record as _scoped_partition_source_record,
)
from process.importers.provider_directory.endpoint_verification import _selected_resources as _selected_resources
from process.importers.provider_directory.endpoint_verification import (
    _selection_with_semantic_projection_as_of as _selection_with_semantic_projection_as_of,
)
from process.importers.provider_directory.endpoint_verification import (
    _server_issued_subset_coverage as _server_issued_subset_coverage,
)
from process.importers.provider_directory.endpoint_verification import (
    _server_issued_subset_internal_replay_evidence as _server_issued_subset_internal_replay_evidence,
)
from process.importers.provider_directory.endpoint_verification import (
    _source_resource_fetch_order as _source_resource_fetch_order,
)
from process.importers.provider_directory.endpoint_verification import (
    _source_resource_scan_concurrency as _source_resource_scan_concurrency,
)
from process.importers.provider_directory.endpoint_verification import (
    _terminal_twin_successor_filter_sql as _terminal_twin_successor_filter_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _twin_root_baseline_proof as _twin_root_baseline_proof,
)
from process.importers.provider_directory.endpoint_verification import (
    _twin_root_dataset_proof as _twin_root_dataset_proof,
)
from process.importers.provider_directory.endpoint_verification import (
    _twin_root_dataset_proof_state as _twin_root_dataset_proof_state,
)
from process.importers.provider_directory.endpoint_verification import (
    _TwinRootDatasetProofState as _TwinRootDatasetProofState,
)
from process.importers.provider_directory.endpoint_verification import (
    _update_source_resource_import_metadata as _update_source_resource_import_metadata,
)
from process.importers.provider_directory.endpoint_verification import (
    _upsert_deferred_resource_rows as _upsert_deferred_resource_rows,
)
from process.importers.provider_directory.endpoint_verification import (
    _upsert_endpoint_dataset_candidate as _upsert_endpoint_dataset_candidate,
)
from process.importers.provider_directory.endpoint_verification import (
    _upsert_provider_directory_source_rows as _upsert_provider_directory_source_rows,
)
from process.importers.provider_directory.endpoint_verification import _upsert_resource_rows as _upsert_resource_rows
from process.importers.provider_directory.endpoint_verification import (
    _validate_current_version_census_lineage as _validate_current_version_census_lineage,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_finalized_content_proof as _validate_finalized_content_proof,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_finalized_subset_completion_pair as _validate_finalized_subset_completion_pair,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_provider_directory_endpoint_scope as _validate_provider_directory_endpoint_scope,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_subset_coverage_totals as _validate_subset_coverage_totals,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_subset_dataset_coverage as _validate_subset_dataset_coverage,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_subset_resource_continuation as _validate_subset_resource_continuation,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_subset_resource_coverage as _validate_subset_resource_coverage,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_subset_resource_geometry as _validate_subset_resource_geometry,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_subset_unresolved_coverage as _validate_subset_unresolved_coverage,
)
from process.importers.provider_directory.endpoint_verification import (
    _validated_endpoint_candidate_blocks_admission_sql as _validated_endpoint_candidate_blocks_admission_sql,
)
from process.importers.provider_directory.endpoint_verification import (
    _validated_endpoint_dataset_resource_scope as _validated_endpoint_dataset_resource_scope,
)
from process.importers.provider_directory.endpoint_verification import (
    _validated_finalized_stored_proof as _validated_finalized_stored_proof,
)
from process.importers.provider_directory.endpoint_verification import (
    _validated_parent_subset_completion_pair as _validated_parent_subset_completion_pair,
)
from process.importers.provider_directory.endpoint_verification import (
    _validated_persisted_subset_completion_pair as _validated_persisted_subset_completion_pair,
)
from process.importers.provider_directory.endpoint_verification import (
    _validated_semantic_dataset_payload as _validated_semantic_dataset_payload,
)
from process.importers.provider_directory.endpoint_verification import (
    _validated_subset_coverage_root as _validated_subset_coverage_root,
)
from process.importers.provider_directory.endpoint_verification import (
    is_provider_directory_publish_target_enabled as is_provider_directory_publish_target_enabled,
)
from process.importers.provider_directory.endpoint_verification.catalog_cleanup import (
    _validated_resource_scan_concurrency as _validated_resource_scan_concurrency,
)
from process.importers.provider_directory.endpoint_verification.catalog_cleanup import bulk_parallel as bulk_parallel
from process.importers.provider_directory.endpoint_verification.checkpoint_scope import (
    bcbs_minnesota as bcbs_minnesota,
)
from process.importers.provider_directory.endpoint_verification.checkpoint_scope import (
    profile_scope_copy as profile_scope_copy,
)
from process.importers.provider_directory.endpoint_verification.progress import rest_retry as rest_retry
from process.importers.provider_directory.endpoint_verification.resource_stats import (
    timestamp_recovery as timestamp_recovery,
)
from process.importers.provider_directory.endpoint_verification.source_grouping import (
    incremental_baseline as incremental_baseline,
)
from process.importers.provider_directory.endpoint_verification.subset_proofs import (
    subset_canonical_sha256 as subset_canonical_sha256,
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
from process.importers.provider_directory.ingestion.group_import import uhc_scan as uhc_scan
from process.importers.provider_directory.ingestion.resource_import import (
    import_completion_policy as import_completion_policy,
)
from process.importers.provider_directory.ingestion.resource_import import (
    incremental_probe as incremental_probe,
)
from process.importers.provider_directory.normalization import FHIR_SENSITIVE_PATH_KEYS as FHIR_SENSITIVE_PATH_KEYS
from process.importers.provider_directory.normalization import (
    FHIR_URL_IDENTITY_INPUT_MAX_LENGTH as FHIR_URL_IDENTITY_INPUT_MAX_LENGTH,
)
from process.importers.provider_directory.normalization import (
    FHIR_URL_IDENTITY_MAX_LENGTH as FHIR_URL_IDENTITY_MAX_LENGTH,
)
from process.importers.provider_directory.normalization import _address as _address
from process.importers.provider_directory.normalization import _administrative_gender as _administrative_gender
from process.importers.provider_directory.normalization import (
    _aetna_provider_directory_data_seed_rows as _aetna_provider_directory_data_seed_rows,
)
from process.importers.provider_directory.normalization import (
    _aetna_provider_directory_override as _aetna_provider_directory_override,
)
from process.importers.provider_directory.normalization import _alohr_address_items as _alohr_address_items
from process.importers.provider_directory.normalization import _alohr_location_resource as _alohr_location_resource
from process.importers.provider_directory.normalization import _alohr_npi as _alohr_npi
from process.importers.provider_directory.normalization import (
    _alohr_practitioner_resource as _alohr_practitioner_resource,
)
from process.importers.provider_directory.normalization import (
    _alohr_provider_directory_override as _alohr_provider_directory_override,
)
from process.importers.provider_directory.normalization import (
    _alohr_provider_role_resource as _alohr_provider_role_resource,
)
from process.importers.provider_directory.normalization import _alohr_resource_id as _alohr_resource_id
from process.importers.provider_directory.normalization import (
    _alohr_reviewed_boolean_extensions as _alohr_reviewed_boolean_extensions,
)
from process.importers.provider_directory.normalization import _alohr_specialty_codings as _alohr_specialty_codings
from process.importers.provider_directory.normalization import _alohr_telecom as _alohr_telecom
from process.importers.provider_directory.normalization import (
    _amerihealth_caritas_api_plan_code as _amerihealth_caritas_api_plan_code,
)
from process.importers.provider_directory.normalization import (
    _amerihealth_caritas_override_metadata as _amerihealth_caritas_override_metadata,
)
from process.importers.provider_directory.normalization import (
    _amerihealth_caritas_plan_code as _amerihealth_caritas_plan_code,
)
from process.importers.provider_directory.normalization import (
    _amerihealth_caritas_provider_directory_base as _amerihealth_caritas_provider_directory_base,
)
from process.importers.provider_directory.normalization import (
    _amerihealth_caritas_provider_directory_override as _amerihealth_caritas_provider_directory_override,
)
from process.importers.provider_directory.normalization import _api_key_header as _api_key_header
from process.importers.provider_directory.normalization import (
    _append_alohr_organization_rows as _append_alohr_organization_rows,
)
from process.importers.provider_directory.normalization import (
    _append_alohr_parsed_resource as _append_alohr_parsed_resource,
)
from process.importers.provider_directory.normalization import (
    _append_alohr_provider_rows as _append_alohr_provider_rows,
)
from process.importers.provider_directory.normalization import _append_unique as _append_unique
from process.importers.provider_directory.normalization import (
    _attach_location_contact_fields as _attach_location_contact_fields,
)
from process.importers.provider_directory.normalization import _bool_from_seed as _bool_from_seed
from process.importers.provider_directory.normalization import _candidate_base_urls as _candidate_base_urls
from process.importers.provider_directory.normalization import _candidate_metadata_urls as _candidate_metadata_urls
from process.importers.provider_directory.normalization import _canonical_base as _canonical_base
from process.importers.provider_directory.normalization import (
    _capability_resource_support as _capability_resource_support,
)
from process.importers.provider_directory.normalization import (
    _caresource_provider_directory_override as _caresource_provider_directory_override,
)
from process.importers.provider_directory.normalization import (
    _centene_provider_directory_override as _centene_provider_directory_override,
)
from process.importers.provider_directory.normalization import (
    _cigna_provider_directory_override as _cigna_provider_directory_override,
)
from process.importers.provider_directory.normalization import _clean_text as _clean_text
from process.importers.provider_directory.normalization import _codings as _codings
from process.importers.provider_directory.normalization import (
    _credential_api_base_candidates as _credential_api_base_candidates,
)
from process.importers.provider_directory.normalization import (
    _credential_request_options_for_source as _credential_request_options_for_source,
)
from process.importers.provider_directory.normalization import (
    _credential_spec_for_source as _credential_spec_for_source,
)
from process.importers.provider_directory.normalization import _derived_age as _derived_age
from process.importers.provider_directory.normalization import _derived_years_of_practice as _derived_years_of_practice
from process.importers.provider_directory.normalization import (
    _el_dorado_provider_directory_metadata as _el_dorado_provider_directory_metadata,
)
from process.importers.provider_directory.normalization import (
    _el_dorado_provider_directory_override as _el_dorado_provider_directory_override,
)
from process.importers.provider_directory.normalization import (
    _expected_nonempty_resource_types as _expected_nonempty_resource_types,
)
from process.importers.provider_directory.normalization import _extension_references as _extension_references
from process.importers.provider_directory.normalization import _extension_url as _extension_url
from process.importers.provider_directory.normalization import (
    _fail_closed_on_unexpected_empty_resource as _fail_closed_on_unexpected_empty_resource,
)
from process.importers.provider_directory.normalization import _fax as _fax
from process.importers.provider_directory.normalization import (
    _fetch_oauth2_client_token_sync as _fetch_oauth2_client_token_sync,
)
from process.importers.provider_directory.normalization import _fhir_acquisition_fields as _fhir_acquisition_fields
from process.importers.provider_directory.normalization import _fhir_resource_base_fields as _fhir_resource_base_fields
from process.importers.provider_directory.normalization import _first_reference as _first_reference
from process.importers.provider_directory.normalization import _format_coordinate as _format_coordinate
from process.importers.provider_directory.normalization import _full_fhir_date as _full_fhir_date
from process.importers.provider_directory.normalization import (
    _hap_provider_directory_override as _hap_provider_directory_override,
)
from process.importers.provider_directory.normalization import _has_exact_url_host as _has_exact_url_host
from process.importers.provider_directory.normalization import (
    _has_missing_location_contact_fields as _has_missing_location_contact_fields,
)
from process.importers.provider_directory.normalization import (
    _has_source_declared_credentialed_access as _has_source_declared_credentialed_access,
)
from process.importers.provider_directory.normalization import (
    _humana_provider_directory_override as _humana_provider_directory_override,
)
from process.importers.provider_directory.normalization import (
    _iehp_provider_directory_override as _iehp_provider_directory_override,
)
from process.importers.provider_directory.normalization import (
    _initial_resource_import_source_decision as _initial_resource_import_source_decision,
)
from process.importers.provider_directory.normalization import (
    _insurance_plan_network_references as _insurance_plan_network_references,
)
from process.importers.provider_directory.normalization import (
    _is_amerihealth_caritas_provider_api_base as _is_amerihealth_caritas_provider_api_base,
)
from process.importers.provider_directory.normalization import (
    _is_credential_allowed_for_url as _is_credential_allowed_for_url,
)
from process.importers.provider_directory.normalization import _is_manual_only_source as _is_manual_only_source
from process.importers.provider_directory.normalization import _is_placeholder_url as _is_placeholder_url
from process.importers.provider_directory.normalization import (
    _is_plausible_us_coordinate_pair as _is_plausible_us_coordinate_pair,
)
from process.importers.provider_directory.normalization import _is_url_within_api_base as _is_url_within_api_base
from process.importers.provider_directory.normalization import _is_usable_coordinate_pair as _is_usable_coordinate_pair
from process.importers.provider_directory.normalization import _json_object as _json_object
from process.importers.provider_directory.normalization import _load_credentials_config as _load_credentials_config
from process.importers.provider_directory.normalization import _location_contact_fields as _location_contact_fields
from process.importers.provider_directory.normalization import (
    _maine_provider_directory_override as _maine_provider_directory_override,
)
from process.importers.provider_directory.normalization import _mapping as _mapping
from process.importers.provider_directory.normalization import _merge_credential_spec as _merge_credential_spec
from process.importers.provider_directory.normalization import (
    _michigan_provider_directory_override as _michigan_provider_directory_override,
)
from process.importers.provider_directory.normalization import (
    _molina_provider_directory_override as _molina_provider_directory_override,
)
from process.importers.provider_directory.normalization import _name as _name
from process.importers.provider_directory.normalization import (
    _needs_source_group_twin_root_verification as _needs_source_group_twin_root_verification,
)
from process.importers.provider_directory.normalization import _network_references as _network_references
from process.importers.provider_directory.normalization import _normalize_country_code as _normalize_country_code
from process.importers.provider_directory.normalization import _normalize_credential_key as _normalize_credential_key
from process.importers.provider_directory.normalization import _normalize_fhir_position as _normalize_fhir_position
from process.importers.provider_directory.normalization import (
    _normalize_identifier_record as _normalize_identifier_record,
)
from process.importers.provider_directory.normalization import _normalize_import_id as _normalize_import_id
from process.importers.provider_directory.normalization import (
    _normalize_source_seed_base as _normalize_source_seed_base,
)
from process.importers.provider_directory.normalization import _normalize_state_code as _normalize_state_code
from process.importers.provider_directory.normalization import _normalize_state_name as _normalize_state_name
from process.importers.provider_directory.normalization import _normalized_communications as _normalized_communications
from process.importers.provider_directory.normalization import _normalized_fhir_addresses as _normalized_fhir_addresses
from process.importers.provider_directory.normalization import _normalized_human_names as _normalized_human_names
from process.importers.provider_directory.normalization import _normalized_identifiers as _normalized_identifiers
from process.importers.provider_directory.normalization import (
    _normalized_insurance_plan_backbones as _normalized_insurance_plan_backbones,
)
from process.importers.provider_directory.normalization import (
    _normalized_insurance_plan_benefits as _normalized_insurance_plan_benefits,
)
from process.importers.provider_directory.normalization import (
    _normalized_insurance_plan_coverage as _normalized_insurance_plan_coverage,
)
from process.importers.provider_directory.normalization import (
    _normalized_network_reference as _normalized_network_reference,
)
from process.importers.provider_directory.normalization import (
    _normalized_organization_contacts as _normalized_organization_contacts,
)
from process.importers.provider_directory.normalization import _normalized_photo_metadata as _normalized_photo_metadata
from process.importers.provider_directory.normalization import _normalized_qualifications as _normalized_qualifications
from process.importers.provider_directory.normalization import _normalized_quantity as _normalized_quantity
from process.importers.provider_directory.normalization import (
    _normalized_service_eligibility as _normalized_service_eligibility,
)
from process.importers.provider_directory.normalization import _now as _now
from process.importers.provider_directory.normalization import _npi as _npi
from process.importers.provider_directory.normalization import _oauth2_cache_key as _oauth2_cache_key
from process.importers.provider_directory.normalization import _oauth2_spec as _oauth2_spec
from process.importers.provider_directory.normalization import _oauth2_token_request as _oauth2_token_request
from process.importers.provider_directory.normalization import (
    _organization_reference_identity as _organization_reference_identity,
)
from process.importers.provider_directory.normalization import _parent_base_url as _parent_base_url
from process.importers.provider_directory.normalization import _parse_coordinate_number as _parse_coordinate_number
from process.importers.provider_directory.normalization import _parse_endpoint_resource as _parse_endpoint_resource
from process.importers.provider_directory.normalization import (
    _parse_healthcare_service_resource as _parse_healthcare_service_resource,
)
from process.importers.provider_directory.normalization import (
    _parse_insurance_plan_resource as _parse_insurance_plan_resource,
)
from process.importers.provider_directory.normalization import _parse_location_resource as _parse_location_resource
from process.importers.provider_directory.normalization import (
    _parse_organization_affiliation_resource as _parse_organization_affiliation_resource,
)
from process.importers.provider_directory.normalization import (
    _parse_organization_resource as _parse_organization_resource,
)
from process.importers.provider_directory.normalization import (
    _parse_practitioner_resource as _parse_practitioner_resource,
)
from process.importers.provider_directory.normalization import (
    _parse_practitioner_role_resource as _parse_practitioner_role_resource,
)
from process.importers.provider_directory.normalization import _payer_alias_key as _payer_alias_key
from process.importers.provider_directory.normalization import _period as _period
from process.importers.provider_directory.normalization import _phone as _phone
from process.importers.provider_directory.normalization import (
    _plan_net_accepting_patient_entry as _plan_net_accepting_patient_entry,
)
from process.importers.provider_directory.normalization import (
    _plan_net_accepting_patients as _plan_net_accepting_patients,
)
from process.importers.provider_directory.normalization import (
    _practitioner_derived_profile_fields as _practitioner_derived_profile_fields,
)
from process.importers.provider_directory.normalization import (
    _practitioner_role_completeness_fields as _practitioner_role_completeness_fields,
)
from process.importers.provider_directory.normalization import _profile_text as _profile_text
from process.importers.provider_directory.normalization import (
    _rebased_derived_endpoint_fields as _rebased_derived_endpoint_fields,
)
from process.importers.provider_directory.normalization import _references as _references
from process.importers.provider_directory.normalization import (
    _requested_source_import_empty_error as _requested_source_import_empty_error,
)
from process.importers.provider_directory.normalization import _resolve_secret_text as _resolve_secret_text
from process.importers.provider_directory.normalization import _resource_id as _resource_id
from process.importers.provider_directory.normalization import (
    _resource_import_source_decision as _resource_import_source_decision,
)
from process.importers.provider_directory.normalization import _resource_npi as _resource_npi
from process.importers.provider_directory.normalization import (
    _resource_or_metadata_parent_base as _resource_or_metadata_parent_base,
)
from process.importers.provider_directory.normalization import (
    _reviewed_boolean_extension as _reviewed_boolean_extension,
)
from process.importers.provider_directory.normalization import (
    _reviewed_source_profile_key as _reviewed_source_profile_key,
)
from process.importers.provider_directory.normalization import _reviewed_telehealth as _reviewed_telehealth
from process.importers.provider_directory.normalization import _ReviewedProfileKey as _ReviewedProfileKey
from process.importers.provider_directory.normalization import _safe_profile_photo_url as _safe_profile_photo_url
from process.importers.provider_directory.normalization import _sanitized_fhir_meta as _sanitized_fhir_meta
from process.importers.provider_directory.normalization import (
    _sanitized_fhir_meta_codings as _sanitized_fhir_meta_codings,
)
from process.importers.provider_directory.normalization import (
    _sanitized_fhir_url_identity as _sanitized_fhir_url_identity,
)
from process.importers.provider_directory.normalization import _sanitized_fhir_url_path as _sanitized_fhir_url_path
from process.importers.provider_directory.normalization import (
    _scan_provider_directory_override as _scan_provider_directory_override,
)
from process.importers.provider_directory.normalization import (
    _select_resource_import_sources as _select_resource_import_sources,
)
from process.importers.provider_directory.normalization import (
    _source_group_reviewed_root_policy_profile as _source_group_reviewed_root_policy_profile,
)
from process.importers.provider_directory.normalization import (
    _source_group_twin_root_verification_profile as _source_group_twin_root_verification_profile,
)
from process.importers.provider_directory.normalization import _source_hosts as _source_hosts
from process.importers.provider_directory.normalization import _source_metadata as _source_metadata
from process.importers.provider_directory.normalization import (
    _source_override_endpoint_fields as _source_override_endpoint_fields,
)
from process.importers.provider_directory.normalization import _source_row_from_seed as _source_row_from_seed
from process.importers.provider_directory.normalization import (
    _source_rows_allowed_for_probe as _source_rows_allowed_for_probe,
)
from process.importers.provider_directory.normalization import _source_seed_direct_fields as _source_seed_direct_fields
from process.importers.provider_directory.normalization import (
    _source_seed_endpoint_fields as _source_seed_endpoint_fields,
)
from process.importers.provider_directory.normalization import _source_seed_metadata as _source_seed_metadata
from process.importers.provider_directory.normalization import _source_seed_override as _source_seed_override
from process.importers.provider_directory.normalization import (
    _source_seed_override_fields as _source_seed_override_fields,
)
from process.importers.provider_directory.normalization import _stable_source_id as _stable_source_id
from process.importers.provider_directory.normalization import (
    _state_public_provider_directory_override as _state_public_provider_directory_override,
)
from process.importers.provider_directory.normalization import _string_list as _string_list
from process.importers.provider_directory.normalization import _telecom as _telecom
from process.importers.provider_directory.normalization import (
    _uhc_provider_directory_override as _uhc_provider_directory_override,
)
from process.importers.provider_directory.normalization import (
    _uhc_provider_directory_override_metadata as _uhc_provider_directory_override_metadata,
)
from process.importers.provider_directory.normalization import _url_with_query_params as _url_with_query_params
from process.importers.provider_directory.normalization import (
    _uses_alohr_graphql_connector as _uses_alohr_graphql_connector,
)
from process.importers.provider_directory.normalization import (
    _uses_source_known_onboarding_gateway as _uses_source_known_onboarding_gateway,
)
from process.importers.provider_directory.normalization import (
    _validate_current_version_census_source_transport as _validate_current_version_census_source_transport,
)
from process.importers.provider_directory.normalization import (
    _verification_profile_from_key as _verification_profile_from_key,
)
from process.importers.provider_directory.normalization import (
    _washington_provider_directory_override as _washington_provider_directory_override,
)
from process.importers.provider_directory.normalization import parse_capability as parse_capability
from process.importers.provider_directory.normalization import parse_fhir_resource as parse_fhir_resource
from process.importers.provider_directory.normalization.credentials import source_proxy as source_proxy
from process.importers.provider_directory.normalization.fhir_fields import _policy_resource_npi as _policy_resource_npi
from process.importers.provider_directory.normalization.fhir_profiles import (
    canonicalize_contact_batch as canonicalize_contact_batch,
)
from process.importers.provider_directory.normalization.fhir_resources import _identifier_value as _identifier_value
from process.importers.provider_directory.normalization.fhir_resources import _tin as _tin
from process.importers.provider_directory.normalization.payer_overrides import cigna as cigna
from process.importers.provider_directory.normalization.source_selection import (
    PROVIDER_DIRECTORY_ROOT_POLICY_PENDING as PROVIDER_DIRECTORY_ROOT_POLICY_PENDING,
)
from process.importers.provider_directory.normalization.source_selection import (
    PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED as PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
)
from process.importers.provider_directory.normalization.source_selection import (
    _resource_import_selection_metrics as _resource_import_selection_metrics,
)
from process.importers.provider_directory.normalization.source_selection import network_traversal as network_traversal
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
from process.importers.provider_directory.reverse_lookup import (
    PROVIDER_DIRECTORY_PROBE_ONLY_BLOCKED_REASON as PROVIDER_DIRECTORY_PROBE_ONLY_BLOCKED_REASON,
)
from process.importers.provider_directory.reverse_lookup import SCAN_SEARCH_ALPHABET as SCAN_SEARCH_ALPHABET
from process.importers.provider_directory.reverse_lookup import (
    UHC_ADAPTIVE_PARTITION_DEFAULT_MAX_PREFIX_LENGTH as UHC_ADAPTIVE_PARTITION_DEFAULT_MAX_PREFIX_LENGTH,
)
from process.importers.provider_directory.reverse_lookup import (
    UHC_ADAPTIVE_PARTITION_TOTAL_CAP as UHC_ADAPTIVE_PARTITION_TOTAL_CAP,
)
from process.importers.provider_directory.reverse_lookup import UHC_NAME_ROOT_ALPHABET as UHC_NAME_ROOT_ALPHABET
from process.importers.provider_directory.reverse_lookup import (
    UHC_PARTITION_CHECKPOINT_TYPE as UHC_PARTITION_CHECKPOINT_TYPE,
)
from process.importers.provider_directory.reverse_lookup import UHC_PLAN_GRAPH_FETCH_MODE as UHC_PLAN_GRAPH_FETCH_MODE
from process.importers.provider_directory.reverse_lookup import (
    UHC_PLAN_GRAPH_INCOMPLETE_ERROR as UHC_PLAN_GRAPH_INCOMPLETE_ERROR,
)
from process.importers.provider_directory.reverse_lookup import (
    UHC_PLAN_GRAPH_STRATEGY_VERSION as UHC_PLAN_GRAPH_STRATEGY_VERSION,
)
from process.importers.provider_directory.reverse_lookup import UHC_POSTAL_ROOT_ALPHABET as UHC_POSTAL_ROOT_ALPHABET
from process.importers.provider_directory.reverse_lookup import (
    UHC_ROLE_POSTAL_CHECKPOINT_TYPE as UHC_ROLE_POSTAL_CHECKPOINT_TYPE,
)
from process.importers.provider_directory.reverse_lookup import UHC_TEXT_SEARCH_ALPHABET as UHC_TEXT_SEARCH_ALPHABET
from process.importers.provider_directory.reverse_lookup import FHIRAcquisitionContext as FHIRAcquisitionContext
from process.importers.provider_directory.reverse_lookup import (
    _aetna_medicaid_targeted_search_error as _aetna_medicaid_targeted_search_error,
)
from process.importers.provider_directory.reverse_lookup import (
    _assert_resource_acquisition_allowed as _assert_resource_acquisition_allowed,
)
from process.importers.provider_directory.reverse_lookup import _bounded_page_count as _bounded_page_count
from process.importers.provider_directory.reverse_lookup import _build_partition_config as _build_partition_config
from process.importers.provider_directory.reverse_lookup import _bundle_total as _bundle_total
from process.importers.provider_directory.reverse_lookup import (
    _clear_reverse_lookup_checkpoints as _clear_reverse_lookup_checkpoints,
)
from process.importers.provider_directory.reverse_lookup import (
    _compact_linked_reference_rows as _compact_linked_reference_rows,
)
from process.importers.provider_directory.reverse_lookup import (
    _flush_partition_checkpoints as _flush_partition_checkpoints,
)
from process.importers.provider_directory.reverse_lookup import (
    _has_partition_configs_for_resources as _has_partition_configs_for_resources,
)
from process.importers.provider_directory.reverse_lookup import (
    _is_aetna_medicaid_targeted_search as _is_aetna_medicaid_targeted_search,
)
from process.importers.provider_directory.reverse_lookup import (
    _is_aetna_medicaid_targeted_source as _is_aetna_medicaid_targeted_source,
)
from process.importers.provider_directory.reverse_lookup import (
    _is_practitioner_role_reverse_lookup_planned as _is_practitioner_role_reverse_lookup_planned,
)
from process.importers.provider_directory.reverse_lookup import (
    _is_uhc_partition_cap_exhausted as _is_uhc_partition_cap_exhausted,
)
from process.importers.provider_directory.reverse_lookup import (
    _is_uhc_role_postal_partition_enabled as _is_uhc_role_postal_partition_enabled,
)
from process.importers.provider_directory.reverse_lookup import _is_uhc_role_zip_cap_hit as _is_uhc_role_zip_cap_hit
from process.importers.provider_directory.reverse_lookup import (
    _iter_scan_practitioner_role_seed_rows as _iter_scan_practitioner_role_seed_rows,
)
from process.importers.provider_directory.reverse_lookup import (
    _last_updated_partition_config as _last_updated_partition_config,
)
from process.importers.provider_directory.reverse_lookup import (
    _last_updated_partition_resource_configs as _last_updated_partition_resource_configs,
)
from process.importers.provider_directory.reverse_lookup import (
    _load_partition_checkpoints as _load_partition_checkpoints,
)
from process.importers.provider_directory.reverse_lookup import (
    _mark_checkpointed_reverse_lookup_roles_seen as _mark_checkpointed_reverse_lookup_roles_seen,
)
from process.importers.provider_directory.reverse_lookup import (
    _mark_postal_checkpointed_roles_seen as _mark_postal_checkpointed_roles_seen,
)
from process.importers.provider_directory.reverse_lookup import _max_page_count as _max_page_count
from process.importers.provider_directory.reverse_lookup import (
    _metadata_resource_page_count_cap as _metadata_resource_page_count_cap,
)
from process.importers.provider_directory.reverse_lookup import _minimal_resource_id_rows as _minimal_resource_id_rows
from process.importers.provider_directory.reverse_lookup import (
    _needs_practitioner_role_reverse_lookup as _needs_practitioner_role_reverse_lookup,
)
from process.importers.provider_directory.reverse_lookup import (
    _partition_boundary_precision_value as _partition_boundary_precision_value,
)
from process.importers.provider_directory.reverse_lookup import _partition_ceiling_value as _partition_ceiling_value
from process.importers.provider_directory.reverse_lookup import (
    _partition_checkpoint_flush_rows as _partition_checkpoint_flush_rows,
)
from process.importers.provider_directory.reverse_lookup import (
    _partition_checkpoint_owner_run_id as _partition_checkpoint_owner_run_id,
)
from process.importers.provider_directory.reverse_lookup import _partition_end_value as _partition_end_value
from process.importers.provider_directory.reverse_lookup import _partition_maximum_pages as _partition_maximum_pages
from process.importers.provider_directory.reverse_lookup import _partition_page_count as _partition_page_count
from process.importers.provider_directory.reverse_lookup import _partition_volatile_paths as _partition_volatile_paths
from process.importers.provider_directory.reverse_lookup import _partition_width_value as _partition_width_value
from process.importers.provider_directory.reverse_lookup import (
    _partitioned_resource_start_urls as _partitioned_resource_start_urls,
)
from process.importers.provider_directory.reverse_lookup import _positive_int as _positive_int
from process.importers.provider_directory.reverse_lookup import (
    _postal_checkpoint_seen_params as _postal_checkpoint_seen_params,
)
from process.importers.provider_directory.reverse_lookup import (
    _practitioner_role_reverse_lookup_params as _practitioner_role_reverse_lookup_params,
)
from process.importers.provider_directory.reverse_lookup import (
    _practitioner_role_reverse_lookup_resources as _practitioner_role_reverse_lookup_resources,
)
from process.importers.provider_directory.reverse_lookup import (
    _PractitionerRoleReverseLookupState as _PractitionerRoleReverseLookupState,
)
from process.importers.provider_directory.reverse_lookup import (
    _record_partition_checkpoint as _record_partition_checkpoint,
)
from process.importers.provider_directory.reverse_lookup import (
    _resource_acquisition_blocked_reason as _resource_acquisition_blocked_reason,
)
from process.importers.provider_directory.reverse_lookup import _resource_start_url as _resource_start_url
from process.importers.provider_directory.reverse_lookup import (
    _ResourceImportCancellation as _ResourceImportCancellation,
)
from process.importers.provider_directory.reverse_lookup import (
    _reverse_lookup_checkpoint_exclusion_sql as _reverse_lookup_checkpoint_exclusion_sql,
)
from process.importers.provider_directory.reverse_lookup import (
    _reverse_lookup_checkpoint_flush_rows as _reverse_lookup_checkpoint_flush_rows,
)
from process.importers.provider_directory.reverse_lookup import (
    _reverse_lookup_checkpoint_role_match_sql as _reverse_lookup_checkpoint_role_match_sql,
)
from process.importers.provider_directory.reverse_lookup import (
    _reverse_lookup_checkpoint_row as _reverse_lookup_checkpoint_row,
)
from process.importers.provider_directory.reverse_lookup import (
    _reverse_lookup_checkpoint_source_ids as _reverse_lookup_checkpoint_source_ids,
)
from process.importers.provider_directory.reverse_lookup import _scan_partition_values as _scan_partition_values
from process.importers.provider_directory.reverse_lookup import (
    _scan_practitioner_role_reverse_lookup_url as _scan_practitioner_role_reverse_lookup_url,
)
from process.importers.provider_directory.reverse_lookup import (
    _scan_practitioner_role_seed_rows as _scan_practitioner_role_seed_rows,
)
from process.importers.provider_directory.reverse_lookup import _scan_role_db_seed_rows as _scan_role_db_seed_rows
from process.importers.provider_directory.reverse_lookup import _scan_role_stage_seeds as _scan_role_stage_seeds
from process.importers.provider_directory.reverse_lookup import _source_coverage_mode as _source_coverage_mode
from process.importers.provider_directory.reverse_lookup import (
    _source_full_refresh_page_count as _source_full_refresh_page_count,
)
from process.importers.provider_directory.reverse_lookup import (
    _source_fully_enumerable_resource_types as _source_fully_enumerable_resource_types,
)
from process.importers.provider_directory.reverse_lookup import (
    _source_pagination_start_url as _source_pagination_start_url,
)
from process.importers.provider_directory.reverse_lookup import (
    _source_resource_page_count as _source_resource_page_count,
)
from process.importers.provider_directory.reverse_lookup import _source_resource_timeout as _source_resource_timeout
from process.importers.provider_directory.reverse_lookup import (
    _source_supported_resource_types as _source_supported_resource_types,
)
from process.importers.provider_directory.reverse_lookup import (
    _uhc_adaptive_partition_child_urls as _uhc_adaptive_partition_child_urls,
)
from process.importers.provider_directory.reverse_lookup import (
    _uhc_exact_partition_entries as _uhc_exact_partition_entries,
)
from process.importers.provider_directory.reverse_lookup import (
    _uhc_location_partition_predicate_error as _uhc_location_partition_predicate_error,
)
from process.importers.provider_directory.reverse_lookup import (
    _uhc_partition_checkpoint_type as _uhc_partition_checkpoint_type,
)
from process.importers.provider_directory.reverse_lookup import _uhc_partition_identity as _uhc_partition_identity
from process.importers.provider_directory.reverse_lookup import (
    _uhc_partition_residual_error as _uhc_partition_residual_error,
)
from process.importers.provider_directory.reverse_lookup import (
    _uhc_provider_directory_partition_values as _uhc_provider_directory_partition_values,
)
from process.importers.provider_directory.reverse_lookup import _uhc_query_prefix as _uhc_query_prefix
from process.importers.provider_directory.reverse_lookup import (
    _uhc_role_postal_checkpoint_type as _uhc_role_postal_checkpoint_type,
)
from process.importers.provider_directory.reverse_lookup import _uhc_role_postal_prefix as _uhc_role_postal_prefix
from process.importers.provider_directory.reverse_lookup import _url_with_count as _url_with_count
from process.importers.provider_directory.reverse_lookup import _url_with_query_item as _url_with_query_item
from process.importers.provider_directory.reverse_lookup import (
    _url_with_replaced_query_item as _url_with_replaced_query_item,
)
from process.importers.provider_directory.reverse_lookup.partition_config import capped_partition as capped_partition
from process.importers.provider_directory.reverse_lookup.partition_config import leaf_census as leaf_census
from process.importers.provider_directory.reverse_lookup.partitions import postal_checkpoint as postal_checkpoint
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
    ADMISSION_LEGACY_METADATA_MAX_BYTES as ADMISSION_LEGACY_METADATA_MAX_BYTES,
)
from process.provider_directory_admission_seal import (
    ADMISSION_LEGACY_SHARD_MAX_COUNT as ADMISSION_LEGACY_SHARD_MAX_COUNT,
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
from process.provider_directory_cms_npd_recovery import candidate_available_sql as candidate_available_sql
from process.provider_directory_compact_source_migration import (
    initialize_source_candidate as initialize_source_candidate,
)
from process.provider_directory_compact_source_migration import prepare_retained_prefix as prepare_retained_prefix
from process.provider_directory_dataset_rehydrate import DatasetScope as DatasetScope
from process.provider_directory_dataset_rehydrate import RehydrationRequest as RehydrationRequest
from process.provider_directory_dataset_rehydrate import RehydrationRuntime as RehydrationRuntime
from process.provider_directory_endpoint_admission import (
    ProviderDirectoryEndpointIdentityError as ProviderDirectoryEndpointIdentityError,
)
from process.provider_directory_endpoint_admission import (
    _admit_provider_directory_endpoint_components as _admit_provider_directory_endpoint_components,
)
from process.provider_directory_fetch_types import (
    MAX_RESOURCE_SCAN_CONCURRENCY as MAX_RESOURCE_SCAN_CONCURRENCY,
)
from process.provider_directory_fetch_types import LastUpdatedPartitionFetchOptions as LastUpdatedPartitionFetchOptions
from process.provider_directory_fetch_types import (
    PaginationCheckpointContext,
    ResourceFetchResult,
)
from process.provider_directory_fetch_types import PaginationResumeState as PaginationResumeState
from process.provider_directory_fetch_types import PartitionChainRequest as PartitionChainRequest
from process.provider_directory_fetch_types import PartitionFetchOptions as PartitionFetchOptions
from process.provider_directory_fetch_types import PartitionFetchState as PartitionFetchState
from process.provider_directory_fetch_types import PartitionPageFetchResult as PartitionPageFetchResult
from process.provider_directory_fetch_types import PartitionPageRequest as PartitionPageRequest
from process.provider_directory_fetch_types import (
    ResourceScanConcurrencyOptions as ResourceScanConcurrencyOptions,
)
from process.provider_directory_fetch_types import RestPagePrefetchEligibility as RestPagePrefetchEligibility
from process.provider_directory_fetch_types import RestPagePrefetchState as RestPagePrefetchState
from process.provider_directory_fetch_types import RestPaginationCooldownResult as RestPaginationCooldownResult
from process.provider_directory_fhir_census_binding import CurrentVersionCensusContract as CurrentVersionCensusContract
from process.provider_directory_fhir_census_binding import (
    bind_current_version_census_contract as bind_current_version_census_contract,
)
from process.provider_directory_fhir_census_binding import (
    current_version_census_contract as current_version_census_contract,
)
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
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_CONTRACT_FIELD as CURRENT_VERSION_CENSUS_CONTRACT_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION as SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION,
)
from process.provider_directory_fhir_census_contract import (
    SERVER_ISSUED_SUBSET_RESOURCE_TYPES as SERVER_ISSUED_SUBSET_RESOURCE_TYPES,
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
    CURRENT_VERSION_CENSUS_FETCH_MODE as CURRENT_VERSION_CENSUS_FETCH_MODE,
)
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_RETRYABLE_ERROR as CURRENT_VERSION_CENSUS_RETRYABLE_ERROR,
)
from process.provider_directory_fhir_census_execution import (
    SERVER_ISSUED_SUBSET_FETCH_MODE as SERVER_ISSUED_SUBSET_FETCH_MODE,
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
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY
from process.provider_directory_fhir_root_policy import (
    REVIEWED_ROOT_POLICY_VERSION as REVIEWED_ROOT_POLICY_VERSION,
)
from process.provider_directory_fhir_root_policy import ReviewedRootPolicy as ReviewedRootPolicy
from process.provider_directory_fhir_root_policy import (
    ordinary_reviewed_generation_reset_expression as ordinary_reviewed_generation_reset_expression,
)
from process.provider_directory_fhir_root_policy import (
    ordinary_reviewed_generation_reset_sql as ordinary_reviewed_generation_reset_sql,
)
from process.provider_directory_fhir_root_policy import (
    reviewed_root_policy_for_status as reviewed_root_policy_for_status,
)
from process.provider_directory_fhir_root_policy import (
    reviewed_root_policy_from_document as reviewed_root_policy_from_document,
)
from process.provider_directory_fhir_subset_completion import (
    SERVER_ISSUED_SUBSET_REQUIRED_VERSION as SERVER_ISSUED_SUBSET_REQUIRED_VERSION,
)
from process.provider_directory_fhir_subset_completion import (
    build_subset_completion_proof as build_subset_completion_proof,
)
from process.provider_directory_fhir_subset_completion import (
    build_subset_replay_evidence as build_subset_replay_evidence,
)
from process.provider_directory_fhir_subset_completion import (
    validate_subset_completion_proof_pair as validate_subset_completion_proof_pair,
)
from process.provider_directory_fhir_subset_completion import (
    validate_subset_replay_evidence_pair as validate_subset_replay_evidence_pair,
)
from process.provider_directory_fhir_subset_identity import is_reviewed_subset_profile as is_reviewed_subset_profile
from process.provider_directory_fhir_subset_identity import (
    server_issued_subset_source_scope_payload as server_issued_subset_source_scope_payload,
)
from process.provider_directory_fhir_subset_identity import (
    subset_activation_source_contract_payload as subset_activation_source_contract_payload,
)
from process.provider_directory_generic_source_adapters import resource_scan_types as resource_scan_types
from process.provider_directory_generic_source_policy import is_source_storage_required as is_source_storage_required
from process.provider_directory_generic_source_policy import require_source_selection as require_source_selection
from process.provider_directory_generic_source_policy import source_copy_executor as source_copy_executor
from process.provider_directory_identifier_policy import (
    CMS_NPD_PSEUDO_EIN_SYSTEM as CMS_NPD_PSEUDO_EIN_SYSTEM,
)
from process.provider_directory_identifier_policy import CMS_NPD_SOURCE_ID as CMS_NPD_SOURCE_ID
from process.provider_directory_identifier_policy import (
    identifier_descriptor as _identifier_descriptor,
)
from process.provider_directory_identifier_policy import (
    npi_from_resource_id as _npi_from_resource_id,
)
from process.provider_directory_location_fallback import overlay_location_ref_context as overlay_location_ref_context
from process.provider_directory_organization_hash import (
    canonical_organization_payload as canonical_organization_payload,
)
from process.provider_directory_organization_hash import (
    merge_organization_semantic_payloads as merge_organization_semantic_payloads,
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
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY as PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
)
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_PROOF_SHARD_TABLE as PROVIDER_DIRECTORY_PROOF_SHARD_TABLE,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID as PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID as PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID,
)
from process.provider_directory_proof_store import (
    ProviderDirectoryProofStoreError as ProviderDirectoryProofStoreError,
)
from process.provider_directory_proof_store import (
    ProviderDirectoryStoredProofOptions as ProviderDirectoryStoredProofOptions,
)
from process.provider_directory_proof_store import build_dataset_proof_record as build_dataset_proof_record
from process.provider_directory_proof_store import build_stored_dataset_proof as build_stored_dataset_proof
from process.provider_directory_proof_store import decode_dataset_proof_record as decode_dataset_proof_record
from process.provider_directory_proof_store import delete_dataset_proof_shards as delete_dataset_proof_shards
from process.provider_directory_proof_store import (
    delete_dataset_resource_proof_shards as delete_dataset_resource_proof_shards,
)
from process.provider_directory_proof_store import ensure_dataset_proof_shard_table as ensure_dataset_proof_shard_table
from process.provider_directory_proof_store import persist_dataset_proof_shard as persist_dataset_proof_shard
from process.provider_directory_proof_store import reduce_dataset_proof_records as reduce_dataset_proof_records
from process.provider_directory_proof_store import (
    validate_stored_dataset_proof_metadata as validate_stored_dataset_proof_metadata,
)
from process.provider_directory_publication_catalog_authority import (
    bootstrap_catalog_authority as bootstrap_catalog_authority,
)
from process.provider_directory_refresh_preset import (
    PROVIDER_DIRECTORY_REFRESH_PRESETS,
)
from process.provider_directory_registry_network_metadata import candidate_hash_metadata as candidate_hash_metadata
from process.provider_directory_registry_network_metadata import (
    candidate_registry_network_metadata as candidate_registry_network_metadata,
)
from process.provider_directory_registry_network_metadata import (
    configured_fhir_network_metadata as configured_fhir_network_metadata,
)
from process.provider_directory_resource_hash import (
    DEFAULT_RESOURCE_HASH_CONTRACT as DEFAULT_RESOURCE_HASH_CONTRACT,
)
from process.provider_directory_resource_hash import (
    LEGACY_RESOURCE_HASH_CONTRACT as LEGACY_RESOURCE_HASH_CONTRACT,
)
from process.provider_directory_resource_hash import RESOURCE_HASH_CONTRACT_METADATA_KEY
from process.provider_directory_resource_hash import (
    RESOURCE_HASH_CONTRACTS as RESOURCE_HASH_CONTRACTS,
)
from process.provider_directory_resource_hash import (
    SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT as SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT,
)
from process.provider_directory_resource_hash import (
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT as SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
)
from process.provider_directory_resource_hash import (
    TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT as TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT,
)
from process.provider_directory_resource_hash import (
    canonical_practitioner_payload as canonical_practitioner_payload,
)
from process.provider_directory_resource_hash import is_resource_payload_hash_match as is_resource_payload_hash_match
from process.provider_directory_resource_hash import (
    is_semantic_resource_hash_contract as is_semantic_resource_hash_contract,
)
from process.provider_directory_resource_hash import (
    merge_practitioner_semantic_payloads as merge_practitioner_semantic_payloads,
)
from process.provider_directory_resource_hash import (
    persisted_resource_hash_contract as persisted_resource_hash_contract,
)
from process.provider_directory_resource_hash import (
    resource_content_hash_payload as resource_content_hash_payload,
)
from process.provider_directory_resource_hash import (
    resource_payload_sha256_for_contract as resource_payload_sha256_for_contract,
)
from process.provider_directory_role_merge import (
    merge_semantic_resource_payloads as merge_semantic_resource_payloads,
)
from process.provider_directory_role_merge import merged_role_rows as merged_role_rows
from process.provider_directory_source_checkpoint_control import (
    RELEASE_BULK_CHECKPOINT_SQL as RELEASE_BULK_CHECKPOINT_SQL,
)
from process.provider_directory_source_checkpoint_control import (
    assert_bulk_checkpoint_guard_owner as assert_bulk_checkpoint_guard_owner,
)
from process.provider_directory_source_checkpoint_control import (
    bulk_checkpoint_worker_guard as bulk_checkpoint_worker_guard,
)
from process.provider_directory_source_checkpoint_control import persist_control_progress as persist_control_progress
from process.provider_directory_source_checkpoint_control import (
    require_checkpoint_executor as require_checkpoint_executor,
)
from process.provider_directory_source_checkpoint_control import (
    source_checkpoint_transaction as source_checkpoint_transaction,
)
from process.provider_directory_source_coverage import (
    INTEROPSTATION_MDHHS_PROVIDER_DIRECTORY_BASE as INTEROPSTATION_MDHHS_PROVIDER_DIRECTORY_BASE,
)
from process.provider_directory_source_coverage import (
    MICHIGAN_PROVIDER_DIRECTORY_BASE,
    MICHIGAN_SUPPORTED_RESOURCES,
)
from process.provider_directory_source_coverage import (
    acquisition_coverage_blocked_reason as acquisition_coverage_blocked_reason,
)
from process.provider_directory_source_coverage import (
    michigan_provider_directory_metadata as michigan_provider_directory_metadata,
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
from process.provider_directory_time_partition import PartitionPlan as PartitionPlan
from process.provider_directory_time_partition import PartitionPlanError as PartitionPlanError
from process.provider_directory_time_partition import PlanStatus as PlanStatus
from process.provider_directory_time_partition import TimeWindow as TimeWindow
from process.provider_directory_time_partition import WindowPass as WindowPass
from process.provider_directory_time_partition import fingerprint_resource as fingerprint_resource
from process.provider_directory_time_partition import parse_utc_instant as parse_utc_instant
from process.provider_directory_time_partition import partition_window_concurrency as partition_window_concurrency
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
    SupportDocumentationError as SupportDocumentationError,
)
from scripts.provider_directory_support_contract import (
    validate_blocker_registry as validate_blocker_registry,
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
UHC_PLAN_GRAPH_RESOURCE_TYPES = frozenset(UHC_SUPPORTED_RESOURCES)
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


def _schema() -> str:
    return os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"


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
    except Exception as error:
        LOGGER.debug("Unable to decode provider directory JSON response body: %s", error)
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

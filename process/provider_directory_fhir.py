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
import hashlib as hashlib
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
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from collections.abc import Iterable as Iterable
from collections.abc import Iterator as Iterator
from collections.abc import Sequence as Sequence
from dataclasses import asdict
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from dataclasses import replace as replace
from functools import partial
from html.parser import HTMLParser as HTMLParser
from pathlib import Path as Path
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
from sqlalchemy.dialects.postgresql import JSONB as JSONB
from sqlalchemy.exc import SQLAlchemyError as SQLAlchemyError
from sqlalchemy.schema import CreateColumn as CreateColumn
from yarl import URL

from db.connection import ConnectionProxy as ConnectionProxy
from db.models import ImportRun as ImportRun
from db.models import ProviderDirectoryAPIEndpoint as ProviderDirectoryAPIEndpoint
from db.models import ProviderDirectoryBulkAcquisitionCheckpoint as ProviderDirectoryBulkAcquisitionCheckpoint
from db.models import ProviderDirectoryBulkOutputCheckpoint as ProviderDirectoryBulkOutputCheckpoint
from db.models import ProviderDirectoryCanonicalResource as ProviderDirectoryCanonicalResource
from db.models import ProviderDirectoryCapability as ProviderDirectoryCapability
from db.models import ProviderDirectoryDatasetAffiliationOrganization as ProviderDirectoryDatasetAffiliationOrganization
from db.models import ProviderDirectoryDatasetInsurancePlan as ProviderDirectoryDatasetInsurancePlan
from db.models import ProviderDirectoryDatasetNetworkPlan as ProviderDirectoryDatasetNetworkPlan
from db.models import ProviderDirectoryDatasetRehydrationCheckpoint as ProviderDirectoryDatasetRehydrationCheckpoint
from db.models import ProviderDirectoryDatasetResource as ProviderDirectoryDatasetResource
from db.models import ProviderDirectoryEndpoint as ProviderDirectoryEndpoint
from db.models import ProviderDirectoryEndpointDataset as ProviderDirectoryEndpointDataset
from db.models import ProviderDirectoryHealthcareService as ProviderDirectoryHealthcareService
from db.models import ProviderDirectoryInsurancePlan as ProviderDirectoryInsurancePlan
from db.models import ProviderDirectoryLocation as ProviderDirectoryLocation
from db.models import ProviderDirectoryOrganization as ProviderDirectoryOrganization
from db.models import ProviderDirectoryOrganizationAffiliation as ProviderDirectoryOrganizationAffiliation
from db.models import ProviderDirectoryPaginationCheckpoint as ProviderDirectoryPaginationCheckpoint
from db.models import ProviderDirectoryPractitioner as ProviderDirectoryPractitioner
from db.models import ProviderDirectoryPractitionerRole as ProviderDirectoryPractitionerRole
from db.models import ProviderDirectoryProfileBuildCheckpoint as ProviderDirectoryProfileBuildCheckpoint
from db.models import (
    ProviderDirectoryProfileCapacityLeaseConsumption as ProviderDirectoryProfileCapacityLeaseConsumption,
)
from db.models import (
    ProviderDirectoryProfileCapacityPreflightReceipt as ProviderDirectoryProfileCapacityPreflightReceipt,
)
from db.models import ProviderDirectoryProfileDeltaReceipt as ProviderDirectoryProfileDeltaReceipt
from db.models import ProviderDirectoryProfileServingGeneration as ProviderDirectoryProfileServingGeneration
from db.models import ProviderDirectoryReverseLookupCheckpoint as ProviderDirectoryReverseLookupCheckpoint
from db.models import ProviderDirectorySource, db
from db.models import ProviderDirectorySourceResource as ProviderDirectorySourceResource
from db.plan_release_storage import storage_relation as storage_relation
from process import provider_directory_address_overlay_keys as overlay_keys
from process import provider_directory_anthem_partition as anthem_partition
from process import provider_directory_christus as christus
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_molina as molina
from process import provider_directory_mvp as mvp
from process import provider_directory_profile as profile_artifact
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
from process.importers import provider_directory as _compat_packages
from process.importers.provider_directory.acquisition import (
    ResourceFetchRequest,
    fetch_resource_rows,
)
from process.importers.provider_directory.acquisition import (
    _fetch_last_updated_partition_count as _fetch_last_updated_partition_count,
)
from process.importers.provider_directory.acquisition import (
    _is_last_updated_partition_census_complete as _is_last_updated_partition_census_complete,
)
from process.importers.provider_directory.acquisition import (
    _is_trusted_fhir_pagination_url as _is_trusted_fhir_pagination_url,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_checkpoint_payload as _last_updated_partition_checkpoint_payload,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_checkpoint_resource_type as _last_updated_partition_checkpoint_resource_type,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_fingerprint_resource_type as _last_updated_partition_fingerprint_resource_type,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_initialization as _last_updated_partition_initialization,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_resume_from_checkpoint as _last_updated_partition_resume_from_checkpoint,
)
from process.importers.provider_directory.acquisition import (
    _last_updated_partition_start_hash as _last_updated_partition_start_hash,
)
from process.importers.provider_directory.acquisition import _last_updated_partition_url as _last_updated_partition_url
from process.importers.provider_directory.acquisition import (
    _legacy_partition_candidate_proof_counts as _legacy_partition_candidate_proof_counts,
)
from process.importers.provider_directory.acquisition import (
    _load_last_updated_partition_window_fingerprints as _load_last_updated_partition_window_fingerprints,
)
from process.importers.provider_directory.acquisition import (
    _new_last_updated_partition_plan as _new_last_updated_partition_plan,
)
from process.importers.provider_directory.acquisition import (
    _save_last_updated_partition_plan as _save_last_updated_partition_plan,
)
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
from process.importers.provider_directory.acquisition.last_updated_plan import (
    time_partition as time_partition,
)
from process.importers.provider_directory.acquisition.partition_fetch import (
    _mark_partition_page_fetched as _mark_partition_page_fetched,
)
from process.importers.provider_directory.acquisition.partition_fetch import optum_pages as optum_pages
from process.importers.provider_directory.acquisition.probing import (
    _is_access_denied_outcome as _is_access_denied_outcome,
)
from process.importers.provider_directory.acquisition.probing import anthem as anthem
from process.importers.provider_directory.acquisition.resource_fetch_setup import (
    cigna_partition as cigna_partition,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_admission_seal_valid_sql as _artifact_admission_seal_valid_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_bounded_publication_metadata_sql as _artifact_bounded_publication_metadata_sql,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_normalized_receipt_resources as _artifact_normalized_receipt_resources,
)
from process.importers.provider_directory.artifact_sql import (
    _artifact_seal_receipt_consistent_sql as _artifact_seal_receipt_consistent_sql,
)
from process.importers.provider_directory.artifact_sql import _artifact_selection_receipt as _artifact_selection_receipt
from process.importers.provider_directory.artifact_sql import (
    provider_directory_address_corroboration_sql as provider_directory_address_corroboration_sql,
)
from process.importers.provider_directory.artifact_sql import (
    provider_directory_location_address_key_batch_sql as provider_directory_location_address_key_batch_sql,
)
from process.importers.provider_directory.artifact_sql.corroboration_sql import (
    overlay_schema as overlay_schema,
)
from process.importers.provider_directory.artifacts import (
    _acquire_provider_directory_artifact_build_lock as _acquire_provider_directory_artifact_build_lock,
)
from process.importers.provider_directory.artifacts import _artifact_selection_snapshot as _artifact_selection_snapshot
from process.importers.provider_directory.artifacts import (
    _assert_artifact_resource_batches,
    _assert_artifact_scope_projection,
    _assert_artifact_scope_usage,
    _assert_artifact_source_batches,
    _assert_no_resource_npi_candidates,
    _assert_profile_delta_stage,
    _is_profile_delta_receipt_matching,
    _locked_artifact_dataset_ids,
    _profile_cutover_lock_count,
    _profile_delta_receipt_values,
)
from process.importers.provider_directory.artifacts import (
    _is_reviewed_subset_source_metadata as _is_reviewed_subset_source_metadata,
)
from process.importers.provider_directory.artifacts import (
    _lock_artifact_fence_endpoint_advisories as _lock_artifact_fence_endpoint_advisories,
)
from process.importers.provider_directory.artifacts import (
    _lock_artifact_fence_endpoints as _lock_artifact_fence_endpoints,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_relation_scope as _provider_directory_artifact_relation_scope,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_artifact_scope_guard as _provider_directory_artifact_scope_guard,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_database_pool_capacity as _provider_directory_database_pool_capacity,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_profile_toast_chunk_count as _provider_directory_profile_toast_chunk_count,
)
from process.importers.provider_directory.artifacts import (
    _provider_directory_relation_oid as _provider_directory_relation_oid,
)
from process.importers.provider_directory.artifacts import (
    _release_provider_directory_artifact_build_lock as _release_provider_directory_artifact_build_lock,
)
from process.importers.provider_directory.artifacts import (
    _resolve_provider_directory_artifact_datasets as _resolve_provider_directory_artifact_datasets,
)
from process.importers.provider_directory.artifacts import (
    ensure_provider_directory_published_source_alias as ensure_provider_directory_published_source_alias,
)
from process.importers.provider_directory.artifacts.artifact_locks import (
    sa_text as sa_text,
)
from process.importers.provider_directory.artifacts.bundle_cutover import (
    profile_initial as profile_initial,
)
from process.importers.provider_directory.artifacts.dataset_resolution import (
    named_source_editions as named_source_editions,
)
from process.importers.provider_directory.artifacts.fence_verification import (
    cms_desired_fence as cms_desired_fence,
)
from process.importers.provider_directory.artifacts.profile_delta_commit import (
    profile_capacity as profile_capacity,
)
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
from process.importers.provider_directory.bulk_export import _bulk_export_start_url as _bulk_export_start_url
from process.importers.provider_directory.bulk_export import (
    _bulk_output_validator_proof as _bulk_output_validator_proof,
)
from process.importers.provider_directory.bulk_export import (
    _is_bulk_export_error_terminal as _is_bulk_export_error_terminal,
)
from process.importers.provider_directory.bulk_export import _is_safe_bulk_https_url as _is_safe_bulk_https_url
from process.importers.provider_directory.bulk_export import (
    _normalized_bulk_request_identity as _normalized_bulk_request_identity,
)
from process.importers.provider_directory.bulk_export import (
    _validated_bulk_transaction_time as _validated_bulk_transaction_time,
)
from process.importers.provider_directory.candidate_seeds import _bound_upsert_session as _bound_upsert_session
from process.importers.provider_directory.candidate_seeds import (
    _endpoint_dataset_resource_rows as _endpoint_dataset_resource_rows,
)
from process.importers.provider_directory.candidate_seeds import _strip_postgres_nuls as _strip_postgres_nuls
from process.importers.provider_directory.candidate_seeds import _upsert_rows as _upsert_rows
from process.importers.provider_directory.candidate_seeds import (
    materialize_provider_directory_dataset_fhir_resource as materialize_provider_directory_dataset_fhir_resource,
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
from process.importers.provider_directory.capacity import _PROFILE_ACTIVE_RUN_STATUSES as _PROFILE_ACTIVE_RUN_STATUSES
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_ATTRIBUTE_SQL as _PROFILE_CAPACITY_ATTRIBUTE_SQL,
)
from process.importers.provider_directory.capacity import (
    _PROFILE_CAPACITY_CONSTRAINT_SQL as _PROFILE_CAPACITY_CONSTRAINT_SQL,
)
from process.importers.provider_directory.capacity import (
    _assert_profile_capacity_serving,
    _assert_profile_stage_storage,
    _lock_profile_capacity_run,
    _profile_capacity_structural_attributes,
    _profile_capacity_structural_constraints,
    _profile_context_vector_from_json,
    _profile_context_vector_hash,
    _profile_context_vector_json,
    _profile_control_wal_plan,
    _profile_replay_owner_run_id,
    _profile_serving_state_from_row,
    _profile_source_vector_from_json,
)
from process.importers.provider_directory.capacity import _geometry_postgres_values as _geometry_postgres_values
from process.importers.provider_directory.capacity import (
    _lock_profile_capacity_preflight_state as _lock_profile_capacity_preflight_state,
)
from process.importers.provider_directory.capacity import (
    _profile_capacity_preflight_receipt_ref as _profile_capacity_preflight_receipt_ref,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_admission as _provider_directory_profile_capacity_admission,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_database_identity as _provider_directory_profile_capacity_database_identity,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_capacity_relation_layout as _provider_directory_profile_capacity_relation_layout,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_checkpoint_ref as _provider_directory_profile_checkpoint_ref,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_control_metadata_input as _provider_directory_profile_control_metadata_input,
)
from process.importers.provider_directory.capacity import (
    _provider_directory_profile_serving_generation_ref as _provider_directory_profile_serving_generation_ref,
)
from process.importers.provider_directory.capacity import _replay_bound_consumption as _replay_bound_consumption
from process.importers.provider_directory.capacity import (
    _validated_profile_checkpoint_stage_names as _validated_profile_checkpoint_stage_names,
)
from process.importers.provider_directory.capacity import (
    _verified_provider_directory_profile_replay_lease as _verified_provider_directory_profile_replay_lease,
)
from process.importers.provider_directory.capacity import (
    provider_directory_profile_capacity_authority_projection as provider_directory_profile_capacity_authority_projection,
)
from process.importers.provider_directory.capacity import (
    provider_directory_profile_capacity_preflight as provider_directory_profile_capacity_preflight,
)
from process.importers.provider_directory.capacity.admission import profile_capacity_runtime as profile_capacity_runtime
from process.importers.provider_directory.capacity.admission import profile_initial_contract as profile_initial_contract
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
    _assert_matched_twin_root_dataset_proof as _assert_matched_twin_root_dataset_proof,
)
from process.importers.provider_directory.endpoint_verification import (
    _assert_practitioner_semantic_projection_as_of as _assert_practitioner_semantic_projection_as_of,
)
from process.importers.provider_directory.endpoint_verification import (
    _current_endpoint_dataset_id as _current_endpoint_dataset_id,
)
from process.importers.provider_directory.endpoint_verification import (
    _dataset_resource_hash_contract as _dataset_resource_hash_contract,
)
from process.importers.provider_directory.endpoint_verification import (
    _dataset_semantic_projection_as_of as _dataset_semantic_projection_as_of,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_candidate_id as _endpoint_dataset_candidate_id,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_candidate_metadata as _endpoint_dataset_candidate_metadata,
)
from process.importers.provider_directory.endpoint_verification import (
    _endpoint_dataset_state as _endpoint_dataset_state,
)
from process.importers.provider_directory.endpoint_verification import _pagination_checkpoint_row_mapping
from process.importers.provider_directory.endpoint_verification import _pagination_url_hash as _pagination_url_hash
from process.importers.provider_directory.endpoint_verification import (
    _resource_rows_with_location_contacts as _resource_rows_with_location_contacts,
)
from process.importers.provider_directory.endpoint_verification import _selected_resources as _selected_resources
from process.importers.provider_directory.endpoint_verification import (
    _twin_root_baseline_proof as _twin_root_baseline_proof,
)
from process.importers.provider_directory.endpoint_verification import (
    _validate_finalized_subset_completion_pair as _validate_finalized_subset_completion_pair,
)
from process.importers.provider_directory.endpoint_verification import (
    _validated_parent_subset_completion_pair as _validated_parent_subset_completion_pair,
)
from process.importers.provider_directory.endpoint_verification import (
    _validated_semantic_dataset_payload as _validated_semantic_dataset_payload,
)
from process.importers.provider_directory.endpoint_verification.catalog_cleanup import (
    _validated_resource_scan_concurrency as _validated_resource_scan_concurrency,
)
from process.importers.provider_directory.endpoint_verification.catalog_cleanup import bulk_parallel as bulk_parallel
from process.importers.provider_directory.endpoint_verification.checkpoint_scope import bcbs_minnesota as bcbs_minnesota
from process.importers.provider_directory.endpoint_verification.checkpoint_scope import (
    profile_scope_copy as profile_scope_copy,
)
from process.importers.provider_directory.endpoint_verification.progress import (
    rest_retry as rest_retry,
)
from process.importers.provider_directory.endpoint_verification.resource_stats import (
    timestamp_recovery as timestamp_recovery,
)
from process.importers.provider_directory.endpoint_verification.source_grouping import (
    incremental_baseline as incremental_baseline,
)
from process.importers.provider_directory.endpoint_verification.subset_proofs import (
    subset_canonical_sha256 as subset_canonical_sha256,
)
from process.importers.provider_directory.ingestion import ResourceImportRequest
from process.importers.provider_directory.ingestion import (
    _adopt_pagination_checkpoint_owner as _adopt_pagination_checkpoint_owner,
)
from process.importers.provider_directory.ingestion import (
    _assert_endpoint_dataset_resource_payload_hash as _assert_endpoint_dataset_resource_payload_hash,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_admission_handoff as _endpoint_dataset_admission_handoff,
)
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_content_proof as _endpoint_dataset_content_proof,
)
from process.importers.provider_directory.ingestion import (
    _finalize_endpoint_dataset_candidate as _finalize_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _has_matching_pagination_checkpoint_identity as _has_matching_pagination_checkpoint_identity,
)
from process.importers.provider_directory.ingestion import (
    _initialize_endpoint_dataset_candidate as _initialize_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion import (
    _raise_if_resource_import_cancelled as _raise_if_resource_import_cancelled,
)
from process.importers.provider_directory.ingestion import (
    _rows_for_compatibility_source as _rows_for_compatibility_source,
)
from process.importers.provider_directory.ingestion import (
    build_provider_directory_dataset_serving_relations as build_provider_directory_dataset_serving_relations,
)
from process.importers.provider_directory.ingestion import import_resources as _import_resources_impl
from process.importers.provider_directory.ingestion.dataset_validation import (
    subset_coverage as subset_coverage,
)
from process.importers.provider_directory.ingestion.group_import import network_first as network_first
from process.importers.provider_directory.ingestion.group_import import uhc_scan as uhc_scan
from process.importers.provider_directory.ingestion.resource_import import (
    import_completion_policy as import_completion_policy,
)
from process.importers.provider_directory.ingestion.resource_import import incremental_probe as incremental_probe
from process.importers.provider_directory.normalization import (
    _canonical_base,
    _clean_text,
)
from process.importers.provider_directory.normalization import (
    _insurance_plan_network_references as _insurance_plan_network_references,
)
from process.importers.provider_directory.normalization import _json_object as _json_object
from process.importers.provider_directory.normalization import _network_references as _network_references
from process.importers.provider_directory.normalization import _now as _now
from process.importers.provider_directory.normalization import _references as _references
from process.importers.provider_directory.normalization import _source_metadata as _source_metadata
from process.importers.provider_directory.normalization import _stable_source_id as _stable_source_id
from process.importers.provider_directory.normalization import parse_capability as parse_capability
from process.importers.provider_directory.normalization import parse_fhir_resource as parse_fhir_resource
from process.importers.provider_directory.normalization.credentials import (
    source_proxy as source_proxy,
)
from process.importers.provider_directory.normalization.fhir_fields import (
    _policy_resource_npi as _policy_resource_npi,
)
from process.importers.provider_directory.normalization.fhir_profiles import (
    canonicalize_contact_batch as canonicalize_contact_batch,
)
from process.importers.provider_directory.normalization.fhir_resources import _identifier_value as _identifier_value
from process.importers.provider_directory.normalization.fhir_resources import _tin as _tin
from process.importers.provider_directory.normalization.payer_overrides import (
    cigna as cigna,
)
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
from process.importers.provider_directory.orchestration import (
    _address_overlay_index_name as _address_overlay_index_name,
)
from process.importers.provider_directory.orchestration import run_provider_directory_fhir_command
from process.importers.provider_directory.orchestration import (
    run_provider_directory_fhir_data as _run_provider_directory_fhir_data_impl,
)
from process.importers.provider_directory.orchestration.address_overlay_publish import (
    _clean_address_overlay_components as _clean_address_overlay_components,
)
from process.importers.provider_directory.orchestration.address_overlay_publish import overlay_batch as overlay_batch
from process.importers.provider_directory.orchestration.dataset_rehydrate import (
    DEFAULT_DATASET_REHYDRATE_BATCH_SIZE as DEFAULT_DATASET_REHYDRATE_BATCH_SIZE,
)
from process.importers.provider_directory.orchestration.dataset_rehydrate import (
    uhc_publication_identity as uhc_publication_identity,
)
from process.importers.provider_directory.orchestration.run_import_stage import (
    stage2_progress as stage2_progress,
)
from process.importers.provider_directory.orchestration.worker_lifecycle import (
    _apply_provider_directory_refresh_preset as _apply_provider_directory_refresh_preset,
)
from process.importers.provider_directory.pagination import (
    DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS,
    DEFAULT_RESOURCES,
    DEFAULT_STREAM_BATCH_SIZE,
    NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE,
    SYNTHETIC_POSITION_PAGE_GUARD_VERSION,
)
from process.importers.provider_directory.pagination import EndpointDatasetCandidate as EndpointDatasetCandidate
from process.importers.provider_directory.pagination import (
    LastUpdatedCompletenessCensus as LastUpdatedCompletenessCensus,
)
from process.importers.provider_directory.pagination import LastUpdatedPartitionResume as LastUpdatedPartitionResume
from process.importers.provider_directory.projection import (
    _execute_affected_npi_insert,
    _populate_affected_npi_stage,
)
from process.importers.provider_directory.projection import (
    _gather_provider_directory_profile_tasks as _gather_provider_directory_profile_tasks,
)
from process.importers.provider_directory.projection import (
    _provider_directory_profile_build_guards as _provider_directory_profile_build_guards,
)
from process.importers.provider_directory.projection.affected_npi import (
    profile_payload_custody as profile_payload_custody,
)
from process.importers.provider_directory.projection.evidence_batch import profile_owned_wal as profile_owned_wal
from process.importers.provider_directory.projection.evidence_batch import (
    profile_statement_wal as profile_statement_wal,
)
from process.importers.provider_directory.publication import ENDPOINT_DATASET_PUBLISHED as ENDPOINT_DATASET_PUBLISHED
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    _ProviderDirectoryProfileSourceContext,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryPreparedArtifactStage as ProviderDirectoryPreparedArtifactStage,
)
from process.importers.provider_directory.publication import _identity_hash as _identity_hash
from process.importers.provider_directory.publication import _stable_identity_json as _stable_identity_json
from process.importers.provider_directory.reverse_lookup import UHC_NAME_ROOT_ALPHABET as UHC_NAME_ROOT_ALPHABET
from process.importers.provider_directory.reverse_lookup import UHC_TEXT_SEARCH_ALPHABET as UHC_TEXT_SEARCH_ALPHABET
from process.importers.provider_directory.reverse_lookup import FHIRAcquisitionContext as FHIRAcquisitionContext
from process.importers.provider_directory.reverse_lookup import _build_partition_config as _build_partition_config
from process.importers.provider_directory.reverse_lookup import (
    _uhc_partition_checkpoint_type as _uhc_partition_checkpoint_type,
)
from process.importers.provider_directory.reverse_lookup import _uhc_partition_identity as _uhc_partition_identity
from process.importers.provider_directory.reverse_lookup.partition_config import capped_partition as capped_partition
from process.importers.provider_directory.reverse_lookup.partition_config import leaf_census as leaf_census
from process.importers.provider_directory.reverse_lookup.partitions import (
    postal_checkpoint as postal_checkpoint,
)
from process.importers.provider_directory.sql_templates import (
    AETNA_PROVIDER_DIRECTORY_DATA_BASE,
    CARESOURCE_PROVIDER_DIRECTORY_BASE,
    CIGNA_PROVIDER_DIRECTORY_BASE,
    CONTRA_COSTA_PROVIDER_DIRECTORY_BASE,
    DEVOTED_PROVIDER_DIRECTORY_BASE,
    HAP_PROVIDER_DIRECTORY_BASE,
    HUMANA_PROVIDER_DIRECTORY_BASE,
    IEHP_PROVIDER_DIRECTORY_BASE,
    MOLINA_PROVIDER_DIRECTORY_BASE,
    TMHP_PROVIDER_DIRECTORY_BASE,
    UHC_PROVIDER_DIRECTORY_BASE,
    _q,
    _qt,
    _unscoped_qt,
)
from process.importers.provider_directory.sql_templates import (
    ENDPOINT_DATASET_SUPERSEDED as ENDPOINT_DATASET_SUPERSEDED,
)
from process.importers.provider_directory.sql_templates import ENDPOINT_DATASET_VALIDATED as ENDPOINT_DATASET_VALIDATED
from process.importers.provider_directory.sql_templates import RESOURCE_MODELS_BY_TYPE as RESOURCE_MODELS_BY_TYPE
from process.importers.provider_directory.sql_templates import (
    SEMANTIC_PROJECTION_AS_OF_METADATA_KEY as SEMANTIC_PROJECTION_AS_OF_METADATA_KEY,
)
from process.importers.provider_directory.sql_templates import UHC_SUPPORTED_RESOURCES as UHC_SUPPORTED_RESOURCES
from process.importers.provider_directory.sql_templates import _schema as _schema
from process.importers.provider_directory.sql_templates.expressions import SQLAlchemyJSON as SQLAlchemyJSON
from process.importers.provider_directory.sql_templates.expressions import source_adapters as source_adapters
from process.importers.provider_directory.sql_templates.payer_constants import highmark as highmark
from process.importers.provider_directory.sql_templates.payer_constants import humana as humana
from process.importers.provider_directory.sql_templates.payer_constants import kaiser as kaiser
from process.importers.provider_directory.sql_templates.payer_constants import pacificsource as pacificsource
from process.importers.provider_directory.sql_templates.payer_constants import selecthealth as selecthealth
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
    CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD as CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD as CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD as CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_CONTRACT_FIELD as CURRENT_VERSION_CENSUS_CONTRACT_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD as CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD as CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD as CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_START_URLS_FIELD as CURRENT_VERSION_CENSUS_START_URLS_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD as CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD,
)
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD as CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD,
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
from process.provider_directory_fhir_root_policy import (
    REVIEWED_ROOT_POLICY_METADATA_KEY as REVIEWED_ROOT_POLICY_METADATA_KEY,
)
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
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY as PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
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
from process.provider_directory_resource_hash import (
    RESOURCE_HASH_CONTRACT_METADATA_KEY as RESOURCE_HASH_CONTRACT_METADATA_KEY,
)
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
    MICHIGAN_PROVIDER_DIRECTORY_BASE as MICHIGAN_PROVIDER_DIRECTORY_BASE,
)
from process.provider_directory_source_coverage import (
    MICHIGAN_SUPPORTED_RESOURCES as MICHIGAN_SUPPORTED_RESOURCES,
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
from process.provider_directory_source_summary import SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID
from process.provider_directory_source_summary import SOURCE_SUMMARY_METADATA_KEY as SOURCE_SUMMARY_METADATA_KEY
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
    PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY as PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
)
from process.uhc_final_publication_contract import (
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

_COMPAT_REEXPORT_PACKAGES = (
    _compat_packages.acquisition,
    _compat_packages.artifact_sql,
    _compat_packages.artifacts,
    _compat_packages.bulk_export,
    _compat_packages.candidate_seeds,
    _compat_packages.capacity,
    _compat_packages.endpoint_verification,
    _compat_packages.ingestion,
    _compat_packages.normalization,
    _compat_packages.options,
    _compat_packages.orchestration,
    _compat_packages.pagination,
    _compat_packages.projection,
    _compat_packages.publication,
    _compat_packages.reverse_lookup,
    _compat_packages.sql_templates,
)
_EXCLUDED_PACKAGE_REEXPORTS = frozenset(
    {
        "_GroupImportState",
        "_OrchestrationRunConfig",
        "_ResolvedSeedCatalog",
        "_ResourceFetchState",
        "_ResourceImportState",
        "_cleanup_seed_tempdirs",
        "_clear_partial_progress",
        "_dispatch_post_seen_early_mode",
        "_dispatch_pre_seen_early_mode",
        "_make_stage2_callback",
        "_maybe_report_partial_progress",
        "_merge_counts",
        "_merge_resource_stats",
        "_merge_retry_not_before",
        "_parse_orchestration_run_config",
        "_prepare_and_seed_run_sources",
        "_report_import_progress",
        "_resolve_seed_catalog_rows",
        "_run_probe_and_import_stages",
        "_validate_census_run_config",
        "_validate_import_request",
        "cancel_prefetched_page",
        "import_one_group",
        "import_resources",
        "prepare_resource_fetch",
        "process_single_resource_page",
        "run_provider_directory_fhir_data",
    }
)


def _build_compat_reexports() -> dict[str, Any]:
    """Collect extracted importer subpackage exports for PEP 562 facade lookup."""
    exports_by_name: dict[str, Any] = {}
    for package in _COMPAT_REEXPORT_PACKAGES:
        for symbol_name in getattr(package, "__all__", ()):
            if symbol_name in _EXCLUDED_PACKAGE_REEXPORTS:
                continue
            if symbol_name in exports_by_name:
                raise RuntimeError(f"Duplicate provider_directory_fhir compat export: {symbol_name}")
            exports_by_name[symbol_name] = getattr(package, symbol_name)
    return exports_by_name


_COMPAT_REEXPORTS: dict[str, Any] = _build_compat_reexports()


def __getattr__(name: str) -> Any:
    """Resolve extracted importer compatibility exports without injecting module globals."""
    if name in _COMPAT_REEXPORTS:
        return _COMPAT_REEXPORTS[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """Expose both explicit and PEP 562 compatibility exports to introspection."""
    return sorted(set(globals()) | set(_COMPAT_REEXPORTS))


DEFAULT_SEED_DB_URL = "https://raw.githubusercontent.com/hltiunn/provider-directory-db/main/data/provider_directory.db"
LOGGER = logging.getLogger(__name__)
MAX_FHIR_JSON_BODY_BYTES = 20 * 1024 * 1024
READ_CHUNK_BYTES = 256 * 1024
DEFAULT_MAX_PAGE_COUNT = 1000
INDEPENDENCE_TIMESTAMP_RECOVERY_RESOURCES = frozenset({"HealthcareService", "Organization", "PractitionerRole"})
MIN_CREDIBLE_PROVIDER_AGE_YEARS = 18
MAX_CREDIBLE_PROVIDER_AGE_YEARS = 100
FHIR_RESOURCE_PATH_SEGMENTS = frozenset(resource_type.lower() for resource_type in DEFAULT_RESOURCES)
FHIR_RESOURCE_TEMPLATE_PATH_SEGMENTS = frozenset(("{resource}", "%7bresource%7d", "[parameters]", "%5bparameters%5d"))
FHIR_BASE_TRAILING_PATH_SEGMENTS = frozenset({"provider-directory", "providerdirectory"})


PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_VIEW = "provider_directory_address_corroboration"
PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE = "provider_directory_network_catalog"
PROVIDER_DIRECTORY_NETWORK_CATALOG_STAGE_PREFIX = "provider_directory_network_catalog_stage"
PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE = "provider_directory_dataset_network_plan"
PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE = "provider_directory_dataset_insurance_plan"
PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE = "provider_directory_dataset_affiliation_organization"
PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_VERSION = 1
PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_VERSION = 1
PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE = "provider_directory_import_seen"
PROVIDER_DIRECTORY_IMPORT_SEEN_STAGE_PREFIX = "provider_directory_import_seen_stage"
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
PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_SOURCE_BIT = 128
PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_PRIORITY = 6
PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_STAGE_PREFIX = "provider_directory_location_archive_stage"
PROVIDER_DIRECTORY_OPENADDRESSES_TABLE = "openaddresses_geocode"
DEFAULT_PROVIDER_DIRECTORY_OPENADDRESSES_COORD_TOLERANCE = 0.0005
USER_AGENT = "HealthPortaProviderDirectoryImporter/0.1 (+https://app.healthporta.com)"
ZIP5_RE = re.compile(r"(?<!\d)(\d{5})(?:-\d{4})?(?!\d)")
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
PROVIDER_DIRECTORY_ACQUISITION_CLASSIFICATIONS = frozenset({"acquisition", "bulk_acquisition"})
PROVIDER_DIRECTORY_CATALOG_RETENTION_CLASSIFICATIONS = frozenset(
    {*PROVIDER_DIRECTORY_ACQUISITION_CLASSIFICATIONS, "manual_acquisition"}
)
URL_IN_TEXT_RE = re.compile(r"https?://[^\s<>\"')]+", re.IGNORECASE)
ALOHR_GRAPHQL_URL = "https://api.esante.us/graphql"
ALOHR_TENANT_ID = "alohr"
ALOHR_PROVIDER_CHECKPOINT_RESOURCE = "ALOHRGraphQLProvider"
ALOHR_ORGANIZATION_CHECKPOINT_RESOURCE = "ALOHRGraphQLOrganization"
ALOHR_PROVIDER_GRAPHQL_ROOT = "providers"
ALOHR_PROVIDER_GRAPHQL_ITEM_ROOT = "providers"
ALOHR_ORGANIZATION_GRAPHQL_ROOT = "providerOrgs"
ALOHR_ORGANIZATION_GRAPHQL_ITEM_ROOT = "providerOrganizations"
AETNA_PROVIDER_DIRECTORY_BASE = "https://apif1.aetna.com/fhir/v1/providerdirectory"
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
CIGNA_EXPECTED_NONEMPTY_RESOURCES = frozenset(
    resource_type for resource_type in DEFAULT_RESOURCES if resource_type != "Endpoint"
)
REST_PAGE_PREFETCH_PILOT_API_BASES = frozenset({CIGNA_PROVIDER_DIRECTORY_BASE, christus.API_BASE})
CIGNA_UNEXPECTED_EMPTY_RESOURCE_ERROR = "cigna_expected_nonempty_resource_returned_zero_rows"
CIGNA_EMPTY_COLLECTION_RETRY_DELAYS_SECONDS = (15.0, 30.0, 60.0, 120.0)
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
CONTRA_COSTA_PROVIDER_DIRECTORY_METADATA_URL = f"{CONTRA_COSTA_PROVIDER_DIRECTORY_BASE}/metadata"
HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_BASE = "https://providerfhirapi.healthpartnersplans.com"
HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_METADATA_URL = f"{HEALTH_PARTNERS_PLANS_PROVIDER_DIRECTORY_BASE}/metadata"
HAP_PROVIDER_DIRECTORY_DOC_URL = "https://api.hap.org/providerdirectoryapi"
HAP_PROVIDER_DIRECTORY_METADATA_URL = f"{HAP_PROVIDER_DIRECTORY_BASE}/metadata"
HAP_BLOCKED_PAGINATION_HOST = "fhir-prov-dir-r4.api.hap.org"
UHC_INTEROPERABILITY_APIS_URL = "https://www.uhc.com/legal/interoperability-apis"
UHC_PROVIDER_DIRECTORY_METADATA_URL = f"{UHC_PROVIDER_DIRECTORY_BASE}/metadata"
HUMANA_PROVIDER_DIRECTORY_METADATA_URL = f"{HUMANA_PROVIDER_DIRECTORY_BASE}/metadata"
IEHP_PROVIDER_DIRECTORY_METADATA_URL = f"{IEHP_PROVIDER_DIRECTORY_BASE}/metadata"
MOLINA_DEVELOPER_PORTAL_URL = "https://developer.interop.molinahealthcare.com"
MOLINA_PROVIDER_DIRECTORY_METADATA_URL = f"{MOLINA_PROVIDER_DIRECTORY_BASE}/metadata"
MOLINA_PAGINATION_HOST = molina.PAGINATION_HOST
TMHP_PROVIDER_DIRECTORY_METADATA_URL = f"{TMHP_PROVIDER_DIRECTORY_BASE}/metadata"
NEBRASKA_DHHS_PROVIDER_DIRECTORY_METADATA_URL = f"{NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE}/metadata"
EL_DORADO_COUNTY_DEVELOPER_RESOURCES_URL = (
    "https://www.eldoradocounty.ca.gov/Health-Well-Being/Behavioral-Health/Behavioral-Health-Resources"
)
REVIEWED_PRACTITIONER_ROLE_TIMEOUT_BASE = DEVOTED_PROVIDER_DIRECTORY_BASE
REVIEWED_PRACTITIONER_ROLE_TIMEOUT_MIN_SECONDS = 300
CAPITAL_BLUE_CROSS_PROVIDER_DIRECTORY_BASE = "https://providerdirectory-api.capbluecross.com/r4"
REVIEWED_PROVIDER_DIRECTORY_CANDIDATE_SOURCE = "healthporta-reviewed-provider-directory-candidate"
PUBLIC_DIRECTORY_SEVEN_RESOURCES = tuple(
    resource_type for resource_type in DEFAULT_RESOURCES if resource_type != "Endpoint"
)
SCAN_DEVELOPER_PORTAL_URL = "https://developer.scanhealthplan.com"
SCAN_PROVIDER_DIRECTORY_BASE = "https://providerdirectory.scanhealthplan.com"
SCAN_PROVIDER_DIRECTORY_DOC_URL = "https://developer.scanhealthplan.com/default/documentation/providerdirectory"
SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_ERROR = "scan_practitioner_role_requires_reverse_lookup"
SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_RESOURCES = ("Practitioner", "Organization", "Location")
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

IOWA_MEDICAID_EXPECTED_NONEMPTY_RESOURCES = frozenset({"Organization", "Practitioner", "PractitionerRole"})
PRACTITIONER_ROLE_ZERO_RETRY_REASON = "zero_practitioner_role_with_practitioner_and_location_rows"
PRACTITIONER_ROLE_ZERO_RETRY_EMPTY_ERROR = "suspicious_zero_practitioner_role_rows_after_retry"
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
REQUESTED_SOURCE_IMPORT_EMPTY_ERROR = "provider_directory_requested_sources_not_selected_for_resource_import"
ENDPOINT_DATASET_ACQUIRING = "acquiring"
ENDPOINT_DATASET_INCOMPLETE = "incomplete"
ENDPOINT_DATASET_FAILED = "failed"
PROVIDER_DIRECTORY_TWIN_ROOT_PENDING = "pending_two_matching_exhaustive_acquisitions"
PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED = "verified_two_matching_exhaustive_acquisitions"
PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING = "pending_two_matching_reviewed_subset_acquisitions"
PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED = "verified_two_matching_reviewed_subset_acquisitions"
PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY = "provider_directory_verification_campaign_id"
PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY = "provider_directory_configured_endpoint_id"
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
TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY = "verification_campaign_id"
TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY = "verification_source_scope_hash"
TWIN_ROOT_VERIFICATION_ROLE_KEY = "verification_role"
TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY = "verification_baseline_dataset_id"
TWIN_ROOT_BASELINE_CANDIDATE_ROLE = "baseline_candidate"
TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE = "verification_candidate"
TWIN_ROOT_VERIFICATION_SCOPE_VERSION = "provider-directory-twin-root-acquisition-contract-v2"
FHIR_CONTINUATION_QUERY_NAMES = source_selection.FHIR_CONTINUATION_QUERY_NAMES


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

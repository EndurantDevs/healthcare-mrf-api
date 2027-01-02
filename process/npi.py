# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compatibility facade and ARQ worker entry points for the canonical NPI importer."""

from __future__ import annotations

import asyncio as asyncio
import datetime
import glob as glob
import hashlib as hashlib
import os
import re as re
import tempfile as tempfile
import time as time
import uuid as uuid
from typing import Any

import pytz as pytz
from aiocsv import AsyncDictReader as AsyncDictReader
from aiofile import async_open as async_open
from arq.connections import RedisSettings as RedisSettings
from asyncpg import DuplicateTableError
from dateutil.parser import parse as parse_date
from sqlalchemy import func as func
from sqlalchemy import select as select

from db.maintenance import has_matching_primary_key
from db.models import (
    AddressArchive,
    NPIAddress,
    NPIData,
    NPIDataOtherIdentifier,
    NPIDataTaxonomy,
    NPIDataTaxonomyGroup,
    NPIPhoneStaffing,
    db,
)
from process import nppes_public_evidence_catalog as nppes_catalog
from process import provider_directory_generic_source_policy as source_policy
from process import provider_geo_search as provider_geo_search
from process.control_cancel import raise_if_cancelled as raise_if_cancelled
from process.control_lifecycle import (
    suppress_control_run_heartbeat_persistence as suppress_control_run_heartbeat_persistence,
)
from process.entity_address_cutover_contract import (
    lock_live_serving_relations as lock_live_serving_relations,
)
from process.entity_address_cutover_contract import (
    wait_for_publication_lock as wait_for_publication_lock,
)
from process.ext.address_canon import (
    address_key_v1 as address_key_v1,
)
from process.ext.address_canon import (
    archive_table_name as archive_table_name,
)
from process.ext.address_canon import (
    resolve_into_archive as resolve_into_archive,
)
from process.ext.address_canon import (
    source_enabled as source_enabled,
)
from process.ext.address_canon import (
    stamp_address_keys as stamp_address_keys,
)
from process.ext.address_fast import canonicalize_batch as canonicalize_address_batch
from process.ext.address_format import ADDRESS_FORMAT_FUNCTION as ADDRESS_FORMAT_FUNCTION
from process.ext.archive import unzip as unzip
from process.ext.contact_canon import canonicalize_batch as canonicalize_contact_batch
from process.ext.utils import (
    download_it as download_it,
)
from process.ext.utils import (
    download_it_and_save as download_it_and_save,
)
from process.ext.utils import (
    ensure_database,
    my_init_db,
)
from process.ext.utils import (
    make_class as make_class,
)
from process.ext.utils import (
    print_time_info as print_time_info,
)
from process.ext.utils import (
    push_objects as push_objects,
)
from process.ext.utils import (
    return_checksum as return_checksum,
)
from process.importers.npi.constants import (
    _NPI_CONTROL_ATTEMPT_ID_KEY as _NPI_CONTROL_ATTEMPT_ID_KEY,
)
from process.importers.npi.constants import (
    _NPI_CONTROL_ATTEMPT_STARTED_AT_KEY as _NPI_CONTROL_ATTEMPT_STARTED_AT_KEY,
)
from process.importers.npi.constants import (
    _NPI_CONTROL_COMMITTED_FINISHED_AT_KEY as _NPI_CONTROL_COMMITTED_FINISHED_AT_KEY,
)
from process.importers.npi.constants import (
    _NPI_CONTROL_COMMITTED_HEARTBEAT_AT_KEY as _NPI_CONTROL_COMMITTED_HEARTBEAT_AT_KEY,
)
from process.importers.npi.constants import (
    _NPI_CONTROL_COMMITTED_RESULT_KEY as _NPI_CONTROL_COMMITTED_RESULT_KEY,
)
from process.importers.npi.constants import (
    _NPI_CONTROL_TERMINAL_COMMITTED_KEY as _NPI_CONTROL_TERMINAL_COMMITTED_KEY,
)
from process.importers.npi.constants import (
    _NPI_IMPORT_LEASE_DOMAIN as _NPI_IMPORT_LEASE_DOMAIN,
)
from process.importers.npi.constants import (
    _NPI_IMPORT_LEASE_KEY as _NPI_IMPORT_LEASE_KEY,
)
from process.importers.npi.constants import (
    _NPI_PENDING_SAVE_TASKS_KEY as _NPI_PENDING_SAVE_TASKS_KEY,
)
from process.importers.npi.constants import (
    _NPI_PRIOR_DATES_SNAPSHOT_KEY as _NPI_PRIOR_DATES_SNAPSHOT_KEY,
)
from process.importers.npi.constants import (
    _NPI_PRIVATE_SOURCE_FIELDS as _NPI_PRIVATE_SOURCE_FIELDS,
)
from process.importers.npi.constants import (
    _NPI_STAGING_CLASSES as _NPI_STAGING_CLASSES,
)
from process.importers.npi.constants import (
    _NPPES_EVIDENCE_CONFIG_KEY,
    _archived_identifier,
    _env_positive_int,
    _has_npi_input_table,
    _is_environment_enabled,
    _is_nucc_required_for_npi,
    _is_postgis_required_for_index,
    _npi_input_relation,
    _npi_staging_model,
    _NpiImportLease,
    _postgres_identifier,
    _runtime_db_schema,
    is_test_mode,
    latin_pattern,
)
from process.importers.npi.constants import (
    _NPPES_EVIDENCE_METRICS_KEY as _NPPES_EVIDENCE_METRICS_KEY,
)
from process.importers.npi.constants import (
    _NPPES_EVIDENCE_RECEIPT_KEY as _NPPES_EVIDENCE_RECEIPT_KEY,
)
from process.importers.npi.constants import (
    ADDRESS_KEY_MISMATCH_MESSAGE as ADDRESS_KEY_MISMATCH_MESSAGE,
)
from process.importers.npi.constants import (
    DEFAULT_ADDRESS_ARCHIVE_CUTOVER as DEFAULT_ADDRESS_ARCHIVE_CUTOVER,
)
from process.importers.npi.constants import (
    DEFAULT_ADDRESS_CANON_NPI_SHARDS as DEFAULT_ADDRESS_CANON_NPI_SHARDS,
)
from process.importers.npi.constants import (
    DEFAULT_NPI_MAX_PENDING_SAVE_TASKS as DEFAULT_NPI_MAX_PENDING_SAVE_TASKS,
)
from process.importers.npi.constants import (
    DEFAULT_NPI_REQUIRE_NUCC as DEFAULT_NPI_REQUIRE_NUCC,
)
from process.importers.npi.constants import (
    DEFAULT_NPI_REQUIRE_NUCC_IN_TEST as DEFAULT_NPI_REQUIRE_NUCC_IN_TEST,
)
from process.importers.npi.constants import (
    NPI_QUEUE_NAME as NPI_QUEUE_NAME,
)
from process.importers.npi.constants import (
    POSTGRES_IDENTIFIER_MAX_LENGTH as POSTGRES_IDENTIFIER_MAX_LENGTH,
)
from process.importers.npi.constants import (
    POSTGRES_IDENTIFIER_RE as POSTGRES_IDENTIFIER_RE,
)
from process.importers.npi.constants import (
    TEST_NPI_MAX_FILES as TEST_NPI_MAX_FILES,
)
from process.importers.npi.constants import (
    TEST_NPI_OTHER_ROWS as TEST_NPI_OTHER_ROWS,
)
from process.importers.npi.constants import (
    TEST_NPI_ROWS as TEST_NPI_ROWS,
)
from process.importers.npi.constants import (
    TEST_NPI_SECONDARY_ROWS as TEST_NPI_SECONDARY_ROWS,
)
from process.importers.npi.constants import (
    NPIPrerequisiteError as NPIPrerequisiteError,
)
from process.importers.npi.enrichment import (
    _do_business_as_clear_sql as _do_business_as_clear_sql,
)
from process.importers.npi.enrichment import (
    _do_business_as_update_sql as _do_business_as_update_sql,
)
from process.importers.npi.enrichment import (
    _is_phone_staffing_ready as _is_phone_staffing_ready,
)
from process.importers.npi.enrichment import (
    _resolve_npi_archive_once as _resolve_npi_archive_once,
)
from process.importers.npi.enrichment import (
    rebuild_phone_staffing_table as rebuild_phone_staffing_table,
)
from process.importers.npi.enrichment import (
    refresh_do_business_as as refresh_do_business_as,
)
from process.importers.npi.enrichment import (
    refresh_npi_search_taxonomy_codes as refresh_npi_search_taxonomy_codes,
)
from process.importers.npi.enrichment import (
    refresh_taxonomy_arrays as refresh_taxonomy_arrays,
)
from process.importers.npi.enrichment import (
    resolve_npi_address_archive as resolve_npi_address_archive,
)
from process.importers.npi.enrichment import (
    validate_npi_search_taxonomy_projection as validate_npi_search_taxonomy_projection,
)
from process.importers.npi.evidence import (
    _assert_nppes_canonical_ready as _assert_nppes_canonical_ready,
)
from process.importers.npi.evidence import (
    _assert_nppes_canonical_stage_parity as _assert_nppes_canonical_stage_parity,
)
from process.importers.npi.evidence import (
    _assert_nppes_postgres_runtime as _assert_nppes_postgres_runtime,
)
from process.importers.npi.evidence import (
    _assert_nppes_storage_catalog as _assert_nppes_storage_catalog,
)
from process.importers.npi.evidence import (
    _assert_nucc_ready as _assert_nucc_ready,
)
from process.importers.npi.evidence import (
    _collect_nppes_npi_set as _collect_nppes_npi_set,
)
from process.importers.npi.evidence import (
    _ensure_required_extensions,
)
from process.importers.npi.evidence import (
    _is_nppes_parity_zero as _is_nppes_parity_zero,
)
from process.importers.npi.evidence import (
    _nppes_canonical_parity_query as _nppes_canonical_parity_query,
)
from process.importers.npi.evidence import (
    _nppes_evidence_metrics as _nppes_evidence_metrics,
)
from process.importers.npi.evidence import (
    _nppes_evidence_runtime_config as _nppes_evidence_runtime_config,
)
from process.importers.npi.evidence import (
    _nppes_member_union as _nppes_member_union,
)
from process.importers.npi.evidence import (
    _open_nppes_source as _open_nppes_source,
)
from process.importers.npi.evidence import (
    _required_nppes_evidence_receipt as _required_nppes_evidence_receipt,
)
from process.importers.npi.finalize import (
    _archive_npi_index as _archive_npi_index,
)
from process.importers.npi.finalize import (
    _canonical_publication_import_date as _canonical_publication_import_date,
)
from process.importers.npi.finalize import (
    _canonical_publication_row_counts as _canonical_publication_row_counts,
)
from process.importers.npi.finalize import (
    _emit_npi_shutdown_progress as _emit_npi_shutdown_progress,
)
from process.importers.npi.finalize import (
    _install_npi_committed_control_state as _install_npi_committed_control_state,
)
from process.importers.npi.finalize import (
    _install_npi_postseal_guards as _install_npi_postseal_guards,
)
from process.importers.npi.finalize import (
    _load_npi_commit_on_fresh_connection as _load_npi_commit_on_fresh_connection,
)
from process.importers.npi.finalize import (
    _lock_npi_publication_relations as _lock_npi_publication_relations,
)
from process.importers.npi.finalize import (
    _npi_publication_transaction as _npi_publication_transaction,
)
from process.importers.npi.finalize import (
    _npi_shutdown_timing as _npi_shutdown_timing,
)
from process.importers.npi.finalize import (
    _print_time_info_best_effort as _print_time_info_best_effort,
)
from process.importers.npi.finalize import (
    _reconcile_npi_commit_after_error as _reconcile_npi_commit_after_error,
)
from process.importers.npi.finalize import (
    _required_npi_control_attempt as _required_npi_control_attempt,
)
from process.importers.npi.finalize import (
    _rotate_npi_canonical_table as _rotate_npi_canonical_table,
)
from process.importers.npi.finalize import (
    run_npi_finalize_attempt as _run_npi_finalize_attempt,
)
from process.importers.npi.ingest import (
    run_npi_import_attempt as _run_npi_import_attempt,
)
from process.importers.npi.lease import (
    _acquire_npi_import_lease as _acquire_npi_import_lease,
)
from process.importers.npi.lease import (
    _assert_npi_import_lease as _assert_npi_import_lease,
)
from process.importers.npi.lease import (
    _cancel_npi_save_tasks as _cancel_npi_save_tasks,
)
from process.importers.npi.lease import (
    _drain_npi_save_tasks as _drain_npi_save_tasks,
)
from process.importers.npi.lease import (
    _drop_owned_prior_dates_snapshot as _drop_owned_prior_dates_snapshot,
)
from process.importers.npi.lease import (
    _reclaim_abandoned_prior_dates_snapshots as _reclaim_abandoned_prior_dates_snapshots,
)
from process.importers.npi.lease import (
    _release_lease_after_process_failure,
    _release_lease_after_shutdown,
)
from process.importers.npi.lease import (
    _release_npi_import_lease as _release_npi_import_lease,
)
from process.importers.npi.lease import (
    _suppress_lease_manager_exit as _suppress_lease_manager_exit,
)
from process.importers.npi.staging_rows import (
    _attach_all_npi_address_keys as _attach_all_npi_address_keys,
)
from process.importers.npi.staging_rows import (
    _attach_npi_address_key as _attach_npi_address_key,
)
from process.importers.npi.staging_rows import (
    _attach_npi_contact_fields as _attach_npi_contact_fields,
)
from process.importers.npi.staging_rows import (
    _is_address_key_mismatch_error as _is_address_key_mismatch_error,
)
from process.importers.npi.staging_rows import (
    _load_nucc_taxonomy_int_code_map as _load_nucc_taxonomy_int_code_map,
)
from process.importers.npi.staging_rows import (
    _npi_address_canon_row as _npi_address_canon_row,
)
from process.importers.npi.staging_rows import (
    _npi_contact_canon_row as _npi_contact_canon_row,
)
from process.importers.npi.staging_rows import (
    _npi_record_from_source_row as _npi_record_from_source_row,
)
from process.importers.npi.staging_rows import (
    _prepare_npi_address_rows as _prepare_npi_address_rows,
)
from process.importers.npi.staging_rows import (
    _prepare_npi_staging as _prepare_npi_staging,
)
from process.importers.npi.staging_rows import (
    _taxonomy_array_from_npi_row as _taxonomy_array_from_npi_row,
)
from process.importers.npi.staging_rows import (
    process_npi_chunk as process_npi_chunk,
)
from process.importers.npi.staging_rows import (
    save_npi_data as save_npi_data,
)
from process.live_progress import enqueue_live_progress as enqueue_live_progress
from process.npi_address_dates import (
    PriorAddressDatePreserveOptions as PriorAddressDatePreserveOptions,
)
from process.npi_address_dates import (
    _preserve_staged_npi_address_dates as _preserve_staged_npi_address_dates,
)
from process.npi_address_dates import (
    preserve_unchanged_npi_address_dates_sql as preserve_unchanged_npi_address_dates_sql,
)
from process.npi_address_dates import (
    snapshot_prior_npi_addresses_sql as snapshot_prior_npi_addresses_sql,
)
from process.npi_canonical_publication import (
    NPI_CANONICAL_TABLES as NPI_CANONICAL_TABLES,
)
from process.npi_canonical_publication import (
    NpiCanonicalPublicationInput as NpiCanonicalPublicationInput,
)
from process.npi_canonical_publication import (
    publication_error as publication_error,
)
from process.npi_canonical_publication import (
    receipt_metrics as npi_publication_metrics,
)
from process.npi_canonical_publication_store import (
    NpiCanonicalPublicationCommit as NpiCanonicalPublicationCommit,
)
from process.npi_canonical_publication_store import (
    canonical_relation_oids as canonical_relation_oids,
)
from process.npi_canonical_publication_store import (
    has_settled_npi_publication as has_settled_npi_publication,
)
from process.npi_canonical_publication_store import (
    insert_npi_publication_receipt as insert_npi_publication_receipt,
)
from process.npi_canonical_publication_store import (
    load_committed_npi_publication as load_committed_npi_publication,
)
from process.npi_canonical_publication_store import (
    lock_npi_publication_attempt as lock_npi_publication_attempt,
)
from process.npi_canonical_publication_store import (
    mark_npi_publication_succeeded as mark_npi_publication_succeeded,
)
from process.npi_result_generation import (
    install_npi_result_revision_guards as install_npi_result_revision_guards,
)
from process.npi_result_generation import (
    publish_local_npi_result_generation as publish_local_npi_result_generation,
)
from process.npi_unreceipted_publication import (
    commit_unreceipted_npi_publication as commit_unreceipted_npi_publication,
)
from process.npi_unreceipted_publication import (
    load_unreceipted_npi_commit as load_unreceipted_npi_commit,
)
from process.nppes_public_evidence_chain_rows import (
    CHAIN_ARCHIVE_COLUMNS as CHAIN_ARCHIVE_COLUMNS,
)
from process.nppes_public_evidence_chain_rows import (
    build_nppes_chain_storage_rows as build_nppes_chain_storage_rows,
)
from process.nppes_public_evidence_chain_rows import (
    chain_archive_values as chain_archive_values,
)
from process.nppes_public_evidence_import import (
    NppesEvidenceRuntimeConfig as NppesEvidenceRuntimeConfig,
)
from process.nppes_public_evidence_import import (
    import_nppes_public_evidence_chain as import_nppes_public_evidence_chain,
)
from process.nppes_public_evidence_import import (
    materialize_prepared_nppes_archive as materialize_prepared_nppes_archive,
)
from process.nppes_public_evidence_import import (
    open_verified_nppes_legacy_text as open_verified_nppes_legacy_text,
)
from process.nppes_public_evidence_import import (
    prepare_nppes_release_chain as prepare_nppes_release_chain,
)
from process.nppes_public_evidence_import import (
    resolve_nppes_evidence_runtime_config as resolve_nppes_evidence_runtime_config,
)
from process.nppes_public_evidence_import import (
    validate_nppes_public_evidence_chain_receipt as validate_nppes_public_evidence_chain_receipt,
)
from process.nppes_public_evidence_listing import (
    listed_nppes_archive_names as listed_nppes_archive_names,
)
from process.nppes_public_evidence_scratch import (
    assert_nppes_scratch_capacity as assert_nppes_scratch_capacity,
)
from process.nppes_public_evidence_scratch import (
    resolve_nppes_scratch_root as resolve_nppes_scratch_root,
)
from process.nppes_public_evidence_storage import (
    resolve_nppes_chain_families as resolve_nppes_chain_families,
)
from process.openaddresses import (
    refresh_archive_geocodes_from_openaddresses_sharded as refresh_archive_geocodes_from_openaddresses_sharded,
)
from process.procedure_taxonomy_signals import (
    mark_procedure_taxonomy_inputs_changed as mark_procedure_taxonomy_inputs_changed,
)

try:
    import ptg2_address_canon as _native_csv
except ImportError:
    _native_csv = None

_npi_has_input_table = _has_npi_input_table
_index_requires_postgis = _is_postgis_required_for_index
_npi_requires_nucc = _is_nucc_required_for_npi

# Explicit compatibility references retained for callers and tests importing from process.npi.
_COMPATIBILITY_EXPORTS = (
    NPIAddress,
    NPIData,
    NPIDataOtherIdentifier,
    NPIDataTaxonomy,
    NPIDataTaxonomyGroup,
    NPIPhoneStaffing,
    _NpiImportLease,
    _archived_identifier,
    _env_positive_int,
    _is_environment_enabled,
    _npi_input_relation,
    _npi_staging_model,
    _postgres_identifier,
    _runtime_db_schema,
    canonicalize_address_batch,
    canonicalize_contact_batch,
    is_test_mode,
    latin_pattern,
    npi_publication_metrics,
    nppes_catalog,
    parse_date,
    source_policy,
)


@_release_lease_after_process_failure
async def execute_npi_import_attempt(ctx: dict[str, Any], task: dict[str, Any] | None = None) -> None:
    """Download and process the configured NPPES dissemination files."""
    await _run_npi_import_attempt(ctx, task)


process_data = execute_npi_import_attempt
process_data.__name__ = "process_data"


async def startup(ctx: dict[str, Any]) -> None:
    """Initialize NPI worker state and import staging tables."""
    evidence_config = resolve_nppes_evidence_runtime_config()
    await my_init_db(db)
    ctx["context"] = {}
    ctx["context"]["start"] = datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
    ctx["context"]["run"] = 0
    ctx["context"]["test_mode"] = False
    ctx["context"][_NPPES_EVIDENCE_CONFIG_KEY] = evidence_config
    await ensure_database(False)
    override_import_id = os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE")
    if override_import_id:
        ctx["import_date"] = override_import_id
    else:
        ctx["import_date"] = datetime.datetime.now().strftime("%Y%m%d")
    db_schema = _runtime_db_schema()

    await _ensure_required_extensions()
    archive_model = AddressArchive
    try:
        await db.create_table(AddressArchive.__table__, checkfirst=True)
        if (
            hasattr(AddressArchive, "__my_index_elements__")
            and AddressArchive.__my_index_elements__
            and not has_matching_primary_key(AddressArchive)
        ):
            await db.status(
                f"CREATE UNIQUE INDEX IF NOT EXISTS {archive_model.__tablename__}_idx_primary ON "
                f"{db_schema}.{archive_model.__tablename__} "
                f"({', '.join(archive_model.__my_index_elements__)});"
            )
    except DuplicateTableError:
        print(f"Address archive table {db_schema}.{archive_model.__tablename__} already exists.")
    print("Preparing done")


@_release_lease_after_shutdown
async def finalize_npi_import_attempt(ctx: dict[str, Any]) -> dict[str, Any] | None:
    """Finalize, index, validate, and atomically publish an NPI import."""
    return await _run_npi_finalize_attempt(ctx)


shutdown = finalize_npi_import_attempt
shutdown.__name__ = "shutdown"


async def main(test_mode: bool = False) -> Any:
    """Create and enqueue one controlled NPI import run."""
    if test_mode:
        raise ValueError("NPI test mode requires an isolated database and cannot use the live queue")
    from api.control_imports import create_import_run

    created_run, _ = await create_import_run(
        {
            "importer": "npi",
            "params": {},
            "triggered_by": "manual",
        }
    )
    return created_run

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reconcile admitted FHIR metadata with bounded, set-based catalog writes."""

import hashlib
import json
import logging
import re
from collections import Counter
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, nullcontext, suppress
from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
from datetime import UTC, date, datetime
from functools import partial
from time import perf_counter
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import asyncpg

from db.plan_release_storage import storage_identifier
from db.registry_fhir_catalog import (
    AUTOMATIC_NETWORKS_PER_CATALOG,
    AUTOMATIC_NETWORKS_PER_SOURCE,
    PROJECTOR_VERSION,
    SNAPSHOT_COLUMNS,
)
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.network_serving_read import resolve_network_serving_manifest
from process.registry_fhir_catalog_custody import (
    FHIRCatalogTarget,
    validate_fhir_catalog_snapshot_data,
    validate_fhir_catalog_snapshot_record,
)
from process.registry_fhir_catalog_enrichment import (
    FHIRCatalogEnrichmentContext,
    company_group_rows,
    compile_fhir_catalog_approved_maps,
    compile_fhir_catalog_enrichment_context,
    enrich_fhir_catalog_edges,
)
from process.registry_fhir_catalog_extraction import (
    FHIRCatalogExtractionError,
    FHIRCatalogOrganization,
    catalog_reference_edge,
    is_non_fhir_insurance_plan_row,
    is_non_fhir_organization_row,
    iter_fhir_catalog_encoded_batches,
    iter_fhir_catalog_pages,
    validated_fhir_catalog_subset,
)
from process.registry_fhir_catalog_fingerprints import (
    require_fhir_catalog_membership_reuse,
    select_fhir_catalog_mapping,
)
from process.registry_fhir_catalog_grant import (
    build_fhir_catalog_publication_runtime,
    fhir_catalog_admitted_current_sources,
    fhir_catalog_admitted_retained_sources,
    load_fhir_catalog_source_descriptors,
    require_fhir_catalog_company_refresh_inputs,
    verify_current_fhir_catalog_source_companies,
)
from process.registry_fhir_catalog_identity import (
    FHIRNetworkIdentityInput,
    allocate_fhir_catalog_network_ids,
    fhir_catalog_identity_stage,
)
from process.registry_fhir_catalog_network_policy import (
    automatic_network_hygiene_kind,
    automatic_network_hygiene_policy,
    automatic_network_organizations_sql,
    hygiene_reprojected_generations,
    uses_network_targets_table,
)
from process.registry_fhir_catalog_projection import (
    SourceCatalogContext,
    format_fhir_catalog_projection,
    format_fhir_catalog_relationship_projection,
)
from process.registry_fhir_catalog_publication import OPERATION, enqueue_fhir_catalog_publication
from process.registry_fhir_catalog_reference_rollup import (
    fhir_catalog_reference_workspace,
    staged_fhir_catalog_references,
    staged_plan_tier_references,
)
from process.registry_fhir_catalog_registry_reader import (
    fhir_catalog_registry_connection,
    fhir_catalog_registry_reads,
)
from process.registry_fhir_catalog_reporting import current_fhir_catalog_report
from process.registry_fhir_catalog_retained import (
    resolve_fhir_catalog_retained_sources,
    resolve_granted_fhir_catalog_sources,
    retained_fhir_catalog_read_source,
    retained_fhir_catalog_recipe,
)
from process.registry_fhir_catalog_reuse import (
    copy_matching_source_relationships,
    has_matching_copied_page_projection,
    is_reusable_published_source,
    observed_binding_selection_sql,
    reusable_candidate_relationship_count,
    verify_reusable_candidate_organizations_batch,
    verify_reusable_candidate_relationships_batch,
)
from process.registry_fhir_catalog_source_companies import collect_fhir_catalog_source_companies
from process.registry_fhir_catalog_source_producer import (
    iter_source_owned_catalog_legacy_bindings,
    open_source_owned_catalog_export,
)
from process.registry_fhir_catalog_sources import (
    FHIRCatalogSourceDisposition,
    fhir_catalog_source_generation,
    iter_fhir_catalog_sources,
    parse_fhir_catalog_source_profile,
    validate_fhir_catalog_source_descriptor,
)
from process.registry_fhir_catalog_store import DEFAULT_BYTES as STORE_DEFAULT_BYTES
from process.registry_fhir_catalog_store import (
    TABLE_COLUMNS,
    _payload_size,
    admit_catalog_preparation,
    catalog_index_pool_factory,
    catalog_snapshot_preparation,
    checkpoint_fhir_catalog_snapshot,
    copy_fhir_catalog_snapshot,
    copy_pending_fhir_observations,
    create_fhir_catalog_candidate,
    create_fhir_catalog_indexes,
    current_catalog_index_pool_factory,
    discard_fhir_catalog_candidate,
    fhir_catalog_copy_landings,
    has_catalog_snapshot_validation,
    named_catalog_preparation_roles,
    replace_fhir_catalog_relationships,
    saved_catalog_maintenance_settings,
    write_fhir_catalog_rows,
)
from process.registry_fhir_catalog_validation import canonical_json, metadata_generation, snapshot_inputs
from process.registry_fhir_catalog_validation_parallel import (
    catalog_validation_pool_factory,
    current_catalog_validation_pool_factory,
    url_worker_pool_factory,
)
from process.registry_fhir_plan_tier import (
    extraction_transform,
    needs_plan_tier_refresh,
    source_extraction_transform,
    supports_plan_tiers,
)
from process.registry_imported_effective_date import (
    _coerce_catalog_date,
    has_same_dated_catalog_inputs,
    published_date_accounting,
    resolve_stable_catalog_period_generations,
)
from process.registry_publication_consumer import consume_registry_publication_once

_LOGGER = logging.getLogger(__name__)
PAGE_ROWS = 1000
EDGE_ROWS = 2000
EDGE_PAGE_BYTES = 8 * 1024 * 1024
_EDGE_PROJECTION_ROWS = 100
_COALESCED_WRITE_ROWS = 10_000
_SURVIVING_BINDING_ANY_LIMIT = 2000
_ORG_PREFETCH_CHUNK_SIZE = 1000
_ORG_PREFETCH_BATCH_MAX_BYTES = 8 * 1024 * 1024
_ORG_PREFETCH_CACHE_MAX_ENTRIES = 20_000
_ORG_PREFETCH_CACHE_MAX_BYTES = 16 * 1024 * 1024
_PART_OF_PREFIX_RE = re.compile(r"^.*/")
_DEFAULT_ENRICH_FHIR_CATALOG_EDGES = enrich_fhir_catalog_edges
_DEFAULT_FORMAT_FHIR_CATALOG_PROJECTION = format_fhir_catalog_projection
_AUTOMATIC_NETWORKS_REMAINING = ContextVar("catalog_automatic_networks_remaining", default=None)
_CANDIDATE_PROJECTION = ContextVar("catalog_candidate_projection", default=None)
_NETWORK_TARGETS_STAGE = ContextVar("catalog_network_targets_stage", default=None)
_DEFER_CATALOG_INDEXES: ContextVar[bool] = ContextVar("catalog_defer_indexes", default=False)
_CATALOG_SOURCE_POOL = ContextVar("catalog_source_pool", default=None)
_CATALOG_LOADER_POOL_FACTORY = ContextVar("catalog_loader_pool_factory", default=None)
_PREFETCHED_ORGANIZATIONS = ContextVar("catalog_prefetched_organizations", default=None)
_EDGE_ORGANIZATION_CACHE = ContextVar("catalog_edge_organization_cache", default=None)


def _loader_index_pool_factory(config):
    return url_worker_pool_factory(getattr(config, "loader_url", None))


def _sealer_validation_pool_factory(config):
    return url_worker_pool_factory(getattr(config, "sealer_url", None))


def _snapshot(record):
    if record is None:
        return None
    snapshot_by_field = dict(record)
    for key in ("source_vector_json", "custody_json", "accounting_json"):
        if type(snapshot_by_field[key]) is str:
            snapshot_by_field[key] = json.loads(snapshot_by_field[key])
    return snapshot_by_field


async def reconcile_fhir_catalog(config, *, source_export=None, source_companies_only=False):
    """Run one catalog reconciliation and publish only its exact queued request."""
    if config.source_url is None and source_export is None:
        raise ValueError("registry_fhir_catalog_source_reader_required")
    producer_options = {"source_export": source_export} if source_export is not None else {}
    if source_companies_only:
        producer_options["source_companies_only"] = True
    async with AsyncExitStack() as resources:
        pools = []
        for url_index, url in enumerate(
            (
                config.source_url,
                config.loader_url,
                config.sealer_url,
                config.lifecycle_url,
                config.execution_url,
            )
        ):
            if url is None and not pools:
                pools.append(None)
                continue
            pool = await resources.enter_async_context(
                asyncpg.create_pool(
                    url.set(drivername="postgresql").render_as_string(hide_password=False),
                    min_size=1,
                    max_size=6 if url_index < 2 else 2,
                )
            )
            pools.append(pool)
        source_pool, loader_pool, sealer_pool, lifecycle_pool, execution_pool = pools
        runtime = build_fhir_catalog_publication_runtime(config.grant, source_pool, **producer_options)
        runtime = replace(runtime, preparation_roles=named_catalog_preparation_roles(config))
        async with loader_pool.acquire() as loader:
            await _preflight_catalog_reader(config, loader, runtime)
            lock_key = "registry-fhir-catalog:" + config.grant.control_schema
            locked = await loader.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1,0))", lock_key)
            if not locked:
                raise ValueError("registry_fhir_catalog_sync_already_running")
            try:
                snapshot, previous, accounting = await prepare_fhir_catalog_snapshot(
                    config, loader, source_pool, sealer_pool, **producer_options
                )
                if snapshot is None:
                    return {"state": "unchanged", **accounting}
                if accounting.get("preparation_state") == "handed_off":
                    return {
                        "state": "waiting_admin_freeze",
                        "metadata_generation": snapshot["metadata_generation"],
                        "candidate_id": catalog_snapshot_preparation(snapshot)["target"]["candidate_id"],
                        **accounting,
                    }
                if report := current_fhir_catalog_report():
                    report.publication_started()
                cas_by_field = {"expected_approved_revision": accounting.get("publication_approved_revision")}
                published = await _publish_catalog_snapshot(
                    config, loader, snapshot, previous, runtime, lifecycle_pool, execution_pool, **cas_by_field
                )
                return {**published, **accounting}
            finally:
                await loader.execute("SELECT pg_advisory_unlock(hashtextextended($1,0))", lock_key)


async def _preflight_catalog_reader(config, loader, runtime):
    """Read the logical registry head before source discovery."""
    async with fhir_catalog_registry_reads(loader), loader.transaction(isolation="repeatable_read", readonly=True):
        await _catalog_registry_head(loader, config.grant)


async def _publish_catalog_snapshot(
    config, loader, snapshot, previous, runtime, lifecycle_pool, execution_pool, *, expected_approved_revision=None
):
    """Queue and consume the selected validated catalog candidate."""
    command_by_field = {
        "operation": OPERATION,
        "metadata_generation": snapshot["metadata_generation"],
        "expected_metadata_generation": previous["metadata_generation"] if previous else None,
        "expected_serving_generation": snapshot["network_generation"],
        "expected_approved_revision": snapshot["metadata_approved_revision"]
        if expected_approved_revision is None
        else expected_approved_revision,
        "standing_grant_sha256": config.grant.sha256,
    }
    async with fhir_catalog_registry_reads(loader), loader.transaction(isolation="repeatable_read"):
        request = await enqueue_fhir_catalog_publication(
            loader,
            command_by_field,
            authorize_metadata=runtime.authorize_metadata,
            control_schema=config.grant.control_schema,
        )
    consumer = replace(
        config.consumer, metadata_runtime=runtime, metadata_only=True, only_request_id=UUID(request["request_id"])
    )
    if request["state"] == "completed":
        return {"state": "completed", "request_id": request["request_id"]}
    published = await consume_registry_publication_once(
        lifecycle_pool=lifecycle_pool,
        execution_pool=execution_pool,
        config=consumer,
        authorize=runtime.authorize_metadata,
    )
    if published is None:
        raise ValueError("registry_fhir_catalog_publication_in_progress")
    return published


async def _cleanup_uncheckpointed_candidate(loader, target, *, loader_role, control_schema):
    async with loader.transaction():
        await discard_fhir_catalog_candidate(loader, target, loader_role=loader_role, control_schema=control_schema)


async def prepare_fhir_catalog_snapshot(
    config, loader, source_pool, sealer_pool, *, source_export=None, source_companies_only=False
):
    """Build and validate one isolated candidate while readers retain their pinned generation."""
    from process.uhc_flex_practitioner_async_safety import drain_operation

    staged_by_kind = {}
    try:
        options_by_name = {"source_export": source_export} if source_export is not None else {}
        if source_companies_only:
            options_by_name["source_companies_only"] = True
        return await _prepare_fhir_catalog_snapshot(
            config, loader, source_pool, sealer_pool, staged_by_kind, **options_by_name
        )
    except BaseException as error:
        if (target := staged_by_kind.get("target")) and not staged_by_kind.get("checkpointed"):
            try:
                await drain_operation(
                    _cleanup_uncheckpointed_candidate(
                        loader, target, loader_role=config.loader_role, control_schema=config.grant.control_schema
                    ),
                    preserve_cancellation=True,
                )
            except Exception:
                error.add_note("Catalog candidate cleanup failed: " + target.schema_name)
        raise


_OBSERVATION_READER = ContextVar("catalog_observation_reader", default=None)


@asynccontextmanager
async def _catalog_source_reads(source_pool, sealer_pool, grant, source_export):
    profiles_by_key = {}
    if source_export is not None:
        for profile in grant.source_profiles:
            profiles_by_key[canonical_json(profile.document())] = profile
        if len(profiles_by_key) > 1:
            raise ValueError("registry_fhir_catalog_source_export_profiles_unsupported")
    async with AsyncExitStack() as reads:
        source_connection, workspace = None, None
        if source_pool is not None:
            source_connection = await reads.enter_async_context(source_pool.acquire())
            workspace = await reads.enter_async_context(fhir_catalog_reference_workspace(source_connection))
            await reads.enter_async_context(source_connection.transaction(isolation="repeatable_read", readonly=True))
            await source_connection.execute(
                "SET LOCAL search_path = pg_catalog, pg_temp, public; SET LOCAL idle_in_transaction_session_timeout = '0'"
            )
        elif source_export is None:
            raise ValueError("registry_fhir_catalog_source_reader_required")
        exports_by_profile = {} if source_export is not None else None
        if profiles_by_key:
            registry_connection = await reads.enter_async_context(sealer_pool.acquire())
            await reads.enter_async_context(registry_connection.transaction(isolation="repeatable_read", readonly=True))
            await registry_connection.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
            for key, profile in profiles_by_key.items():
                exports_by_profile[key] = await reads.enter_async_context(
                    open_source_owned_catalog_export(source_export, profile, registry_connection)
                )
        open_donor_reader = (
            partial(nullcontext, registry_connection) if profiles_by_key else lambda: sealer_pool.acquire()
        )
        reading = _OBSERVATION_READER.set(open_donor_reader)
        try:
            yield source_connection, workspace, exports_by_profile
        finally:
            _OBSERVATION_READER.reset(reading)


async def _stage_snapshot_in_phased_tx(
    config, loader, source_reads, staged, dispositions, *, should_defer_indexes, source_companies_only
):
    """Run candidate staging inside a phased repeatable-read transaction on real asyncpg drivers."""
    from process.network_phase_transactions import disable_coordinator_timeouts, phased_transaction

    is_real_driver = isinstance(loader, (asyncpg.Connection, asyncpg.pool.PoolConnectionProxy))
    tx_cm = (
        phased_transaction(loader, isolation="repeatable_read")
        if is_real_driver and not loader.is_in_transaction()
        else loader.transaction(isolation="repeatable_read")
    )
    async with fhir_catalog_registry_reads(loader), tx_cm:
        if is_real_driver:
            await disable_coordinator_timeouts(loader)
        else:
            await loader.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        defer_token = _DEFER_CATALOG_INDEXES.set(should_defer_indexes)
        try:
            return await _stage_catalog_candidate(
                config, loader, source_reads, staged, dispositions, source_companies_only=source_companies_only
            )
        finally:
            _DEFER_CATALOG_INDEXES.reset(defer_token)


async def _finalize_prepared_catalog_snapshot(
    config, loader, sealer_pool, staged, prepared_result, *, index_pool_factory, should_defer_indexes
):
    """Build deferred indexes, checkpoint metadata, and seal the prepared candidate snapshot."""
    snapshot, previous, accounting_by_phase, copy_target = prepared_result
    if staged.get("deferred_index_target") is copy_target:
        with catalog_index_pool_factory(index_pool_factory):
            accounting_by_phase["indexes"] = await create_fhir_catalog_indexes(
                loader, copy_target, loader_role=config.loader_role, control_schema=config.grant.control_schema
            )
    elif should_defer_indexes and not staged.get("checkpointed"):
        raise ValueError("registry_fhir_catalog_deferred_indexes_missing")
    if report := current_fhir_catalog_report():
        report.progress("sealing")
    async with sealer_pool.acquire() as sealer, sealer.transaction():
        if catalog_snapshot_preparation(snapshot) is None:
            await checkpoint_fhir_catalog_snapshot(
                sealer,
                copy_target,
                snapshot,
                previous,
                accounting_by_phase,
                control_schema=config.grant.control_schema,
            )
    staged["checkpointed"] = True
    accounting_by_phase["preparation_state"] = await _seal_catalog_snapshot(config, copy_target, snapshot, sealer_pool)


async def _prepare_fhir_catalog_snapshot(
    config, loader, source_pool, sealer_pool, staged, *, source_export=None, source_companies_only=False
):
    """Pin source and registry reads, prepare privately, then register the validated candidate."""
    started = perf_counter()
    if source_companies_only and source_export is None:
        raise ValueError("registry_fhir_catalog_source_companies_unavailable")
    index_pool_factory = current_catalog_index_pool_factory() or _loader_index_pool_factory(config)
    should_defer_indexes = (
        index_pool_factory is not None
        and callable(getattr(loader, "is_in_transaction", None))
        and not loader.is_in_transaction()
    )
    source_pool_token = _CATALOG_SOURCE_POOL.set(source_pool)
    loader_pool_token = _CATALOG_LOADER_POOL_FACTORY.set(index_pool_factory)
    try:
        async with _catalog_source_reads(source_pool, sealer_pool, config.grant, source_export) as source_reads:
            dispositions = await _preparation_source_inventory(config, source_reads, source_companies_only)
            prepared_result = await _stage_snapshot_in_phased_tx(
                config,
                loader,
                source_reads,
                staged,
                dispositions,
                should_defer_indexes=should_defer_indexes,
                source_companies_only=source_companies_only,
            )
    finally:
        _CATALOG_SOURCE_POOL.reset(source_pool_token)
        _CATALOG_LOADER_POOL_FACTORY.reset(loader_pool_token)
    snapshot, previous, accounting_by_phase, copy_target = prepared_result
    if copy_target is None:
        if accounting_by_phase.get("resumed_snapshot"):
            # The Source export may have a single-slot pool, so release discovery before rechecking labels.
            await _verify_reused_source_companies(loader, config.grant, snapshot, sealer_pool, source_export)
        return snapshot, previous, accounting_by_phase
    await _finalize_prepared_catalog_snapshot(
        config,
        loader,
        sealer_pool,
        staged,
        prepared_result,
        index_pool_factory=index_pool_factory,
        should_defer_indexes=should_defer_indexes,
    )
    accounting_by_phase["prepare_seconds"] = perf_counter() - started
    return snapshot, previous, accounting_by_phase


async def _collect_retained_catalog_inputs(loader, grant, manifest):
    """Authenticate retained inputs on the phase Reader and report the admitted sources."""
    reader = (
        await fhir_catalog_registry_connection(loader) if manifest is not None or grant.retained_sources else loader
    )
    retained_sources = await _retained_catalog_sources(reader, grant, manifest)
    _report_retained_sources(retained_sources)
    return retained_sources


async def _preparation_source_inventory(config, source_reads, source_companies_only):
    """Discover normal inputs before Loader RR; metadata-only repair never opens inventory."""
    if source_companies_only:
        return [], []
    export_options = {"exports_by_profile": source_reads[2]} if source_reads[2] is not None else {}
    if (endpoint_ids := getattr(config, "source_endpoint_ids", None)) is not None:
        export_options["endpoint_ids"] = endpoint_ids
    accepted, unavailable = await _discover_catalog_sources(source_reads[0], config.grant, **export_options)
    if not accepted and any(
        disposition.reason in {"catalog_observation_unavailable", "catalog_observation_timeout"}
        for disposition in unavailable
    ):
        raise ValueError("registry_fhir_catalog_all_source_observations_failed")
    return accepted, unavailable


async def _preparation_catalog_sources(config, loader, manifest, previous, accepted, *, source_companies_only=False):
    """Preserve discovery/retained admission, or require the complete committed endpoint scope."""
    if source_companies_only:
        accepted = await _committed_catalog_sources(loader, config.grant, previous)
        _report_retained_sources(accepted)
        if (endpoint_ids := getattr(config, "source_endpoint_ids", None)) is not None and set(endpoint_ids) != {
            disposition.endpoint_id
            for disposition in accepted
            if disposition.descriptor["profile"] != "retained_normalized"
        }:
            raise ValueError("registry_fhir_catalog_source_endpoint_scope_changed")
        return accepted
    retained_sources = await _collect_retained_catalog_inputs(loader, config.grant, manifest)
    accepted.extend(retained_sources)
    from process.registry_imported_catalog_preparation import current_catalog_inventory, select_preparation_fhir_sources

    inventory = current_catalog_inventory()
    return accepted if inventory is None else select_preparation_fhir_sources(inventory, accepted)


async def _admit_native_catalog_sources(loader, accepted):
    from process.registry_imported_catalog_preparation import (
        current_catalog_inventory,
        native_catalog_sources,
    )

    imported_inventory = current_catalog_inventory()
    if imported_inventory is not None:
        accepted.extend(
            native_catalog_sources(imported_inventory, await loader.fetchval("SELECT transaction_timestamp()"))
        )
    return imported_inventory


async def _stage_catalog_candidate(config, loader, source_reads, staged, dispositions, *, source_companies_only=False):
    """Stage one isolated postimage under Loader RR and reuse matching logical content."""
    accepted, unavailable = dispositions
    head, manifest, previous = await _catalog_registry_head(loader, config.grant)
    accepted = await _preparation_catalog_sources(
        config, loader, manifest, previous, accepted, source_companies_only=source_companies_only
    )
    labels = await _collect_catalog_source_companies(source_reads, accepted, previous, required=source_companies_only)
    imported_inventory = await _admit_native_catalog_sources(loader, accepted)
    _validate_catalog_sources(accepted, previous)
    input_options = {"source_companies": labels} if labels else {}
    if source_companies_only:
        input_options["source_companies_only"] = True
    snapshot, current_by_generation = await _catalog_snapshot_inputs(
        loader, config.grant, head, manifest, previous, accepted, **input_options
    )
    if report := current_fhir_catalog_report():
        report.inventory_ready(current_by_generation, previous)
    accounting_by_phase = {
        "accepted_sources": len(accepted),
        "unavailable_sources": len(unavailable),
        "publication_approved_revision": head["approved_revision"],
        "mapping_approved_revision": snapshot["metadata_approved_revision"],
    }
    reuse = await published_date_accounting(loader, config.grant, manifest, previous, snapshot, imported_inventory)
    if reuse is not None:
        accounting_by_phase.update(reuse)
        return None, previous, accounting_by_phase, None
    if manifest is not None and imported_inventory is None:
        await require_fhir_catalog_membership_reuse(
            loader, manifest, snapshot, control_schema=config.grant.control_schema
        )
    retained = await _reusable_catalog_snapshot(
        loader,
        config.grant,
        snapshot["metadata_generation"],
        expected_snapshot=snapshot,
        imported_inventory=imported_inventory,
        previous_generation=None if previous is None else previous["metadata_generation"],
    )
    if retained is not None:
        preparation_target = _reused_catalog_preparation_target(
            retained, snapshot, previous, staged, accounting_by_phase
        )
        if preparation_target is not None:
            return retained, previous, accounting_by_phase, preparation_target
        accounting_by_phase["resumed_snapshot"] = True
        return retained, previous, accounting_by_phase, None
    build_accounting_by_phase, copy_target = await _stage_new_catalog_candidate(
        config,
        loader,
        source_reads,
        staged,
        snapshot,
        previous,
        current_by_generation,
        source_companies_only=source_companies_only,
    )
    accounting_by_phase.update(build_accounting_by_phase)
    return snapshot, previous, accounting_by_phase, copy_target


def _reused_catalog_preparation_target(retained, snapshot, previous, staged, accounting_by_phase):
    """Preserve resumed accounting and require the saved preparation's original head."""
    if retained["metadata_generation"] != snapshot["metadata_generation"]:
        accounting_by_phase.update(
            resumed_metadata_generation=retained["metadata_generation"],
            resumed_snapshot_as_of=retained["as_of"].isoformat(),
        )
    preparation = catalog_snapshot_preparation(retained)
    if preparation is not None and not has_catalog_snapshot_validation(retained):
        current_previous = None if previous is None else previous["metadata_generation"]
        if preparation["previous_metadata_generation"] != current_previous:
            raise ValueError("registry_fhir_catalog_preparation_head_changed")
        staged["checkpointed"] = True
        accounting_by_phase.update(preparation["accounting"], resumed_snapshot=True)
        return FHIRCatalogTarget(**preparation["target"])
    return None


async def _stage_new_catalog_candidate(
    config,
    loader,
    source_reads,
    staged,
    snapshot,
    previous,
    current_by_generation,
    *,
    source_companies_only,
):
    """Build a new isolated candidate only after unchanged and retained reuse paths decline it."""
    candidate = uuid4()
    copy_target = FHIRCatalogTarget(
        str(uuid4()), str(uuid4()), str(uuid4()), str(candidate), "fhir_catalog_" + candidate.hex
    )
    staged["target"] = copy_target
    snapshot["schema_name"] = copy_target.schema_name
    build_accounting_by_phase = await _build_source_catalog_candidate(
        config,
        loader,
        source_reads,
        copy_target,
        snapshot,
        previous,
        current_by_generation,
        **({"source_companies_only": True} if source_companies_only else {}),
    )
    if _DEFER_CATALOG_INDEXES.get():
        staged["deferred_index_target"] = copy_target
    return build_accounting_by_phase, copy_target


async def _verify_reused_source_companies(loader, grant, snapshot, sealer_pool, source_export):
    """Independently reread current labels before reusing a validated candidate."""
    vector = snapshot["source_vector_json"]
    if not any(entry["status"] == "current" and "source_companies" in entry for entry in vector):
        return
    async with loader.transaction(isolation="repeatable_read", readonly=True):
        descriptors = await load_fhir_catalog_source_descriptors(loader, snapshot, vector)
    async with (
        sealer_pool.acquire() as registry_reader,
        registry_reader.transaction(isolation="repeatable_read", readonly=True),
    ):
        await verify_current_fhir_catalog_source_companies(source_export, registry_reader, vector, descriptors, grant)


async def _committed_catalog_sources(loader, grant, previous):
    """Reuse only the exact descriptors and source statuses of the verified serving snapshot."""
    if previous is None:
        raise ValueError("registry_fhir_catalog_source_companies_history_required")
    vector = previous["source_vector_json"]
    descriptors = await load_fhir_catalog_source_descriptors(loader, previous, vector)
    fhir_catalog_admitted_current_sources(grant, vector, descriptors)
    fhir_catalog_admitted_retained_sources(grant, vector, descriptors)
    accepted_at = await loader.fetch(
        f"SELECT source_generation,accepted_at FROM {storage_identifier(previous['schema_name'])}."
        "registry_fhir_catalog_source WHERE source_generation=ANY($1::text[]) ORDER BY source_generation LIMIT 1001",
        [entry["source_generation"] for entry in vector],
    )
    times_by_generation = {source_time["source_generation"]: source_time["accepted_at"] for source_time in accepted_at}
    if len(accepted_at) != len(vector) or set(times_by_generation) != set(descriptors):
        raise ValueError("registry_fhir_catalog_source_companies_history_changed")
    accepted_sources = []
    for entry in vector:
        descriptor = descriptors[entry["source_generation"]]
        if entry["status"] == "current" or descriptor["profile"] == "retained_normalized":
            accepted_sources.append(
                FHIRCatalogSourceDisposition(
                    descriptor["endpoint_id"],
                    descriptor["coordinates"]["dataset_id"],
                    tuple(descriptor["source_aliases"]),
                    len(descriptor["source_aliases"]),
                    "accepted",
                    None,
                    descriptor,
                    times_by_generation[entry["source_generation"]],
                )
            )
    return accepted_sources


async def _collect_catalog_source_companies(source_reads, accepted, previous, *, required=False):
    labels_by_generation = {}
    prior_vector = previous["source_vector_json"] if previous else []
    prior_current_labels = any(entry["status"] == "current" and "source_companies" in entry for entry in prior_vector)
    for disposition in accepted:
        descriptor = disposition.descriptor
        if descriptor["profile"] == "retained_normalized":
            continue
        was_labeled = any(
            entry["status"] == "current"
            and "source_companies" in entry
            and (
                entry["source_id"] in descriptor["source_aliases"]
                or any(label["endpoint_id"] == descriptor["endpoint_id"] for label in entry["source_companies"])
            )
            for entry in prior_vector
        )
        export = _source_catalog_export(descriptor, source_reads[2])
        labels = await collect_fhir_catalog_source_companies(
            export or {}, descriptor, required=required or was_labeled or export is not None and prior_current_labels
        )
        if labels is not None:
            labels_by_generation[fhir_catalog_source_generation(descriptor)] = labels
    return labels_by_generation


def _report_retained_sources(retained_sources):
    if report := current_fhir_catalog_report():
        report.add_sources(
            retained_sources,
            generations=tuple(fhir_catalog_source_generation(source.descriptor) for source in retained_sources),
        )


async def _discover_catalog_sources(source_connection, grant, *, exports_by_profile=None, endpoint_ids=None):
    accepted, unavailable = [], []
    seen_endpoints = set()
    for profile in grant.source_profiles:
        report = current_fhir_catalog_report()
        profile_index = report.add_profile(profile) if report else None
        if report:
            report.progress("discovery")
        export = exports_by_profile.get(canonical_json(profile.document())) if exports_by_profile is not None else None
        if export is None and source_connection is None:
            raise ValueError("registry_fhir_catalog_source_reader_required")
        obs_pool = _CATALOG_SOURCE_POOL.get()
        pages = (
            export["inventory"]()
            if export is not None
            else iter_fhir_catalog_sources(
                source_connection,
                profile,
                observation_contract=grant.observation_contract,
                **({"observation_pool": obs_pool} if obs_pool is not None else {}),
            )
        )
        async for page in pages:
            if endpoint_ids is not None and any(disposition.endpoint_id not in endpoint_ids for disposition in page):
                raise ValueError("registry_fhir_catalog_source_endpoint_scope_changed")
            seen_endpoints.update(disposition.endpoint_id for disposition in page)
            if report:
                report.add_sources(
                    page,
                    profile_index=profile_index,
                    generations=tuple(
                        fhir_catalog_source_generation(disposition.descriptor)
                        if disposition.status == "accepted"
                        else None
                        for disposition in page
                    ),
                )
                report.progress("discovery")
            for disposition in page:
                (accepted if disposition.status == "accepted" else unavailable).append(disposition)
            if len(accepted) > 1000:
                raise ValueError("registry_fhir_catalog_source_vector_bounds")
        if report:
            report.document["profiles"][profile_index]["complete"] = True
    if endpoint_ids is not None and seen_endpoints != set(endpoint_ids):
        raise ValueError("registry_fhir_catalog_source_endpoint_unavailable")
    return accepted, unavailable


async def _catalog_registry_head(loader, grant):
    control = storage_identifier(grant.control_schema)
    head = await loader.fetchrow(
        f"SELECT s.generation_id,s.metadata_generation,r.approved_revision FROM {control}.network_serving_control s "
        f"CROSS JOIN {control}.registry_revision_control r WHERE s.id=1 AND r.id=1"
    )
    if head is None:
        raise ValueError("registry_fhir_catalog_registry_unavailable")
    manifest = (
        await resolve_network_serving_manifest(
            await fhir_catalog_registry_connection(loader),
            generation_id=head["generation_id"],
            control_schema=grant.control_schema,
        )
        if head["generation_id"] is not None
        else None
    )
    previous = (
        _snapshot(
            await loader.fetchrow(
                f"SELECT {','.join(SNAPSHOT_COLUMNS)} FROM {control}.registry_fhir_catalog_snapshot "
                "WHERE metadata_generation=$1 AND published_at IS NOT NULL",
                head["metadata_generation"],
            )
        )
        if head["metadata_generation"]
        else None
    )
    if previous:
        await validate_fhir_catalog_snapshot_record(loader, previous)
    return head, manifest, previous


async def _retained_catalog_sources(loader, grant, manifest):
    source_uri_by_endpoint = dict(grant.retained_source_uris)
    published = ()
    if grant.retained_source_recipes and manifest is not None:
        published = await resolve_fhir_catalog_retained_sources(
            loader, manifest, control_schema=grant.control_schema, source_uris=source_uri_by_endpoint
        )
    explicit = await resolve_granted_fhir_catalog_sources(
        loader, grant.retained_sources, source_uris=source_uri_by_endpoint
    )
    published_anchors = {
        (canonical_json(source.descriptor["coordinates"]), source.descriptor["capture_sha256"]) for source in published
    }
    sources_by_generation = {
        fhir_catalog_source_generation(source.descriptor): source
        for source in explicit
        if retained_fhir_catalog_recipe(source.descriptor).source_pin.retained_successor is not None
        or (canonical_json(source.descriptor["coordinates"]), source.descriptor["capture_sha256"])
        not in published_anchors
    }
    sources_by_generation.update((fhir_catalog_source_generation(source.descriptor), source) for source in published)
    return tuple(sources_by_generation.values())


async def resolve_fhir_catalog_projection_generations(connection, snapshot, *, grant, descriptors):
    """Recover active projection order from the pinned manifest and standing grant."""
    manifest = None
    if snapshot["network_generation"] is not None:
        manifest = await resolve_network_serving_manifest(
            connection, generation_id=snapshot["network_generation"], control_schema=grant.control_schema
        )
        if manifest.manifest_sha256 != snapshot["manifest_sha256"]:
            raise ValueError("registry_fhir_catalog_manifest_changed")
    retained = await _retained_catalog_sources(connection, grant, manifest)
    generations = {
        entry["source_generation"] for entry in snapshot["source_vector_json"] if entry["status"] == "current"
    }
    if not generations <= descriptors.keys():
        raise ValueError("registry_fhir_catalog_projection_source_missing")
    # A retained capture superseded by a current native edition has left the snapshot; only present ones project.
    generations.update(fhir_catalog_source_generation(source.descriptor) for source in retained)
    generations &= descriptors.keys()
    return tuple(
        sorted(
            generations,
            key=lambda generation: (descriptors[generation]["profile"] != "retained_normalized", generation),
        )
    )


def _validate_catalog_sources(accepted, previous):
    if previous is None and not accepted:
        raise ValueError("registry_fhir_catalog_no_accepted_sources")
    keys = [
        (
            disposition.descriptor["coordinates"]["dataset_schema"],
            disposition.endpoint_id,
            disposition.descriptor["profile"],
            disposition.descriptor.get("capture_sha256"),
        )
        for disposition in accepted
    ]
    if len(accepted) > 1000 or len(set(keys)) != len(keys):
        raise ValueError("registry_fhir_catalog_duplicate_source_profile")


def _is_pending_catalog_reusable(pending, expected, imported_inventory):
    if imported_inventory is not None:
        return has_same_dated_catalog_inputs(pending, expected, imported_inventory)
    expected_inputs, pending_inputs = snapshot_inputs(expected), snapshot_inputs(pending)
    expected_inputs.pop("as_of")
    pending_inputs.pop("as_of")
    return pending_inputs == expected_inputs


async def _reusable_catalog_snapshot(
    loader, grant, generation, *, expected_snapshot=None, previous_generation=None, imported_inventory=None
):
    if generation is None:
        return None
    control = storage_identifier(grant.control_schema)
    retained = _snapshot(
        await loader.fetchrow(
            f"SELECT {','.join(SNAPSHOT_COLUMNS)} FROM {control}.registry_fhir_catalog_snapshot "
            "WHERE metadata_generation=$1",
            generation,
        )
    )
    if retained is None and expected_snapshot is not None:
        pending = _snapshot(
            await loader.fetchrow(
                f"SELECT {','.join(SNAPSHOT_COLUMNS)} FROM {control}.registry_fhir_catalog_snapshot "
                "WHERE standing_grant_sha256=$1 AND published_at IS NULL "
                "ORDER BY as_of DESC,metadata_generation DESC LIMIT 1",
                grant.sha256,
            )
        )
        if pending is not None:
            preparation = catalog_snapshot_preparation(pending)
            if (
                preparation is not None
                and preparation["previous_metadata_generation"] == previous_generation
                and _is_pending_catalog_reusable(pending, expected_snapshot, imported_inventory)
            ):
                if metadata_generation(pending) != pending["metadata_generation"]:
                    raise ValueError("registry_fhir_catalog_preparation_inputs_changed")
                retained = pending
    if retained is not None and (
        has_catalog_snapshot_validation(retained) or catalog_snapshot_preparation(retained) is None
    ):
        await validate_fhir_catalog_snapshot_record(loader, retained)
    return retained


async def _catalog_source_vector(loader, previous, accepted, source_companies, source_companies_only):
    vector_by_generation = (
        {entry["source_generation"]: {**entry, "status": "last_good"} for entry in previous["source_vector_json"]}
        if previous
        else {}
    )
    # A current native edition supersedes overlapping historical capture facts.
    current_by_generation = {
        fhir_catalog_source_generation(disposition.descriptor): disposition
        for disposition in sorted(
            accepted,
            key=lambda disposition: (
                disposition.descriptor["profile"] != "retained_normalized",
                fhir_catalog_source_generation(disposition.descriptor),
            ),
        )
    }
    from process.registry_imported_catalog_preparation import replaced_fhir_generations, replaced_native_generations

    generations = await replaced_native_generations(loader, previous, accepted)
    generations += await replaced_fhir_generations(loader, previous, accepted)
    for generation in generations:
        vector_by_generation.pop(generation, None)
    for generation, disposition in current_by_generation.items():
        prior = vector_by_generation.get(generation, {})
        vector_by_generation[generation] = {
            "source_generation": generation,
            "source_id": disposition.descriptor["coordinates"]["source_id"],
            "status": "last_good" if disposition.descriptor["profile"] == "retained_normalized" else "current",
        }
        if disposition.descriptor["profile"] == "retained_normalized" and "source_companies" in prior:
            vector_by_generation[generation]["source_companies"] = prior["source_companies"]
        if source_companies is not None and generation in source_companies:
            vector_by_generation[generation]["source_companies"] = source_companies[generation]
        if source_companies_only:
            for preserved in ("extraction_transform", "network_hygiene"):
                if preserved in prior:
                    vector_by_generation[generation][preserved] = prior[preserved]
        else:
            if (transform := source_extraction_transform(disposition.descriptor)) is not None:
                vector_by_generation[generation]["extraction_transform"] = transform
            if (hygiene_policy := automatic_network_hygiene_policy(disposition.descriptor)) is not None:
                vector_by_generation[generation]["network_hygiene"] = hygiene_policy
    return vector_by_generation, current_by_generation


async def _catalog_snapshot_inputs(
    loader, grant, head, manifest, previous, accepted, *, source_companies=None, source_companies_only=False
):
    """Compute the semantic source and mapping cohort independently of candidate storage."""
    vector_by_generation, current_by_generation = await _catalog_source_vector(
        loader, previous, accepted, source_companies, source_companies_only
    )
    from process.registry_imported_catalog_preparation import current_catalog_inventory, imported_catalog_accounting

    inventory = current_catalog_inventory()
    mapping_revision, mapping = await _catalog_mapping_inputs(loader, grant, head, manifest, inventory)
    inputs_by_field = {
        "network_generation": manifest.generation_id if manifest is not None else None,
        "manifest_sha256": manifest.manifest_sha256 if manifest is not None else None,
        "metadata_approved_revision": mapping_revision,
        "membership_mapping_sha256": mapping["membership"],
        "mapping_sha256": mapping["metadata"],
        "standing_grant_sha256": grant.sha256,
        "source_vector_json": sorted(
            vector_by_generation.values(), key=lambda entry: (entry["source_id"], entry["source_generation"])
        ),
        "projector_version": previous["projector_version"] if source_companies_only else PROJECTOR_VERSION,
        "as_of": datetime.now(UTC).date()
        if inventory is None
        else date.fromisoformat(inventory.document["effective_date"]),
    }
    inputs_by_field["metadata_generation"] = metadata_generation(inputs_by_field)
    if inventory is not None:
        inputs_by_field["accounting_json"] = imported_catalog_accounting(inventory)
        inputs_by_field["metadata_generation"] = metadata_generation(inputs_by_field)
    if source_companies_only:
        require_fhir_catalog_company_refresh_inputs(inputs_by_field, previous)
    return inputs_by_field, current_by_generation


async def _catalog_mapping_inputs(loader, grant, head, manifest, imported_inventory):
    """A coupled rebuild consumes the latest manual pin; metadata-only reconciliation preserves old membership."""
    if imported_inventory is None:
        return await select_fhir_catalog_mapping(
            loader, head["approved_revision"], manifest, control_schema=grant.control_schema
        )
    from process.registry_fhir_catalog_fingerprints import approved_fhir_catalog_fingerprints

    revision = head["approved_revision"]
    fingerprints = await approved_fhir_catalog_fingerprints(loader, (revision,), control_schema=grant.control_schema)
    return revision, fingerprints[revision]


async def _build_catalog_candidate(
    config, loader, source_connection, reference_workspace, copy_target, snapshot, previous, current_by_generation
):
    return await _build_source_catalog_candidate(
        config,
        loader,
        (source_connection, reference_workspace, None),
        copy_target,
        snapshot,
        previous,
        current_by_generation,
    )


async def _copy_previous_catalog(
    loader,
    previous,
    copy_target,
    snapshot,
    current_by_generation,
    options_by_name,
    *,
    source_companies_only,
    retired_generations=(),
):
    reprojected_generations = () if source_companies_only else hygiene_reprojected_generations(current_by_generation)
    if not source_companies_only:
        reprojected_set = set(reprojected_generations)
        await _require_automatic_binding_limits(
            loader,
            previous["schema_name"],
            surviving_generations=[
                entry["source_generation"]
                for entry in snapshot["source_vector_json"]
                if entry["source_generation"] not in reprojected_set
            ],
        )
    await create_fhir_catalog_candidate(loader, copy_target, defer_primary_keys=True, **options_by_name)
    copy_options_by_name = {**options_by_name, "build_primary_keys": True}
    if reprojected_generations:
        copy_options_by_name["skip_automatic_binding_generations"] = reprojected_generations
    if retired_generations:
        copy_options_by_name["skip_source_generations"] = retired_generations
        copy_options_by_name["approved_revision"] = snapshot["metadata_approved_revision"]
    if (pool_factory := _CATALOG_LOADER_POOL_FACTORY.get()) is not None:
        copy_options_by_name["pool_factory"] = pool_factory
    current_status_generations = tuple(
        key
        for key, disposition in current_by_generation.items()
        if disposition.descriptor["profile"] != "retained_normalized"
    )
    if current_status_generations:
        copy_options_by_name["current_status_generations"] = current_status_generations
    return await copy_fhir_catalog_snapshot(
        loader, previous, copy_target, snapshot["metadata_generation"], **copy_options_by_name
    )


async def _preserve_disappeared_catalog_if_needed(
    loader, copy_target, snapshot, previous, current_by_generation, control_schema, *, source_companies_only
):
    """Carry disappeared catalog networks forward after retiring replaced and carried prior sources."""
    if not previous or source_companies_only:
        return None
    from process.registry_network_preservation import preserve_disappeared_catalog_networks

    return await preserve_disappeared_catalog_networks(
        loader,
        copy_target,
        snapshot,
        previous,
        control_schema=control_schema,
        skip_generations=hygiene_reprojected_generations(current_by_generation),
    )


async def _finalize_source_catalog_candidate(
    loader,
    copy_target,
    snapshot,
    previous,
    current_by_generation,
    options_by_name,
    accounting_by_phase,
    *,
    source_companies_only,
):
    """Preserve disappeared catalog networks, refresh binding statuses, check limits, and build indexes."""
    preserved_report = await _preserve_disappeared_catalog_if_needed(
        loader,
        copy_target,
        snapshot,
        previous,
        current_by_generation,
        options_by_name["control_schema"],
        source_companies_only=source_companies_only,
    )
    if preserved_report is not None:
        accounting_by_phase["preserved_networks"] = preserved_report
    await _update_binding_statuses(loader, copy_target, current_by_generation)
    if not source_companies_only:
        await _require_automatic_binding_limits(loader, copy_target.schema_name)
    if not _DEFER_CATALOG_INDEXES.get():
        accounting_by_phase["indexes"] = await create_fhir_catalog_indexes(loader, copy_target, **options_by_name)


async def _prepare_catalog_candidate_base(
    loader, previous, copy_target, snapshot, current_by_generation, options_by_name, *, source_companies_only
):
    """Initialize candidate catalog tables from previous snapshot or empty schema and retire replaced sources."""
    from process.registry_imported_catalog_preparation import compute_retired_catalog_generations

    accounting_by_phase = {}
    if previous:
        retired_generations = await compute_retired_catalog_generations(
            loader, previous, snapshot, source_companies_only=source_companies_only
        )
        accounting_by_phase["retained"] = await _copy_previous_catalog(
            loader,
            previous,
            copy_target,
            snapshot,
            current_by_generation,
            options_by_name,
            source_companies_only=source_companies_only,
            retired_generations=retired_generations,
        )
    else:
        await create_fhir_catalog_candidate(loader, copy_target, **options_by_name)
    return accounting_by_phase


@asynccontextmanager
async def _transient_relationship_staging_indexes(loader, schema_name: str, *, is_incremental: bool):
    """Create and clean up temporary staging indexes on carried relationships before final indexing."""
    from contextlib import suppress

    if not is_incremental:
        yield
        return
    namespace = storage_identifier(schema_name)
    async with loader.transaction():
        async with saved_catalog_maintenance_settings(loader):
            await loader.execute(
                f"CREATE INDEX IF NOT EXISTS _staging_rel_source_gen_idx "
                f"ON {namespace}.registry_fhir_catalog_relationship (source_generation)"
            )
            await loader.execute(
                f"CREATE INDEX IF NOT EXISTS _staging_rel_binding_idx "
                f"ON {namespace}.registry_fhir_catalog_relationship (binding_id) WHERE binding_id IS NOT NULL"
            )
    drop_sql = f"DROP INDEX IF EXISTS {namespace}._staging_rel_source_gen_idx,{namespace}._staging_rel_binding_idx"
    has_failed = False
    try:
        yield
    except BaseException:
        has_failed = True
        raise
    finally:
        if has_failed:
            with suppress(Exception):
                async with loader.transaction():
                    await loader.execute(drop_sql)
        else:
            async with loader.transaction():
                await loader.execute(drop_sql)


@dataclass(frozen=True)
class _CatalogCandidateWriteSpec:
    config: Any
    loader: Any
    source_reads: Any
    copy_target: Any
    snapshot: dict
    previous: Any
    current_by_generation: dict
    options_by_name: dict
    source_companies_only: bool


@asynccontextmanager
async def _fhir_catalog_network_targets_stage(connection):
    """Create one reusable pg_temp network targets table for the active transaction."""
    if not hasattr(connection, "is_in_transaction") or not connection.is_in_transaction():
        yield
        return
    if _has_shared_network_targets_stage(connection):
        yield
        return
    await connection.execute(
        "CREATE TEMP TABLE IF NOT EXISTS fhir_catalog_network_targets(resource_id text PRIMARY KEY) ON COMMIT DROP"
    )
    scope_by_field = {"connection": connection}
    token = _NETWORK_TARGETS_STAGE.set(scope_by_field)
    has_failed = False
    try:
        yield
    except BaseException:
        has_failed = True
        raise
    finally:
        _NETWORK_TARGETS_STAGE.reset(token)
        scope_by_field.clear()
        if connection.is_in_transaction():
            if has_failed:
                with suppress(Exception):
                    await connection.execute("DROP TABLE IF EXISTS pg_temp.fhir_catalog_network_targets")
            else:
                await connection.execute("DROP TABLE IF EXISTS pg_temp.fhir_catalog_network_targets")


def _has_shared_network_targets_stage(connection) -> bool:
    scope = _NETWORK_TARGETS_STAGE.get()
    return bool(scope and scope["connection"] is connection)


def _needs_relationship_staging_indexes(spec: _CatalogCandidateWriteSpec, reusable_generations: set[str]) -> bool:
    """Return True when incremental relationship rewrites justify transient staging B-tree indexes."""
    if not spec.previous:
        return False
    if spec.source_companies_only:
        return True
    from process.registry_native_network_catalog import is_native_catalog_source

    non_reused_current = sum(
        1
        for generation, disposition in spec.current_by_generation.items()
        if generation not in reusable_generations and not is_native_catalog_source(disposition.descriptor)
    )
    carried_non_current = sum(
        1
        for entry in spec.snapshot["source_vector_json"]
        if entry["source_generation"] not in spec.current_by_generation
    )
    return (non_reused_current + carried_non_current) > 2


async def _run_sequential_catalog_writes(
    spec: _CatalogCandidateWriteSpec,
    reusable_generations: set[str],
    accounting_by_phase: dict,
    *,
    needs_rel_staging_idx: bool,
) -> None:
    """Execute manual, source, carried-relationship, and product projections inside one held transaction."""
    from process.network_phase_transactions import held_phase

    async with AsyncExitStack() as writes:
        writes.enter_context(held_phase(spec.loader))
        await writes.enter_async_context(
            _transient_relationship_staging_indexes(
                spec.loader, spec.copy_target.schema_name, is_incremental=needs_rel_staging_idx
            )
        )
        await writes.enter_async_context(fhir_catalog_copy_landings(spec.loader, spec.copy_target))
        if hasattr(spec.loader, "is_in_transaction") and spec.loader.is_in_transaction():
            await writes.enter_async_context(fhir_catalog_identity_stage(spec.loader))
            await writes.enter_async_context(_fhir_catalog_network_targets_stage(spec.loader))
        writes.enter_context(_AUTOMATIC_NETWORKS_REMAINING.set(AUTOMATIC_NETWORKS_PER_CATALOG))
        writes.enter_context(
            _catalog_projection_inputs(
                spec.loader, spec.copy_target, spec.previous, spec.snapshot, generations=reusable_generations
            )
        )
        accounting_by_phase["manual"] = await project_manual_fhir_catalog(
            spec.loader, spec.copy_target, spec.snapshot, **spec.options_by_name
        )
        writes.enter_context(extraction_transform(spec.snapshot["projector_version"]))
        accounting_by_phase["sources"] = await _project_catalog_sources(
            spec.config,
            spec.loader,
            spec.source_reads,
            spec.copy_target,
            spec.snapshot,
            spec.previous,
            spec.current_by_generation,
            **({"source_companies_only": True} if spec.source_companies_only else {}),
        )
        accounting_by_phase["carried_relationships"] = await refresh_carried_fhir_catalog_relationships(
            spec.loader,
            spec.copy_target,
            spec.snapshot,
            current_generations=tuple(spec.current_by_generation),
            grant=spec.config.grant,
            loader_role=spec.config.loader_role,
        )
        accounting_by_phase["products"] = await project_reviewed_fhir_catalog_products(
            spec.loader,
            spec.copy_target,
            spec.snapshot,
            grant=spec.config.grant,
            loader_role=spec.config.loader_role,
            source_generations=tuple(spec.current_by_generation),
        )


async def _project_catalog_candidate_writes(spec: _CatalogCandidateWriteSpec, accounting_by_phase: dict) -> None:
    """Run manual, source, carried-relationship, and product projections inside staging scopes."""
    from process.registry_fhir_catalog_parallel import has_run_parallel_catalog_writes

    reusable_generations, reuse_rejections = await _resolve_reusable_projection_generations_with_reasons(
        spec.loader, spec.config.grant.control_schema, spec.previous, spec.snapshot
    )
    if reuse_rejections:
        accounting_by_phase["reuse_rejections"] = reuse_rejections
        _LOGGER.info(
            "fhir_catalog_reuse_summary reusable=%d rejections=%s",
            len(reusable_generations),
            reuse_rejections,
        )
    needs_rel_staging_idx = _needs_relationship_staging_indexes(spec, reusable_generations)
    if await has_run_parallel_catalog_writes(
        spec,
        reusable_generations,
        accounting_by_phase,
        loader_pool_factory=_CATALOG_LOADER_POOL_FACTORY.get(),
        source_pool=_CATALOG_SOURCE_POOL.get(),
        needs_rel_staging_idx=needs_rel_staging_idx,
    ):
        return
    await _run_sequential_catalog_writes(
        spec, reusable_generations, accounting_by_phase, needs_rel_staging_idx=needs_rel_staging_idx
    )


async def _build_source_catalog_candidate(
    config, loader, source_reads, copy_target, snapshot, previous, current_by_generation, *, source_companies_only=False
):
    """Build a new isolated candidate from its retained facts and current admitted sources."""
    options_by_name = {"loader_role": config.loader_role, "control_schema": config.grant.control_schema}
    accounting_by_phase = await _prepare_catalog_candidate_base(
        loader,
        previous,
        copy_target,
        snapshot,
        current_by_generation,
        options_by_name,
        source_companies_only=source_companies_only,
    )
    write_spec = _CatalogCandidateWriteSpec(
        config=config,
        loader=loader,
        source_reads=source_reads,
        copy_target=copy_target,
        snapshot=snapshot,
        previous=previous,
        current_by_generation=current_by_generation,
        options_by_name=options_by_name,
        source_companies_only=source_companies_only,
    )
    await _project_catalog_candidate_writes(write_spec, accounting_by_phase)
    await _finalize_source_catalog_candidate(
        loader,
        copy_target,
        snapshot,
        previous,
        current_by_generation,
        options_by_name,
        accounting_by_phase,
        source_companies_only=source_companies_only,
    )
    return accounting_by_phase


async def _require_automatic_binding_limits(connection, schema_name, *, surviving_generations=None):
    """Check only surviving prior bindings or all bindings in the completed candidate."""
    namespace = storage_identifier(schema_name)
    counts = await connection.fetch(
        f"SELECT source_id,count(*) AS total FROM (SELECT source_id FROM ONLY {namespace}.registry_fhir_catalog_binding "
        "WHERE document_json->>'source_system'='fhir' AND document_json->'source_scope' ? 'organization_id' "
        "AND ($2::text[] IS NULL OR split_part(document_json->>'evidence_id',':',1)=ANY($2)) "
        "LIMIT $1) automatic GROUP BY source_id ORDER BY source_id",
        AUTOMATIC_NETWORKS_PER_CATALOG + 1,
        surviving_generations,
    )
    if sum(row["total"] for row in counts) > AUTOMATIC_NETWORKS_PER_CATALOG:
        raise ValueError("registry_fhir_catalog_automatic_network_limit_exceeded: catalog")
    for row in counts:
        if row["total"] > AUTOMATIC_NETWORKS_PER_SOURCE:
            raise ValueError(f"registry_fhir_catalog_automatic_network_limit_exceeded: source {row['source_id']}")


async def _update_binding_statuses(loader, copy_target, current_by_generation):
    status_text = (
        "(CASE WHEN NOT(document_json->'source_scope' ? 'insurance_plan_id') "
        "AND split_part(document_json->>'evidence_id',':',1)=ANY($1::text[]) "
        "THEN 'current'::text ELSE 'last_good'::text END)"
    )
    return await loader.execute(
        f"UPDATE {storage_identifier(copy_target.schema_name)}.registry_fhir_catalog_binding "
        f"SET document_json=jsonb_set(document_json,'{{status}}',to_jsonb({status_text})) "
        f"WHERE (document_json->>'status') IS DISTINCT FROM {status_text}",
        [
            key
            for key, disposition in current_by_generation.items()
            if disposition.descriptor["profile"] != "retained_normalized"
        ],
    )


async def project_reviewed_fhir_catalog_products(
    connection, copy_target, snapshot, *, grant, loader_role, source_generations
):
    """Replace only derived reviewed-product rows after ordinary source projection."""
    from process.registry_fhir_catalog_products import (
        clear_reviewed_fhir_catalog_product_rows,
        iter_reviewed_fhir_catalog_product_rows,
        require_reviewed_product_binding_slots,
    )

    namespace = storage_identifier(copy_target.schema_name)
    binding_relation = namespace + ".registry_fhir_catalog_binding"
    await clear_reviewed_fhir_catalog_product_rows(
        connection,
        binding_relation=binding_relation,
        relationship_relation=namespace + ".registry_fhir_catalog_relationship",
    )
    companies, groups = await _approved_maps(connection, grant.control_schema, snapshot["metadata_approved_revision"])
    counts_by_kind = {"binding": 0, "relationship": 0}
    async for kind, catalog_rows in iter_reviewed_fhir_catalog_product_rows(
        connection,
        observation_schema=copy_target.schema_name,
        snapshot=snapshot,
        control_schema=grant.control_schema,
        companies=companies,
        groups=groups,
        crosswalk_for=grant.crosswalk_for,
        source_generations=source_generations,
    ):
        if kind not in counts_by_kind:
            raise ValueError("registry_fhir_catalog_product_invalid")
        if kind == "binding":
            await require_reviewed_product_binding_slots(
                connection, binding_relation, tuple(catalog_row[2] for catalog_row in catalog_rows)
            )
        await write_fhir_catalog_rows(
            connection,
            copy_target,
            "registry_fhir_catalog_" + kind,
            catalog_rows,
            loader_role=loader_role,
            control_schema=grant.control_schema,
        )
        counts_by_kind[kind] += len(catalog_rows)
    return counts_by_kind


async def _project_current_sources(
    config, loader, source_connection, reference_workspace, copy_target, snapshot, previous, current_by_generation
):
    return await _project_catalog_sources(
        config,
        loader,
        (source_connection, reference_workspace, None),
        copy_target,
        snapshot,
        previous,
        current_by_generation,
    )


async def _project_native_catalog_source(config, loader, copy_target, disposition, snapshot):
    from process.registry_imported_catalog_preparation import stage_native_catalog_source
    from process.registry_native_network_catalog import is_native_catalog_source

    if not is_native_catalog_source(disposition.descriptor):
        return None
    return await stage_native_catalog_source(
        loader,
        copy_target,
        disposition,
        snapshot,
        loader_role=config.loader_role,
        control_schema=config.grant.control_schema,
    )


async def _stage_native_catalog_batch(config, loader, copy_target, ordered_entries, snapshot):
    """Batch-stage all native catalog dispositions and return their receipts keyed by position."""
    from process.registry_imported_catalog_preparation import stage_native_catalog_sources_batch
    from process.registry_native_network_catalog import is_native_catalog_source

    native_indices = [
        idx for idx, (_gen, disp) in enumerate(ordered_entries) if is_native_catalog_source(disp.descriptor)
    ]
    if not native_indices:
        return {}
    scope = _candidate_projection(loader, copy_target, snapshot)
    native_receipts = await stage_native_catalog_sources_batch(
        loader,
        copy_target,
        [ordered_entries[idx][1] for idx in native_indices],
        snapshot,
        loader_role=config.loader_role,
        control_schema=config.grant.control_schema,
        **({"reusable_generations": scope["generations"]} if scope else {}),
    )
    return dict(zip(native_indices, native_receipts, strict=True))


@contextmanager
def _catalog_projection_inputs(loader, copy_target, previous, snapshot, *, generations=None):
    """Share pinned records and eligible sources only while writing this isolated candidate."""
    resolved_generations = _reusable_projection_generations(previous, snapshot) if generations is None else generations
    inputs_by_name = {
        "loader": loader,
        "candidate": copy_target,
        "snapshot": snapshot,
        "records": {},
        "compiled_approved_maps": {},
        "generations": resolved_generations,
        "previous_schema": previous["schema_name"] if resolved_generations else None,
        "verified_reused_relationships": {},
        "verified_reused_organizations": {},
    }
    with _CANDIDATE_PROJECTION.set(inputs_by_name):
        try:
            yield
        finally:
            inputs_by_name.clear()


def _candidate_projection(loader, copy_target, snapshot):
    scope = _CANDIDATE_PROJECTION.get()
    if scope and scope["loader"] is loader and scope["candidate"] is copy_target and scope["snapshot"] is snapshot:
        return scope
    return None


def _has_verified_reused_relationships(connection, copy_target, snapshot) -> bool:
    scope = _candidate_projection(connection, copy_target, snapshot)
    return bool(scope and (scope.get("verified_reused_relationships") or scope.get("verified_reused_organizations")))


def _invalidate_verified_reused_organizations(
    connection, copy_target, snapshot, *, generations=None, network_ids=None, endpoint_id=None
) -> None:
    """Drop affected or all pre-verified copied organization summaries after candidate mutations."""
    scope = _candidate_projection(connection, copy_target, snapshot)
    if scope is None:
        return
    cache = scope.get("verified_reused_organizations")
    if not cache:
        return
    if generations is None and network_ids is None and endpoint_id is None:
        cache.clear()
        return
    gen_set = set(generations) if generations else set()
    net_set = set(network_ids) if network_ids else set()
    evicted_generations = [
        gen
        for gen, entry in cache.items()
        if gen in gen_set
        or (endpoint_id is not None and entry.endpoint_id == endpoint_id)
        or (net_set and not entry.network_ids.isdisjoint(net_set))
    ]
    for gen in evicted_generations:
        cache.pop(gen, None)


def _invalidate_verified_reused_caches(connection, copy_target, snapshot, generations=None) -> None:
    _invalidate_verified_reused_relationships(connection, copy_target, snapshot, generations)
    _invalidate_verified_reused_organizations(connection, copy_target, snapshot, generations=generations)


def _invalidate_verified_reused_relationships(connection, copy_target, snapshot, generations=None) -> None:
    """Drop affected or all pre-verified copied relationship counts after candidate table mutations."""
    scope = _candidate_projection(connection, copy_target, snapshot)
    if scope is None:
        return
    cache = scope.get("verified_reused_relationships")
    if not cache:
        return
    if generations is None:
        cache.clear()
        return
    for generation in generations:
        cache.pop(generation, None)


def _reusable_generation_rejection_reason(entry, prior_by_generation, prior_sources, current_sources):
    generation = entry["source_generation"]
    if entry != prior_by_generation.get(generation) or entry["status"] != "current":
        return "entry_changed"
    if prior_sources[entry["source_id"]] != 1 or current_sources[entry["source_id"]] != 1:
        return "multi_owner_source"
    if "network_hygiene" in entry:
        return "network_hygiene"
    if "extraction_transform" in entry:
        return "extraction_transform"
    return None


def _reusable_projection_generations_with_reasons(previous, snapshot, *, allow_as_of_advance=False):
    """Select exact, singly owned source domains and count compact rejection reasons."""
    pins = (
        *(("as_of",) if not allow_as_of_advance else ()),
        "mapping_sha256",
        "membership_mapping_sha256",
        "metadata_approved_revision",
        "projector_version",
        "standing_grant_sha256",
    )
    if not previous:
        return set(), {}
    current = snapshot.get("source_vector_json", ())
    if any(pin not in snapshot or previous.get(pin) != snapshot[pin] for pin in pins):
        return set(), ({"global_pin_mismatch": len(current)} if current else {})
    prior_by_generation = {entry["source_generation"]: entry for entry in previous["source_vector_json"]}
    prior_sources = Counter(entry["source_id"] for entry in prior_by_generation.values())
    current_sources = Counter(entry["source_id"] for entry in current)
    eligible_generations = set()
    reasons: Counter[str] = Counter()
    for entry in current:
        reason = _reusable_generation_rejection_reason(entry, prior_by_generation, prior_sources, current_sources)
        if reason is None:
            eligible_generations.add(entry["source_generation"])
        else:
            reasons[reason] += 1
    return eligible_generations, dict(reasons)


def _reusable_projection_generations(previous, snapshot, *, allow_as_of_advance=False):
    """Select exact, singly owned source domains under identical projection inputs."""
    return _reusable_projection_generations_with_reasons(previous, snapshot, allow_as_of_advance=allow_as_of_advance)[0]


async def _resolve_reusable_projection_generations_with_reasons(loader, control_schema, previous, snapshot):
    """Resolve per-generation reusable sources across date advances along with rejection counts."""
    if not previous:
        return set(), {}
    same_date, same_reasons = _reusable_projection_generations_with_reasons(previous, snapshot)
    previous_as_of = _coerce_catalog_date(previous.get("as_of"))
    target_as_of = _coerce_catalog_date(snapshot.get("as_of"))
    if same_date or previous_as_of is None or target_as_of is None:
        return same_date, same_reasons
    candidates, reasons = _reusable_projection_generations_with_reasons(previous, snapshot, allow_as_of_advance=True)
    if previous_as_of == target_as_of:
        return candidates, reasons
    if not candidates:
        return set(), reasons
    if not hasattr(loader, "fetch") or not hasattr(loader, "is_in_transaction") or not loader.is_in_transaction():
        reasons["period_crossed"] = reasons.get("period_crossed", 0) + len(candidates)
        return set(), reasons
    stable = await resolve_stable_catalog_period_generations(loader, control_schema, previous, target_as_of, candidates)
    crossed = len(candidates - stable)
    if crossed:
        reasons["period_crossed"] = reasons.get("period_crossed", 0) + crossed
    return stable, reasons


async def _resolve_reusable_projection_generations(loader, control_schema, previous, snapshot):
    """Resolve reusable source generations, preserving reuse across date advances when no period bound crossed."""
    return (await _resolve_reusable_projection_generations_with_reasons(loader, control_schema, previous, snapshot))[0]


def _collect_reusable_source_requests(
    run, ordered_entries, receipts_by_index, donor_by_generation, cached_generations
) -> tuple[list[tuple[str, str]], list[dict]]:
    from process.registry_fhir_catalog_observed_source import catalog_replacement_scope

    pairs: list[tuple[str, str]] = []
    org_requests: list[dict] = []
    for idx, (generation, disposition) in enumerate(ordered_entries):
        if idx in receipts_by_index or generation in donor_by_generation or generation not in cached_generations:
            continue
        descriptor = disposition.descriptor
        if needs_plan_tier_refresh(run.previous, run.snapshot, descriptor):
            continue
        if not _can_reuse_published_source(run.loader, run.copy_target, run.snapshot, descriptor):
            continue
        coords = descriptor["coordinates"]
        pairs.append((generation, coords["source_id"]))
        org_requests.append(
            {
                "source_generation": generation,
                "endpoint_id": descriptor["endpoint_id"],
                "replacement_scope": catalog_replacement_scope(descriptor),
                "source_id": coords["source_id"],
                "dataset_schema": coords["dataset_schema"],
                "dataset_id": coords["dataset_id"],
                "producer_id": coords["producer_id"],
                "edition_id": coords["edition_id"],
                "source_aliases": list(descriptor["source_aliases"]),
                "expected_accepted_at": disposition.accepted_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
            }
        )
    return pairs, org_requests


async def _preverify_reusable_sources(
    run, ordered_entries, receipts_by_index, donor_by_generation, cached_generations
) -> None:
    """Batch-verify copied organizations, bindings, and relationships for candidate-reusable published sources."""
    if not hasattr(run.loader, "is_in_transaction") or not run.loader.is_in_transaction():
        return
    scope = _candidate_projection(run.loader, run.copy_target, run.snapshot)
    if scope is None or not scope.get("previous_schema"):
        return
    pairs, org_requests = _collect_reusable_source_requests(
        run, ordered_entries, receipts_by_index, donor_by_generation, cached_generations
    )
    if not pairs:
        return
    scope["verified_reused_relationships"] = await verify_reusable_candidate_relationships_batch(
        run.loader, run.copy_target, scope["previous_schema"], pairs, run.snapshot["metadata_generation"]
    )
    scope["verified_reused_organizations"] = await verify_reusable_candidate_organizations_batch(
        run.loader,
        run.copy_target,
        scope["previous_schema"],
        org_requests,
        metadata_generation=run.snapshot["metadata_generation"],
        approved_revision=run.snapshot["metadata_approved_revision"],
        control_schema=run.config.grant.control_schema,
    )


@dataclass(frozen=True, slots=True)
class _SourceProjectionRun:
    config: Any
    loader: Any
    source_reads: Any
    copy_target: Any
    snapshot: dict
    previous: Any
    donor_by_generation: dict
    cached_generations: set


async def _project_single_catalog_source(run: _SourceProjectionRun, generation, disposition):
    """Stage observations if needed and project one non-native catalog source."""
    source_connection, reference_workspace, exports_by_profile = run.source_reads
    export = _source_catalog_export(disposition.descriptor, exports_by_profile)
    if export is None and source_connection is None:
        raise ValueError("registry_fhir_catalog_source_reader_required")
    export_options = {"source_export": export} if export is not None else {}
    report = current_fhir_catalog_report()
    if report:
        report.source_started(generation)
    extraction_by_kind = {"reused_observations": True}
    needs_refresh = needs_plan_tier_refresh(run.previous, run.snapshot, disposition.descriptor)
    if needs_refresh:
        await _remove_stale_observations(run.loader, run.copy_target, generation)
        _invalidate_verified_reused_caches(run.loader, run.copy_target, run.snapshot, (generation,))
    if generation in run.donor_by_generation:
        extraction_by_kind["reused_metadata_generation"] = run.donor_by_generation[generation]
    elif generation not in run.cached_generations or needs_refresh:
        extraction_by_kind = await stage_fhir_catalog_source(
            source_connection,
            run.loader,
            run.copy_target,
            disposition,
            loader_role=run.config.loader_role,
            control_schema=run.config.grant.control_schema,
            reference_workspace=reference_workspace,
            **export_options,
        )
    elif disposition.descriptor["profile"] == "retained_normalized":
        disposition = await _refresh_retained_descriptor(run.loader, run.copy_target, generation, disposition)
    projection = await project_fhir_catalog_source(
        run.loader,
        run.copy_target,
        disposition,
        run.snapshot,
        grant=run.config.grant,
        loader_role=run.config.loader_role,
        source_connection=source_connection,
        **export_options,
    )
    if report:
        report.source_prepared(generation, extraction_by_kind, projection)
    return {"extraction": extraction_by_kind, "projection": projection}


async def _project_catalog_sources(
    config, loader, source_reads, copy_target, snapshot, previous, current_by_generation, *, source_companies_only=False
):
    """Project admitted inputs normally, or reuse exact cached facts without Source calls or allocation."""
    if source_companies_only:
        return await _project_cached_catalog_sources(
            config, loader, copy_target, snapshot, previous, current_by_generation
        )
    cached_generations = {entry["source_generation"] for entry in previous["source_vector_json"]} if previous else set()
    donor_by_generation = await _reuse_catalog_observations(
        config, loader, copy_target, snapshot, previous, current_by_generation
    )
    ordered_entries = list(current_by_generation.items())
    receipts_by_index = await _stage_native_catalog_batch(config, loader, copy_target, ordered_entries, snapshot)
    run = _SourceProjectionRun(
        config=config,
        loader=loader,
        source_reads=source_reads,
        copy_target=copy_target,
        snapshot=snapshot,
        previous=previous,
        donor_by_generation=donor_by_generation,
        cached_generations=cached_generations,
    )
    await _preverify_reusable_sources(run, ordered_entries, receipts_by_index, donor_by_generation, cached_generations)
    try:
        for idx, (generation, disposition) in enumerate(ordered_entries):
            if idx in receipts_by_index:
                continue
            receipts_by_index[idx] = await _project_single_catalog_source(run, generation, disposition)
    finally:
        _invalidate_verified_reused_caches(loader, copy_target, snapshot)
    return [receipts_by_index[idx] for idx in range(len(ordered_entries))]


async def _reuse_catalog_observations(config, loader, copy_target, snapshot, previous, current_by_generation):
    open_donor_reader = _OBSERVATION_READER.get()
    if open_donor_reader is None:
        return {}
    return await copy_pending_fhir_observations(
        loader,
        copy_target,
        snapshot,
        previous,
        current_by_generation,
        open_donor_reader(),
        loader_role=config.loader_role,
        control_schema=config.grant.control_schema,
    )


async def _remove_stale_observations(loader, copy_target, generation):
    namespace = storage_identifier(copy_target.schema_name)
    for table in ("registry_fhir_catalog_observation", "registry_fhir_catalog_source"):
        await loader.execute(f"DELETE FROM {namespace}.{table} WHERE source_generation=$1", generation)


async def _refresh_retained_descriptor(loader, copy_target, generation, disposition):
    """Refresh a retained locator while keeping its committed acceptance timestamp and source identity."""
    accepted_at = await loader.fetchval(
        f"UPDATE {storage_identifier(copy_target.schema_name)}.registry_fhir_catalog_source "
        "SET descriptor_json=$2::jsonb WHERE source_generation=$1 RETURNING accepted_at",
        generation,
        canonical_json(disposition.descriptor),
    )
    if accepted_at is None:
        raise ValueError("registry_fhir_catalog_retained_source_missing")
    return replace(disposition, accepted_at=accepted_at)


async def _project_cached_catalog_sources(config, loader, copy_target, snapshot, previous, current_by_generation):
    """Refresh relationships from copied facts while preserving all network identities and extraction pins."""
    cached_generations = {entry["source_generation"] for entry in previous["source_vector_json"]} if previous else set()
    projection_receipts = []
    for generation, disposition in current_by_generation.items():
        if generation not in cached_generations or needs_plan_tier_refresh(previous, snapshot, disposition.descriptor):
            raise ValueError("registry_fhir_catalog_source_companies_history_changed")
        projection = await project_fhir_catalog_relationships(
            loader,
            copy_target,
            disposition,
            snapshot,
            grant=config.grant,
            loader_role=config.loader_role,
            status="last_good" if disposition.descriptor["profile"] == "retained_normalized" else "current",
        )
        if disposition.descriptor["profile"] != "retained_normalized" and supports_plan_tiers(disposition.descriptor):
            context = _source_projection_context(disposition, snapshot, generation, "current")
            projection += await _carried_plan_tier_relationships(
                loader,
                copy_target,
                disposition.descriptor,
                context,
                snapshot,
                config.grant,
                {"loader_role": config.loader_role, "control_schema": config.grant.control_schema},
            )
        projection_receipts.append(
            {"extraction": {"reused_observations": True}, "projection": {"relationships": projection}}
        )
    return projection_receipts


def _source_catalog_export(descriptor, exports_by_profile):
    if (
        exports_by_profile is None
        or descriptor["profile"] == "retained_normalized"
        or descriptor["admission"]["kind"] != "catalog_observation"
    ):
        return None
    profile = parse_fhir_catalog_source_profile(descriptor["native_read_profile"])
    export = exports_by_profile.get(canonical_json(profile.document()))
    if export is None:
        raise ValueError("registry_fhir_catalog_source_export_required")
    return export


async def _seal_catalog_snapshot(config, copy_target, snapshot, sealer_pool):
    """Validate frozen candidate data before recording completion through its existing claim."""
    async with sealer_pool.acquire() as connection, connection.transaction():
        store, preparation_record, claim = await admit_catalog_preparation(
            connection,
            snapshot,
            control_schema=config.grant.control_schema,
            roles=named_catalog_preparation_roles(config),
        )
        if claim is not None:
            await store.yield_named_claim(claim)
        if preparation_record["state"] == "handed_off":
            return "handed_off"
        if preparation_record["state"] not in {"frozen", "validated"}:
            raise ValueError("registry_fhir_catalog_preparation_state_invalid")
    preparation = catalog_snapshot_preparation(snapshot)
    validation_pool_factory = current_catalog_validation_pool_factory() or _sealer_validation_pool_factory(config)
    try:
        async with sealer_pool.acquire() as sealer, fhir_catalog_registry_reads(sealer), sealer.transaction():
            with catalog_validation_pool_factory(validation_pool_factory):
                receipt = await validate_fhir_catalog_snapshot_data(
                    sealer,
                    copy_target,
                    expected_snapshot=snapshot,
                    control_schema=config.grant.control_schema,
                    standing_grant=config.grant,
                )
            snapshot.update(
                custody_json={**receipt, "preparation": preparation},
                accounting_json={**snapshot.get("accounting_json", {}), **receipt["tables"]},
            )
    except ValueError as refusal:
        await _abandon_refused_catalog_candidate(config, snapshot, sealer_pool, refusal)
        raise
    await _record_catalog_validation(config, copy_target, snapshot, sealer_pool, receipt)
    return "validated"


async def _abandon_refused_catalog_candidate(config, snapshot, sealer_pool, refusal):
    """Abandon a refused frozen candidate and free its generation so a rerun builds a new one."""
    control = storage_identifier(config.grant.control_schema)
    reason = hashlib.sha256(canonical_json({"refusal": [str(arg) for arg in refusal.args]}).encode()).hexdigest()
    try:
        async with sealer_pool.acquire() as sealer, sealer.transaction():
            store, preparation_record, claim = await admit_catalog_preparation(
                sealer,
                snapshot,
                control_schema=config.grant.control_schema,
                roles=named_catalog_preparation_roles(config),
            )
            if claim is None:
                raise ValueError("registry_fhir_catalog_preparation_state_invalid")
            await store.request_cancel(
                str(preparation_record["preparation_id"]), preparation_record["admission_sha256"]
            )
            await store.abandon(claim, reason_sha256=reason)
            unregistered = await sealer.execute(
                f"DELETE FROM {control}.registry_fhir_catalog_snapshot "
                "WHERE metadata_generation=$1 AND schema_name=$2 AND published_at IS NULL",
                snapshot["metadata_generation"],
                snapshot["schema_name"],
            )
            if unregistered != "DELETE 1":
                raise ValueError("registry_fhir_catalog_preparation_state_invalid")
    except Exception as error:
        refusal.add_note(
            f"Refused catalog candidate was not abandoned ({type(error).__name__}): {snapshot['schema_name']}"
        )


async def _record_catalog_validation(config, copy_target, snapshot, sealer_pool, receipt):
    """Persist completed data validation and yield the claim in the same sealer transaction."""
    async with sealer_pool.acquire() as sealer, sealer.transaction():
        store, preparation_record, claim = await admit_catalog_preparation(
            sealer,
            snapshot,
            control_schema=config.grant.control_schema,
            roles=named_catalog_preparation_roles(config),
        )
        if claim is None or preparation_record["state"] not in {"frozen", "validated"}:
            raise ValueError("registry_fhir_catalog_preparation_state_invalid")
        await store.validate_named(
            claim,
            {
                "kind": "catalog",
                "candidate_id": copy_target.candidate_id,
                "data": {key: receipt[key] for key in ("metadata_generation", "tables", "content_sha256")},
            },
        )
        await sealer.execute(
            f"UPDATE {storage_identifier(config.grant.control_schema)}.registry_fhir_catalog_snapshot "
            "SET custody_json=$2::jsonb,accounting_json=$3::jsonb WHERE metadata_generation=$1 AND published_at IS NULL",
            snapshot["metadata_generation"],
            canonical_json(snapshot["custody_json"]),
            canonical_json(snapshot["accounting_json"]),
        )
        await store.yield_named_claim(claim)


async def project_manual_fhir_catalog(connection, target, snapshot, *, loader_role, control_schema):
    """Carry approved network names and explicit insurer/group relationships forward."""
    network_count = await _project_manual_networks(connection, target, snapshot, loader_role, control_schema)
    relationship_count = await _project_manual_links(connection, target, snapshot, loader_role, control_schema)
    return {"networks": network_count, "relationships": relationship_count}


async def _project_manual_networks(connection, copy_target, snapshot, loader_role, control_schema):
    control = storage_identifier(control_schema)
    generation, revision = snapshot["metadata_generation"], snapshot["metadata_approved_revision"]
    options_by_name = {"loader_role": loader_role, "control_schema": control_schema}
    after, network_count = 0, 0
    while True:
        network_records = await connection.fetch(
            f"SELECT record_json::text AS document FROM {control}.registry_approved_record "
            "WHERE approved_revision=$1 AND record_kind='network' AND record_key::integer>$2 "
            "ORDER BY record_key::integer LIMIT $3",
            revision,
            after,
            PAGE_ROWS,
        )
        if not network_records:
            break
        network_documents = [json.loads(network_document["document"]) for network_document in network_records]
        network_rows = [
            (
                generation,
                network_document["network_id"],
                network_document["display_name"],
                canonical_json(network_document.get("aliases", [])),
                network_document["archived"],
                network_document["revision"],
                network_document.get("benefit_codes"),
                "\n".join((network_document["display_name"], *network_document.get("aliases", []))).lower(),
            )
            for network_document in network_documents
        ]
        await write_fhir_catalog_rows(
            connection, copy_target, "registry_fhir_catalog_network", network_rows, **options_by_name
        )
        after = network_documents[-1]["network_id"]
        network_count += len(network_rows)
    return network_count


async def _project_manual_links(connection, copy_target, snapshot, loader_role, control_schema):
    control, namespace = storage_identifier(control_schema), storage_identifier(copy_target.schema_name)
    revision = snapshot["metadata_approved_revision"]
    options_by_name = {"loader_role": loader_role, "control_schema": control_schema}
    relationship_count = 0
    await connection.execute(
        f"DELETE FROM {namespace}.registry_fhir_catalog_relationship WHERE source_id='registry-manual'"
    )
    cursor = ("", 0)
    while True:
        link_records = await connection.fetch(
            f"WITH approved AS (SELECT record_kind,record_key,record_json FROM {control}.registry_approved_record "
            "WHERE approved_revision=$1), links AS ("
            "SELECT company.record_key AS company_key,company.record_json AS company,network_id::integer "
            "FROM approved link JOIN approved company ON company.record_kind='company' "
            "AND company.record_key=link.record_key CROSS JOIN LATERAL "
            "jsonb_array_elements_text(link.record_json->'network_ids') AS network_id "
            "WHERE link.record_kind='company_links' AND link.record_json->'archived'='false'::jsonb "
            "AND company.record_json->'archived'='false'::jsonb) "
            "SELECT company_key,network_id,company::text FROM links "
            f"WHERE EXISTS(SELECT FROM {namespace}.registry_fhir_catalog_network n WHERE n.network_id=links.network_id) "
            'AND (company_key COLLATE "C",network_id)>($2 COLLATE "C",$3) '
            'ORDER BY company_key COLLATE "C",network_id LIMIT $4',
            revision,
            *cursor,
            PAGE_ROWS,
        )
        if not link_records:
            break
        company_pairs = [(link_record, json.loads(link_record["company"])) for link_record in link_records]
        groups_by_id = await _manual_group_lookup(connection, control, revision, company_pairs)
        receipt = await write_fhir_catalog_rows(
            connection,
            copy_target,
            "registry_fhir_catalog_relationship",
            format_manual_fhir_catalog_relationship_rows(company_pairs, groups_by_id, snapshot),
            **options_by_name,
        )
        cursor = (link_records[-1]["company_key"], link_records[-1]["network_id"])
        relationship_count += receipt["input_rows"]
    return relationship_count


async def _manual_group_lookup(connection, control, revision, company_pairs):
    group_ids = sorted(
        {
            assertion["group_id"]
            for _, company_document in company_pairs
            for assertion in company_document.get("group_assertions", ())
            if isinstance(assertion, dict) and isinstance(assertion.get("group_id"), str)
        }
    )
    group_records = await connection.fetch(
        f"SELECT record_json::text FROM {control}.registry_approved_record "
        "WHERE approved_revision=$1 AND record_kind='group' AND record_key=ANY($2::text[])",
        revision,
        group_ids,
    )
    groups_by_id = {
        group_document["group_id"]: group_document
        for group_record in group_records
        if (group_document := json.loads(group_record[0]))
    }
    return groups_by_id


def format_manual_fhir_catalog_relationship_rows(companies, groups_by_id, snapshot):
    """Format approved manual company and group links using current catalog inputs."""
    for link_record, company in companies:
        groups = [
            group_row
            for group_row in company_group_rows(company, groups_by_id, snapshot["as_of"])
            if group_row[0]["group_id"] is not None or group_row[0]["relationship_kind"] == "verified_no_affiliation"
        ]
        for group, status, reason, assertion_id in groups or [(None, "resolved", None, None)]:
            identity_parts = ["registry-manual", link_record["company_key"], link_record["network_id"]]
            if assertion_id is not None:
                identity_parts.append(assertion_id)
            relationship_by_field = {
                "relationship_id": hashlib.sha256(canonical_json(identity_parts).encode()).hexdigest(),
                "source_id": "registry-manual",
                "plan": None,
                "organization_reference": None,
                "company_role": None,
                "company": {"company_id": company["company_id"], "display_name": company["display_name"]},
                "group": group,
                "resolution_status": status,
                "resolution_reason": reason,
            }
            yield (
                snapshot["metadata_generation"],
                relationship_by_field["relationship_id"],
                link_record["network_id"],
                "registry-manual",
                snapshot["mapping_sha256"],
                None,
                UUID(company["company_id"]),
                UUID(group["group_id"]) if group is not None and group["group_id"] is not None else None,
                "\n".join((company["display_name"], *company.get("aliases", []))).lower(),
                "",
                canonical_json(relationship_by_field),
            )


def _organization(document):
    return FHIRCatalogOrganization(
        **{**document, "aliases": tuple(document["aliases"]), "identifiers": tuple(document["identifiers"])}
    )


def _edge(document):
    return catalog_reference_edge(document)


async def stage_fhir_catalog_source(
    source_connection,
    loader,
    copy_target,
    disposition,
    *,
    loader_role,
    control_schema,
    reference_workspace=None,
    source_export=None,
):
    """Recheck an admitted source, then copy compact facts from its pinned read."""
    if type(disposition) is not FHIRCatalogSourceDisposition or disposition.status != "accepted":
        raise ValueError("registry_fhir_catalog_source_not_accepted")
    descriptor = disposition.descriptor
    generation = fhir_catalog_source_generation(descriptor)
    options_by_name = {"loader_role": loader_role, "control_schema": control_schema}
    counts_by_kind = {"source_rows": 0, "observation_rows": 0, "copy_batches": 0, "payload_bytes": 0}
    started = perf_counter()

    async def observations(observation_rows):
        """Copy one bounded observation batch and accumulate its receipt."""
        receipt = await write_fhir_catalog_rows(
            loader, copy_target, "registry_fhir_catalog_observation", observation_rows, **options_by_name
        )
        counts_by_kind["observation_rows"] += receipt["input_rows"]
        counts_by_kind["copy_batches"] += receipt["batches"]
        counts_by_kind["payload_bytes"] += receipt["payload_bytes"]

    if source_export is not None:
        counts_by_kind["source_rows"] = await source_export["replay"](descriptor, observations)
    else:
        if source_connection is None:
            raise ValueError("registry_fhir_catalog_source_reader_required")
        counts_by_kind["source_rows"] = await replay_fhir_catalog_observations(
            source_connection, descriptor, observations, reference_workspace=reference_workspace
        )
    await write_fhir_catalog_rows(
        loader,
        copy_target,
        "registry_fhir_catalog_source",
        [_staged_source_row(disposition, generation, counts_by_kind)],
        columns=TABLE_COLUMNS["registry_fhir_catalog_source"][:-1],
        **options_by_name,
    )
    counts_by_kind["seconds"] = perf_counter() - started
    return counts_by_kind


async def replay_fhir_catalog_observations(source_connection, descriptor, observations, *, reference_workspace=None):
    """Emit the same compact facts in primary-key order for staging and trusted replay."""
    descriptor = validate_fhir_catalog_source_descriptor(descriptor)
    coordinates = descriptor["coordinates"]
    read_dataset_id = coordinates["dataset_id"]
    if descriptor["profile"] == "retained_normalized":
        retained = retained_fhir_catalog_read_source(descriptor)
        from process.network_fhir_retained_capture import require_retained_fhir_capture

        await require_retained_fhir_capture(source_connection, retained.retained_capture)
        read_schema, read_dataset_id = retained.read_schema_name, retained.dataset_id
        resource_relation_by_field = {"schema": read_schema, "name": "provider_directory_dataset_resource"}
    else:
        read_schema = coordinates["dataset_schema"]
        resource_relation_by_field = descriptor["tables"]["resource"]
    generation = fhir_catalog_source_generation(descriptor)
    count = await _stage_plan_observations(
        source_connection,
        read_schema,
        read_dataset_id,
        descriptor,
        resource_relation_by_field,
        observations,
        generation,
    )
    count += await _stage_reference_observations(
        source_connection,
        read_schema,
        read_dataset_id,
        descriptor,
        resource_relation_by_field,
        reference_workspace,
        observations,
        generation,
    )
    return count


def _staged_source_row(disposition, generation, counts_by_kind):
    descriptor = disposition.descriptor
    return (
        generation,
        descriptor["coordinates"]["source_id"],
        canonical_json(descriptor),
        descriptor["profile"],
        counts_by_kind["source_rows"],
        counts_by_kind["observation_rows"],
        disposition.accepted_at,
    )


def _partition_catalog_plan_rows(resource_batch, profile):
    """Separate intact non-FHIR plan and non-network organization ids so upstream ids do not abort source staging."""
    valid_rows = []
    skipped_keys = set()
    for source_row in resource_batch:
        if is_non_fhir_insurance_plan_row(source_row, profile) or is_non_fhir_organization_row(source_row, profile):
            row_key = (source_row["resource_type"], source_row["resource_id"])
            if row_key in skipped_keys:
                raise FHIRCatalogExtractionError("registry_fhir_catalog_duplicate_resource")
            skipped_keys.add(row_key)
            continue
        valid_rows.append(source_row)
    return valid_rows, len(skipped_keys)


async def _stage_plan_observations(
    source_connection,
    read_schema,
    dataset_id,
    descriptor,
    resource_relation,
    observations,
    generation,
):
    source_count = 0
    async for resource_batch in iter_fhir_catalog_pages(
        source_connection,
        schema_name=read_schema,
        dataset_id=dataset_id,
        resource_types=("Organization", "InsurancePlan"),
        resource_relation=resource_relation,
    ):
        valid_rows, skipped = _partition_catalog_plan_rows(resource_batch, descriptor["profile"])
        source_count += skipped
        if not valid_rows:
            continue
        for batch in iter_fhir_catalog_encoded_batches(
            validated_fhir_catalog_subset(resource_batch, valid_rows),
            profile=descriptor["profile"],
            source_uri=descriptor["source_uri"],
            plan_tiers=supports_plan_tiers(descriptor),
        ):
            source_count += batch.source_rows
            observation_rows = [
                (generation, "Organization", org.resource_id, "organization", 0, org_json)
                for org, org_json in batch.organizations
            ]
            ordinals_by_resource = {}
            for edge, edge_json in batch.edges:
                key = (edge.owner_resource_type, edge.owner_resource_id)
                ordinal = ordinals_by_resource.get(key, 0)
                observation_rows.append((generation, *key, "edge", ordinal, edge_json))
                ordinals_by_resource[key] = ordinal + 1
            await observations(sorted(observation_rows, key=lambda row: row[:5]))
    return source_count


async def _stage_reference_observations(
    source_connection,
    read_schema,
    dataset_id,
    descriptor,
    resource_relation,
    reference_workspace,
    observations,
    generation,
):
    stage_references = (
        staged_plan_tier_references if supports_plan_tiers(descriptor) else staged_fhir_catalog_references
    )
    async with stage_references(
        source_connection,
        schema_name=read_schema,
        dataset_id=dataset_id,
        source_uri=descriptor["source_uri"],
        resource_relation=resource_relation,
        workspace=reference_workspace,
    ) as references:
        async for batch in references.iter_batches():
            await observations(
                [
                    (
                        generation,
                        ref.edge.owner_resource_type,
                        ref.edge.owner_resource_id,
                        "edge",
                        ref.reference_ordinal,
                        canonical_json(asdict(ref.edge)),
                    )
                    for ref in batch
                ]
            )
    return references.accounting.source_rows


async def _approved_maps(connection, control_schema, revision):
    # The candidate's repeatable-read transaction pins the input records. Each source still computes
    # its own as-of enrichment, including its crosswalk, alias scope and surviving bindings.
    scope = _CANDIDATE_PROJECTION.get()
    cache = scope["records"] if scope and scope["loader"] is connection else None
    key = (control_schema, revision)
    if cache is not None and key in cache:
        return cache[key]
    records = await connection.fetch(
        f"SELECT record_kind,record_json::text AS document FROM {storage_identifier(control_schema)}.registry_approved_record "
        "WHERE approved_revision=$1 AND record_kind=ANY($2::text[]) "
        "ORDER BY record_kind,record_key LIMIT 2001",
        revision,
        ["company", "group"],
    )
    by_kind = {"company": [], "group": []}
    for record in records:
        by_kind[record["record_kind"]].append(json.loads(record["document"]))
    if any(len(values) > PAGE_ROWS for values in by_kind.values()):
        raise ValueError("registry_fhir_catalog_mapping_batch_bounds")
    records_by_kind = tuple(by_kind["company"]), tuple(by_kind["group"])
    if cache is not None:
        cache[key] = records_by_kind
    return records_by_kind


def _compiled_approved_maps(connection, control_schema, revision, companies, groups, as_of):
    """Compile approved company/group maps once per candidate projection scope and as_of date."""
    scope = _CANDIDATE_PROJECTION.get()
    cache = scope.setdefault("compiled_approved_maps", {}) if scope and scope["loader"] is connection else None
    key = (control_schema, revision, as_of)
    if cache is not None and key in cache:
        cached_companies, cached_groups, cached = cache[key]
        if cached_companies is companies and cached_groups is groups:
            return cached
    compiled = compile_fhir_catalog_approved_maps(companies, groups, as_of)
    if cache is not None:
        cache[key] = (companies, groups, compiled)
    return compiled


def _can_reuse_published_source(connection, copy_target, snapshot, descriptor) -> bool:
    scope = _candidate_projection(connection, copy_target, snapshot)
    generation = fhir_catalog_source_generation(descriptor)
    return is_reusable_published_source(
        scope, descriptor, automatic_network_hygiene_kind(descriptor), copy_target, generation
    )


async def _reuse_published_relationships(
    connection, copy_target, previous_schema, descriptor, snapshot, grant, loader_role, has_reused_organizations
):
    if previous_schema is None:
        return None
    generation = fhir_catalog_source_generation(descriptor)
    scope = _candidate_projection(connection, copy_target, snapshot)
    verified_cache = scope.get("verified_reused_relationships") if scope is not None else None
    reused = None
    if has_reused_organizations:
        if verified_cache is not None and generation in verified_cache:
            reused = verified_cache.pop(generation)
        else:
            reused = await reusable_candidate_relationship_count(
                connection, copy_target, previous_schema, descriptor, snapshot["metadata_generation"]
            )
    elif verified_cache is not None:
        verified_cache.pop(generation, None)
    if reused is None:
        reused = await _copy_matching_source_relationships(
            connection, copy_target, previous_schema, descriptor, snapshot, grant, loader_role
        )
    return reused


def _try_consume_verified_organizations(connection, copy_target, snapshot, descriptor, generation: str) -> dict | None:
    """Consume a pre-verified copied Organization summary if within automatic network limits."""
    scope = _candidate_projection(connection, copy_target, snapshot)
    verified_orgs = scope.get("verified_reused_organizations") if scope is not None else None
    if not (
        verified_orgs
        and generation in verified_orgs
        and _can_reuse_published_source(connection, copy_target, snapshot, descriptor)
    ):
        return None
    verified_org = verified_orgs.pop(generation)
    remaining = _AUTOMATIC_NETWORKS_REMAINING.get()
    limit = AUTOMATIC_NETWORKS_PER_SOURCE if remaining is None else min(remaining, AUTOMATIC_NETWORKS_PER_SOURCE)
    if verified_org.networks > limit:
        return None
    if remaining is not None:
        _AUTOMATIC_NETWORKS_REMAINING.set(remaining - verified_org.networks)
    return {
        "created_networks": 0,
        "networks": verified_org.networks,
        "batches": verified_org.batches,
        "reused_organizations": True,
    }


def _consume_prefetched_network_budget(source_id: str, count: int) -> None:
    remaining = _AUTOMATIC_NETWORKS_REMAINING.get()
    limit = AUTOMATIC_NETWORKS_PER_SOURCE if remaining is None else min(remaining, AUTOMATIC_NETWORKS_PER_SOURCE)
    if count > limit:
        scope_label = "catalog" if limit < AUTOMATIC_NETWORKS_PER_SOURCE else f"source {source_id}"
        raise ValueError(f"registry_fhir_catalog_automatic_network_limit_exceeded: {scope_label}")
    if remaining is not None:
        _AUTOMATIC_NETWORKS_REMAINING.set(remaining - count)


async def _project_org_records_pages(
    connection, copy_target, disposition, snapshot, pages_iter, projection_options_by_name
):
    """Project pages of Organization records and accumulate created/reused network counters."""
    descriptor = disposition.descriptor
    counts_by_kind = {"created_networks": 0, "networks": 0, "batches": 0}
    has_reused_all_pages = _can_reuse_published_source(connection, copy_target, snapshot, descriptor)
    grant = projection_options_by_name["grant"]
    loader_role = projection_options_by_name["loader_role"]
    source_connection = projection_options_by_name["source_connection"]
    source_export = projection_options_by_name["source_export"]
    export_options = {"source_export": source_export} if source_export is not None else {}
    async for organization_records in pages_iter:
        legacy_by_organization = await _legacy_identity_inputs(
            None if descriptor["profile"] == "retained_normalized" else source_connection,
            connection,
            descriptor,
            tuple(org_record["resource_id"] for org_record in organization_records),
            storage_identifier(grant.control_schema),
            **export_options,
        )
        created, count, is_page_reused = await _project_network_page(
            connection,
            copy_target,
            disposition,
            snapshot,
            organization_records,
            grant,
            loader_role,
            legacy_by_organization,
        )
        has_reused_all_pages = has_reused_all_pages and is_page_reused
        counts_by_kind["created_networks"] += created
        counts_by_kind["networks"] += count
        counts_by_kind["batches"] += 1
    if has_reused_all_pages:
        counts_by_kind["reused_organizations"] = True
    return counts_by_kind


async def _iter_prefetched_org_pages(prefetched_organizations):
    for offset in range(0, len(prefetched_organizations), PAGE_ROWS):
        yield prefetched_organizations[offset : offset + PAGE_ROWS]


async def _iter_sql_org_pages(connection, namespace, generation, hygiene_kind):
    after = ""
    while organization_records := await _network_organization_page(
        connection, namespace, generation, after, hygiene_kind=hygiene_kind
    ):
        yield organization_records
        after = organization_records[-1]["resource_id"]


async def _project_source_organizations(
    connection,
    copy_target,
    disposition,
    snapshot,
    *,
    grant,
    loader_role,
    source_connection=None,
    source_export=None,
):
    """Resolve and write one source's automatic network Organization records, reusing verified copies when intact."""
    descriptor = disposition.descriptor
    generation = fhir_catalog_source_generation(descriptor)
    reused_counts = _try_consume_verified_organizations(connection, copy_target, snapshot, descriptor, generation)
    if reused_counts is not None:
        return reused_counts
    projection_options_by_name = {
        "grant": grant,
        "loader_role": loader_role,
        "source_connection": source_connection,
        "source_export": source_export,
    }
    hygiene_kind = automatic_network_hygiene_kind(descriptor)
    prefetched_map = _PREFETCHED_ORGANIZATIONS.get()
    if prefetched_map is not None and generation in prefetched_map and hygiene_kind is None:
        prefetched_orgs = prefetched_map[generation]
        _consume_prefetched_network_budget(descriptor["coordinates"]["source_id"], len(prefetched_orgs))
        return await _project_org_records_pages(
            connection,
            copy_target,
            disposition,
            snapshot,
            _iter_prefetched_org_pages(prefetched_orgs),
            projection_options_by_name,
        )
    namespace = storage_identifier(copy_target.schema_name)
    await _prepare_network_targets(
        connection, namespace, generation, descriptor["coordinates"]["source_id"], hygiene_kind=hygiene_kind
    )
    counts_by_kind = await _project_org_records_pages(
        connection,
        copy_target,
        disposition,
        snapshot,
        _iter_sql_org_pages(connection, namespace, generation, hygiene_kind),
        projection_options_by_name,
    )
    if uses_network_targets_table(hygiene_kind) and not _has_shared_network_targets_stage(connection):
        await connection.execute("DROP TABLE pg_temp.fhir_catalog_network_targets")
    return counts_by_kind


async def project_fhir_catalog_source(
    connection,
    copy_target,
    disposition,
    snapshot,
    *,
    grant,
    loader_role,
    source_connection=None,
    source_export=None,
):
    """Allocate identities and project one staged source without row-wise SQL."""
    descriptor = disposition.descriptor
    started = perf_counter()
    scope = _candidate_projection(connection, copy_target, snapshot)
    can_reuse_published = _can_reuse_published_source(connection, copy_target, snapshot, descriptor)
    counts_by_kind = await _project_source_organizations(
        connection,
        copy_target,
        disposition,
        snapshot,
        grant=grant,
        loader_role=loader_role,
        source_connection=source_connection,
        source_export=source_export,
    )
    reused = await _reuse_published_relationships(
        connection,
        copy_target,
        scope["previous_schema"] if can_reuse_published else None,
        descriptor,
        snapshot,
        grant,
        loader_role,
        bool(counts_by_kind.get("reused_organizations")),
    )
    counts_by_kind["relationships"] = (
        reused
        if reused is not None
        else await project_fhir_catalog_relationships(
            connection,
            copy_target,
            disposition,
            snapshot,
            grant=grant,
            loader_role=loader_role,
            status="last_good" if descriptor["profile"] == "retained_normalized" else "current",
        )
    )
    if reused is not None:
        counts_by_kind["reused_relationships"] = reused
    if supports_plan_tiers(descriptor):
        typed_counts = await _project_plan_tier_source(
            connection, copy_target, disposition, snapshot, grant, loader_role
        )
        for kind, count in typed_counts.items():
            counts_by_kind[kind] += count
    counts_by_kind["seconds"] = perf_counter() - started
    return counts_by_kind


_copy_matching_source_relationships = copy_matching_source_relationships


async def _create_network_targets(connection, namespace, generation):
    """Collect exact observed Organization targets in the existing bounded projection workspace."""
    if _has_shared_network_targets_stage(connection):
        await connection.execute("TRUNCATE pg_temp.fhir_catalog_network_targets")
    else:
        await connection.execute(
            "CREATE TEMP TABLE fhir_catalog_network_targets(resource_id text PRIMARY KEY) ON COMMIT DROP"
        )
    await connection.execute(
        f"INSERT INTO pg_temp.fhir_catalog_network_targets SELECT DISTINCT document_json->>'network_resource_id' "
        f"FROM {namespace}.registry_fhir_catalog_observation WHERE source_generation=$1 AND observation_kind='edge' "
        "AND document_json->>'network_resource_id' IS NOT NULL",
        generation,
    )


async def _write_plan_tier_projection_page(connection, copy_target, descriptor, snapshot, projection, options_by_name):
    """Replace bindings, write one plan-tier page, and invalidate affected reuse caches."""
    from process.registry_fhir_plan_tier_catalog import replace_plan_tier_bindings

    namespace = storage_identifier(copy_target.schema_name)
    relations_by_kind = {
        kind: namespace + ".registry_fhir_catalog_" + kind for kind in ("binding", "relationship", "source")
    }
    should_track_affected = _has_verified_reused_relationships(connection, copy_target, snapshot)
    affected_generations = await replace_plan_tier_bindings(
        connection,
        relations_by_kind,
        descriptor,
        [json.loads(binding_row[4])["source_key"] for binding_row in projection.binding_rows],
        **({"return_affected": True} if should_track_affected else {}),
    )
    if should_track_affected:
        _invalidate_verified_reused_caches(connection, copy_target, snapshot, affected_generations)
    await _invalidate_overwritten_projection_owners(
        connection, copy_target, snapshot, projection.binding_rows, projection.relationship_rows
    )
    loader_role = options_by_name["loader_role"]
    control_schema = options_by_name["control_schema"]
    await _write_network_projection(connection, copy_target, projection, loader_role, control_schema)
    await write_fhir_catalog_rows(
        connection,
        copy_target,
        "registry_fhir_catalog_relationship",
        projection.relationship_rows,
        loader_role=loader_role,
        control_schema=control_schema,
    )
    touched_network_ids = {net_row[1] for net_row in projection.network_rows} | {
        bind_row[1] for bind_row in projection.binding_rows
    }
    generation = options_by_name["generation"]
    _invalidate_verified_reused_relationships(connection, copy_target, snapshot, (generation,))
    _invalidate_verified_reused_organizations(
        connection,
        copy_target,
        snapshot,
        generations=(generation,),
        network_ids=touched_network_ids,
        endpoint_id=descriptor["endpoint_id"],
    )


async def _project_plan_tier_source(connection, copy_target, disposition, snapshot, grant, loader_role):
    """Allocate and write only exact typed evidence after ordinary Organization projection."""
    descriptor = disposition.descriptor
    generation = fhir_catalog_source_generation(descriptor)
    counts_by_kind = {"created_networks": 0, "networks": 0, "relationships": 0}
    from process.registry_fhir_plan_tier_catalog import plan_tier_pages, plan_tier_projection

    context = _source_projection_context(disposition, snapshot, generation, "current")
    options_by_name = {
        "loader_role": loader_role,
        "control_schema": grant.control_schema,
        "generation": generation,
    }
    async for pairs in plan_tier_pages(connection, copy_target.schema_name, generation):
        projection, created = await plan_tier_projection(
            connection,
            descriptor,
            context,
            pairs,
            revision=snapshot["metadata_approved_revision"],
            control_schema=grant.control_schema,
            allocate=True,
            as_of=snapshot["as_of"],
        )
        await _write_plan_tier_projection_page(
            connection, copy_target, descriptor, snapshot, projection, options_by_name
        )
        counts_by_kind["created_networks"] += created
        counts_by_kind["networks"] += len(projection.network_rows)
        counts_by_kind["relationships"] += len(projection.relationship_rows)
    return counts_by_kind


def _network_organizations(namespace, hygiene_kind=None):
    return automatic_network_organizations_sql(namespace, hygiene_kind)


async def _prepare_network_targets(connection, namespace, generation, source_id, *, hygiene_kind=None):
    """Reject unreviewed Organization fan-out before allocating any IDs for the source."""
    if uses_network_targets_table(hygiene_kind):
        await _create_network_targets(connection, namespace, generation)
    remaining = _AUTOMATIC_NETWORKS_REMAINING.get()
    limit = AUTOMATIC_NETWORKS_PER_SOURCE if remaining is None else min(remaining, AUTOMATIC_NETWORKS_PER_SOURCE)
    count = await connection.fetchval(
        f"SELECT count(*) FROM (SELECT 1 {_network_organizations(namespace, hygiene_kind)} LIMIT $2) organizations",
        generation,
        limit + 1,
    )
    if count > limit:
        scope = "catalog" if limit < AUTOMATIC_NETWORKS_PER_SOURCE else f"source {source_id}"
        raise ValueError(f"registry_fhir_catalog_automatic_network_limit_exceeded: {scope}")
    if remaining is not None:
        _AUTOMATIC_NETWORKS_REMAINING.set(remaining - count)


async def _network_organization_page(connection, namespace, generation, after, *, hygiene_kind=None):
    return await connection.fetch(
        f"SELECT o.resource_id,o.document_json::text AS document {_network_organizations(namespace, hygiene_kind)} "
        'AND o.resource_id>$2 COLLATE "C" ORDER BY o.resource_id COLLATE "C" LIMIT $3',
        generation,
        after,
        PAGE_ROWS,
    )


def _source_projection_context(disposition, snapshot, generation, status):
    descriptor = disposition.descriptor
    return SourceCatalogContext(
        RegistryNetworkSourceCoordinates(**descriptor["coordinates"]),
        generation,
        snapshot["metadata_generation"],
        disposition.accepted_at,
        descriptor["profile"],
        status=status,
        capture_sha256=descriptor.get("capture_sha256"),
    )


async def _apply_network_page_writes(
    connection, copy_target, snapshot, descriptor, projection, organization_ids, write_options
) -> None:
    """Replace observed bindings, invalidate affected reuse caches, and write one network page."""
    namespace = storage_identifier(copy_target.schema_name)
    generation = fhir_catalog_source_generation(descriptor)
    should_track_affected = _has_verified_reused_relationships(connection, copy_target, snapshot)
    affected_generations = await _replace_observed_bindings(
        connection,
        namespace,
        descriptor,
        organization_ids,
        **({"return_affected": True} if should_track_affected else {}),
    )
    touched_network_ids = {net_row[1] for net_row in projection.network_rows} | {
        bind_row[1] for bind_row in projection.binding_rows
    }
    if should_track_affected:
        _invalidate_verified_reused_relationships(connection, copy_target, snapshot, affected_generations)
        _invalidate_verified_reused_organizations(
            connection,
            copy_target,
            snapshot,
            generations=affected_generations,
            network_ids=touched_network_ids,
            endpoint_id=descriptor["endpoint_id"],
        )
    await _invalidate_overwritten_projection_owners(connection, copy_target, snapshot, projection.binding_rows, ())
    await _write_network_projection(
        connection, copy_target, projection, write_options["loader_role"], write_options["control_schema"]
    )
    _invalidate_verified_reused_relationships(connection, copy_target, snapshot, (generation,))


async def _project_network_page(
    connection,
    copy_target,
    disposition,
    snapshot,
    organization_records,
    grant,
    loader_role,
    legacy_by_organization,
):
    """Resolve one organization page and write its canonical names and bindings."""
    descriptor = disposition.descriptor
    generation = fhir_catalog_source_generation(descriptor)
    namespace, control = storage_identifier(copy_target.schema_name), storage_identifier(grant.control_schema)
    revision = snapshot["metadata_approved_revision"]
    status = "last_good" if descriptor["profile"] == "retained_normalized" else "current"
    context = _source_projection_context(disposition, snapshot, generation, status)
    organizations = tuple(_organization(json.loads(rec["document"])) for rec in organization_records)
    allocation_by_field = await allocate_fhir_catalog_network_ids(
        connection,
        _network_identity_inputs(organizations, descriptor, generation, legacy_by_organization),
        approved_revision=revision,
        control_schema=grant.control_schema,
    )
    if any(rec["conflict"] for rec in allocation_by_field["rows"]):
        raise ValueError("registry_fhir_catalog_identity_conflict")
    if allocation_by_field["created_networks"] > 0:
        _invalidate_verified_reused_organizations(
            connection, copy_target, snapshot, endpoint_id=descriptor["endpoint_id"]
        )
    ids = tuple((rec["organization_id"], rec["network_id"]) for rec in allocation_by_field["rows"])
    canonical_records = await connection.fetch(
        f"SELECT record_json::text FROM {control}.registry_approved_record WHERE approved_revision=$1 "
        "AND record_kind='network' AND record_key=ANY($2::text[])",
        revision,
        [str(key) for _, key in ids],
    )
    projection = format_fhir_catalog_projection(
        organizations, (), ids, context, canonical_networks=tuple(json.loads(rec[0]) for rec in canonical_records)
    )
    organization_ids = [key for key, _ in ids]
    if _can_reuse_published_source(
        connection, copy_target, snapshot, descriptor
    ) and await has_matching_copied_page_projection(
        connection, namespace, descriptor, projection, organization_ids, snapshot["metadata_generation"]
    ):
        return allocation_by_field["created_networks"], len(ids), True
    write_options_by_name = {"loader_role": loader_role, "control_schema": grant.control_schema}
    await _apply_network_page_writes(
        connection, copy_target, snapshot, descriptor, projection, organization_ids, write_options_by_name
    )
    return allocation_by_field["created_networks"], len(ids), False


def _incoming_binding_generations(binding_rows) -> set[str]:
    generations: set[str] = set()
    for binding_row in binding_rows:
        document = json.loads(binding_row[4])
        scope_gen = (document.get("source_scope") or {}).get("source_generation")
        if isinstance(scope_gen, str) and scope_gen:
            generations.add(scope_gen)
        evidence_id = document.get("evidence_id")
        if isinstance(evidence_id, str) and ":" in evidence_id:
            prefix = evidence_id.split(":", 1)[0]
            if prefix:
                generations.add(prefix)
    return generations


async def _invalidate_overwritten_projection_owners(
    connection, copy_target, snapshot, binding_rows, relationship_rows
) -> None:
    """Invalidate any pre-verified generations whose binding or relationship rows are about to be upserted."""
    scope = _candidate_projection(connection, copy_target, snapshot)
    if scope is None or not (scope.get("verified_reused_relationships") or scope.get("verified_reused_organizations")):
        return
    namespace = storage_identifier(copy_target.schema_name)
    metadata_gen = snapshot["metadata_generation"]
    affected: set[str] = _incoming_binding_generations(binding_rows)
    affected.update(rel_row[4] for rel_row in relationship_rows if isinstance(rel_row[4], str) and rel_row[4])
    if binding_rows:
        binding_ids = [binding_row[2] for binding_row in binding_rows]
        existing_binding_owners = await connection.fetch(
            "SELECT DISTINCT source_generation FROM ("
            "SELECT document_json->'source_scope'->>'source_generation' AS source_generation "
            f"FROM {namespace}.registry_fhir_catalog_binding WHERE metadata_generation=$1 AND binding_id=ANY($2::uuid[]) "
            "UNION ALL "
            "SELECT split_part(document_json->>'evidence_id',':',1) "
            f"FROM {namespace}.registry_fhir_catalog_binding WHERE metadata_generation=$1 AND binding_id=ANY($2::uuid[])"
            ") owners WHERE source_generation IS NOT NULL AND source_generation <> ''",
            metadata_gen,
            binding_ids,
        )
        affected.update(owner_row["source_generation"] for owner_row in existing_binding_owners)
    if relationship_rows:
        relationship_ids = [rel_row[1] for rel_row in relationship_rows]
        existing_rel_owners = await connection.fetch(
            f"SELECT DISTINCT source_generation FROM {namespace}.registry_fhir_catalog_relationship "
            "WHERE metadata_generation=$1 AND relationship_id=ANY($2::text[])",
            metadata_gen,
            relationship_ids,
        )
        affected.update(owner_row["source_generation"] for owner_row in existing_rel_owners)
    if affected:
        _invalidate_verified_reused_caches(connection, copy_target, snapshot, affected)


def _network_identity_inputs(organizations, descriptor, generation, legacy_by_organization):
    return tuple(
        FHIRNetworkIdentityInput(
            organization.resource_id,
            descriptor["endpoint_id"],
            tuple(descriptor["source_aliases"]),
            f"{generation}:Organization/{organization.resource_id}",
            *legacy_by_organization.get(organization.resource_id, (None, None)),
        )
        for organization in organizations
    )


async def _write_network_projection(connection, copy_target, projection, loader_role, control_schema):
    for table, projection_rows in (
        ("registry_fhir_catalog_network", projection.network_rows),
        ("registry_fhir_catalog_binding", projection.binding_rows),
    ):
        await write_fhir_catalog_rows(
            connection, copy_target, table, projection_rows, loader_role=loader_role, control_schema=control_schema
        )


async def refresh_carried_fhir_catalog_relationships(
    connection, copy_target, snapshot, *, current_generations, grant, loader_role
):
    """Refresh cached enrichment through surviving bindings without restoring old identities."""
    namespace = storage_identifier(copy_target.schema_name)
    after, relationships = "", 0
    while True:
        source_record = await connection.fetchrow(
            f"SELECT source_generation,descriptor_json::text AS descriptor,accepted_at "
            f"FROM {namespace}.registry_fhir_catalog_source "
            'WHERE source_generation>$1 COLLATE "C" AND NOT(source_generation=ANY($2::text[])) '
            'ORDER BY source_generation COLLATE "C" LIMIT 1',
            after,
            current_generations,
        )
        if source_record is None:
            return relationships
        descriptor = json.loads(source_record["descriptor"])
        from process.registry_native_network_catalog import is_native_catalog_source

        if is_native_catalog_source(descriptor):
            after = source_record["source_generation"]
            continue
        disposition = FHIRCatalogSourceDisposition(
            descriptor["endpoint_id"],
            descriptor["coordinates"]["dataset_id"],
            tuple(descriptor["source_aliases"]),
            len(descriptor["source_aliases"]),
            "accepted",
            None,
            descriptor,
            source_record["accepted_at"],
        )
        relationships += await project_fhir_catalog_relationships(
            connection, copy_target, disposition, snapshot, grant=grant, loader_role=loader_role, status="last_good"
        )
        after = source_record["source_generation"]


class _RelationshipBatchWriter:
    """Coalesce validated 100-edge relationship projections into bounded COPY batches."""

    def __init__(self, connection, copy_target, options_by_name):
        self._connection = connection
        self._copy_target = copy_target
        self._options_by_name = options_by_name
        self._rows = []
        self._bytes = 21

    async def append_many(self, rows):
        """Append projected relationship rows and flush whenever row or byte bounds fill."""
        for row in rows:
            row_bytes = 2 + sum(8 + _payload_size(value) for value in row)
            if self._rows and (
                len(self._rows) >= _COALESCED_WRITE_ROWS or self._bytes + row_bytes > STORE_DEFAULT_BYTES
            ):
                await self.flush()
            self._rows.append(row)
            self._bytes += row_bytes

    async def flush(self):
        """Write any buffered relationship rows in exact input order and reset the buffer."""
        if not self._rows:
            return
        await write_fhir_catalog_rows(
            self._connection,
            self._copy_target,
            "registry_fhir_catalog_relationship",
            self._rows,
            max_rows=_COALESCED_WRITE_ROWS,
            max_bytes=STORE_DEFAULT_BYTES,
            **self._options_by_name,
        )
        self._rows.clear()
        self._bytes = 21


def _needed_organization_ids(edges):
    needed_ids = {edge.network_resource_id for edge in edges if edge.network_resource_id is not None}
    for edge in edges:
        for reference in (edge.owner_ref, edge.administrator_ref):
            if reference:
                needed_ids.add(urlsplit(reference).path.rstrip("/").rsplit("/", 1)[-1])
    return needed_ids


def _part_of_parent_id(part_of_ref):
    if part_of_ref is None:
        return None
    return _PART_OF_PREFIX_RE.sub("", part_of_ref)


async def _surviving_organization_bindings(connection, namespace, generation):
    """Resolve all surviving exact Organization bindings for one source generation in a single C-collated range scan."""
    if not hasattr(connection, "fetch"):
        return None
    rows = await connection.fetch(
        "SELECT substr(b.document_json->>'evidence_id',length($1)+15) AS resource_id,b.network_id "
        f"FROM ONLY {namespace}.registry_fhir_catalog_binding b "
        "WHERE (b.document_json->>'evidence_id') COLLATE \"C\">=$1||':Organization/' "
        "AND (b.document_json->>'evidence_id') COLLATE \"C\"<$1||':Organization0'",
        generation,
    )
    return {row["resource_id"]: row["network_id"] for row in rows}


class _SourceRelationshipOrgCache:
    """Bounded per-source cache of Organization observations and 1-level part_of parents."""

    def __init__(
        self,
        connection,
        namespace,
        generation,
        surviving_bindings,
        *,
        max_entries=_ORG_PREFETCH_CACHE_MAX_ENTRIES,
        max_bytes=_ORG_PREFETCH_CACHE_MAX_BYTES,
        batch_max_bytes=_ORG_PREFETCH_BATCH_MAX_BYTES,
    ):
        self.connection = connection
        self.namespace = namespace
        self.generation = generation
        self.surviving_bindings = surviving_bindings
        self._max_entries = max_entries
        self._max_bytes = max_bytes
        self._batch_max_bytes = batch_max_bytes
        self._cached_bytes = 0
        self._capped = False
        self._orgs = {}
        self._missing = set()

    def _can_store(self):
        return (
            not self._capped
            and len(self._orgs) + len(self._missing) < self._max_entries
            and self._cached_bytes < self._max_bytes
        )

    def _has_stored_org(self, rid, entry):
        if rid in self._orgs:
            return True
        entry_bytes = entry[2]
        if (
            self._capped
            or len(self._orgs) + len(self._missing) >= self._max_entries
            or self._cached_bytes + entry_bytes > self._max_bytes
        ):
            self._capped = True
            return False
        self._orgs[rid] = entry
        self._cached_bytes += entry_bytes
        return True

    def _has_stored_missing(self, rid):
        if rid in self._missing or rid in self._orgs:
            return True
        entry_bytes = len(rid.encode("utf-8"))
        if (
            self._capped
            or len(self._orgs) + len(self._missing) >= self._max_entries
            or self._cached_bytes + entry_bytes > self._max_bytes
        ):
            self._capped = True
            return False
        self._missing.add(rid)
        self._cached_bytes += entry_bytes
        return True

    @staticmethod
    def _decode_org_rows(org_records):
        fetched = {}
        for org_record in org_records:
            document = org_record["document"]
            org = _organization(json.loads(document))
            row_bytes = len(document.encode("utf-8")) + len(org.resource_id.encode("utf-8"))
            fetched[org.resource_id] = (org, _part_of_parent_id(org.part_of_ref), row_bytes)
        return fetched

    async def _fetch_matched_orgs(self, matched_sql, resource_ids, *, max_bytes=None):
        if max_bytes is None:
            org_records = await self.connection.fetch(
                f'{matched_sql} ORDER BY o.resource_id COLLATE "C"',
                self.generation,
                resource_ids,
            )
            return self._decode_org_rows(org_records), False
        org_records = await self.connection.fetch(
            f"WITH matched AS ({matched_sql}), sized AS ("
            "SELECT resource_id,document,"
            "row_number() OVER ordered AS position,"
            "sum(octet_length(document)+octet_length(resource_id)) OVER ordered AS bytes,"
            "count(*) OVER () AS total_rows "
            'FROM matched WINDOW ordered AS (ORDER BY resource_id COLLATE "C")) '
            "SELECT resource_id,document,total_rows FROM sized "
            'WHERE bytes<=$3 OR position=1 ORDER BY resource_id COLLATE "C"',
            self.generation,
            resource_ids,
            max_bytes,
        )
        is_truncated = bool(org_records) and len(org_records) < int(org_records[0]["total_rows"])
        return self._decode_org_rows(org_records), is_truncated

    async def _fetch_with_parents(self, resource_ids, *, max_bytes=None):
        matched_sql = (
            f"SELECT o.resource_id,o.document_json::text AS document FROM {self.namespace}.registry_fhir_catalog_observation o "
            "WHERE o.source_generation=$1 AND o.resource_type='Organization' AND o.observation_kind='organization' "
            "AND o.resource_id=ANY(ARRAY(SELECT unnest($2::text[]) UNION "
            f"SELECT regexp_replace(parent.document_json->>'part_of_ref','^.*/','') "
            f"FROM {self.namespace}.registry_fhir_catalog_observation parent "
            "WHERE parent.source_generation=$1 AND parent.resource_type='Organization' "
            "AND parent.observation_kind='organization' AND parent.resource_id=ANY($2::text[])))"
        )
        return await self._fetch_matched_orgs(matched_sql, resource_ids, max_bytes=max_bytes)

    async def _fetch_direct(self, resource_ids, *, max_bytes=None):
        matched_sql = (
            f"SELECT o.resource_id,o.document_json::text AS document FROM {self.namespace}.registry_fhir_catalog_observation o "
            "WHERE o.source_generation=$1 AND o.resource_type='Organization' AND o.observation_kind='organization' "
            "AND o.resource_id=ANY($2::text[])"
        )
        return await self._fetch_matched_orgs(matched_sql, resource_ids, max_bytes=max_bytes)

    def _record_fetched(self, requested_ids, fetched, *, include_missing_parents=True, is_truncated=False):
        for rid, entry in fetched.items():
            if not self._has_stored_org(rid, entry):
                break
        if is_truncated or self._capped:
            return
        for rid in requested_ids:
            if rid not in fetched:
                if not self._has_stored_missing(rid):
                    return
                continue
            if not include_missing_parents:
                continue
            parent_id = fetched[rid][1]
            if parent_id is None or parent_id in fetched or parent_id in self._orgs:
                continue
            if not self._has_stored_missing(parent_id):
                return

    async def prefetch_for_edges(self, edges):
        """Prefetch uncached organizations and 1-level parents for a full SQL edge page in bounded chunks."""
        if not self._can_store():
            return
        needed_ids = _needed_organization_ids(edges)
        uncached = sorted(rid for rid in needed_ids if rid not in self._orgs and rid not in self._missing)
        for offset in range(0, len(uncached), _ORG_PREFETCH_CHUNK_SIZE):
            if not self._can_store():
                return
            remaining_bytes = self._max_bytes - self._cached_bytes
            batch_limit = min(self._batch_max_bytes, remaining_bytes)
            chunk = uncached[offset : offset + _ORG_PREFETCH_CHUNK_SIZE]
            fetched, is_truncated = await self._fetch_with_parents(chunk, max_bytes=batch_limit)
            self._record_fetched(chunk, fetched, include_missing_parents=True, is_truncated=is_truncated)
            if is_truncated:
                if remaining_bytes <= self._batch_max_bytes:
                    self._capped = True
                return
        uncached_parents = sorted(
            {
                entry[1]
                for rid in needed_ids
                if (entry := self._orgs.get(rid)) is not None
                and entry[1] is not None
                and entry[1] not in self._orgs
                and entry[1] not in self._missing
            }
        )
        for offset in range(0, len(uncached_parents), _ORG_PREFETCH_CHUNK_SIZE):
            if not self._can_store():
                return
            remaining_bytes = self._max_bytes - self._cached_bytes
            batch_limit = min(self._batch_max_bytes, remaining_bytes)
            chunk = uncached_parents[offset : offset + _ORG_PREFETCH_CHUNK_SIZE]
            fetched, is_truncated = await self._fetch_direct(chunk, max_bytes=batch_limit)
            self._record_fetched(chunk, fetched, include_missing_parents=False, is_truncated=is_truncated)
            if is_truncated:
                if remaining_bytes <= self._batch_max_bytes:
                    self._capped = True
                return

    async def resolve_for_edges(self, edges):
        """Reconstruct the exact C-collated (organizations, network_ids) tuple for one 100-edge group."""
        needed_ids = _needed_organization_ids(edges)
        if not needed_ids:
            return (), ()
        transient = {}
        missing_direct = sorted(rid for rid in needed_ids if rid not in self._orgs and rid not in self._missing)
        for offset in range(0, len(missing_direct), _ORG_PREFETCH_CHUNK_SIZE):
            chunk = missing_direct[offset : offset + _ORG_PREFETCH_CHUNK_SIZE]
            fetched, _truncated = await self._fetch_with_parents(chunk)
            transient.update(fetched)
            if self._can_store():
                self._record_fetched(chunk, fetched, include_missing_parents=True)
        parent_ids = set()
        for rid in needed_ids:
            entry = self._orgs.get(rid) or transient.get(rid)
            if entry is not None and entry[1] is not None:
                parent_ids.add(entry[1])
        missing_parents = sorted(
            pid for pid in parent_ids if pid not in self._orgs and pid not in transient and pid not in self._missing
        )
        for offset in range(0, len(missing_parents), _ORG_PREFETCH_CHUNK_SIZE):
            chunk = missing_parents[offset : offset + _ORG_PREFETCH_CHUNK_SIZE]
            fetched, _truncated = await self._fetch_direct(chunk)
            transient.update(fetched)
            if self._can_store():
                self._record_fetched(chunk, fetched, include_missing_parents=False)
        all_ids = needed_ids | parent_ids
        present = sorted(rid for rid in all_ids if rid in self._orgs or rid in transient)
        organizations = tuple((self._orgs.get(rid) or transient[rid])[0] for rid in present)
        ids = tuple(
            (org.resource_id, self.surviving_bindings[org.resource_id])
            for org in organizations
            if org.resource_id in self.surviving_bindings
        )
        return organizations, ids


def _active_edge_org_cache(connection, namespace, generation):
    cache = _EDGE_ORGANIZATION_CACHE.get()
    if (
        cache is not None
        and cache.connection is connection
        and cache.namespace == namespace
        and cache.generation == generation
    ):
        return cache
    return None


@dataclass(frozen=True, slots=True)
class _RelationshipApprovedMaps:
    """Bundle raw and precompiled approved maps for relationship projection."""

    approved_maps: tuple[tuple, tuple] | None = None
    compiled_approved_maps: Any = None


async def _build_relationship_enrichment(connection, descriptor, snapshot, context, grant, approved_maps):
    raw_maps = approved_maps.approved_maps if isinstance(approved_maps, _RelationshipApprovedMaps) else approved_maps
    compiled_maps = (
        approved_maps.compiled_approved_maps if isinstance(approved_maps, _RelationshipApprovedMaps) else None
    )
    companies, groups = (
        raw_maps
        if raw_maps is not None
        else await _approved_maps(connection, grant.control_schema, snapshot["metadata_approved_revision"])
    )
    enrichment = FHIRCatalogEnrichmentContext(
        context.coordinates.source_id,
        snapshot["as_of"],
        companies,
        groups,
        descriptor["endpoint_id"],
        grant.crosswalk_for(context.coordinates.source_id),
        descriptor["source_uri"],
    )
    compiled_enrichment = None
    if enrich_fhir_catalog_edges is _DEFAULT_ENRICH_FHIR_CATALOG_EDGES:
        resolved_compiled_maps = (
            compiled_maps
            if compiled_maps is not None
            else _compiled_approved_maps(
                connection,
                grant.control_schema,
                snapshot["metadata_approved_revision"],
                companies,
                groups,
                snapshot["as_of"],
            )
        )
        compiled_enrichment = compile_fhir_catalog_enrichment_context(enrichment, approved_maps=resolved_compiled_maps)
    formatter = (
        format_fhir_catalog_relationship_projection
        if format_fhir_catalog_projection is _DEFAULT_FORMAT_FHIR_CATALOG_PROJECTION
        else format_fhir_catalog_projection
    )
    return enrichment, compiled_enrichment, formatter


async def _project_surviving_relationships(
    connection,
    copy_target,
    generation,
    context,
    snapshot,
    surviving_bindings,
    options_by_name,
    enrichment_plan,
):
    enrichment, compiled_enrichment, formatter = enrichment_plan
    namespace = storage_identifier(copy_target.schema_name)
    writer = _RelationshipBatchWriter(connection, copy_target, options_by_name)
    cache_token = (
        _EDGE_ORGANIZATION_CACHE.set(_SourceRelationshipOrgCache(connection, namespace, generation, surviving_bindings))
        if surviving_bindings is not None
        else None
    )
    count = 0
    try:
        async for edges in _relationship_edge_pages(connection, namespace, generation):
            organizations, ids = await _edge_organizations(connection, namespace, generation, edges)
            relationships = (
                enrich_fhir_catalog_edges(organizations, edges, enrichment, compiled=compiled_enrichment)
                if compiled_enrichment is not None
                else enrich_fhir_catalog_edges(organizations, edges, enrichment)
            )
            # Keep projection's linkage checks without rewriting names or surviving bindings.
            projection = formatter(organizations, relationships, ids, context)
            await _invalidate_overwritten_projection_owners(
                connection, copy_target, snapshot, (), projection.relationship_rows
            )
            await writer.append_many(projection.relationship_rows)
            count += len(projection.relationship_rows)
        await writer.flush()
    finally:
        if cache_token is not None:
            _EDGE_ORGANIZATION_CACHE.reset(cache_token)
    return count


async def project_fhir_catalog_relationships(
    connection,
    copy_target,
    disposition,
    snapshot,
    *,
    grant,
    loader_role,
    status,
    approved_maps=None,
):
    """Replace derived relationships using only the source's surviving exact bindings."""
    descriptor = disposition.descriptor
    generation = fhir_catalog_source_generation(descriptor)
    namespace = storage_identifier(copy_target.schema_name)
    options_by_name = {"loader_role": loader_role, "control_schema": grant.control_schema}
    await replace_fhir_catalog_relationships(connection, copy_target, (generation,), **options_by_name)
    _invalidate_verified_reused_caches(connection, copy_target, snapshot, (generation,))
    surviving_bindings = await _surviving_organization_bindings(connection, namespace, generation)
    count = 0
    context = None
    if surviving_bindings is None or surviving_bindings:
        context = _source_projection_context(disposition, snapshot, generation, status)
        enrichment_plan = await _build_relationship_enrichment(
            connection, descriptor, snapshot, context, grant, approved_maps
        )
        count = await _project_surviving_relationships(
            connection,
            copy_target,
            generation,
            context,
            snapshot,
            surviving_bindings,
            options_by_name,
            enrichment_plan,
        )
    if status == "last_good" and supports_plan_tiers(descriptor):
        if context is None:
            context = _source_projection_context(disposition, snapshot, generation, status)
        count += await _carried_plan_tier_relationships(
            connection, copy_target, descriptor, context, snapshot, grant, options_by_name
        )
    return count


def _relationship_edge_page_query(namespace, *, has_surviving_ids: bool) -> str:
    order = 'resource_type COLLATE "C",resource_id COLLATE "C",ordinal'
    if has_surviving_ids:
        return (
            "WITH page AS MATERIALIZED (SELECT resource_type,resource_id,ordinal,document_json "
            f"FROM {namespace}.registry_fhir_catalog_observation o WHERE source_generation=$1 AND observation_kind='edge' "
            "AND (o.document_json->>'network_resource_id')=ANY($7::text[]) "
            'AND (resource_type,resource_id,ordinal)>($2 COLLATE "C",$3 COLLATE "C",$4) '
            f"ORDER BY {order} LIMIT $5), sized AS ("
            "SELECT *,row_number() OVER ordered AS position,sum(octet_length(document_json::text)"
            "+octet_length(resource_type)+octet_length(resource_id)+4) OVER ordered AS bytes "
            f"FROM page WINDOW ordered AS (ORDER BY {order})) "
            "SELECT resource_type,resource_id,ordinal,document_json::text AS document FROM sized "
            # A single larger legacy record still advances; the observation table bounds its JSON at 32 MiB.
            f"WHERE bytes<=$6 OR position=1 ORDER BY {order}"
        )
    return (
        "WITH surviving_bindings AS MATERIALIZED ("
        "SELECT DISTINCT substr(b.document_json->>'evidence_id',length($1)+15) AS resource_id "
        f"FROM ONLY {namespace}.registry_fhir_catalog_binding b "
        "WHERE (b.document_json->>'evidence_id') COLLATE \"C\">=$1||':Organization/' "
        "AND (b.document_json->>'evidence_id') COLLATE \"C\"<$1||':Organization0'), "
        "page AS MATERIALIZED (SELECT o.resource_type,o.resource_id,o.ordinal,o.document_json "
        f"FROM {namespace}.registry_fhir_catalog_observation o "
        "JOIN surviving_bindings sb ON sb.resource_id=(o.document_json->>'network_resource_id') "
        "WHERE o.source_generation=$1 AND o.observation_kind='edge' "
        'AND (o.resource_type,o.resource_id,o.ordinal)>($2 COLLATE "C",$3 COLLATE "C",$4) '
        f'ORDER BY o.resource_type COLLATE "C",o.resource_id COLLATE "C",o.ordinal LIMIT $5), sized AS ('
        "SELECT *,row_number() OVER ordered AS position,sum(octet_length(document_json::text)"
        "+octet_length(resource_type)+octet_length(resource_id)+4) OVER ordered AS bytes "
        f"FROM page WINDOW ordered AS (ORDER BY {order})) "
        "SELECT resource_type,resource_id,ordinal,document_json::text AS document FROM sized "
        # A single larger legacy record still advances; the observation table bounds its JSON at 32 MiB.
        f"WHERE bytes<=$6 OR position=1 ORDER BY {order}"
    )


async def _relationship_edge_pages(connection, namespace, generation):
    """Fetch larger bounded pages while preserving the enrichmenter's original validation groups."""
    cursor_values = ("", "", -1)
    pending_edges = []
    cache = _active_edge_org_cache(connection, namespace, generation)
    surviving_ids = (
        sorted(cache.surviving_bindings)
        if cache is not None and len(cache.surviving_bindings) <= _SURVIVING_BINDING_ANY_LIMIT
        else None
    )
    query = _relationship_edge_page_query(namespace, has_surviving_ids=surviving_ids is not None)
    while True:
        args = (
            (generation, *cursor_values, EDGE_ROWS, EDGE_PAGE_BYTES, surviving_ids)
            if surviving_ids is not None
            else (generation, *cursor_values, EDGE_ROWS, EDGE_PAGE_BYTES)
        )
        edge_records = await connection.fetch(query, *args)
        if not edge_records:
            break
        page_edges = [_edge(json.loads(edge_record["document"])) for edge_record in edge_records]
        if cache is not None:
            await cache.prefetch_for_edges(page_edges)
        for edge in page_edges:
            pending_edges.append(edge)
            if len(pending_edges) == _EDGE_PROJECTION_ROWS:
                yield tuple(pending_edges)
                pending_edges.clear()
        cursor_values = tuple(edge_records[-1][key] for key in ("resource_type", "resource_id", "ordinal"))
    if pending_edges:
        yield tuple(pending_edges)


async def _carried_plan_tier_relationships(
    connection, copy_target, descriptor, context, snapshot, grant, options_by_name
):
    """Regenerate surviving typed relationships without restoring bindings or changing names."""
    generation = context.source_generation
    namespace = storage_identifier(copy_target.schema_name)
    count = 0
    from process.registry_fhir_plan_tier_catalog import plan_tier_pages, plan_tier_projection

    async for pairs in plan_tier_pages(
        connection,
        copy_target.schema_name,
        generation,
        surviving_bindings=namespace + ".registry_fhir_catalog_binding",
    ):
        projection, _ = await plan_tier_projection(
            connection,
            descriptor,
            context,
            pairs,
            revision=snapshot["metadata_approved_revision"],
            control_schema=grant.control_schema,
            allocate=False,
            as_of=snapshot["as_of"],
        )
        await _invalidate_overwritten_projection_owners(
            connection, copy_target, snapshot, (), projection.relationship_rows
        )
        await write_fhir_catalog_rows(
            connection,
            copy_target,
            "registry_fhir_catalog_relationship",
            projection.relationship_rows,
            **options_by_name,
        )
        count += len(projection.relationship_rows)
    return count


async def _legacy_identity_inputs(
    source_connection, loader, descriptor, organization_ids, control, *, source_export=None
):
    """Read genuine source UUIDs and existing scoped aliases in two batch queries."""
    if source_export is not None:
        return await _source_owned_legacy_identity_inputs(source_export, loader, descriptor, organization_ids, control)
    if source_connection is None:
        return {}
    binding_relation = (
        f"{storage_identifier(parse_fhir_catalog_source_profile(descriptor['native_read_profile']).schema_name)}"
        ".provider_directory_insurance_network_source_binding"
    )
    source_bindings = await source_connection.fetch(
        f"SELECT resource_id,network_id::text FROM {binding_relation} "
        "WHERE source_id=ANY($1::text[]) AND resource_id=ANY($2::text[])",
        descriptor["source_aliases"],
        list(organization_ids),
    )
    if not source_bindings:
        return {}
    identities_by_organization = {}
    await _merge_legacy_identity_inputs(loader, descriptor, source_bindings, control, identities_by_organization)
    return identities_by_organization


async def _source_owned_legacy_identity_inputs(source_export, loader, descriptor, organization_ids, control):
    identities_by_organization = {}
    async for bindings in iter_source_owned_catalog_legacy_bindings(source_export, descriptor, organization_ids):
        await _merge_legacy_identity_inputs(loader, descriptor, bindings, control, identities_by_organization)
    return identities_by_organization


async def _merge_legacy_identity_inputs(loader, descriptor, source_bindings, control, identities_by_organization):
    aliases = await loader.fetch(
        f"SELECT alias_value,scope_key,network_id FROM {control}.network_registry_alias "
        "WHERE source_system='fhir' AND source_id=ANY($1::text[]) AND alias_type='legacy_fhir_uuid' "
        'AND alias_value=ANY($2::text[]) ORDER BY scope_key COLLATE "C"',
        descriptor["source_aliases"],
        sorted({source_binding["network_id"] for source_binding in source_bindings}),
    )
    by_uuid = {}
    for alias in aliases:
        by_uuid.setdefault(alias["alias_value"], []).append(alias)
    for source_binding in source_bindings:
        matches = by_uuid.get(source_binding["network_id"], [])
        if not matches:
            continue
        if len({alias["network_id"] for alias in matches}) != 1:
            raise ValueError("registry_fhir_catalog_identity_conflict")
        identity_pair = (source_binding["network_id"], matches[0]["scope_key"])
        if (
            source_binding["resource_id"] in identities_by_organization
            and identities_by_organization[source_binding["resource_id"]] != identity_pair
        ):
            raise ValueError("registry_fhir_catalog_identity_conflict")
        identities_by_organization[source_binding["resource_id"]] = identity_pair


async def _replace_observed_bindings(connection, namespace, descriptor, organization_ids, *, return_affected=False):
    """Replace this source's observed networks only; missing networks keep old rows."""
    from process.registry_fhir_catalog_observed_source import catalog_replacement_scope

    selection = observed_binding_selection_sql(namespace)
    arguments = (organization_ids, descriptor["endpoint_id"], catalog_replacement_scope(descriptor))
    if not return_affected:
        deleted_bindings = await connection.fetch(
            f"DELETE FROM {namespace}.registry_fhir_catalog_binding WHERE binding_id IN ({selection}) "
            "RETURNING binding_id",
            *arguments,
        )
        if deleted_bindings:
            await connection.execute(
                f"DELETE FROM {namespace}.registry_fhir_catalog_relationship WHERE binding_id=ANY($1::uuid[])",
                [deleted_binding["binding_id"] for deleted_binding in deleted_bindings],
            )
        return None
    deleted_bindings = await connection.fetch(
        f"DELETE FROM {namespace}.registry_fhir_catalog_binding WHERE binding_id IN ({selection}) "
        "RETURNING binding_id, document_json->'source_scope'->>'source_generation' AS scope_generation, "
        "split_part(document_json->>'evidence_id', ':', 1) AS evidence_generation",
        *arguments,
    )
    affected_generations: set[str] = set()
    if not deleted_bindings:
        return affected_generations
    for binding in deleted_bindings:
        for field in ("scope_generation", "evidence_generation"):
            if binding[field]:
                affected_generations.add(binding[field])
    deleted_rels = await connection.fetch(
        f"DELETE FROM {namespace}.registry_fhir_catalog_relationship WHERE binding_id=ANY($1::uuid[]) "
        "RETURNING source_generation",
        [deleted_binding["binding_id"] for deleted_binding in deleted_bindings],
    )
    for rel in deleted_rels:
        if rel["source_generation"]:
            affected_generations.add(rel["source_generation"])
    return affected_generations


async def _edge_organizations(connection, namespace, generation, edges):
    cache = _active_edge_org_cache(connection, namespace, generation)
    if cache is not None:
        return await cache.resolve_for_edges(edges)
    needed_ids = _needed_organization_ids(edges)
    rows = await connection.fetch(
        f"SELECT o.document_json::text AS document,b.network_id FROM {namespace}.registry_fhir_catalog_observation o "
        f"LEFT JOIN {namespace}.registry_fhir_catalog_binding b ON (b.document_json->>'evidence_id') COLLATE \"C\"="
        "o.source_generation||':Organization/'||o.resource_id "
        "WHERE o.source_generation=$1 AND o.resource_type='Organization' AND o.observation_kind='organization' "
        # One id list keeps both lookups on the primary key; an OR over the parent subquery scans the whole source.
        "AND o.resource_id=ANY(ARRAY(SELECT unnest($2::text[]) UNION "
        f"SELECT regexp_replace(parent.document_json->>'part_of_ref','^.*/','') FROM {namespace}.registry_fhir_catalog_observation parent "
        "WHERE parent.source_generation=$1 AND parent.resource_type='Organization' "
        "AND parent.observation_kind='organization' AND parent.resource_id=ANY($2::text[]))) "
        'ORDER BY o.resource_id COLLATE "C"',
        generation,
        sorted(needed_ids),
    )
    organizations = tuple(_organization(json.loads(row["document"])) for row in rows)
    ids = tuple(
        (org.resource_id, row["network_id"])
        for org, row in zip(organizations, rows, strict=True)
        if row["network_id"] is not None
    )
    return organizations, ids

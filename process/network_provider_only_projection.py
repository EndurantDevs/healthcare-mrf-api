# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare provider-only evidence; only independent SOURCE parity can seal it.

This private candidate adds no serving capability. Its caller must authenticate
the complete source inventory, close both heaps under independent custody, bind
the returned receipt to that closure, and pin the approved revision before reads.
"""

import asyncio
import hashlib
import re
import time
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from uuid import UUID, uuid4

from process.network_address_projection import _identifier
from process.network_approved_membership_source import ApprovedMembershipSource
from process.network_approved_source_bindings import (
    APPROVED_NETWORK_BINDINGS_SQL,
    require_retained_approved_network_source_bindings,
)
from process.network_fhir_membership_source import (
    FHIRMembershipBatchBoundsError,
    PinnedFHIRMembershipSource,
    fhir_normalized_capture,
    fhir_physical_source,
    read_fhir_source_witness_page_v2,
)
from process.network_fhir_witness_stream import copy_fhir_witness_resource_v2
from process.network_membership_candidate_lifecycle import _control_namespace
from process.network_membership_copy import MembershipCopyTarget
from process.registry_source_contribution_artifacts import (
    _validated_descriptor,
    authenticate_anchored_source_fact_metadata,
    source_fact_artifact_reference,
    verify_anchored_source_fact_contents,
)
from process.registry_source_contribution_store import (
    ALL_FACT_ANCHOR_FIELDS,
    CONTRIBUTION_TABLE,
    FACT_ANCHOR_FIELDS,
    LEGACY_FACT_ANCHOR_FIELDS,
    copy_fhir_fact_page,
    copy_fhir_source_witness_page_v2,
    create_contribution_stage,
    create_witness_mapping_workspace,
    decode_fhir_source_witness_page_v2,
    locally_owned_source_descriptor,
    map_fhir_facts,
    map_fhir_source_witnesses_v2,
    recipe_contribution_identity,
    validate_source_witness_descriptor_v2,
    verified_office_fact_identity,
)
from process.registry_source_recipe_composition import (
    RegistrySourceRecipeStage,
    _read_recipe_page,
    _require_recipe_custody,
)
from process.registry_source_recipe_store import (
    RegistrySourceMembershipRecipe,
    canonical_registry_source_recipes,
    decode_registry_source_recipes,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

TABLE_NAME = "network_provider_only_evidence"
INVENTORY_TABLE = "network_source_inventory"
COLUMNS = "network_id,provider_system,provider_id,evidence_id"
_COPY_COLUMNS = ("network_id", "provider_system", "provider_id", "evidence_id")
_SPOOL_DRAIN_BATCH_ROWS = 250_000
_DISTINCT_COLUMNS_C = (
    'network_id,provider_system COLLATE "C" AS provider_system,'
    'provider_id COLLATE "C" AS provider_id,evidence_id COLLATE "C" AS evidence_id'
)

# Keep the legacy selected-set expression exact, including JSON null versus SQL NULL.
_SELECT_SQL = """SELECT DISTINCT fact_json->>'provider_system' AS provider_system,fact_json->>'provider_id' AS provider_id,
    approved.network_id,encode(sha256(convert_to(jsonb_set(fact_json->'evidence_basis','{{6}}',
      to_jsonb(approved.network_id))::text,'UTF8')),'hex') AS evidence_id
  FROM {facts} fact JOIN selected_bindings approved ON fact.recipe_sha256=approved.recipe_sha256
    AND fact.fact_json->>'source_key'=approved.record_json->>'source_key'
    AND fact.fact_json->'source_scope_json'=approved.record_json->'source_scope_json'
  WHERE fact_json->'location_id'='null'::jsonb AND fact_json->'omission_reason'='null'::jsonb"""

_SELECT_SQL_V2 = """SELECT DISTINCT edge.fact_json->>'provider_system' AS provider_system,
    edge.fact_json->>'provider_id' AS provider_id,approved.network_id,
    encode(sha256(convert_to(jsonb_set(edge.fact_json->'evidence_basis','{{6}}',
      to_jsonb(approved.network_id))::text,'UTF8')),'hex') AS evidence_id
  FROM {facts} edge JOIN {facts} header ON header.recipe_sha256=edge.recipe_sha256
    AND header.fact_json->>'kind'='resource'
    AND header.fact_json->>'resource_type'=edge.fact_json->>'resource_type'
    AND header.fact_json->>'resource_id'=edge.fact_json->>'resource_id'
    AND header.fact_json->'payload_sha256'=edge.fact_json->'payload_sha256'
  JOIN selected_bindings approved ON edge.recipe_sha256=approved.recipe_sha256
    AND edge.fact_json->>'source_key'=approved.record_json->>'source_key'
    AND edge.fact_json->'source_scope_json'=approved.record_json->'source_scope_json'
  WHERE edge.fact_json->>'kind'='edge' AND header.fact_json->'malformed'='false'::jsonb
    AND header.fact_json->'omission_reason'='null'::jsonb
    AND edge.fact_json->'provider_only'='true'::jsonb AND edge.fact_json->'location_id'='null'::jsonb
    AND edge.fact_json->'provider_unresolved'='false'::jsonb
    AND edge.fact_json->'location_unresolved'='false'::jsonb
    AND edge.fact_json->'network_witness_complete'='true'::jsonb"""


class ProviderOnlyProjectionError(ValueError):
    """Candidate scope, SOURCE evidence or exact projection parity differs."""


def _require(condition):
    if not condition:
        raise ProviderOnlyProjectionError("network_provider_only_projection_differs")


def _relation(schema_name):
    return _identifier(schema_name) + "." + TABLE_NAME


def _native_descriptor(descriptor):
    if (
        type(descriptor) is dict
        and type(descriptor.get("descriptor_version")) is int
        and descriptor["descriptor_version"] == 2
    ):
        native = validate_source_witness_descriptor_v2(descriptor)
        return locally_owned_source_descriptor(native)
    return _validated_descriptor(descriptor)


def _source(recipe, descriptor):
    recipes = decode_registry_source_recipes(canonical_registry_source_recipes((recipe,)))
    recipe = recipes[0]
    _require(type(recipe.source_pin) is PinnedFHIRMembershipSource)
    native = _native_descriptor(descriptor)
    identity = verified_office_fact_identity if native.get("descriptor_version") == 2 else recipe_contribution_identity
    _require((native["recipe_sha256"], native["capture_sha256"]) == identity(recipe))
    source_fact_artifact_reference(descriptor)
    return recipe, native


async def _candidate(connection, target, approved, control_schema, *, preparing):
    _require(type(target) is MembershipCopyTarget and connection.is_in_transaction())
    if approved is not None:
        _require(type(approved) is ApprovedMembershipSource)
    namespace = _control_namespace(control_schema)
    row = await connection.fetchrow(
        f"""SELECT dataset_id,schema_id,producer_id,candidate_id,schema_name,state,approved_custom_revision,
        source_generations->>'custom_membership' AS approved_generation
        FROM {namespace}.network_membership_candidate WHERE candidate_id=$1"""
        + (" FOR UPDATE" if preparing else ""),
        UUID(target.candidate_id),
    )
    _require(
        row is not None
        and all(
            str(row[key]) == getattr(target, key)
            for key in ("dataset_id", "schema_id", "producer_id", "candidate_id", "schema_name")
        )
        and row["state"] == ("open" if preparing else "ready")
    )
    if approved is not None:
        _require(
            row["approved_custom_revision"] == approved.approved_revision
            and row["approved_generation"] == approved.generation_id
        )


async def _create_evidence_heap(connection, relation, *, temporary=False, unindexed=False):
    # Independent expected rows must never inherit producer constraints or indexes.
    pk_clause = "" if unindexed else ",\n      PRIMARY KEY(network_id,provider_system,provider_id,evidence_id)"
    storage_options = "" if temporary else " WITH (autovacuum_enabled = false)"
    # Native hex decoding avoids per-row regex overhead while preserving exact ^[0-9a-f]{64}$ and SQLSTATE 23514.
    evidence_check = (
        "octet_length(evidence_id)=64 AND CASE WHEN pg_input_is_valid(E'\\\\x'||evidence_id,'pg_catalog.bytea') "
        "THEN encode((E'\\\\x'||evidence_id)::pg_catalog.bytea,'hex')=evidence_id COLLATE \"C\" ELSE false END"
    )
    await connection.execute(f"""CREATE {"TEMP " if temporary else ""}TABLE {relation}(
      network_id integer NOT NULL CHECK(network_id>0),
      provider_system text COLLATE "C" NOT NULL CHECK(provider_system IN ('npi','provider_directory')),
      provider_id text COLLATE "C" NOT NULL CHECK(btrim(provider_id)<>'' AND octet_length(provider_id)<=1024),
      evidence_id text COLLATE "C" NOT NULL CHECK({evidence_check}){pk_clause}){storage_options}""")


async def create_provider_only_projection(
    connection, copy_target, *, control_schema=None, defer_secondary_index=False, defer_primary_key=False
):
    """Create an empty preparation heap for the exact open candidate, never a sentinel."""
    del defer_secondary_index
    await _candidate(connection, copy_target, None, control_schema, preparing=True)
    relation = _relation(copy_target.schema_name)
    await _create_evidence_heap(connection, relation, unindexed=defer_primary_key)


class _CandidatePrimaryKeyDuplicate(Exception):
    """Sentinel raised when candidate primary key creation detects duplicate rows."""


def _is_candidate_pk_duplicate(error, schema_name):
    import asyncpg

    return (
        isinstance(error, asyncpg.UniqueViolationError)
        and error.sqlstate == "23505"
        and error.schema_name == schema_name
        and error.table_name == TABLE_NAME
        and error.constraint_name == f"{TABLE_NAME}_pkey"
    )


async def _add_provider_only_primary_key(connection, relation, *, metrics=None):
    from process.registry_network_import_progress import log_substep_elapsed

    pk_started = time.monotonic()
    await connection.execute(
        f"ALTER TABLE {relation} ADD PRIMARY KEY(network_id,provider_system,provider_id,evidence_id) "
        "WITH (fillfactor = 100)"
    )
    log_substep_elapsed("provider_only_pk", time.monotonic() - pk_started, metrics=metrics)


async def _execute_provider_only_insert(connection, relation, all_arms, native_ids, *, deduplicate):
    from process.registry_network_import_progress import log_substep_elapsed

    union_sql = " UNION ALL ".join(all_arms)
    distinct_clause = "DISTINCT " if deduplicate else ""
    statement = f"INSERT INTO {relation}({COLUMNS}) SELECT {distinct_clause}{COLUMNS} FROM ({union_sql}) combined"
    insert_started = time.monotonic()
    if native_ids is not None:
        await connection.execute(statement, native_ids)
    else:
        await connection.execute(statement)
    log_substep_elapsed(
        "provider_only_insert",
        time.monotonic() - insert_started,
        metrics={"arms": len(all_arms), "distinct_fallback": int(deduplicate)},
    )


async def _try_direct_provider_only_union_all(
    connection, copy_target, all_arms, native_ids, control_schema, *, destination_schema=None
):
    """Create the heap inside a savepoint so a PK collision discards aborted tuples completely."""
    from process.registry_network_import_progress import log_substep_elapsed

    target_schema = copy_target.schema_name if destination_schema is None else destination_schema
    relation = _relation(target_schema)
    try:
        async with connection.transaction():
            if destination_schema is None:
                await create_provider_only_projection(
                    connection,
                    copy_target,
                    control_schema=control_schema,
                    defer_secondary_index=True,
                    defer_primary_key=True,
                )
            else:
                await _create_evidence_heap(connection, relation, unindexed=True)
            await _execute_provider_only_insert(connection, relation, all_arms, native_ids, deduplicate=False)
            pk_started = time.monotonic()
            try:
                await connection.execute(
                    f"ALTER TABLE {relation} ADD PRIMARY KEY(network_id,provider_system,provider_id,evidence_id) "
                    "WITH (fillfactor = 100)"
                )
            except Exception as error:
                if _is_candidate_pk_duplicate(error, target_schema):
                    log_substep_elapsed(
                        "provider_only_pk",
                        time.monotonic() - pk_started,
                        outcome="duplicate_fallback",
                        metrics={"distinct_fallback": 1},
                    )
                    raise _CandidatePrimaryKeyDuplicate from error
                raise
            log_substep_elapsed(
                "provider_only_pk",
                time.monotonic() - pk_started,
                metrics={"distinct_fallback": 0},
            )
    except _CandidatePrimaryKeyDuplicate:
        return "duplicate_fallback"
    return "ok"


async def _finish_provider_only_projection(connection, relation, *, stage_relation=None, needs_primary_key=False):
    from process.network_phase_transactions import build_settings_scope
    from process.registry_network_import_progress import log_substep_elapsed

    async with build_settings_scope(connection):
        if stage_relation is not None:
            insert_started = time.monotonic()
            await connection.execute(
                f"INSERT INTO {relation}({COLUMNS}) SELECT DISTINCT {COLUMNS} FROM {stage_relation}"
            )
            log_substep_elapsed("provider_only_insert", time.monotonic() - insert_started)
            await connection.execute(f"DROP TABLE {stage_relation}")
            needs_primary_key = True
        if needs_primary_key:
            await _add_provider_only_primary_key(connection, relation)
        analyze_started = time.monotonic()
        await connection.execute(f"ANALYZE {relation}")
        log_substep_elapsed("provider_only_analyze", time.monotonic() - analyze_started)


async def _native_provider_only_arms(connection, recipes, stage, control_schema, *, select_columns: str = COLUMNS):
    """Validate staged native provider tables and return direct SELECT arms plus optional batch IDs."""
    native_stages = getattr(stage, "native_provider_stages", ())
    if not native_stages:
        return [], None
    from process.registry_native_provider_source import is_native_provider_batch, native_provider_batch_keys

    await _native_projection_inputs(connection, recipes, native_stages, control_schema, False)
    first_relation = native_stages[0].provider_only_table
    if is_native_provider_batch(first_relation):
        _require(all(native.provider_only_table == first_relation for native in native_stages))
        native_ids = [bytes.fromhex(native.recipe_sha256) for native in native_stages]
        keys_relation = native_provider_batch_keys(first_relation)
        is_complete = await connection.fetchval(
            f"""WITH selected AS MATERIALIZED (SELECT source_slot,recipe_sha256 FROM {keys_relation}
                WHERE recipe_sha256=ANY($1::bytea[]))
              SELECT count(*)=cardinality($1) AND count(DISTINCT recipe_sha256)=cardinality($1)
                AND (SELECT count(*)=count(DISTINCT source_slot) FROM {keys_relation}) FROM selected""",
            native_ids,
        )
        _require(is_complete is True)
        arm = (
            f"SELECT {select_columns} FROM {first_relation} JOIN {keys_relation} USING(source_slot) "
            "WHERE recipe_sha256=ANY($1::bytea[])"
        )
        return [arm], native_ids
    arms = []
    for native in native_stages:
        mapped_relation = native.provider_only_table
        _require(
            type(mapped_relation) is str
            and re.fullmatch(r'pg_temp\."native_provider_mapped_[0-9a-f]{32}"', mapped_relation) is not None
        )
        arms.append(f"SELECT {select_columns} FROM {mapped_relation}")
    return arms, None


async def _create_direct_provider_only_target(connection, copy_target, control_schema, destination_schema):
    if destination_schema is None:
        await create_provider_only_projection(
            connection,
            copy_target,
            control_schema=control_schema,
            defer_secondary_index=True,
            defer_primary_key=True,
        )
    else:
        await _create_evidence_heap(connection, _relation(destination_schema), unindexed=True)


async def _ingest_temp_po_into_spool(connection, spool_bundle, relation: str) -> None:
    """Stream one non-empty temporary provider-only relation into ProviderOnlySortedSpool once."""
    if relation in spool_bundle.ingested_relations:
        return
    from process.network_fhir_typed_office_lookup import copy_from_query_to_consumer

    spool = spool_bundle.spool
    spool.begin_po_4col_stream()
    await copy_from_query_to_consumer(
        connection,
        f"SELECT network_id, provider_system, provider_id, evidence_id FROM {relation}",
        consume=spool.feed_po_4col_copy_bytes,
    )
    await drain_operation(asyncio.to_thread(spool.finish_po_4col_stream), preserve_cancellation=True)
    spool_bundle.ingested_relations.add(relation)


async def _copy_spool_batches_to_table(connection, spool, target_schema: str, *, should_freeze: bool = False) -> int:
    """Double-buffer sorted binary COPY batches from ProviderOnlySortedSpool into target_schema."""
    import asyncpg

    from process.network_fhir_typed_office_lookup import copy_bytes_chunks

    if await asyncio.to_thread(spool.is_empty):
        return 0
    await drain_operation(asyncio.to_thread(spool.begin_drain), preserve_cancellation=True)
    from process.network_phase_transactions import is_live_asyncpg_in_transaction

    copy_kwargs = {"freeze": True} if should_freeze and is_live_asyncpg_in_transaction(connection) else {}

    async def _await_batch(task):
        return await task

    total_rows = 0
    pending_task = asyncio.create_task(asyncio.to_thread(spool.drain_sorted_copy_batch, _SPOOL_DRAIN_BATCH_ROWS))
    try:
        while True:
            current_task = pending_task
            pending_task = None
            copy_bytes, batch_rows = await drain_operation(_await_batch(current_task), preserve_cancellation=True)
            if not batch_rows:
                break
            pending_task = asyncio.create_task(
                asyncio.to_thread(spool.drain_sorted_copy_batch, _SPOOL_DRAIN_BATCH_ROWS)
            )
            status = await drain_operation(
                connection.copy_to_table(
                    TABLE_NAME,
                    schema_name=target_schema,
                    columns=_COPY_COLUMNS,
                    source=copy_bytes_chunks(copy_bytes),
                    format="binary",
                    **copy_kwargs,
                ),
                preserve_cancellation=True,
            )
            copy_bytes = None
            if status != f"COPY {batch_rows}":
                raise ProviderOnlyProjectionError("network_provider_only_projection_differs")
            total_rows += batch_rows
    finally:
        if pending_task is not None:
            with suppress(BaseException):
                await drain_operation(_await_batch(pending_task), preserve_cancellation=True)
    return total_rows


async def _reverify_fallback_typed_read(connection, source_stage, catalog_scope):
    """Re-verify the frozen typed capture in the current transaction before reading clean FHIR PO rows."""
    from process.network_fhir_typed_capture import (
        TypedGraphRead,
        load_typed_graph_capture,
        require_frozen_typed_capture,
    )

    base_read = getattr(source_stage, "loaded", getattr(source_stage, "read", source_stage))
    if type(base_read) is not TypedGraphRead:
        return source_stage
    if catalog_scope is not None and catalog_scope.prepared_inventory_token is not None:
        await require_frozen_typed_capture(connection, base_read.capture, base_read.anchor)
        return source_stage
    reloaded = await load_typed_graph_capture(connection, base_read.capture, expected_anchor=base_read.anchor)
    return reloaded if base_read is source_stage else replace(source_stage, loaded=reloaded)


async def _remap_one_clean_fhir_po(connection, recipe, mapping, approved, catalog_scope, control_schema, spool_bundle):
    """Re-map one clean FHIR recipe's provider-only rows into spool and release its scratch tables."""
    from process.network_fhir_typed_contract import PLAN_TIER_CONTRACT
    from process.network_fhir_typed_mapping import (
        _MAPPING_DDL,
        TypedGraphApproval,
        _map_provider_rows,
        _prepare_mapping_bindings,
        _PreparedBindingRows,
        require_catalog_graph_scope,
        typed_graph_bindings,
    )
    from process.registry_imported_catalog_bindings import current_catalog_descriptor

    source_stage = await _reverify_fallback_typed_read(connection, mapping.source_stage, catalog_scope)
    base_read = getattr(source_stage, "loaded", getattr(source_stage, "read", source_stage))
    _require(base_read.capture["capture_sha256"] == recipe.source_pin.generation_id)
    descriptor = recipe.source_pin.catalog_descriptor
    if catalog_scope is not None:
        descriptor = await current_catalog_descriptor(
            connection, catalog_scope, approved, descriptor, control_schema=control_schema
        )
    approval = TypedGraphApproval(
        approved_source=approved,
        binding_coordinates=recipe.binding_coordinates,
        catalog_descriptor=descriptor,
        catalog_generation=recipe.source_pin.catalog_generation,
        catalog_bindings=catalog_scope,
    )
    generation = require_catalog_graph_scope(source_stage, approval.binding_coordinates, approval.catalog_descriptor)
    arguments = (approved.approved_revision, *recipe.binding_coordinates.sql_parameters, generation)
    is_plan_tier = source_stage.document["contract"] == PLAN_TIER_CONTRACT
    use_typed = catalog_scope is not None and not is_plan_tier
    bindings = await typed_graph_bindings(connection, approval, control_schema=control_schema, typed=use_typed)
    owned_binding_table = None
    tmp_rel = None
    try:
        if catalog_scope is not None:
            bindings, arguments = await _prepare_mapping_bindings(
                connection, bindings, arguments, typed=use_typed, catalog_slot=None
            )
            if isinstance(bindings, _PreparedBindingRows):
                owned_binding_table = bindings.owned_table
        tmp_name = "po_carry_fallback_" + uuid4().hex
        tmp_rel = "pg_temp." + _identifier(tmp_name)
        await connection.execute(
            f"CREATE TEMP TABLE {_identifier(tmp_name)}({_MAPPING_DDL['provider_only']}) ON COMMIT DROP"
        )
        tmp_mapping = replace(mapping, table_names={**mapping.table_names, "provider_only": tmp_name})
        mapped_row_count = await _map_provider_rows(connection, source_stage, tmp_mapping, bindings, arguments)
        if mapped_row_count:
            await _ingest_temp_po_into_spool(connection, spool_bundle, tmp_rel)
    finally:
        if tmp_rel is not None:
            await connection.execute(f"DROP TABLE IF EXISTS {tmp_rel}")
        if owned_binding_table is not None:
            await connection.execute(f"DROP TABLE IF EXISTS {owned_binding_table}")


async def _remap_clean_fhir_po_for_fallback(connection, recipes, stage, approved, control_schema, spool_bundle) -> None:
    """Re-map any clean FHIR PO-bearing recipes skipped or dirty-filtered during provider-only carry."""
    from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
    from process.registry_source_recipe_composition import _source_stage_recipes

    ordered_recipes, _ = _source_stage_recipes(recipes, True)
    fhir_recipes = [recipe for recipe in ordered_recipes if type(recipe.source_pin) is PinnedTypedFHIRMembershipSource]
    catalog_scope = stage.native_provider_stages[0].catalog_scope if stage.native_provider_stages else None
    for recipe, mapping in zip(fhir_recipes, stage.office_matches.mappings, strict=True):
        if not mapping.is_provider_only_carry_skipped and mapping.provider_only_dirty_filter is None:
            continue
        await _remap_one_clean_fhir_po(
            connection, recipe, mapping, approved, catalog_scope, control_schema, spool_bundle
        )


async def _rebuild_clean_sources_into_spool(connection, recipes, stage, approved, control_schema, spool_bundle) -> None:
    """Fail-closed fallback populating clean native and FHIR PO rows into spool when predecessor reverify fails."""
    from process.network_phase_transactions import current_worker_pool_factory
    from process.registry_native_provider_source import stream_native_facts_into_spool

    if spool_bundle.clean_native_triples:
        await stream_native_facts_into_spool(
            connection,
            spool_bundle.spool,
            spool_bundle.native_recipes,
            spool_bundle.clean_native_triples,
            pool_factory=current_worker_pool_factory(),
            reset_bindings=True,
        )
    await _remap_clean_fhir_po_for_fallback(connection, recipes, stage, approved, control_schema, spool_bundle)
    preservation = getattr(stage, "network_preservation", None)
    if preservation is not None:
        excluded = sorted(set(preservation.broken_network_ids) | set(preservation.carried_network_ids))
        if excluded:
            await asyncio.to_thread(spool_bundle.spool.exclude_networks, excluded)
    spool_bundle.is_clean_rebuilt = True


async def _cleanup_clean_copy_producer(producer_task, packet_queue, stop_event) -> None:
    """Cancel an active COPY OUT producer task without deadlocking on a full packet queue."""
    stop_event.set()
    if not producer_task.done():
        producer_task.cancel()
    while not packet_queue.empty():
        with suppress(asyncio.QueueEmpty):
            packet_queue.get_nowait()

    async def _await_producer():
        await producer_task

    with suppress(BaseException):
        await drain_operation(_await_producer(), preserve_cancellation=True)


_CLEAN_COPY_BUFFER_BYTES = 2 * 1024 * 1024


async def _produce_clean_copy_chunks(
    pool,
    select_sql: str,
    excluded: list[int],
    packet_queue: asyncio.Queue[bytes | None],
    stop_event: asyncio.Event,
    producer_errors: list[BaseException],
) -> None:
    """Stream binary COPY OUT from a read-only pool connection in 2 MiB coalesced chunks."""
    from process.network_phase_transactions import disable_coordinator_timeouts

    packet_buffer = bytearray()

    async def _enqueue_packet(packet: bytes) -> None:
        if stop_event.is_set():
            return
        packet_buffer.extend(packet)
        if len(packet_buffer) >= _CLEAN_COPY_BUFFER_BYTES:
            chunk = bytes(packet_buffer)
            packet_buffer.clear()
            await packet_queue.put(chunk)

    try:
        async with pool.acquire() as reader_conn:
            async with reader_conn.transaction(isolation="repeatable_read", readonly=True):
                await disable_coordinator_timeouts(reader_conn)
                await reader_conn.copy_from_query(
                    select_sql, *([excluded] if excluded else ()), output=_enqueue_packet, format="binary"
                )
        if packet_buffer and not stop_event.is_set():
            await packet_queue.put(bytes(packet_buffer))
            packet_buffer.clear()
    except BaseException as error:
        if not (isinstance(error, asyncio.CancelledError) and stop_event.is_set()):
            producer_errors.append(error)
        raise
    finally:
        if not stop_event.is_set():
            await packet_queue.put(None)


async def _stream_clean_predecessor_copy(
    connection, pool_factory, select_sql: str, excluded: list[int], target_schema: str, *, should_freeze: bool = False
) -> None:
    """Pipe coalesced binary COPY OUT from a read-only pool connection directly into coordinator COPY IN."""
    import asyncpg

    packet_queue: asyncio.Queue[bytes | None] = asyncio.Queue(maxsize=4)
    stop_event = asyncio.Event()
    producer_errors: list[BaseException] = []
    from process.network_phase_transactions import is_live_asyncpg_in_transaction

    copy_kwargs = {"freeze": True} if should_freeze and is_live_asyncpg_in_transaction(connection) else {}

    async def _iter_packets():
        while (packet := await packet_queue.get()) is not None:
            yield packet

    async with pool_factory(max_workers=1) as pool:
        producer_task = asyncio.create_task(
            _produce_clean_copy_chunks(pool, select_sql, excluded, packet_queue, stop_event, producer_errors)
        )
        try:
            await drain_operation(
                connection.copy_to_table(
                    TABLE_NAME,
                    schema_name=target_schema,
                    columns=_COPY_COLUMNS,
                    source=_iter_packets(),
                    format="binary",
                    **copy_kwargs,
                ),
                preserve_cancellation=True,
            )
            await producer_task
        except BaseException:
            await _cleanup_clean_copy_producer(producer_task, packet_queue, stop_event)
            if producer_errors:
                raise producer_errors[0] from None
            raise


async def _copy_clean_predecessor_po(
    connection, pred_schema: str, target_schema: str, excluded: list[int], *, should_freeze: bool = False
) -> None:
    """Copy clean predecessor provider-only rows via bulk binary COPY when a worker pool is available."""
    from process.network_phase_transactions import current_worker_pool_factory

    pred_ns = _identifier(pred_schema)
    relation = _relation(target_schema)
    where_clause = " WHERE NOT (network_id = ANY($1::integer[]))" if excluded else ""
    select_sql = f"SELECT {COLUMNS} FROM ONLY {pred_ns}.{TABLE_NAME}{where_clause}"
    pool_factory = current_worker_pool_factory()
    if pool_factory is None:
        insert_sql = f"INSERT INTO {relation}({COLUMNS}) {select_sql}"
        await (connection.execute(insert_sql, excluded) if excluded else connection.execute(insert_sql))
        return
    await _stream_clean_predecessor_copy(
        connection, pool_factory, select_sql, excluded, target_schema, should_freeze=should_freeze
    )


async def _resolve_active_carry_and_ingest(connection, copy_target, recipes, stage, approved, control_schema):
    """Re-verify predecessor carry (rebuilding clean sources on failure) and ingest staged FHIR PO tables."""
    from process.network_provider_only_predecessor_carry import is_predecessor_po_verified_before_copy

    spool_bundle = stage.provider_only_spool
    native_stages = getattr(stage, "native_provider_stages", ())
    if native_stages:
        await _native_projection_inputs(connection, recipes, native_stages, control_schema, False)
        _require(all(native.provider_only_table == spool_bundle.token for native in native_stages))
    carry_plan = getattr(stage, "provider_only_carry", None)
    active_carry = None
    if carry_plan is not None and not spool_bundle.is_clean_rebuilt:
        if await is_predecessor_po_verified_before_copy(
            connection, carry_plan, control_schema, copy_target=copy_target
        ):
            active_carry = carry_plan
        else:
            await _rebuild_clean_sources_into_spool(connection, recipes, stage, approved, control_schema, spool_bundle)
    for po_relation in dict.fromkeys(
        mapping.relation("provider_only")
        for mapping in stage.office_matches.mappings
        if getattr(mapping, "provider_only_rows", None) != 0
    ):
        await _ingest_temp_po_into_spool(connection, spool_bundle, po_relation)
    carried_po = getattr(getattr(stage, "network_preservation", None), "provider_only_table", None)
    return active_carry, carried_po


async def _prepare_spool_typed_provider_only(
    connection,
    copy_target,
    recipes,
    stage,
    approved,
    control_schema,
    *,
    destination_schema=None,
    extra_build_settings=(),
):
    """Build network_provider_only_evidence from clean predecessor carry + sorted Rust binary COPY."""
    from process.network_phase_transactions import build_settings_scope
    from process.registry_network_import_progress import log_substep_elapsed

    target_schema = copy_target.schema_name if destination_schema is None else destination_schema
    relation = _relation(target_schema)
    active_carry, carried_po = await _resolve_active_carry_and_ingest(
        connection, copy_target, recipes, stage, approved, control_schema
    )
    async with build_settings_scope(connection, extra_settings=extra_build_settings):
        await _create_direct_provider_only_target(connection, copy_target, control_schema, destination_schema)
        load_started = time.monotonic()
        if active_carry is not None:
            excluded_ids = sorted(active_carry.excluded_clean_network_ids)
            await _copy_clean_predecessor_po(
                connection, active_carry.predecessor_schema, target_schema, excluded_ids, should_freeze=True
            )
        if carried_po is not None:
            await connection.execute(
                f"INSERT INTO {relation}({COLUMNS}) SELECT DISTINCT {_DISTINCT_COLUMNS_C} FROM {carried_po}"
            )
        copied_rows = await _copy_spool_batches_to_table(
            connection, stage.provider_only_spool.spool, target_schema, should_freeze=True
        )
        log_substep_elapsed(
            "provider_only_insert",
            time.monotonic() - load_started,
            metrics={"spool_rows": copied_rows, "carry_active": int(active_carry is not None)},
        )
        await _add_provider_only_primary_key(
            connection, relation, metrics={"distinct_fallback": 0, "spool": 1, "carry": int(active_carry is not None)}
        )
        analyze_started = time.monotonic()
        await connection.execute(f"ANALYZE {relation}")
        log_substep_elapsed("provider_only_analyze", time.monotonic() - analyze_started)


async def _prepare_direct_typed_provider_only(
    connection,
    copy_target,
    recipes,
    stage,
    approved,
    control_schema,
    *,
    destination_schema=None,
    extra_build_settings=(),
):
    """Stream typed and native provider-only rows directly, falling back to DISTINCT on PK collision."""
    from process.network_phase_transactions import build_settings_scope
    from process.registry_network_import_progress import log_substep_elapsed

    matches = stage.office_matches
    matches.require_ready(matches.address_source, approved)
    if getattr(stage, "provider_only_spool", None) is not None:
        await _prepare_spool_typed_provider_only(
            connection,
            copy_target,
            recipes,
            stage,
            approved,
            control_schema,
            destination_schema=destination_schema,
            extra_build_settings=extra_build_settings,
        )
        return
    target_schema = copy_target.schema_name if destination_schema is None else destination_schema
    relation = _relation(target_schema)
    typed_arms = [
        f"SELECT {_DISTINCT_COLUMNS_C} FROM {po_relation}"
        for po_relation in dict.fromkeys(mapping.relation("provider_only") for mapping in matches.mappings)
    ]
    native_arms, native_ids = await _native_provider_only_arms(
        connection, recipes, stage, control_schema, select_columns=_DISTINCT_COLUMNS_C
    )
    carried_po = getattr(getattr(stage, "network_preservation", None), "provider_only_table", None)
    all_arms = [*typed_arms, *native_arms, *([f"SELECT {_DISTINCT_COLUMNS_C} FROM {carried_po}"] if carried_po else [])]
    async with build_settings_scope(connection, extra_settings=extra_build_settings):
        if not all_arms:
            await _create_direct_provider_only_target(connection, copy_target, control_schema, destination_schema)
            await _add_provider_only_primary_key(connection, relation, metrics={"distinct_fallback": 0})
        elif (
            await _try_direct_provider_only_union_all(
                connection, copy_target, all_arms, native_ids, control_schema, destination_schema=destination_schema
            )
            == "duplicate_fallback"
        ):
            await _create_direct_provider_only_target(connection, copy_target, control_schema, destination_schema)
            await _execute_provider_only_insert(connection, relation, all_arms, native_ids, deduplicate=True)
            await _add_provider_only_primary_key(connection, relation, metrics={"distinct_fallback": 1})
        analyze_started = time.monotonic()
        await connection.execute(f"ANALYZE {relation}")
        log_substep_elapsed("provider_only_analyze", time.monotonic() - analyze_started)


async def prepare_scratch_typed_provider_only(connection, plan) -> None:
    """Build direct typed provider-only evidence into an isolated scratch schema."""
    await _prepare_direct_typed_provider_only(
        connection,
        plan.copy_target,
        plan.preflight.recipes,
        plan.source_stage,
        plan.preflight.approved,
        plan.control_schema,
        destination_schema=plan.scratch_schema,
        extra_build_settings=plan.provider_only_settings,
    )


async def adopt_prebuilt_provider_only(connection, copy_target, approved, prebuilt_schema, *, control_schema=None):
    """Atomically adopt a prebuilt scratch provider-only evidence table into the exact open candidate."""
    await _candidate(connection, copy_target, approved, control_schema, preparing=True)
    target_relation = _relation(copy_target.schema_name)
    _require(await connection.fetchval("SELECT to_regclass($1) IS NULL", target_relation) is True)
    await connection.execute(
        f"ALTER TABLE {_relation(prebuilt_schema)} SET SCHEMA {_identifier(copy_target.schema_name)}"
    )


async def prepare_provider_only_projection(connection, copy_target, recipes, stage, approved, *, control_schema=None):
    """Project producer facts without reopening SOURCE; independent custody still checks every row."""
    from process.network_phase_transactions import build_settings_scope
    from process.registry_typed_source_stage import is_typed_source_stage

    relation = _relation(copy_target.schema_name)
    if is_typed_source_stage(stage):
        await _candidate(connection, copy_target, approved, control_schema, preparing=True)
        if not stage.office_matches.legacy_stages:
            await _prepare_direct_typed_provider_only(connection, copy_target, recipes, stage, approved, control_schema)
            return
        await create_provider_only_projection(
            connection,
            copy_target,
            control_schema=control_schema,
            defer_secondary_index=True,
            defer_primary_key=True,
        )
        stage_relation = _identifier(copy_target.schema_name) + ".network_provider_only_evidence_stage"
        await connection.execute(f"DROP TABLE IF EXISTS {stage_relation}")
        await connection.execute(
            f"CREATE UNLOGGED TABLE {stage_relation}("
            'network_id integer NOT NULL,provider_system text COLLATE "C" NOT NULL,'
            'provider_id text COLLATE "C" NOT NULL,evidence_id text COLLATE "C" NOT NULL)'
        )
        async with build_settings_scope(connection):
            await _append_typed_staged_sources(
                connection, stage_relation, recipes, stage, approved, control_schema, deduplicate=False
            )
            await _append_native_staged_sources(
                connection, stage_relation, recipes, stage, approved, control_schema, deduplicate=False
            )
        await _finish_provider_only_projection(connection, relation, stage_relation=stage_relation)
        return
    recipes_by_identity, descriptors_by_identity = _staged_sources(recipes, stage)
    await _candidate(connection, copy_target, approved, control_schema, preparing=True)
    await create_provider_only_projection(
        connection, copy_target, control_schema=control_schema, defer_secondary_index=True
    )
    await _append_staged_sources(
        connection,
        relation,
        recipes_by_identity,
        descriptors_by_identity,
        stage,
        approved,
        control_schema,
    )
    await _append_native_staged_sources(connection, relation, recipes, stage, approved, control_schema)
    await _finish_provider_only_projection(connection, relation)


def _source_query(recipe, fact_relation, control_schema, *, descriptor_version=None):
    source = recipe.source_pin
    capture = fhir_normalized_capture(source)
    scope_key = "alias_scope" if capture is None else "capture_sha256"
    organization = (
        " AND record_json->'source_scope_json'->>'organization_id'=record_json->>'source_key'"
        if capture is not None
        else ""
    )
    bindings = APPROVED_NETWORK_BINDINGS_SQL.format(namespace=_control_namespace(control_schema))
    return (
        f"WITH {bindings}, selected_bindings AS MATERIALIZED ("
        f"SELECT $8::text AS recipe_sha256,network_id,record_json FROM approved_network_bindings "
        f"WHERE record_json->'source_scope_json'->>'{scope_key}'=$9::text{organization}) "
        + (_SELECT_SQL_V2 if descriptor_version == 2 else _SELECT_SQL).format(facts=fact_relation)
    )


def _source_arguments(recipe, approved, *, descriptor_version=None):
    capture = fhir_normalized_capture(recipe.source_pin)
    scope = recipe.source_pin.alias_scope if capture is None else capture.capture_sha256
    return (
        approved.approved_revision,
        *recipe.binding_coordinates.sql_parameters,
        (verified_office_fact_identity if descriptor_version == 2 else recipe_contribution_identity)(recipe)[0],
        scope,
    )


async def _append(connection, destination, fact_relation, recipe, approved, control_schema, *, descriptor_version=None):
    selected = _source_query(recipe, fact_relation, control_schema, descriptor_version=descriptor_version)
    statement = (
        f"INSERT INTO {destination}({COLUMNS}) SELECT {COLUMNS} FROM ({selected}) selected ON CONFLICT DO NOTHING"
    )
    arguments = _source_arguments(recipe, approved, descriptor_version=descriptor_version)
    if descriptor_version != 2:
        await connection.execute(statement, *arguments)
        return
    # The header self-join must not repeatedly scan the retained fact heap.
    # A savepoint also restores the caller's planner setting after failure.
    async with connection.transaction():
        original = await connection.fetchval("SHOW enable_nestloop")
        await connection.execute("SET LOCAL enable_nestloop=off")
        await connection.execute(statement, *arguments)
        await connection.execute("SELECT set_config('enable_nestloop',$1,true)", original)


async def append_provider_only_source(connection, copy_target, recipe, descriptor, approved, *, control_schema=None):
    """Prepare one source's distinct rows; replay has no authority until full parity."""
    recipe, native = _source(recipe, descriptor)
    await _candidate(connection, copy_target, approved, control_schema, preparing=True)
    await require_retained_approved_network_source_bindings(
        connection, approved, recipe.binding_coordinates, control_schema=control_schema
    )
    if source_fact_artifact_reference(descriptor) is None:
        fact_relation = _identifier(copy_target.schema_name) + "." + CONTRIBUTION_TABLE
    else:
        artifacts = await verify_anchored_source_fact_contents(
            connection, [descriptor], control_schema=_control_namespace(control_schema)[1:-1]
        )
        fact_relation = artifacts[native["recipe_sha256"]].relation
    mapping_table = "provider_only_map_" + uuid4().hex
    workspace_name = None
    try:
        if native.get("descriptor_version") == 2:
            workspace_name = await create_witness_mapping_workspace(connection, mapping_table)
        mapper = map_fhir_source_witnesses_v2 if native.get("descriptor_version") == 2 else map_fhir_facts
        actual = await mapper(connection, recipe, approved, fact_relation, mapping_table, control_schema, insert=False)
    finally:
        if workspace_name is not None:
            await drain_operation(
                connection.execute(f"DROP TABLE pg_temp.{_identifier(workspace_name)}"), preserve_cancellation=True
            )
    _require(actual == native)
    await _append(
        connection,
        _relation(copy_target.schema_name),
        fact_relation,
        recipe,
        approved,
        control_schema,
        descriptor_version=native.get("descriptor_version"),
    )


async def _rebuild_source(
    connection, recipe, fact_table, approved, control_schema, office_authority, *, descriptor_version=None
):
    if descriptor_version == 2:
        return await _rebuild_source_witnesses_v2(
            connection, recipe, fact_table, approved, control_schema, office_authority
        )
    source_read = await _require_recipe_custody(connection, recipe, approved, control_schema, office_authority)
    cursor, generation, ordinal, limit = None, None, 0, 1000
    while True:
        batch, next_cursor, limit = await _read_recipe_page(
            connection, recipe, approved, cursor, control_schema, limit, source_read, capture_facts=True
        )
        _require(
            batch.source == recipe.source_pin
            and batch.approved_source == approved
            and batch.binding_coordinates == recipe.binding_coordinates
            and batch.complete_raw_facts is True
            and not batch.unresolved_rows
            and not batch.unresolved_source_rows
            and hashlib.sha256(batch.input_bytes).hexdigest() == batch.input_sha256
            and (generation is None or generation == batch.generation_id)
        )
        generation = batch.generation_id
        ordinal = await copy_fhir_fact_page(
            connection, batch, fact_table, recipe_contribution_identity(recipe)[0], ordinal
        )
        if not batch.source_rows:
            _require(not batch.membership_rows and not batch.omitted_rows)
            return
        _require(next_cursor is not None and next_cursor != cursor)
        cursor = next_cursor


async def _source_witness_census_v2(connection, source_pin):
    physical = fhir_physical_source(source_pin)
    membership_kinds = ("PractitionerRole", "OrganizationAffiliation")
    capture = fhir_normalized_capture(physical)
    if capture is not None:
        count = sum(amount for kind, amount in capture.origin.resource_counts if kind in membership_kinds)
    else:
        count = await connection.fetchval(
            f"SELECT count(*) FROM {_identifier(physical.read_schema_name)}.provider_directory_dataset_resource "
            "WHERE dataset_id=$1 AND resource_type=ANY($2::text[])",
            physical.dataset_id,
            list(membership_kinds),
        )
    _require(type(count) is int and 0 <= count < 2**63)
    return count


async def _rebuild_source_witnesses_v2(connection, recipe, fact_table, approved, control_schema, office_authority):
    source_read = await _require_recipe_custody(connection, recipe, approved, control_schema, office_authority)
    expected_resources = await _source_witness_census_v2(connection, recipe.source_pin)
    resource_count = 0
    cursor, ordinal, limit = None, 0, 1000
    while True:
        try:
            page = await read_fhir_source_witness_page_v2(
                connection,
                recipe.source_pin,
                registry_schema=control_schema,
                after_resource=cursor,
                limit=limit,
                approved_source=approved,
                binding_coordinates=recipe.binding_coordinates,
                retained_read=source_read,
            )
        except FHIRMembershipBatchBoundsError:
            if limit == 1:
                cursor, ordinal = await copy_fhir_witness_resource_v2(
                    connection,
                    recipe.source_pin,
                    registry_schema=control_schema,
                    after_resource=cursor,
                    approved_source=approved,
                    binding_coordinates=recipe.binding_coordinates,
                    retained_read=source_read,
                    copy_position=(fact_table, verified_office_fact_identity(recipe)[0], ordinal),
                )
                resource_count += 1
                _require(resource_count <= expected_resources)
                continue
            limit //= 2
            continue
        _require(page.source == recipe.source_pin)
        documents = decode_fhir_source_witness_page_v2(page)
        resources = [
            (document["resource_type"], document["resource_id"])
            for document in documents
            if document["kind"] == "resource"
        ]
        _require(cursor is None or all(identity > cursor for identity in resources))
        resource_count += page.source_rows
        _require(resource_count <= expected_resources)
        if not page.source_rows:
            _require(page.next_resource is None and resource_count == expected_resources)
            return
        ordinal = await copy_fhir_source_witness_page_v2(
            connection, page, fact_table, verified_office_fact_identity(recipe)[0], ordinal
        )
        _require(page.next_resource is not None and (cursor is None or page.next_resource > cursor))
        cursor = page.next_resource
        limit = min(1000, limit * 2)


async def _receipt(connection, relation):
    digest, count, after_keys = hashlib.sha256(), 0, None
    while True:
        page = await connection.fetch(
            f"""SELECT {COLUMNS},encode(sha256(convert_to(jsonb_build_array({COLUMNS})::text,'UTF8')),'hex')
            AS fingerprint FROM {relation} WHERE $1::integer IS NULL OR
              (network_id,provider_system,provider_id,evidence_id)>($1,$2::text,$3::text,$4::text)
            ORDER BY network_id,provider_system COLLATE "C",provider_id COLLATE "C",evidence_id COLLATE "C"
            LIMIT 1000""",
            *(after_keys or (None, None, None, None)),
        )
        if not page:
            return {"row_count": count, "rows_sha256": digest.hexdigest()}
        for row in page:
            after_keys = tuple(row[key] for key in COLUMNS.split(","))
            digest.update(row["fingerprint"].encode("ascii"))
            count += 1


@asynccontextmanager
async def _expected_evidence(connection):
    """Own a fixed trusted expected heap; producer constraints never enter this definition."""
    name = "provider_only_expected_" + uuid4().hex
    expected = "pg_temp." + _identifier(name)
    try:
        await _create_evidence_heap(connection, expected, temporary=True)
        yield name, expected
    finally:
        await drain_operation(connection.execute(f"DROP TABLE IF EXISTS {expected}"), preserve_cancellation=True)


async def _expected_receipt(connection, copy_target, expected, source_count, source_identities_sha256):
    """Compare both complete native sets before returning a non-authoritative receipt."""
    actual = _relation(copy_target.schema_name)
    parity = await connection.fetchrow(f"""SELECT
      (SELECT count(*) FROM {actual}) AS actual_count,(SELECT count(*) FROM {expected}) AS expected_count,
      EXISTS((SELECT {COLUMNS} FROM {actual} EXCEPT ALL SELECT {COLUMNS} FROM {expected})
      UNION ALL (SELECT {COLUMNS} FROM {expected} EXCEPT ALL SELECT {COLUMNS} FROM {actual})) AS differs""")
    _require(parity is not None and parity["differs"] is False and parity["actual_count"] == parity["expected_count"])
    receipt = await _receipt(connection, actual)
    _require(receipt["row_count"] == parity["actual_count"])
    return {**receipt, "source_count": source_count, "source_identities_sha256": source_identities_sha256}


async def verify_provider_only_projection(
    connection, copy_target, source_entries, approved, *, control_schema=None, office_authority=None
):
    """Rebuild SOURCE independently from a complete authenticated inventory stream.

    Entries are ordered (recipe, descriptor) pairs, not producer projection rows.
    The caller must match this source identity commitment to the independently
    checked inventory and retain native writer closure through publication.
    """
    await _candidate(connection, copy_target, approved, control_schema, preparing=False)
    identities, source_count, previous = hashlib.sha256(), 0, ""
    async with _expected_evidence(connection) as (name, expected):
        facts = name + "_facts"
        fact_relation = "pg_temp." + _identifier(facts)
        workspace_name = None
        try:
            await create_contribution_stage(connection, facts)
            async for recipe, descriptor in source_entries:
                recipe, native = _source(recipe, descriptor)
                identity = native["recipe_sha256"]
                _require(identity > previous)
                previous = identity
                identities.update(identity.encode("ascii"))
                source_count += 1
                await connection.execute(f"TRUNCATE {fact_relation}")
                version = native.get("descriptor_version")
                await _rebuild_source(
                    connection, recipe, facts, approved, control_schema, office_authority, descriptor_version=version
                )
                if version == 2 and workspace_name is None:
                    workspace_name = await create_witness_mapping_workspace(connection, name)
                mapper = map_fhir_source_witnesses_v2 if version == 2 else map_fhir_facts
                rebuilt = await mapper(connection, recipe, approved, fact_relation, name, control_schema, insert=False)
                _require(rebuilt == native)
                await _append(
                    connection, expected, fact_relation, recipe, approved, control_schema, descriptor_version=version
                )
            return await _expected_receipt(connection, copy_target, expected, source_count, identities.hexdigest())
        finally:
            if workspace_name is not None:
                await drain_operation(
                    connection.execute(f"DROP TABLE pg_temp.{_identifier(workspace_name)}"), preserve_cancellation=True
                )
            await drain_operation(
                connection.execute(f"DROP TABLE IF EXISTS {fact_relation}"), preserve_cancellation=True
            )


def _staged_sources(recipes, stage):
    _require(
        type(stage) is RegistrySourceRecipeStage
        and type(stage.contribution_revision) is int
        and stage.contribution_revision == 2
        and type(stage.contribution_receipts) is tuple
        and len(stage.contribution_receipts) <= 1000
    )
    descriptors_by_identity, recipes_by_identity, recipe_ids = {}, {}, set()
    for descriptor in stage.contribution_receipts:
        native = _native_descriptor(descriptor)
        _require(
            set(descriptor) & ALL_FACT_ANCHOR_FIELDS in (FACT_ANCHOR_FIELDS, LEGACY_FACT_ANCHOR_FIELDS)
            and native["recipe_sha256"] not in descriptors_by_identity
        )
        source_fact_artifact_reference(descriptor)
        descriptors_by_identity[native["recipe_sha256"]] = dict(descriptor)
    for count, recipe in enumerate(recipes, 1):
        _require(count <= 1000 and type(recipe) is RegistrySourceMembershipRecipe)
        identity = hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest()
        _require(identity not in recipe_ids)
        recipe_ids.add(identity)
        if type(recipe.source_pin) is not PinnedFHIRMembershipSource:
            continue
        _require(identity not in recipes_by_identity and identity in descriptors_by_identity)
        _source(recipe, descriptors_by_identity[identity])
        recipes_by_identity[identity] = recipe
    _require(recipes_by_identity.keys() == descriptors_by_identity.keys())
    return recipes_by_identity, descriptors_by_identity


async def _append_staged_sources(
    connection, expected, recipes_by_identity, descriptors_by_identity, stage, approved, control_schema
):
    identities = hashlib.sha256()
    ordered = sorted(recipes_by_identity)
    for offset in range(0, len(ordered), 100):
        selected_ids = ordered[offset : offset + 100]
        anchored_descriptors = [
            descriptors_by_identity[identity]
            for identity in selected_ids
            if source_fact_artifact_reference(descriptors_by_identity[identity]) is not None
        ]
        artifacts = (
            (
                await authenticate_anchored_source_fact_metadata(
                    connection, anchored_descriptors, control_schema=_control_namespace(control_schema)[1:-1]
                )
            )
            if anchored_descriptors
            else {}
        )
        _require(set(artifacts) == {descriptor["recipe_sha256"] for descriptor in anchored_descriptors})
        for identity in selected_ids:
            descriptor = descriptors_by_identity[identity]
            if source_fact_artifact_reference(descriptor) is None:
                _require(
                    type(stage.contribution_table_name) is str
                    and re.fullmatch(r"registry_source_fact_[0-9a-f]{32}", stage.contribution_table_name) is not None
                )
                relation = "pg_temp." + _identifier(stage.contribution_table_name)
            else:
                relation = artifacts[identity].relation
            await _append(
                connection,
                expected,
                relation,
                recipes_by_identity[identity],
                approved,
                control_schema,
                descriptor_version=descriptor.get("descriptor_version"),
            )
            identities.update(identity.encode("ascii"))
    return identities.hexdigest()


async def _native_projection_inputs(connection, recipes, native_stages, control_schema, should_verify):
    from process.registry_native_provider_source import (
        NativeProviderStage,
        PinnedNativeProviderMembershipSource,
        load_retained_native_provider_captures,
    )

    recipes_by_identity = {
        hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest(): recipe
        for recipe in recipes
        if type(recipe.source_pin) is PinnedNativeProviderMembershipSource
    }
    _require(type(native_stages) is tuple and len(native_stages) == len(recipes_by_identity))
    _require(all(type(native) is NativeProviderStage for native in native_stages))
    _require({native.recipe_sha256 for native in native_stages} == set(recipes_by_identity))
    for native in native_stages:
        pin = recipes_by_identity[native.recipe_sha256].source_pin
        _require(native.capture_sha256 == pin.generation_id and native.catalog_generation == pin.catalog_generation)
    predecessor = native_stages[0].source_manifest
    _require(all(native.source_manifest == predecessor for native in native_stages))
    retained_captures = (
        await load_retained_native_provider_captures(connection, predecessor, control_schema) if should_verify else None
    )
    return recipes_by_identity, predecessor, retained_captures


async def _append_native_batch(connection, destination, native_stages, relation, *, deduplicate=True):
    from process.registry_native_provider_source import native_provider_batch_keys

    _require(all(native.provider_only_table == relation for native in native_stages))
    native_ids = [bytes.fromhex(native.recipe_sha256) for native in native_stages]
    keys = native_provider_batch_keys(relation)
    conflict_clause = " ON CONFLICT DO NOTHING" if deduplicate else ""
    complete = await connection.fetchval(
        f"""WITH selected AS MATERIALIZED (SELECT source_slot,recipe_sha256 FROM {keys}
            WHERE recipe_sha256=ANY($1::bytea[])),
          scope AS (SELECT count(*)=cardinality($1) AND count(DISTINCT recipe_sha256)=cardinality($1)
            AND (SELECT count(*)=count(DISTINCT source_slot) FROM {keys}) AS complete FROM selected),
          copied AS (INSERT INTO {destination}({COLUMNS}) SELECT {COLUMNS} FROM {relation}
            JOIN selected USING(source_slot) WHERE (SELECT complete FROM scope){conflict_clause})
          SELECT complete FROM scope""",
        native_ids,
    )
    _require(complete is True)


async def _append_native_staged_sources(
    connection, destination, recipes, stage, approved, control_schema, *, verify_source=False, deduplicate=True
):
    native_stages = getattr(stage, "native_provider_stages", ())
    if not native_stages:
        return
    from process.registry_native_provider_source import is_native_provider_batch, rebuild_native_provider_stage

    recipes_by_identity, predecessor, retained_captures = await _native_projection_inputs(
        connection, recipes, native_stages, control_schema, verify_source
    )
    relation = native_stages[0].provider_only_table
    if not verify_source and is_native_provider_batch(relation):
        await _append_native_batch(connection, destination, native_stages, relation, deduplicate=deduplicate)
        return
    conflict_clause = " ON CONFLICT DO NOTHING" if deduplicate else ""
    for native in native_stages:
        recipe = recipes_by_identity[native.recipe_sha256]
        rebuilt = (
            await rebuild_native_provider_stage(
                connection,
                recipe,
                approved,
                catalog_scope=native.catalog_scope,
                control_schema=control_schema,
                verify_source=True,
                source_manifest=predecessor,
                retained_captures=retained_captures,
            )
            if verify_source
            else native
        )
        relation = rebuilt.provider_only_table
        _require(
            type(relation) is str
            and re.fullmatch(r'pg_temp\."native_provider_mapped_[0-9a-f]{32}"', relation) is not None
        )
        if verify_source:
            _require(rebuilt.provider_only_table != native.provider_only_table)
        try:
            _require(replace(rebuilt, provider_only_table=native.provider_only_table) == native)
            await connection.execute(
                f"INSERT INTO {destination}({COLUMNS}) SELECT {COLUMNS} FROM {relation}{conflict_clause}"
            )
        finally:
            if verify_source:
                await drain_operation(connection.execute(f"DROP TABLE {relation}"), preserve_cancellation=True)


async def _append_typed_staged_sources(
    connection, expected, recipes, stage, approved, control_schema, *, deduplicate=True
):
    """Use verified typed cells and retain unchanged legacy child fact projections."""
    matches = stage.office_matches
    matches.require_ready(matches.address_source, approved)
    conflict_clause = " ON CONFLICT DO NOTHING" if deduplicate else ""
    for po_relation in dict.fromkeys(mapping.relation("provider_only") for mapping in matches.mappings):
        await connection.execute(
            f"INSERT INTO {expected}({COLUMNS}) SELECT {COLUMNS} FROM {po_relation}{conflict_clause}"
        )
    carried_po = getattr(getattr(stage, "network_preservation", None), "provider_only_table", None)
    if carried_po is not None:
        await connection.execute(
            f"INSERT INTO {expected}({COLUMNS}) SELECT {COLUMNS} FROM {carried_po}{conflict_clause}"
        )
    recipes_by_sha = {
        hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest(): recipe for recipe in recipes
    }
    for child in matches.legacy_stages:
        selected_stages = tuple(recipes_by_sha[item["recipe_sha256"]] for item in child.contribution_receipts)
        selected_recipes, descriptors = _staged_sources(selected_stages, child)
        await _append_staged_sources(
            connection, expected, selected_recipes, descriptors, child, approved, control_schema
        )
    identities = sorted(item["recipe_sha256"] for item in stage.contribution_receipts)
    return hashlib.sha256("".join(identities).encode("ascii")).hexdigest()


def _provider_only_binding_scope(include_imported):
    organization = "binding.record_json->'source_scope_json'->>'organization_id'=binding.record_json->>'source_key'"
    if include_imported:
        organization += " OR binding.record_json->'source_scope_json'->>'kind'='uhc_plan_tier_v1'"
    fhir_scope = (
        """binding.record_json->'source_scope_json'->>source.fhir_scope_key=source.fhir_scope_value
      AND (source.fhir_scope_key='alias_scope' OR source.fhir_scope_key IN ('capture_sha256','source_generation')
        AND ("""
        + organization
        + "))"
    )
    if not include_imported:
        return "source.source_system='fhir'", fhir_scope
    return (
        "source.source_system IN ('fhir','aca','ptg')",
        """(
      source.source_system<>'fhir' AND source.fhir_scope_key IS NULL AND source.fhir_scope_value IS NULL
      OR source.source_system='fhir' AND ("""
        + fhir_scope
        + "))",
    )


_PROVIDER_ONLY_PAGE_TEMPLATE = """WITH {catalog_cte}selected_bindings AS MATERIALIZED (
      SELECT DISTINCT parsed.network_id FROM {approved_relation} binding
      CROSS JOIN LATERAL (SELECT CASE
        WHEN jsonb_typeof(binding.record_json->'network_id')='number'
          AND binding.record_json->>'network_id' ~ '^[1-9][0-9]{{0,9}}$'
        THEN CASE WHEN (binding.record_json->>'network_id')::numeric<=2147483647
          THEN (binding.record_json->>'network_id')::integer END END AS network_id) parsed
      JOIN ONLY {inventory} source ON {source_predicate}
        AND binding.record_json->>'source_system'=source.source_system
        AND binding.record_json->>'source_id'=source.source_id
        AND binding.record_json->>'dataset_schema'=source.dataset_schema
        AND binding.record_json->>'dataset_id'=source.dataset_id
        AND binding.record_json->>'producer_id'=source.producer_id
        AND binding.record_json->>'edition_id'=source.edition_id
        AND {scope_predicate}
      JOIN {approved_relation} network ON network.approved_revision=$1
        AND network.record_kind='network' AND network.record_key=parsed.network_id::text
        AND network.record_json->'archived'='false'::jsonb
        AND jsonb_typeof(network.record_json->'network_id')='number'
        AND network.record_json->>'network_id'=parsed.network_id::text
      WHERE binding.approved_revision=$1 AND binding.record_kind='network_binding'
        AND binding.record_json->'archived'='false'::jsonb AND parsed.network_id=ANY($2::integer[])
    ), identities AS MATERIALIZED (
      SELECT DISTINCT evidence.provider_system,evidence.provider_id
      FROM selected_bindings approved
      JOIN ONLY {evidence_relation} evidence
        ON evidence.network_id=approved.network_id
      WHERE evidence.network_id=ANY($2::integer[])
    ), page AS MATERIALIZED (
      SELECT * FROM identities ORDER BY provider_system COLLATE "C",provider_id COLLATE "C"
      LIMIT $3 OFFSET $4
    ), page_evidence AS MATERIALIZED (
      SELECT evidence.provider_system,evidence.provider_id,evidence.network_id,evidence.evidence_id
      FROM page
      CROSS JOIN selected_bindings approved
      JOIN ONLY {evidence_relation} evidence
        ON evidence.network_id=approved.network_id
       AND evidence.provider_system=page.provider_system
       AND evidence.provider_id=page.provider_id
    ), evidence_counts AS MATERIALIZED (
      SELECT provider_system,provider_id,network_id,count(*) AS evidence_count,
        sum(octet_length(evidence_id)+4) AS evidence_bytes
      FROM page_evidence
      GROUP BY provider_system,provider_id,network_id
    ), bounds AS (
      SELECT NOT EXISTS(SELECT 1 FROM unnest($2::integer[]) selected_id
          WHERE NOT EXISTS(SELECT 1 FROM selected_bindings WHERE network_id=selected_id))
        AND coalesce(bool_and(evidence_count<=$5),true) AS valid,
        coalesce(sum(evidence_bytes+512+octet_length(provider_id)),0)+4096<=$6 AS bounded
      FROM evidence_counts
    ), memberships AS MATERIALIZED (
      SELECT counts.provider_system,counts.provider_id,counts.network_id,jsonb_build_object(
        'network_id',counts.network_id,'evidence_ids',jsonb_agg(page_evidence.evidence_id ORDER BY page_evidence.evidence_id COLLATE "C"))
        AS document
      FROM evidence_counts counts JOIN page_evidence USING(provider_system,provider_id,network_id),bounds
      WHERE bounds.valid AND bounds.bounded
      GROUP BY counts.provider_system,counts.provider_id,counts.network_id
    ), providers AS (
      SELECT provider_system,provider_id,jsonb_build_object('provider_system',provider_system,
        'provider_id',provider_id,'display_name',NULL::text,
        'npi',CASE WHEN provider_system='npi' THEN provider_id::bigint END,
        'network_memberships',jsonb_agg(document ORDER BY network_id)) AS document
      FROM memberships GROUP BY provider_system,provider_id
    ), totals AS MATERIALIZED (
      SELECT count(*)::bigint AS total_count FROM identities
    ), result AS (
      SELECT jsonb_build_object('membership_level','provider','generation_id',$7::bigint,
        'total_count',totals.total_count,'limit',$3::integer,'offset',$4::integer,
        'has_more',totals.total_count>$4+$3,'providers',coalesce(
          (SELECT jsonb_agg(document ORDER BY provider_system COLLATE "C",provider_id COLLATE "C") FROM providers),
          '[]'::jsonb))::text AS document
      FROM totals
    )
    SELECT bounds.valid,bounds.bounded AND octet_length(result.document)<=$6 AS bounded,
      CASE WHEN bounds.valid AND bounds.bounded AND octet_length(result.document)<=$6
        THEN result.document END AS result FROM bounds,result"""


_PROVIDER_ONLY_IDENTITY_NETWORKS_TEMPLATE = """WITH {catalog_cte}selected_bindings AS MATERIALIZED (
      SELECT DISTINCT parsed.network_id FROM {approved_relation} binding
      CROSS JOIN LATERAL (SELECT CASE
        WHEN jsonb_typeof(binding.record_json->'network_id')='number'
          AND binding.record_json->>'network_id' ~ '^[1-9][0-9]{{0,9}}$'
        THEN CASE WHEN (binding.record_json->>'network_id')::numeric<=2147483647
          THEN (binding.record_json->>'network_id')::integer END END AS network_id) parsed
      JOIN ONLY {inventory} source ON {source_predicate}
        AND binding.record_json->>'source_system'=source.source_system
        AND binding.record_json->>'source_id'=source.source_id
        AND binding.record_json->>'dataset_schema'=source.dataset_schema
        AND binding.record_json->>'dataset_id'=source.dataset_id
        AND binding.record_json->>'producer_id'=source.producer_id
        AND binding.record_json->>'edition_id'=source.edition_id
        AND {scope_predicate}
      JOIN {approved_relation} network ON network.approved_revision=$1
        AND network.record_kind='network' AND network.record_key=parsed.network_id::text
        AND network.record_json->'archived'='false'::jsonb
        AND jsonb_typeof(network.record_json->'network_id')='number'
        AND network.record_json->>'network_id'=parsed.network_id::text
      WHERE binding.approved_revision=$1 AND binding.record_kind='network_binding'
        AND binding.record_json->'archived'='false'::jsonb AND parsed.network_id=ANY($2::integer[])
    )
    SELECT DISTINCT approved.network_id
    FROM selected_bindings approved
    JOIN ONLY {evidence_relation} evidence
      ON evidence.network_id=approved.network_id
     AND evidence.provider_system=$3
     AND evidence.provider_id=$4
    WHERE evidence.network_id=ANY($2::integer[])
    ORDER BY approved.network_id"""


def provider_only_identity_networks_sql(schema_name, *, control_schema=None, catalog_records=None):
    """Return binding-verified provider-only network IDs for one identity.

    Arguments are ($1: approved_revision, $2: network_ids, $3: provider_system, $4: provider_id).
    """
    namespace, inventory = _control_namespace(control_schema), _identifier(schema_name) + "." + INVENTORY_TABLE
    source_predicate, scope_predicate = _provider_only_binding_scope(catalog_records is not None)
    if catalog_records is None:
        catalog_cte, approved_relation = "", f"ONLY {namespace}.registry_approved_record"
    else:
        catalog_cte = (
            "effective_catalog_records AS MATERIALIZED ("
            "SELECT approved_revision,record_kind,record_key,record_json "
            f"FROM {catalog_records} records), "
        )
        approved_relation = "effective_catalog_records"
    return _PROVIDER_ONLY_IDENTITY_NETWORKS_TEMPLATE.format(
        catalog_cte=catalog_cte,
        approved_relation=approved_relation,
        inventory=inventory,
        source_predicate=source_predicate,
        scope_predicate=scope_predicate,
        evidence_relation=_relation(schema_name),
    )


def provider_only_page_sql(schema_name, *, control_schema=None, catalog_records=None):
    """Constant-shape SQL after independent closure; arguments are revision, networks,
    limit, offset, maximum evidence, maximum bytes and pinned generation.

    Uses the primary key (network_id, provider_system, provider_id, evidence_id) to
    enumerate distinct identities and hydrate evidence only for the bounded page.
    """
    namespace, inventory = _control_namespace(control_schema), _identifier(schema_name) + "." + INVENTORY_TABLE
    source_predicate, scope_predicate = _provider_only_binding_scope(catalog_records is not None)
    if catalog_records is None:
        catalog_cte, approved_relation = "", f"ONLY {namespace}.registry_approved_record"
    else:
        catalog_cte = (
            "effective_catalog_records AS MATERIALIZED ("
            "SELECT approved_revision,record_kind,record_key,record_json "
            f"FROM {catalog_records} records), "
        )
        approved_relation = "effective_catalog_records"
    return _PROVIDER_ONLY_PAGE_TEMPLATE.format(
        catalog_cte=catalog_cte,
        approved_relation=approved_relation,
        inventory=inventory,
        source_predicate=source_predicate,
        scope_predicate=scope_predicate,
        evidence_relation=_relation(schema_name),
    )

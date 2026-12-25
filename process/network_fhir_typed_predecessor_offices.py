# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Predecessor verified-office binding reuse for unchanged frozen hyperedge recipes."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Sequence
from dataclasses import asdict, dataclass

import asyncpg

from db.plan_release_storage import storage_identifier
from process.network_address_projection import _identifier
from process.network_fhir_source_witness_contract import digest
from process.network_fhir_typed_contract import CANONICALIZER_VERSION, POLICY
from process.network_fhir_typed_office_lookup import copy_from_query_to_consumer
from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
from process.network_phase_transactions import disable_coordinator_timeouts, optional_build_settings_scope
from process.network_serving_read import PinnedNetworkServingManifest, resolve_network_serving_manifest
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
from process.registry_source_contribution_artifacts import _artifact_copy_target, _published_artifact_candidates
from process.registry_source_inventory_store import load_source_inventory
from process.registry_source_recipe_store import (
    RECIPE_DIGEST_KEY,
    canonical_registry_source_recipes,
    decode_registry_source_recipes,
)
from process.registry_typed_source_metadata import validate_typed_contribution, validate_typed_derivation
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)

_CATALOG_SCHEMA_PATTERN = re.compile(r"^fhir_catalog_[0-9a-f]{32}$")
_TRANSIENT_REUSE_READ_ERRORS = (
    asyncpg.UndefinedTableError,
    asyncpg.InvalidSchemaNameError,
    asyncpg.InsufficientPrivilegeError,
)
_FATAL_POSTGRES_ERRORS = (
    asyncpg.QueryCanceledError,
    asyncpg.ConnectionDoesNotExistError,
    asyncpg.AdminShutdownError,
    asyncpg.CrashShutdownError,
    asyncpg.CannotConnectNowError,
)
_CATALOG_EQUIVALENCE_SQL = """
    WITH wanted AS MATERIALIZED (
      SELECT slot, source_system, source_id, dataset_schema, dataset_id, producer_id, edition_id, source_generation
      FROM unnest($1::integer[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[])
        AS w(slot, source_system, source_id, dataset_schema, dataset_id, producer_id, edition_id, source_generation)
    ),
    prev_digests AS (
      SELECT w.slot,
             encode(sha256(convert_to(
               coalesce(jsonb_agg(
                 jsonb_build_array(
                   b.binding_id, b.source_id, b.network_id, b.document_json,
                   n.network_id IS NOT NULL, n.archived, s.descriptor_json
                 )
                 ORDER BY b.binding_id
               )::text, '[]'), 'UTF8')), 'hex') AS digest
      FROM wanted w
      JOIN ONLY {prev_schema}.registry_fhir_catalog_binding b
        ON b.metadata_generation = $9
       AND b.source_id = w.source_id
       AND b.document_json->>'source_system' = w.source_system
       AND b.document_json->>'dataset_schema' = w.dataset_schema
       AND b.document_json->>'dataset_id' = w.dataset_id
       AND b.document_json->>'producer_id' = w.producer_id
       AND b.document_json->>'edition_id' = w.edition_id
      LEFT JOIN ONLY {prev_schema}.registry_fhir_catalog_network n
        ON n.metadata_generation = b.metadata_generation AND n.network_id = b.network_id
      LEFT JOIN ONLY {prev_schema}.registry_fhir_catalog_source s
        ON s.source_generation = b.document_json->'source_scope'->>'source_generation'
      GROUP BY w.slot
    ),
    curr_digests AS (
      SELECT w.slot,
             encode(sha256(convert_to(
               coalesce(jsonb_agg(
                 jsonb_build_array(
                   b.binding_id, b.source_id, b.network_id, b.document_json,
                   n.network_id IS NOT NULL, n.archived, s.descriptor_json
                 )
                 ORDER BY b.binding_id
               )::text, '[]'), 'UTF8')), 'hex') AS digest
      FROM wanted w
      JOIN ONLY {curr_schema}.registry_fhir_catalog_binding b
        ON b.metadata_generation = $10
       AND b.source_id = w.source_id
       AND b.document_json->>'source_system' = w.source_system
       AND b.document_json->>'dataset_schema' = w.dataset_schema
       AND b.document_json->>'dataset_id' = w.dataset_id
       AND b.document_json->>'producer_id' = w.producer_id
       AND b.document_json->>'edition_id' = w.edition_id
      LEFT JOIN ONLY {curr_schema}.registry_fhir_catalog_network n
        ON n.metadata_generation = b.metadata_generation AND n.network_id = b.network_id
      LEFT JOIN ONLY {curr_schema}.registry_fhir_catalog_source s
        ON s.source_generation = b.document_json->'source_scope'->>'source_generation'
      GROUP BY w.slot
    ),
    prev_sources AS (
      SELECT source_generation, descriptor_json
      FROM ONLY {prev_schema}.registry_fhir_catalog_source
      WHERE source_generation = ANY($8::text[]) AND profile = 'published_normalized'
    ),
    curr_sources AS (
      SELECT source_generation, descriptor_json
      FROM ONLY {curr_schema}.registry_fhir_catalog_source
      WHERE source_generation = ANY($8::text[]) AND profile = 'published_normalized'
    )
    SELECT w.slot
    FROM wanted w
    JOIN prev_sources ps ON ps.source_generation = w.source_generation
    JOIN curr_sources cs ON cs.source_generation = w.source_generation
    LEFT JOIN prev_digests pd ON pd.slot = w.slot
    LEFT JOIN curr_digests cd ON cd.slot = w.slot
    WHERE ps.descriptor_json = cs.descriptor_json
      AND coalesce(pd.digest, 'empty') = coalesce(cd.digest, 'empty')
"""


@dataclass(frozen=True, slots=True)
class PredecessorOfficeReuse:
    """Verified predecessor bindings relation and per-recipe office counters eligible for reuse."""

    bindings_table: str
    bindings_relation: str
    expected_counts_by_index: dict[int, tuple[int, int]]


@dataclass(frozen=True, slots=True)
class _ReuseCandidate:
    recipe_index: int
    sql_parameters: tuple[str, ...]
    catalog_generation: str
    matched_offices: int
    missing_offices: int


class _ReusedBindingCountMismatch(Exception):
    """Internal sentinel rolling back a reused bindings load when counts diverge from predecessor metadata."""


def _normalized_recipe_json(recipe) -> str:
    return canonical_registry_source_recipes((recipe,))[1:-1]


def _json_roundtrip(value):
    return json.loads(json.dumps(value))


def _is_unmodified_predecessor_bindings(source_manifest: PinnedNetworkServingManifest, candidate) -> bool:
    """Require predecessor provider_location_binding to be free of post-Stage-4 prunes and custom overwrites."""
    raw_report = candidate.get("validation_json") if isinstance(candidate, dict) else candidate["validation_json"]
    try:
        report = json.loads(raw_report) if isinstance(raw_report, str) else raw_report
    except ValueError, TypeError:
        return False
    if not isinstance(report, dict):
        return False
    if "custom_membership" in source_manifest.source_generations or source_manifest.approved_custom_revision > 0:
        custom_offices = report.get("compact_custom_offices")
        if not isinstance(custom_offices, dict) or custom_offices.get("custom_pair_count") != 0:
            return False
    if (
        "registry_network_preservation" in source_manifest.source_generations
        or "registry_network_preservation" in report
    ):
        preservation = report.get("registry_network_preservation")
        if (
            not isinstance(preservation, dict)
            or preservation.get("broken_network_count") != 0
            or preservation.get("removed_office_rows") != 0
        ):
            return False
    return True


def _index_predecessor_inventory(entries) -> dict[str, tuple[dict, dict]]:
    """Validate predecessor inventory entries with cross-document checks and index by canonical recipe JSON."""
    indexed_by_recipe: dict[str, tuple[dict, dict]] = {}
    for entry in entries:
        if entry.contribution_json is None or entry.office_derivation_json is None:
            continue
        try:
            decoded_recipes = decode_registry_source_recipes("[" + entry.recipe_json + "]")
            canonical_list_json = canonical_registry_source_recipes(decoded_recipes)
            recipe_sha256 = hashlib.sha256(canonical_list_json.encode()).hexdigest()
            contribution = validate_typed_contribution(json.loads(entry.contribution_json))
            derivation = validate_typed_derivation(json.loads(entry.office_derivation_json))
        except ValueError, TypeError, KeyError, json.JSONDecodeError:
            continue
        if (
            contribution["recipe_sha256"] != recipe_sha256
            or derivation["recipe_sha256"] != recipe_sha256
            or contribution["capture_sha256"] != derivation["capture_sha256"]
            or derivation["contribution_sha256"] != digest(contribution)
            or derivation["mapping_sha256"] != contribution["mapping_sha256"]
            or contribution["counters"]["matched_offices"] != derivation["matched_offices"]
            or contribution["counters"]["missing_offices"] != derivation["missing_offices"]
        ):
            continue
        indexed_by_recipe[canonical_list_json[1:-1]] = (contribution, derivation)
    return indexed_by_recipe


def _candidate_reusable_recipes(
    recipes: Sequence,
    inputs: Sequence,
    inventory_by_recipe: dict[str, tuple[dict, dict]],
    approved,
    address_source,
) -> list[_ReuseCandidate]:
    """Return candidates matching predecessor capture, catalog generation, policy, address, and approval metadata."""
    expected_address = _json_roundtrip(asdict(address_source))
    candidates: list[_ReuseCandidate] = []
    for idx, (recipe, mapping_input) in enumerate(zip(recipes, inputs, strict=True)):
        if type(recipe.source_pin) is not PinnedTypedFHIRMembershipSource:
            continue
        pair = inventory_by_recipe.get(_normalized_recipe_json(recipe))
        if pair is None:
            continue
        contribution, derivation = pair
        approval = mapping_input[1]
        current_catalog_generation = (
            approval.catalog_generation
            if approval.catalog_bindings is None and approval.catalog_generation is not None
            else fhir_catalog_source_generation(approval.catalog_descriptor)
        )
        if (
            derivation["capture_sha256"] != recipe.source_pin.generation_id
            or contribution["catalog_generation"] != recipe.source_pin.catalog_generation
            or current_catalog_generation != contribution["catalog_generation"]
            or derivation["office_policy"] != POLICY
            or derivation["canonicalizer_version"] != CANONICALIZER_VERSION
            or derivation["address_source"] != expected_address
            or derivation["approved_revision"] != approved.approved_revision
            or derivation["approved_generation_sha256"] != approved.generation_id
        ):
            continue
        candidates.append(
            _ReuseCandidate(
                recipe_index=idx,
                sql_parameters=tuple(recipe.binding_coordinates.sql_parameters),
                catalog_generation=current_catalog_generation,
                matched_offices=int(derivation["matched_offices"]),
                missing_offices=int(derivation["missing_offices"]),
            )
        )
    return candidates


async def _readable_catalog_schema(
    connection, control_namespace: str, metadata_generation: str, *, prepared_token: str | None = None
) -> str | None:
    """Resolve and verify read access to a published (or prepared-inventory) FHIR catalog schema."""
    publication = (
        "published_at IS NOT NULL"
        if prepared_token is None
        else "accounting_json->'imported_source_inventory'->>'token'=$2"
    )
    args = (metadata_generation,) if prepared_token is None else (metadata_generation, prepared_token)
    schema_name = await connection.fetchval(
        f"SELECT schema_name FROM {control_namespace}.registry_fhir_catalog_snapshot "
        f"WHERE metadata_generation=$1 AND {publication}",
        *args,
    )
    if type(schema_name) is not str or _CATALOG_SCHEMA_PATTERN.fullmatch(schema_name) is None:
        return None
    quoted_schema = storage_identifier(schema_name)
    for table_name in (
        "registry_fhir_catalog_source",
        "registry_fhir_catalog_binding",
        "registry_fhir_catalog_network",
    ):
        qualified = f"{quoted_schema}.{table_name}"
        is_readable = bool(
            await connection.fetchval(
                "SELECT to_regclass($1::text) IS NOT NULL "
                "AND COALESCE(has_table_privilege(to_regclass($1::text), 'SELECT'), false)",
                qualified,
            )
        )
        if not is_readable:
            return None
    return quoted_schema


async def _matching_catalog_slots(
    connection,
    control_schema: str,
    prev_metadata_generation: str,
    curr_catalog_bindings,
    candidates: Sequence[_ReuseCandidate],
) -> set[int]:
    """Return candidate recipe indices whose source descriptor and coordinate-matched catalog bindings match."""
    if not candidates:
        return set()
    control_namespace = storage_identifier(control_schema)
    prev_schema = await _readable_catalog_schema(connection, control_namespace, prev_metadata_generation)
    curr_schema = await _readable_catalog_schema(
        connection,
        control_namespace,
        curr_catalog_bindings.metadata_generation,
        prepared_token=curr_catalog_bindings.prepared_inventory_token,
    )
    if prev_schema is None or curr_schema is None:
        return set()
    column_lists = tuple([] for _ in range(8))
    for candidate in candidates:
        param_fields = (candidate.recipe_index, *candidate.sql_parameters, candidate.catalog_generation)
        for column_list, param_field in zip(column_lists, param_fields, strict=True):
            column_list.append(param_field)
    matching_rows = await connection.fetch(
        _CATALOG_EQUIVALENCE_SQL.format(prev_schema=prev_schema, curr_schema=curr_schema),
        *column_lists,
        prev_metadata_generation,
        curr_catalog_bindings.metadata_generation,
    )
    return {int(entry["slot"]) for entry in matching_rows}


async def _load_predecessor_inventory_entries(connection, source_manifest, control_schema):
    """Load predecessor network_source_inventory entries when the published manifest is verified and unmodified."""
    current = await resolve_network_serving_manifest(
        connection, generation_id=source_manifest.generation_id, control_schema=control_schema
    )
    if current != source_manifest or RECIPE_DIGEST_KEY not in source_manifest.source_generations:
        return None
    bindings_table = f"{_identifier(source_manifest.schema_name)}.provider_location_binding"
    is_readable = bool(
        await connection.fetchval(
            "SELECT to_regclass($1::text) IS NOT NULL "
            "AND COALESCE(has_table_privilege(to_regclass($1::text), 'SELECT'), false)",
            bindings_table,
        )
    )
    if not is_readable:
        return None
    candidates_by_id = await _published_artifact_candidates(connection, control_schema, {source_manifest.candidate_id})
    candidate = candidates_by_id.get(source_manifest.candidate_id)
    if candidate is None or not _is_unmodified_predecessor_bindings(source_manifest, candidate):
        return None
    _, entries = await load_source_inventory(
        connection, _artifact_copy_target(candidate), candidate, control_schema=control_schema
    )
    return bindings_table, entries


async def _allowed_catalog_slots(
    connection, source_manifest, read_context, control_schema, candidates: Sequence[_ReuseCandidate]
) -> set[int]:
    """Confirm which candidate recipes have identical effective catalog bindings to source_manifest."""
    catalog_bindings = getattr(getattr(read_context, "source_witness_runtime", None), "catalog_bindings", None)
    prev_catalog_gen = source_manifest.source_generations.get("fhir_catalog")
    if catalog_bindings is None:
        return {candidate.recipe_index for candidate in candidates} if prev_catalog_gen is None else set()
    if prev_catalog_gen == catalog_bindings.metadata_generation:
        return {candidate.recipe_index for candidate in candidates}
    if isinstance(prev_catalog_gen, str):
        return await _matching_catalog_slots(connection, control_schema, prev_catalog_gen, catalog_bindings, candidates)
    return set()


async def resolve_predecessor_office_reuse(
    connection, recipes, inputs, approved, read_context, control_schema
) -> PredecessorOfficeReuse | None:
    """Identify recipes whose verified office bindings can be reused verbatim from source_manifest."""
    if not isinstance(connection, asyncpg.Connection) or not recipes:
        return None
    source_manifest = getattr(read_context, "source_manifest", None)
    if type(source_manifest) is not PinnedNetworkServingManifest:
        return None
    try:
        async with connection.transaction():
            loaded = await _load_predecessor_inventory_entries(connection, source_manifest, control_schema)
            if loaded is None:
                return None
            bindings_table, entries = loaded
            address_source, _roles = read_context.verified_office_inputs
            inventory_by_recipe = _index_predecessor_inventory(entries)
            candidates = _candidate_reusable_recipes(recipes, inputs, inventory_by_recipe, approved, address_source)
            if not candidates:
                return None
            allowed_slots = await _allowed_catalog_slots(
                connection, source_manifest, read_context, control_schema, candidates
            )
    except _FATAL_POSTGRES_ERRORS:
        raise
    except (asyncpg.PostgresError, ValueError, TypeError, KeyError, json.JSONDecodeError) as error:
        logger.info("office_predecessor_reuse_unavailable reason=%s", type(error).__name__)
        return None
    expected_counts_by_index = {
        candidate.recipe_index: (candidate.matched_offices, candidate.missing_offices)
        for candidate in candidates
        if candidate.recipe_index in allowed_slots
    }
    if not expected_counts_by_index:
        return None
    return PredecessorOfficeReuse(
        bindings_table=bindings_table,
        bindings_relation=f"ONLY {bindings_table}",
        expected_counts_by_index=expected_counts_by_index,
    )


def _hyperedge_candidate_offices_cte_sql(stage) -> str:
    """Return CTE chain producing distinct approved (provider_id, location_id) pairs for one hyperedge stage."""
    return f"""WITH approved_nets AS MATERIALIZED (
      SELECT n.network_seq
      FROM {stage.relation("networks")} n
      JOIN (SELECT DISTINCT k COLLATE "C" AS source_key FROM unnest($1::text[]) AS t(k)) ak
        ON n.network_source_key = ak.source_key
    ),
    approved_net_sets AS MATERIALIZED (
      SELECT ns.network_set_id
      FROM {stage.relation("network_sets")} ns
      WHERE EXISTS (
        SELECT 1 FROM unnest(ns.network_seqs) AS seq(network_seq)
        JOIN approved_nets an ON an.network_seq = seq.network_seq
      )
    ),
    provider_loc_sets AS MATERIALIZED (
      SELECT DISTINCT r.provider_id, r.location_set_id
      FROM {stage.relation("roles")} r
      JOIN approved_net_sets ans ON ans.network_set_id = r.network_set_id
    ),
    provider_loc_seqs AS MATERIALIZED (
      SELECT DISTINCT pls.provider_id, unnest(ls.location_seqs) AS location_seq
      FROM provider_loc_sets pls
      JOIN {stage.relation("location_sets")} ls ON ls.location_set_id = pls.location_set_id
    ),
    candidate_offices AS MATERIALIZED (
      SELECT DISTINCT plq.provider_id::text AS provider_id, l.location_id::uuid AS location_id
      FROM provider_loc_seqs plq
      JOIN {stage.relation("locations")} l ON l.location_seq = plq.location_seq
    )"""


def _reused_bindings_projection_sql(bindings_relation: str) -> str:
    """Join candidate_offices against predecessor bindings using default collation to hit the primary key."""
    return (
        "SELECT 'npi'::text AS provider_system, c.provider_id::text AS provider_id, "
        "c.location_id::uuid AS location_id, plb.location_key::text AS location_key, "
        "'npi'::text AS entity_type, c.provider_id::text AS entity_id "
        "FROM candidate_offices c "
        f"JOIN {bindings_relation} plb "
        "ON plb.provider_system = 'npi' "
        'AND plb.provider_id = (c.provider_id COLLATE "default") '
        "AND plb.location_id = c.location_id "
        "AND plb.entity_type = 'npi' "
        'AND plb.entity_id = (c.provider_id COLLATE "default")'
    )


def reused_hyperedge_bindings_select_sql(stage, bindings_relation: str) -> str:
    """Return SELECT projecting 6-column verified binding rows for one reused hyperedge stage."""
    return f"{_hyperedge_candidate_offices_cte_sql(stage)} {_reused_bindings_projection_sql(bindings_relation)}"


def reused_hyperedge_office_count_sql(stage) -> str:
    """Return count of distinct approved candidate offices for two-sided count verification."""
    return f"{_hyperedge_candidate_offices_cte_sql(stage)} SELECT count(*)::bigint FROM candidate_offices"


async def stream_reused_hyperedge_bindings_on_pool(
    pool,
    stage,
    approved_keys: Sequence[str],
    predecessor: PredecessorOfficeReuse,
    expected_counts: tuple[int, int],
) -> tuple[list[bytes], int, int] | None:
    """Verify candidate office totals and stream raw COPY BINARY binding chunks on a read-only worker."""
    expected_matched, expected_missing = expected_counts
    expected_total = expected_matched + expected_missing
    roles_relation = stage.relation("roles")
    try:
        async with pool.acquire() as worker_conn, worker_conn.transaction(isolation="repeatable_read", readonly=True):
            await disable_coordinator_timeouts(worker_conn)
            has_relations = bool(
                await worker_conn.fetchval(
                    "SELECT to_regclass($1::text) IS NOT NULL AND to_regclass($2::text) IS NOT NULL "
                    "AND COALESCE(has_table_privilege(to_regclass($2::text), 'SELECT'), false)",
                    roles_relation,
                    predecessor.bindings_table,
                )
            )
            if not has_relations:
                return None
            async with optional_build_settings_scope(worker_conn):
                total_offices = int(
                    await worker_conn.fetchval(reused_hyperedge_office_count_sql(stage), list(approved_keys))
                )
                if total_offices != expected_total:
                    return None
                if expected_matched == 0:
                    return [], 0, expected_missing
                copy_chunks: list[bytes] = []
                await copy_from_query_to_consumer(
                    worker_conn,
                    reused_hyperedge_bindings_select_sql(stage, predecessor.bindings_relation),
                    list(approved_keys),
                    consume=copy_chunks.append,
                )
    except _TRANSIENT_REUSE_READ_ERRORS:
        return None
    return copy_chunks, expected_matched, expected_missing


async def has_inserted_reused_hyperedge_bindings(
    connection,
    stage,
    mapping,
    approved_keys: Sequence[str],
    predecessor: PredecessorOfficeReuse,
    expected_counts: tuple[int, int],
) -> bool:
    """Populate reused bindings in one CTE pass with two-sided count verification and savepoint rollback."""
    expected_matched, expected_missing = expected_counts
    expected_total = expected_matched + expected_missing
    bindings_relation = mapping.relation("bindings")
    async with optional_build_settings_scope(connection):
        if expected_matched == 0:
            try:
                async with connection.transaction():
                    total_offices = int(
                        await connection.fetchval(reused_hyperedge_office_count_sql(stage), list(approved_keys))
                    )
            except _TRANSIENT_REUSE_READ_ERRORS:
                return False
            return total_offices == expected_total
        cte = _hyperedge_candidate_offices_cte_sql(stage)
        insert_and_count_sql = (
            f"{cte}, "
            f"inserted AS (INSERT INTO {bindings_relation} "
            f"{_reused_bindings_projection_sql(predecessor.bindings_relation)} RETURNING 1) "
            "SELECT (SELECT count(*)::bigint FROM candidate_offices) AS total_offices, "
            "(SELECT count(*)::bigint FROM inserted) AS matched_offices"
        )
        try:
            async with connection.transaction():
                counts = await connection.fetchrow(insert_and_count_sql, list(approved_keys))
                if int(counts["total_offices"]) != expected_total or int(counts["matched_offices"]) != expected_matched:
                    raise _ReusedBindingCountMismatch
        except (_ReusedBindingCountMismatch, *_TRANSIENT_REUSE_READ_ERRORS):
            return False
    return True


async def _iter_copy_chunks(copy_chunks: list[bytes]):
    for chunk in copy_chunks:
        yield chunk


async def has_copied_reused_bindings_chunks(
    connection,
    mapping,
    copy_chunks: list[bytes],
    expected_matched: int,
    *,
    binding_columns: Sequence[str],
    drop_pk_fn,
) -> bool:
    """Copy raw PostgreSQL binary binding chunks into pg_temp bindings with savepoint rollback on mismatch."""
    try:
        if expected_matched == 0:
            return True
        bindings_relation = mapping.relation("bindings")
        try:
            async with connection.transaction():
                await drop_pk_fn(connection, bindings_relation)
                copied = await drain_operation(
                    connection.copy_to_table(
                        mapping.table_names["bindings"],
                        schema_name="pg_temp",
                        columns=binding_columns,
                        source=_iter_copy_chunks(copy_chunks),
                        format="binary",
                    ),
                    preserve_cancellation=True,
                )
                if int(copied.removeprefix("COPY ")) != expected_matched:
                    raise _ReusedBindingCountMismatch
        except _ReusedBindingCountMismatch:
            return False
        return True
    finally:
        copy_chunks.clear()


def delta_lookup_office_names(prepared_mappings, reused_counts_by_index: dict[int, tuple[int, int]]) -> list[str]:
    """Return office relation names requiring address lookup, anchored to index 0's companion lookup tables."""
    delta_office_names = [
        selected[0].table_names["offices"]
        for idx, selected in enumerate(prepared_mappings)
        if idx not in reused_counts_by_index
    ]
    if not delta_office_names:
        return []
    anchor_office = prepared_mappings[0][0].table_names["offices"]
    return delta_office_names if delta_office_names[0] == anchor_office else [anchor_office, *delta_office_names]

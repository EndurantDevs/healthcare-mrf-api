# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""In-place reuse verification for unchanged published FHIR catalog sources."""

from __future__ import annotations

import json
from collections.abc import Sequence
from contextlib import asynccontextmanager, suppress

from db.plan_release_storage import storage_identifier
from process.registry_fhir_catalog_observed_source import catalog_replacement_scope, catalog_replacement_scope_sql
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
from process.registry_fhir_catalog_store import TABLE_COLUMNS, replace_fhir_catalog_relationships
from process.registry_fhir_plan_tier_catalog import supports_plan_tiers

_BATCH_REL_CHUNK_SIZE = 250


@asynccontextmanager
async def _saved_work_mem(connection, value: str = "256MB"):
    """Temporarily raise work_mem for a single set-based join and restore cleanly on exit."""
    if not hasattr(connection, "fetchval") or (
        hasattr(connection, "is_in_transaction") and not connection.is_in_transaction()
    ):
        yield
        return
    prior = await connection.fetchval("SELECT current_setting('work_mem')")
    try:
        await connection.execute("SELECT set_config('work_mem', $1, true)", value)
        yield
    finally:
        if not hasattr(connection, "is_in_transaction") or connection.is_in_transaction():
            with suppress(Exception):
                await connection.execute("SELECT set_config('work_mem', $1, true)", prior)


def is_reusable_published_source(scope, descriptor, hygiene_kind, copy_target, generation: str) -> bool:
    """Return True when a published FHIR source qualifies for in-place copied-projection reuse."""
    return bool(
        scope
        and scope["generations"]
        and descriptor["profile"] == "published_normalized"
        and hygiene_kind is None
        and not supports_plan_tiers(descriptor)
        and generation in scope["generations"]
        and scope["previous_schema"] != copy_target.schema_name
    )


def observed_binding_selection_sql(namespace: str) -> str:
    """Return the exact binding_id subquery used to scope observed-source replacement."""
    # OFFSET 0 preserves a LATERAL lookup keyed by each (source_generation, source_key) pair
    # instead of allowing PostgreSQL to flatten into a full scan over registry_fhir_catalog_binding.
    return (
        "SELECT exact.binding_id "
        f"FROM {namespace}.registry_fhir_catalog_source s CROSS JOIN unnest($1::text[]) AS observed(source_key) "
        f"CROSS JOIN LATERAL (SELECT binding_id FROM {namespace}.registry_fhir_catalog_binding b "
        "WHERE (b.document_json->>'evidence_id') COLLATE \"C\"=s.source_generation||':Organization/'||observed.source_key "
        "AND b.document_json->>'source_key'=observed.source_key OFFSET 0) exact "
        f"WHERE s.descriptor_json->>'endpoint_id'=$2 AND {catalog_replacement_scope_sql('s.descriptor_json')}=$3"
    )


def _expected_page_networks(projection) -> list[dict]:
    return [
        {
            "network_id": network_entry[1],
            "display_name": network_entry[2],
            "aliases": json.loads(network_entry[3]),
            "archived": network_entry[4],
            "revision": network_entry[5],
            "benefit_codes": list(network_entry[6]) if network_entry[6] is not None else None,
            "search_name": network_entry[7],
        }
        for network_entry in projection.network_rows
    ]


def _expected_page_bindings(projection) -> list[dict]:
    return [
        {
            "binding_id": str(binding_entry[2]),
            "network_id": binding_entry[1],
            "source_id": binding_entry[3],
            "document_json": json.loads(binding_entry[4]),
        }
        for binding_entry in projection.binding_rows
    ]


async def has_matching_copied_page_projection(
    connection, namespace: str, descriptor: dict, projection, organization_ids: list[str], metadata_generation: str
) -> bool:
    """Verify candidate network and binding rows already match projection with no extra replacement-scope bindings."""
    expected_networks = _expected_page_networks(projection)
    expected_bindings = _expected_page_bindings(projection)
    selection = observed_binding_selection_sql(namespace)
    expected_binding_ids = [binding_entry[2] for binding_entry in projection.binding_rows]
    # Fuse network diff, binding diff, and extra-binding checks into one database round-trip.
    # Always emit both jsonb_to_recordset clauses so $5..$7 remain typed and bound even on empty lists.
    network_diff_sql = (
        "EXISTS ("
        "SELECT 1 FROM jsonb_to_recordset($5::jsonb) AS e("
        "network_id integer,display_name text,aliases jsonb,archived boolean,"
        "revision bigint,benefit_codes text[],search_name text) "
        f"LEFT JOIN {namespace}.registry_fhir_catalog_network n "
        "ON n.metadata_generation=$7 AND n.network_id=e.network_id "
        "WHERE n.network_id IS NULL OR "
        "(n.display_name,n.aliases,n.archived,n.revision,n.benefit_codes,n.search_name) "
        "IS DISTINCT FROM "
        "(e.display_name,e.aliases,e.archived,e.revision,e.benefit_codes,e.search_name))"
    )
    binding_diff_sql = (
        "EXISTS ("
        "SELECT 1 FROM jsonb_to_recordset($6::jsonb) AS e("
        "binding_id uuid,network_id integer,source_id text,document_json jsonb) "
        f"LEFT JOIN {namespace}.registry_fhir_catalog_binding b "
        "ON b.metadata_generation=$7 AND b.binding_id=e.binding_id "
        "WHERE b.binding_id IS NULL OR "
        "(b.network_id,b.source_id,b.document_json) "
        "IS DISTINCT FROM "
        "(e.network_id,e.source_id,e.document_json))"
    )
    extra_bindings_sql = f"EXISTS (SELECT 1 FROM ({selection}) matched WHERE matched.binding_id <> ALL($4::uuid[]))"
    return bool(
        await connection.fetchval(
            f"SELECT NOT ({network_diff_sql} OR {binding_diff_sql} OR {extra_bindings_sql})",
            organization_ids,
            descriptor["endpoint_id"],
            catalog_replacement_scope(descriptor),
            expected_binding_ids,
            json.dumps(expected_networks),
            json.dumps(expected_bindings),
            metadata_generation,
        )
    )


async def _has_matching_prior_bindings(connection, prior: str, candidate: str, generation: str, source_id: str) -> bool:
    """Return True when candidate bindings for this generation match prior binding_id -> network_id assignments."""

    def _bindings_sql(schema: str) -> str:
        return (
            f"SELECT binding_id,network_id FROM {schema}.registry_fhir_catalog_binding "
            "WHERE source_id=$2 AND document_json->'source_scope'->>'source_generation'=$1"
        )

    has_diff = await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM ({_bindings_sql(prior)}) p FULL JOIN ({_bindings_sql(candidate)}) c "
        "USING(binding_id) WHERE p.network_id IS DISTINCT FROM c.network_id)",
        generation,
        source_id,
    )
    return not has_diff


async def reusable_candidate_relationship_count(
    connection, copy_target, previous_schema: str, descriptor: dict, metadata_generation: str
) -> int | None:
    """Confirm already-copied candidate relationships match prior row-for-row without delete+re-insert churn."""
    generation = fhir_catalog_source_generation(descriptor)
    prior, candidate = storage_identifier(previous_schema), storage_identifier(copy_target.schema_name)
    if prior == candidate:
        return None
    if not await _has_matching_prior_bindings(
        connection, prior, candidate, generation, descriptor["coordinates"]["source_id"]
    ):
        return None
    non_key_cols = TABLE_COLUMNS["registry_fhir_catalog_relationship"][2:]
    all_cols = ",".join(("relationship_id", *non_key_cols))
    prior_tuple = ",".join(f"p.{col}" for col in non_key_cols)
    cand_tuple = ",".join(f"c.{col}" for col in non_key_cols)
    return await connection.fetchval(
        f"WITH prior_rels AS (SELECT {all_cols} FROM {prior}.registry_fhir_catalog_relationship WHERE source_generation=$1), "
        f"cand_rels AS (SELECT metadata_generation,{all_cols} FROM {candidate}.registry_fhir_catalog_relationship WHERE source_generation=$1) "
        "SELECT CASE WHEN EXISTS ("
        "SELECT 1 FROM prior_rels p FULL JOIN cand_rels c USING (relationship_id) "
        "WHERE p.relationship_id IS NULL OR c.relationship_id IS NULL "
        f"OR c.metadata_generation IS DISTINCT FROM $2 OR ({prior_tuple}) IS DISTINCT FROM ({cand_tuple})"
        ") THEN NULL ELSE (SELECT count(*)::bigint FROM cand_rels) END",
        generation,
        metadata_generation,
    )


async def _mismatched_prior_binding_generations(
    connection, prior: str, candidate: str, generations: list[str], source_ids: list[str]
) -> set[str]:
    """Return requested source_generations whose candidate bindings differ from prior for exact (gen, source_id)."""
    mismatched_rows = await connection.fetch(
        "WITH req AS MATERIALIZED ("
        "SELECT source_generation, source_id FROM unnest($1::text[], $2::text[]) AS t(source_generation, source_id)"
        "), p AS ("
        "SELECT r.source_generation, b.source_id, b.binding_id, b.network_id "
        f"FROM {prior}.registry_fhir_catalog_binding b "
        "JOIN req r ON b.source_id=r.source_id "
        "AND (b.document_json->'source_scope'->>'source_generation') COLLATE \"C\"=r.source_generation COLLATE \"C\""
        "), c AS ("
        "SELECT r.source_generation, b.source_id, b.binding_id, b.network_id "
        f"FROM {candidate}.registry_fhir_catalog_binding b "
        "JOIN req r ON b.source_id=r.source_id "
        "AND (b.document_json->'source_scope'->>'source_generation') COLLATE \"C\"=r.source_generation COLLATE \"C\""
        ") "
        "SELECT DISTINCT COALESCE(p.source_generation, c.source_generation) AS source_generation "
        "FROM p FULL JOIN c USING (source_generation, source_id, binding_id) "
        "WHERE p.binding_id IS NULL OR c.binding_id IS NULL OR p.network_id IS DISTINCT FROM c.network_id",
        generations,
        source_ids,
    )
    return {mismatched_row["source_generation"] for mismatched_row in mismatched_rows}


async def verify_reusable_candidate_relationships_batch(
    connection,
    copy_target,
    previous_schema: str,
    generation_source_pairs: Sequence[tuple[str, str]],
    metadata_generation: str,
) -> dict[str, int]:
    """Verify copied bindings and relationships across many reusable sources in set-based passes."""
    if not generation_source_pairs:
        return {}
    prior, candidate = storage_identifier(previous_schema), storage_identifier(copy_target.schema_name)
    if prior == candidate:
        return {}
    generations = [pair[0] for pair in generation_source_pairs]
    source_ids = [pair[1] for pair in generation_source_pairs]
    if len(set(generations)) != len(generations):
        raise ValueError("registry_fhir_catalog_reuse_duplicate_generation")
    mismatched_bindings = await _mismatched_prior_binding_generations(
        connection, prior, candidate, generations, source_ids
    )
    matched_generations = [gen for gen in generations if gen not in mismatched_bindings]
    if not matched_generations:
        return {}
    non_key_cols = tuple(
        col for col in TABLE_COLUMNS["registry_fhir_catalog_relationship"][2:] if col != "source_generation"
    )
    select_cols = ",".join(("source_generation", "relationship_id", *non_key_cols))
    prior_tuple = ",".join(f"p.{col}" for col in non_key_cols)
    cand_tuple = ",".join(f"c.{col}" for col in non_key_cols)
    query = (
        "WITH wanted(source_generation) AS (SELECT unnest($1::text[])), "
        f"prior_rels AS (SELECT {select_cols} FROM {prior}.registry_fhir_catalog_relationship "
        "WHERE source_generation=ANY($1::text[])), "
        f"cand_rels AS (SELECT metadata_generation,{select_cols} FROM {candidate}.registry_fhir_catalog_relationship "
        "WHERE source_generation=ANY($1::text[])), "
        "compared AS ("
        "SELECT COALESCE(p.source_generation, c.source_generation) AS source_generation, "
        "(p.relationship_id IS NULL OR c.relationship_id IS NULL "
        "OR c.metadata_generation IS DISTINCT FROM $2 "
        f"OR ({prior_tuple}) IS DISTINCT FROM ({cand_tuple})) AS mismatch, "
        "(c.relationship_id IS NOT NULL) AS in_cand "
        "FROM prior_rels p FULL JOIN cand_rels c USING (source_generation, relationship_id)"
        "), agg AS ("
        "SELECT source_generation, bool_or(mismatch) AS any_mismatch, "
        "count(*) FILTER (WHERE in_cand)::bigint AS cand_count "
        "FROM compared GROUP BY source_generation"
        ") "
        "SELECT w.source_generation, "
        "CASE WHEN COALESCE(a.any_mismatch, false) THEN NULL ELSE COALESCE(a.cand_count, 0)::bigint END AS rel_count "
        "FROM wanted w LEFT JOIN agg a USING (source_generation)"
    )
    verified_by_generation: dict[str, int] = {}
    async with _saved_work_mem(connection):
        for offset in range(0, len(matched_generations), _BATCH_REL_CHUNK_SIZE):
            chunk = matched_generations[offset : offset + _BATCH_REL_CHUNK_SIZE]
            for verified_row in await connection.fetch(query, chunk, metadata_generation):
                if verified_row["rel_count"] is not None:
                    verified_by_generation[verified_row["source_generation"]] = int(verified_row["rel_count"])
    return verified_by_generation


async def copy_matching_source_relationships(
    connection, copy_target, previous_schema, descriptor, snapshot, grant, loader_role
):
    """Restore derived edges that _replace_observed_bindings deleted during fresh network/alias resolution."""
    generation = fhir_catalog_source_generation(descriptor)
    prior, candidate = storage_identifier(previous_schema), storage_identifier(copy_target.schema_name)
    if prior == candidate:
        return None
    if not await _has_matching_prior_bindings(
        connection, prior, candidate, generation, descriptor["coordinates"]["source_id"]
    ):
        return None
    await replace_fhir_catalog_relationships(
        connection, copy_target, (generation,), loader_role=loader_role, control_schema=grant.control_schema
    )
    table = "registry_fhir_catalog_relationship"
    columns = ",".join(TABLE_COLUMNS[table][1:])
    insert_status = await connection.execute(
        f"INSERT INTO {candidate}.{table}(metadata_generation,{columns}) "
        f"SELECT $1,{columns} FROM {prior}.{table} WHERE source_generation=$2",
        snapshot["metadata_generation"],
        generation,
    )
    return int(insert_status.rsplit(" ", 1)[-1])

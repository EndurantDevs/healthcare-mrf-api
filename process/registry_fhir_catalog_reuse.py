# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""In-place reuse verification for unchanged published FHIR catalog sources."""

from __future__ import annotations

import json

from db.plan_release_storage import storage_identifier
from process.registry_fhir_catalog_observed_source import catalog_replacement_scope, catalog_replacement_scope_sql
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
from process.registry_fhir_catalog_store import TABLE_COLUMNS, replace_fhir_catalog_relationships
from process.registry_fhir_plan_tier_catalog import supports_plan_tiers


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


async def _has_copied_network_diff(connection, namespace: str, projection, metadata_generation: str) -> bool:
    """Return True when any projected network row is absent or differs in the candidate table."""
    expected_networks = [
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
    if not expected_networks:
        return False
    return bool(
        await connection.fetchval(
            "SELECT EXISTS ("
            "SELECT 1 FROM jsonb_to_recordset($1::jsonb) AS e("
            "network_id integer,display_name text,aliases jsonb,archived boolean,"
            "revision bigint,benefit_codes text[],search_name text) "
            f"LEFT JOIN {namespace}.registry_fhir_catalog_network n "
            "ON n.metadata_generation=$2 AND n.network_id=e.network_id "
            "WHERE n.network_id IS NULL OR "
            "(n.display_name,n.aliases,n.archived,n.revision,n.benefit_codes,n.search_name) "
            "IS DISTINCT FROM "
            "(e.display_name,e.aliases,e.archived,e.revision,e.benefit_codes,e.search_name))",
            json.dumps(expected_networks),
            metadata_generation,
        )
    )


async def _has_copied_binding_diff(connection, namespace: str, projection, metadata_generation: str) -> bool:
    """Return True when any projected binding row is absent or differs in the candidate table."""
    expected_bindings = [
        {
            "binding_id": str(binding_entry[2]),
            "network_id": binding_entry[1],
            "source_id": binding_entry[3],
            "document_json": json.loads(binding_entry[4]),
        }
        for binding_entry in projection.binding_rows
    ]
    if not expected_bindings:
        return False
    return bool(
        await connection.fetchval(
            "SELECT EXISTS ("
            "SELECT 1 FROM jsonb_to_recordset($1::jsonb) AS e("
            "binding_id uuid,network_id integer,source_id text,document_json jsonb) "
            f"LEFT JOIN {namespace}.registry_fhir_catalog_binding b "
            "ON b.metadata_generation=$2 AND b.binding_id=e.binding_id "
            "WHERE b.binding_id IS NULL OR "
            "(b.network_id,b.source_id,b.document_json) "
            "IS DISTINCT FROM "
            "(e.network_id,e.source_id,e.document_json))",
            json.dumps(expected_bindings),
            metadata_generation,
        )
    )


async def has_matching_copied_page_projection(
    connection, namespace: str, descriptor: dict, projection, organization_ids: list[str], metadata_generation: str
) -> bool:
    """Verify candidate network and binding rows already match projection with no extra replacement-scope bindings."""
    if await _has_copied_network_diff(connection, namespace, projection, metadata_generation):
        return False
    if await _has_copied_binding_diff(connection, namespace, projection, metadata_generation):
        return False
    selection = observed_binding_selection_sql(namespace)
    expected_binding_ids = [binding_entry[2] for binding_entry in projection.binding_rows]
    has_extra_bindings = await connection.fetchval(
        f"SELECT EXISTS (SELECT 1 FROM ({selection}) matched WHERE matched.binding_id <> ALL($4::uuid[]))",
        organization_ids,
        descriptor["endpoint_id"],
        catalog_replacement_scope(descriptor),
        expected_binding_ids,
    )
    return not has_extra_bindings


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

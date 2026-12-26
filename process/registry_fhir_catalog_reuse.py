# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""In-place reuse verification for unchanged published FHIR catalog sources."""

from __future__ import annotations

import json
from collections.abc import Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from uuid import uuid5

from db.plan_release_storage import storage_identifier
from process.registry_fhir_catalog_identity import _ALLOCATION_DOMAIN
from process.registry_fhir_catalog_observed_source import catalog_replacement_scope, catalog_replacement_scope_sql
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
from process.registry_fhir_catalog_store import TABLE_COLUMNS, replace_fhir_catalog_relationships
from process.registry_fhir_plan_tier_catalog import supports_plan_tiers

_BATCH_REL_CHUNK_SIZE = 250
_BATCH_ORG_CHUNK_SIZE = 250


@dataclass(frozen=True, slots=True)
class VerifiedReusableOrganizations:
    """Verified copied Organization projection summary for one reusable published source."""

    source_generation: str
    endpoint_id: str
    replacement_scope: str
    networks: int
    batches: int
    network_ids: frozenset[int]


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


def _valid_aliases_jsonb_sql(expr: str) -> str:
    """Return a SQL predicate verifying a JSONB aliases array has <=100 unique trimmed strings <=512 chars."""
    return (
        f"CASE WHEN jsonb_typeof({expr}) <> 'array' THEN false "
        f"WHEN jsonb_array_length({expr}) > 100 THEN false "
        f"ELSE (NOT EXISTS ("
        f"SELECT 1 FROM jsonb_array_elements({expr}) AS a(elem) "
        "WHERE jsonb_typeof(a.elem) <> 'string' "
        "OR btrim(a.elem #>> '{}') <> (a.elem #>> '{}') "
        "OR char_length(a.elem #>> '{}') NOT BETWEEN 1 AND 512"
        ") "
        f"AND (SELECT count(DISTINCT a.elem #>> '{{}}') FROM jsonb_array_elements({expr}) AS a(elem)) "
        f"= jsonb_array_length({expr})) END"
    )


def _valid_benefit_codes_jsonb_sql(record_expr: str) -> str:
    """Return a SQL predicate verifying optional benefit_codes match canonical medical/dental/vision order."""
    codes = f"{record_expr}->'benefit_codes'"
    return (
        f"CASE WHEN NOT ({record_expr} ? 'benefit_codes') OR {codes} = 'null'::jsonb THEN true "
        f"WHEN jsonb_typeof({codes}) <> 'array' THEN false "
        f"WHEN jsonb_array_length({codes}) NOT BETWEEN 1 AND 3 THEN false "
        f"ELSE (NOT EXISTS (SELECT 1 FROM jsonb_array_elements({codes}) AS b(elem) WHERE jsonb_typeof(b.elem) <> 'string') "
        f"AND ARRAY(SELECT t.elem FROM jsonb_array_elements_text({codes}) WITH ORDINALITY AS t(elem, ord) ORDER BY t.ord) "
        "= ARRAY(SELECT c.code FROM unnest(ARRAY['medical','dental','vision']) WITH ORDINALITY AS c(code, ord) "
        f"WHERE c.code = ANY(ARRAY(SELECT jsonb_array_elements_text({codes}))) ORDER BY c.ord)) END"
    )


_ORG_REUSE_SELECTION_CTES_SQL = """
WITH req AS MATERIALIZED (
  SELECT * FROM jsonb_to_recordset($1::jsonb) AS r(
    source_generation text, endpoint_id text, replacement_scope text, source_id text,
    dataset_schema text, dataset_id text, producer_id text, edition_id text,
    source_aliases text[], expected_accepted_at text
  )
),
legacy_blocked AS MATERIALIZED (
  SELECT DISTINCT r.source_generation FROM req r
  WHERE EXISTS (
    SELECT 1 FROM {control}.network_registry_alias la
    WHERE la.source_system = 'fhir' AND la.source_id = ANY(r.source_aliases) AND la.alias_type = 'legacy_fhir_uuid'
  )
),
edge_targets AS MATERIALIZED (
  SELECT DISTINCT o.source_generation, (o.document_json->>'network_resource_id') COLLATE "C" AS resource_id
  FROM {candidate}.registry_fhir_catalog_observation o
  JOIN req r ON r.source_generation = o.source_generation
  LEFT JOIN legacy_blocked lb ON lb.source_generation = r.source_generation
  WHERE lb.source_generation IS NULL AND o.observation_kind = 'edge' AND o.document_json->>'network_resource_id' IS NOT NULL
),
selected_orgs AS MATERIALIZED (
  SELECT r.source_generation, r.endpoint_id, r.replacement_scope, r.source_id, r.dataset_schema, r.dataset_id,
    r.producer_id, r.edition_id, r.source_aliases, r.expected_accepted_at, o.resource_id, o.ordinal, o.document_json
  FROM req r
  LEFT JOIN legacy_blocked lb ON lb.source_generation = r.source_generation
  JOIN {candidate}.registry_fhir_catalog_observation o
    ON o.source_generation = r.source_generation AND o.resource_type = 'Organization' AND o.observation_kind = 'organization'
  LEFT JOIN edge_targets et ON et.source_generation = o.source_generation AND et.resource_id = o.resource_id COLLATE "C"
  WHERE lb.source_generation IS NULL AND (o.document_json->'declared_network' = 'true'::jsonb OR et.resource_id IS NOT NULL)
),
org_bindings AS MATERIALIZED (
  SELECT so.*, cb.binding_id, cb.network_id, cb.source_id AS cand_source_id, cb.document_json AS cand_doc,
    count(cb.binding_id) OVER (PARTITION BY so.source_generation, so.resource_id) AS cand_match_count,
    EXISTS (
      SELECT 1 FROM {prior}.registry_fhir_catalog_observation po
      WHERE po.source_generation = so.source_generation AND po.resource_type = 'Organization'
        AND po.resource_id = so.resource_id AND po.observation_kind = 'organization'
        AND po.ordinal = 0 AND po.document_json = so.document_json
    ) AS prior_obs_matches,
    EXISTS (
      SELECT 1 FROM {prior}.registry_fhir_catalog_binding pb
      WHERE pb.binding_id = cb.binding_id AND pb.network_id = cb.network_id
        AND pb.source_id = so.source_id AND (pb.document_json - 'status') = (cb.document_json - 'status')
    ) AS prior_binding_matches
  FROM selected_orgs so
  LEFT JOIN {candidate}.registry_fhir_catalog_binding cb
    ON cb.metadata_generation = $2
   AND (cb.document_json->>'evidence_id') COLLATE "C" = so.source_generation || ':Organization/' || so.resource_id
),
scope_sources AS MATERIALIZED (
  SELECT s.source_generation AS scope_source_generation, s.descriptor_json->>'endpoint_id' AS endpoint_id,
    {replacement_scope_expr} AS replacement_scope
  FROM {candidate}.registry_fhir_catalog_source s
  WHERE EXISTS (
    SELECT 1 FROM req r
    WHERE r.endpoint_id = s.descriptor_json->>'endpoint_id' AND r.replacement_scope = {replacement_scope_expr}
  )
)"""

_ORG_REUSE_ORG_CHECKS_CTE_SQL = """,
org_checks AS MATERIALIZED (
  SELECT ob.source_generation, ob.resource_id, ob.network_id, ob.document_json,
    (
      ob.ordinal <> 0 OR ob.resource_id !~ '^[A-Za-z0-9.-]{{1,64}}$'
      OR (ob.document_json->>'resource_id') IS DISTINCT FROM ob.resource_id
      OR (ob.document_json->>'name' IS NOT NULL AND ob.document_json->>'name' = '')
      OR NOT ({valid_obs_aliases})
      OR ob.cand_match_count <> 1 OR ob.binding_id IS NULL OR ob.network_id IS NULL OR ob.network_id <= 0
      OR NOT ob.prior_obs_matches OR NOT ob.prior_binding_matches
      OR ob.cand_source_id IS DISTINCT FROM ob.source_id
      OR ob.cand_doc->>'status' IS DISTINCT FROM 'current'
      OR ob.cand_doc->>'namespace' IS DISTINCT FROM 'source_binding'
      OR ob.cand_doc->>'binding_id' IS DISTINCT FROM ob.binding_id::text
      OR ob.cand_doc->'revision' IS DISTINCT FROM '1'::jsonb
      OR ob.cand_doc->>'source_system' IS DISTINCT FROM 'fhir'
      OR ob.cand_doc->>'source_id' IS DISTINCT FROM ob.source_id
      OR ob.cand_doc->>'dataset_schema' IS DISTINCT FROM ob.dataset_schema
      OR ob.cand_doc->>'dataset_id' IS DISTINCT FROM ob.dataset_id
      OR ob.cand_doc->>'producer_id' IS DISTINCT FROM ob.producer_id
      OR ob.cand_doc->>'edition_id' IS DISTINCT FROM ob.edition_id
      OR ob.cand_doc->>'source_key' IS DISTINCT FROM ob.resource_id
      OR ob.cand_doc->'source_scope' IS DISTINCT FROM jsonb_build_object(
           'organization_id', ob.resource_id, 'source_generation', ob.source_generation
         )
      OR ob.cand_doc->>'evidence_sha256' IS DISTINCT FROM (ob.document_json->>'source_hash')
      OR ob.cand_doc->>'accepted_at' IS DISTINCT FROM ob.expected_accepted_at
      OR jsonb_typeof(ob.cand_doc->'metadata_sha256') <> 'string'
      OR NOT EXISTS (SELECT 1 FROM {control}.network_registry_identity ni WHERE ni.network_id = ob.network_id)
      OR EXISTS (
        SELECT 1 FROM unnest(ob.source_aliases) AS al(alias_id)
        LEFT JOIN {control}.network_registry_alias nra
          ON nra.source_system = 'fhir' AND nra.source_id = al.alias_id
         AND nra.alias_type = 'fhir_organization' AND nra.alias_value = ob.resource_id
         AND nra.scope_key = 'fhir-catalog/v1'
        WHERE nra.network_id IS DISTINCT FROM ob.network_id
      )
      OR EXISTS (
        SELECT 1 FROM {control}.registry_approved_record mfb
        WHERE mfb.approved_revision = $3 AND mfb.record_kind = 'network_binding'
          AND mfb.record_json->>'source_system' = 'fhir'
          AND mfb.record_json->>'source_id' = ANY(ob.source_aliases)
          AND mfb.record_json->>'source_key' = ob.resource_id
      )
      OR EXISTS (
        SELECT 1 FROM scope_sources ss
        CROSS JOIN LATERAL (
          SELECT eb.binding_id FROM {candidate}.registry_fhir_catalog_binding eb
          WHERE (eb.document_json->>'evidence_id') COLLATE "C" =
                ss.scope_source_generation || ':Organization/' || ob.resource_id
            AND eb.document_json->>'source_key' = ob.resource_id OFFSET 0
        ) extra
        WHERE ss.endpoint_id = ob.endpoint_id AND ss.replacement_scope = ob.replacement_scope
          AND extra.binding_id <> ob.binding_id
      )
    ) AS org_mismatch
  FROM org_bindings ob
)"""

_ORG_REUSE_NETWORK_CHECKS_CTE_SQL = """,
network_representatives AS MATERIALIZED (
  SELECT DISTINCT ON (oc.source_generation, oc.network_id)
    oc.source_generation, oc.network_id, oc.resource_id, oc.document_json
  FROM org_checks oc
  WHERE oc.network_id IS NOT NULL AND NOT oc.org_mismatch
  ORDER BY oc.source_generation, oc.network_id, (oc.document_json->>'name' IS NULL), oc.resource_id COLLATE "C"
),
network_checks AS MATERIALIZED (
  SELECT nr.source_generation,
    bool_or(
      cn.network_id IS NULL
      OR CASE
        WHEN appr.record_key IS NOT NULL THEN
          CASE WHEN NOT ({appr_valid}) THEN true ELSE
            (cn.display_name, cn.aliases, cn.archived, cn.revision, cn.benefit_codes, cn.search_name) IS DISTINCT FROM (
              appr.record_json->>'display_name',
              coalesce(appr.record_json->'aliases', '[]'::jsonb),
              (appr.record_json->>'archived')::boolean,
              (appr.record_json->>'revision')::bigint,
              CASE
                WHEN appr.record_json ? 'benefit_codes' AND jsonb_typeof(appr.record_json->'benefit_codes') = 'array'
                THEN ARRAY(SELECT t.elem FROM jsonb_array_elements_text(appr.record_json->'benefit_codes') WITH ORDINALITY AS t(elem, ord) ORDER BY t.ord)
                ELSE NULL::text[]
              END,
              lower(
                (appr.record_json->>'display_name') || coalesce(
                  (SELECT string_agg(E'\\n' || t.elem, '' ORDER BY t.ord)
                   FROM jsonb_array_elements_text(coalesce(appr.record_json->'aliases', '[]'::jsonb)) WITH ORDINALITY AS t(elem, ord)),
                  ''
                )
              )
            )
          END
        WHEN NOT ({valid_obs_aliases}) THEN true
        ELSE
          (cn.display_name, cn.aliases, cn.archived, cn.revision, cn.benefit_codes, cn.search_name) IS DISTINCT FROM (
            coalesce(nr.document_json->>'name', 'Organization/' || nr.resource_id),
            coalesce(nr.document_json->'aliases', '[]'::jsonb),
            false, 1::bigint, NULL::text[],
            lower(
              coalesce(nr.document_json->>'name', 'Organization/' || nr.resource_id) || coalesce(
                (SELECT string_agg(E'\\n' || t.elem, '' ORDER BY t.ord)
                 FROM jsonb_array_elements_text(coalesce(nr.document_json->'aliases', '[]'::jsonb)) WITH ORDINALITY AS t(elem, ord)),
                ''
              )
            )
          )
      END
    ) AS net_mismatch
  FROM network_representatives nr
  LEFT JOIN {candidate}.registry_fhir_catalog_network cn ON cn.metadata_generation = $2 AND cn.network_id = nr.network_id
  LEFT JOIN {control}.registry_approved_record appr
    ON appr.approved_revision = $3 AND appr.record_kind = 'network' AND appr.record_key = nr.network_id::text
  GROUP BY nr.source_generation
)"""


def _org_reuse_selection_ctes(prior: str, candidate: str, control: str) -> str:
    """Return CTEs selecting automatic network organizations and matching prior/candidate bindings."""
    replacement_scope_expr = catalog_replacement_scope_sql("s.descriptor_json")
    return _ORG_REUSE_SELECTION_CTES_SQL.format(
        prior=prior, candidate=candidate, control=control, replacement_scope_expr=replacement_scope_expr
    )


def _org_reuse_org_checks_cte(candidate: str, control: str) -> str:
    """Return the org_checks CTE validating bindings, aliases, manual rules, and replacement scope."""
    valid_obs_aliases = _valid_aliases_jsonb_sql("coalesce(ob.document_json->'aliases', '[]'::jsonb)")
    return _ORG_REUSE_ORG_CHECKS_CTE_SQL.format(
        candidate=candidate, control=control, valid_obs_aliases=valid_obs_aliases
    )


def _org_reuse_network_checks_cte(candidate: str, control: str) -> str:
    """Return network_representatives and network_checks CTEs with guarded canonical JSONB parity."""
    valid_appr_aliases = _valid_aliases_jsonb_sql("coalesce(appr.record_json->'aliases', '[]'::jsonb)")
    valid_appr_benefits = _valid_benefit_codes_jsonb_sql("appr.record_json")
    valid_obs_aliases = _valid_aliases_jsonb_sql("coalesce(nr.document_json->'aliases', '[]'::jsonb)")
    appr_valid = (
        "appr.record_json->'network_id' = to_jsonb(nr.network_id) "
        "AND jsonb_typeof(appr.record_json->'display_name') = 'string' "
        "AND btrim(appr.record_json->>'display_name') = (appr.record_json->>'display_name') "
        "AND char_length(appr.record_json->>'display_name') BETWEEN 1 AND 512 "
        f"AND ({valid_appr_aliases}) "
        "AND jsonb_typeof(appr.record_json->'archived') = 'boolean' "
        "AND jsonb_typeof(appr.record_json->'revision') = 'number' "
        "AND CASE WHEN pg_input_is_valid(appr.record_json->>'revision', 'bigint') "
        "THEN (appr.record_json->>'revision')::bigint >= 1 ELSE false END "
        f"AND ({valid_appr_benefits})"
    )
    return _ORG_REUSE_NETWORK_CHECKS_CTE_SQL.format(
        candidate=candidate, control=control, appr_valid=appr_valid, valid_obs_aliases=valid_obs_aliases
    )


def _batch_reusable_organizations_sql(prior: str, candidate: str, control: str) -> str:
    """Assemble the full set-based SQL query verifying reusable copied Organization projections."""
    return (
        _org_reuse_selection_ctes(prior, candidate, control)
        + _org_reuse_org_checks_cte(candidate, control)
        + _org_reuse_network_checks_cte(candidate, control)
        + f""",
source_agg AS (
  SELECT oc.source_generation, count(*)::integer AS org_count,
    count(DISTINCT oc.resource_id)::integer AS distinct_org_count,
    bool_or(oc.org_mismatch) AS any_org_mismatch,
    coalesce(array_agg(DISTINCT oc.network_id) FILTER (WHERE oc.network_id IS NOT NULL), ARRAY[]::integer[]) AS network_ids,
    coalesce(
      jsonb_agg(jsonb_build_array(oc.resource_id, oc.network_id)) FILTER (WHERE oc.network_id IS NOT NULL),
      '[]'::jsonb
    ) AS org_network_pairs
  FROM org_checks oc GROUP BY oc.source_generation
)
SELECT r.source_generation, r.endpoint_id, r.replacement_scope,
  coalesce(sa.org_count, 0)::integer AS org_count,
  coalesce(sa.network_ids, ARRAY[]::integer[]) AS network_ids,
  coalesce(sa.org_network_pairs, '[]'::jsonb)::text AS org_network_pairs
FROM req r
LEFT JOIN legacy_blocked lb USING (source_generation)
LEFT JOIN source_agg sa USING (source_generation)
LEFT JOIN network_checks nc USING (source_generation)
WHERE lb.source_generation IS NULL
  AND NOT coalesce(sa.any_org_mismatch, false)
  AND NOT coalesce(nc.net_mismatch, false)
  AND coalesce(sa.org_count, 0) = coalesce(sa.distinct_org_count, 0)
  AND coalesce(sa.org_count, 0) <= 1000
  AND EXISTS (SELECT 1 FROM {candidate}.registry_fhir_catalog_source cs WHERE cs.source_generation = r.source_generation)
"""
    )


async def _allocation_key_conflict_generations(connection, control: str, verified_rows: Sequence) -> set[str]:
    """Return any verified source_generations whose deterministic allocation_key maps to a conflicting network_id."""
    generations: list[str] = []
    allocation_keys: list = []
    network_ids: list[int] = []
    for verified_row in verified_rows:
        endpoint_id = verified_row["endpoint_id"]
        generation = verified_row["source_generation"]
        for resource_id, network_id in json.loads(verified_row["org_network_pairs"]):
            allocation_key = uuid5(_ALLOCATION_DOMAIN, json.dumps([endpoint_id, resource_id], separators=(",", ":")))
            generations.append(generation)
            allocation_keys.append(allocation_key)
            network_ids.append(int(network_id))
    if not generations:
        return set()
    conflicts = await connection.fetch(
        "SELECT DISTINCT r.source_generation "
        "FROM unnest($1::text[], $2::uuid[], $3::integer[]) AS r(source_generation, allocation_key, network_id) "
        f"JOIN {control}.network_registry_identity ni ON ni.allocation_key = r.allocation_key "
        "WHERE ni.network_id IS DISTINCT FROM r.network_id",
        generations,
        allocation_keys,
        network_ids,
    )
    return {conflict["source_generation"] for conflict in conflicts}


async def verify_reusable_candidate_organizations_batch(
    connection,
    copy_target,
    previous_schema: str,
    requests: Sequence[dict],
    *,
    metadata_generation: str,
    approved_revision: int,
    control_schema: str,
) -> dict[str, VerifiedReusableOrganizations]:
    """Verify copied automatic Organization networks, bindings, and enduring aliases in set-based SQL."""
    if not requests:
        return {}
    prior, candidate = storage_identifier(previous_schema), storage_identifier(copy_target.schema_name)
    if prior == candidate:
        return {}
    control = storage_identifier(control_schema)
    generations = [request["source_generation"] for request in requests]
    if len(set(generations)) != len(generations):
        raise ValueError("registry_fhir_catalog_reuse_duplicate_generation")
    query = _batch_reusable_organizations_sql(prior, candidate, control)
    verified_by_generation: dict[str, VerifiedReusableOrganizations] = {}
    async with _saved_work_mem(connection):
        for offset in range(0, len(requests), _BATCH_ORG_CHUNK_SIZE):
            chunk_requests = list(requests[offset : offset + _BATCH_ORG_CHUNK_SIZE])
            verified_rows = await connection.fetch(
                query, json.dumps(chunk_requests), metadata_generation, approved_revision
            )
            if not verified_rows:
                continue
            conflicted = await _allocation_key_conflict_generations(connection, control, verified_rows)
            for verified_row in verified_rows:
                generation = verified_row["source_generation"]
                if generation in conflicted:
                    continue
                org_count = int(verified_row["org_count"])
                verified_by_generation[generation] = VerifiedReusableOrganizations(
                    source_generation=generation,
                    endpoint_id=verified_row["endpoint_id"],
                    replacement_scope=verified_row["replacement_scope"],
                    networks=org_count,
                    batches=1 if org_count > 0 else 0,
                    network_ids=frozenset(int(net_id) for net_id in verified_row["network_ids"]),
                )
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

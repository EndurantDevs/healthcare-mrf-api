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
from process.network_membership_candidate_lifecycle import _control_namespace
from process.network_membership_copy import MAX_INPUT_BYTES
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


_APPROVED_REVISION_FINGERPRINT_SQL = """
    WITH selected AS MATERIALIZED (
      SELECT record_kind, record_key, record_revision, custom_revision, record_json
      FROM ONLY {control}.registry_approved_record WHERE approved_revision = $1
    ), fingerprints AS MATERIALIZED (
      SELECT record_kind, record_key,
        octet_length(jsonb_build_array(record_kind, record_key, record_revision,
          custom_revision, record_json)::text) AS document_bytes,
        CASE WHEN octet_length(jsonb_build_array(record_kind, record_key, record_revision,
          custom_revision, record_json)::text) <= $2 THEN
          encode(sha256(convert_to(jsonb_build_array(record_kind, record_key, record_revision,
            custom_revision, record_json)::text, 'UTF8')), 'hex') END AS fingerprint
      FROM selected
    ), bounds AS (
      SELECT coalesce(max(document_bytes), 0) <= $2 AND count(*) * 64 +
        octet_length(jsonb_build_array($3::text, $1::bigint, '')::text) <= $2 AS is_bounded
      FROM fingerprints
    ), bounded AS (
      SELECT fingerprints.* FROM fingerprints, bounds WHERE bounds.is_bounded
    )
    SELECT bounds.is_bounded,
      encode(sha256(convert_to(jsonb_build_array(
        $3::text, $1::bigint,
        coalesce((SELECT string_agg(fingerprint, '' ORDER BY record_kind COLLATE "C", record_key COLLATE "C") FROM bounded), '')
      )::text, 'UTF8')), 'hex') AS generation_id
    FROM bounds
"""


_EFFECTIVE_CATALOG_SIGNATURE_SQL = """
    WITH src_inputs AS MATERIALIZED (
      SELECT slot, source_system, source_id, dataset_schema, dataset_id, producer_id, edition_id, source_generation
      FROM unnest($2::integer[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[])
        AS s(slot, source_system, source_id, dataset_schema, dataset_id, producer_id, edition_id, source_generation)
    ), catalog_bindings AS MATERIALIZED (
      SELECT src.slot, b.binding_id, b.network_id, b.document_json,
        (b.document_json ? 'source_id') AS has_document_source_id,
        n.network_id IS NOT NULL AS has_catalog_network,
        n.archived AS catalog_network_archived,
        s.descriptor_json IS NOT NULL AS has_binding_source,
        coalesce(s.descriptor_json->'source_aliases', jsonb_build_array(s.descriptor_json->'coordinates'->'source_id')) AS source_aliases
      FROM src_inputs src
      JOIN ONLY {catalog}.registry_fhir_catalog_binding b
        ON b.metadata_generation = $10
       AND b.source_id = src.source_id
       AND (NOT (b.document_json ? 'source_id') OR b.document_json->>'source_id' = src.source_id)
       AND b.document_json->>'source_system' = src.source_system
       AND b.document_json->>'dataset_schema' = src.dataset_schema
       AND b.document_json->>'dataset_id' = src.dataset_id
       AND b.document_json->>'producer_id' = src.producer_id
       AND b.document_json->>'edition_id' = src.edition_id
      LEFT JOIN ONLY {catalog}.registry_fhir_catalog_network n
        ON n.metadata_generation = b.metadata_generation AND n.network_id = b.network_id
      LEFT JOIN ONLY {catalog}.registry_fhir_catalog_source s
        ON s.source_generation = b.document_json->'source_scope'->>'source_generation'
    ), manual_matches AS (
      {manual_matches}
    ), manual_bindings AS MATERIALIZED (
      SELECT manual_matches.*, max(custom_revision) OVER(PARTITION BY slot, binding_id) AS latest FROM manual_matches
    ), overrides AS MATERIALIZED (
      SELECT slot, binding_id, min(manual_id::integer) AS network_id,
        bool_or(manual_archived::boolean) AS archived,
        count(DISTINCT (manual_id, manual_archived)) > 1 AS conflicting
      FROM manual_bindings WHERE custom_revision = latest GROUP BY slot, binding_id
    ), effective_bindings AS MATERIALIZED (
      SELECT c.slot, c.document_json->>'source_key' AS source_key,
        c.document_json->'source_scope' AS source_scope,
        c.has_document_source_id, c.has_catalog_network, c.has_binding_source, c.catalog_network_archived,
        coalesce(o.network_id, c.network_id) AS effective_network_id,
        coalesce(o.archived, false) AS excluded, coalesce(o.conflicting, false) AS conflicting,
        o.binding_id IS NOT NULL AS overridden, n.record_key AS manual_network_key,
        n.record_json->>'archived' AS network_archived
      FROM catalog_bindings c LEFT JOIN overrides o USING(slot, binding_id)
      LEFT JOIN ONLY {control}.registry_approved_record n
        ON n.approved_revision = $1 AND n.record_kind = 'network'
       AND n.record_key = coalesce(o.network_id, c.network_id)::text
    ), approved_network_bindings AS MATERIALIZED (
      SELECT slot, source_key, source_scope, effective_network_id AS network_id
      FROM effective_bindings
      WHERE has_document_source_id AND has_catalog_network AND has_binding_source
        AND NOT excluded AND NOT coalesce(network_archived::boolean, catalog_network_archived) AND NOT conflicting
    ), slot_invalid AS (
      SELECT slot FROM effective_bindings
      WHERE NOT has_document_source_id OR NOT has_catalog_network OR NOT has_binding_source OR conflicting
         OR (overridden AND NOT excluded AND manual_network_key IS NULL)
      UNION
      SELECT slot FROM approved_network_bindings GROUP BY slot, source_key HAVING count(*) > 1
    ), slot_digests AS (
      SELECT slot,
        encode(sha256(convert_to(
          coalesce(jsonb_agg(
            jsonb_build_array(source_key, source_scope, network_id)
            ORDER BY source_key COLLATE "C", source_scope::text COLLATE "C", network_id
          )::text, '[]'), 'UTF8')), 'hex') AS digest
      FROM approved_network_bindings GROUP BY slot
    ), src_docs AS (
      SELECT source_generation,
        encode(sha256(convert_to(descriptor_json::text, 'UTF8')), 'hex') AS descriptor_sha
      FROM ONLY {catalog}.registry_fhir_catalog_source
      WHERE source_generation = ANY($9::text[]) AND profile = 'published_normalized'
    )
    SELECT src.slot, sd.descriptor_sha,
      coalesce(d.digest, 'empty') AS effective_digest,
      (inv.slot IS NOT NULL) AS is_invalid
    FROM src_inputs src
    JOIN src_docs sd ON sd.source_generation = src.source_generation
    LEFT JOIN slot_digests d ON d.slot = src.slot
    LEFT JOIN slot_invalid inv ON inv.slot = src.slot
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
    prev_approved_revision: int
    prev_approved_generation_sha256: str
    has_approval_change: bool = False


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
    *,
    allow_approval_change: bool = False,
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
        prev_approved_rev = derivation["approved_revision"]
        prev_approved_gen = derivation["approved_generation_sha256"]
        has_same_rev_gen_mismatch = (
            prev_approved_rev == approved.approved_revision and prev_approved_gen != approved.generation_id
        )
        has_approval_change = prev_approved_rev != approved.approved_revision
        if (
            derivation["capture_sha256"] != recipe.source_pin.generation_id
            or contribution["catalog_generation"] != recipe.source_pin.catalog_generation
            or current_catalog_generation != contribution["catalog_generation"]
            or derivation["office_policy"] != POLICY
            or derivation["canonicalizer_version"] != CANONICALIZER_VERSION
            or derivation["address_source"] != expected_address
            or type(prev_approved_rev) is not int
            or prev_approved_rev < 0
            or type(prev_approved_gen) is not str
            or has_same_rev_gen_mismatch
            or (has_approval_change and (not allow_approval_change or approval.catalog_bindings is None))
        ):
            continue
        candidates.append(
            _ReuseCandidate(
                recipe_index=idx,
                sql_parameters=tuple(recipe.binding_coordinates.sql_parameters),
                catalog_generation=current_catalog_generation,
                matched_offices=int(derivation["matched_offices"]),
                missing_offices=int(derivation["missing_offices"]),
                prev_approved_revision=prev_approved_rev,
                prev_approved_generation_sha256=prev_approved_gen,
                has_approval_change=has_approval_change,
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


async def _effective_catalog_slot_signatures(
    connection,
    control_namespace: str,
    catalog_schema: str,
    metadata_generation: str,
    approved_revision: int,
    candidates: Sequence[_ReuseCandidate],
) -> dict[int, tuple[str, str, bool]]:
    """Compute per-slot descriptor and effective approved binding digests including manual overrides."""
    from process.registry_imported_catalog_bindings import _batch_manual_matches

    column_lists = tuple([] for _ in range(8))
    for candidate in candidates:
        param_fields = (candidate.recipe_index, *candidate.sql_parameters, candidate.catalog_generation)
        for column_list, param_field in zip(column_lists, param_fields, strict=True):
            column_list.append(param_field)
    query = _EFFECTIVE_CATALOG_SIGNATURE_SQL.format(
        catalog=catalog_schema,
        control=control_namespace,
        manual_matches=_batch_manual_matches(control_namespace, fhir_only=True),
    )
    signature_rows = await connection.fetch(query, approved_revision, *column_lists, metadata_generation)
    return {
        int(entry["slot"]): (str(entry["descriptor_sha"]), str(entry["effective_digest"]), bool(entry["is_invalid"]))
        for entry in signature_rows
    }


async def _resolve_effective_catalog_schemas(
    connection, control_namespace: str, prev_metadata_generation: str, curr_catalog_bindings
) -> tuple[str, str] | None:
    """Resolve readable predecessor and current catalog schemas and verify registry_approved_record access."""
    prev_schema = await _readable_catalog_schema(connection, control_namespace, prev_metadata_generation)
    curr_schema = (
        prev_schema
        if prev_metadata_generation == curr_catalog_bindings.metadata_generation
        and curr_catalog_bindings.prepared_inventory_token is None
        else await _readable_catalog_schema(
            connection,
            control_namespace,
            curr_catalog_bindings.metadata_generation,
            prepared_token=curr_catalog_bindings.prepared_inventory_token,
        )
    )
    if prev_schema is None or curr_schema is None:
        return None
    has_approved_table = bool(
        await connection.fetchval(
            "SELECT to_regclass($1::text) IS NOT NULL "
            "AND COALESCE(has_table_privilege(to_regclass($1::text), 'SELECT'), false)",
            f"{control_namespace}.registry_approved_record",
        )
    )
    return (prev_schema, curr_schema) if has_approved_table else None


async def _has_matching_approved_revision_fingerprint(
    connection, control_namespace: str, approved_revision: int, expected_generation_sha256: str
) -> bool:
    """Confirm registry_approved_record at approved_revision reproduces expected_generation_sha256."""
    fingerprint_row = await connection.fetchrow(
        _APPROVED_REVISION_FINGERPRINT_SQL.format(control=control_namespace),
        approved_revision,
        MAX_INPUT_BYTES,
        control_namespace[1:-1],
    )
    return (
        fingerprint_row is not None
        and fingerprint_row["is_bounded"] is True
        and fingerprint_row["generation_id"] == expected_generation_sha256
    )


async def _matching_effective_catalog_slots(
    connection,
    control_schema: str | None,
    prev_metadata_generation: str,
    curr_catalog_bindings,
    approved,
    candidates: Sequence[_ReuseCandidate],
) -> set[int]:
    """Return candidate slots whose source descriptor and effective approved bindings match across approval bumps."""
    if not candidates:
        return set()
    control_namespace = _control_namespace(control_schema)
    schemas = await _resolve_effective_catalog_schemas(
        connection, control_namespace, prev_metadata_generation, curr_catalog_bindings
    )
    if schemas is None:
        return set()
    prev_schema, curr_schema = schemas
    curr_signatures = await _effective_catalog_slot_signatures(
        connection,
        control_namespace,
        curr_schema,
        curr_catalog_bindings.metadata_generation,
        approved.approved_revision,
        candidates,
    )
    by_prev_scope: dict[tuple[int, str], list[_ReuseCandidate]] = {}
    for candidate in candidates:
        scope_key = (candidate.prev_approved_revision, candidate.prev_approved_generation_sha256)
        by_prev_scope.setdefault(scope_key, []).append(candidate)
    matched_slots: set[int] = set()
    for (prev_rev, prev_gen_sha), group_candidates in by_prev_scope.items():
        if not await _has_matching_approved_revision_fingerprint(connection, control_namespace, prev_rev, prev_gen_sha):
            continue
        prev_signatures = await _effective_catalog_slot_signatures(
            connection, control_namespace, prev_schema, prev_metadata_generation, prev_rev, group_candidates
        )
        for candidate in group_candidates:
            prev_sig = prev_signatures.get(candidate.recipe_index)
            curr_sig = curr_signatures.get(candidate.recipe_index)
            if (
                prev_sig is not None
                and curr_sig is not None
                and not prev_sig[2]
                and not curr_sig[2]
                and prev_sig[:2] == curr_sig[:2]
            ):
                matched_slots.add(candidate.recipe_index)
    return matched_slots


async def _allowed_catalog_slots(
    connection, source_manifest, read_context, control_schema, approved, candidates: Sequence[_ReuseCandidate]
) -> set[int]:
    """Confirm which candidate recipes have identical effective catalog bindings to source_manifest."""
    catalog_bindings = getattr(getattr(read_context, "source_witness_runtime", None), "catalog_bindings", None)
    prev_catalog_gen = source_manifest.source_generations.get("fhir_catalog")
    if any(candidate.has_approval_change for candidate in candidates):
        if catalog_bindings is None or not isinstance(prev_catalog_gen, str):
            return set()
        return await _matching_effective_catalog_slots(
            connection, control_schema, prev_catalog_gen, catalog_bindings, approved, candidates
        )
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
    catalog_bindings = getattr(getattr(read_context, "source_witness_runtime", None), "catalog_bindings", None)
    allow_approval_change = catalog_bindings is not None and isinstance(
        source_manifest.source_generations.get("fhir_catalog"), str
    )
    try:
        async with connection.transaction():
            loaded = await _load_predecessor_inventory_entries(connection, source_manifest, control_schema)
            if loaded is None:
                return None
            bindings_table, entries = loaded
            address_source, _roles = read_context.verified_office_inputs
            inventory_by_recipe = _index_predecessor_inventory(entries)
            candidates = _candidate_reusable_recipes(
                recipes,
                inputs,
                inventory_by_recipe,
                approved,
                address_source,
                allow_approval_change=allow_approval_change,
            )
            if not candidates:
                return None
            allowed_slots = await _allowed_catalog_slots(
                connection, source_manifest, read_context, control_schema, approved, candidates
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

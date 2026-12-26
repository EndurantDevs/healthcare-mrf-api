# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Incremental predecessor carry-forward planner for network_provider_only_evidence."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Sequence
from dataclasses import dataclass

import asyncpg

from db.plan_release_storage import storage_identifier
from process.network_address_projection import _identifier
from process.network_approved_membership_source import (
    ApprovedMembershipSourceError,
    pin_approved_membership_source,
    pin_retained_approved_membership_source,
)
from process.network_factored_membership import FACTORED_RETENTION_REVISION
from process.network_fhir_typed_contract import PLAN_TIER_CONTRACT
from process.network_fhir_typed_predecessor_carry import (
    _is_clean_predecessor_report,
    _parse_validation_report,
)
from process.network_fhir_typed_predecessor_offices import _FATAL_POSTGRES_ERRORS
from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
from process.network_membership_candidate_lifecycle import MembershipCandidateError, _control_namespace
from process.network_phase_transactions import optional_build_settings_scope
from process.network_serving_read import PinnedNetworkServingManifest, resolve_network_serving_manifest
from process.registry_fhir_serving_preservation import (
    FHIRServingPreservationError,
    verify_fhir_serving_preservation,
)
from process.registry_imported_catalog_bindings import (
    _BATCH_BINDINGS,
    _batch_manual_matches,
    _catalog_snapshot,
    _compatible_catalog_descriptor,
    batch_native_binding_sql,
)
from process.registry_native_network_catalog import validate_native_catalog_descriptor
from process.registry_native_provider_source import (
    PinnedNativeProviderMembershipSource,
    _build_batch_binding_arguments,
    native_provider_source_data,
)
from process.registry_source_contribution_artifacts import _artifact_copy_target, _published_artifact_candidates
from process.registry_source_inventory_contract import SourceInventoryAccumulator
from process.registry_source_inventory_reference import INVENTORY_DIGEST_KEY
from process.registry_source_inventory_store import INVENTORY_TABLE, load_source_inventory
from process.registry_source_recipe_store import (
    RECIPE_DIGEST_KEY,
    canonical_registry_source_recipes,
    decode_registry_source_recipes,
)
from process.registry_source_retention import RegistrySourceRetentionError, verify_registry_source_retention

logger = logging.getLogger(__name__)

_PO_TABLE_NAME = "network_provider_only_evidence"
_CATALOG_GENERATION_KEY = "fhir_catalog"
_CATALOG_SCHEMA_PATTERN = re.compile(r"^fhir_catalog_[0-9a-f]{32}$")
_EXPECTED_PO_COLUMNS = (
    ("network_id", "integer", True, None),
    ("provider_system", "text", True, "C"),
    ("provider_id", "text", True, "C"),
    ("evidence_id", "text", True, "C"),
)
_EXPECTED_PO_PK_COLUMNS = ["network_id", "provider_system", "provider_id", "evidence_id"]
_CARRY_FALLBACK_ERRORS = (
    asyncpg.PostgresError,
    ApprovedMembershipSourceError,
    MembershipCandidateError,
    ValueError,
    TypeError,
    KeyError,
    json.JSONDecodeError,
)


@dataclass(frozen=True, slots=True)
class ProviderOnlyPredecessorCarryPlan:
    """Verified network_id-closure carry partition over an unmodified serving predecessor."""

    predecessor_generation: int
    predecessor_candidate_id: str
    predecessor_schema: str
    predecessor_inventory_root: object
    unchanged_recipe_shas: frozenset[str]
    dirty_network_ids: frozenset[int]
    excluded_clean_network_ids: frozenset[int]
    fhir_bound_networks_by_sha: dict[str, frozenset[int]]
    skipped_clean_fhir_shas: frozenset[str]
    dirty_native_source_rows: int
    total_native_source_rows: int

    def should_skip_fhir_po(self, recipe_sha: str) -> bool:
        """Return True when this unchanged FHIR recipe has zero bindings in dirty_network_ids."""
        return recipe_sha in self.skipped_clean_fhir_shas

    def dirty_filter_for_fhir(self, recipe_sha: str) -> tuple[int, ...] | None:
        """Return sorted dirty network_ids to filter an unchanged overlapping FHIR recipe, else None."""
        if recipe_sha not in self.unchanged_recipe_shas or recipe_sha in self.skipped_clean_fhir_shas:
            return None
        bound_network_ids = self.fhir_bound_networks_by_sha.get(recipe_sha)
        if not bound_network_ids:
            return None
        overlap_ids = sorted(bound_network_ids & self.dirty_network_ids)
        return tuple(overlap_ids) if overlap_ids else None


def recipe_sha256(recipe) -> str:
    """Compute canonical single-recipe SHA-256 identity."""
    return hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest()


def has_known_zero_provider_only(recipe) -> bool:
    """Return True when frozen capture metadata statically proves zero provider-only rows."""
    pin = recipe.source_pin
    if type(pin) is PinnedNativeProviderMembershipSource:
        return pin.capture["rows"] == 0
    if type(pin) is PinnedTypedFHIRMembershipSource:
        capture = pin.capture
        graph = capture.get("graph") if isinstance(capture, dict) else None
        content = capture.get("content") if isinstance(capture, dict) else None
        if not isinstance(graph, dict) or graph.get("contract") == PLAN_TIER_CONTRACT:
            return False
        po_section = content.get("provider_only_roles") if isinstance(content, dict) else None
        return isinstance(po_section, dict) and type(po_section.get("rows")) is int and po_section["rows"] == 0
    return False


def _is_clean_po_predecessor_candidate(source_manifest: PinnedNetworkServingManifest, candidate) -> bool:
    """Verify predecessor had zero retention edits, serving preservation, or network PO preservation."""
    try:
        retention = verify_registry_source_retention(candidate)
    except RegistrySourceRetentionError:
        return False
    if (
        retention is None
        or retention.get("revision") != FACTORED_RETENTION_REVISION
        or retention.get("suppressed_source_rows") != 0
        or retention.get("add_rows") != 0
        or retention.get("remove_rows") != 0
        or retention.get("effective_rows") != retention.get("source_rows")
    ):
        return False
    try:
        serving_preservation = verify_fhir_serving_preservation(candidate)
    except FHIRServingPreservationError:
        return False
    if serving_preservation is not None and (
        serving_preservation.get("carried_rows") != 0 or serving_preservation.get("binding_rows") != 0
    ):
        return False
    report = _parse_validation_report(candidate)
    if report is None or not _is_clean_predecessor_report(source_manifest, report):
        return False
    if (
        "registry_network_preservation" in source_manifest.source_generations
        or "registry_network_preservation" in report
    ):
        preservation = report.get("registry_network_preservation")
        if (
            not isinstance(preservation, dict)
            or preservation.get("removed_provider_only_rows") != 0
            or preservation.get("carried_provider_only_rows") != 0
        ):
            return False
    return True


async def _has_valid_po_columns_and_pk(connection, po_rel: str) -> bool:
    """Verify exact 4-column types, C collations, and immediate PK on predecessor provider-only table."""
    column_entries = await connection.fetch(
        """SELECT a.attname::text AS name,
             format_type(a.atttypid, a.atttypmod) AS col_type,
             a.attnotnull AS not_null,
             coll.collname::text AS collation_name
           FROM pg_catalog.pg_attribute a
           LEFT JOIN pg_catalog.pg_collation coll ON coll.oid = a.attcollation AND a.attcollation <> 0
           WHERE a.attrelid = to_regclass($1::text)
             AND a.attnum > 0
             AND NOT a.attisdropped
           ORDER BY a.attnum""",
        po_rel,
    )
    column_specs = tuple(
        (entry["name"], entry["col_type"], bool(entry["not_null"]), entry["collation_name"]) for entry in column_entries
    )
    if column_specs != _EXPECTED_PO_COLUMNS:
        return False
    return bool(
        await connection.fetchval(
            """SELECT EXISTS(
              SELECT 1
              FROM pg_catalog.pg_constraint con
              JOIN pg_catalog.pg_index idx ON idx.indexrelid = con.conindid
              WHERE con.conrelid = to_regclass($1::text)
                AND con.contype = 'p'
                AND con.convalidated
                AND NOT con.condeferrable
                AND idx.indisvalid
                AND idx.indisready
                AND idx.indislive
                AND idx.indimmediate
                AND (
                  SELECT array_agg(att.attname::text ORDER BY k.ord)
                  FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
                  JOIN pg_catalog.pg_attribute att
                    ON att.attrelid = con.conrelid AND att.attnum = k.attnum AND NOT att.attisdropped
                ) = $2::text[]
            )""",
            po_rel,
            _EXPECTED_PO_PK_COLUMNS,
        )
    )


async def _has_valid_predecessor_po_schema(connection, schema_name: str) -> bool:
    """Lock predecessor inventory and PO tables in ACCESS SHARE and verify plain layout, types, and PK."""
    pred_ns = _identifier(schema_name)
    inv_rel = f"{pred_ns}.{INVENTORY_TABLE}"
    po_rel = f"{pred_ns}.{_PO_TABLE_NAME}"
    for rel in (inv_rel, po_rel):
        is_plain = bool(
            await connection.fetchval(
                """SELECT EXISTS(
                  SELECT 1 FROM pg_catalog.pg_class c
                  WHERE c.oid = to_regclass($1::text)
                    AND c.relkind = 'r'
                    AND NOT c.relhassubclass
                    AND NOT c.relispartition
                    AND COALESCE(has_table_privilege(c.oid, 'SELECT'), false)
                )""",
                rel,
            )
        )
        if not is_plain:
            return False
    await connection.execute(f"LOCK TABLE ONLY {inv_rel}, ONLY {po_rel} IN ACCESS SHARE MODE")
    return await _has_valid_po_columns_and_pk(connection, po_rel)


async def _load_predecessor_catalog_schema(
    connection, control_schema: str, metadata_generation: str, approved_revision: int
) -> str | None:
    """Resolve and validate the published catalog snapshot schema for the predecessor generation."""
    control = storage_identifier(control_schema)
    snapshot_record = await connection.fetchrow(
        f"SELECT schema_name, metadata_approved_revision FROM ONLY {control}.registry_fhir_catalog_snapshot "
        "WHERE metadata_generation = $1 AND published_at IS NOT NULL",
        metadata_generation,
    )
    if (
        snapshot_record is None
        or type(snapshot_record["schema_name"]) is not str
        or _CATALOG_SCHEMA_PATTERN.fullmatch(snapshot_record["schema_name"]) is None
        or type(snapshot_record["metadata_approved_revision"]) is not int
        or not 0 <= snapshot_record["metadata_approved_revision"] <= approved_revision
    ):
        return None
    return snapshot_record["schema_name"]


def _decode_predecessor_inventory_recipes(entries, expected_root) -> dict[str, object] | None:
    """Fold the complete predecessor inventory and decode all typed FHIR and native provider recipes."""
    accumulator = SourceInventoryAccumulator()
    recipes_by_sha: dict[str, object] = {}
    for entry in entries:
        accumulator.accept(entry)
        try:
            decoded_recipes = decode_registry_source_recipes("[" + entry.recipe_json + "]")
            if len(decoded_recipes) != 1:
                return None
            recipe = decoded_recipes[0]
        except ValueError, TypeError, KeyError, json.JSONDecodeError:
            return None
        if type(recipe.source_pin) not in (PinnedTypedFHIRMembershipSource, PinnedNativeProviderMembershipSource):
            return None
        sha = recipe_sha256(recipe)
        if sha in recipes_by_sha:
            return None
        recipes_by_sha[sha] = recipe
    if accumulator.finish() != expected_root:
        return None
    return recipes_by_sha


async def _resolve_native_effective_bindings(
    connection,
    control: str,
    catalog: str,
    metadata_generation: str,
    approved_revision: int,
    native_recipes: Sequence,
) -> dict[str, tuple[str, frozenset[tuple[str, int]]]] | None:
    """Resolve effective (generation_id, (source_key, network_id) set) for native recipes."""
    if not native_recipes:
        return {}
    generations = list({recipe.source_pin.catalog_generation for recipe in native_recipes})
    stored_entries = await connection.fetch(
        f"SELECT source_generation, descriptor_json::text AS encoded "
        f"FROM ONLY {catalog}.registry_fhir_catalog_source WHERE source_generation = ANY($1::text[])",
        generations,
    )
    encoded_by_gen = {entry["source_generation"]: entry["encoded"] for entry in stored_entries}
    descriptors = []
    for recipe in native_recipes:
        pin = recipe.source_pin
        encoded = encoded_by_gen.get(pin.catalog_generation)
        if encoded is None:
            return None
        descriptor = validate_native_catalog_descriptor(json.loads(encoded))
        expected_coords_by_field = dict(
            zip(pin.coordinates.__dataclass_fields__, pin.coordinates.sql_parameters, strict=True)
        )
        if (
            descriptor["coordinates"] != expected_coords_by_field
            or native_provider_source_data(descriptor) != pin.capture["source_data"]
        ):
            return None
        descriptors.append(descriptor)
    arguments = _build_batch_binding_arguments(native_recipes, descriptors)
    query = batch_native_binding_sql(control, catalog, metadata_generation)
    async with optional_build_settings_scope(connection):
        summary = await connection.fetchrow(query, approved_revision, *arguments)
    if summary is None or summary["invalid"] is not False:
        return None
    bindings_by_slot: dict[int, set[tuple[str, int]]] = {slot: set() for slot in range(len(native_recipes))}
    for slot, source_key, network_id in json.loads(summary["selected_json"]):
        bindings_by_slot[int(slot)].add((str(source_key), int(network_id)))
    return {
        recipe_sha256(recipe): (recipe.source_pin.generation_id, frozenset(bindings_by_slot[slot]))
        for slot, recipe in enumerate(native_recipes)
    }


async def _build_fhir_binding_arguments(
    connection, catalog: str, fhir_recipes: Sequence
) -> tuple[tuple[list, ...], dict[int, str]] | None:
    """Resolve compatible catalog descriptors and pack batch binding SQL arguments for FHIR PO recipes."""
    coord_json_list = [json.dumps(recipe.source_pin.catalog_descriptor["coordinates"]) for recipe in fhir_recipes]
    stored_entries = await connection.fetch(
        "SELECT (w.ordinal - 1)::integer AS slot, s.source_generation, "
        "CASE WHEN octet_length(s.descriptor_json::text) <= 8388608 THEN s.descriptor_json::text END AS descriptor "
        "FROM unnest($1::jsonb[]) WITH ORDINALITY w(coordinates, ordinal) "
        f"JOIN ONLY {catalog}.registry_fhir_catalog_source s ON s.profile = 'published_normalized' "
        "AND s.descriptor_json->'coordinates' = w.coordinates",
        coord_json_list,
    )
    slot_candidates: list[list] = [[] for _ in fhir_recipes]
    for source_entry in stored_entries:
        slot_candidates[int(source_entry["slot"])].append(source_entry)
    arguments = tuple([] for _ in range(8))
    generations_by_slot: dict[int, str] = {}
    from process.registry_fhir_catalog_sources import fhir_catalog_source_generation

    for slot, (recipe, stored_candidates) in enumerate(zip(fhir_recipes, slot_candidates, strict=True)):
        compatible = _compatible_catalog_descriptor(recipe.source_pin.catalog_descriptor, stored_candidates)
        generation = fhir_catalog_source_generation(compatible)
        if not any(entry["source_generation"] == generation for entry in stored_candidates):
            return None
        generations_by_slot[slot] = generation
        for column, field_value in zip(
            arguments, (slot, *recipe.binding_coordinates.sql_parameters, generation), strict=True
        ):
            column.append(field_value)
    return arguments, generations_by_slot


async def _resolve_fhir_effective_bindings(
    connection,
    control: str,
    catalog: str,
    metadata_generation: str,
    approved_revision: int,
    fhir_recipes: Sequence,
) -> dict[str, tuple[str, frozenset[tuple[str, int]]]] | None:
    """Resolve effective (catalog_generation, (source_key, network_id) set) for PO-bearing typed FHIR recipes."""
    if not fhir_recipes:
        return {}
    packed = await _build_fhir_binding_arguments(connection, catalog, fhir_recipes)
    if packed is None:
        return None
    arguments, generations_by_slot = packed
    sql = (
        _BATCH_BINDINGS.format(
            control=control,
            catalog=catalog,
            metadata_generation=metadata_generation,
            manual_matches=_batch_manual_matches(control, fhir_only=True),
            effective_document="",
            approved_document="",
        )
        + " SELECT (SELECT invalid FROM binding_check) AS invalid, "
        "coalesce((SELECT jsonb_agg(DISTINCT jsonb_build_array(a.slot, a.source_key, a.network_id)) "
        "FROM approved_network_bindings a "
        "JOIN src_inputs src ON src.slot = a.slot AND a.source_scope->>'source_generation' = src.source_generation "
        "WHERE NOT (SELECT invalid FROM binding_check)), '[]'::jsonb)::text "
        "AS selected_json"
    )
    async with optional_build_settings_scope(connection):
        summary = await connection.fetchrow(sql, approved_revision, *arguments)
    if summary is None or summary["invalid"] is not False:
        return None
    bindings_by_slot: dict[int, set[tuple[str, int]]] = {slot: set() for slot in range(len(fhir_recipes))}
    for slot, source_key, network_id in json.loads(summary["selected_json"]):
        bindings_by_slot[int(slot)].add((str(source_key), int(network_id)))
    return {
        recipe_sha256(recipe): (generations_by_slot[slot], frozenset(bindings_by_slot[slot]))
        for slot, recipe in enumerate(fhir_recipes)
    }


def _compute_dirty_network_closure(
    pred_by_sha: dict[str, object],
    curr_by_sha: dict[str, object],
    pred_bindings_by_sha: dict[str, tuple[str, frozenset[tuple[str, int]]]],
    curr_bindings_by_sha: dict[str, tuple[str, frozenset[tuple[str, int]]]],
) -> tuple[frozenset[str], frozenset[int]]:
    """Partition unchanged PO recipes and compute the full dirty network_id closure."""
    unchanged_shas: set[str] = set()
    dirty_network_ids: set[int] = set()
    empty_sig: tuple[str, frozenset[tuple[str, int]]] = ("", frozenset())
    for sha in pred_by_sha.keys() & curr_by_sha.keys():
        if has_known_zero_provider_only(curr_by_sha[sha]):
            unchanged_shas.add(sha)
            continue
        pred_sig = pred_bindings_by_sha.get(sha, empty_sig)
        curr_sig = curr_bindings_by_sha.get(sha, empty_sig)
        if pred_sig == curr_sig:
            unchanged_shas.add(sha)
        else:
            dirty_network_ids.update(net_id for _, net_id in pred_sig[1])
            dirty_network_ids.update(net_id for _, net_id in curr_sig[1])
    for sha in pred_by_sha.keys() - unchanged_shas:
        if not has_known_zero_provider_only(pred_by_sha[sha]):
            dirty_network_ids.update(net_id for _, net_id in pred_bindings_by_sha.get(sha, empty_sig)[1])
    for sha in curr_by_sha.keys() - unchanged_shas:
        if not has_known_zero_provider_only(curr_by_sha[sha]):
            dirty_network_ids.update(net_id for _, net_id in curr_bindings_by_sha.get(sha, empty_sig)[1])
    return frozenset(unchanged_shas), frozenset(dirty_network_ids)


async def _resolve_family_bindings(
    connection,
    control: str,
    catalog_scope: tuple[str, str, int],
    recipes: Sequence,
    *,
    include_zero_native: bool,
) -> dict[str, tuple[str, frozenset[tuple[str, int]]]] | None:
    """Resolve native and PO-bearing FHIR effective bindings for a recipe sequence against one catalog scope."""
    catalog, metadata_generation, approved_revision = catalog_scope
    native_recipes = [
        recipe
        for recipe in recipes
        if type(recipe.source_pin) is PinnedNativeProviderMembershipSource
        and (include_zero_native or not has_known_zero_provider_only(recipe))
    ]
    fhir_po_recipes = [
        recipe
        for recipe in recipes
        if type(recipe.source_pin) is PinnedTypedFHIRMembershipSource and not has_known_zero_provider_only(recipe)
    ]
    native_by_sha = await _resolve_native_effective_bindings(
        connection, control, catalog, metadata_generation, approved_revision, native_recipes
    )
    if native_by_sha is None:
        return None
    fhir_by_sha = await _resolve_fhir_effective_bindings(
        connection, control, catalog, metadata_generation, approved_revision, fhir_po_recipes
    )
    if fhir_by_sha is None:
        return None
    return {**native_by_sha, **fhir_by_sha}


async def _resolve_bindings_for_carry(
    connection,
    control: str,
    pred_scope: tuple[str, str, int],
    curr_scope: tuple[str, str, int],
    pred_by_sha: dict[str, object],
    curr_by_sha: dict[str, object],
) -> (
    tuple[
        dict[str, tuple[str, frozenset[tuple[str, int]]]],
        dict[str, tuple[str, frozenset[tuple[str, int]]]],
    ]
    | None
):
    """Resolve current and predecessor effective bindings, reusing identical catalog/revision pairs."""
    curr_bindings_by_sha = await _resolve_family_bindings(
        connection, control, curr_scope, list(curr_by_sha.values()), include_zero_native=True
    )
    if curr_bindings_by_sha is None:
        return None
    if pred_scope == curr_scope:
        removed_recipes = [pred_by_sha[sha] for sha in (pred_by_sha.keys() - curr_by_sha.keys())]
        removed_bindings_by_sha = await _resolve_family_bindings(
            connection, control, pred_scope, removed_recipes, include_zero_native=False
        )
        if removed_bindings_by_sha is None:
            return None
        shared_bindings_by_sha = {
            sha: curr_bindings_by_sha[sha]
            for sha in (pred_by_sha.keys() & curr_by_sha.keys())
            if sha in curr_bindings_by_sha
        }
        return {**shared_bindings_by_sha, **removed_bindings_by_sha}, curr_bindings_by_sha
    pred_bindings_by_sha = await _resolve_family_bindings(
        connection, control, pred_scope, list(pred_by_sha.values()), include_zero_native=False
    )
    if pred_bindings_by_sha is None:
        return None
    return pred_bindings_by_sha, curr_bindings_by_sha


def _build_po_carry_plan(
    source_manifest: PinnedNetworkServingManifest,
    inventory_root,
    pred_by_sha: dict[str, object],
    curr_by_sha: dict[str, object],
    pred_bindings_by_sha: dict[str, tuple[str, frozenset[tuple[str, int]]]],
    curr_bindings_by_sha: dict[str, tuple[str, frozenset[tuple[str, int]]]],
) -> ProviderOnlyPredecessorCarryPlan | None:
    """Build the verified carry plan if dirty native volume stays within the 50% profitability bound."""
    unchanged_shas, dirty_network_ids = _compute_dirty_network_closure(
        pred_by_sha, curr_by_sha, pred_bindings_by_sha, curr_bindings_by_sha
    )
    total_native_rows = 0
    dirty_native_rows = 0
    fhir_bound_by_sha: dict[str, frozenset[int]] = {}
    skipped_clean_fhir_shas: set[str] = set()
    empty_sig: tuple[str, frozenset[tuple[str, int]]] = ("", frozenset())
    for sha, recipe in curr_by_sha.items():
        pin = recipe.source_pin
        if type(pin) is PinnedNativeProviderMembershipSource:
            row_count = int(pin.capture["rows"])
            total_native_rows += row_count
            bound_network_ids = {net_id for _, net_id in curr_bindings_by_sha.get(sha, empty_sig)[1]}
            if bound_network_ids & dirty_network_ids:
                dirty_native_rows += row_count
        elif type(pin) is PinnedTypedFHIRMembershipSource and not has_known_zero_provider_only(recipe):
            bound_network_ids = frozenset(net_id for _, net_id in curr_bindings_by_sha.get(sha, empty_sig)[1])
            fhir_bound_by_sha[sha] = bound_network_ids
            if sha in unchanged_shas and bound_network_ids.isdisjoint(dirty_network_ids):
                skipped_clean_fhir_shas.add(sha)
    if total_native_rows == 0 or dirty_native_rows * 2 > total_native_rows:
        return None
    return ProviderOnlyPredecessorCarryPlan(
        predecessor_generation=source_manifest.generation_id,
        predecessor_candidate_id=source_manifest.candidate_id,
        predecessor_schema=source_manifest.schema_name,
        predecessor_inventory_root=inventory_root,
        unchanged_recipe_shas=unchanged_shas,
        dirty_network_ids=dirty_network_ids,
        excluded_clean_network_ids=dirty_network_ids,
        fhir_bound_networks_by_sha=fhir_bound_by_sha,
        skipped_clean_fhir_shas=frozenset(skipped_clean_fhir_shas),
        dirty_native_source_rows=dirty_native_rows,
        total_native_source_rows=total_native_rows,
    )


async def _has_valid_carry_revisions(connection, source_manifest, approved, resolved_control: str) -> bool:
    """Pin current and predecessor approved revisions fail-closed before reading override records."""
    current_approved = await pin_approved_membership_source(
        connection, approved_revision=approved.approved_revision, control_schema=resolved_control
    )
    if current_approved != approved:
        return False
    pred_rev = source_manifest.approved_custom_revision
    expected_custom_gen = source_manifest.source_generations.get("custom_membership")
    if pred_rev != approved.approved_revision or expected_custom_gen is not None:
        pred_approved = await pin_retained_approved_membership_source(
            connection, approved_revision=pred_rev, control_schema=resolved_control
        )
        if expected_custom_gen is not None and pred_approved.generation_id != expected_custom_gen:
            return False
    return True


async def _load_predecessor_carry_inputs(connection, source_manifest, approved, curr_scope, resolved_control: str):
    """Validate predecessor manifest, candidate, tables, catalogs, and inventory inside one savepoint."""
    current = await resolve_network_serving_manifest(
        connection, generation_id=source_manifest.generation_id, control_schema=resolved_control
    )
    required_keys = (INVENTORY_DIGEST_KEY, RECIPE_DIGEST_KEY, _CATALOG_GENERATION_KEY)
    if current != source_manifest or any(key not in source_manifest.source_generations for key in required_keys):
        return None
    if not await _has_valid_carry_revisions(connection, source_manifest, approved, resolved_control):
        return None
    candidates_by_id = await _published_artifact_candidates(
        connection, resolved_control, {source_manifest.candidate_id}
    )
    candidate = candidates_by_id.get(source_manifest.candidate_id)
    if (
        candidate is None
        or candidate["schema_name"] != source_manifest.schema_name
        or candidate["approved_custom_revision"] != source_manifest.approved_custom_revision
        or not _is_clean_po_predecessor_candidate(source_manifest, candidate)
    ):
        return None
    if not await _has_valid_predecessor_po_schema(connection, source_manifest.schema_name):
        return None
    pred_cat_gen = source_manifest.source_generations[_CATALOG_GENERATION_KEY]
    pred_cat_schema = await _load_predecessor_catalog_schema(
        connection, resolved_control, pred_cat_gen, source_manifest.approved_custom_revision
    )
    if pred_cat_schema is None:
        return None
    control = storage_identifier(resolved_control)
    curr_snap = await _catalog_snapshot(connection, curr_scope, approved, control)
    inventory_ref, entries = await load_source_inventory(
        connection, _artifact_copy_target(candidate), candidate, control_schema=resolved_control
    )
    pred_by_sha = _decode_predecessor_inventory_recipes(entries, inventory_ref.root)
    if pred_by_sha is None:
        return None
    pred_tuple = (storage_identifier(pred_cat_schema), pred_cat_gen, source_manifest.approved_custom_revision)
    curr_tuple = (
        storage_identifier(curr_snap["schema_name"]),
        curr_scope.metadata_generation,
        approved.approved_revision,
    )
    return control, pred_tuple, curr_tuple, inventory_ref.root, pred_by_sha


def _index_carry_recipes(recipes: Sequence) -> dict[str, object] | None:
    """Index typed FHIR and native provider recipes by canonical SHA-256, failing closed on unsupported kinds."""
    recipes_by_sha: dict[str, object] = {}
    for recipe in recipes:
        if type(recipe.source_pin) not in (PinnedTypedFHIRMembershipSource, PinnedNativeProviderMembershipSource):
            return None
        sha = recipe_sha256(recipe)
        if sha in recipes_by_sha:
            return None
        recipes_by_sha[sha] = recipe
    return recipes_by_sha


async def resolve_provider_only_predecessor_carry(
    connection,
    recipes: Sequence,
    approved,
    read_context,
    control_schema: str | None,
    *,
    verify_source: bool = False,
) -> ProviderOnlyPredecessorCarryPlan | None:
    """Resolve fail-closed network_id-closure carry eligibility for network_provider_only_evidence."""
    if verify_source or not isinstance(connection, asyncpg.Connection) or not recipes:
        return None
    if not getattr(read_context, "independent_storage", False):
        return None
    runtime = getattr(read_context, "source_witness_runtime", None)
    curr_scope = None if runtime is None else getattr(runtime, "catalog_bindings", None)
    source_manifest = getattr(read_context, "source_manifest", None)
    if curr_scope is None or type(source_manifest) is not PinnedNetworkServingManifest:
        return None
    curr_by_sha = _index_carry_recipes(recipes)
    if curr_by_sha is None:
        return None
    try:
        resolved_control = _control_namespace(control_schema)[1:-1]
        async with connection.transaction():
            loaded = await _load_predecessor_carry_inputs(
                connection, source_manifest, approved, curr_scope, resolved_control
            )
            if loaded is None:
                return None
            control, pred_tuple, curr_tuple, inventory_root, pred_by_sha = loaded
            resolved = await _resolve_bindings_for_carry(
                connection, control, pred_tuple, curr_tuple, pred_by_sha, curr_by_sha
            )
            if resolved is None:
                return None
            pred_bindings_by_sha, curr_bindings_by_sha = resolved
    except _FATAL_POSTGRES_ERRORS:
        raise
    except _CARRY_FALLBACK_ERRORS as error:
        logger.info("provider_only_predecessor_carry_unavailable reason=%s", type(error).__name__)
        return None
    plan = _build_po_carry_plan(
        source_manifest, inventory_root, pred_by_sha, curr_by_sha, pred_bindings_by_sha, curr_bindings_by_sha
    )
    if plan is not None:
        logger.info(
            "provider_only_predecessor_carry_ready pred_gen=%d dirty_networks=%d dirty_native_rows=%d/%d skipped_fhir=%d",
            plan.predecessor_generation,
            len(plan.dirty_network_ids),
            plan.dirty_native_source_rows,
            plan.total_native_source_rows,
            len(plan.skipped_clean_fhir_shas),
        )
    return plan


async def is_predecessor_po_verified_before_copy(
    connection,
    carry_plan: ProviderOnlyPredecessorCarryPlan,
    control_schema: str | None,
    *,
    copy_target=None,
) -> bool:
    """Acquire ACCESS SHARE and re-verify published predecessor schema, PK, and inventory root before COPY."""
    if not isinstance(connection, asyncpg.Connection):
        return False
    try:
        resolved_control = _control_namespace(control_schema)[1:-1]
        async with connection.transaction():
            current = await resolve_network_serving_manifest(
                connection, generation_id=carry_plan.predecessor_generation, control_schema=resolved_control
            )
            if (
                current is None
                or current.candidate_id != carry_plan.predecessor_candidate_id
                or current.schema_name != carry_plan.predecessor_schema
            ):
                return False
            candidates_by_id = await _published_artifact_candidates(
                connection, resolved_control, {carry_plan.predecessor_candidate_id}
            )
            candidate = candidates_by_id.get(carry_plan.predecessor_candidate_id)
            if candidate is None or candidate["schema_name"] != carry_plan.predecessor_schema:
                return False
            if copy_target is not None and any(
                str(candidate[field]) != getattr(copy_target, field)
                for field in ("dataset_id", "schema_id", "producer_id")
            ):
                return False
            if not await _has_valid_predecessor_po_schema(connection, carry_plan.predecessor_schema):
                return False
            inventory_ref, entries = await load_source_inventory(
                connection, _artifact_copy_target(candidate), candidate, control_schema=resolved_control
            )
            accumulator = SourceInventoryAccumulator()
            for entry in entries:
                accumulator.accept(entry)
            if accumulator.finish() != carry_plan.predecessor_inventory_root:
                return False
    except _FATAL_POSTGRES_ERRORS:
        raise
    except _CARRY_FALLBACK_ERRORS as error:
        logger.warning("provider_only_predecessor_reverify_failed reason=%s", type(error).__name__)
        return False
    return True

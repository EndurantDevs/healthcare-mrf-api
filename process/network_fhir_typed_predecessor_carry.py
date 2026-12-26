# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Whole-source_id predecessor carry-forward for unchanged factored memberships and office bindings."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from uuid import uuid4

import asyncpg

from process.network_address_projection import _identifier
from process.network_binding_scratch_parallel import (
    PrebuiltBindingScratch,
    acquire_empty_binding_scratch,
    create_binding_scratch_table,
)
from process.network_factored_membership import (
    FACTORED_MEMBERSHIP_TABLE,
    FACTORED_RETENTION_REVISION,
    FACTORED_SET_DICT_TABLE,
    _inserted_row_count,
)
from process.network_fhir_source_witness_contract import digest, source_origin
from process.network_fhir_typed_capture import TypedGraphAnchor, require_frozen_typed_capture, validate_typed_capture
from process.network_fhir_typed_contract import CANONICALIZER_VERSION, PLAN_TIER_CONTRACT, POLICY
from process.network_fhir_typed_mapping import (
    _MAPPING_DDL,
    BINDING_COLUMNS,
    TypedGraphMapping,
    _approved_graph_keys,
    _has_known_empty_provider_only_roles,
    _map_provider_rows,
    _prepare_mapping_bindings,
    _PreparedBindingRows,
    require_catalog_graph_scope,
    typed_graph_bindings,
)
from process.network_fhir_typed_office_lookup import copy_from_query_to_consumer, office_lookup_names
from process.network_fhir_typed_predecessor_offices import (
    _FATAL_POSTGRES_ERRORS,
    _TRANSIENT_REUSE_READ_ERRORS,
    PredecessorOfficeReuse,
    _normalized_recipe_json,
)
from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
from process.network_phase_transactions import fetch_parallel_val, is_phase_pinned, optional_build_settings_scope
from process.network_serving_read import PinnedNetworkServingManifest, resolve_network_serving_manifest
from process.registry_fhir_serving_preservation import (
    FHIRServingPreservationError,
    verify_fhir_serving_preservation,
)
from process.registry_native_provider_source import PinnedNativeProviderMembershipSource
from process.registry_network_import_progress import log_substep_elapsed, network_source_mapped
from process.registry_source_contribution_artifacts import _artifact_copy_target, _published_artifact_candidates
from process.registry_source_inventory_contract import SourceInventoryAccumulator
from process.registry_source_inventory_store import INVENTORY_TABLE, load_source_inventory
from process.registry_source_recipe_store import (
    RECIPE_DIGEST_KEY,
    canonical_registry_source_recipes,
    decode_registry_source_recipes,
)
from process.registry_source_retention import RegistrySourceRetentionError, verify_registry_source_retention
from process.registry_typed_source_metadata import validate_typed_contribution, validate_typed_derivation
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)

_MAX_SEEDED_SET_ID = 4_194_304
_MIN_SEEDED_SET_DENSITY_CAP = 262_144
_SEEDED_SET_DENSITY_MULTIPLIER = 4
_BINDING_TABLE_NAME = "provider_location_binding"
_REQUIRED_PREDECESSOR_TABLES = (
    FACTORED_MEMBERSHIP_TABLE,
    FACTORED_SET_DICT_TABLE,
    _BINDING_TABLE_NAME,
    INVENTORY_TABLE,
)
_REQUIRED_PREDECESSOR_PKS = (
    (FACTORED_MEMBERSHIP_TABLE, ["provider_system", "provider_id", "location_id", "network_set_id"]),
    (FACTORED_SET_DICT_TABLE, ["network_set_id"]),
    (_BINDING_TABLE_NAME, ["provider_system", "provider_id", "location_id"]),
)
_PAIR_COUNTER_KEYS = (
    "mapped_pair_rows",
    "mapped_reference_rows",
    "unapproved_pair_rows",
    "unapproved_reference_rows",
    "unmatched_office_pair_rows",
    "unmatched_office_reference_rows",
)


class _CarryFallback(Exception):
    """Internal sentinel rolling back a predecessor carry-forward savepoint on any verification mismatch."""


@dataclass(frozen=True, slots=True)
class _PredecessorRecipeRecord:
    recipe: object
    recipe_json: str
    source_id: str
    contribution: dict
    derivation: dict


@dataclass(frozen=True, slots=True)
class PredecessorFactoredCarryPlan:
    """Verified whole-source_id carry-forward partition derived from an unmodified factored predecessor."""

    predecessor_schema: str
    carried_by_index: dict[int, tuple[dict, dict]]
    carried_source_ids: frozenset[str]
    excluded_pred_records: tuple[_PredecessorRecipeRecord, ...]
    expected_carried_rows: int
    expected_binding_lower: int
    expected_binding_upper: int
    predecessor_generation: int = 0
    predecessor_candidate_id: str = ""


@dataclass(frozen=True, slots=True)
class CarriedFactoredContext:
    """Target relations, approval metadata, and interner class for executing carry-forward."""

    inputs: Sequence
    approved: object
    address_source: object
    control_schema: object
    membership_schema: str
    membership_target: str
    interner_cls: object


@dataclass(frozen=True, slots=True)
class CarriedFactoredResult:
    """Verified carry-forward mappings, seeded interner, and carried binding target."""

    carried_mappings_by_index: dict[int, TypedGraphMapping]
    carried_source_ids: frozenset[str]
    interner: object
    binding_scratch: PrebuiltBindingScratch | None
    carried_bindings_relation: str | None


def _parse_validation_report(candidate) -> dict | None:
    raw_report = candidate.get("validation_json") if isinstance(candidate, dict) else candidate["validation_json"]
    try:
        report = json.loads(raw_report) if isinstance(raw_report, str) else raw_report
    except ValueError, TypeError:
        return None
    return report if isinstance(report, dict) else None


def _is_clean_predecessor_report(source_manifest: PinnedNetworkServingManifest, report: dict) -> bool:
    if report.get("valid") is not True or report.get("orphan_bindings") != 0:
        return False
    if (
        "custom_membership" in source_manifest.source_generations
        or source_manifest.approved_custom_revision > 0
        or "compact_custom_offices" in report
    ):
        custom_offices = report.get("compact_custom_offices")
        if not isinstance(custom_offices, dict) or custom_offices.get("custom_pair_count") != 0:
            return False
    carriers = report.get("compact_address_carriers")
    if carriers is not None:
        if (
            not isinstance(carriers, dict)
            or carriers.get("selected_binding_rows") != 0
            or carriers.get("materialized_address_rows") != 0
        ):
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
            or preservation.get("carried_office_rows") != 0
            or preservation.get("carried_binding_rows") != 0
        ):
            return False
    return True


def _eligible_predecessor_effective_rows(source_manifest: PinnedNetworkServingManifest, candidate) -> int | None:
    """Verify predecessor retention, serving preservation, custom offices, carriers, and network preservation."""
    try:
        retention = verify_registry_source_retention(candidate)
    except RegistrySourceRetentionError:
        return None
    if (
        retention is None
        or retention.get("revision") != FACTORED_RETENTION_REVISION
        or retention.get("suppressed_source_rows") != 0
        or retention.get("add_rows") != 0
        or retention.get("remove_rows") != 0
        or retention.get("effective_rows") != retention.get("source_rows")
    ):
        return None
    try:
        serving_preservation = verify_fhir_serving_preservation(candidate)
    except FHIRServingPreservationError:
        return None
    if serving_preservation is not None and (
        serving_preservation.get("carried_rows") != 0 or serving_preservation.get("binding_rows") != 0
    ):
        return None
    report = _parse_validation_report(candidate)
    if report is None or not _is_clean_predecessor_report(source_manifest, report):
        return None
    return int(retention["effective_rows"])


async def _has_verified_predecessor_tables(connection, schema_name: str) -> bool:
    """Verify required predecessor tables are readable plain relations with exact immediate PKs."""
    ns = _identifier(schema_name)
    for table_name in _REQUIRED_PREDECESSOR_TABLES:
        qualified = f"{ns}.{table_name}"
        is_valid = bool(
            await connection.fetchval(
                """SELECT EXISTS(
                  SELECT 1
                  FROM pg_catalog.pg_class c
                  WHERE c.oid = to_regclass($1::text)
                    AND c.relkind = 'r'
                    AND NOT c.relhassubclass
                    AND COALESCE(has_table_privilege(c.oid, 'SELECT'), false)
                )""",
                qualified,
            )
        )
        if not is_valid:
            return False
    for table_name, expected_columns in _REQUIRED_PREDECESSOR_PKS:
        qualified = f"{ns}.{table_name}"
        has_pk = bool(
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
                qualified,
                expected_columns,
            )
        )
        if not has_pk:
            return False
    return True


def _decode_predecessor_typed_records(
    entries, expected_root, expected_effective_rows: int
) -> list[_PredecessorRecipeRecord] | None:
    """Decode and strictly verify every predecessor inventory entry, rejecting legacy office recipes."""
    accumulator = SourceInventoryAccumulator()
    typed_records: list[_PredecessorRecipeRecord] = []
    for entry in entries:
        accumulator.accept(entry)
        try:
            decoded_recipes = decode_registry_source_recipes("[" + entry.recipe_json + "]")
            if len(decoded_recipes) != 1:
                return None
            recipe = decoded_recipes[0]
        except ValueError, TypeError, KeyError, json.JSONDecodeError:
            return None
        if type(recipe.source_pin) is PinnedNativeProviderMembershipSource:
            continue
        if type(recipe.source_pin) is not PinnedTypedFHIRMembershipSource:
            return None
        if entry.contribution_json is None or entry.office_derivation_json is None:
            return None
        try:
            canonical_list_json = canonical_registry_source_recipes(decoded_recipes)
            recipe_sha256 = hashlib.sha256(canonical_list_json.encode()).hexdigest()
            contribution = validate_typed_contribution(json.loads(entry.contribution_json))
            derivation = validate_typed_derivation(json.loads(entry.office_derivation_json))
            origin = source_origin(recipe.source_pin.capture["graph"]["origin"])
        except ValueError, TypeError, KeyError, json.JSONDecodeError:
            return None
        if (
            recipe.binding_coordinates.source_id != origin.source_id
            or contribution["recipe_sha256"] != recipe_sha256
            or derivation["recipe_sha256"] != recipe_sha256
            or contribution["capture_sha256"] != derivation["capture_sha256"]
            or derivation["contribution_sha256"] != digest(contribution)
            or derivation["mapping_sha256"] != contribution["mapping_sha256"]
            or contribution["counters"]["matched_offices"] != derivation["matched_offices"]
            or contribution["counters"]["missing_offices"] != derivation["missing_offices"]
        ):
            return None
        typed_records.append(
            _PredecessorRecipeRecord(
                recipe=recipe,
                recipe_json=canonical_list_json[1:-1],
                source_id=origin.source_id,
                contribution=contribution,
                derivation=derivation,
            )
        )
    if accumulator.finish() != expected_root:
        return None
    total_mapped = sum(int(pred_rec.contribution["counters"]["mapped_pair_rows"]) for pred_rec in typed_records)
    if total_mapped != expected_effective_rows:
        return None
    return typed_records


def _current_recipes_by_source_id(recipes: Sequence, inputs: Sequence) -> dict[str, list[tuple[int, str]]] | None:
    curr_by_sid: dict[str, list[tuple[int, str]]] = {}
    for idx, (recipe, mapping_input) in enumerate(zip(recipes, inputs, strict=True)):
        if type(recipe.source_pin) is not PinnedTypedFHIRMembershipSource:
            return None
        try:
            origin = source_origin(mapping_input[0].document["origin"])
        except ValueError, TypeError, KeyError:
            return None
        if recipe.binding_coordinates.source_id != origin.source_id:
            return None
        curr_by_sid.setdefault(origin.source_id, []).append((idx, _normalized_recipe_json(recipe)))
    return curr_by_sid


def _match_carried_source_groups(
    pred_by_sid: dict[str, list[_PredecessorRecipeRecord]],
    curr_by_sid: dict[str, list[tuple[int, str]]],
    predecessor_reuse: PredecessorOfficeReuse,
) -> tuple[set[str], dict[int, tuple[dict, dict]], int, int]:
    carried_source_ids: set[str] = set()
    carried_by_index: dict[int, tuple[dict, dict]] = {}
    expected_binding_lower = 0
    expected_binding_upper = 0
    for source_id, curr_entries in curr_by_sid.items():
        pred_entries = pred_by_sid.get(source_id)
        if pred_entries is None or len(pred_entries) != len(curr_entries):
            continue
        if not all(idx in predecessor_reuse.expected_counts_by_index for idx, _ in curr_entries):
            continue
        pred_by_json = {pred_rec.recipe_json: pred_rec for pred_rec in pred_entries}
        if len(pred_by_json) != len(pred_entries):
            continue
        if {recipe_json for _, recipe_json in curr_entries} != pred_by_json.keys():
            continue
        carried_source_ids.add(source_id)
        matched_counts = []
        for idx, recipe_json in curr_entries:
            pred_rec = pred_by_json[recipe_json]
            carried_by_index[idx] = (pred_rec.contribution, pred_rec.derivation)
            matched_counts.append(int(pred_rec.derivation["matched_offices"]))
        expected_binding_lower += max(matched_counts)
        expected_binding_upper += sum(matched_counts)
    return carried_source_ids, carried_by_index, expected_binding_lower, expected_binding_upper


def _build_carry_plan(
    source_manifest: PinnedNetworkServingManifest,
    pred_records: Sequence[_PredecessorRecipeRecord],
    recipes: Sequence,
    inputs: Sequence,
    predecessor_reuse: PredecessorOfficeReuse,
) -> PredecessorFactoredCarryPlan | None:
    """Partition whole source_id equivalence classes eligible for predecessor carry-forward."""
    curr_by_sid = _current_recipes_by_source_id(recipes, inputs)
    if curr_by_sid is None:
        return None
    pred_by_sid: dict[str, list[_PredecessorRecipeRecord]] = {}
    for pred_rec in pred_records:
        pred_by_sid.setdefault(pred_rec.source_id, []).append(pred_rec)
    carried_source_ids, carried_by_index, expected_binding_lower, expected_binding_upper = _match_carried_source_groups(
        pred_by_sid, curr_by_sid, predecessor_reuse
    )
    if not carried_source_ids:
        return None
    excluded_records = tuple(pred_rec for pred_rec in pred_records if pred_rec.source_id not in carried_source_ids)
    expected_carried_rows = sum(
        int(contribution["counters"]["mapped_pair_rows"]) for contribution, _ in carried_by_index.values()
    )
    expected_excluded_rows = sum(
        int(pred_rec.contribution["counters"]["mapped_pair_rows"]) for pred_rec in excluded_records
    )
    is_profitable = (
        expected_carried_rows >= expected_excluded_rows
        if (expected_carried_rows or expected_excluded_rows)
        else len(carried_by_index) >= len(excluded_records)
    )
    if not is_profitable:
        return None
    return PredecessorFactoredCarryPlan(
        predecessor_schema=source_manifest.schema_name,
        carried_by_index=carried_by_index,
        carried_source_ids=frozenset(carried_source_ids),
        excluded_pred_records=excluded_records,
        expected_carried_rows=expected_carried_rows,
        expected_binding_lower=expected_binding_lower,
        expected_binding_upper=expected_binding_upper,
        predecessor_generation=source_manifest.generation_id,
        predecessor_candidate_id=source_manifest.candidate_id,
    )


async def resolve_predecessor_factored_carry(
    connection,
    recipes: Sequence,
    inputs: Sequence,
    read_context,
    predecessor_reuse: PredecessorOfficeReuse | None,
    control_schema,
) -> PredecessorFactoredCarryPlan | None:
    """Resolve whole-source_id carry-forward eligibility from the pinned serving predecessor."""
    if not isinstance(connection, asyncpg.Connection) or not recipes or predecessor_reuse is None:
        return None
    source_manifest = getattr(read_context, "source_manifest", None)
    if type(source_manifest) is not PinnedNetworkServingManifest:
        return None
    try:
        async with connection.transaction():
            current = await resolve_network_serving_manifest(
                connection, generation_id=source_manifest.generation_id, control_schema=control_schema
            )
            if current != source_manifest or RECIPE_DIGEST_KEY not in source_manifest.source_generations:
                return None
            candidates_by_id = await _published_artifact_candidates(
                connection, control_schema, {source_manifest.candidate_id}
            )
            candidate = candidates_by_id.get(source_manifest.candidate_id)
            if candidate is None:
                return None
            effective_rows = _eligible_predecessor_effective_rows(source_manifest, candidate)
            if effective_rows is None:
                return None
            if not await _has_verified_predecessor_tables(connection, source_manifest.schema_name):
                return None
            inventory_ref, entries = await load_source_inventory(
                connection, _artifact_copy_target(candidate), candidate, control_schema=control_schema
            )
            pred_records = _decode_predecessor_typed_records(entries, inventory_ref.root, effective_rows)
            if pred_records is None:
                return None
    except _FATAL_POSTGRES_ERRORS:
        raise
    except (asyncpg.PostgresError, ValueError, TypeError, KeyError, json.JSONDecodeError) as error:
        logger.info("factored_predecessor_carry_unavailable reason=%s", type(error).__name__)
        return None
    return _build_carry_plan(source_manifest, pred_records, recipes, inputs, predecessor_reuse)


async def _is_plain_readable_table(connection, schema_name: str, table_name: str) -> bool:
    return bool(
        await connection.fetchval(
            "SELECT EXISTS ("
            "SELECT 1 FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relname = $2 "
            "AND c.relkind = 'r' AND NOT c.relhassubclass "
            "AND pg_catalog.has_table_privilege(c.oid, 'SELECT'))",
            schema_name,
            table_name,
        )
    )


async def _populate_excluded_locations_temp(
    connection, excluded_records: Sequence[_PredecessorRecipeRecord]
) -> str | None:
    """Materialize excluded predecessor location_ids directly in pg_temp inside the carry savepoint."""
    active_records = [
        excluded_rec
        for excluded_rec in excluded_records
        if int(excluded_rec.contribution["counters"]["mapped_pair_rows"]) > 0
        or int(excluded_rec.derivation["matched_offices"]) > 0
    ]
    if not active_records:
        return None
    excl_table = "carry_excl_locs_" + uuid4().hex
    excl_rel = "pg_temp." + _identifier(excl_table)
    await connection.execute(f"CREATE TEMP TABLE {_identifier(excl_table)}(location_id uuid NOT NULL)")
    for excluded_rec in active_records:
        capture = validate_typed_capture(excluded_rec.recipe.source_pin.capture)
        anchor = TypedGraphAnchor(capture["capture_id"], capture["observed_at"])
        await require_frozen_typed_capture(connection, capture, anchor)
        cap_schema = capture["schema_name"]
        cap_ns = _identifier(cap_schema)
        content_by_kind = capture["content"]
        if "locations" in content_by_kind:
            if not await _is_plain_readable_table(connection, cap_schema, "source_locations"):
                raise _CarryFallback("excluded_locations_table_invalid")
            expected_locations = int(content_by_kind["locations"]["rows"])
            status = await connection.execute(
                f"INSERT INTO {excl_rel}(location_id) SELECT location_id FROM ONLY {cap_ns}.source_locations"
            )
            if _inserted_row_count(status) != expected_locations:
                raise _CarryFallback("excluded_locations_count_mismatch")
        elif "pairs" in content_by_kind:
            if not await _is_plain_readable_table(connection, cap_schema, "source_pairs"):
                raise _CarryFallback("excluded_pairs_table_invalid")
            expected_pairs = int(content_by_kind["pairs"]["rows"])
            actual_pairs = await fetch_parallel_val(
                connection, f"SELECT count(*)::bigint FROM ONLY {cap_ns}.source_pairs"
            )
            if actual_pairs != expected_pairs:
                raise _CarryFallback("excluded_pairs_count_mismatch")
            await connection.execute(
                f"INSERT INTO {excl_rel}(location_id) SELECT DISTINCT location_id FROM ONLY {cap_ns}.source_pairs"
            )
        else:
            raise _CarryFallback("excluded_capture_unsupported")
    await connection.execute(f"ANALYZE {excl_rel}")
    return excl_rel


async def _verify_carried_bijection(connection, stage_mem_rel: str, carried_bindings_rel: str) -> None:
    unbound_count = await fetch_parallel_val(
        connection,
        f"SELECT count(*)::bigint FROM {stage_mem_rel} m "
        f"WHERE NOT EXISTS ("
        f"SELECT 1 FROM {carried_bindings_rel} b "
        f"WHERE b.provider_system = m.provider_system "
        f"AND b.provider_id = m.provider_id "
        f"AND b.location_id = m.location_id)",
    )
    orphan_count = await fetch_parallel_val(
        connection,
        f"SELECT count(*)::bigint FROM {carried_bindings_rel} b "
        f"WHERE NOT EXISTS ("
        f"SELECT 1 FROM {stage_mem_rel} m "
        f"WHERE m.provider_system = b.provider_system "
        f"AND m.provider_id = b.provider_id "
        f"AND m.location_id = b.location_id)",
    )
    invalid_count = await fetch_parallel_val(
        connection,
        f"SELECT count(*)::bigint FROM {carried_bindings_rel} b "
        f"WHERE b.provider_system <> 'npi' OR b.entity_type <> 'npi' OR b.entity_id <> b.provider_id",
    )
    if unbound_count or orphan_count or invalid_count:
        raise _CarryFallback("domain_bijection_mismatch")


async def _seed_carried_network_sets(
    connection, pred_ns: str, stage_mem_rel: str, expected_carried_rows: int, interner
) -> int:
    seed_query = (
        "WITH used AS ("
        "SELECT network_set_id, sum(membership_rows)::bigint AS set_rows, "
        "bool_or(membership_rows <= 0) AS has_nonpositive "
        f"FROM {stage_mem_rel} GROUP BY network_set_id) "
        "SELECT u.network_set_id::integer, u.set_rows::bigint, u.has_nonpositive::boolean, "
        "s.network_ids::integer[] "
        f"FROM used u LEFT JOIN ONLY {pred_ns}.{FACTORED_SET_DICT_TABLE} s USING (network_set_id) "
        "ORDER BY u.network_set_id"
    )
    await copy_from_query_to_consumer(connection, seed_query, consume=interner.feed_seeded_sets_copy_bytes)
    seeded_rows, seeded_count, max_seeded_id = interner.finish_seeded_sets(_MAX_SEEDED_SET_ID)
    density_cap = min(
        _MAX_SEEDED_SET_ID,
        max(_MIN_SEEDED_SET_DENSITY_CAP, seeded_count * _SEEDED_SET_DENSITY_MULTIPLIER),
    )
    if seeded_rows != expected_carried_rows or max_seeded_id > density_cap:
        raise _CarryFallback("seeded_rows_or_density_mismatch")
    return seeded_count


async def _copy_carried_heaps_and_seed(
    connection,
    plan: PredecessorFactoredCarryPlan,
    stage_mem_rel: str,
    carried_bindings_rel: str,
    excluded_locs_rel: str | None,
    interner,
) -> tuple[int, int]:
    """Copy unchanged predecessor memberships and bindings, seed interner, and prove bijection."""
    pred_ns = _identifier(plan.predecessor_schema)
    binding_cols = ",".join(BINDING_COLUMNS)
    mem_cols = "provider_system,provider_id,location_id,network_set_id,membership_rows"
    excl_filter = (
        f" WHERE NOT EXISTS (SELECT 1 FROM {excluded_locs_rel} e WHERE e.location_id = {{alias}}.location_id)"
        if excluded_locs_rel is not None
        else ""
    )

    async with optional_build_settings_scope(
        connection, extra_settings=(("hash_mem_multiplier", "4.0"), ("enable_nestloop", "off"))
    ):
        await connection.execute(
            f"INSERT INTO {stage_mem_rel}({mem_cols}) "
            f"SELECT m.provider_system,m.provider_id,m.location_id,m.network_set_id,m.membership_rows "
            f"FROM ONLY {pred_ns}.{FACTORED_MEMBERSHIP_TABLE} m{excl_filter.format(alias='m')}"
        )
        bind_status = await connection.execute(
            f"INSERT INTO {carried_bindings_rel}({binding_cols}) "
            f"SELECT b.provider_system,b.provider_id,b.location_id,b.location_key,b.entity_type,b.entity_id "
            f"FROM ONLY {pred_ns}.{_BINDING_TABLE_NAME} b{excl_filter.format(alias='b')}"
        )
        if excluded_locs_rel is not None:
            await connection.execute(f"DROP TABLE IF EXISTS {excluded_locs_rel}")
        copied_bindings = _inserted_row_count(bind_status)
        if copied_bindings is None or not (
            plan.expected_binding_lower <= copied_bindings <= plan.expected_binding_upper
        ):
            raise _CarryFallback("binding_count_out_of_bounds")
        await connection.execute(f"ANALYZE {stage_mem_rel}")
        await connection.execute(f"ANALYZE {carried_bindings_rel}")
        seeded_count = await _seed_carried_network_sets(
            connection, pred_ns, stage_mem_rel, plan.expected_carried_rows, interner
        )
        await _verify_carried_bijection(connection, stage_mem_rel, carried_bindings_rel)
    return copied_bindings, seeded_count


def _reconstruct_carried_metadata(
    stage, approval, contribution: dict, derivation: dict, address_source
) -> tuple[str, dict]:
    """Reconstruct exact mapping metadata from verified predecessor receipts and verify mapping_sha256."""
    stage.require_ready()
    generation = require_catalog_graph_scope(stage, approval.binding_coordinates, approval.catalog_descriptor)
    if approval.catalog_generation is not None and approval.catalog_bindings is None:
        if type(approval.catalog_generation) is not str or not re.fullmatch(
            r"[0-9a-f]{64}", approval.catalog_generation
        ):
            raise _CarryFallback("invalid_catalog_generation")
        generation = approval.catalog_generation
    if generation != contribution["catalog_generation"]:
        raise _CarryFallback("catalog_generation_mismatch")
    counters_by_name = {
        **stage.document["counts"],
        **{key: int(contribution["counters"][key]) for key in _PAIR_COUNTER_KEYS},
        "matched_offices": int(derivation["matched_offices"]),
        "missing_offices": int(derivation["missing_offices"]),
    }
    counters_by_name["strict_pair_rows"] = counters_by_name.pop("pair_rows")
    metadata_by_field = {
        "office_policy": POLICY,
        "canonicalizer_version": CANONICALIZER_VERSION,
        "catalog_generation": generation,
        "approved_revision": approval.approved_source.approved_revision,
        "approved_generation_sha256": approval.approved_source.generation_id,
        "address_source": asdict(address_source),
        "counters": counters_by_name,
    }
    metadata_by_field["mapping_sha256"] = digest(metadata_by_field)
    if (
        metadata_by_field["mapping_sha256"] != contribution["mapping_sha256"]
        or metadata_by_field["mapping_sha256"] != derivation["mapping_sha256"]
    ):
        raise _CarryFallback("mapping_sha256_mismatch")
    return generation, metadata_by_field


async def _create_shared_carried_temp_tables(connection, *, create_empty_bindings: bool) -> tuple[str, str, str | None]:
    """Allocate shared empty pg_temp placeholder tables for carried-forward mappings."""
    suffix = uuid4().hex
    empty_offices = "typed_carried_offices_" + suffix
    empty_po = "typed_carried_po_" + suffix
    await connection.execute(f"CREATE TEMP TABLE {_identifier(empty_offices)}({_MAPPING_DDL['offices']})")
    await connection.execute(f"CREATE TEMP TABLE {_identifier(empty_po)}({_MAPPING_DDL['provider_only']})")
    empty_bindings: str | None = None
    if create_empty_bindings:
        empty_bindings = "typed_carried_empty_bindings_" + suffix
        await connection.execute(f"CREATE TEMP TABLE {_identifier(empty_bindings)}({_MAPPING_DDL['bindings']})")
    return empty_offices, empty_po, empty_bindings


async def _populate_carried_provider_only(
    connection,
    stage,
    approval,
    generation: str,
    mapping: TypedGraphMapping,
    control_schema,
    *,
    has_known_empty_po: bool,
    allowed_network_ids: tuple[int, ...] | None = None,
) -> int | None:
    """Verify manual approval scope when needed and populate provider_only_roles for carried recipes."""
    if approval.catalog_bindings is not None and has_known_empty_po:
        mapping.provider_only_counts_by_network = {}
        return 0
    arguments = (approval.approved_source.approved_revision, *approval.binding_coordinates.sql_parameters, generation)
    is_plan_tier = stage.document["contract"] == PLAN_TIER_CONTRACT
    use_typed_rows = approval.catalog_bindings is not None and not is_plan_tier
    bindings = await typed_graph_bindings(connection, approval, control_schema=control_schema, typed=use_typed_rows)
    if approval.catalog_bindings is not None:
        bindings, arguments = await _prepare_mapping_bindings(
            connection, bindings, arguments, typed=use_typed_rows, catalog_slot=approval.catalog_slot
        )
    else:
        await _approved_graph_keys(connection, bindings, arguments, allow_empty=False, plan_tiers=is_plan_tier)
    if has_known_empty_po:
        mapping.provider_only_counts_by_network = {}
        return 0
    po_rows = await _map_provider_rows(
        connection, stage, mapping, bindings, arguments, allowed_network_ids=allowed_network_ids
    )
    if isinstance(bindings, _PreparedBindingRows) and bindings.owned_table is not None and is_phase_pinned(connection):
        await connection.execute("DROP TABLE IF EXISTS " + bindings.owned_table)
    return po_rows


async def _build_carried_mappings(
    connection,
    plan: PredecessorFactoredCarryPlan,
    context: CarriedFactoredContext,
    bindings_table_name: str,
) -> dict[int, TypedGraphMapping]:
    """Construct verified TypedGraphMapping instances for all carried recipes without per-recipe temp DDL."""
    empty_offices, empty_po, _unused = await _create_shared_carried_temp_tables(connection, create_empty_bindings=False)
    lookup_names = office_lookup_names(empty_offices)
    carried_by_idx: dict[int, TypedGraphMapping] = {}
    for idx in sorted(plan.carried_by_index):
        stage, approval, custom_names = context.inputs[idx]
        if custom_names is not None:
            raise _CarryFallback("custom_names_unsupported")
        contribution, derivation = plan.carried_by_index[idx]
        generation, metadata = _reconstruct_carried_metadata(
            stage, approval, contribution, derivation, context.address_source
        )
        has_known_empty_po = _has_known_empty_provider_only_roles(stage)
        po_directive = approval.po_carry_directive
        should_skip_po, dirty_filter = po_directive if po_directive is not None else (False, None)
        is_empty_target = has_known_empty_po or should_skip_po
        if is_empty_target:
            po_table = empty_po
        else:
            po_table = "typed_map_provider_only_" + uuid4().hex
            await connection.execute(f"CREATE TEMP TABLE {_identifier(po_table)}({_MAPPING_DDL['provider_only']})")
        table_names_by_kind = {
            "provider_only": po_table,
            "offices": empty_offices,
            "memberships": context.membership_target,
            "bindings": bindings_table_name,
            **lookup_names,
        }
        mapped = TypedGraphMapping(
            source_stage=stage,
            table_names=table_names_by_kind,
            metadata=metadata,
            membership_schema=context.membership_schema,
            is_carried_from_predecessor=True,
            is_provider_only_carry_skipped=should_skip_po and not has_known_empty_po,
            provider_only_dirty_filter=None if is_empty_target else dirty_filter,
        )
        mapped.provider_only_rows = await _populate_carried_provider_only(
            connection,
            stage,
            approval,
            generation,
            mapped,
            context.control_schema,
            has_known_empty_po=is_empty_target,
            allowed_network_ids=dirty_filter,
        )
        mapped.require_ready()
        carried_by_idx[idx] = mapped
    return carried_by_idx


async def _release_unused_binding_scratch_lock(connection, scratch: PrebuiltBindingScratch | None) -> None:
    if scratch is None or scratch.is_unlocked:
        return
    try:
        is_absent = await drain_operation(
            connection.fetchval(
                "SELECT pg_catalog.to_regnamespace($1::text) IS NULL", _identifier(scratch.schema_name)
            ),
            preserve_cancellation=True,
        )
        if is_absent is True:
            await drain_operation(
                connection.fetchval(
                    "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", scratch.lock_key
                ),
                preserve_cancellation=True,
            )
            scratch.is_released = True
            scratch.is_unlocked = True
    except asyncpg.PostgresError, asyncpg.InterfaceError, OSError:
        return


async def _prepare_carried_bindings_target(
    connection, binding_scratch: PrebuiltBindingScratch | None
) -> tuple[str, str, str | None]:
    if binding_scratch is not None:
        carried_bindings_rel = await create_binding_scratch_table(connection, binding_scratch)
        carried_bindings_table = "typed_carried_empty_bindings_" + uuid4().hex
        await connection.execute(f"CREATE TEMP TABLE {_identifier(carried_bindings_table)}({_MAPPING_DDL['bindings']})")
        return carried_bindings_rel, carried_bindings_table, None
    carried_bindings_table = "typed_carried_bindings_" + uuid4().hex
    carried_bindings_rel = "pg_temp." + _identifier(carried_bindings_table)
    await connection.execute(
        f"CREATE TEMP TABLE {_identifier(carried_bindings_table)}("
        "provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,"
        "location_key text NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL)"
    )
    return carried_bindings_rel, carried_bindings_table, carried_bindings_rel


_RECOVERABLE_CARRY_ERRORS = (
    _CarryFallback,
    asyncpg.DataError,
    ValueError,
    RuntimeError,
    TypeError,
    KeyError,
    *_TRANSIENT_REUSE_READ_ERRORS,
)


def _stamp_carried_predecessor_scratch(
    binding_scratch: PrebuiltBindingScratch | None, plan: PredecessorFactoredCarryPlan
) -> None:
    if binding_scratch is not None and plan.predecessor_generation > 0 and plan.predecessor_candidate_id:
        binding_scratch.carried_predecessor_generation = plan.predecessor_generation
        binding_scratch.carried_predecessor_candidate_id = plan.predecessor_candidate_id
        binding_scratch.carried_predecessor_schema = plan.predecessor_schema


async def execute_predecessor_factored_carry(
    connection, plan: PredecessorFactoredCarryPlan, context: CarriedFactoredContext
) -> CarriedFactoredResult | None:
    """Carry unchanged source_ids directly inside PostgreSQL inside a fail-closed savepoint."""
    if not (
        hasattr(context.interner_cls, "feed_seeded_sets_copy_bytes")
        and hasattr(context.interner_cls, "finish_seeded_sets")
    ):
        return None
    started = time.monotonic()
    binding_scratch = await acquire_empty_binding_scratch(connection)
    stage_mem_rel = f"{_identifier(context.membership_schema)}.{_identifier(context.membership_target)}"
    try:
        async with connection.transaction():
            fresh_interner = context.interner_cls()
            excluded_locs_rel = await _populate_excluded_locations_temp(connection, plan.excluded_pred_records)
            (
                carried_bindings_rel,
                carried_bindings_table,
                returned_temp_bindings_rel,
            ) = await _prepare_carried_bindings_target(connection, binding_scratch)
            copied_bindings, seeded_count = await _copy_carried_heaps_and_seed(
                connection, plan, stage_mem_rel, carried_bindings_rel, excluded_locs_rel, fresh_interner
            )
            carried_by_idx = await _build_carried_mappings(connection, plan, context, carried_bindings_table)
    except _FATAL_POSTGRES_ERRORS:
        await _release_unused_binding_scratch_lock(connection, binding_scratch)
        raise
    except _RECOVERABLE_CARRY_ERRORS as error:
        await _release_unused_binding_scratch_lock(connection, binding_scratch)
        logger.info("factored_predecessor_carry_fallback reason=%s", error)
        return None
    except BaseException:
        await _release_unused_binding_scratch_lock(connection, binding_scratch)
        raise

    _stamp_carried_predecessor_scratch(binding_scratch, plan)
    for _ in range(len(carried_by_idx)):
        await network_source_mapped()
    log_substep_elapsed(
        "factored_predecessor_carry",
        time.monotonic() - started,
        metrics={
            "carried_graphs": len(carried_by_idx),
            "delta_graphs": len(context.inputs) - len(carried_by_idx),
            "carried_rows": plan.expected_carried_rows,
            "carried_bindings": copied_bindings,
            "seeded_sets": seeded_count,
            "scratch": int(binding_scratch is not None),
        },
    )
    return CarriedFactoredResult(
        carried_mappings_by_index=carried_by_idx,
        carried_source_ids=plan.carried_source_ids,
        interner=fresh_interner,
        binding_scratch=binding_scratch,
        carried_bindings_relation=returned_temp_bindings_rel,
    )

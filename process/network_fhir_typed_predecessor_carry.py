# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Whole-source_id predecessor carry-forward for unchanged factored memberships and office bindings."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import struct
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from types import SimpleNamespace
from uuid import uuid4

import asyncpg

from process.network_address_projection import _identifier
from process.network_binding_scratch_parallel import (
    SCRATCH_EXCLUDED_LOCS_TABLE,
    PrebuiltBindingScratch,
    acquire_empty_binding_scratch,
    create_binding_scratch_table,
    drop_binding_scratch_in_tx,
)
from process.network_ctid_waves import clamped_pool_workers
from process.network_factored_membership import (
    FACTORED_MEMBERSHIP_TABLE,
    FACTORED_RETENTION_REVISION,
    FACTORED_SET_DICT_TABLE,
    _inserted_row_count,
)
from process.network_fhir_source_witness_contract import digest, source_origin
from process.network_fhir_typed_capture import (
    TypedGraphAnchor,
    prefetched_typed_capture_metadata,
    require_frozen_typed_capture,
    validate_typed_capture,
)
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
from process.network_fhir_typed_office_lookup import office_lookup_names
from process.network_fhir_typed_predecessor_offices import (
    _FATAL_POSTGRES_ERRORS,
    _TRANSIENT_REUSE_READ_ERRORS,
    PredecessorOfficeReuse,
    _normalized_recipe_json,
)
from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
from process.network_phase_transactions import (
    can_commit_phase,
    commit_phase,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    fetch_parallel_val,
    is_phase_pinned,
    optional_build_settings_scope,
)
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
_PG_COPY_HEADER = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00"
_PG_COPY_TRAILER = struct.pack("!h", -1)
_KEY_HASH_FRAME = (
    "octet_length(provider_system)::text || ':' || provider_system || ':' || "
    "octet_length(provider_id)::text || ':' || provider_id || ':' || location_id::text"
)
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


async def _populate_excluded_locations(
    connection,
    excluded_records: Sequence[_PredecessorRecipeRecord],
    *,
    scratch_schema: str | None = None,
) -> str | None:
    """Materialize excluded predecessor location_ids into pg_temp or an isolated scratch table."""
    active_records = [
        excluded_rec
        for excluded_rec in excluded_records
        if int(excluded_rec.contribution["counters"]["mapped_pair_rows"]) > 0
        or int(excluded_rec.derivation["matched_offices"]) > 0
    ]
    if not active_records:
        return None
    if scratch_schema is not None:
        excl_rel = f"{_identifier(scratch_schema)}.{_identifier(SCRATCH_EXCLUDED_LOCS_TABLE)}"
        await connection.execute(f"CREATE TABLE {excl_rel}(location_id uuid NOT NULL)")
    else:
        excl_table = "carry_excl_locs_" + uuid4().hex
        excl_rel = "pg_temp." + _identifier(excl_table)
        await connection.execute(f"CREATE TEMP TABLE {_identifier(excl_table)}(location_id uuid NOT NULL)")
    capture_ids = [excluded_rec.recipe.source_pin.anchor.capture_id for excluded_rec in active_records]
    async with prefetched_typed_capture_metadata(connection, capture_ids):
        for excluded_rec in active_records:
            capture = validate_typed_capture(excluded_rec.recipe.source_pin.capture)
            anchor = TypedGraphAnchor(capture["capture_id"], capture["observed_at"])
            await require_frozen_typed_capture(connection, capture, anchor)
            await _insert_excluded_capture_locations(connection, excl_rel, capture)
    await connection.execute(f"ANALYZE {excl_rel}")
    return excl_rel


async def _insert_excluded_capture_locations(connection, excl_rel: str, capture: dict) -> None:
    """Insert location_ids from one verified excluded capture into excl_rel with exact row-count checks."""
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
        actual_pairs = await fetch_parallel_val(connection, f"SELECT count(*)::bigint FROM ONLY {cap_ns}.source_pairs")
        if actual_pairs != expected_pairs:
            raise _CarryFallback("excluded_pairs_count_mismatch")
        await connection.execute(
            f"INSERT INTO {excl_rel}(location_id) SELECT DISTINCT location_id FROM ONLY {cap_ns}.source_pairs"
        )
    else:
        raise _CarryFallback("excluded_capture_unsupported")


def _encode_seeded_sets_copy_bytes(set_rows: Sequence) -> bytes:
    """Encode aggregated network_set_dict seed rows in PostgreSQL COPY BINARY format for the native interner."""
    parts: list[bytes] = [_PG_COPY_HEADER]
    for set_row in set_rows:
        parts.append(
            struct.pack(
                "!hiiiqi?",
                4,
                4,
                int(set_row["network_set_id"]),
                8,
                int(set_row["set_rows"]),
                1,
                bool(set_row["has_nonpositive"]),
            )
        )
        net_ids = set_row["network_ids"]
        if net_ids is None:
            parts.append(struct.pack("!i", -1))
        else:
            arr_len = len(net_ids)
            parts.append(struct.pack("!iiiiii", 20 + 8 * arr_len, 1, 0, 23, arr_len, 1))
            parts.extend(struct.pack("!ii", 4, int(net_id)) for net_id in net_ids)
    parts.append(_PG_COPY_TRAILER)
    return b"".join(parts)


async def _copy_and_summarize_memberships(
    connection, pred_ns: str, stage_mem_rel: str, excl_filter: str
) -> tuple[int, int, int, int, list]:
    """Copy carried memberships and aggregate per-set counts plus 128-bit key digest in one parallel scan."""
    mem_cols = "provider_system,provider_id,location_id,network_set_id,membership_rows"
    await connection.execute(
        f"INSERT INTO {stage_mem_rel}({mem_cols}) "
        f"SELECT m.provider_system,m.provider_id,m.location_id,m.network_set_id,m.membership_rows "
        f"FROM ONLY {pred_ns}.{FACTORED_MEMBERSHIP_TABLE} m{excl_filter.format(alias='m')}"
    )
    set_rows = await connection.fetch(
        "WITH per_set AS ("
        "SELECT network_set_id, count(*)::bigint AS office_count, "
        "sum(membership_rows)::bigint AS set_rows, bool_or(membership_rows <= 0) AS has_nonpositive, "
        f"coalesce(bit_xor(hashtextextended({_KEY_HASH_FRAME}, 1)), 0)::bigint AS xor1, "
        f"coalesce(bit_xor(hashtextextended({_KEY_HASH_FRAME}, 2)), 0)::bigint AS xor2, "
        f"coalesce(sum(hashtextextended({_KEY_HASH_FRAME}, 1)), 0)::text AS sum1 "
        f"FROM {stage_mem_rel} GROUP BY network_set_id) "
        "SELECT u.network_set_id::integer, u.office_count::bigint, u.set_rows::bigint, "
        "u.has_nonpositive::boolean, u.xor1::bigint, u.xor2::bigint, u.sum1, s.network_ids::integer[] "
        f"FROM per_set u LEFT JOIN ONLY {pred_ns}.{FACTORED_SET_DICT_TABLE} s USING (network_set_id) "
        "ORDER BY u.network_set_id"
    )
    mem_rows = 0
    mem_xor1 = 0
    mem_xor2 = 0
    mem_sum1 = 0
    for set_row in set_rows:
        mem_rows += int(set_row["office_count"])
        mem_xor1 ^= int(set_row["xor1"])
        mem_xor2 ^= int(set_row["xor2"])
        mem_sum1 += int(set_row["sum1"])
    return mem_rows, mem_xor1, mem_xor2, mem_sum1, list(set_rows)


async def _copy_and_summarize_bindings(
    connection, pred_ns: str, carried_bindings_rel: str, excl_filter: str
) -> tuple[int, int, int, int, int]:
    """Copy carried office bindings and compute count, validity, and 128-bit key digest in one parallel scan."""
    binding_cols = ",".join(BINDING_COLUMNS)
    bind_status = await connection.execute(
        f"INSERT INTO {carried_bindings_rel}({binding_cols}) "
        f"SELECT b.provider_system,b.provider_id,b.location_id,b.location_key,b.entity_type,b.entity_id "
        f"FROM ONLY {pred_ns}.{_BINDING_TABLE_NAME} b{excl_filter.format(alias='b')}"
    )
    copied_bindings = _inserted_row_count(bind_status)
    summary_rows = await connection.fetch(
        "SELECT count(*)::bigint AS row_count, "
        "count(*) FILTER (WHERE provider_system <> 'npi' OR entity_type <> 'npi' OR entity_id <> provider_id)::bigint AS invalid_count, "
        f"coalesce(bit_xor(hashtextextended({_KEY_HASH_FRAME}, 1)), 0)::bigint AS xor1, "
        f"coalesce(bit_xor(hashtextextended({_KEY_HASH_FRAME}, 2)), 0)::bigint AS xor2, "
        f"coalesce(sum(hashtextextended({_KEY_HASH_FRAME}, 1)), 0)::text AS sum1 "
        f"FROM {carried_bindings_rel}"
    )
    summary = summary_rows[0]
    row_count = int(summary["row_count"])
    if copied_bindings is None or copied_bindings != row_count:
        raise _CarryFallback("binding_count_out_of_bounds")
    return row_count, int(summary["invalid_count"]), int(summary["xor1"]), int(summary["xor2"]), int(summary["sum1"])


async def _distinct_membership_digest(connection, stage_mem_rel: str) -> tuple[int, int, int, int]:
    """Compute distinct office-key cardinality and digest when multi-endpoint offices span multiple set IDs."""
    summary_rows = await connection.fetch(
        "WITH uniq AS ("
        f"SELECT DISTINCT provider_system, provider_id, location_id FROM {stage_mem_rel}"
        ") SELECT count(*)::bigint AS row_count, "
        f"coalesce(bit_xor(hashtextextended({_KEY_HASH_FRAME}, 1)), 0)::bigint AS xor1, "
        f"coalesce(bit_xor(hashtextextended({_KEY_HASH_FRAME}, 2)), 0)::bigint AS xor2, "
        f"coalesce(sum(hashtextextended({_KEY_HASH_FRAME}, 1)), 0)::text AS sum1 "
        "FROM uniq"
    )
    summary = summary_rows[0]
    return int(summary["row_count"]), int(summary["xor1"]), int(summary["xor2"]), int(summary["sum1"])


async def _validate_and_seed_carried_results(
    connection,
    plan: PredecessorFactoredCarryPlan,
    stage_mem_rel: str,
    mem_summary: tuple[int, int, int, int, list],
    bind_summary: tuple[int, int, int, int, int],
    interner,
) -> tuple[int, int]:
    """Verify domain bijection via fused key digests and seed the native network-set interner."""
    mem_rows, mem_xor1, mem_xor2, mem_sum1, set_rows = mem_summary
    bind_rows, invalid_count, bind_xor1, bind_xor2, bind_sum1 = bind_summary
    if not (plan.expected_binding_lower <= bind_rows <= plan.expected_binding_upper):
        raise _CarryFallback("binding_count_out_of_bounds")
    if invalid_count or mem_rows < bind_rows:
        raise _CarryFallback("domain_bijection_mismatch")
    if mem_rows == bind_rows:
        if (mem_xor1, mem_xor2, mem_sum1) != (bind_xor1, bind_xor2, bind_sum1):
            raise _CarryFallback("domain_bijection_mismatch")
    else:
        distinct_summary = await _distinct_membership_digest(connection, stage_mem_rel)
        if distinct_summary != (bind_rows, bind_xor1, bind_xor2, bind_sum1):
            raise _CarryFallback("domain_bijection_mismatch")
    interner.feed_seeded_sets_copy_bytes(_encode_seeded_sets_copy_bytes(set_rows))
    seeded_rows, seeded_count, max_seeded_id = interner.finish_seeded_sets(_MAX_SEEDED_SET_ID)
    density_cap = min(
        _MAX_SEEDED_SET_ID,
        max(_MIN_SEEDED_SET_DENSITY_CAP, seeded_count * _SEEDED_SET_DENSITY_MULTIPLIER),
    )
    if seeded_rows != plan.expected_carried_rows or max_seeded_id > density_cap:
        raise _CarryFallback("seeded_rows_or_density_mismatch")
    return bind_rows, seeded_count


_SIBLING_CANCEL_ERRORS = (
    asyncpg.QueryCanceledError,
    asyncpg.AdminShutdownError,
    asyncpg.ConnectionDoesNotExistError,
    asyncpg.InterfaceError,
    OSError,
    TimeoutError,
)


def _select_parallel_carry_exception(exc_group: BaseExceptionGroup) -> BaseException:
    """Flatten TaskGroup exceptions, prioritizing fatal or non-recoverable errors over fallbacks."""
    leaves: list[BaseException] = []
    pending_exceptions: list[BaseException] = [exc_group]
    while pending_exceptions:
        current = pending_exceptions.pop()
        if isinstance(current, BaseExceptionGroup):
            pending_exceptions.extend(reversed(current.exceptions))
        else:
            leaves.append(current)
    for err in leaves:
        if isinstance(err, _FATAL_POSTGRES_ERRORS):
            return err
    for err in leaves:
        if not isinstance(err, _RECOVERABLE_CARRY_ERRORS):
            return err
    return leaves[0] if leaves else exc_group


async def _run_parallel_carry_workers(
    pool_factory, pred_ns: str, stage_mem_rel: str, carried_bindings_rel: str, excl_filter: str
) -> tuple[tuple[int, int, int, int, list], tuple[int, int, int, int, int]] | None:
    """Run carried membership and binding copies concurrently across two pool workers."""
    mem_summaries: list[tuple[int, int, int, int, list]] = []
    bind_summaries: list[tuple[int, int, int, int, int]] = []
    sibling_failed = asyncio.Event()
    worker_settings = (
        ("hash_mem_multiplier", "4.0"),
        ("enable_nestloop", "off"),
        ("max_parallel_workers_per_gather", "4"),
    )

    async def _run_worker(pool, target_rel: str, work) -> None:
        try:
            async with pool.acquire() as worker_conn, worker_conn.transaction():
                await disable_coordinator_timeouts(worker_conn)
                await worker_conn.execute(f"LOCK TABLE ONLY {target_rel} IN ROW EXCLUSIVE MODE NOWAIT")
                async with optional_build_settings_scope(worker_conn, extra_settings=worker_settings):
                    await work(worker_conn)
        except _SIBLING_CANCEL_ERRORS:
            current_task = asyncio.current_task()
            if sibling_failed.is_set() and current_task is not None and current_task.cancelling() > 0:
                raise asyncio.CancelledError from None
            if current_task is None or current_task.cancelling() == 0:
                sibling_failed.set()
            raise
        except BaseException:
            current_task = asyncio.current_task()
            if current_task is None or current_task.cancelling() == 0:
                sibling_failed.set()
            raise

    async def _mem_work(worker_conn) -> None:
        mem_summaries.append(await _copy_and_summarize_memberships(worker_conn, pred_ns, stage_mem_rel, excl_filter))

    async def _bind_work(worker_conn) -> None:
        bind_summaries.append(
            await _copy_and_summarize_bindings(worker_conn, pred_ns, carried_bindings_rel, excl_filter)
        )

    async with pool_factory(max_workers=2) as pool:
        if clamped_pool_workers(2, pool) < 2:
            return None
        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(_run_worker(pool, stage_mem_rel, _mem_work))
                group.create_task(_run_worker(pool, carried_bindings_rel, _bind_work))
        except BaseExceptionGroup as exc_group:
            raise _select_parallel_carry_exception(exc_group) from exc_group
    return mem_summaries[0], bind_summaries[0]


async def _copy_carried_heaps_and_seed(
    connection,
    plan: PredecessorFactoredCarryPlan,
    stage_mem_rel: str,
    carried_bindings_rel: str,
    excluded_locs_rel: str | None,
    interner,
) -> tuple[int, int]:
    """Copy unchanged predecessor memberships and bindings sequentially on one connection and prove bijection."""
    pred_ns = _identifier(plan.predecessor_schema)
    excl_filter = (
        f" WHERE NOT EXISTS (SELECT 1 FROM {excluded_locs_rel} e WHERE e.location_id = {{alias}}.location_id)"
        if excluded_locs_rel is not None
        else ""
    )
    settings = (
        ("hash_mem_multiplier", "4.0"),
        ("enable_nestloop", "off"),
        ("max_parallel_workers_per_gather", "4"),
    )
    async with optional_build_settings_scope(connection, extra_settings=settings):
        mem_summary = await _copy_and_summarize_memberships(connection, pred_ns, stage_mem_rel, excl_filter)
        bind_summary = await _copy_and_summarize_bindings(connection, pred_ns, carried_bindings_rel, excl_filter)
        if excluded_locs_rel is not None:
            await connection.execute(f"DROP TABLE IF EXISTS {excluded_locs_rel}")
        return await _validate_and_seed_carried_results(
            connection, plan, stage_mem_rel, mem_summary, bind_summary, interner
        )


def _reconstruct_carried_metadata(
    stage, approval, contribution: dict, derivation: dict, address_source
) -> tuple[str, dict]:
    """Verify predecessor receipt integrity and emit current mapping metadata (including approval bumps)."""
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
    base_metadata_by_field = {
        "office_policy": POLICY,
        "canonicalizer_version": CANONICALIZER_VERSION,
        "catalog_generation": generation,
        "address_source": asdict(address_source),
        "counters": counters_by_name,
    }
    prev_metadata_by_field = {
        **base_metadata_by_field,
        "approved_revision": derivation["approved_revision"],
        "approved_generation_sha256": derivation["approved_generation_sha256"],
    }
    prev_sha = digest(prev_metadata_by_field)
    if prev_sha != contribution["mapping_sha256"] or prev_sha != derivation["mapping_sha256"]:
        raise _CarryFallback("mapping_sha256_mismatch")
    curr_metadata_by_field = {
        **base_metadata_by_field,
        "approved_revision": approval.approved_source.approved_revision,
        "approved_generation_sha256": approval.approved_source.generation_id,
    }
    curr_metadata_by_field["mapping_sha256"] = digest(curr_metadata_by_field)
    return generation, curr_metadata_by_field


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
    if scratch is None or scratch.is_unlocked or getattr(connection, "is_closed", lambda: False)():
        return

    async def _unlock_if_absent() -> None:
        is_absent = await connection.fetchval(
            "SELECT pg_catalog.to_regnamespace($1::text) IS NULL", _identifier(scratch.schema_name)
        )
        if is_absent is True:
            await connection.fetchval(
                "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", scratch.lock_key
            )
            scratch.is_released = True
            scratch.is_unlocked = True

    try:
        await drain_operation(_unlock_if_absent(), preserve_cancellation=True)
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


async def _cleanup_committed_parallel_carry(
    connection,
    stage_mem_rel: str,
    binding_scratch: PrebuiltBindingScratch,
    carried_bindings_table: str,
) -> None:
    """Truncate pre-committed membership scratch and drop binding scratch after a parallel carry failure."""
    if getattr(connection, "is_closed", lambda: False)():
        return

    async def _finish_cleanup() -> None:
        await connection.execute(f"TRUNCATE {stage_mem_rel}")
        await connection.execute(f"DROP TABLE IF EXISTS pg_temp.{_identifier(carried_bindings_table)}")
        await drop_binding_scratch_in_tx(connection, SimpleNamespace(binding_scratch=binding_scratch))
        if can_commit_phase(connection):
            await commit_phase(connection)
            await disable_coordinator_timeouts(connection)

    await drain_operation(_finish_cleanup(), preserve_cancellation=True)


async def _execute_parallel_carry_body(
    connection,
    plan: PredecessorFactoredCarryPlan,
    context: CarriedFactoredContext,
    stage_mem_rel: str,
    binding_scratch: PrebuiltBindingScratch,
    pool_factory,
) -> tuple[object, int, int, dict[int, TypedGraphMapping]]:
    """Pre-commit empty scratch tables, run 2-worker parallel heap copies, then validate and seed."""
    fresh_interner = context.interner_cls()
    async with connection.transaction():
        carried_bindings_rel, carried_bindings_table, _unused = await _prepare_carried_bindings_target(
            connection, binding_scratch
        )
        excluded_locs_rel = await _populate_excluded_locations(
            connection, plan.excluded_pred_records, scratch_schema=binding_scratch.schema_name
        )
    await commit_phase(connection)
    pred_ns = _identifier(plan.predecessor_schema)
    excl_filter = (
        f" WHERE NOT EXISTS (SELECT 1 FROM {excluded_locs_rel} e WHERE e.location_id = {{alias}}.location_id)"
        if excluded_locs_rel is not None
        else ""
    )
    try:
        await disable_coordinator_timeouts(connection)
        worker_results = await _run_parallel_carry_workers(
            pool_factory, pred_ns, stage_mem_rel, carried_bindings_rel, excl_filter
        )
        if worker_results is not None:
            await commit_phase(connection)
            await disable_coordinator_timeouts(connection)
        async with connection.transaction():
            if worker_results is not None:
                if excluded_locs_rel is not None:
                    await connection.execute(f"DROP TABLE IF EXISTS {excluded_locs_rel}")
                copied_bindings, seeded_count = await _validate_and_seed_carried_results(
                    connection, plan, stage_mem_rel, worker_results[0], worker_results[1], fresh_interner
                )
            else:
                copied_bindings, seeded_count = await _copy_carried_heaps_and_seed(
                    connection, plan, stage_mem_rel, carried_bindings_rel, excluded_locs_rel, fresh_interner
                )
            carried_by_idx = await _build_carried_mappings(connection, plan, context, carried_bindings_table)
        return fresh_interner, copied_bindings, seeded_count, carried_by_idx
    except BaseException:
        await _cleanup_committed_parallel_carry(connection, stage_mem_rel, binding_scratch, carried_bindings_table)
        raise


async def _execute_sequential_carry_body(
    connection,
    plan: PredecessorFactoredCarryPlan,
    context: CarriedFactoredContext,
    stage_mem_rel: str,
    binding_scratch: PrebuiltBindingScratch | None,
) -> tuple[object, int, int, dict[int, TypedGraphMapping], str | None]:
    """Run carried membership and binding copies inside one fail-closed savepoint."""
    async with connection.transaction():
        fresh_interner = context.interner_cls()
        excluded_locs_rel = await _populate_excluded_locations(connection, plan.excluded_pred_records)
        (
            carried_bindings_rel,
            carried_bindings_table,
            returned_temp_bindings_rel,
        ) = await _prepare_carried_bindings_target(connection, binding_scratch)
        copied_bindings, seeded_count = await _copy_carried_heaps_and_seed(
            connection, plan, stage_mem_rel, carried_bindings_rel, excluded_locs_rel, fresh_interner
        )
        carried_by_idx = await _build_carried_mappings(connection, plan, context, carried_bindings_table)
        return fresh_interner, copied_bindings, seeded_count, carried_by_idx, returned_temp_bindings_rel


async def _record_carry_completion(
    plan: PredecessorFactoredCarryPlan,
    context: CarriedFactoredContext,
    binding_scratch: PrebuiltBindingScratch | None,
    metrics_by_name: dict[str, int],
    started: float,
) -> None:
    """Stamp predecessor metadata, advance progress counters, and log carry substep metrics."""
    _stamp_carried_predecessor_scratch(binding_scratch, plan)
    for _ in range(metrics_by_name["carried_graphs"]):
        await network_source_mapped()
    log_substep_elapsed("factored_predecessor_carry", time.monotonic() - started, metrics=metrics_by_name)


async def execute_predecessor_factored_carry(
    connection, plan: PredecessorFactoredCarryPlan, context: CarriedFactoredContext
) -> CarriedFactoredResult | None:
    """Carry unchanged source_ids directly inside PostgreSQL across 2 parallel workers or a fail-closed savepoint."""
    if not (
        hasattr(context.interner_cls, "feed_seeded_sets_copy_bytes")
        and hasattr(context.interner_cls, "finish_seeded_sets")
    ):
        return None
    started = time.monotonic()
    binding_scratch = await acquire_empty_binding_scratch(connection)
    stage_mem_rel = f"{_identifier(context.membership_schema)}.{_identifier(context.membership_target)}"
    pool_factory = current_worker_pool_factory()
    use_parallel_workers = (
        binding_scratch is not None
        and context.membership_schema != "pg_temp"
        and can_commit_phase(connection)
        and pool_factory is not None
    )
    returned_temp_bindings_rel: str | None = None
    try:
        if use_parallel_workers:
            fresh_interner, copied_bindings, seeded_count, carried_by_idx = await _execute_parallel_carry_body(
                connection, plan, context, stage_mem_rel, binding_scratch, pool_factory
            )
        else:
            (
                fresh_interner,
                copied_bindings,
                seeded_count,
                carried_by_idx,
                returned_temp_bindings_rel,
            ) = await _execute_sequential_carry_body(connection, plan, context, stage_mem_rel, binding_scratch)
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
    metrics_by_name = {
        "carried_graphs": len(carried_by_idx),
        "delta_graphs": len(context.inputs) - len(carried_by_idx),
        "carried_rows": plan.expected_carried_rows,
        "carried_bindings": copied_bindings,
        "seeded_sets": seeded_count,
        "scratch": int(binding_scratch is not None),
        "parallel": int(use_parallel_workers),
    }
    await _record_carry_completion(plan, context, binding_scratch, metrics_by_name, started)
    return CarriedFactoredResult(
        carried_mappings_by_index=carried_by_idx,
        carried_source_ids=plan.carried_source_ids,
        interner=fresh_interner,
        binding_scratch=binding_scratch,
        carried_bindings_relation=returned_temp_bindings_rel,
    )

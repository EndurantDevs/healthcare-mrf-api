# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Set-based and incremental reference-closure queries over compact-v2 candidate storage."""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Iterable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from process import provider_directory_compact_payload as compact_payload
from process import provider_directory_compact_reader as compact_reader
from process import provider_directory_compact_source_storage as compact_layout
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_generic_source_policy as policy_scope
from process import provider_directory_generic_source_storage as storage
from process.provider_directory_role_merge import is_role_repeat_source
from process.provider_directory_stage2_progress import elapsed_seconds, emit_stage2_progress

_LOGGER = logging.getLogger(__name__)
_FIELD_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_TYPE_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")
_TOKENIZED_FIELDS_BY_NAME = {
    "network_refs": ("network_field_state", "network_set_id"),
    "healthcare_service_refs": ("service_field_state", "service_set_id"),
}
_CLOSURE_WORK_MEM = "256MB"
_VERIFY_ID_BATCH = 4096


@dataclass(frozen=True)
class ReferenceClosureWatermark:
    """Committed input batch ceiling, reset map, and field signature from the previous closure pass."""

    ordinal: int
    resets: dict[str, int]
    fields_signature: tuple[tuple[str, tuple[tuple[str, tuple[str, ...]], ...]], ...] = ()


@dataclass(frozen=True)
class _ClosureScanContext:
    """Shared scan bounds and compact-v2 table handles for one closure pass."""

    connection: Any
    tables: compact_payload.CompactPayloadTables
    directory: Any
    dataset_id: str
    current_ordinal: int
    star_reset: int
    resets_by_type: dict[str, int]
    resets_json: str
    is_delta: bool
    uses_latest_merge: bool
    watermark_ordinal: int


def _fields_signature(
    normalized_by_source: Mapping[str, Mapping[str, tuple[str, ...]]],
) -> tuple[tuple[str, tuple[tuple[str, tuple[str, ...]], ...]], ...]:
    return tuple(
        (
            source_type,
            tuple(
                (target_type, tuple(sorted(field_names)))
                for target_type, field_names in sorted(targets_by_name.items())
            ),
        )
        for source_type, targets_by_name in sorted(normalized_by_source.items())
    )


def _normalized_resets(resets_by_type: Mapping[str, Any]) -> dict[str, int]:
    return {str(family_key): int(cutoff) for family_key, cutoff in resets_by_type.items()}


def _is_compact_v2_binding(binding_by_field: Mapping[str, Any]) -> bool:
    return (
        binding_by_field.get("contract") == storage.NAMED_COMPACT_CONTRACT
        and binding_by_field.get("payload_format") == compact_payload.COMPACT_V2_FORMAT
        and compact_reader.is_compact_resource_view(binding_by_field, "resource_input")
    )


def _validated_fields_by_source(
    directory: Any,
    fields_by_source: Mapping[str, Mapping[str, tuple[str, ...]]],
) -> dict[str, dict[str, tuple[str, ...]]]:
    normalized_by_source: dict[str, dict[str, tuple[str, ...]]] = {}
    linked_types = set(directory.LINKED_RESOURCE_TYPES)
    for source_type, fields_by_target in fields_by_source.items():
        storage._require(
            type(source_type) is str and _TYPE_NAME_RE.fullmatch(source_type) is not None,
            "family_scope_changed",
        )
        cleaned_by_target: dict[str, tuple[str, ...]] = {}
        for target_type, field_names in fields_by_target.items():
            storage._require(
                type(target_type) is str
                and _TYPE_NAME_RE.fullmatch(target_type) is not None
                and target_type in linked_types,
                "family_scope_changed",
            )
            cleaned_fields = tuple(dict.fromkeys(field_names))
            for field_name in cleaned_fields:
                storage._require(
                    type(field_name) is str and _FIELD_NAME_RE.fullmatch(field_name) is not None,
                    "link_scope_changed",
                )
            if cleaned_fields:
                cleaned_by_target[target_type] = cleaned_fields
        if cleaned_by_target:
            normalized_by_source[source_type] = cleaned_by_target
    return normalized_by_source


@asynccontextmanager
async def _locked_candidate_families(directory: Any, dataset_id: str, families: Iterable[str]):
    """Lock the candidate header and sorted families once under the source owner scope."""
    sorted_families = sorted({storage._resource_family(family) for family in families})
    storage._require(bool(sorted_families), "family_scope_changed")
    async with policy_scope.source_transaction(directory.db):
        candidate = await storage.resolve_existing_source_candidate(directory.db, directory, dataset_id)
        allowed_families = set(candidate.selected_resources) | set(
            candidate.identity["metadata"].get("proof_resource_scope", ())
        )
        storage._require(set(sorted_families).issubset(allowed_families), "family_scope_changed")
        async with policy_scope.source_owner_transaction(directory.db) as publisher:
            connection, policy = publisher.connection, publisher.policy
            await storage._locked(
                connection, policy, candidate.identity, phases=("loading", "prepared"), lock="KEY SHARE"
            )
            for family in sorted_families:
                await storage._lock_resource_family(connection, policy, dataset_id, family)
            binding_by_field = await storage._locked(
                connection, policy, candidate.identity, phases=("loading", "prepared"), lock="KEY SHARE"
            )
            await storage._verify_tables(connection, policy, binding_by_field)
            yield connection, policy, candidate, binding_by_field


async def source_family_distinct_counts(
    directory: Any,
    dataset_id: str,
    resource_types: Iterable[str],
) -> dict[str, int] | None:
    """Count distinct active logical IDs directly on compact-v2 storage, or return None to fall back."""
    requested_types = tuple(dict.fromkeys(resource_types))
    if not requested_types:
        return {}
    storage._require(
        all(type(rt) is str and bool(rt) and not rt.startswith("LU:") for rt in requested_types),
        "family_scope_changed",
    )
    async with _locked_candidate_families(directory, dataset_id, requested_types) as (
        connection,
        policy,
        candidate,
        binding_by_field,
    ):
        source_ids = candidate.identity.get("metadata", {}).get("source_ids")
        if is_role_repeat_source(source_ids) or not _is_compact_v2_binding(binding_by_field):
            return None
        relation = storage_relation(policy.schema, binding_by_field["tables"]["resource_aliases"]["name"])
        resets_by_type = binding_by_field["resets"]
        count_records = await connection.fetch(
            f'SELECT resource_type, count(DISTINCT resource_id COLLATE "C") AS distinct_count '
            f"FROM {relation} "
            'WHERE dataset_id=$1 AND resource_type COLLATE "C"=ANY($2::text[]) AND batch_ordinal<=$5 '
            "AND batch_ordinal>greatest($3::bigint,coalesce(($4::jsonb->>resource_type)::bigint,0)) "
            "GROUP BY resource_type",
            dataset_id,
            list(requested_types),
            int(resets_by_type.get("*", 0)),
            json.dumps(resets_by_type),
            int(binding_by_field["ordinal"]),
        )
    counts_by_type = dict.fromkeys(requested_types, 0)
    for count_entry in count_records:
        distinct_total = int(count_entry["distinct_count"])
        storage._require(0 <= distinct_total < 2**63, "resource_count_invalid")
        counts_by_type[str(count_entry["resource_type"])] = distinct_total
    return counts_by_type


def _simple_id_expr(target_expr: str, ref_expr: str) -> str:
    """Extract ASCII relative or single-occurrence absolute URL IDs matching _reference_resource_key."""
    tail_expr = f"regexp_replace({ref_expr}, '^.*/' || {target_expr} || '/', '')"
    return (
        "CASE "
        f"WHEN {ref_expr} ~ ('\\A' || {target_expr} || '/[A-Za-z0-9._-]+\\Z') "
        f"THEN substr({ref_expr}, length({target_expr}) + 2) "
        f"WHEN {ref_expr} ~ ('\\Ahttps?://[A-Za-z0-9.:-]+(?:/[A-Za-z0-9._-]+)*/' "
        f"|| {target_expr} || '/[A-Za-z0-9._-]+\\Z') "
        f"AND strpos({ref_expr}, '/' || {target_expr} || '/') = "
        f"length({ref_expr}) - length({tail_expr}) - length({target_expr}) - 1 "
        f"THEN {tail_expr} "
        "ELSE NULL END"
    )


def _classified_anti_join_sql(aliases_rel: str) -> str:
    """Return unverified non-simple refs and SQL-anti-joined missing simple refs."""
    simple_expr = _simple_id_expr("target_type", "ref")
    return (
        "classified AS MATERIALIZED ("
        f"SELECT target_type, ref, {simple_expr} AS simple_id FROM distinct_refs"
        ") "
        "SELECT c.target_type, c.ref, NULL::text AS simple_id "
        "FROM classified c WHERE c.simple_id IS NULL "
        "UNION ALL "
        "SELECT c.target_type, c.ref, c.simple_id "
        "FROM classified c "
        "WHERE c.simple_id IS NOT NULL AND NOT EXISTS ("
        f"SELECT 1 FROM {aliases_rel} t "
        "WHERE t.dataset_id=$1 "
        'AND t.resource_type COLLATE "C"=c.target_type COLLATE "C" '
        'AND t.resource_id COLLATE "C"=c.simple_id COLLATE "C" '
        "AND t.batch_ordinal>greatest($5::bigint,coalesce(($6::jsonb->>t.resource_type)::bigint,0)) "
        "AND t.batch_ordinal<=$4)"
    )


def _alias_scope_cte(aliases_rel: str, select_cols: str, *, uses_latest_merge: bool) -> str:
    base_where = (
        f"FROM {aliases_rel} a "
        'WHERE a.dataset_id=$1 AND a.resource_type COLLATE "C"=$2::text COLLATE "C" '
        "AND a.batch_ordinal>$3 AND a.batch_ordinal<=$4"
    )
    if uses_latest_merge:
        return (
            'WITH latest_aliases AS (SELECT DISTINCT ON (a.resource_id COLLATE "C") '
            f"{select_cols} {base_where} "
            'ORDER BY a.resource_id COLLATE "C" DESC, a.batch_ordinal DESC, a.row_ordinal DESC)'
        )
    return f"WITH latest_aliases AS (SELECT {select_cols} {base_where})"


def _body_missing_refs_sql(
    aliases_rel: str,
    shared_bodies_rel: str,
    fields_by_target: Mapping[str, tuple[str, ...]],
    *,
    uses_latest_merge: bool,
) -> str:
    """Decode each referenced shared-body TOAST block once and anti-join extracted references."""
    unique_fields = tuple(dict.fromkeys(field_name for fields in fields_by_target.values() for field_name in fields))
    record_cols = ",".join(f"{storage_identifier(field_name)} json" for field_name in unique_fields)
    value_pairs = ",".join(
        f"('{target_type}', rec.{storage_identifier(field_name)})"
        for target_type, fields in fields_by_target.items()
        for field_name in fields
    )
    alias_cte = _alias_scope_cte(
        aliases_rel, "a.shared_block_ordinal, a.shared_body_ordinal", uses_latest_merge=uses_latest_merge
    )
    return (
        f"{alias_cte}, block_slots AS ("
        "SELECT shared_block_ordinal, array_agg(DISTINCT shared_body_ordinal) AS slot_ords "
        "FROM latest_aliases GROUP BY shared_block_ordinal"
        "), raw_refs AS ("
        "SELECT f.target_type, "
        "CASE json_typeof(item.val) WHEN 'string' THEN item.val #>> '{}' ELSE item.val::text END AS ref "
        "FROM block_slots bs "
        f"JOIN {shared_bodies_rel} sb "
        "ON sb.dataset_id=$1 AND sb.shared_block_ordinal=bs.shared_block_ordinal "
        "CROSS JOIN LATERAL unnest(bs.slot_ords) AS slot(ord) "
        f"CROSS JOIN LATERAL json_to_record((sb.bodies[slot.ord + 1])::json) AS rec({record_cols}) "
        f"CROSS JOIN LATERAL (VALUES {value_pairs}) AS f(target_type, field_val) "
        "CROSS JOIN LATERAL ("
        "SELECT item_val AS val FROM json_array_elements("
        "CASE json_typeof(f.field_val) "
        "WHEN 'array' THEN f.field_val "
        "WHEN 'string' THEN json_build_array(f.field_val) "
        "ELSE '[]'::json END"
        ") AS item_val WHERE json_typeof(item_val)<>'null'"
        ") AS item "
        "WHERE f.field_val IS NOT NULL"
        "), distinct_refs AS ("
        "SELECT DISTINCT target_type, ref FROM raw_refs WHERE btrim(ref)<>''"
        "), " + _classified_anti_join_sql(aliases_rel)
    )


def _tokenized_missing_refs_sql(
    aliases_rel: str,
    ref_sets_rel: str,
    tokens_rel: str,
    state_col: str,
    set_id_col: str,
    target_type: str,
    *,
    uses_latest_merge: bool,
) -> str:
    """Resolve each distinct tokenized reference set once instead of per-row LATERAL lookups."""
    alias_cte = _alias_scope_cte(
        aliases_rel, f"a.{state_col} AS field_state, a.{set_id_col} AS set_id", uses_latest_merge=uses_latest_merge
    )
    return (
        f"{alias_cte}, used_sets AS ("
        "SELECT DISTINCT set_id FROM latest_aliases WHERE field_state=2 AND set_id IS NOT NULL"
        "), used_tokens AS ("
        "SELECT DISTINCT u.token_id FROM used_sets us "
        f"JOIN {ref_sets_rel} s ON s.dataset_id=$1 AND s.set_id=us.set_id "
        "CROSS JOIN LATERAL unnest(s.token_ids) AS u(token_id)"
        "), distinct_refs AS ("
        f"SELECT DISTINCT '{target_type}'::text AS target_type, t.reference_text AS ref "
        "FROM used_tokens ut "
        f"JOIN {tokens_rel} t ON t.dataset_id=$1 AND t.token_id=ut.token_id "
        "WHERE btrim(t.reference_text)<>''"
        "), " + _classified_anti_join_sql(aliases_rel)
    )


async def _delta_source_types(
    connection: Any,
    aliases_rel: str,
    dataset_id: str,
    source_types: list[str],
    after_ordinal: int,
    current_ordinal: int,
) -> list[str]:
    fetched_rows = await connection.fetch(
        f"SELECT DISTINCT resource_type FROM {aliases_rel} "
        "WHERE dataset_id=$1 AND batch_ordinal>$2 AND batch_ordinal<=$3 "
        'AND resource_type COLLATE "C"=ANY($4::text[])',
        dataset_id,
        after_ordinal,
        current_ordinal,
        source_types,
    )
    present_types = {str(fetched["resource_type"]) for fetched in fetched_rows}
    return [source_type for source_type in source_types if source_type in present_types]


async def _filter_unacquired_ids(
    connection: Any,
    aliases_rel: str,
    dataset_id: str,
    target_type: str,
    candidate_ids: set[str],
    *,
    target_cutoff: int,
    current_ordinal: int,
) -> set[str]:
    """Return candidate_ids absent from active target observations."""
    ordered_ids = sorted(candidate_ids)
    present_ids: set[str] = set()
    for offset in range(0, len(ordered_ids), _VERIFY_ID_BATCH):
        id_chunk = ordered_ids[offset : offset + _VERIFY_ID_BATCH]
        fetched_rows = await connection.fetch(
            f"SELECT DISTINCT resource_id FROM {aliases_rel} "
            'WHERE dataset_id=$1 AND resource_type COLLATE "C"=$2::text COLLATE "C" '
            'AND resource_id COLLATE "C"=ANY($3::text[]) '
            "AND batch_ordinal>$4 AND batch_ordinal<=$5",
            dataset_id,
            target_type,
            id_chunk,
            target_cutoff,
            current_ordinal,
        )
        present_ids.update(str(fetched["resource_id"]) for fetched in fetched_rows)
    return candidate_ids - present_ids


def _collect_candidate_rows(
    directory: Any,
    candidate_rows: Iterable[Mapping[str, Any]],
    missing_keys: set[tuple[str, str]],
    verify_ids_by_type: dict[str, set[str]],
) -> None:
    for candidate_row in candidate_rows:
        target_type = str(candidate_row["target_type"])
        resolved_key = directory._reference_resource_key(candidate_row["ref"], target_type)
        if resolved_key is None:
            continue
        simple_id = candidate_row["simple_id"]
        if simple_id is not None and resolved_key[1] == simple_id:
            missing_keys.add(resolved_key)
        else:
            verify_ids_by_type.setdefault(target_type, set()).add(resolved_key[1])


async def _scan_source_type_missing(
    scan_ctx: _ClosureScanContext,
    source_type: str,
    fields_by_target: Mapping[str, tuple[str, ...]],
    missing_keys: set[tuple[str, str]],
    verify_ids_by_type: dict[str, set[str]],
) -> None:
    base_cutoff = max(scan_ctx.star_reset, int(scan_ctx.resets_by_type.get(source_type, 0)))
    source_lower = max(base_cutoff, scan_ctx.watermark_ordinal) if scan_ctx.is_delta else base_cutoff
    aliases_rel = scan_ctx.tables.relation("aliases")
    settings_by_name = (
        {"work_mem": _CLOSURE_WORK_MEM}
        if scan_ctx.is_delta
        else {"work_mem": _CLOSURE_WORK_MEM, "enable_nestloop": "off"}
    )
    query_args = (
        scan_ctx.dataset_id,
        source_type,
        source_lower,
        scan_ctx.current_ordinal,
        scan_ctx.star_reset,
        scan_ctx.resets_json,
    )
    async with compact_v2._local_settings(scan_ctx.connection, **settings_by_name):
        body_sql = _body_missing_refs_sql(
            aliases_rel,
            scan_ctx.tables.relation("shared_bodies"),
            fields_by_target,
            uses_latest_merge=scan_ctx.uses_latest_merge,
        )
        _collect_candidate_rows(
            scan_ctx.directory,
            await scan_ctx.connection.fetch(body_sql, *query_args),
            missing_keys,
            verify_ids_by_type,
        )
        for target_type, field_names in fields_by_target.items():
            for field_name in field_names:
                token_cols = _TOKENIZED_FIELDS_BY_NAME.get(field_name)
                if token_cols is None:
                    continue
                token_sql = _tokenized_missing_refs_sql(
                    aliases_rel,
                    scan_ctx.tables.relation("reference_sets"),
                    scan_ctx.tables.relation("reference_tokens"),
                    token_cols[0],
                    token_cols[1],
                    target_type,
                    uses_latest_merge=scan_ctx.uses_latest_merge,
                )
                _collect_candidate_rows(
                    scan_ctx.directory,
                    await scan_ctx.connection.fetch(token_sql, *query_args),
                    missing_keys,
                    verify_ids_by_type,
                )


async def _run_closure_queries(
    scan_ctx: _ClosureScanContext,
    source_types: list[str],
    fields_by_source: Mapping[str, Mapping[str, tuple[str, ...]]],
) -> list[tuple[str, str]]:
    """Run per-source-type anti-join queries and batch-verify any non-simple references."""
    missing_keys: set[tuple[str, str]] = set()
    verify_ids_by_type: dict[str, set[str]] = {}
    mode_label = "delta" if scan_ctx.is_delta else "full"
    for source_type in source_types:
        await emit_stage2_progress(f"reference_closure:{mode_label}:{source_type}")
        await _scan_source_type_missing(
            scan_ctx, source_type, fields_by_source[source_type], missing_keys, verify_ids_by_type
        )
    aliases_rel = scan_ctx.tables.relation("aliases")
    for target_type, candidate_ids in verify_ids_by_type.items():
        target_cutoff = max(scan_ctx.star_reset, int(scan_ctx.resets_by_type.get(target_type, 0)))
        absent_ids = await _filter_unacquired_ids(
            scan_ctx.connection,
            aliases_rel,
            scan_ctx.dataset_id,
            target_type,
            candidate_ids,
            target_cutoff=target_cutoff,
            current_ordinal=scan_ctx.current_ordinal,
        )
        missing_keys.update((target_type, resource_id) for resource_id in absent_ids)
    return sorted(missing_keys)


async def _build_scan_plan(
    connection: Any,
    policy: Any,
    directory: Any,
    candidate: Any,
    binding_by_field: Mapping[str, Any],
    normalized_by_source: Mapping[str, Mapping[str, tuple[str, ...]]],
    watermark: ReferenceClosureWatermark | None,
) -> tuple[_ClosureScanContext | None, list[str], ReferenceClosureWatermark]:
    from process import provider_directory_generic_source_completion as generic_completion

    dataset_id = str(candidate.dataset_id)
    current_ordinal = int(binding_by_field["ordinal"])
    resets_by_type = _normalized_resets(binding_by_field["resets"])
    fields_sig = _fields_signature(normalized_by_source)
    next_watermark = ReferenceClosureWatermark(
        ordinal=current_ordinal, resets=resets_by_type, fields_signature=fields_sig
    )
    is_delta = (
        watermark is not None
        and watermark.resets == resets_by_type
        and watermark.fields_signature == fields_sig
        and 0 <= watermark.ordinal <= current_ordinal
    )
    if is_delta and watermark is not None and current_ordinal == watermark.ordinal:
        return None, [], next_watermark
    tables = compact_layout.payload_tables(policy, binding_by_field["tables"])
    source_types = (
        await _delta_source_types(
            connection,
            tables.relation("aliases"),
            dataset_id,
            list(normalized_by_source),
            watermark.ordinal,
            current_ordinal,
        )
        if is_delta and watermark is not None
        else list(normalized_by_source)
    )
    if not source_types:
        return None, [], next_watermark
    uses_latest_merge = bool(generic_completion._uses_latest_observation_merge(directory, candidate))
    scan_ctx = _ClosureScanContext(
        connection=connection,
        tables=tables,
        directory=directory,
        dataset_id=dataset_id,
        current_ordinal=current_ordinal,
        star_reset=int(resets_by_type.get("*", 0)),
        resets_by_type=resets_by_type,
        resets_json=json.dumps(resets_by_type),
        is_delta=is_delta,
        uses_latest_merge=uses_latest_merge,
        watermark_ordinal=watermark.ordinal if is_delta and watermark is not None else 0,
    )
    return scan_ctx, source_types, next_watermark


async def source_missing_reference_ids(
    directory: Any,
    dataset_id: str,
    fields_by_source: Mapping[str, Mapping[str, tuple[str, ...]]],
    *,
    watermark: ReferenceClosureWatermark | None = None,
) -> tuple[list[tuple[str, str]], ReferenceClosureWatermark] | None:
    """Find missing reference keys via set-based SQL on compact-v2 storage, or return None to fall back."""
    normalized_by_source = _validated_fields_by_source(directory, fields_by_source)
    if not normalized_by_source:
        return [], watermark or ReferenceClosureWatermark(0, {})
    target_types = sorted(
        {target_name for map_by_target in normalized_by_source.values() for target_name in map_by_target}
    )
    started_monotonic = time.monotonic()
    async with _locked_candidate_families(directory, dataset_id, [*normalized_by_source, *target_types]) as (
        connection,
        policy,
        candidate,
        binding_by_field,
    ):
        source_ids = candidate.identity.get("metadata", {}).get("source_ids")
        if is_role_repeat_source(source_ids) or not _is_compact_v2_binding(binding_by_field):
            return None
        scan_ctx, source_types, next_watermark = await _build_scan_plan(
            connection, policy, directory, candidate, binding_by_field, normalized_by_source, watermark
        )
        if scan_ctx is None:
            _LOGGER.info(
                "Reference closure delta scan skipped dataset_id=%s ordinal=%s elapsed=%.2fs",
                dataset_id,
                next_watermark.ordinal,
                elapsed_seconds(started_monotonic),
            )
            return [], next_watermark
        ordered_missing = await _run_closure_queries(scan_ctx, source_types, normalized_by_source)
    _LOGGER.info(
        "Reference closure %s scan dataset_id=%s ordinal=%s sources=%s missing=%s elapsed=%.2fs",
        "delta" if scan_ctx.is_delta else "full",
        dataset_id,
        next_watermark.ordinal,
        len(source_types),
        len(ordered_missing),
        elapsed_seconds(started_monotonic),
    )
    return ordered_missing, next_watermark


__all__ = [
    "ReferenceClosureWatermark",
    "source_family_distinct_counts",
    "source_missing_reference_ids",
]

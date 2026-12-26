# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Incremental predecessor carry-forward and dirty-network recomputation for v2 network_stats."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import asyncpg

from process.network_compact_address_origin import address_artifact_data
from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, compact_identifier
from process.network_geo_search import TABLE as GEO_SEARCH_TABLE
from process.network_geo_search import geo_search_receipt
from process.network_geo_search_delta import (
    GeoDeltaPredecessorContext,
    custom_office_diff_lks_sql,
    read_geo_ref_generations,
    validate_ref_generations_summary,
)
from process.network_geo_search_loo import _read_npi_generation_key
from process.network_geo_search_parallel import current_initial_index_waiter, table_column_signature
from process.network_membership_validation import _json_object
from process.network_phase_transactions import (
    commit_phase_delta,
    disable_coordinator_timeouts,
    fetch_parallel_val,
    phase_address_heap,
)
from process.network_provider_only_projection import TABLE_NAME as PROVIDER_ONLY_TABLE
from process.network_stats_contract import (
    DIM_TABLE,
    SPECIALTY_TABLE,
    STATE_SPECIALTY_TABLE,
    STATE_TABLE,
    STATS_TABLE_ORDER,
    SUMMARY_TABLE,
    network_stats_receipt,
)
from process.network_stats_native import (
    DirectBatchOptions,
    DirectStatsHooks,
    copy_stats_stream,
    enrich_candidate_npis,
    has_indexed_v2_native_methods,
    insert_missing_fallback_dim,
    office_indexed_v2_stream_sql,
    populate_specialty_dim_nucc_only,
    run_direct_native_batches,
)
from process.network_stats_sql import (
    DIRTY_NETWORKS_STAGE,
    DIRTY_OFFICES_STAGE,
    STAGE_TABLES,
    TAX_MAP_STAGE,
    create_stats_tables_sql,
    fallback_dim_and_map_sql,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

_LOGGER = logging.getLogger(__name__)
STATS_DELTA_CHAIN_MAX_DEPTH = 16
_DIRTY_EDGE_BAILOUT_FLOOR = 500_000
_DIRTY_EDGE_BAILOUT_RATIO = 0.35
_DIRTY_OFFICE_PKEY_PROBE_MAX = 50_000
_DATA_TABLES: tuple[str, ...] = (SUMMARY_TABLE, STATE_TABLE, SPECIALTY_TABLE, STATE_SPECIALTY_TABLE)
_VALID_PO_NPI_PRED = (
    "provider_system = 'npi' AND provider_id IS NOT NULL "
    "AND octet_length(provider_id) BETWEEN 1 AND 18 AND ltrim(provider_id, '0123456789') = ''"
)


class _StatsDeltaFallback(Exception):
    """Fail-closed signal to clean up delta state and rebuild network_stats from scratch."""


@dataclass(frozen=True, slots=True)
class StatsRefState:
    """Logical NPPES/NUCC presence and generation markers observed for one stats build."""

    ref_presence: list[bool]
    npi_generation_table: str | None
    npi_input: dict[str, object] | None
    nucc_refs_by_importer: dict[str, list[object]]


@dataclass(frozen=True, slots=True)
class _VerifiedStatsPredecessor:
    """Validated published predecessor relations and reference markers for stats carry-forward."""

    schema_name: str
    geo_table: str
    slice_ref_table: str
    office_dict_table: str
    po_table: str
    custom_relation: CompactAddressRelation | None
    ref_presence: list[bool]
    npi_input: dict[str, object] | None
    nucc_refs_by_importer: dict[str, list[object]]
    chain_depth: int
    has_po_table_proven_absent: bool = False


@dataclass(frozen=True, slots=True)
class StatsDeltaOptions:
    """Predecessor context, readiness accumulator, and edge budget for incremental stats builds."""

    predecessor_context: GeoDeltaPredecessorContext | None
    readiness_extras: dict[str, object] | None
    edge_budget: int
    hooks: DirectStatsHooks


@dataclass(frozen=True, slots=True)
class _StatsDeltaPlan:
    """Dirty network metrics and carry-forward counts prepared prior to dirty recomputation."""

    dirty_network_count: int
    curr_active_networks: int
    carried_summary_rows: int
    has_curr_po: bool
    dirty_slice_counts_by_net: dict[int, int]


def _qualified(schema_name: str, table_name: str) -> str:
    return compact_identifier(schema_name) + "." + compact_identifier(table_name)


def _is_valid_npi_input(value: object) -> bool:
    return (
        type(value) is dict
        and set(value) == {"origin_lineage_id", "origin_generation", "published_at"}
        and type(value["origin_lineage_id"]) is str
        and type(value["origin_generation"]) is int
        and type(value["published_at"]) is str
    )


def _filter_nucc_ref_generations(refs_by_importer: Mapping[str, list[object]]) -> dict[str, list[object]]:
    entry = refs_by_importer.get("nucc")
    return {"nucc": list(entry)} if entry is not None else {}


async def read_stats_nucc_generations(connection: Any, base_schema: str) -> dict[str, list[object]]:
    """Read published logical NUCC reference-family generation markers when readable."""
    refs_by_importer = await read_geo_ref_generations(connection, base_schema)
    return _filter_nucc_ref_generations(refs_by_importer)


async def read_stats_ref_state(
    connection: Any, layout: CompactNetworkLayout, resolve_reference_relation
) -> StatsRefState:
    """Inspect current NPPES/NUCC table availability and logical generation markers."""
    npi_rel = await resolve_reference_relation(connection, layout, "npi")
    npi_tax_rel = await resolve_reference_relation(connection, layout, "npi_taxonomy")
    nucc_rel = await resolve_reference_relation(connection, layout, "nucc_taxonomy")
    npi_gen_table = await resolve_reference_relation(connection, layout, "npi_result_generation")
    npi_input = (
        await _read_npi_generation_key(connection, npi_gen_table)
        if (npi_rel is not None or npi_tax_rel is not None) and npi_gen_table is not None
        else None
    )
    pinned_base = await phase_address_heap(connection, layout.base)
    nucc_refs_by_importer = await read_stats_nucc_generations(connection, pinned_base.schema_name)
    return StatsRefState(
        ref_presence=[npi_rel is not None, npi_tax_rel is not None, nucc_rel is not None],
        npi_generation_table=npi_gen_table,
        npi_input=npi_input,
        nucc_refs_by_importer=nucc_refs_by_importer,
    )


def record_stats_readiness_extras(
    readiness_extras: dict[str, object] | None,
    *,
    chain_depth: int,
    ref_state: StatsRefState,
    verified_npi_input: dict[str, object] | None,
    has_consistent_nucc_refs: bool,
    has_provider_only_table: bool | None = None,
) -> None:
    """Persist logical stats delta chain depth and reference generation markers in serving_readiness."""
    if readiness_extras is None:
        return
    readiness_extras["network_stats_delta_chain_depth"] = int(chain_depth)
    readiness_extras["network_stats_ref_presence"] = list(ref_state.ref_presence)
    if has_provider_only_table is not None:
        readiness_extras["network_stats_has_po_table"] = bool(has_provider_only_table)
    if verified_npi_input is not None:
        readiness_extras["network_stats_npi_input"] = verified_npi_input
    if has_consistent_nucc_refs and ref_state.nucc_refs_by_importer:
        readiness_extras["network_stats_ref_generations"] = dict(ref_state.nucc_refs_by_importer)


def _parse_predecessor_ref_metadata(
    pred_candidate_by_field: Mapping[str, Any], pred_serving_by_field: Mapping[str, Any]
) -> tuple[list[bool], dict[str, object] | None, dict[str, list[object]]]:
    raw_presence = pred_serving_by_field.get("network_stats_ref_presence")
    if raw_presence is None:
        if "network_stats_delta_chain_depth" in pred_serving_by_field:
            raise _StatsDeltaFallback("predecessor_stats_ref_metadata_missing")
        try:
            pred_geo_by_field = geo_search_receipt(pred_candidate_by_field)
        except Exception:
            pred_geo_by_field = None
        if pred_geo_by_field is None or pred_geo_by_field.get("provider_facts_populated") is not True:
            raise _StatsDeltaFallback("predecessor_stats_ref_metadata_missing")
        raw_npi = pred_geo_by_field.get("npi_input")
        raw_refs = pred_serving_by_field.get("geo_search_ref_generations")
        presence_flags = [True, True, True]
    else:
        if (
            type(raw_presence) is not list
            or len(raw_presence) != 3
            or any(type(flag) is not bool for flag in raw_presence)
        ):
            raise _StatsDeltaFallback("predecessor_stats_ref_presence_invalid")
        presence_flags = list(raw_presence)
        raw_npi = pred_serving_by_field.get("network_stats_npi_input")
        raw_refs = pred_serving_by_field.get("network_stats_ref_generations")
    if raw_npi is not None and not _is_valid_npi_input(raw_npi):
        raise _StatsDeltaFallback("predecessor_stats_npi_input_invalid")
    validated_refs = validate_ref_generations_summary(raw_refs)
    if validated_refs is None:
        raise _StatsDeltaFallback("predecessor_stats_ref_generations_invalid")
    return presence_flags, raw_npi, _filter_nucc_ref_generations(validated_refs)


def _require_matching_address_and_sources(
    pred_candidate_by_field: Mapping[str, Any],
    pred_serving_by_field: Mapping[str, Any],
    ctx: GeoDeltaPredecessorContext,
) -> None:
    pred_artifact = pred_serving_by_field.get("address_artifact")
    if type(pred_artifact) is not dict:
        raise _StatsDeltaFallback("address_artifact_missing")
    try:
        if address_artifact_data(ctx.address_artifact_by_field) != address_artifact_data(pred_artifact):
            raise _StatsDeltaFallback("address_artifact_changed")
    except ValueError, TypeError, KeyError:
        raise _StatsDeltaFallback("address_artifact_invalid") from None
    pred_gens = _json_object(pred_candidate_by_field.get("source_generations")) or {}
    curr_ua = ctx.source_generations_by_key.get("unified_address")
    if not curr_ua or curr_ua != pred_gens.get("unified_address"):
        raise _StatsDeltaFallback("unified_address_generation_changed")
    if ctx.source_generations_by_key.get("em_provider_inputs") != pred_gens.get("em_provider_inputs"):
        raise _StatsDeltaFallback("em_provider_inputs_changed")


def _validate_predecessor_row(
    pred_candidate_by_field: Mapping[str, Any], copy_target: Any, ctx: GeoDeltaPredecessorContext
) -> _VerifiedStatsPredecessor:
    if (
        str(pred_candidate_by_field["dataset_id"]) != copy_target.dataset_id
        or str(pred_candidate_by_field["schema_id"]) != copy_target.schema_id
        or str(pred_candidate_by_field["producer_id"]) != copy_target.producer_id
        or str(pred_candidate_by_field["candidate_id"]) == str(copy_target.candidate_id)
        or str(pred_candidate_by_field["schema_name"]) == copy_target.schema_name
    ):
        raise _StatsDeltaFallback("predecessor_scope_mismatch")
    pred_validation = _json_object(pred_candidate_by_field.get("validation_json")) or {}
    pred_serving = pred_validation.get("serving_readiness")
    if (
        type(pred_serving) is not dict
        or pred_serving.get("slice_contract_version") != 2
        or pred_serving.get("office_dict_network_ids") is not True
    ):
        raise _StatsDeltaFallback("predecessor_contract_incompatible")
    pred_depth = pred_serving.get("network_stats_delta_chain_depth", 0)
    if type(pred_depth) is not int or not 0 <= pred_depth < STATS_DELTA_CHAIN_MAX_DEPTH:
        raise _StatsDeltaFallback("stats_delta_chain_depth_limit")
    try:
        pred_stats_receipt = network_stats_receipt(pred_candidate_by_field)
    except Exception:
        raise _StatsDeltaFallback("predecessor_stats_receipt_invalid") from None
    pred_schema = str(pred_candidate_by_field["schema_name"])
    expected_artifacts = [{"candidate_id": str(pred_candidate_by_field["candidate_id"]), "schema_name": pred_schema}]
    if pred_stats_receipt is None or pred_stats_receipt["input_layout"]["artifacts"] != expected_artifacts:
        raise _StatsDeltaFallback("predecessor_stats_receipt_incompatible")
    _require_matching_address_and_sources(pred_candidate_by_field, pred_serving, ctx)
    ref_presence, pred_npi_input, pred_nucc_refs = _parse_predecessor_ref_metadata(
        pred_candidate_by_field, pred_serving
    )
    pred_custom_doc = pred_stats_receipt["input_layout"].get("custom")
    pred_custom = (
        CompactAddressRelation(pred_custom_doc["schema_name"], pred_custom_doc["table_name"])
        if isinstance(pred_custom_doc, dict)
        else None
    )
    return _VerifiedStatsPredecessor(
        schema_name=pred_schema,
        geo_table=_qualified(pred_schema, GEO_SEARCH_TABLE),
        slice_ref_table=_qualified(pred_schema, "network_slice_ref"),
        office_dict_table=_qualified(pred_schema, "network_office_dict"),
        po_table=_qualified(pred_schema, PROVIDER_ONLY_TABLE),
        custom_relation=pred_custom,
        ref_presence=ref_presence,
        npi_input=pred_npi_input,
        nucc_refs_by_importer=pred_nucc_refs,
        chain_depth=pred_depth,
        has_po_table_proven_absent=(pred_serving.get("network_stats_has_po_table") is False),
    )


async def _resolve_verified_predecessor(
    connection: Any, copy_target: Any, layout: CompactNetworkLayout, ctx: GeoDeltaPredecessorContext
) -> _VerifiedStatsPredecessor:
    from process.network_serving_read import resolve_network_serving_manifest

    if (
        layout.slice_contract_version != 2
        or not layout.has_dict_network_ids
        or len(layout.artifacts) != 1
        or layout.artifacts[0].candidate_id != copy_target.candidate_id
        or layout.artifacts[0].schema_name != copy_target.schema_name
    ):
        raise _StatsDeltaFallback("layout_not_v2_self_owned_artifact")
    try:
        async with connection.transaction():
            pred_manifest = await resolve_network_serving_manifest(
                connection, generation_id=ctx.expected_head, control_schema=ctx.control_schema
            )
    except Exception as exc:
        raise _StatsDeltaFallback(f"predecessor_manifest_unavailable:{type(exc).__name__}") from None
    control_ns = compact_identifier(ctx.control_schema)
    pred_row = await connection.fetchrow(
        f"SELECT dataset_id,schema_id,producer_id,candidate_id,schema_name,state,source_generations,validation_json "
        f"FROM {control_ns}.network_membership_candidate WHERE candidate_id=$1 AND state='published'",
        UUID(pred_manifest.candidate_id),
    )
    if pred_row is None or pred_row["schema_name"] != pred_manifest.schema_name:
        raise _StatsDeltaFallback("predecessor_candidate_missing")
    return _validate_predecessor_row(dict(pred_row), copy_target, ctx)


async def _has_pred_po_after_locking(connection: Any, pred: _VerifiedStatsPredecessor) -> bool:
    """Lock predecessor serving and stats relations in ACCESS SHARE MODE and verify PO availability."""
    has_pred_po = bool(await connection.fetchval("SELECT to_regclass($1::text) IS NOT NULL", pred.po_table))
    if not has_pred_po and not pred.has_po_table_proven_absent:
        raise _StatsDeltaFallback("predecessor_po_table_missing")
    relations = [
        f"ONLY {pred.slice_ref_table}",
        f"ONLY {pred.office_dict_table}",
        f"ONLY {pred.geo_table}",
        *(f"ONLY {_qualified(pred.schema_name, tbl)}" for tbl in STATS_TABLE_ORDER),
    ]
    if has_pred_po:
        relations.append(f"ONLY {pred.po_table}")
    if pred.custom_relation is not None:
        relations.append(f"ONLY {_qualified(pred.custom_relation.schema_name, pred.custom_relation.table_name)}")
    try:
        async with connection.transaction():
            await connection.execute(f"LOCK TABLE {', '.join(relations)} IN ACCESS SHARE MODE")
    except (
        asyncpg.UndefinedTableError,
        asyncpg.InvalidSchemaNameError,
        asyncpg.InsufficientPrivilegeError,
        asyncpg.LockNotAvailableError,
    ):
        raise _StatsDeltaFallback("predecessor_relation_unavailable") from None
    if not has_pred_po:
        pred_summary = _qualified(pred.schema_name, SUMMARY_TABLE)
        has_po_counts = bool(
            await connection.fetchval(
                f"SELECT EXISTS (SELECT 1 FROM ONLY {pred_summary} WHERE provider_only_npi_count > 0)"
            )
        )
        if has_po_counts:
            raise _StatsDeltaFallback("predecessor_po_table_missing")
    return has_pred_po


def _verify_ref_state_compatibility(pred: _VerifiedStatsPredecessor, ref_state: StatsRefState) -> None:
    if ref_state.ref_presence != pred.ref_presence:
        raise _StatsDeltaFallback("reference_table_presence_changed")
    if not ref_state.ref_presence[2]:
        raise _StatsDeltaFallback("nucc_taxonomy_absent")
    if (ref_state.ref_presence[0] or ref_state.ref_presence[1]) and (
        pred.npi_input is None or ref_state.npi_input is None or ref_state.npi_input != pred.npi_input
    ):
        raise _StatsDeltaFallback("npi_generation_changed")
    if (
        "nucc" not in pred.nucc_refs_by_importer
        or "nucc" not in ref_state.nucc_refs_by_importer
        or ref_state.nucc_refs_by_importer != pred.nucc_refs_by_importer
    ):
        raise _StatsDeltaFallback("nucc_generation_changed")


async def _verify_schema_and_dim_parity(
    connection: Any,
    schema_name: str,
    layout: CompactNetworkLayout,
    pred: _VerifiedStatsPredecessor,
    hooks: DirectStatsHooks,
) -> None:
    """Verify county_fips, 5-table column signatures, DIM_TABLE bijection, and zero unknown geo codes."""
    curr_geo = _qualified(schema_name, GEO_SEARCH_TABLE)
    curr_ref = _qualified(schema_name, "network_slice_ref")
    if not (
        await hooks.has_column(connection, curr_ref, "content_sha256")
        and await hooks.has_column(connection, pred.slice_ref_table, "content_sha256")
    ):
        raise _StatsDeltaFallback("slice_ref_content_sha256_missing")
    has_curr_county = await hooks.has_column(connection, curr_geo, "county_fips")
    has_pred_county = await hooks.has_column(connection, pred.geo_table, "county_fips")
    if not (has_curr_county and has_pred_county):
        raise _StatsDeltaFallback("county_fips_column_missing")
    for tbl in STATS_TABLE_ORDER:
        if await table_column_signature(connection, _qualified(schema_name, tbl)) != await table_column_signature(
            connection, _qualified(pred.schema_name, tbl)
        ):
            raise _StatsDeltaFallback(f"stats_column_signature_differs:{tbl}")
    await populate_specialty_dim_nucc_only(connection, schema_name, layout, hooks.resolve_reference_relation)
    curr_dim = _qualified(schema_name, DIM_TABLE)
    pred_dim = _qualified(pred.schema_name, DIM_TABLE)
    missing_geo_codes = await fetch_parallel_val(
        connection,
        f"""SELECT COALESCE(array_agg(codes.code_int ORDER BY codes.code_int), ARRAY[]::integer[])
              FROM (
                  SELECT DISTINCT u.code_int
                    FROM ONLY {curr_geo} g
                    CROSS JOIN LATERAL unnest(g.taxonomy_array) AS u(code_int)
                   WHERE g.taxonomy_array IS NOT NULL
                     AND cardinality(g.taxonomy_array) > 0
                     AND u.code_int IS NOT NULL
                     AND u.code_int <> 0
              ) codes
              LEFT JOIN {curr_dim} d
                ON d.specialty_kind = 'taxonomy' AND d.taxonomy_int_code = codes.code_int
             WHERE d.specialty_id IS NULL""",
    )
    if missing_geo_codes:
        await insert_missing_fallback_dim(connection, schema_name, [int(code_int) for code_int in missing_geo_codes])
        _insert_fallback, insert_fallback_map = fallback_dim_and_map_sql(schema_name, curr_geo)
        await connection.execute(insert_fallback_map)
    has_dim_diff = bool(
        await connection.fetchval(
            f"SELECT EXISTS (SELECT * FROM {curr_dim} EXCEPT ALL SELECT * FROM ONLY {pred_dim}) "
            f"OR EXISTS (SELECT * FROM ONLY {pred_dim} EXCEPT ALL SELECT * FROM {curr_dim})"
        )
    )
    if has_dim_diff:
        raise _StatsDeltaFallback("specialty_dim_changed")


async def _dirty_networks_union_sql(
    connection: Any,
    schema_name: str,
    layout: CompactNetworkLayout,
    pred: _VerifiedStatsPredecessor,
    *,
    has_curr_po: bool,
    has_pred_po: bool,
) -> str:
    curr_ref = _qualified(schema_name, "network_slice_ref")
    curr_dict = _qualified(schema_name, "network_office_dict")
    curr_po = _qualified(schema_name, PROVIDER_ONLY_TABLE)
    arms = [
        f"""SELECT COALESCE(c.network_id, p.network_id) AS network_id
            FROM ONLY {curr_ref} c
            FULL OUTER JOIN ONLY {pred.slice_ref_table} p
              ON p.network_id = c.network_id AND p.office_bucket = c.office_bucket
           WHERE c.network_id IS NULL OR p.network_id IS NULL
              OR c.row_count IS DISTINCT FROM p.row_count
              OR c.content_sha256 IS DISTINCT FROM p.content_sha256"""
    ]
    custom_diff_arms = await custom_office_diff_lks_sql(connection, pred.custom_relation, layout.custom)
    for diff_arm in custom_diff_arms:
        for dict_sql in (pred.office_dict_table, curr_dict):
            arms.append(
                f"SELECT u.network_id FROM ({diff_arm}) c "
                f"JOIN ONLY {dict_sql} d ON d.location_key = c.location_key "
                f"CROSS JOIN LATERAL unnest(d.network_ids) AS u(network_id)"
            )
    if has_curr_po and has_pred_po:
        arms.append(
            f"""SELECT COALESCE(c.network_id, p.network_id) AS network_id
                FROM (SELECT DISTINCT network_id, provider_id::bigint AS npi FROM ONLY {curr_po} WHERE {_VALID_PO_NPI_PRED}) c
                FULL OUTER JOIN (SELECT DISTINCT network_id, provider_id::bigint AS npi FROM ONLY {pred.po_table} WHERE {_VALID_PO_NPI_PRED}) p
                  ON p.network_id = c.network_id AND p.npi = c.npi
               WHERE c.network_id IS NULL OR p.network_id IS NULL"""
        )
    elif has_curr_po:
        arms.append(f"SELECT DISTINCT network_id FROM ONLY {curr_po} WHERE {_VALID_PO_NPI_PRED}")
    elif has_pred_po:
        arms.append(f"SELECT DISTINCT network_id FROM ONLY {pred.po_table} WHERE {_VALID_PO_NPI_PRED}")
    return "\nUNION\n".join(arms)


def _parse_insert_count(command_status: str) -> int:
    parts = command_status.split()
    if len(parts) == 3 and parts[0] == "INSERT" and parts[2].isdigit():
        return int(parts[2])
    raise _StatsDeltaFallback(f"unexpected_insert_tag:{command_status}")


async def _copy_unchanged_stats_tables(connection: Any, schema_name: str, pred_schema: str, dirty_nets: str) -> int:
    """Copy unchanged predecessor rows across the four data tables and release predecessor locks."""
    carried_summary_rows = 0
    for tbl in _DATA_TABLES:
        status = await connection.execute(
            f"INSERT INTO {_qualified(schema_name, tbl)} "
            f"SELECT p.* FROM ONLY {_qualified(pred_schema, tbl)} p "
            f"WHERE NOT EXISTS (SELECT 1 FROM ONLY {dirty_nets} dn WHERE dn.network_id = p.network_id)"
        )
        if tbl == SUMMARY_TABLE:
            carried_summary_rows = _parse_insert_count(status)
    if await commit_phase_delta(connection):
        await disable_coordinator_timeouts(connection)
    return carried_summary_rows


async def _plan_and_carry_unchanged_stats(
    connection: Any,
    schema_name: str,
    layout: CompactNetworkLayout,
    pred: _VerifiedStatsPredecessor,
    *,
    has_curr_po: bool,
    has_pred_po: bool,
) -> _StatsDeltaPlan:
    """Identify dirty networks, copy unchanged predecessor rows, and release predecessor locks."""
    dirty_nets = _qualified(schema_name, DIRTY_NETWORKS_STAGE)
    curr_ref = _qualified(schema_name, "network_slice_ref")
    curr_po = _qualified(schema_name, PROVIDER_ONLY_TABLE)
    union_sql = await _dirty_networks_union_sql(
        connection, schema_name, layout, pred, has_curr_po=has_curr_po, has_pred_po=has_pred_po
    )
    await connection.execute(
        f"CREATE UNLOGGED TABLE {dirty_nets} WITH (autovacuum_enabled = false) AS "
        f"SELECT DISTINCT network_id::integer AS network_id FROM ({union_sql}) dirty_union"
    )
    await connection.execute(f"ALTER TABLE {dirty_nets} ADD PRIMARY KEY (network_id)")
    await connection.execute(f"ANALYZE {dirty_nets}")
    dirty_network_count = int(await connection.fetchval(f"SELECT count(*)::bigint FROM ONLY {dirty_nets}") or 0)
    slice_entries = await connection.fetch(
        f"SELECT r.network_id, sum(r.row_count)::bigint AS edge_rows, (dn.network_id IS NOT NULL) AS is_dirty "
        f"FROM ONLY {curr_ref} r LEFT JOIN ONLY {dirty_nets} dn ON dn.network_id = r.network_id "
        f"GROUP BY r.network_id, dn.network_id"
    )
    total_edges = sum(int(entry["edge_rows"]) for entry in slice_entries)
    dirty_edges = sum(int(entry["edge_rows"]) for entry in slice_entries if entry["is_dirty"])
    if total_edges > _DIRTY_EDGE_BAILOUT_FLOOR and dirty_edges > total_edges * _DIRTY_EDGE_BAILOUT_RATIO:
        raise _StatsDeltaFallback(f"dirty_edge_ratio_exceeded:{dirty_edges}/{total_edges}")
    dirty_slice_counts_by_net = {
        int(entry["network_id"]): int(entry["edge_rows"]) for entry in slice_entries if entry["is_dirty"]
    }
    po_active_union = (
        f"UNION SELECT DISTINCT network_id FROM ONLY {curr_po} WHERE {_VALID_PO_NPI_PRED}" if has_curr_po else ""
    )
    curr_active_networks = int(
        await fetch_parallel_val(
            connection,
            f"SELECT count(*)::bigint FROM (SELECT DISTINCT network_id FROM ONLY {curr_ref} {po_active_union}) act",
        )
        or 0
    )
    carried_summary_rows = await _copy_unchanged_stats_tables(connection, schema_name, pred.schema_name, dirty_nets)
    return _StatsDeltaPlan(
        dirty_network_count=dirty_network_count,
        curr_active_networks=curr_active_networks,
        carried_summary_rows=carried_summary_rows,
        has_curr_po=has_curr_po,
        dirty_slice_counts_by_net=dirty_slice_counts_by_net,
    )


async def _materialize_dirty_offices(connection: Any, schema_name: str, dirty_nets: str) -> tuple[str, int]:
    """Materialize distinct office IDs and location keys touched by dirty networks."""
    dirty_offices = _qualified(schema_name, DIRTY_OFFICES_STAGE)
    curr_ref = _qualified(schema_name, "network_slice_ref")
    curr_dict = _qualified(schema_name, "network_office_dict")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {dirty_offices} WITH (autovacuum_enabled = false) AS
            SELECT d.office_id, d.location_key
              FROM (
                  SELECT DISTINCT o.office_id
                    FROM ONLY {curr_ref} r
                    JOIN ONLY {dirty_nets} dn ON dn.network_id = r.network_id
                    CROSS JOIN LATERAL unnest(r.office_ids) AS o(office_id)
              ) ids
              JOIN ONLY {curr_dict} d ON d.office_id = ids.office_id"""
    )
    await connection.execute(f"ALTER TABLE {dirty_offices} ADD PRIMARY KEY (location_key)")
    await connection.execute(f"ANALYZE {dirty_offices}")
    dirty_office_count = int(await connection.fetchval(f"SELECT count(*)::bigint FROM ONLY {dirty_offices}") or 0)
    return dirty_offices, dirty_office_count


@asynccontextmanager
async def _temporary_enable_nestloop(connection: Any):
    if not hasattr(connection, "fetchval"):
        yield
        return
    prev_nestloop = await connection.fetchval("SELECT pg_catalog.current_setting('enable_nestloop')")
    await connection.execute("SELECT pg_catalog.set_config('enable_nestloop', 'on', true)")
    has_failed = False
    is_cancelled = False
    try:
        yield
    except asyncio.CancelledError:
        is_cancelled = True
        raise
    except BaseException:
        has_failed = True
        raise
    finally:
        if prev_nestloop is not None and not is_cancelled:
            if not has_failed:
                await connection.execute(
                    "SELECT pg_catalog.set_config('enable_nestloop', $1, true)", str(prev_nestloop)
                )
            else:
                with suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
                    await connection.execute(
                        "SELECT pg_catalog.set_config('enable_nestloop', $1, true)", str(prev_nestloop)
                    )


async def _stream_dirty_offices_and_po(
    connection: Any,
    schema_name: str,
    aggregator,
    dirty_nets: str,
    *,
    has_curr_po: bool,
) -> list[tuple[int, int]]:
    """Stream tax_map, dirty offices, and dirty provider-only rows into NetworkStatsAggregator."""
    dirty_offices, dirty_office_count = await _materialize_dirty_offices(connection, schema_name, dirty_nets)
    curr_geo = _qualified(schema_name, GEO_SEARCH_TABLE)
    tax_map = _qualified(schema_name, TAX_MAP_STAGE)
    if dirty_office_count > 0:
        aggregator.reserve_capacities(dirty_office_count, max(1, dirty_office_count // 3))
    await copy_stats_stream(
        connection, f"SELECT int_code, code_key, specialty_ids FROM {tax_map}", consume=aggregator.feed_tax_full_bytes
    )
    use_pkey_probe = False
    if 0 < dirty_office_count <= _DIRTY_OFFICE_PKEY_PROBE_MAX:
        wait_initial = current_initial_index_waiter()
        if wait_initial is None:
            use_pkey_probe = True
        elif await wait_initial(f"{GEO_SEARCH_TABLE}_pkey") and await commit_phase_delta(connection):
            await disable_coordinator_timeouts(connection)
            use_pkey_probe = True
    office_query = office_indexed_v2_stream_sql(curr_geo, "g.county_fips::text", "", dirty_offices_table=dirty_offices)
    if use_pkey_probe:
        async with _temporary_enable_nestloop(connection):
            await copy_stats_stream(connection, office_query, consume=aggregator.feed_office_indexed_v2_bytes)
    else:
        await copy_stats_stream(connection, office_query, consume=aggregator.feed_office_indexed_v2_bytes)
    if aggregator.missing_geo_tax_codes():
        raise _StatsDeltaFallback("dirty_office_unknown_taxonomy_code")
    if not has_curr_po:
        return []
    curr_po = _qualified(schema_name, PROVIDER_ONLY_TABLE)
    await copy_stats_stream(
        connection,
        f"SELECT p.network_id, p.provider_id FROM ONLY {curr_po} p "
        f"JOIN ONLY {dirty_nets} dn ON dn.network_id = p.network_id "
        f"WHERE p.provider_system = 'npi' AND p.provider_id IS NOT NULL",
        consume=aggregator.feed_po_text_bytes,
    )
    return await drain_operation(asyncio.to_thread(aggregator.finalize_po_inputs), preserve_cancellation=True)


async def _recompute_dirty_networks(
    connection: Any,
    schema_name: str,
    layout: CompactNetworkLayout,
    aggregator_cls,
    plan: _StatsDeltaPlan,
    ref_state: StatsRefState,
    options: StatsDeltaOptions,
) -> None:
    """Recompute stats solely for dirty networks via Rust aggregation and scoped NPI probes."""
    if plan.dirty_network_count == 0:
        return
    dirty_nets = _qualified(schema_name, DIRTY_NETWORKS_STAGE)
    aggregator = aggregator_cls([artifact.candidate_id for artifact in layout.artifacts])
    po_pairs = await _stream_dirty_offices_and_po(
        connection, schema_name, aggregator, dirty_nets, has_curr_po=plan.has_curr_po
    )
    total_counts_by_net = dict(plan.dirty_slice_counts_by_net)
    for net_id, po_count in po_pairs:
        total_counts_by_net[int(net_id)] = total_counts_by_net.get(int(net_id), 0) + int(po_count)
    batches = options.hooks.network_batches(sorted(total_counts_by_net.items()), edge_budget=options.edge_budget)
    if not batches:
        return

    async def _verify_npi_snapshot(npi_rel: str | None, tax_rel: str | None) -> None:
        if [npi_rel is not None, tax_rel is not None] != ref_state.ref_presence[:2]:
            raise _StatsDeltaFallback("npi_presence_drifted_during_delta")
        if ref_state.ref_presence[0] or ref_state.ref_presence[1]:
            during = await _read_npi_generation_key(connection, ref_state.npi_generation_table)
            if during != ref_state.npi_input:
                raise _StatsDeltaFallback("npi_rotated_during_delta")

    await enrich_candidate_npis(
        connection,
        layout,
        aggregator,
        options.hooks.resolve_reference_relation,
        on_npi_snapshot_check=_verify_npi_snapshot,
    )
    await run_direct_native_batches(
        connection,
        schema_name,
        layout,
        aggregator,
        batches,
        options=DirectBatchOptions(
            has_provider_only=plan.has_curr_po,
            slice_counts_by_net=plan.dirty_slice_counts_by_net,
            dirty_networks_table=dirty_nets,
        ),
        hooks=options.hooks,
    )


async def _verify_delta_post_conditions(
    connection: Any,
    schema_name: str,
    layout: CompactNetworkLayout,
    plan: _StatsDeltaPlan,
    ref_state: StatsRefState,
    resolve_reference_relation,
) -> None:
    """Confirm summary row conservation and unchanged NPPES/NUCC presence and generations."""
    summary_rows = int(
        await connection.fetchval(f"SELECT count(*)::bigint FROM ONLY {_qualified(schema_name, SUMMARY_TABLE)}") or 0
    )
    if summary_rows != plan.curr_active_networks:
        raise _StatsDeltaFallback(f"summary_conservation_mismatch:{summary_rows}!={plan.curr_active_networks}")
    after_ref = await read_stats_ref_state(connection, layout, resolve_reference_relation)
    if after_ref.ref_presence != ref_state.ref_presence:
        raise _StatsDeltaFallback("reference_presence_drifted_after_delta")
    if (ref_state.ref_presence[0] or ref_state.ref_presence[1]) and after_ref.npi_input != ref_state.npi_input:
        raise _StatsDeltaFallback("npi_rotated_after_delta")
    if after_ref.nucc_refs_by_importer != ref_state.nucc_refs_by_importer:
        raise _StatsDeltaFallback("nucc_rotated_after_delta")


async def _reset_stats_tables_after_fallback(connection: Any, schema_name: str) -> None:
    """Drop partial delta outputs and recreate empty stats tables before full-build fallback."""
    await connection.execute(
        "DROP TABLE IF EXISTS "
        + ",".join(_qualified(schema_name, name) for name in (*STATS_TABLE_ORDER, *STAGE_TABLES))
    )
    if await commit_phase_delta(connection):
        await disable_coordinator_timeouts(connection)
    for table_sql in create_stats_tables_sql(schema_name):
        await connection.execute(table_sql)


async def try_populate_incremental_network_stats(
    connection: Any,
    copy_target: Any,
    layout: CompactNetworkLayout,
    aggregator_cls,
    *,
    options: StatsDeltaOptions,
) -> int | None:
    """Attempt incremental carry-forward for network_stats, returning next chain depth or None on fallback."""
    if options.predecessor_context is None or not has_indexed_v2_native_methods(aggregator_cls):
        return None
    schema_name = copy_target.schema_name
    started = time.monotonic()
    try:
        pred = await _resolve_verified_predecessor(connection, copy_target, layout, options.predecessor_context)
        ref_state = await read_stats_ref_state(connection, layout, options.hooks.resolve_reference_relation)
        _verify_ref_state_compatibility(pred, ref_state)
        has_pred_po = await _has_pred_po_after_locking(connection, pred)
        await _verify_schema_and_dim_parity(connection, schema_name, layout, pred, options.hooks)
        if options.hooks.check_abort is not None:
            options.hooks.check_abort()
        curr_po = _qualified(schema_name, PROVIDER_ONLY_TABLE)
        has_curr_po = bool(await connection.fetchval("SELECT to_regclass($1::text) IS NOT NULL", curr_po))
        plan = await _plan_and_carry_unchanged_stats(
            connection, schema_name, layout, pred, has_curr_po=has_curr_po, has_pred_po=has_pred_po
        )
        if options.hooks.check_abort is not None:
            options.hooks.check_abort()
        await _recompute_dirty_networks(connection, schema_name, layout, aggregator_cls, plan, ref_state, options)
        await _verify_delta_post_conditions(
            connection, schema_name, layout, plan, ref_state, options.hooks.resolve_reference_relation
        )
    except _StatsDeltaFallback as fallback:
        _LOGGER.info("Falling back to full network_stats build for %s: %s", schema_name, fallback)
        await _reset_stats_tables_after_fallback(connection, schema_name)
        return None
    next_depth = pred.chain_depth + 1
    record_stats_readiness_extras(
        options.readiness_extras,
        chain_depth=next_depth,
        ref_state=ref_state,
        verified_npi_input=ref_state.npi_input,
        has_consistent_nucc_refs=True,
        has_provider_only_table=plan.has_curr_po,
    )
    log_substep_elapsed(
        "stats_delta_populate",
        time.monotonic() - started,
        metrics={
            "dirty_networks": plan.dirty_network_count,
            "carried_networks": plan.carried_summary_rows,
            "chain_depth": next_depth,
        },
    )
    return next_depth

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Incremental predecessor carry-forward and delta merge for independent v2 network_geo_search builds."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import asyncpg

from process.network_compact_address_origin import address_artifact_data
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactNetworkLayout,
    compact_identifier,
    replace_compact_layout_base,
)
from process.network_ctid_waves import heap_page_count, qualified_relation
from process.network_geo_search_parallel import (
    _has_legacy_null_logit_rows,
    _parallel_ctas_column_expr,
    _parallel_enrichment_joins_and_exprs,
    table_column_signature,
)
from process.network_membership_validation import _json_object
from process.network_phase_transactions import (
    commit_phase,
    commit_phase_delta,
    disable_coordinator_timeouts,
    fetch_parallel_val,
    optional_build_settings_scope,
    phase_address_heap,
    register_phase_rollback_cleanup,
)
from process.registry_network_import_progress import log_substep_elapsed

_LOGGER = logging.getLogger(__name__)
DELTA_CHAIN_MAX_DEPTH = 16
MAX_LOO_PLAN_BYTES = 65_536
_SEED_BAILOUT_RATIO = 0.20
_SEED_BAILOUT_FLOOR = 100_000
_RECOMPUTE_BAILOUT_RATIO = 0.25
_RECOMPUTE_BAILOUT_FLOOR = 150_000
_SMALL_BASE_SCAN_MAX_PAGES = 1024
_REF_IMPORTERS: tuple[str, ...] = ("nucc", "tiger")

DELTA_STAGE_TABLES: tuple[str, ...] = (
    "_geo_delta_seed_lks",
    "_geo_delta_dirty_npis",
    "_geo_delta_recompute",
    "_geo_delta_exclude_pred",
)


class _GeoDeltaFallback(Exception):
    """Fail-closed signal to clean up delta scratch tables and run a full geo-search rebuild."""


@dataclass(frozen=True, slots=True)
class GeoDeltaPredecessorContext:
    """Logical predecessor and input descriptors used to gate incremental geo-search carry-forward."""

    expected_head: int
    source_generations_by_key: Mapping[str, object]
    address_artifact_by_field: Mapping[str, object]
    control_schema: str
    has_telehealth_only: bool = False


@dataclass(frozen=True, slots=True)
class DeltaGeoCtasInputs:
    """Relation inputs for incremental predecessor carry-forward plus delta geo-search CTAS."""

    pred_geo_table: str
    exclude_pred_table: str | None
    staged_table: str | None
    loo_scores_table: str | None
    office_map_table: str | None = None
    npi_enrichment_table: str | None = None


@dataclass(frozen=True, slots=True)
class _VerifiedGeoPredecessor:
    """Authenticated predecessor relations and receipts validated for incremental carry-forward."""

    schema_name: str
    geo_table: str
    slice_ref_table: str
    office_dict_table: str
    custom_relation: CompactAddressRelation | None
    geo_receipt_by_field: dict[str, Any]
    loo_plan_by_field: dict[str, Any]
    ref_generations_by_importer: dict[str, list[object]]
    chain_depth: int


@dataclass(frozen=True, slots=True)
class _VerifiedInputs:
    """Verified enrichment, LOO plan, and reference-family generations for one delta build."""

    enrichment: Any
    npi_input_before: dict[str, object] | None
    curr_loo_summary_by_field: dict[str, object]
    changed_loo_nets: tuple[int, ...]
    ref_generations_by_importer: dict[str, list[object]]


@dataclass(frozen=True, slots=True)
class _DeltaStageContext:
    """Pinned inputs for staging and recomputing dirty offices in one incremental geo-search build."""

    schema_name: str
    staged_table: str
    recompute_table: str
    layout: CompactNetworkLayout
    enrichment: Any
    recompute_count: int
    pred_npi_input: dict[str, object] | None
    expected_loo_summary_by_field: Mapping[str, object]
    control_schema: str | None


@dataclass(frozen=True, slots=True)
class _DeltaStagedOutputs:
    """Auxiliary tables and score flag produced for recomputed offices."""

    loo_scores_table: str | None = None
    office_map_table: str | None = None
    npi_enrichment_table: str | None = None
    has_delta_scores: bool = False


@dataclass(frozen=True, slots=True)
class _DeltaPlanMetrics:
    """Validated office counts and table signature prepared before delta recomputation."""

    expected_signature: list[tuple[str, str, bool]]
    public_columns: tuple[str, ...]
    curr_dict_count: int
    pred_geo_count: int
    recompute_count: int
    excluded_existing: int


def build_geo_delta_predecessor_context(
    candidate: Mapping[str, Any] | None,
    address_artifact: Mapping[str, object] | None,
    control_schema: str | None,
) -> GeoDeltaPredecessorContext | None:
    """Build logical predecessor context for an independent v2 candidate with a positive integer expected head."""
    from process.network_compact_layout import is_independent_network_candidate

    if (
        candidate is None
        or not control_schema
        or not isinstance(address_artifact, Mapping)
        or not is_independent_network_candidate(candidate)
    ):
        return None
    expected_head = candidate.get("expected_head")
    if type(expected_head) is not int or not (0 < expected_head < 2**63):
        return None
    generations_by_key = _json_object(candidate.get("source_generations")) or {}
    return GeoDeltaPredecessorContext(
        expected_head=expected_head,
        source_generations_by_key=generations_by_key,
        address_artifact_by_field=address_artifact,
        control_schema=control_schema,
    )


def render_delta_geo_streams(
    delta_inputs: DeltaGeoCtasInputs,
    public_columns: Sequence[str],
    enrichment: Any,
    *,
    default_min_score: int = 45,
) -> tuple[Any, ...]:
    """Return ordered COPY FREEZE stream specs: serial ctid-ordered carry first, then GeoHash-sorted delta."""
    from process.network_geo_search_copy_freeze import GeoCopyStreamSpec

    pred_cols_sql = ",\n        ".join(f"p.{compact_identifier(col)}" for col in public_columns)
    pred_where = (
        f"\n     WHERE NOT EXISTS ("
        f"SELECT 1 FROM ONLY {delta_inputs.exclude_pred_table} ex WHERE ex.location_key = p.location_key)"
        if delta_inputs.exclude_pred_table
        else ""
    )
    carried_select = f"SELECT\n        {pred_cols_sql}\n      FROM ONLY {delta_inputs.pred_geo_table} AS p{pred_where}"
    carried_spec = GeoCopyStreamSpec(
        carried_select,
        extra_settings=(
            ("max_parallel_workers_per_gather", "0"),
            ("synchronize_seqscans", "off"),
            ("enable_mergejoin", "off"),
            ("work_mem", "512MB"),
        ),
    )
    if not delta_inputs.staged_table:
        return (carried_spec,)
    delta_select = _render_delta_recompute_select(
        delta_inputs, public_columns, enrichment, default_min_score=default_min_score
    )
    delta_spec = GeoCopyStreamSpec(
        delta_select,
        extra_settings=(("work_mem", "1GB"), ("enable_nestloop", "off")),
    )
    return (carried_spec, delta_spec)


def render_delta_geo_ctas_sql(
    target_table: str,
    delta_inputs: DeltaGeoCtasInputs,
    public_columns: Sequence[str],
    enrichment: Any,
    *,
    default_min_score: int = 45,
) -> str:
    """Render CTAS streaming unchanged predecessor rows plus optional GeoHash-sorted recomputed delta rows."""
    streams = render_delta_geo_streams(delta_inputs, public_columns, enrichment, default_min_score=default_min_score)
    if len(streams) == 1:
        return f"CREATE TABLE {target_table} WITH (autovacuum_enabled = false) AS\n{streams[0].select_sql}"
    return (
        f"CREATE TABLE {target_table} WITH (autovacuum_enabled = false) AS\n"
        f"({streams[0].select_sql})\nUNION ALL\n({streams[1].select_sql})"
    )


def _render_delta_recompute_select(
    delta_inputs: DeltaGeoCtasInputs,
    public_columns: Sequence[str],
    enrichment: Any,
    *,
    default_min_score: int,
) -> str:
    from process.network_geo_search_office import office_map_select_expressions

    enrichment_joins, expr_by_col = _parallel_enrichment_joins_and_exprs(
        enrichment, npi_enrichment_table=delta_inputs.npi_enrichment_table
    )
    office_exprs = office_map_select_expressions(delta_inputs.office_map_table)
    select_exprs = [
        _parallel_ctas_column_expr(
            col, loo_scores_table=delta_inputs.loo_scores_table, office_exprs=office_exprs, expr_by_col=expr_by_col
        )
        for col in public_columns
    ]
    loo_join = (
        f"\n      LEFT JOIN {delta_inputs.loo_scores_table} AS lo ON lo.location_key = g.location_key"
        if delta_inputs.loo_scores_table
        else ""
    )
    office_join = (
        f"\n      LEFT JOIN {delta_inputs.office_map_table} AS om ON om.npi = g.npi AND om.address_key = g.address_key"
        if delta_inputs.office_map_table
        else ""
    )
    join_suffix = ("\n      " + "\n      ".join(enrichment_joins)) if enrichment_joins else ""
    order_score = (
        "COALESCE(lo.max_network_score, g.max_network_score)"
        if delta_inputs.loo_scores_table
        else "g.max_network_score"
    )
    order_band = (
        f"CASE WHEN {order_score} IS NULL THEN '0' WHEN {order_score} >= {int(default_min_score)} THEN '1' ELSE '2' END"
    )
    return (
        f"SELECT\n        {',\n        '.join(select_exprs)}\n"
        f"      FROM ONLY {delta_inputs.staged_table} AS g{loo_join}{office_join}{join_suffix}\n"
        f"     ORDER BY ({order_band} || COALESCE(public.ST_GeoHash(g.geo::public.geometry), '~')) COLLATE \"C\",\n"
        f'              g.location_key COLLATE "C"'
    )


def serialize_loo_plan_summary(loo_plan: Any, *, has_legacy_null_logits: bool = False) -> dict[str, object] | None:
    """Encode a compact, portable logical LOO parent-map summary for future delta invalidation."""
    if has_legacy_null_logits:
        return None
    if loo_plan is None:
        return {"v": 2, "has_plan": False, "has_inline_logits": False, "direct": [], "fallback": []}
    if not getattr(loo_plan, "has_inline_logits", False):
        return None
    direct_entries = [
        [str(parent_key), sorted(int(net_id) for net_id in net_ids)]
        for parent_key, net_ids in sorted(loo_plan.direct_networks_by_parent.items())
    ]
    fallback_entries = [
        [str(parent_key), sorted(int(net_id) for net_id in net_ids)]
        for parent_key, net_ids in sorted(loo_plan.fallback_networks_by_parent.items())
    ]
    summary_by_field: dict[str, object] = {
        "v": 2,
        "has_plan": True,
        "has_inline_logits": True,
        "direct": direct_entries,
        "fallback": fallback_entries,
    }
    encoded = json.dumps(summary_by_field, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return summary_by_field if len(encoded) <= MAX_LOO_PLAN_BYTES else None


def _is_valid_parent_entries(entries: object) -> bool:
    if type(entries) is not list:
        return False
    for entry in entries:
        if type(entry) is not list or len(entry) != 2:
            return False
        parent_key, net_ids = entry
        if type(parent_key) is not str or type(net_ids) is not list:
            return False
        if any(type(net_id) is not int for net_id in net_ids):
            return False
    return True


def validate_loo_plan_summary(document: object) -> dict[str, Any] | None:
    """Validate a stored logical LOO plan summary, returning None if absent or malformed."""
    if type(document) is not dict:
        return None
    if set(document) != {"v", "has_plan", "has_inline_logits", "direct", "fallback"}:
        return None
    if (
        type(document["v"]) is not int
        or document["v"] != 2
        or type(document["has_plan"]) is not bool
        or type(document["has_inline_logits"]) is not bool
        or not _is_valid_parent_entries(document["direct"])
        or not _is_valid_parent_entries(document["fallback"])
    ):
        return None
    return document


def validate_ref_generations_summary(document: object) -> dict[str, list[object]] | None:
    """Validate stored logical reference-family generation markers (nucc/tiger)."""
    if document is None:
        return {}
    if type(document) is not dict or not set(document) <= set(_REF_IMPORTERS):
        return None
    validated_by_importer: dict[str, list[object]] = {}
    for importer_id, entry in document.items():
        if (
            type(entry) is not list
            or len(entry) != 3
            or type(entry[0]) is not str
            or type(entry[1]) is not int
            or type(entry[2]) is not str
        ):
            return None
        validated_by_importer[importer_id] = list(entry)
    return validated_by_importer


async def read_geo_ref_generations(connection: Any, schema_name: str) -> dict[str, list[object]]:
    """Read published logical nucc/tiger reference-family generation markers when readable."""
    from process.network_geo_search_loo import _resolve_selectable_relation, _unique_schemas

    if not hasattr(connection, "transaction"):
        return {}
    try:
        async with connection.transaction():
            table_sql = await _resolve_selectable_relation(
                connection, _unique_schemas(schema_name, "mrf"), "reference_family_result_generation"
            )
            if table_sql is None:
                return {}
            ref_rows = await connection.fetch(
                f"SELECT importer_id::text, origin_lineage_id::text, origin_generation::bigint, published_at::text "
                f"FROM ONLY {table_sql} WHERE importer_id = ANY($1::text[]) "
                "AND origin_lineage_id IS NOT NULL AND origin_generation IS NOT NULL AND published_at IS NOT NULL "
                "ORDER BY importer_id",
                list(_REF_IMPORTERS),
            )
    except asyncpg.PostgresError:
        return {}
    return {
        str(ref_row["importer_id"]): [
            str(ref_row["origin_lineage_id"]),
            int(ref_row["origin_generation"]),
            str(ref_row["published_at"]),
        ]
        for ref_row in ref_rows
    }


def _tier_loo_signature(
    entries_by_net: Mapping[int, list[tuple[str, int]]], net_id: int
) -> tuple[tuple[str, int], ...]:
    parents = entries_by_net.get(net_id, ())
    if not parents:
        return ()
    if len(parents) == 1:
        return ((parents[0][0], 0),)
    return tuple(sorted(parents))


def _network_loo_signatures(
    summary_by_field: Mapping[str, Any],
) -> dict[int, tuple[tuple[tuple[str, int], ...], tuple[tuple[str, int], ...]]]:
    direct_by_net: dict[int, list[tuple[str, int]]] = {}
    for parent_key, net_ids in summary_by_field["direct"]:
        cardinality = len(net_ids)
        for net_id in net_ids:
            direct_by_net.setdefault(net_id, []).append((parent_key, cardinality))
    fallback_by_net: dict[int, list[tuple[str, int]]] = {}
    for parent_key, net_ids in summary_by_field["fallback"]:
        cardinality = len(net_ids)
        for net_id in net_ids:
            fallback_by_net.setdefault(net_id, []).append((parent_key, cardinality))
    all_net_ids = set(direct_by_net) | set(fallback_by_net)
    return {
        net_id: (_tier_loo_signature(direct_by_net, net_id), _tier_loo_signature(fallback_by_net, net_id))
        for net_id in all_net_ids
    }


def changed_loo_network_ids(pred_summary: Mapping[str, Any], curr_summary: Mapping[str, Any]) -> tuple[int, ...]:
    """Return sorted network IDs whose direct parent or fallback parent/cardinality LOO signature changed."""
    pred_sigs_by_net = _network_loo_signatures(pred_summary)
    curr_sigs_by_net = _network_loo_signatures(curr_summary)
    return tuple(
        sorted(
            net_id
            for net_id in (set(pred_sigs_by_net) | set(curr_sigs_by_net))
            if pred_sigs_by_net.get(net_id) != curr_sigs_by_net.get(net_id)
        )
    )


def _delta_table_names(schema_name: str) -> dict[str, str]:
    schema_sql = compact_identifier(schema_name)
    return {name: schema_sql + "." + compact_identifier(name) for name in DELTA_STAGE_TABLES}


async def _has_npi_btree_index(connection: Any, qualified_table: str) -> bool:
    """Return True when the pinned address heap has a valid plain B-tree index leading on (npi)."""
    return bool(
        await connection.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_index i
                  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
                  JOIN pg_catalog.pg_am am ON am.oid = ic.relam
                  JOIN pg_catalog.pg_attribute a
                    ON a.attrelid = i.indrelid
                   AND a.attnum = (i.indkey::smallint[])[0]
                 WHERE i.indrelid = to_regclass($1::text)
                   AND i.indisvalid
                   AND i.indisready
                   AND i.indislive
                   AND i.indpred IS NULL
                   AND am.amname = 'btree'
                   AND a.attname = 'npi'
                   AND NOT a.attisdropped
            )
            """,
            qualified_table,
        )
    )


async def _has_column_on_relation(connection: Any, qualified_table: str, column_name: str) -> bool:
    return bool(
        await connection.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass($1::text)
                   AND attname = $2::text
                   AND attnum > 0
                   AND NOT attisdropped
            )
            """,
            qualified_table,
            column_name,
        )
    )


def _validate_predecessor_metadata(
    pred_candidate_by_field: Mapping[str, Any],
    ctx: GeoDeltaPredecessorContext,
    *,
    has_source_count: bool,
    has_telehealth_only: bool = False,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, list[object]], int]:
    from process.network_geo_search import geo_search_receipt

    pred_validation_by_field = _json_object(pred_candidate_by_field.get("validation_json")) or {}
    pred_serving_by_field = pred_validation_by_field.get("serving_readiness")
    if type(pred_serving_by_field) is not dict:
        raise _GeoDeltaFallback("predecessor_serving_readiness_missing")
    if (
        pred_serving_by_field.get("slice_contract_version") != 2
        or pred_serving_by_field.get("office_dict_network_ids") is not True
        or pred_serving_by_field.get("geo_search_office_key") is not True
    ):
        raise _GeoDeltaFallback("predecessor_contract_incompatible")
    pred_depth = pred_serving_by_field.get("geo_search_delta_chain_depth", 0)
    if type(pred_depth) is not int or not 0 <= pred_depth < DELTA_CHAIN_MAX_DEPTH:
        raise _GeoDeltaFallback("delta_chain_depth_limit")
    pred_loo_by_field = validate_loo_plan_summary(pred_serving_by_field.get("geo_search_loo_plan"))
    if pred_loo_by_field is None:
        raise _GeoDeltaFallback("predecessor_loo_plan_missing")
    if pred_serving_by_field.get("geo_search_ref_generations_verified") is not True:
        raise _GeoDeltaFallback("predecessor_ref_generations_unverified")
    pred_refs_by_importer = validate_ref_generations_summary(pred_serving_by_field.get("geo_search_ref_generations"))
    if pred_refs_by_importer is None:
        raise _GeoDeltaFallback("predecessor_ref_generations_invalid")
    try:
        pred_geo_by_field = geo_search_receipt(pred_candidate_by_field)
    except Exception:
        raise _GeoDeltaFallback("predecessor_geo_receipt_invalid") from None
    expected_artifacts = [
        {
            "candidate_id": str(pred_candidate_by_field["candidate_id"]),
            "schema_name": str(pred_candidate_by_field["schema_name"]),
        }
    ]
    if (
        pred_geo_by_field is None
        or bool(pred_geo_by_field.get("source_count_populated", False)) != bool(has_source_count)
        or bool(pred_geo_by_field.get("telehealth_only_populated", False)) != bool(has_telehealth_only)
        or pred_geo_by_field["sources"]["artifacts"] != expected_artifacts
    ):
        raise _GeoDeltaFallback("predecessor_geo_receipt_incompatible")
    _require_matching_address_and_sources(pred_candidate_by_field, pred_serving_by_field, ctx)
    return pred_geo_by_field, pred_loo_by_field, pred_refs_by_importer, pred_depth


def _require_matching_address_and_sources(
    pred_candidate_by_field: Mapping[str, Any],
    pred_serving_by_field: Mapping[str, Any],
    ctx: GeoDeltaPredecessorContext,
) -> None:
    pred_artifact_by_field = pred_serving_by_field.get("address_artifact")
    if type(pred_artifact_by_field) is not dict:
        raise _GeoDeltaFallback("address_artifact_missing")
    try:
        curr_art_data = address_artifact_data(ctx.address_artifact_by_field)
        pred_art_data = address_artifact_data(pred_artifact_by_field)
    except ValueError:
        raise _GeoDeltaFallback("address_artifact_invalid") from None
    if curr_art_data != pred_art_data:
        raise _GeoDeltaFallback("address_artifact_changed")
    pred_generations_by_key = _json_object(pred_candidate_by_field.get("source_generations")) or {}
    curr_ua = ctx.source_generations_by_key.get("unified_address")
    if not curr_ua or curr_ua != pred_generations_by_key.get("unified_address"):
        raise _GeoDeltaFallback("unified_address_generation_changed")
    if ctx.source_generations_by_key.get("em_provider_inputs") != pred_generations_by_key.get("em_provider_inputs"):
        raise _GeoDeltaFallback("em_provider_inputs_changed")


def _assert_predecessor_scope(pred_candidate_by_field: Mapping[str, Any], copy_target: Any) -> None:
    if (
        str(pred_candidate_by_field["dataset_id"]) != copy_target.dataset_id
        or str(pred_candidate_by_field["schema_id"]) != copy_target.schema_id
        or str(pred_candidate_by_field["producer_id"]) != copy_target.producer_id
        or str(pred_candidate_by_field["candidate_id"]) == str(copy_target.candidate_id)
        or str(pred_candidate_by_field["schema_name"]) == copy_target.schema_name
    ):
        raise _GeoDeltaFallback("predecessor_scope_mismatch")


async def _resolve_verified_predecessor(
    connection: Any,
    copy_target: Any,
    layout: CompactNetworkLayout,
    ctx: GeoDeltaPredecessorContext,
    *,
    has_source_count: bool,
    has_telehealth_only: bool = False,
) -> _VerifiedGeoPredecessor:
    """Authenticate and validate predecessor serving metadata for incremental geo carry-forward."""
    from process.network_geo_search import TABLE
    from process.network_serving_read import resolve_network_serving_manifest

    if layout.slice_contract_version != 2 or not layout.has_dict_network_ids or len(layout.artifacts) != 1:
        raise _GeoDeltaFallback("layout_not_v2_single_artifact")
    try:
        async with connection.transaction():
            pred_manifest = await resolve_network_serving_manifest(
                connection, generation_id=ctx.expected_head, control_schema=ctx.control_schema
            )
    except Exception as exc:
        raise _GeoDeltaFallback(f"predecessor_manifest_unavailable:{type(exc).__name__}") from None
    control_ns = compact_identifier(ctx.control_schema)
    pred_row = await connection.fetchrow(
        f"SELECT dataset_id,schema_id,producer_id,candidate_id,schema_name,state,source_generations,validation_json "
        f"FROM {control_ns}.network_membership_candidate WHERE candidate_id=$1 AND state='published'",
        UUID(pred_manifest.candidate_id),
    )
    if pred_row is None or pred_row["schema_name"] != pred_manifest.schema_name:
        raise _GeoDeltaFallback("predecessor_candidate_missing")
    pred_candidate_by_field = dict(pred_row)
    _assert_predecessor_scope(pred_candidate_by_field, copy_target)
    pred_geo_by_field, pred_loo_by_field, pred_refs_by_importer, pred_depth = _validate_predecessor_metadata(
        pred_candidate_by_field, ctx, has_source_count=has_source_count, has_telehealth_only=has_telehealth_only
    )
    pred_schema = str(pred_candidate_by_field["schema_name"])
    pred_schema_sql = compact_identifier(pred_schema)
    pred_custom_by_field = pred_geo_by_field["sources"].get("custom")
    pred_custom = (
        CompactAddressRelation(pred_custom_by_field["schema_name"], pred_custom_by_field["table_name"])
        if isinstance(pred_custom_by_field, dict)
        else None
    )
    return _VerifiedGeoPredecessor(
        schema_name=pred_schema,
        geo_table=f"{pred_schema_sql}.{compact_identifier(TABLE)}",
        slice_ref_table=f"{pred_schema_sql}.network_slice_ref",
        office_dict_table=f"{pred_schema_sql}.network_office_dict",
        custom_relation=pred_custom,
        geo_receipt_by_field=pred_geo_by_field,
        loo_plan_by_field=pred_loo_by_field,
        ref_generations_by_importer=pred_refs_by_importer,
        chain_depth=pred_depth,
    )


async def _lock_predecessor_relations(connection: Any, pred: _VerifiedGeoPredecessor, *, full: bool = True) -> None:
    if full:
        rel_list = [f"ONLY {pred.slice_ref_table}", f"ONLY {pred.office_dict_table}", f"ONLY {pred.geo_table}"]
        if pred.custom_relation is not None:
            rel_list.append(f"ONLY {qualified_relation(pred.custom_relation)}")
        targets = ", ".join(rel_list)
    else:
        targets = f"ONLY {pred.geo_table}"
    try:
        async with connection.transaction():
            await connection.execute(f"LOCK TABLE {targets} IN ACCESS SHARE MODE")
    except (
        asyncpg.UndefinedTableError,
        asyncpg.InvalidSchemaNameError,
        asyncpg.InsufficientPrivilegeError,
        asyncpg.LockNotAvailableError,
    ):
        raise _GeoDeltaFallback("predecessor_relation_unavailable") from None


async def _verify_enrichment_and_loo_compatibility(
    connection: Any,
    layout: CompactNetworkLayout,
    current_base: CompactAddressRelation,
    pred: _VerifiedGeoPredecessor,
    *,
    control_schema: str | None,
) -> _VerifiedInputs:
    """Verify NPI/ZCTA/LOO/reference-family input parity with predecessor and compute changed LOO network IDs."""
    from process.network_geo_search_loo import (
        _read_npi_generation_key,
        _resolve_enrichment_inputs,
        _resolve_loo_score_plan,
    )

    enrichment = await _resolve_enrichment_inputs(connection, current_base)
    if bool(enrichment.zcta_table) != bool(pred.geo_receipt_by_field.get("zip5_valid_populated", False)):
        raise _GeoDeltaFallback("zcta_presence_changed")
    pred_has_facts = bool(pred.geo_receipt_by_field.get("provider_facts_populated", False))
    if enrichment.has_provider_facts != pred_has_facts:
        raise _GeoDeltaFallback("provider_facts_presence_changed")
    pred_npi_input = pred.geo_receipt_by_field.get("npi_input")
    npi_input_before: dict[str, object] | None = None
    if enrichment.has_provider_facts:
        if pred_npi_input is None:
            raise _GeoDeltaFallback("predecessor_npi_input_missing")
        npi_input_before = await _read_npi_generation_key(connection, enrichment.npi_generation_table)
        if npi_input_before is None or npi_input_before != pred_npi_input:
            raise _GeoDeltaFallback("npi_generation_changed")
    curr_refs_by_importer = await read_geo_ref_generations(connection, current_base.schema_name)
    if enrichment.nucc_table and (
        "nucc" not in curr_refs_by_importer or "nucc" not in pred.ref_generations_by_importer
    ):
        raise _GeoDeltaFallback("nucc_ref_generation_missing")
    if enrichment.zcta_table and (
        "tiger" not in curr_refs_by_importer or "tiger" not in pred.ref_generations_by_importer
    ):
        raise _GeoDeltaFallback("tiger_ref_generation_missing")
    if curr_refs_by_importer != pred.ref_generations_by_importer:
        raise _GeoDeltaFallback("reference_family_generation_changed")
    curr_loo_plan = await _resolve_loo_score_plan(
        connection, current_base, custom_relation=layout.custom, control_schema=control_schema
    )
    curr_loo_summary_by_field = serialize_loo_plan_summary(curr_loo_plan)
    if curr_loo_summary_by_field is None:
        raise _GeoDeltaFallback("curr_loo_plan_unserializable")
    if (
        curr_loo_summary_by_field["has_plan"] != pred.loo_plan_by_field["has_plan"]
        or curr_loo_summary_by_field["has_inline_logits"] != pred.loo_plan_by_field["has_inline_logits"]
    ):
        raise _GeoDeltaFallback("loo_mode_changed")
    changed_loo_nets = changed_loo_network_ids(pred.loo_plan_by_field, curr_loo_summary_by_field)
    return _VerifiedInputs(
        enrichment=enrichment,
        npi_input_before=npi_input_before,
        curr_loo_summary_by_field=curr_loo_summary_by_field,
        changed_loo_nets=changed_loo_nets,
        ref_generations_by_importer=curr_refs_by_importer,
    )


def _slice_diff_seed_sql(curr_ref: str, curr_dict: str, pred: _VerifiedGeoPredecessor) -> str:
    return f"""
        SELECT cand.location_key
          FROM (
              SELECT d.location_key
                FROM (
                    SELECT c.office_ids
                      FROM ONLY {curr_ref} c
                      LEFT JOIN ONLY {pred.slice_ref_table} p
                        ON p.network_id = c.network_id AND p.office_bucket = c.office_bucket
                     WHERE p.network_id IS NULL
                        OR c.row_count IS DISTINCT FROM p.row_count
                        OR c.content_sha256 IS DISTINCT FROM p.content_sha256
                ) ch
                CROSS JOIN LATERAL unnest(ch.office_ids) AS o(office_id)
                JOIN ONLY {curr_dict} d ON d.office_id = o.office_id
              UNION
              SELECT d.location_key
                FROM (
                    SELECT p.office_ids
                      FROM ONLY {pred.slice_ref_table} p
                      LEFT JOIN ONLY {curr_ref} c
                        ON c.network_id = p.network_id AND c.office_bucket = p.office_bucket
                     WHERE c.network_id IS NULL
                        OR c.row_count IS DISTINCT FROM p.row_count
                        OR c.content_sha256 IS DISTINCT FROM p.content_sha256
                ) ch
                CROSS JOIN LATERAL unnest(ch.office_ids) AS o(office_id)
                JOIN ONLY {pred.office_dict_table} d ON d.office_id = o.office_id
          ) cand
          LEFT JOIN ONLY {curr_dict} cd ON cd.location_key = cand.location_key
          LEFT JOIN ONLY {pred.office_dict_table} pd ON pd.location_key = cand.location_key
         WHERE cd.network_ids IS DISTINCT FROM pd.network_ids
    """


def _custom_diff_col_expr(alias: str, col_name: str, col_type: str) -> str:
    ident = f"{alias}.{compact_identifier(col_name)}"
    base_type = col_type.rsplit(".", 1)[-1]
    if base_type.startswith(("json", "geography", "geometry", "xml")) and not base_type.startswith("jsonb"):
        return f"{ident}::text"
    return ident


async def custom_office_diff_lks_sql(
    connection: Any,
    pred_custom: CompactAddressRelation | None,
    curr_custom: CompactAddressRelation | None,
) -> tuple[str, ...]:
    """Return SQL SELECT arms producing location_keys whose custom-office rows differ between pred and curr."""
    if pred_custom is None and curr_custom is None:
        return ()
    if pred_custom is None and curr_custom is not None:
        return (f"SELECT location_key FROM ONLY {qualified_relation(curr_custom)}",)
    if curr_custom is None and pred_custom is not None:
        return (f"SELECT location_key FROM ONLY {qualified_relation(pred_custom)}",)
    assert pred_custom is not None and curr_custom is not None
    if pred_custom == curr_custom:
        return ()
    pred_sql, curr_sql = qualified_relation(pred_custom), qualified_relation(curr_custom)
    pred_sig = await table_column_signature(connection, pred_sql)
    curr_sig = await table_column_signature(connection, curr_sql)
    if not pred_sig or pred_sig != curr_sig:
        return (f"SELECT location_key FROM ONLY {pred_sql}", f"SELECT location_key FROM ONLY {curr_sql}")
    compare_entries = [(name, col_type) for name, col_type, _not_null in pred_sig if name != "location_key"]
    if compare_entries:
        pred_tuple = (
            "(" + ", ".join(_custom_diff_col_expr("p", name, col_type) for name, col_type in compare_entries) + ")"
        )
        curr_tuple = (
            "(" + ", ".join(_custom_diff_col_expr("c", name, col_type) for name, col_type in compare_entries) + ")"
        )
        diff_clause = f" OR {pred_tuple} IS DISTINCT FROM {curr_tuple}"
    else:
        diff_clause = ""
    return (
        f"SELECT COALESCE(p.location_key, c.location_key) AS location_key "
        f"FROM ONLY {pred_sql} p "
        f"FULL OUTER JOIN ONLY {curr_sql} c ON c.location_key = p.location_key "
        f"WHERE p.location_key IS NULL OR c.location_key IS NULL{diff_clause}",
    )


async def _populate_seed_dirty_lks(
    connection: Any,
    layout: CompactNetworkLayout,
    pred: _VerifiedGeoPredecessor,
    seed_table: str,
    *,
    changed_loo_nets: tuple[int, ...],
    curr_dict_count: int,
) -> int:
    """Identify the minimal set of location_keys whose network_ids, LOO plan, or custom carrier changed."""
    curr_ref = qualified_relation(layout.ref_map)
    curr_dict = f"{compact_identifier(layout.artifacts[0].schema_name)}.network_office_dict"
    arms = [_slice_diff_seed_sql(curr_ref, curr_dict, pred)]
    params: list[object] = []
    if changed_loo_nets:
        params.append(list(changed_loo_nets))
        arms.append(
            f"SELECT location_key FROM ONLY {pred.geo_table} "
            "WHERE canonical_network_ids OPERATOR(public.&&) $1::integer[]"
        )
    arms.extend(await custom_office_diff_lks_sql(connection, pred.custom_relation, layout.custom))
    union_sql = "\nUNION\n".join(arms)
    await connection.execute(f"DROP TABLE IF EXISTS {seed_table}")
    async with optional_build_settings_scope(connection, extra_settings=(("work_mem", "512MB"),)):
        await connection.execute(
            f"CREATE UNLOGGED TABLE {seed_table} WITH (autovacuum_enabled = false) AS "
            f"SELECT DISTINCT location_key FROM ({union_sql}) seed_union",
            *params,
        )
        await connection.execute(f"ALTER TABLE {seed_table} ADD PRIMARY KEY (location_key)")
        await connection.execute(f"ANALYZE {seed_table}")
    seed_count = int(await fetch_parallel_val(connection, f"SELECT count(*)::bigint FROM ONLY {seed_table}") or 0)
    seed_limit = max(_SEED_BAILOUT_FLOOR, int(curr_dict_count * _SEED_BAILOUT_RATIO))
    if seed_count > seed_limit:
        raise _GeoDeltaFallback(f"seed_count_exceeded:{seed_count}>{seed_limit}")
    return seed_count


async def _materialize_dirty_npis(
    connection: Any,
    layout: CompactNetworkLayout,
    base_sql: str,
    pred: _VerifiedGeoPredecessor,
    tables_by_name: Mapping[str, str],
    *,
    base_origin_guard: str,
) -> int:
    seed_table = tables_by_name["_geo_delta_seed_lks"]
    dirty_npis_table = tables_by_name["_geo_delta_dirty_npis"]
    has_base_inferred = await _has_column_on_relation(connection, base_sql, "inferred_npi")
    base_eff_npi = "COALESCE(a.npi, a.inferred_npi)" if has_base_inferred else "a.npi"
    npi_arms = [
        f"SELECT COALESCE(p.npi, p.inferred_npi) AS npi FROM ONLY {seed_table} s JOIN ONLY {pred.geo_table} p "
        "ON p.location_key = s.location_key WHERE COALESCE(p.npi, p.inferred_npi) IS NOT NULL",
        f"SELECT {base_eff_npi} AS npi FROM ONLY {seed_table} s JOIN ONLY {base_sql} a "
        f"ON a.location_key = s.location_key WHERE {base_eff_npi} IS NOT NULL{base_origin_guard}",
    ]
    for custom_rel in (pred.custom_relation, layout.custom):
        if custom_rel is None:
            continue
        custom_sql = qualified_relation(custom_rel)
        has_custom_inferred = await _has_column_on_relation(connection, custom_sql, "inferred_npi")
        custom_eff_npi = "COALESCE(c.npi, c.inferred_npi)" if has_custom_inferred else "c.npi"
        npi_arms.append(
            f"SELECT {custom_eff_npi} AS npi FROM ONLY {seed_table} s "
            f"JOIN ONLY {custom_sql} c ON c.location_key = s.location_key WHERE {custom_eff_npi} IS NOT NULL"
        )
    async with optional_build_settings_scope(connection, extra_settings=(("enable_nestloop", "on"),)):
        await connection.execute(
            f"CREATE UNLOGGED TABLE {dirty_npis_table} WITH (autovacuum_enabled = false) AS "
            f"SELECT DISTINCT npi FROM ({' UNION '.join(npi_arms)}) dn"
        )
        await connection.execute(f"ALTER TABLE {dirty_npis_table} ADD PRIMARY KEY (npi)")
        await connection.execute(f"ANALYZE {dirty_npis_table}")
    dirty_npi_count = int(await connection.fetchval(f"SELECT count(*)::bigint FROM ONLY {dirty_npis_table}") or 0)
    if dirty_npi_count > 0:
        has_npi_index = await _has_npi_btree_index(connection, base_sql)
        if not has_npi_index and await heap_page_count(connection, base_sql) >= _SMALL_BASE_SCAN_MAX_PAGES:
            raise _GeoDeltaFallback("base_missing_npi_index")
    return dirty_npi_count


async def _materialize_recompute_table(
    connection: Any,
    layout: CompactNetworkLayout,
    base_sql: str,
    tables_by_name: Mapping[str, str],
    *,
    dirty_npi_count: int,
    base_origin_guard: str,
) -> int:
    seed_table = tables_by_name["_geo_delta_seed_lks"]
    dirty_npis_table = tables_by_name["_geo_delta_dirty_npis"]
    recompute_table = tables_by_name["_geo_delta_recompute"]
    curr_dict = f"{compact_identifier(layout.artifacts[0].schema_name)}.network_office_dict"
    recompute_arms = [
        f"SELECT cd.location_key, cd.network_ids FROM ONLY {seed_table} s "
        f"JOIN ONLY {curr_dict} cd ON cd.location_key = s.location_key"
    ]
    if dirty_npi_count > 0:
        recompute_arms.append(
            f"SELECT cd.location_key, cd.network_ids FROM ONLY {dirty_npis_table} d "
            f"JOIN ONLY {base_sql} a ON a.npi = d.npi "
            f"JOIN ONLY {curr_dict} cd ON cd.location_key = a.location_key WHERE TRUE{base_origin_guard}"
        )
        if layout.custom is not None:
            recompute_arms.append(
                f"SELECT cd.location_key, cd.network_ids FROM ONLY {dirty_npis_table} d "
                f"JOIN ONLY {qualified_relation(layout.custom)} c ON c.npi = d.npi "
                f"JOIN ONLY {curr_dict} cd ON cd.location_key = c.location_key"
            )
    async with optional_build_settings_scope(
        connection, extra_settings=(("work_mem", "512MB"), ("enable_nestloop", "on"))
    ):
        await connection.execute(
            f"CREATE UNLOGGED TABLE {recompute_table} WITH (autovacuum_enabled = false) AS "
            f"SELECT DISTINCT ON (location_key) location_key, network_ids "
            f"FROM ({' UNION ALL '.join(recompute_arms)}) rc ORDER BY location_key"
        )
        await connection.execute(f"ALTER TABLE {recompute_table} ADD PRIMARY KEY (location_key)")
        await connection.execute(f"ANALYZE {recompute_table}")
    return int(await fetch_parallel_val(connection, f"SELECT count(*)::bigint FROM ONLY {recompute_table}") or 0)


async def _materialize_exclude_and_verify_conservation(
    connection: Any,
    pred: _VerifiedGeoPredecessor,
    tables_by_name: Mapping[str, str],
    counts: tuple[int, int, int, int, int, float],
) -> int:
    curr_dict_count, pred_geo_count, seed_count, dirty_npi_count, recompute_count, plan_started = counts
    exclude_table = tables_by_name["_geo_delta_exclude_pred"]
    await connection.execute(
        f"CREATE UNLOGGED TABLE {exclude_table} WITH (autovacuum_enabled = false) AS "
        f"SELECT location_key FROM ONLY {tables_by_name['_geo_delta_seed_lks']} "
        f"UNION SELECT location_key FROM ONLY {tables_by_name['_geo_delta_recompute']}"
    )
    await connection.execute(f"ALTER TABLE {exclude_table} ADD PRIMARY KEY (location_key)")
    await connection.execute(f"ANALYZE {exclude_table}")
    excluded_existing = int(
        await fetch_parallel_val(
            connection,
            f"SELECT count(*)::bigint FROM ONLY {pred.geo_table} p "
            f"JOIN ONLY {exclude_table} ex ON ex.location_key = p.location_key",
        )
        or 0
    )
    carried_count = pred_geo_count - excluded_existing
    if carried_count + recompute_count != curr_dict_count:
        raise _GeoDeltaFallback(
            f"delta_conservation_mismatch:carried={carried_count},recompute={recompute_count},dict={curr_dict_count}"
        )
    log_substep_elapsed(
        "geo_delta_plan",
        time.monotonic() - plan_started,
        metrics={
            "seed": seed_count,
            "dirty_npis": dirty_npi_count,
            "recompute": recompute_count,
            "carried": carried_count,
            "excluded": excluded_existing,
        },
    )
    return excluded_existing


async def _expand_dirty_npis_and_recompute_set(
    connection: Any,
    layout: CompactNetworkLayout,
    current_base: CompactAddressRelation,
    pred: _VerifiedGeoPredecessor,
    tables_by_name: Mapping[str, str],
    *,
    counts: tuple[int, int, int, float],
) -> tuple[int, int]:
    """Expand seed_dirty_lks to full per-NPI closure for office_key parity and verify count conservation."""
    curr_dict_count, pred_geo_count, seed_count, plan_started = counts
    if seed_count == 0:
        if pred_geo_count != curr_dict_count:
            raise _GeoDeltaFallback(f"delta_zero_seed_count_mismatch:pred={pred_geo_count},dict={curr_dict_count}")
        log_substep_elapsed(
            "geo_delta_plan",
            time.monotonic() - plan_started,
            metrics={"seed": 0, "dirty_npis": 0, "recompute": 0, "carried": pred_geo_count, "excluded": 0},
        )
        return 0, 0
    base_sql = qualified_relation(current_base)
    has_row_origin = await _has_column_on_relation(connection, base_sql, "row_origin")
    base_origin_guard = " AND COALESCE(a.row_origin, 'base') <> 'network_custom'" if has_row_origin else ""
    drop_sql = ",".join(
        tables_by_name[name] for name in ("_geo_delta_dirty_npis", "_geo_delta_recompute", "_geo_delta_exclude_pred")
    )
    await connection.execute(f"DROP TABLE IF EXISTS {drop_sql}")
    dirty_npi_count = await _materialize_dirty_npis(
        connection, layout, base_sql, pred, tables_by_name, base_origin_guard=base_origin_guard
    )
    recompute_count = await _materialize_recompute_table(
        connection,
        layout,
        base_sql,
        tables_by_name,
        dirty_npi_count=dirty_npi_count,
        base_origin_guard=base_origin_guard,
    )
    recompute_limit = max(_RECOMPUTE_BAILOUT_FLOOR, int(curr_dict_count * _RECOMPUTE_BAILOUT_RATIO))
    if recompute_count > recompute_limit:
        raise _GeoDeltaFallback(f"recompute_count_exceeded:{recompute_count}>{recompute_limit}")
    excluded_existing = await _materialize_exclude_and_verify_conservation(
        connection,
        pred,
        tables_by_name,
        (curr_dict_count, pred_geo_count, seed_count, dirty_npi_count, recompute_count, plan_started),
    )
    return recompute_count, excluded_existing


_PARALLEL_DELTA_STAGE_MIN_ROWS = 4_096
_PARALLEL_DELTA_STAGE_SHARDS = 24
_PARALLEL_DELTA_STAGE_WORKERS = 6


def _delta_stage_shard_sql(target_table: str, recompute_table: str, layout: CompactNetworkLayout) -> str:
    from process.network_geo_search import (
        _GEO,
        _LOCATION_COLUMNS,
        _STAGED_COLUMNS,
        _office_page_arms,
    )
    from process.network_geo_search_parallel import LOO_CARRY_COLUMNS, OFFICE_STAGED_CARRY_COLUMNS

    columns = ",".join(
        "a." + compact_identifier(name)
        for name in (*_LOCATION_COLUMNS, *LOO_CARRY_COLUMNS, *OFFICE_STAGED_CARRY_COLUMNS)
    )
    target_columns = ",".join(compact_identifier(name) for name in _STAGED_COLUMNS)
    office_arms = _office_page_arms(layout)
    return f"""WITH networks AS MATERIALIZED (
      SELECT location_key, network_ids AS canonical_network_ids
      FROM ONLY {recompute_table}
      WHERE location_key COLLATE "C" >= $1::text COLLATE "C"
        AND location_key COLLATE "C" <= $2::text COLLATE "C"
    ), key_arr AS MATERIALIZED (
      SELECT coalesce(array_agg(location_key ORDER BY location_key),'{{}}'::text[]) AS keys FROM networks
    ), addr_page AS (
      SELECT {columns} FROM key_arr ka CROSS JOIN LATERAL ({office_arms}) a
    ), expected AS MATERIALIZED (
      SELECT {columns},{_GEO} AS geo,networks.canonical_network_ids,
             COALESCE(a.confidence_score,0)::smallint AS max_network_score,
             array_fill(COALESCE(a.confidence_score,0)::smallint,ARRAY[cardinality(networks.canonical_network_ids)]) AS network_scores
      FROM networks JOIN addr_page a ON a.location_key=networks.location_key
    ), inserted AS (
      INSERT INTO {target_table} ({target_columns}) SELECT {target_columns} FROM expected RETURNING 1
    )
    SELECT (SELECT count(*)::bigint FROM inserted) AS row_count,
           (SELECT count(*)::bigint FROM inserted) <> (SELECT count(*)::bigint FROM expected) AS differs"""


async def _run_delta_stage_shard(
    pool: Any,
    snapshot_id: str,
    shard_sql: str,
    lo_key: str,
    hi_key: str,
) -> int:
    async with pool.acquire() as worker_conn:
        async with worker_conn.transaction(isolation="repeatable_read"):
            await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
            await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
            await disable_coordinator_timeouts(worker_conn)
            await worker_conn.execute("SET LOCAL work_mem = '256MB'")
            await worker_conn.execute("SET LOCAL enable_nestloop = on")
            outcome = await worker_conn.fetchrow(shard_sql, lo_key, hi_key)
            if outcome is None or outcome["differs"] is not False:
                raise _GeoDeltaFallback("parallel_delta_stage_shard_differs")
            return int(outcome["row_count"])


def _select_delta_group_error(exc_group: ExceptionGroup) -> BaseException:
    leaves: list[BaseException] = []
    pending_errors: list[BaseException] = list(exc_group.exceptions)
    while pending_errors:
        current = pending_errors.pop(0)
        if isinstance(current, BaseExceptionGroup):
            pending_errors[:0] = list(current.exceptions)
        else:
            leaves.append(current)
    for error in leaves:
        if isinstance(error, _GeoDeltaFallback):
            return error
    for error in leaves:
        if getattr(error, "sqlstate", None) != "22023":
            return error
    return leaves[0]


async def _run_delta_stage_wave(
    pool: Any, snapshot_id: str, shard_sql: str, wave_ranges: list[tuple[str, str]]
) -> tuple[int, BaseException | None]:
    import asyncio

    tasks: list[asyncio.Task[int]] = []
    try:
        async with asyncio.TaskGroup() as group:
            for lo_key, hi_key in wave_ranges:
                tasks.append(group.create_task(_run_delta_stage_shard(pool, snapshot_id, shard_sql, lo_key, hi_key)))
    except ExceptionGroup as exc_group:
        return 0, _select_delta_group_error(exc_group)
    return sum(task.result() for task in tasks), None


async def _pin_delta_stage_wave_snapshot(
    connection: Any, stage_ctx: _DeltaStageContext, base_rel: CompactAddressRelation
) -> tuple[CompactAddressRelation, str]:
    import re

    pinned_base = await phase_address_heap(connection, base_rel)
    lock_targets = [f"ONLY {qualified_relation(pinned_base)}", f"ONLY {stage_ctx.recompute_table}"]
    if stage_ctx.layout.custom is not None:
        lock_targets.append(f"ONLY {qualified_relation(stage_ctx.layout.custom)}")
    await connection.execute(f"LOCK TABLE {', '.join(lock_targets)} IN ACCESS SHARE MODE")
    snapshot_id = str(await connection.fetchval("SELECT pg_catalog.pg_export_snapshot()") or "")
    if not re.fullmatch(r"[0-9A-Fa-f-]+", snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    return pinned_base, snapshot_id


async def _try_stage_delta_rows_parallel(connection: Any, stage_ctx: _DeltaStageContext) -> int | None:
    from process.network_ctid_waves import clamped_pool_workers, is_transaction_read_only
    from process.network_phase_transactions import can_commit_phase, current_worker_pool_factory

    pool_factory = current_worker_pool_factory()
    if (
        stage_ctx.recompute_count < _PARALLEL_DELTA_STAGE_MIN_ROWS
        or pool_factory is None
        or not can_commit_phase(connection)
        or await is_transaction_read_only(connection)
    ):
        return None
    range_rows = await connection.fetch(
        f'SELECT min(location_key COLLATE "C")::text AS lo_key, max(location_key COLLATE "C")::text AS hi_key '
        f'FROM (SELECT location_key, ntile($1::integer) OVER (ORDER BY location_key COLLATE "C") AS bucket '
        f"FROM ONLY {stage_ctx.recompute_table}) b GROUP BY bucket ORDER BY bucket",
        min(_PARALLEL_DELTA_STAGE_SHARDS, stage_ctx.recompute_count),
    )
    key_ranges = [(str(entry["lo_key"]), str(entry["hi_key"])) for entry in range_rows]
    if len(key_ranges) <= 1 or not await commit_phase_delta(connection):
        return None
    await disable_coordinator_timeouts(connection)
    requested_workers = min(_PARALLEL_DELTA_STAGE_WORKERS, len(key_ranges))
    total_staged = 0
    selected_error: BaseException | None = None
    async with pool_factory(max_workers=requested_workers) as pool:
        worker_count = min(clamped_pool_workers(requested_workers, pool), len(key_ranges))
        if worker_count < 2:
            return None
        pinned_base, snapshot_id = await _pin_delta_stage_wave_snapshot(connection, stage_ctx, stage_ctx.layout.base)
        for wave_start in range(0, len(key_ranges), worker_count):
            if wave_start > 0 and await commit_phase_delta(connection, after_seconds=15.0):
                await disable_coordinator_timeouts(connection)
                pinned_base, snapshot_id = await _pin_delta_stage_wave_snapshot(connection, stage_ctx, pinned_base)
            wave_layout = replace_compact_layout_base(stage_ctx.layout, pinned_base)
            shard_sql = _delta_stage_shard_sql(stage_ctx.staged_table, stage_ctx.recompute_table, wave_layout)
            wave_staged, selected_error = await _run_delta_stage_wave(
                pool, snapshot_id, shard_sql, key_ranges[wave_start : wave_start + worker_count]
            )
            if selected_error is not None:
                break
            total_staged += wave_staged
    if selected_error is not None:
        raise selected_error
    return total_staged


async def _stage_and_check_delta_rows(
    connection: Any, stage_ctx: _DeltaStageContext
) -> tuple[CompactNetworkLayout, bool]:
    from process.network_geo_search import _has_staged_populated_scores, _page_single_artifact_relation

    staged_rows = await _try_stage_delta_rows_parallel(connection, stage_ctx)
    if staged_rows is None:
        async with optional_build_settings_scope(connection):
            staged_rows = await _page_single_artifact_relation(
                connection,
                stage_ctx.staged_table,
                stage_ctx.recompute_table,
                stage_ctx.layout,
                networks_column="network_ids",
            )
    if staged_rows != stage_ctx.recompute_count:
        raise _GeoDeltaFallback(f"staged_delta_count_mismatch:{staged_rows}!={stage_ctx.recompute_count}")
    await commit_phase(connection)
    has_delta_scores = await _has_staged_populated_scores(connection, stage_ctx.staged_table, stage_ctx.recompute_count)
    if await _has_legacy_null_logit_rows(connection, stage_ctx.staged_table):
        raise _GeoDeltaFallback("delta_has_legacy_null_logits")
    delta_layout = replace_compact_layout_base(
        stage_ctx.layout, await phase_address_heap(connection, stage_ctx.layout.base)
    )
    return delta_layout, has_delta_scores


async def _prepare_delta_staged_inputs(connection: Any, stage_ctx: _DeltaStageContext) -> _DeltaStagedOutputs:
    """Stage dirty offices, verify LOO plan stability, build delta office map, and materialize delta NPI facts."""
    from process.network_geo_search_enrichment_overlap import run_office_map_with_overlapped_enrichment
    from process.network_geo_search_loo import (
        _materialize_inline_loo_scores_table,
        _materialize_npi_enrichment_table,
        _resolve_staged_loo_context,
    )

    delta_layout, has_delta_scores = await _stage_and_check_delta_rows(connection, stage_ctx)
    loo_context = await _resolve_staged_loo_context(
        connection,
        stage_ctx.staged_table,
        delta_layout,
        control_schema=stage_ctx.control_schema,
        expected_staged_rows=stage_ctx.recompute_count,
        has_legacy_null_logits=False,
    )
    _, has_carried_loo, _has_staged_premise_key, loo_plan, loo_scores_table = loo_context
    if serialize_loo_plan_summary(loo_plan) != stage_ctx.expected_loo_summary_by_field:
        raise _GeoDeltaFallback("loo_plan_changed_during_build")
    delta_layout = replace_compact_layout_base(delta_layout, await phase_address_heap(connection, delta_layout.base))
    if loo_plan is not None and loo_scores_table is None:
        loo_scores_table = await _materialize_inline_loo_scores_table(
            connection,
            stage_ctx.schema_name,
            stage_ctx.staged_table,
            delta_layout,
            loo_plan,
            has_carried_loo=has_carried_loo,
        )
    office_map_table, prebuilt_npi = await run_office_map_with_overlapped_enrichment(
        connection,
        delta_layout,
        stage_ctx.staged_table,
        loo_context,
        loo_scores_table=loo_scores_table,
        enrichment=stage_ctx.enrichment if stage_ctx.enrichment.has_provider_facts else None,
    )
    npi_enrichment_table: str | None = None
    if stage_ctx.enrichment.has_provider_facts:
        if prebuilt_npi is not None:
            npi_enrichment_table, npi_input_during = prebuilt_npi
        else:
            npi_enrichment_table, npi_input_during = await _materialize_npi_enrichment_table(
                connection, stage_ctx.schema_name, stage_ctx.enrichment, npi_filter_table=stage_ctx.staged_table
            )
        if npi_input_during != stage_ctx.pred_npi_input:
            raise _GeoDeltaFallback("npi_rotated_during_enrichment")
    return _DeltaStagedOutputs(loo_scores_table, office_map_table, npi_enrichment_table, has_delta_scores)


def _custom_score_probe_arm(
    table: str,
    base_sql: str,
    custom_sql: str,
    *,
    has_custom_weights: bool,
    has_custom_logit: bool,
    has_base_logit: bool,
) -> str | None:
    if has_custom_weights:
        if has_base_logit:
            custom_expr = "c.global_logit" if has_custom_logit else "NULL"
            return (
                f"SELECT 1 FROM ONLY {table} g JOIN ONLY {custom_sql} c USING (location_key) "
                f"LEFT JOIN ONLY {base_sql} a ON a.location_key = g.location_key "
                f"WHERE (CASE WHEN c.payer_positive_logits IS NOT NULL THEN {custom_expr} ELSE a.global_logit END) "
                "IS NOT NULL AND g.confidence_score IS NOT NULL"
            )
        if has_custom_logit:
            return (
                f"SELECT 1 FROM ONLY {table} g JOIN ONLY {custom_sql} c USING (location_key) "
                "WHERE c.payer_positive_logits IS NOT NULL AND c.global_logit IS NOT NULL "
                "AND g.confidence_score IS NOT NULL"
            )
        return None
    if has_base_logit:
        return (
            f"SELECT 1 FROM ONLY {table} g JOIN ONLY {custom_sql} c USING (location_key) "
            f"JOIN ONLY {base_sql} a ON a.location_key = g.location_key "
            "WHERE a.global_logit IS NOT NULL AND g.confidence_score IS NOT NULL"
        )
    return None


async def _has_delta_populated_scores(
    connection: Any,
    table: str,
    layout: CompactNetworkLayout,
    pred: _VerifiedGeoPredecessor,
    *,
    score_state: tuple[int, int, int, int, bool],
) -> bool:
    ctas_rows, carried_rows, excluded_existing, recompute_count, has_delta_scores = score_state
    if ctas_rows == 0:
        return True
    if recompute_count > 0 and has_delta_scores:
        return True
    if carried_rows <= 0 or pred.geo_receipt_by_field.get("scores_populated") is False:
        return False
    if excluded_existing == 0 and recompute_count == 0 and carried_rows == ctas_rows:
        return True
    base_sql = qualified_relation(layout.base)
    has_base_logit = await _has_column_on_relation(connection, base_sql, "global_logit")
    has_row_origin = await _has_column_on_relation(connection, base_sql, "row_origin")
    origin_guard = " AND COALESCE(a.row_origin, 'base') <> 'network_custom'" if has_row_origin else ""
    arms: list[str] = []
    if has_base_logit:
        custom_guard = (
            f" AND NOT EXISTS (SELECT 1 FROM ONLY {qualified_relation(layout.custom)} c WHERE c.location_key = g.location_key)"
            if layout.custom is not None
            else ""
        )
        arms.append(
            f"SELECT 1 FROM ONLY {table} g JOIN ONLY {base_sql} a USING (location_key) "
            f"WHERE a.global_logit IS NOT NULL AND g.confidence_score IS NOT NULL{origin_guard}{custom_guard}"
        )
    if layout.custom is not None:
        custom_sql = qualified_relation(layout.custom)
        custom_arm = _custom_score_probe_arm(
            table,
            base_sql,
            custom_sql,
            has_custom_weights=await _has_column_on_relation(connection, custom_sql, "payer_positive_logits"),
            has_custom_logit=await _has_column_on_relation(connection, custom_sql, "global_logit"),
            has_base_logit=has_base_logit,
        )
        if custom_arm is not None:
            arms.append(custom_arm)
    if not arms:
        return False
    probe_sql = " OR ".join(f"EXISTS ({arm})" for arm in arms)
    async with optional_build_settings_scope(connection, extra_settings=(("enable_nestloop", "on"),)):
        return bool(await connection.fetchval(f"SELECT {probe_sql}"))


async def _create_delta_shell_tables(
    connection: Any, schema_name: str, pinned_layout: CompactNetworkLayout
) -> tuple[list[tuple[str, str, bool]], tuple[str, ...]]:
    from process.network_geo_search import TABLE, _drop_geo_projection_tables, _geo_projection_shape_clauses

    table = compact_identifier(schema_name) + "." + compact_identifier(TABLE)
    staged = compact_identifier(schema_name) + "." + compact_identifier(TABLE + "_staged")
    _staged_shape, table_shape = _geo_projection_shape_clauses(pinned_layout)
    await _drop_geo_projection_tables(connection, schema_name, staged=staged, table=table)
    await connection.execute(f"CREATE TABLE {table} WITH (autovacuum_enabled = false) {table_shape}")
    await connection.execute(
        f"ALTER TABLE {table} "
        "ALTER COLUMN location_key SET NOT NULL, ALTER COLUMN canonical_network_ids SET NOT NULL, "
        "ALTER COLUMN npi_exists SET NOT NULL, ALTER COLUMN zip5_valid SET NOT NULL, "
        "ALTER COLUMN shares_office SET NOT NULL, "
        "ADD CHECK(address_key IS NULL OR office_key IS NOT NULL), "
        "ADD CHECK(cardinality(canonical_network_ids)>0 AND array_position(canonical_network_ids,NULL) IS NULL)"
    )
    expected_signature = await table_column_signature(connection, table)
    return expected_signature, tuple(col_name for col_name, _col_type, _not_null in expected_signature)


async def _initialize_and_plan_delta(
    connection: Any,
    schema_name: str,
    pinned_layout: CompactNetworkLayout,
    current_base: CompactAddressRelation,
    pred: _VerifiedGeoPredecessor,
    *,
    changed_loo_nets: tuple[int, ...],
) -> _DeltaPlanMetrics:
    """Create target shell table, verify predecessor schema parity, and plan delta office closure."""
    tables_by_name = _delta_table_names(schema_name)
    expected_signature, public_columns = await _create_delta_shell_tables(connection, schema_name, pinned_layout)
    await _lock_predecessor_relations(connection, pred, full=True)
    if await table_column_signature(connection, pred.geo_table) != expected_signature:
        raise _GeoDeltaFallback("predecessor_column_signature_differs")
    curr_dict = f"{compact_identifier(pinned_layout.artifacts[0].schema_name)}.network_office_dict"
    curr_dict_count = int(await fetch_parallel_val(connection, f"SELECT count(*)::bigint FROM ONLY {curr_dict}") or 0)
    receipt_row_count = pred.geo_receipt_by_field.get("row_count")
    pred_geo_count = (
        int(receipt_row_count)
        if type(receipt_row_count) is int and receipt_row_count > 0
        else int(await fetch_parallel_val(connection, f"SELECT count(*)::bigint FROM ONLY {pred.geo_table}") or 0)
    )
    if curr_dict_count == 0 or pred_geo_count == 0:
        raise _GeoDeltaFallback("empty_dict_or_predecessor")
    plan_started = time.monotonic()
    seed_count = await _populate_seed_dirty_lks(
        connection,
        pinned_layout,
        pred,
        tables_by_name["_geo_delta_seed_lks"],
        changed_loo_nets=changed_loo_nets,
        curr_dict_count=curr_dict_count,
    )
    recompute_count, excluded_existing = await _expand_dirty_npis_and_recompute_set(
        connection,
        pinned_layout,
        current_base,
        pred,
        tables_by_name,
        counts=(curr_dict_count, pred_geo_count, seed_count, plan_started),
    )
    return _DeltaPlanMetrics(
        expected_signature, public_columns, curr_dict_count, pred_geo_count, recompute_count, excluded_existing
    )


async def _verify_post_ctas_inputs(
    connection: Any,
    layout: CompactNetworkLayout,
    verified: _VerifiedInputs,
    *,
    control_schema: str | None,
) -> dict[str, object] | None:
    from process.network_geo_search_loo import _confirm_consistent_npi_input, _resolve_loo_score_plan

    verified_npi_input: dict[str, object] | None = None
    if verified.enrichment.has_provider_facts:
        verified_npi_input = await _confirm_consistent_npi_input(
            connection, verified.enrichment, verified.npi_input_before
        )
        if verified_npi_input != verified.npi_input_before:
            raise _GeoDeltaFallback("npi_rotated_after_ctas")
    else:
        await commit_phase_delta(connection)
    refreshed_base = await phase_address_heap(connection, layout.base)
    if await read_geo_ref_generations(connection, refreshed_base.schema_name) != verified.ref_generations_by_importer:
        raise _GeoDeltaFallback("reference_family_rotated_after_ctas")
    post_loo_plan = await _resolve_loo_score_plan(
        connection, refreshed_base, custom_relation=layout.custom, control_schema=control_schema
    )
    if serialize_loo_plan_summary(post_loo_plan) != verified.curr_loo_summary_by_field:
        raise _GeoDeltaFallback("loo_plan_rotated_after_ctas")
    return verified_npi_input


def _delta_ctas_lock_tables(
    pred: _VerifiedGeoPredecessor, delta_inputs: DeltaGeoCtasInputs, plan: _DeltaPlanMetrics, ctas_enrichment: Any
) -> list[str]:
    has_recompute = plan.recompute_count > 0 and ctas_enrichment is not None
    needs_raw_npi = has_recompute and not delta_inputs.npi_enrichment_table
    lock_tables = [
        pred.geo_table,
        delta_inputs.exclude_pred_table,
        delta_inputs.staged_table,
        delta_inputs.loo_scores_table,
        delta_inputs.office_map_table,
        delta_inputs.npi_enrichment_table,
        ctas_enrichment.zcta_table if has_recompute else None,
        ctas_enrichment.npi_table if needs_raw_npi else None,
        ctas_enrichment.npi_taxonomy_table if needs_raw_npi else None,
        ctas_enrichment.nucc_table if needs_raw_npi else None,
    ]
    return [rel for rel in lock_tables if rel]


async def _materialize_and_verify_delta_ctas(
    connection: Any,
    schema_name: str,
    pred: _VerifiedGeoPredecessor,
    plan: _DeltaPlanMetrics,
    staged_outputs: _DeltaStagedOutputs,
    *,
    verified: _VerifiedInputs,
) -> tuple[int, Any]:
    """Run ordered carry-forward + delta COPY FREEZE, clean up scratch tables, and verify schema."""
    from process.network_geo_search import DEFAULT_MIN_ADDRESS_SCORE, TABLE
    from process.network_geo_search_copy_freeze import populate_geo_target_copy_freeze
    from process.network_geo_search_loo import _confirm_ctas_zcta_enrichment, _drop_geo_ctas_scratch_tables

    table = compact_identifier(schema_name) + "." + compact_identifier(TABLE)
    staged = compact_identifier(schema_name) + "." + compact_identifier(TABLE + "_staged")
    tables_by_name = _delta_table_names(schema_name)
    if await commit_phase_delta(connection):
        await disable_coordinator_timeouts(connection)
    await _lock_predecessor_relations(connection, pred, full=False)
    ctas_enrichment = await _confirm_ctas_zcta_enrichment(connection, verified.enrichment)
    if bool(ctas_enrichment.zcta_table) != bool(pred.geo_receipt_by_field.get("zip5_valid_populated", False)):
        raise _GeoDeltaFallback("zcta_changed_before_ctas")
    delta_inputs = DeltaGeoCtasInputs(
        pred_geo_table=pred.geo_table,
        exclude_pred_table=tables_by_name["_geo_delta_exclude_pred"] if plan.excluded_existing > 0 else None,
        staged_table=staged if plan.recompute_count > 0 else None,
        loo_scores_table=staged_outputs.loo_scores_table,
        office_map_table=staged_outputs.office_map_table,
        npi_enrichment_table=staged_outputs.npi_enrichment_table,
    )
    streams = render_delta_geo_streams(
        delta_inputs, plan.public_columns, ctas_enrichment, default_min_score=DEFAULT_MIN_ADDRESS_SCORE
    )
    ctas_rows = await populate_geo_target_copy_freeze(
        connection,
        schema_name,
        TABLE,
        plan.public_columns,
        streams,
        input_lock_tables=_delta_ctas_lock_tables(pred, delta_inputs, plan, ctas_enrichment),
        log_label="geo_delta_ctas",
    )
    if ctas_rows != plan.curr_dict_count:
        raise _GeoDeltaFallback(f"delta_ctas_row_count_mismatch:{ctas_rows}!={plan.curr_dict_count}")
    await _drop_geo_ctas_scratch_tables(
        connection,
        (
            *tables_by_name.values(),
            staged_outputs.npi_enrichment_table,
            staged_outputs.office_map_table,
            staged_outputs.loo_scores_table,
            staged,
        ),
    )
    actual_signature = await table_column_signature(connection, table)
    if plan.expected_signature and actual_signature != plan.expected_signature:
        raise ValueError("Network geo search delta COPY column signature differs")
    return ctas_rows, ctas_enrichment


async def _finalize_delta_receipt(
    connection: Any,
    table: str,
    layout: CompactNetworkLayout,
    pred: _VerifiedGeoPredecessor,
    verified: _VerifiedInputs,
    *,
    ctas_enrichment: Any,
    score_state: tuple[int, int, int, int, bool],
    control_schema: str | None,
) -> tuple[dict[str, object], bool]:
    verified_npi_input = await _verify_post_ctas_inputs(connection, layout, verified, control_schema=control_schema)
    refreshed_layout = replace_compact_layout_base(layout, await phase_address_heap(connection, layout.base))
    has_populated_scores = await _has_delta_populated_scores(
        connection, table, refreshed_layout, pred, score_state=score_state
    )
    enrichment_receipt_by_field: dict[str, object] = {
        "zip5_valid_populated": bool(ctas_enrichment.zcta_table),
        "provider_facts_populated": bool(verified.enrichment.has_provider_facts and verified_npi_input is not None),
        "npi_input": verified_npi_input,
        "office_key_populated": True,
        "loo_plan_summary": verified.curr_loo_summary_by_field,
        "ref_generations": verified.ref_generations_by_importer,
    }
    return enrichment_receipt_by_field, has_populated_scores


async def _stage_delta_if_needed(
    connection: Any,
    schema_name: str,
    pinned_layout: CompactNetworkLayout,
    verified: _VerifiedInputs,
    plan: _DeltaPlanMetrics,
    *,
    control_schema: str | None,
) -> _DeltaStagedOutputs:
    from process.network_geo_search import TABLE, _geo_projection_shape_clauses

    if plan.recompute_count <= 0:
        return _DeltaStagedOutputs()
    staged = compact_identifier(schema_name) + "." + compact_identifier(TABLE + "_staged")
    staged_shape, _table_shape = _geo_projection_shape_clauses(pinned_layout)
    await connection.execute(f"CREATE UNLOGGED TABLE {staged} WITH (autovacuum_enabled = false) {staged_shape}")
    stage_ctx = _DeltaStageContext(
        schema_name,
        staged,
        _delta_table_names(schema_name)["_geo_delta_recompute"],
        pinned_layout,
        verified.enrichment,
        plan.recompute_count,
        verified.npi_input_before,
        verified.curr_loo_summary_by_field,
        control_schema,
    )
    return await _prepare_delta_staged_inputs(connection, stage_ctx)


async def _stage_and_materialize_delta(
    connection: Any,
    schema_name: str,
    pinned_layout: CompactNetworkLayout,
    pred: _VerifiedGeoPredecessor,
    plan: _DeltaPlanMetrics,
    verified: _VerifiedInputs,
    *,
    control_schema: str | None,
) -> tuple[_DeltaStagedOutputs, int, Any]:
    from process.network_geo_search_parallel import ref_generation_observation_scope

    with ref_generation_observation_scope(pinned_layout.base.schema_name) as ref_observations:
        staged_outputs = await _stage_delta_if_needed(
            connection, schema_name, pinned_layout, verified, plan, control_schema=control_schema
        )
        ctas_rows, ctas_enrichment = await _materialize_and_verify_delta_ctas(
            connection, schema_name, pred, plan, staged_outputs, verified=verified
        )
    if any(obs != verified.ref_generations_by_importer for obs in ref_observations):
        raise _GeoDeltaFallback("reference_family_rotated_during_build")
    if (
        plan.recompute_count > 0
        and (ctas_enrichment.zcta_table or verified.enrichment.nucc_table)
        and not ref_observations
    ):
        raise _GeoDeltaFallback("reference_family_observation_missing")
    return staged_outputs, ctas_rows, ctas_enrichment


async def _execute_delta_build(
    connection: Any,
    copy_target: Any,
    layout: CompactNetworkLayout,
    ctx: GeoDeltaPredecessorContext,
    *,
    has_source_count: bool,
    has_telehealth_only: bool = False,
    control_schema: str | None,
) -> tuple[int, dict[str, object], bool, int]:
    """Execute verified predecessor carry-forward + recomputed delta merge prior to index creation."""
    from process.network_geo_search import TABLE
    from process.network_geo_search_loo import _cleanup_geo_search_scratch_tables

    if hasattr(connection, "is_in_transaction") and connection.is_in_transaction():
        await disable_coordinator_timeouts(connection)
    schema_name = copy_target.schema_name
    table = compact_identifier(schema_name) + "." + compact_identifier(TABLE)
    pred = await _resolve_verified_predecessor(
        connection,
        copy_target,
        layout,
        ctx,
        has_source_count=has_source_count,
        has_telehealth_only=has_telehealth_only,
    )
    current_base = await phase_address_heap(connection, layout.base)
    pinned_layout = replace_compact_layout_base(layout, current_base)
    verified = await _verify_enrichment_and_loo_compatibility(
        connection, pinned_layout, current_base, pred, control_schema=control_schema
    )
    register_phase_rollback_cleanup(
        connection, lambda: _cleanup_geo_search_scratch_tables(connection, schema_name, has_office_target=True)
    )
    plan = await _initialize_and_plan_delta(
        connection, schema_name, pinned_layout, current_base, pred, changed_loo_nets=verified.changed_loo_nets
    )
    staged_outputs, ctas_rows, ctas_enrichment = await _stage_and_materialize_delta(
        connection, schema_name, pinned_layout, pred, plan, verified, control_schema=control_schema
    )
    receipt_by_field, has_populated_scores = await _finalize_delta_receipt(
        connection,
        table,
        layout,
        pred,
        verified,
        ctas_enrichment=ctas_enrichment,
        score_state=(
            ctas_rows,
            plan.pred_geo_count - plan.excluded_existing,
            plan.excluded_existing,
            plan.recompute_count,
            staged_outputs.has_delta_scores,
        ),
        control_schema=control_schema,
    )
    return ctas_rows, receipt_by_field, has_populated_scores, pred.chain_depth + 1


async def try_build_incremental_geo_projection(
    connection: Any,
    copy_target: Any,
    layout: CompactNetworkLayout,
    *,
    predecessor_context: GeoDeltaPredecessorContext | None,
    has_source_count: bool,
    index_pool: Any = None,
    control_schema: str | None = None,
    concurrent_index_work: Any = None,
) -> tuple[int, dict[str, object], bool, int] | None:
    """Attempt predecessor carry-forward + delta merge for network_geo_search, failing closed to None."""
    from process.network_geo_search import TABLE, _build_geo_search_index, _drop_geo_projection_tables
    from process.registry_network_import_progress import network_publication_step

    if predecessor_context is None:
        return None
    await network_publication_step("Preparing geographic search")
    schema_name = copy_target.schema_name
    table = compact_identifier(schema_name) + "." + compact_identifier(TABLE)
    staged = compact_identifier(schema_name) + "." + compact_identifier(TABLE + "_staged")
    started = time.monotonic()
    try:
        ctas_rows, enrichment_receipt_by_field, has_populated_scores, next_depth = await _execute_delta_build(
            connection,
            copy_target,
            layout,
            predecessor_context,
            has_source_count=has_source_count,
            has_telehealth_only=predecessor_context.has_telehealth_only,
            control_schema=control_schema,
        )
    except _GeoDeltaFallback as fallback:
        _LOGGER.info("Falling back to full geo-search build for %s: %s", schema_name, fallback)
        await _drop_geo_projection_tables(connection, schema_name, staged=staged, table=table)
        if await commit_phase_delta(connection):
            await disable_coordinator_timeouts(connection)
        return None
    log_substep_elapsed(
        "geo_delta_pre_index",
        time.monotonic() - started,
        metrics={"rows": ctas_rows, "chain_depth": next_depth},
    )
    await _build_geo_search_index(
        connection,
        table,
        **({"index_pool": index_pool} if index_pool is not None else {}),
        **({"concurrent_index_work": concurrent_index_work} if concurrent_index_work is not None else {}),
    )
    return ctas_rows, enrichment_receipt_by_field, has_populated_scores, next_depth

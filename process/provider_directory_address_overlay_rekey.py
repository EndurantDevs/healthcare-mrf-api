# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Rekey, re-alias, and losslessly compact the Provider Directory address overlay in place."""

from __future__ import annotations

import json
import logging
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from functools import partial
from typing import Any, AsyncIterator

from process import provider_directory_address_batch as overlay_batch
from process import provider_directory_address_overlay_archive as overlay_archive
from process import provider_directory_address_overlay_verify as overlay_verify
from process import provider_directory_cms_preparation as cms_prep
from process import provider_directory_generic_source_policy as source_policy
from process.ext import address_batch_stage as batches
from process.ext.address_format import ADDRESS_FORMAT_SOURCE, ADDRESS_FORMAT_VERSION
from process.provider_directory_address_overlay_collapse import (
    COMPACT_CONTENT_KEY_COLUMNS,
    OVERLAY_MEMBER_COLUMN,
    REKEY_CONTENT_KEY_COLUMNS,
    member_array_sql,
    member_resource_id_sql,
    singleton_resource_guard_sql,
)
from process.provider_directory_address_overlay_components import (
    ADDRESS_OVERLAY_COMPONENTS,
    address_overlay_archive_coordinate_predicate,
)

OVERLAY_REKEY_TARGET = "address_overlay_rekey"
OVERLAY_COMPACT_TARGET = "address_overlay_compact"
OVERLAY_CONTROL_TARGETS = frozenset({OVERLAY_REKEY_TARGET, OVERLAY_COMPACT_TARGET})
LOGGER = logging.getLogger(__name__)
_EXPECTED_STATIC_PARAMS: dict[str, Any] = {
    "publish_artifacts_only": True,
    "publish_corroboration": False,
    "probe": False,
    "import_resources": False,
}
_RUNTIME_KEYS = frozenset({"test_mode", "run_id", "retry_of_run_id"})
_REKEY_CTAS_SESSION_SETTINGS = (
    "SET LOCAL enable_indexscan = off;",
    "SET LOCAL enable_incremental_sort = off;",
    "SET LOCAL enable_nestloop = off;",
    "SET LOCAL work_mem = '512MB';",
    "SET LOCAL max_parallel_workers_per_gather = 8;",
)
_OVERLAY_COLUMNS = (
    "source_record_id, source_id, last_seen_run_id, resource_type, resource_id, "
    "npi, address_key, premise_key, first_line, second_line, city_name, "
    "state_name, state_code, postal_code, country_code, telephone_number, "
    "fax_number, phone_number, fax_number_digits, lat, long, formatted_address, "
    "formatted_address_version, formatted_address_source, address_precision, "
    "source_updated_at, published_at, member_record_ids"
)


def _is_exact_nonempty_text(value: Any) -> bool:
    return type(value) is str and bool(value) and value == value.strip()


def is_ordinary_overlay_rekey_request(
    params: Any,
    *,
    allow_runtime_keys: bool = False,
) -> bool:
    """Recognize only the closed ordinary overlay-rekey or overlay-compact control contract."""
    if type(params) is not dict:
        return False
    target = params.get("publish_artifacts_targets")
    if type(target) is not str or target not in OVERLAY_CONTROL_TARGETS:
        return False
    allowed_extra = _RUNTIME_KEYS if allow_runtime_keys else frozenset()
    expected_keys = set(_EXPECTED_STATIC_PARAMS) | {"publish_artifacts_targets"}
    if set(params) - allowed_extra != expected_keys:
        return False
    if not all(
        type(params.get(key)) is type(expected) and params.get(key) == expected
        for key, expected in _EXPECTED_STATIC_PARAMS.items()
    ):
        return False
    if not allow_runtime_keys:
        return True
    if "test_mode" in params and params["test_mode"] is not False:
        return False
    if "run_id" in params and not _is_exact_nonempty_text(params["run_id"]):
        return False
    if "retry_of_run_id" in params and params["retry_of_run_id"] is not None:
        return _is_exact_nonempty_text(params["retry_of_run_id"])
    return True


def _distinct_overlay_inputs_sql(fhir: Any, target_ref: str) -> str:
    """Select distinct raw address tuples from the incumbent overlay table."""
    state_input = "COALESCE(NULLIF(overlay.state_name, ''), overlay.state_code)"
    country_input = fhir._country_restore_default_us_sql("overlay.country_code")
    return (
        f"SELECT overlay.first_line, overlay.second_line, overlay.city_name, "
        f"{state_input} AS state_name, overlay.postal_code, {country_input} AS country_code "
        f"FROM {target_ref} AS overlay"
    )


@asynccontextmanager
async def _rekey_batch_scope(
    fhir: Any,
    schema: str,
    run_id: str | None,
    target_ref: str,
    cancel_check: Any = None,
) -> AsyncIterator[str | None]:
    """Prepare and expose a committed distinct-address native cache for rekeying."""
    if fhir.overlay_keys._native_location_batch(fhir) is None:
        yield None
        return
    table = fhir._address_overlay_stage_table_name(fhir.overlay_keys._BUILD_SCOPE.get()[0] or run_id)
    async with batches.staged_address_fields(
        fhir.db,
        schema,
        table,
        _distinct_overlay_inputs_sql(fhir, target_ref),
        cancel_check=cancel_check,
        committed=True,
    ) as relation:
        token = overlay_batch._ACTIVE.set(relation)
        try:
            yield relation
        finally:
            overlay_batch._ACTIVE.reset(token)


@dataclass(frozen=True)
class _RekeyBatchExpressions:
    """SQL expressions for native or SQL overlay address canonicalization."""

    batch_join_sql: str
    address_key_expr: str
    state_code_expr: str
    formatted_address_expr: str


def _rekey_batch_expressions(
    fhir: Any,
    qschema: str,
    state_input: str,
    country_input: str,
    batch_relation: str | None,
) -> _RekeyBatchExpressions:
    """Build key, state, formatted-address, and JOIN SQL for native or SQL materialization."""
    sql_key = (
        f"{qschema}.addr_key_v1("
        f"overlay.first_line, overlay.second_line, overlay.city_name, "
        f"{state_input}, overlay.postal_code, {country_input})"
    )
    sql_state = f"{qschema}.addr_state_code_v1({state_input})"
    sql_fmt = (
        f"{qschema}.{fhir.ADDRESS_FORMAT_FUNCTION}("
        f"overlay.first_line, overlay.second_line, overlay.city_name, "
        f"overlay.state_name, overlay.postal_code, {country_input})"
    )
    if batch_relation is None:
        return _RekeyBatchExpressions("", sql_key, f"({sql_state})::varchar", sql_fmt)
    key_lookup = batches.lookup_key_sql(
        [
            "overlay.first_line",
            "overlay.second_line",
            "overlay.city_name",
            state_input,
            "overlay.postal_code",
            country_input,
        ]
    )
    batch_join_sql = f"LEFT JOIN {batch_relation} AS batch_fields ON batch_fields.lookup_key = {key_lookup}"
    address_key_expr = f"({batches.field_sql('batch_fields', 'address_key', f'{sql_key}::text')})::uuid"
    state_code_expr = f"({batches.field_sql('batch_fields', 'state_code', sql_state)})::varchar"
    native_fmt = batches.field_sql("batch_fields", "formatted_address", sql_fmt)
    formatted_address_expr = (
        f"CASE WHEN NULLIF(overlay.state_name, '') IS NOT NULL THEN {native_fmt} ELSE {sql_fmt} END"
    )
    return _RekeyBatchExpressions(batch_join_sql, address_key_expr, state_code_expr, formatted_address_expr)


def _rekey_archive_expressions(archive_refs: tuple[str, str] | None) -> tuple[str, str, str, str]:
    """Build archive coordinate and premise projections for the single-pass INSERT."""
    if archive_refs is None:
        return "", "stage_row.lat", "stage_row.long", "NULL::uuid"
    archive_ref, aliases_ref = archive_refs
    eligible = address_overlay_archive_coordinate_predicate()
    lat_expr = f"CASE WHEN {eligible} THEN COALESCE(stage_row.lat, archive.lat) ELSE stage_row.lat END"
    long_expr = f"CASE WHEN {eligible} THEN COALESCE(stage_row.long, archive.long) ELSE stage_row.long END"
    archive_join_sql = (
        f"LEFT JOIN {archive_ref} AS archive "
        "ON archive.address_key = stage_row.address_key "
        "AND archive.merged_into IS NULL "
        f"AND NOT EXISTS (SELECT 1 FROM {aliases_ref} AS active "
        "WHERE active.source_address_key = archive.address_key "
        "AND active.revoked_at IS NULL)"
    )
    return archive_join_sql, lat_expr, long_expr, "archive.premise_key"


def _collapsed_existing_members_sql(
    source_from_sql: str,
    inner_cols: str,
    outer_cols: str,
) -> str:
    """Collapse already-collapsed overlay inputs using unordered ARRAY_AGG + outer DISTINCT sort."""
    member_res_expr = member_resource_id_sql("src", "member.member_record_id")
    guard_sql = singleton_resource_guard_sql(
        "src",
        member_expr="member.member_record_id",
        resource_id_expr=member_res_expr,
    )
    inner_sql = (
        "SELECT MIN(member.member_record_id)::varchar AS source_record_id, "
        f"{inner_cols}, "
        f"(MIN(ARRAY[member.member_record_id, {member_res_expr}]))[2]::varchar AS resource_id, "
        "MAX(src.source_updated_at) AS source_updated_at, "
        "MAX(src.published_at) AS published_at, "
        "ARRAY_AGG(member.member_record_id) AS raw_members "
        f"FROM {source_from_sql} "
        f"CROSS JOIN LATERAL unnest({member_array_sql('src')}) AS member(member_record_id) "
        "WHERE src.address_key IS NOT NULL "
        f"GROUP BY {inner_cols}, {guard_sql}"
    )
    return (
        f"SELECT grouped.source_record_id, {outer_cols}, grouped.resource_id, "
        "grouped.source_updated_at, grouped.published_at, "
        "CASE WHEN cardinality(dedup.members) > 1 THEN dedup.members "
        f"ELSE NULL::varchar[] END AS {OVERLAY_MEMBER_COLUMN} "
        f"FROM ({inner_sql}) AS grouped "
        "CROSS JOIN LATERAL ("
        "SELECT ARRAY(SELECT DISTINCT m FROM unnest(grouped.raw_members) AS m ORDER BY m)::varchar[] AS members"
        ") AS dedup"
    )


def _collapsed_singleton_sql(
    source_from_sql: str,
    inner_cols: str,
    outer_cols: str,
) -> str:
    """Collapse proven-singleton overlay inputs with Partial GroupAggregate + outer sort."""
    guard_sql = singleton_resource_guard_sql("src")
    inner_sql = (
        "SELECT MIN(src.source_record_id)::varchar AS source_record_id, "
        f"{inner_cols}, "
        "(MIN(ARRAY[src.source_record_id, src.resource_id]))[2]::varchar AS resource_id, "
        "MAX(src.source_updated_at) AS source_updated_at, "
        "MAX(src.published_at) AS published_at, "
        "COUNT(*) AS member_count, "
        "ARRAY_AGG(src.source_record_id) AS raw_members "
        f"FROM {source_from_sql} "
        "WHERE src.address_key IS NOT NULL "
        f"GROUP BY {inner_cols}, {guard_sql}"
    )
    return (
        f"SELECT grouped.source_record_id, {outer_cols}, grouped.resource_id, "
        "grouped.source_updated_at, grouped.published_at, "
        "CASE WHEN grouped.member_count > 1 "
        "THEN ARRAY(SELECT m FROM unnest(grouped.raw_members) AS m ORDER BY m)::varchar[] "
        f"ELSE NULL::varchar[] END AS {OVERLAY_MEMBER_COLUMN} "
        f"FROM ({inner_sql}) AS grouped"
    )


def _collapsed_group_select_sql(
    source_from_sql: str,
    *,
    content_key_columns: tuple[str, ...],
    has_existing_members: bool,
) -> str:
    """Group identical content rows using parallelizable unordered ARRAY_AGG + outer sort."""
    inner_cols = ", ".join(f"src.{col}" for col in content_key_columns)
    outer_cols = ", ".join(f"grouped.{col}" for col in content_key_columns)
    if has_existing_members:
        return _collapsed_existing_members_sql(source_from_sql, inner_cols, outer_cols)
    return _collapsed_singleton_sql(source_from_sql, inner_cols, outer_cols)


def _typed_overlay_select_sql(
    collapsed_select_sql: str,
    *,
    archive_join_sql: str,
    premise_expr: str,
    lat_expr: str,
    long_expr: str,
) -> str:
    """Emit exact overlay column order and PostgreSQL types for CTAS and INSERT targets."""
    return (
        "SELECT "
        "stage_row.source_record_id::varchar AS source_record_id, "
        "stage_row.source_id::varchar(64) AS source_id, "
        "stage_row.last_seen_run_id::varchar(64) AS last_seen_run_id, "
        "stage_row.resource_type::varchar(64) AS resource_type, "
        "stage_row.resource_id::varchar(256) AS resource_id, "
        "stage_row.npi::bigint AS npi, "
        "stage_row.address_key::uuid AS address_key, "
        f"({premise_expr})::uuid AS premise_key, "
        "stage_row.first_line::varchar AS first_line, "
        "stage_row.second_line::varchar AS second_line, "
        "stage_row.city_name::varchar AS city_name, "
        "stage_row.state_name::varchar AS state_name, "
        "stage_row.state_code::varchar(2) AS state_code, "
        "stage_row.postal_code::varchar AS postal_code, "
        "stage_row.country_code::varchar AS country_code, "
        "stage_row.telephone_number::varchar AS telephone_number, "
        "stage_row.fax_number::varchar AS fax_number, "
        "stage_row.phone_number::varchar(15) AS phone_number, "
        "stage_row.fax_number_digits::varchar(15) AS fax_number_digits, "
        f"({lat_expr})::numeric AS lat, "
        f"({long_expr})::numeric AS long, "
        "stage_row.formatted_address::varchar AS formatted_address, "
        "stage_row.formatted_address_version::smallint AS formatted_address_version, "
        "stage_row.formatted_address_source::varchar(32) AS formatted_address_source, "
        "COALESCE(stage_row.address_precision, 'street')::varchar(32) AS address_precision, "
        "stage_row.source_updated_at::timestamp AS source_updated_at, "
        "COALESCE(stage_row.published_at, now())::timestamp AS published_at, "
        f"stage_row.{OVERLAY_MEMBER_COLUMN}::varchar[] AS {OVERLAY_MEMBER_COLUMN} "
        f"FROM ({collapsed_select_sql}) AS stage_row {archive_join_sql} "
        "WHERE stage_row.address_key IS NOT NULL"
    )


def _rekey_source_subquery_sql(
    target_ref: str,
    batch_exprs: _RekeyBatchExpressions,
    *,
    country_input: str,
    has_existing_members: bool,
) -> str:
    """Recompute address keys, state codes, and formatted labels from incumbent overlay fields."""
    inner_member_col = f", overlay.{OVERLAY_MEMBER_COLUMN}" if has_existing_members else ""
    return (
        "("
        "SELECT overlay.source_record_id, overlay.source_id, overlay.last_seen_run_id, "
        "overlay.resource_type, overlay.resource_id, overlay.npi, "
        f"{batch_exprs.address_key_expr} AS address_key, "
        "overlay.first_line, overlay.second_line, overlay.city_name, overlay.state_name, "
        f"{batch_exprs.state_code_expr} AS state_code, overlay.postal_code, "
        f"{country_input}::varchar AS country_code, "
        "overlay.telephone_number, overlay.fax_number, overlay.phone_number, "
        "overlay.fax_number_digits, overlay.lat, overlay.long, "
        f"{batch_exprs.formatted_address_expr} AS formatted_address, "
        f"{ADDRESS_FORMAT_VERSION}::smallint AS formatted_address_version, "
        f"'{ADDRESS_FORMAT_SOURCE}'::varchar AS formatted_address_source, "
        f"overlay.address_precision, overlay.source_updated_at, overlay.published_at{inner_member_col} "
        f"FROM {target_ref} AS overlay {batch_exprs.batch_join_sql}"
        ") AS src"
    )


def rekey_stage_select_sql(
    fhir: Any,
    schema: str,
    target_ref: str,
    *,
    batch_relation: str | None,
    archive_refs: tuple[str, str] | None,
    has_existing_members: bool = True,
) -> str:
    """Build the single-pass typed SELECT rekeying and collapsing incumbent overlay rows."""
    state_input = "COALESCE(NULLIF(overlay.state_name, ''), overlay.state_code)"
    country_input = fhir._country_restore_default_us_sql("overlay.country_code")
    batch_exprs = _rekey_batch_expressions(fhir, fhir._q(schema), state_input, country_input, batch_relation)
    archive_join_sql, lat_expr, long_expr, premise_expr = _rekey_archive_expressions(archive_refs)
    source_from_sql = _rekey_source_subquery_sql(
        target_ref,
        batch_exprs,
        country_input=country_input,
        has_existing_members=has_existing_members,
    )
    collapsed_select_sql = _collapsed_group_select_sql(
        source_from_sql,
        content_key_columns=REKEY_CONTENT_KEY_COLUMNS,
        has_existing_members=has_existing_members,
    )
    return _typed_overlay_select_sql(
        collapsed_select_sql,
        archive_join_sql=archive_join_sql,
        premise_expr=premise_expr,
        lat_expr=lat_expr,
        long_expr=long_expr,
    )


def compact_stage_select_sql(
    target_ref: str,
    *,
    has_existing_members: bool = True,
) -> str:
    """Build the direct pure-compaction SELECT preserving all incumbent canonical fields."""
    collapsed_select_sql = _collapsed_group_select_sql(
        f"{target_ref} AS src",
        content_key_columns=COMPACT_CONTENT_KEY_COLUMNS,
        has_existing_members=has_existing_members,
    )
    return _typed_overlay_select_sql(
        collapsed_select_sql,
        archive_join_sql="",
        premise_expr="stage_row.premise_key",
        lat_expr="stage_row.lat",
        long_expr="stage_row.long",
    )


def rekey_stage_insert_sql(
    fhir: Any,
    schema: str,
    stage_ref: str,
    target_ref: str,
    *,
    batch_relation: str | None,
    archive_refs: tuple[str, str] | None,
    has_existing_members: bool = True,
) -> str:
    """Build the single-pass INSERT rekeying and collapsing incumbent overlay rows into a stage."""
    select_sql = rekey_stage_select_sql(
        fhir,
        schema,
        target_ref,
        batch_relation=batch_relation,
        archive_refs=archive_refs,
        has_existing_members=has_existing_members,
    )
    return f"INSERT INTO {stage_ref} ({_OVERLAY_COLUMNS}) {select_sql};"


def rekey_stage_create_sql(
    fhir: Any,
    schema: str,
    stage_ref: str,
    target_ref: str,
    *,
    batch_relation: str | None,
    archive_refs: tuple[str, str] | None,
    has_existing_members: bool = True,
    storage: str | None = None,
) -> str:
    """Build a parallelizable CREATE [UNLOGGED] TABLE AS SELECT statement for a rekey stage."""
    effective_storage = cms_prep.stage_table_storage(fhir) if storage is None else storage
    select_sql = rekey_stage_select_sql(
        fhir,
        schema,
        target_ref,
        batch_relation=batch_relation,
        archive_refs=archive_refs,
        has_existing_members=has_existing_members,
    )
    return f"CREATE {effective_storage}TABLE {stage_ref} AS {select_sql};"


def compact_stage_create_sql(
    fhir: Any,
    stage_ref: str,
    target_ref: str,
    *,
    has_existing_members: bool = True,
    storage: str | None = None,
) -> str:
    """Build a direct parallelizable CTAS statement for pure storage compaction."""
    effective_storage = cms_prep.stage_table_storage(fhir) if storage is None else storage
    select_sql = compact_stage_select_sql(target_ref, has_existing_members=has_existing_members)
    return f"CREATE {effective_storage}TABLE {stage_ref} AS {select_sql};"


def rekey_stage_constraints_sql(stage_ref: str) -> str:
    """Restore canonical defaults and NOT NULL constraints on a CTAS overlay stage table."""
    return (
        f"ALTER TABLE {stage_ref} "
        "ALTER COLUMN source_record_id SET NOT NULL, "
        "ALTER COLUMN source_id SET NOT NULL, "
        "ALTER COLUMN resource_type SET NOT NULL, "
        "ALTER COLUMN resource_id SET NOT NULL, "
        "ALTER COLUMN npi SET NOT NULL, "
        "ALTER COLUMN address_key SET NOT NULL, "
        "ALTER COLUMN address_precision SET DEFAULT 'street', "
        "ALTER COLUMN address_precision SET NOT NULL, "
        "ALTER COLUMN published_at SET DEFAULT now(), "
        "ALTER COLUMN published_at SET NOT NULL;"
    )


async def _has_existing_collapsed_members(fhir: Any, target_ref: str) -> bool:
    """Return True when the incumbent overlay already contains non-null collapsed member arrays."""
    return bool(
        await fhir.db.scalar(f"SELECT EXISTS (SELECT 1 FROM {target_ref} WHERE {OVERLAY_MEMBER_COLUMN} IS NOT NULL);")
    )


async def _create_rekey_stage_ctas(fhir: Any, stage_ref: str, create_sql: str) -> int:
    """Execute parallel CTAS under transaction-local planner guards and restore stage constraints."""
    constraints_sql = rekey_stage_constraints_sql(stage_ref)
    async with fhir.db.transaction():
        for setting in _REKEY_CTAS_SESSION_SETTINGS:
            await fhir.db.status(setting)
        rowcount = fhir._coerce_rowcount(await fhir.db.status(create_sql))
        await fhir.db.status(constraints_sql)
    return rowcount


def _overlay_rollback_table_name(fhir: Any, run_id: str | None = None) -> str:
    """Return a bounded rollback relation identifier whose 7 index names fit in 63 chars."""
    prefix = fhir._address_overlay_stage_owner_token(run_id)[:8] if run_id else os.urandom(4).hex()
    return fhir._bounded_identifier(f"pd_addr_overlay_rb_{prefix}{os.urandom(4).hex()}")


@dataclass(frozen=True)
class _RekeyStageCounts:
    """Single-scan row and collapsed-member counts for a staged overlay."""

    stage_rows: int
    collapsed_groups: int
    expanded_member_rows: int


async def _rekey_stage_counts(fhir: Any, stage_ref: str) -> _RekeyStageCounts:
    """Count staged overlay rows, collapsed groups, and expanded member rows in one pass."""
    counts = await fhir.db.first(
        f"SELECT COUNT(*)::bigint, "
        f"COUNT(*) FILTER (WHERE {OVERLAY_MEMBER_COLUMN} IS NOT NULL)::bigint, "
        f"COALESCE(SUM(COALESCE(cardinality({OVERLAY_MEMBER_COLUMN}), 1)), 0)::bigint "
        f"FROM {stage_ref};"
    )
    if counts is None:
        return _RekeyStageCounts(stage_rows=0, collapsed_groups=0, expanded_member_rows=0)
    return _RekeyStageCounts(
        stage_rows=int(counts[0] or 0),
        collapsed_groups=int(counts[1] or 0),
        expanded_member_rows=int(counts[2] or 0),
    )


@dataclass(frozen=True)
class _OverlaySwapContext:
    """Inputs for atomic overlay swap with retained rollback verification."""

    schema: str
    stage_table: str
    stage_ref: str
    target_ref: str
    build_fence: Any
    baseline: overlay_verify.OverlayIntegrityBaseline
    strict_content: bool
    run_id: str | None


async def _recover_after_swap_failure(
    fhir: Any,
    swap_ctx: _OverlaySwapContext,
    rollback_relation: str,
    incumbent_alias_generation: int | None,
) -> None:
    """Restore the incumbent if cutover committed, or drop the unpromoted stage otherwise."""
    if await fhir._is_table_present(swap_ctx.schema, rollback_relation):
        await overlay_verify.rollback_address_overlay_stage(
            fhir,
            swap_ctx.schema,
            rollback_relation,
            restore_alias_generation=incumbent_alias_generation,
        )
    else:
        await fhir._drop_address_overlay_stage_best_effort(swap_ctx.stage_ref)


async def _drop_rollback_best_effort(
    fhir: Any,
    rollback_relation: str,
    rollback_ref: str,
) -> tuple[float, dict[str, Any]]:
    """Drop the retained rollback table after verified live promotion without failing publication."""
    cleanup_started = time.monotonic()
    try:
        await fhir.db.status(f"DROP TABLE IF EXISTS {rollback_ref};")
    except Exception as exc:
        LOGGER.warning(
            "Verified address overlay promotion succeeded, but dropping rollback table %s failed: %s",
            rollback_ref,
            exc,
        )
        return round(time.monotonic() - cleanup_started, 3), {
            "rollback_cleanup_warning": str(exc),
            "retained_rollback_relation": rollback_relation,
        }
    return round(time.monotonic() - cleanup_started, 3), {}


async def _swap_and_verify_overlay_stage(
    fhir: Any,
    swap_ctx: _OverlaySwapContext,
) -> tuple[dict[str, Any], dict[str, float]]:
    """Atomically swap retaining a rollback copy, verify live parity, then drop rollback."""
    owner_run_id = fhir.overlay_keys._BUILD_SCOPE.get()[0] or swap_ctx.run_id
    rollback_relation = _overlay_rollback_table_name(fhir, owner_run_id)
    rollback_ref = fhir._qt(swap_ctx.schema, rollback_relation)
    incumbent_alias_generation = await overlay_verify.capture_incumbent_alias_generation(fhir, swap_ctx.schema)
    fenced_with_rollback = replace(swap_ctx.build_fence, rollback_relation=rollback_relation)
    cutover_started = time.monotonic()
    try:
        await fhir._swap_address_overlay_stage(
            swap_ctx.schema,
            swap_ctx.stage_table,
            swap_ctx.stage_ref,
            swap_ctx.target_ref,
            fenced_with_rollback,
        )
        cutover_seconds = round(time.monotonic() - cutover_started, 3)
        verify_started = time.monotonic()
        post_swap_report = await overlay_verify.verify_post_swap_against_rollback(
            fhir,
            swap_ctx.schema,
            fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
            rollback_relation,
            swap_ctx.baseline,
            strict_content=swap_ctx.strict_content,
            run_sample_check=not swap_ctx.strict_content,
        )
    except BaseException:
        await overlay_verify.drain_overlay_cleanup(
            _recover_after_swap_failure(fhir, swap_ctx, rollback_relation, incumbent_alias_generation)
        )
        raise
    post_swap_seconds = round(time.monotonic() - verify_started, 3)
    cleanup_seconds, cleanup_note_by_key = await _drop_rollback_best_effort(fhir, rollback_relation, rollback_ref)
    final_report_by_key = {**post_swap_report, **cleanup_note_by_key} if cleanup_note_by_key else post_swap_report
    return final_report_by_key, {
        "cutover_seconds": cutover_seconds,
        "post_swap_verify_seconds": post_swap_seconds,
        "cleanup_rollback_seconds": cleanup_seconds,
    }


async def _verify_rekey_stage_before_index(
    fhir: Any,
    stage_ref: str,
    baseline: overlay_verify.OverlayIntegrityBaseline,
) -> tuple[_RekeyStageCounts, dict[str, Any]]:
    """Verify structural invariants and lossless member parity on a rekeyed stage."""
    if baseline.null_address_key_count == 0:
        candidate, verification = await overlay_verify.verify_overlay_stage_lossless(
            fhir,
            stage_ref,
            baseline,
            strict_content=False,
        )
        return (
            _RekeyStageCounts(
                stage_rows=candidate.row_count,
                collapsed_groups=candidate.collapsed_groups,
                expanded_member_rows=candidate.expanded_member_count,
            ),
            verification,
        )
    structure = await overlay_verify.check_overlay_stage_structure(fhir, stage_ref)
    if violations := structure.violations():
        raise RuntimeError("address_overlay_stage_structure_invalid: " + "; ".join(violations))
    stage_counts = await _rekey_stage_counts(fhir, stage_ref)
    return stage_counts, {
        "verified": True,
        "strict_content": False,
        "null_incumbent_address_keys_present": baseline.null_address_key_count,
    }


def _rekey_stage_metrics_by_name(
    *,
    stage_counts: _RekeyStageCounts,
    rekeyed_rows: int,
    rekey_seconds: float,
    countries_normalized: int,
    archive_missing: dict[str, Any],
    alias_metrics: dict[str, Any],
    hydrate_metrics: dict[str, Any],
    verification: dict[str, Any],
) -> dict[str, Any]:
    """Assemble overlay publish metrics in the standard stage-result shape."""
    return {
        "stage_rows": stage_counts.stage_rows,
        "collapsed_groups": stage_counts.collapsed_groups,
        "expanded_member_rows": stage_counts.expanded_member_rows,
        "inserted": rekeyed_rows,
        "inserted_by_component": {"rekey_incumbent_overlay": rekeyed_rows},
        "component_seconds": {"rekey_incumbent_overlay": rekey_seconds},
        "components": list(ADDRESS_OVERLAY_COMPONENTS),
        "countries_normalized": countries_normalized,
        "archive_missing_addresses": archive_missing,
        "duplicates_removed": 0,
        "copied_existing": 0,
        "stage_verification": verification,
        **alias_metrics,
        **hydrate_metrics,
    }


async def _build_rekey_stage_rows(
    fhir: Any,
    schema: str,
    stage_ref: str,
    target_ref: str,
    *,
    has_existing_members: bool,
    run_id: str | None,
    cancel_check: Any,
) -> tuple[int, float, str, int, dict[str, Any], dict[str, Any], dict[str, Any]]:
    started = time.monotonic()
    async with (
        overlay_batch.archive_scope(fhir, schema),
        _rekey_batch_scope(fhir, schema, run_id, target_ref, cancel_check) as relation,
    ):
        if cancel_check is not None:
            await cancel_check()
        create_sql = rekey_stage_create_sql(
            fhir,
            schema,
            stage_ref,
            target_ref,
            batch_relation=relation,
            archive_refs=overlay_batch._ARCHIVE.get(),
            has_existing_members=has_existing_members,
        )
        rekeyed_rows = await _create_rekey_stage_ctas(fhir, stage_ref, create_sql)
        rekey_seconds = round(time.monotonic() - started, 3)
        materializer = "rust" if relation is not None else "sql"
        await fhir.overlay_keys.report_step(
            f"rekeyed overlay seconds={rekey_seconds:.0f} materializer={materializer} "
            f"existing_members={int(has_existing_members)}"
        )
        if cancel_check is not None:
            await cancel_check()
        countries_normalized = await fhir._normalize_address_overlay_stage_countries(stage_ref)
        alias_metrics = await fhir._materialize_address_overlay_aliases(schema, stage_ref)
        archive_missing = await overlay_archive.archive_missing(fhir, schema, stage_ref)
        hydrate_metrics = await fhir._hydrate_address_overlay_stage_from_archive(schema, stage_ref, source_ids=None)
    return (
        rekeyed_rows,
        rekey_seconds,
        materializer,
        countries_normalized,
        alias_metrics,
        archive_missing,
        hydrate_metrics,
    )


async def _populate_rekey_stage(
    fhir: Any,
    schema: str,
    stage_table: str,
    stage_ref: str,
    target_ref: str,
    *,
    baseline: overlay_verify.OverlayIntegrityBaseline,
    run_id: str | None,
    cancel_check: Any,
) -> tuple[dict[str, Any], str]:
    """Rekey, apply active aliases, hydrate from archive, verify, and index the replacement stage."""
    (
        rekeyed_rows,
        rekey_seconds,
        materializer,
        countries_normalized,
        alias_metrics,
        archive_missing,
        hydrate_metrics,
    ) = await _build_rekey_stage_rows(
        fhir,
        schema,
        stage_ref,
        target_ref,
        has_existing_members=baseline.has_existing_members,
        run_id=run_id,
        cancel_check=cancel_check,
    )
    if cancel_check is not None:
        await cancel_check()
    await overlay_verify.preserve_overlay_stage_grants(
        fhir, schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, stage_table
    )
    stage_counts, verification = await _verify_rekey_stage_before_index(fhir, stage_ref, baseline)
    await fhir.overlay_keys.report_step(
        f"verified overlay rows={stage_counts.stage_rows} collapsed_groups={stage_counts.collapsed_groups} "
        f"expanded_member_rows={stage_counts.expanded_member_rows}"
    )
    await fhir._create_address_overlay_stage_indexes(schema, stage_table)
    await fhir.db.status(f"ANALYZE {stage_ref};")
    metrics_by_name = _rekey_stage_metrics_by_name(
        stage_counts=stage_counts,
        rekeyed_rows=rekeyed_rows or stage_counts.stage_rows,
        rekey_seconds=rekey_seconds,
        countries_normalized=countries_normalized,
        archive_missing=archive_missing,
        alias_metrics=alias_metrics,
        hydrate_metrics=hydrate_metrics,
        verification=verification,
    )
    return metrics_by_name, materializer


def _compact_stage_metric_by_name(
    *,
    candidate: overlay_verify.OverlayIntegrityBaseline,
    compacted_rows: int,
    ctas_seconds: float,
    alias_generation: int,
    verification: dict[str, Any],
) -> dict[str, Any]:
    effective_rows = compacted_rows or candidate.row_count
    return {
        "stage_rows": candidate.row_count,
        "collapsed_groups": candidate.collapsed_groups,
        "expanded_member_rows": candidate.expanded_member_count,
        "inserted": effective_rows,
        "inserted_by_component": {"compact_incumbent_overlay": effective_rows},
        "component_seconds": {"compact_incumbent_overlay": ctas_seconds},
        "components": list(ADDRESS_OVERLAY_COMPONENTS),
        "countries_normalized": 0,
        "archive_missing_addresses": {"skipped": True, "reason": "pure_storage_compaction"},
        "duplicates_removed": 0,
        "copied_existing": 0,
        "address_alias_generation": alias_generation,
        "aliases_materialized": 0,
        "alias_residual_source_keys": 0,
        "stage_verification": verification,
    }


async def _index_and_analyze_stage(fhir: Any, schema: str, stage_table: str, stage_ref: str) -> tuple[float, float]:
    index_started = time.monotonic()
    await fhir._create_address_overlay_stage_indexes(schema, stage_table)
    index_seconds = round(time.monotonic() - index_started, 3)
    analyze_started = time.monotonic()
    await fhir.db.status(f"ANALYZE {stage_ref};")
    analyze_seconds = round(time.monotonic() - analyze_started, 3)
    return index_seconds, analyze_seconds


async def _index_and_verify_compact_sample(
    fhir: Any,
    schema: str,
    stage_table: str,
    stage_ref: str,
    target_ref: str,
    *,
    has_existing_members: bool,
) -> tuple[float, float, float, dict[str, Any]]:
    """Build stage indexes, analyze statistics, and verify collapsed sample parity pre-cutover."""
    index_seconds, analyze_seconds = await _index_and_analyze_stage(fhir, schema, stage_table, stage_ref)
    sample_started = time.monotonic()
    sample_check_by_key = await overlay_verify.verify_collapsed_sample_against_rollback(
        fhir,
        stage_ref,
        target_ref,
        rollback_has_existing_members=has_existing_members,
    )
    return index_seconds, analyze_seconds, round(time.monotonic() - sample_started, 3), sample_check_by_key


async def _populate_compact_stage(
    fhir: Any,
    schema: str,
    stage_table: str,
    stage_ref: str,
    target_ref: str,
    *,
    baseline: overlay_verify.OverlayIntegrityBaseline,
    alias_generation: int,
    cancel_check: Any,
) -> tuple[dict[str, Any], dict[str, float]]:
    """Build, strictly verify, index, and analyze a pure storage-compaction stage."""
    ctas_started = time.monotonic()
    create_sql = compact_stage_create_sql(
        fhir, stage_ref, target_ref, has_existing_members=baseline.has_existing_members
    )
    compacted_rows = await _create_rekey_stage_ctas(fhir, stage_ref, create_sql)
    ctas_seconds = round(time.monotonic() - ctas_started, 3)
    await overlay_verify.preserve_overlay_stage_grants(
        fhir, schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, stage_table
    )
    await fhir.overlay_keys.report_step(
        f"compacted overlay ctas seconds={ctas_seconds:.0f} rows={compacted_rows} "
        f"existing_members={int(baseline.has_existing_members)}"
    )
    if cancel_check is not None:
        await cancel_check()
    verify_started = time.monotonic()
    candidate, verification = await overlay_verify.verify_overlay_stage_lossless(
        fhir, stage_ref, baseline, strict_content=True
    )
    verify_seconds = round(time.monotonic() - verify_started, 3)
    await fhir.overlay_keys.report_step(
        f"verified compact stage seconds={verify_seconds:.0f} rows={candidate.row_count} "
        f"collapsed_groups={candidate.collapsed_groups} expanded_member_rows={candidate.expanded_member_count}"
    )
    if cancel_check is not None:
        await cancel_check()
    index_seconds, analyze_seconds, sample_seconds, sample_check_by_key = await _index_and_verify_compact_sample(
        fhir,
        schema,
        stage_table,
        stage_ref,
        target_ref,
        has_existing_members=baseline.has_existing_members,
    )
    stage_metric_by_name = _compact_stage_metric_by_name(
        candidate=candidate,
        compacted_rows=compacted_rows,
        ctas_seconds=ctas_seconds,
        alias_generation=alias_generation,
        verification={**verification, "pre_cutover_sample_check": sample_check_by_key},
    )
    return stage_metric_by_name, {
        "ctas_seconds": ctas_seconds,
        "verify_stage_seconds": verify_seconds,
        "index_seconds": index_seconds,
        "analyze_seconds": analyze_seconds,
        "sample_verify_seconds": sample_seconds,
    }


def _assemble_overlay_publish_metrics(
    fhir: Any,
    *,
    operation: str,
    target_ref: str,
    stage_metric_by_name: dict[str, Any],
    post_swap_report: dict[str, Any],
    phase_second_by_name: dict[str, float],
    extra_by_name: dict[str, Any],
) -> dict[str, Any]:
    publish_metrics = fhir._address_overlay_publish_result(stage_metric_by_name, source_ids=[], target_ref=target_ref)
    publish_metrics.update(
        {
            "operation": operation,
            "collapsed_groups": stage_metric_by_name["collapsed_groups"],
            "expanded_member_rows": stage_metric_by_name["expanded_member_rows"],
            "stage_verification": stage_metric_by_name["stage_verification"],
            "post_swap_verification": post_swap_report,
            "phase_seconds": phase_second_by_name,
            **extra_by_name,
        }
    )
    return publish_metrics


async def _prepare_compact_baseline(
    fhir: Any,
    schema: str,
    target_ref: str,
) -> tuple[int, overlay_verify.OverlayIntegrityBaseline, dict[str, int], float]:
    alias_generation = await fhir._address_alias_generation(schema)
    artifact_generation = await fhir._address_alias_artifact_generation(
        schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    )
    if artifact_generation != alias_generation:
        raise RuntimeError(
            "address_overlay_compact_alias_generation_stale: "
            f"artifact_generation={artifact_generation} alias_generation={alias_generation}"
        )
    baseline_started = time.monotonic()
    baseline = await overlay_verify.capture_overlay_integrity_baseline(fhir, target_ref)
    incumbent_storage = await overlay_verify.relation_storage_bytes(fhir, target_ref)
    baseline_seconds = round(time.monotonic() - baseline_started, 3)
    if baseline.null_address_key_count > 0:
        raise RuntimeError(f"address_overlay_compact_null_address_keys: count={baseline.null_address_key_count}")
    await fhir.overlay_keys.report_step(
        f"captured baseline seconds={baseline_seconds:.0f} rows={baseline.row_count} "
        f"expanded_members={baseline.expanded_member_count}"
    )
    return alias_generation, baseline, incumbent_storage, baseline_seconds


async def compact_provider_directory_address_overlay(
    fhir: Any,
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    cancel_check: Any = None,
) -> dict[str, Any]:
    """Losslessly compact the already-canonicalized live overlay without recomputing keys or aliases."""
    total_started = time.monotonic()
    schema = db_schema if db_schema is not None else fhir._schema()
    if not await fhir._is_table_present(schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE):
        return {"skipped": True, "reason": "provider_directory_address_overlay_unavailable"}
    await fhir._ensure_provider_directory_address_overlay_table(schema)
    target_ref = fhir._qt(schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    async with fhir._provider_directory_artifact_build_guard(
        schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    ) as build_fence:
        alias_generation, baseline, incumbent_storage, baseline_seconds = await _prepare_compact_baseline(
            fhir, schema, target_ref
        )
        build_fence = replace(build_fence, alias_generation=alias_generation)
        owner_run_id = fhir.overlay_keys._BUILD_SCOPE.get()[0] or run_id
        stage_table = fhir._address_overlay_stage_table_name(owner_run_id)
        stage_ref = fhir._qt(schema, stage_table)
        orphan_cleanup = await fhir._cleanup_orphan_address_overlay_stages(schema, current_stage_table=stage_table)
        try:
            stage_metric_by_name, build_timing_by_phase = await _populate_compact_stage(
                fhir,
                schema,
                stage_table,
                stage_ref,
                target_ref,
                baseline=baseline,
                alias_generation=alias_generation,
                cancel_check=cancel_check,
            )
            stage_storage = await overlay_verify.relation_storage_bytes(fhir, stage_ref)
            stage_metric_by_name["orphan_stage_cleanup"] = orphan_cleanup
            swap_ctx = _OverlaySwapContext(
                schema, stage_table, stage_ref, target_ref, build_fence, baseline, True, run_id
            )
            post_swap_report, swap_timing_by_phase = await _swap_and_verify_overlay_stage(fhir, swap_ctx)
            return _assemble_overlay_publish_metrics(
                fhir,
                operation=OVERLAY_COMPACT_TARGET,
                target_ref=target_ref,
                stage_metric_by_name=stage_metric_by_name,
                post_swap_report=post_swap_report,
                phase_second_by_name={
                    "baseline_seconds": baseline_seconds,
                    **build_timing_by_phase,
                    **swap_timing_by_phase,
                    "total_seconds": round(time.monotonic() - total_started, 3),
                },
                extra_by_name={"storage_bytes": {"incumbent": incumbent_storage, "compacted": stage_storage}},
            )
        except BaseException:
            await overlay_verify.drain_overlay_cleanup(fhir._drop_address_overlay_stage_best_effort(stage_ref))
            raise


async def _promote_rekey_stage(
    fhir: Any,
    swap_ctx: _OverlaySwapContext,
) -> tuple[dict[str, Any], dict[str, float]]:
    if swap_ctx.baseline.null_address_key_count == 0:
        return await _swap_and_verify_overlay_stage(fhir, swap_ctx)
    await fhir._swap_address_overlay_stage(
        swap_ctx.schema, swap_ctx.stage_table, swap_ctx.stage_ref, swap_ctx.target_ref, swap_ctx.build_fence
    )
    return {"skipped": True, "reason": "null_incumbent_address_keys_present"}, {}


async def rekey_provider_directory_address_overlay(
    fhir: Any,
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    cancel_check: Any = None,
) -> dict[str, Any]:
    """Rebuild the live address overlay from its raw address fields at the active alias generation."""
    total_started = time.monotonic()
    schema = db_schema if db_schema is not None else fhir._schema()
    if not await fhir._has_address_canon_functions(schema):
        return {"skipped": True, "reason": "canonical_functions_unavailable"}
    if not await fhir._is_table_present(schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE):
        return {"skipped": True, "reason": "provider_directory_address_overlay_unavailable"}
    await fhir._ensure_provider_directory_address_overlay_table(schema)
    target_ref = fhir._qt(schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    async with fhir._provider_directory_artifact_build_guard(
        schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    ) as build_fence:
        build_fence = replace(build_fence, alias_generation=await fhir._address_alias_generation(schema))
        owner_run_id = fhir.overlay_keys._BUILD_SCOPE.get()[0] or run_id
        stage_table = fhir._address_overlay_stage_table_name(owner_run_id)
        stage_ref = fhir._qt(schema, stage_table)
        orphan_cleanup = await fhir._cleanup_orphan_address_overlay_stages(schema, current_stage_table=stage_table)
        baseline = await overlay_verify.capture_overlay_integrity_baseline(fhir, target_ref)
        try:
            stage_metric_by_name, materializer = await _populate_rekey_stage(
                fhir,
                schema,
                stage_table,
                stage_ref,
                target_ref,
                baseline=baseline,
                run_id=run_id,
                cancel_check=cancel_check,
            )
            stage_metric_by_name["orphan_stage_cleanup"] = orphan_cleanup
            swap_ctx = _OverlaySwapContext(
                schema, stage_table, stage_ref, target_ref, build_fence, baseline, False, run_id
            )
            post_swap_report, swap_timing_by_phase = await _promote_rekey_stage(fhir, swap_ctx)
            return _assemble_overlay_publish_metrics(
                fhir,
                operation=OVERLAY_REKEY_TARGET,
                target_ref=target_ref,
                stage_metric_by_name=stage_metric_by_name,
                post_swap_report=post_swap_report,
                phase_second_by_name={
                    **swap_timing_by_phase,
                    "total_seconds": round(time.monotonic() - total_started, 3),
                },
                extra_by_name={"rekey_materializer": materializer},
            )
        except BaseException:
            await overlay_verify.drain_overlay_cleanup(fhir._drop_address_overlay_stage_best_effort(stage_ref))
            raise


async def maybe_rekey(
    directory: Any,
    ctx: dict[str, Any],
    task: dict[str, Any],
    *,
    run_id: str | None,
) -> dict[str, Any] | None:
    """Dispatch the closed ordinary overlay-rekey or overlay-compact operation without source storage."""
    artifact_target = task.get("publish_artifacts_targets") if isinstance(task, dict) else None
    if type(artifact_target) is not str or artifact_target not in OVERLAY_CONTROL_TARGETS:
        return None
    if source_policy.is_source_storage_required() or not is_ordinary_overlay_rekey_request(
        task,
        allow_runtime_keys=True,
    ):
        raise ValueError("ordinary_overlay_rekey_request_invalid")
    await directory._raise_if_resource_import_cancelled(ctx, task)
    await directory.ensure_database(False)
    publish_metric_by_name: dict[str, Any] = {
        "publish_artifacts": True,
        "publish_artifacts_only": True,
        "publish_artifacts_targets": [artifact_target],
        "source_ids": [],
    }
    report_overlay_step = partial(
        directory._mark_provider_directory_progress,
        run_id,
        phase="provider-directory publishing artifacts",
        details=directory._provider_directory_progress_details(
            stage_ordinal=directory.PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH
        ),
        done=3,
        total=7,
        metrics=publish_metric_by_name,
    )
    cancel_check = partial(directory._raise_if_resource_import_cancelled, ctx, task)
    overlay_runner = (
        compact_provider_directory_address_overlay
        if artifact_target == OVERLAY_COMPACT_TARGET
        else rekey_provider_directory_address_overlay
    )
    with directory.overlay_keys.build_scope(run_id, report_overlay_step):
        publish_metric_by_name["address_overlay"] = await overlay_runner(
            directory,
            run_id=run_id,
            cancel_check=cancel_check,
        )
    ctx.setdefault("context", {})["audit"] = publish_metric_by_name
    ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
    print(
        "PROVIDER_DIRECTORY_ARTIFACT_PUBLISH_DONE\t" + json.dumps(publish_metric_by_name, sort_keys=True, default=str)
    )
    return publish_metric_by_name

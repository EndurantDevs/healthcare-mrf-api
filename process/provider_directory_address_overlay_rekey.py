# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Rekey and re-alias the incumbent Provider Directory address overlay in place."""

from __future__ import annotations

import json
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from functools import partial
from typing import Any, AsyncIterator

from process import provider_directory_address_batch as overlay_batch
from process import provider_directory_address_overlay_archive as overlay_archive
from process import provider_directory_generic_source_policy as source_policy
from process.ext import address_batch_stage as batches
from process.ext.address_format import ADDRESS_FORMAT_SOURCE, ADDRESS_FORMAT_VERSION
from process.provider_directory_address_overlay_collapse import (
    OVERLAY_MEMBER_COLUMN,
    REKEY_CONTENT_KEY_COLUMNS,
    member_array_sql,
    member_resource_id_sql,
)
from process.provider_directory_address_overlay_components import (
    ADDRESS_OVERLAY_COMPONENTS,
    address_overlay_archive_coordinate_predicate,
)

OVERLAY_REKEY_TARGET = "address_overlay_rekey"
_EXPECTED_PARAMS: dict[str, Any] = {
    "publish_artifacts_only": True,
    "publish_artifacts_targets": OVERLAY_REKEY_TARGET,
    "publish_corroboration": False,
    "probe": False,
    "import_resources": False,
}
_RUNTIME_KEYS = frozenset({"test_mode", "run_id", "retry_of_run_id"})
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
    """Recognize only the closed ordinary overlay-rekey control contract."""
    if type(params) is not dict or params.get("publish_artifacts_targets") != OVERLAY_REKEY_TARGET:
        return False
    allowed_extra = _RUNTIME_KEYS if allow_runtime_keys else frozenset()
    if set(params) - allowed_extra != set(_EXPECTED_PARAMS):
        return False
    if not all(
        type(params.get(key)) is type(expected) and params.get(key) == expected
        for key, expected in _EXPECTED_PARAMS.items()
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


def _rekey_batch_expressions(
    fhir: Any,
    qschema: str,
    state_input: str,
    country_input: str,
    batch_relation: str | None,
) -> tuple[str, str, str, str]:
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
        return "", sql_key, f"({sql_state})::varchar", sql_fmt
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
    return batch_join_sql, address_key_expr, state_code_expr, formatted_address_expr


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


def _rekey_collapsed_select_sql(
    target_ref: str,
    *,
    batch_join_sql: str,
    address_key_expr: str,
    state_code_expr: str,
    country_input: str,
    formatted_address_expr: str,
) -> str:
    """Rekey raw overlay rows and collapse identical content rows with deduplicated member IDs."""
    member_res_expr = member_resource_id_sql("rekeyed", "member.member_record_id")
    group_by_sql = ", ".join(f"rekeyed.{col}" for col in REKEY_CONTENT_KEY_COLUMNS)
    return (
        "SELECT MIN(member.member_record_id)::varchar AS source_record_id, "
        "rekeyed.source_id, rekeyed.last_seen_run_id, rekeyed.resource_type, "
        f"(MIN(ARRAY[member.member_record_id, {member_res_expr}]))[2]::varchar AS resource_id, "
        "rekeyed.npi, rekeyed.address_key, rekeyed.first_line, rekeyed.second_line, "
        "rekeyed.city_name, rekeyed.state_name, rekeyed.state_code, rekeyed.postal_code, "
        "rekeyed.country_code, rekeyed.telephone_number, rekeyed.fax_number, "
        "rekeyed.phone_number, rekeyed.fax_number_digits, rekeyed.lat, rekeyed.long, "
        "rekeyed.formatted_address, rekeyed.formatted_address_version, "
        "rekeyed.formatted_address_source, rekeyed.address_precision, "
        "MAX(rekeyed.source_updated_at) AS source_updated_at, "
        "MAX(rekeyed.published_at) AS published_at, "
        "CASE WHEN COUNT(DISTINCT member.member_record_id) > 1 "
        "THEN ARRAY_AGG(DISTINCT member.member_record_id ORDER BY member.member_record_id)::varchar[] "
        f"ELSE NULL::varchar[] END AS {OVERLAY_MEMBER_COLUMN} "
        "FROM ("
        "SELECT overlay.source_record_id, overlay.source_id, overlay.last_seen_run_id, "
        "overlay.resource_type, overlay.resource_id, overlay.npi, "
        f"{address_key_expr} AS address_key, "
        "overlay.first_line, overlay.second_line, overlay.city_name, overlay.state_name, "
        f"{state_code_expr} AS state_code, overlay.postal_code, "
        f"{country_input}::varchar AS country_code, "
        "overlay.telephone_number, overlay.fax_number, overlay.phone_number, "
        "overlay.fax_number_digits, overlay.lat, overlay.long, "
        f"{formatted_address_expr} AS formatted_address, "
        f"{ADDRESS_FORMAT_VERSION}::smallint AS formatted_address_version, "
        f"'{ADDRESS_FORMAT_SOURCE}'::varchar AS formatted_address_source, "
        f"overlay.address_precision, overlay.source_updated_at, overlay.published_at, overlay.{OVERLAY_MEMBER_COLUMN} "
        f"FROM {target_ref} AS overlay {batch_join_sql}"
        ") AS rekeyed "
        f"CROSS JOIN LATERAL unnest({member_array_sql('rekeyed')}) AS member(member_record_id) "
        "WHERE rekeyed.address_key IS NOT NULL "
        f"GROUP BY {group_by_sql}"
    )


def rekey_stage_insert_sql(
    fhir: Any,
    schema: str,
    stage_ref: str,
    target_ref: str,
    *,
    batch_relation: str | None,
    archive_refs: tuple[str, str] | None,
) -> str:
    """Build the single-pass INSERT rekeying and collapsing incumbent overlay rows into a clean stage."""
    state_input = "COALESCE(NULLIF(overlay.state_name, ''), overlay.state_code)"
    country_input = fhir._country_restore_default_us_sql("overlay.country_code")
    batch_join_sql, address_key_expr, state_code_expr, formatted_address_expr = _rekey_batch_expressions(
        fhir,
        fhir._q(schema),
        state_input,
        country_input,
        batch_relation,
    )
    archive_join_sql, lat_expr, long_expr, premise_expr = _rekey_archive_expressions(archive_refs)
    collapsed_select_sql = _rekey_collapsed_select_sql(
        target_ref,
        batch_join_sql=batch_join_sql,
        address_key_expr=address_key_expr,
        state_code_expr=state_code_expr,
        country_input=country_input,
        formatted_address_expr=formatted_address_expr,
    )
    return (
        f"INSERT INTO {stage_ref} ({_OVERLAY_COLUMNS}) "
        "SELECT stage_row.source_record_id, stage_row.source_id, stage_row.last_seen_run_id, "
        "stage_row.resource_type, stage_row.resource_id, stage_row.npi, stage_row.address_key, "
        f"{premise_expr}, stage_row.first_line, stage_row.second_line, stage_row.city_name, "
        "stage_row.state_name, stage_row.state_code, stage_row.postal_code, stage_row.country_code, "
        "stage_row.telephone_number, stage_row.fax_number, stage_row.phone_number, "
        f"stage_row.fax_number_digits, {lat_expr}, {long_expr}, stage_row.formatted_address, "
        "stage_row.formatted_address_version, stage_row.formatted_address_source, "
        "stage_row.address_precision, stage_row.source_updated_at, stage_row.published_at, "
        f"stage_row.{OVERLAY_MEMBER_COLUMN} "
        f"FROM ({collapsed_select_sql}) AS stage_row {archive_join_sql} "
        "WHERE stage_row.address_key IS NOT NULL;"
    )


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


def _rekey_stage_metrics_by_name(
    *,
    stage_counts: _RekeyStageCounts,
    rekeyed_rows: int,
    rekey_seconds: float,
    countries_normalized: int,
    archive_missing: dict[str, Any],
    alias_metrics: dict[str, Any],
    hydrate_metrics: dict[str, Any],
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
        **alias_metrics,
        **hydrate_metrics,
    }


async def _populate_rekey_stage(
    fhir: Any,
    schema: str,
    stage_table: str,
    stage_ref: str,
    target_ref: str,
    *,
    run_id: str | None,
    cancel_check: Any,
) -> tuple[dict[str, Any], str]:
    """Rekey, apply active aliases, hydrate from archive, and index the replacement stage."""
    started = time.monotonic()
    async with (
        overlay_batch.archive_scope(fhir, schema),
        _rekey_batch_scope(fhir, schema, run_id, target_ref, cancel_check) as relation,
    ):
        if cancel_check is not None:
            await cancel_check()
        insert_sql = rekey_stage_insert_sql(
            fhir,
            schema,
            stage_ref,
            target_ref,
            batch_relation=relation,
            archive_refs=overlay_batch._ARCHIVE.get(),
        )
        rekeyed_rows = fhir._coerce_rowcount(await fhir.db.status(insert_sql))
        rekey_seconds = round(time.monotonic() - started, 3)
        materializer = "rust" if relation is not None else "sql"
        await fhir.overlay_keys.report_step(
            f"rekeyed overlay rows={rekeyed_rows} seconds={rekey_seconds:.0f} materializer={materializer}"
        )
        if cancel_check is not None:
            await cancel_check()
        countries_normalized = await fhir._normalize_address_overlay_stage_countries(stage_ref)
        alias_metrics = await fhir._materialize_address_overlay_aliases(schema, stage_ref)
        archive_missing = await overlay_archive.archive_missing(fhir, schema, stage_ref)
        hydrate_metrics = await fhir._hydrate_address_overlay_stage_from_archive(schema, stage_ref, source_ids=None)
    if cancel_check is not None:
        await cancel_check()
    stage_counts = await _rekey_stage_counts(fhir, stage_ref)
    await fhir.overlay_keys.report_step(
        f"staged overlay rows={stage_counts.stage_rows} "
        f"collapsed_groups={stage_counts.collapsed_groups} "
        f"expanded_member_rows={stage_counts.expanded_member_rows}"
    )
    await fhir._create_address_overlay_stage_indexes(schema, stage_table)
    await fhir.db.status(f"ANALYZE {stage_ref};")
    metrics_by_name = _rekey_stage_metrics_by_name(
        stage_counts=stage_counts,
        rekeyed_rows=rekeyed_rows,
        rekey_seconds=rekey_seconds,
        countries_normalized=countries_normalized,
        archive_missing=archive_missing,
        alias_metrics=alias_metrics,
        hydrate_metrics=hydrate_metrics,
    )
    return metrics_by_name, materializer


async def rekey_provider_directory_address_overlay(
    fhir: Any,
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    cancel_check: Any = None,
) -> dict[str, Any]:
    """Rebuild the live address overlay from its raw address fields at the active alias generation."""
    schema = db_schema if db_schema is not None else fhir._schema()
    if not await fhir._has_address_canon_functions(schema):
        return {"skipped": True, "reason": "canonical_functions_unavailable"}
    if not await fhir._is_table_present(schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE):
        return {"skipped": True, "reason": "provider_directory_address_overlay_unavailable"}
    await fhir._ensure_provider_directory_address_overlay_table(schema)
    target_ref = fhir._qt(schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    async with fhir._provider_directory_artifact_build_guard(
        schema,
        fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
    ) as build_fence:
        alias_generation = await fhir._address_alias_generation(schema)
        build_fence = replace(build_fence, alias_generation=alias_generation)
        stage_table = fhir._address_overlay_stage_table_name(run_id)
        stage_ref = fhir._qt(schema, stage_table)
        orphan_stage_cleanup = await fhir._cleanup_orphan_address_overlay_stages(
            schema,
            current_stage_table=stage_table,
        )
        is_stage_created = False
        try:
            await fhir.db.status(f"CREATE UNLOGGED TABLE {stage_ref} (LIKE {target_ref} INCLUDING DEFAULTS);")
            is_stage_created = True
            stage_metrics, materializer = await _populate_rekey_stage(
                fhir,
                schema,
                stage_table,
                stage_ref,
                target_ref,
                run_id=run_id,
                cancel_check=cancel_check,
            )
            stage_metrics["orphan_stage_cleanup"] = orphan_stage_cleanup
            await fhir._swap_address_overlay_stage(schema, stage_table, stage_ref, target_ref, build_fence)
            publish_metrics = fhir._address_overlay_publish_result(stage_metrics, source_ids=[], target_ref=target_ref)
            publish_metrics["rekey_materializer"] = materializer
            publish_metrics["collapsed_groups"] = stage_metrics["collapsed_groups"]
            publish_metrics["expanded_member_rows"] = stage_metrics["expanded_member_rows"]
            return publish_metrics
        except Exception:
            if is_stage_created:
                await fhir._drop_address_overlay_stage_best_effort(stage_ref)
            raise


async def maybe_rekey(
    directory: Any,
    ctx: dict[str, Any],
    task: dict[str, Any],
    *,
    run_id: str | None,
) -> dict[str, Any] | None:
    """Dispatch the closed ordinary overlay-rekey operation without touching source storage."""
    if not isinstance(task, dict) or task.get("publish_artifacts_targets") != OVERLAY_REKEY_TARGET:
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
        "publish_artifacts_targets": [OVERLAY_REKEY_TARGET],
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
    with directory.overlay_keys.build_scope(run_id, report_overlay_step):
        publish_metric_by_name["address_overlay"] = await rekey_provider_directory_address_overlay(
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

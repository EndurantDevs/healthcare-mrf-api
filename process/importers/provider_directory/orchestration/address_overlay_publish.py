# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory address overlay staging, enrichment, cleanup, and publication."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from db.models import db
from process import provider_directory_address_batch as overlay_batch
from process import provider_directory_address_overlay_keys as overlay_keys
from process.ext import address_alias_sql
from process.ext.address_format import ADDRESS_FORMAT_FUNCTION, ADDRESS_FORMAT_SOURCE, ADDRESS_FORMAT_VERSION
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.options import _clean_source_id_list as _clean_source_id_list
from process.importers.provider_directory.orchestration.address_overlay_schema import (
    _address_alias_artifact_generation,
    _address_alias_generation,
    _address_overlay_scope_sources,
    _ensure_provider_directory_address_overlay_table,
    _rename_address_overlay_stage_indexes,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence as ProviderDirectoryArtifactBuildFence,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryPreparedArtifactStage as ProviderDirectoryPreparedArtifactStage,
)
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.importers.provider_directory.publication import (
    _is_address_overlay_stage_table_name as _is_address_overlay_stage_table_name,
)
from process.provider_directory_address_overlay_components import (
    ADDRESS_OVERLAY_COMPONENTS,
    address_overlay_archive_coordinate_predicate,
    address_overlay_existing_select_sql,
    address_overlay_formatted_columns,
)
from process.provider_directory_address_overlay_components import (
    clean_address_overlay_components as _clean_address_overlay_components,
)

__all__ = (
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_REQUIRED_TABLES",
    "_ADDRESS_OVERLAY_ALIAS_VIOLATION_SQL",
    "_address_overlay_alias_violation",
    "_address_overlay_missing_requirement",
    "_address_overlay_publish_result",
    "_address_overlay_query_params",
    "_address_overlay_stage_catalog_rows",
    "_address_overlay_stage_cleanup_counts",
    "_address_overlay_stage_owners",
    "_address_overlay_stage_retention_status",
    "_backfill_address_overlay_stage_coordinates",
    "_backfill_address_overlay_stage_formatted_addresses",
    "_backfill_address_overlay_stage_premise_keys",
    "_build_provider_directory_address_overlay_stage",
    "_cleanup_orphan_address_overlay_stages",
    "_copy_existing_address_overlay",
    "_dedupe_address_overlay_stage",
    "_drop_address_overlay_stage_best_effort",
    "_hydrate_address_overlay_stage_from_archive",
    "_materialize_address_overlay_aliases",
    "_no_scoped_address_overlay_sources_result",
    "_normalize_address_overlay_stage_countries",
    "_populate_address_overlay_stage",
    "_prepared_address_overlay_result",
    "_rewrite_address_overlay_alias_rows",
    "_swap_address_overlay_stage",
    "publish_provider_directory_address_overlay",
)


PROVIDER_DIRECTORY_ADDRESS_OVERLAY_REQUIRED_TABLES = (
    "provider_directory_organization",
    "provider_directory_practitioner",
    "provider_directory_location",
    "provider_directory_practitioner_role",
    "provider_directory_organization_affiliation",
)


async def _address_overlay_missing_requirement(schema: str) -> str | None:
    if not await monolith_attr("_has_address_canon_functions")(schema):
        return "canonical_functions_unavailable"
    for table_name in monolith_override(
        "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_REQUIRED_TABLES", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_REQUIRED_TABLES
    ):
        if not await monolith_attr("_is_table_present")(schema, table_name):
            return f"{table_name}_unavailable"
    return None


async def _copy_existing_address_overlay(
    stage_ref: str,
    target_ref: str,
    columns: str,
    source_ids: list[str],
    *,
    refresh_resource_types: list[str] | tuple[str, ...] | None = None,
) -> int:
    if not source_ids:
        return 0
    query_param_dict: dict[str, Any] = {"source_ids": source_ids}
    if refresh_resource_types:
        query_param_dict["refresh_resource_types"] = list(refresh_resource_types)
        refresh_filter = (
            "source_id = ANY(CAST(:source_ids AS varchar[])) "
            "AND resource_type = ANY(CAST(:refresh_resource_types AS varchar[]))"
        )
    else:
        refresh_filter = "source_id = ANY(CAST(:source_ids AS varchar[]))"
    select_sql = monolith_override("address_overlay_existing_select_sql", address_overlay_existing_select_sql)(
        target_ref, columns, refresh_filter
    )
    return monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            f"INSERT INTO {stage_ref} ({columns}) {select_sql};",
            **query_param_dict,
        )
    )


async def _swap_address_overlay_stage(
    schema: str,
    stage_table: str,
    stage_ref: str,
    target_ref: str,
    build_fence: ProviderDirectoryArtifactBuildFence | None = None,
    *,
    partition_swap_plan: Any = None,
) -> None:
    del stage_ref, target_ref
    try:
        await monolith_override("overlay_keys", overlay_keys).report_step("promoting stage")
    except BaseException:
        from process import provider_directory_address_overlay_cutover as overlay_cutover
        from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

        if partition_swap_plan is not None:
            await overlay_cutover.cleanup_stage_candidates(monolith_module(), schema, partition_swap_plan)
        else:
            await overlay_stage_ops.drain_overlay_stage_drop_on_cancel(
                monolith_module(), monolith_attr("_qt")(schema, stage_table)
            )
        raise
    cutover_options_by_name: dict[str, Any] = {}
    if partition_swap_plan is not None:
        cutover_options_by_name["partition_swap_plan"] = partition_swap_plan
    await monolith_attr("_cutover_provider_directory_artifact_stage")(
        schema=schema,
        stage_table=stage_table,
        target_relation=monolith_override(
            "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
        ),
        rename_stage_indexes=monolith_override(
            "_rename_address_overlay_stage_indexes", _rename_address_overlay_stage_indexes
        ),
        build_fence=build_fence,
        **cutover_options_by_name,
    )


async def _populate_address_overlay_stage(
    schema: str,
    stage_table: str,
    stage_ref: str,
    run_id: str | None,
    source_ids: list[str],
    query_param_dict: dict[str, Any],
    components: tuple[str, ...] | list[str] | None = None,
) -> dict[str, Any]:
    """Build a complete replacement overlay stage and return publication metrics."""
    return await monolith_override("overlay_batch", overlay_batch).populate(
        monolith_module(), schema, stage_table, stage_ref, run_id, source_ids, query_param_dict, components
    )


async def _normalize_address_overlay_stage_countries(stage_ref: str) -> int:
    normalized_country_expr = monolith_attr("_country_restore_sql")("stage_row.country_code")
    return monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            f"""
            UPDATE {stage_ref} AS stage_row
               SET country_code = {normalized_country_expr}
             WHERE NULLIF({normalized_country_expr}, '') IS NOT NULL
               AND stage_row.country_code IS DISTINCT FROM {normalized_country_expr};
            """
        )
    )


_ADDRESS_OVERLAY_ALIAS_VIOLATION_SQL = address_alias_sql.OVERLAY_ALIAS_VIOLATION_SQL


async def _address_overlay_alias_violation(
    schema: str,
    stage_ref: str,
    aliases: str,
    archive: str,
) -> Any:
    """Return the first active-alias integrity violation in an overlay stage."""
    return await monolith_override("db", db).first(
        monolith_override("_ADDRESS_OVERLAY_ALIAS_VIOLATION_SQL", _ADDRESS_OVERLAY_ALIAS_VIOLATION_SQL).format(
            quoted_schema=monolith_attr("_q")(schema),
            stage_ref=stage_ref,
            aliases=aliases,
            archive=archive,
        )
    )


async def _rewrite_address_overlay_alias_rows(
    stage_ref: str, aliases: str, archive: str, *, schema: str | None = None
) -> tuple[int, int]:
    """Rewrite active source keys and return materialized and residual counts."""
    from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast

    return await overlay_alias_fast.rewrite_address_overlay_alias_rows(
        monolith_module(),
        stage_ref,
        aliases,
        archive,
        schema=schema,
    )


async def _materialize_address_overlay_aliases(
    schema: str,
    stage_ref: str,
) -> dict[str, int]:
    """Rewrite active alias keys across the complete stage before deduplication."""
    aliases = monolith_attr("_qt")(
        schema, monolith_override("address_alias_sql", address_alias_sql).ADDRESS_ALIAS_TABLE
    )
    archive = monolith_attr("_qt")(schema, "address_archive_v2")
    generation = await monolith_override("_address_alias_generation", _address_alias_generation)(schema)
    alias_candidates = int(
        await monolith_override("db", db).scalar(
            f"""
            SELECT count(*)
            FROM {stage_ref} AS stage_row
            JOIN {aliases} AS active
              ON active.source_address_key = stage_row.address_key
             AND active.revoked_at IS NULL;
            """
        )
        or 0
    )
    violation = await monolith_override("_address_overlay_alias_violation", _address_overlay_alias_violation)(
        schema,
        stage_ref,
        aliases,
        archive,
    )
    if violation:
        raise RuntimeError(
            "provider-directory address alias integrity violation: "
            f"kind={violation.violation_kind} "
            f"source={violation.source_address_key} "
            f"target={violation.target_address_key}"
        )
    aliases_materialized, residual_source_keys = await monolith_override(
        "_rewrite_address_overlay_alias_rows", _rewrite_address_overlay_alias_rows
    )(stage_ref, aliases, archive, schema=schema)
    if residual_source_keys:
        raise RuntimeError("provider-directory address alias materialization left active source keys")
    return {
        "address_alias_generation": generation,
        "alias_candidates": alias_candidates,
        "aliases_materialized": aliases_materialized,
        "alias_residual_source_keys": residual_source_keys,
    }


async def _backfill_address_overlay_stage_coordinates(schema: str, stage_ref: str) -> int:
    if not await monolith_attr("_is_table_present")(schema, "address_archive_v2"):
        return 0
    return monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            f"""
            UPDATE {stage_ref} AS stage_row
               SET lat = COALESCE(stage_row.lat, archive.lat),
                   long = COALESCE(stage_row.long, archive.long)
              FROM {monolith_attr("_qt")(schema, "address_archive_v2")} AS archive
             WHERE {monolith_override("address_overlay_archive_coordinate_predicate", address_overlay_archive_coordinate_predicate)()};
            """
        )
    )


async def _backfill_address_overlay_stage_premise_keys(
    schema: str,
    stage_ref: str,
) -> int:
    """Replace staged premise keys with the current unmerged archive value."""
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    return await overlay_stage_ops.backfill_stage_premise_keys(monolith_module(), schema, stage_ref)


async def _backfill_address_overlay_stage_formatted_addresses(
    schema: str,
    stage_ref: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> int:
    """Render scoped staged labels from each row's structured components."""
    renderer = f"{monolith_attr('_q')(schema)}.{monolith_override('ADDRESS_FORMAT_FUNCTION', ADDRESS_FORMAT_FUNCTION)}"
    cleaned_source_ids = monolith_override("_clean_source_id_list", _clean_source_id_list)(source_ids)
    native_updated = await monolith_override("overlay_batch", overlay_batch).backfill_formatted(
        monolith_module(), schema, stage_ref, cleaned_source_ids
    )
    if native_updated is not None:
        return native_updated
    source_scope = (
        "AND stage_row.source_id = ANY(CAST(:formatted_source_ids AS varchar[]))" if cleaned_source_ids else ""
    )
    columns_by_name = monolith_override("address_overlay_formatted_columns", address_overlay_formatted_columns)(
        renderer,
        monolith_override("ADDRESS_FORMAT_VERSION", ADDRESS_FORMAT_VERSION),
        monolith_override("ADDRESS_FORMAT_SOURCE", ADDRESS_FORMAT_SOURCE),
    )
    assignments = ", ".join(f"{column} = {expression}" for column, expression in columns_by_name.items())
    label_sql = columns_by_name.pop("formatted_address")
    existing_columns = ", ".join(f"stage_row.{column}" for column in columns_by_name)
    desired_columns = ", ".join(columns_by_name.values())
    return monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            f"""
            UPDATE {stage_ref} AS stage_row
               SET {assignments}
             WHERE stage_row.address_key IS NOT NULL
               {source_scope}
               -- Metadata first: OR stops at the first difference, so a fresh row renders once, in SET.
               AND (ROW({existing_columns}) IS DISTINCT FROM ROW({desired_columns})
                    OR stage_row.formatted_address IS DISTINCT FROM {label_sql});
            """,
            **({"formatted_source_ids": cleaned_source_ids} if cleaned_source_ids else {}),
        )
    )


async def _hydrate_address_overlay_stage_from_archive(
    schema: str,
    stage_ref: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> dict[str, int]:
    """Hydrate archive-backed premise, label, and coordinate fields."""
    await monolith_override("overlay_keys", overlay_keys).report_step("hydrating premise keys, labels and coordinates")
    premise_rows = await monolith_override(
        "_backfill_address_overlay_stage_premise_keys", _backfill_address_overlay_stage_premise_keys
    )(
        schema,
        stage_ref,
    )
    formatted_rows = await monolith_override(
        "_backfill_address_overlay_stage_formatted_addresses", _backfill_address_overlay_stage_formatted_addresses
    )(
        schema,
        stage_ref,
        source_ids=source_ids,
    )
    coordinate_rows = await monolith_override(
        "_backfill_address_overlay_stage_coordinates", _backfill_address_overlay_stage_coordinates
    )(
        schema,
        stage_ref,
    )
    return {
        "archive_premise_key_backfill_rows": premise_rows,
        "archive_formatted_address_backfill_rows": formatted_rows,
        "archive_coordinate_backfill_rows": coordinate_rows,
    }


async def _dedupe_address_overlay_stage(
    stage_ref: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
    resource_types: list[str] | tuple[str, ...] | None = None,
) -> int:
    """Remove lower-ranked duplicate source_record_id rows from an overlay stage."""
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    return await overlay_stage_ops.dedupe_stage_rows(
        monolith_module(), stage_ref, source_ids=source_ids, resource_types=resource_types
    )


def _no_scoped_address_overlay_sources_result(schema: str) -> dict[str, Any]:
    return {
        "skipped": True,
        "reason": "no_scoped_sources",
        "source_ids": [],
        "relation": monolith_attr("_qt")(
            schema,
            monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
        ),
    }


def _address_overlay_publish_result(
    stage_metric_dict: dict[str, Any],
    *,
    source_ids: list[str],
    target_ref: str,
) -> dict[str, Any]:
    return {
        "published": True,
        "rows": stage_metric_dict["stage_rows"],
        "inserted": stage_metric_dict["inserted"],
        "inserted_by_component": stage_metric_dict["inserted_by_component"],
        "component_seconds": stage_metric_dict.get("component_seconds", {}),
        "components": list(
            stage_metric_dict.get("components")
            or monolith_override("ADDRESS_OVERLAY_COMPONENTS", ADDRESS_OVERLAY_COMPONENTS)
        ),
        "countries_normalized": stage_metric_dict.get("countries_normalized", 0),
        "address_alias_generation": stage_metric_dict.get("address_alias_generation", 0),
        "alias_candidates": stage_metric_dict.get("alias_candidates", 0),
        "aliases_materialized": stage_metric_dict.get("aliases_materialized", 0),
        "alias_residual_source_keys": stage_metric_dict.get("alias_residual_source_keys", 0),
        "archive_missing_addresses": stage_metric_dict.get("archive_missing_addresses", {}),
        "archive_premise_key_backfill_rows": stage_metric_dict.get("archive_premise_key_backfill_rows", 0),
        "archive_coordinate_backfill_rows": stage_metric_dict.get("archive_coordinate_backfill_rows", 0),
        "duplicates_removed": stage_metric_dict["duplicates_removed"],
        "copied_existing": stage_metric_dict["copied_existing"],
        "orphan_stage_cleanup": stage_metric_dict.get(
            "orphan_stage_cleanup",
            monolith_override("_address_overlay_stage_cleanup_counts", _address_overlay_stage_cleanup_counts)(),
        ),
        "source_ids": source_ids,
        "relation": target_ref,
        **(
            {
                "swap_stage_rows": stage_metric_dict["swap_stage_rows"],
                "estimated_untouched_rows": stage_metric_dict.get("estimated_untouched_rows", 0),
                "delta_source_indexed": stage_metric_dict.get("delta_source_indexed", False),
            }
            if "swap_stage_rows" in stage_metric_dict
            else {}
        ),
    }


async def _drop_address_overlay_stage_best_effort(stage_ref: str) -> None:
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    await overlay_stage_ops.drop_address_overlay_stage_best_effort(monolith_module(), stage_ref)


def _address_overlay_stage_cleanup_counts() -> dict[str, int]:
    return {
        "scanned": 0,
        "removed": 0,
        "current_stage_retained": 0,
        "active_stage_retained": 0,
        "recent_stage_retained": 0,
        "unowned_stage_retained": 0,
        "ambiguous_owner_retained": 0,
        "ownership_unavailable": 0,
        "rejected": 0,
    }


async def _address_overlay_stage_owners(
    schema: str,
) -> dict[str, list[tuple[str, bool]]] | None:
    """Map stage owner tokens to run status and age-qualified terminal state."""
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    return await overlay_stage_ops.fetch_address_overlay_stage_owners(monolith_module(), schema)


async def _address_overlay_stage_catalog_rows(schema: str) -> list[Any]:
    """List a bounded set of syntactically eligible overlay stage relations."""
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    return await overlay_stage_ops.fetch_address_overlay_stage_catalog_rows(monolith_module(), schema)


def _address_overlay_stage_retention_status(
    table_name: str | None,
    current_stage_table: str,
    owners_by_stage_token: dict[str, list[tuple[str, bool]]],
) -> str | None:
    """Return a retention metric or None when a validated orphan may be dropped."""
    if not table_name or not monolith_override(
        "_is_address_overlay_stage_table_name", _is_address_overlay_stage_table_name
    )(table_name):
        return "rejected"
    if table_name == current_stage_table:
        return "current_stage_retained"
    stage_suffix = table_name.rsplit("_", 1)[-1]
    owner_token_length = monolith_override(
        "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH",
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH,
    )
    stage_owners = owners_by_stage_token.get(stage_suffix[:owner_token_length], [])
    if not stage_owners:
        return "unowned_stage_retained"
    if len(stage_owners) != 1:
        return "ambiguous_owner_retained"
    owner_status, cleanup_eligible = stage_owners[0]
    if owner_status not in {"succeeded", "failed", "canceled"}:
        return "active_stage_retained"
    return None if cleanup_eligible else "recent_stage_retained"


async def _cleanup_orphan_address_overlay_stages(
    schema: str,
    *,
    current_stage_table: str,
) -> dict[str, int]:
    """Drop only old stages owned by terminal Provider Directory runs."""
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    return await overlay_stage_ops.cleanup_orphan_address_overlay_stages(
        monolith_module(), schema, current_stage_table=current_stage_table
    )


async def _prepared_address_overlay_result(
    schema: str,
    stage_table: str,
    publish_metrics: dict[str, Any],
    build_fence: ProviderDirectoryArtifactBuildFence,
) -> tuple[dict[str, Any], ProviderDirectoryPreparedArtifactStage]:
    """Mark an overlay stage logged and package it for bundle cutover."""
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    await monolith_attr("_prepare_provider_directory_artifact_stage")(schema, stage_table)
    retired_relation = (
        None
        if getattr(build_fence, "rollback_relation", None) is not None
        else overlay_stage_ops.sibling_overlay_stage_table_name(monolith_module(), stage_table)
    )
    return (
        publish_metrics,
        monolith_override("ProviderDirectoryPreparedArtifactStage", ProviderDirectoryPreparedArtifactStage)(
            schema=schema,
            stage_table=stage_table,
            target_relation=monolith_override(
                "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
            ),
            rename_stage_indexes=monolith_override(
                "_rename_address_overlay_stage_indexes", _rename_address_overlay_stage_indexes
            ),
            build_fence=build_fence,
            retired_overlay_relation=retired_relation,
        ),
    )


def _address_overlay_query_params(
    run_id: str | None,
    source_ids: list[str],
) -> dict[str, Any]:
    """Build query parameters for one scoped overlay stage."""
    query_params_by_name: dict[str, Any] = {}
    if run_id is not None:
        query_params_by_name["run_id"] = run_id
    if source_ids:
        query_params_by_name["source_ids"] = source_ids
    return query_params_by_name


async def _build_provider_directory_address_overlay_stage(
    schema: str,
    run_id: str | None,
    source_ids: list[str],
    components: list[str] | tuple[str, ...] | str | None,
    target_ref: str,
    build_fence: ProviderDirectoryArtifactBuildFence,
    defer_cutover: bool,
    *,
    artifact_generation: int | None = None,
) -> Any:
    """Build and either defer or immediately promote one overlay stage."""
    from process import provider_directory_address_overlay_cutover as overlay_cutover

    build_request = overlay_cutover.OverlayStageBuildRequest(
        schema=schema,
        run_id=run_id,
        source_ids=source_ids,
        components=components,
        target_ref=target_ref,
        build_fence=build_fence,
        defer_cutover=defer_cutover,
        artifact_generation=artifact_generation,
    )
    return await overlay_cutover.build_address_overlay_stage(monolith_module(), build_request)


async def _publish_guarded_address_overlay(
    schema: str,
    *,
    overlay_table: str,
    target_ref: str,
    run_id: str | None,
    effective_source_ids: list[str],
    components: list[str] | tuple[str, ...] | str | None,
    defer_cutover: bool,
    build_fence: Any,
) -> Any:
    alias_generation = await monolith_override("_address_alias_generation", _address_alias_generation)(schema)
    artifact_generation = await monolith_override(
        "_address_alias_artifact_generation", _address_alias_artifact_generation
    )(schema, overlay_table)
    selected_components = monolith_override("_clean_address_overlay_components", _clean_address_overlay_components)(
        components
    )
    is_full_rebuild = (
        run_id is None
        and not effective_source_ids
        and set(selected_components) == set(monolith_override("ADDRESS_OVERLAY_COMPONENTS", ADDRESS_OVERLAY_COMPONENTS))
    )
    if artifact_generation != alias_generation and not is_full_rebuild:
        raise RuntimeError(
            "address alias generation changed; a full Provider Directory address overlay rebuild is required"
        )
    build_fence = monolith_override("replace", replace)(build_fence, alias_generation=alias_generation)
    return await monolith_override(
        "_build_provider_directory_address_overlay_stage", _build_provider_directory_address_overlay_stage
    )(
        schema,
        run_id,
        effective_source_ids,
        selected_components,
        target_ref,
        build_fence,
        defer_cutover,
        artifact_generation=artifact_generation,
    )


async def publish_provider_directory_address_overlay(
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    components: list[str] | tuple[str, ...] | str | None = None,
    defer_cutover: bool = False,
) -> Any:
    """Publish Provider Directory address evidence without rebuilding unified addresses."""
    schema = db_schema if db_schema is not None else monolith_attr("_schema")()
    missing_reason = await monolith_override(
        "_address_overlay_missing_requirement", _address_overlay_missing_requirement
    )(schema)
    if missing_reason:
        return {"skipped": True, "reason": missing_reason}
    await monolith_override(
        "_ensure_provider_directory_address_overlay_table", _ensure_provider_directory_address_overlay_table
    )(schema)
    effective_source_ids = await monolith_override("_address_overlay_scope_sources", _address_overlay_scope_sources)(
        schema, run_id=run_id, source_ids=source_ids
    )
    if run_id is not None and not effective_source_ids:
        return monolith_override(
            "_no_scoped_address_overlay_sources_result", _no_scoped_address_overlay_sources_result
        )(schema)
    overlay_table = monolith_override(
        "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    )
    target_ref = monolith_attr("_qt")(schema, overlay_table)
    async with monolith_attr("_provider_directory_artifact_build_guard")(schema, overlay_table) as build_fence:
        return await _publish_guarded_address_overlay(
            schema,
            overlay_table=overlay_table,
            target_ref=target_ref,
            run_id=run_id,
            effective_source_ids=effective_source_ids,
            components=components,
            defer_cutover=defer_cutover,
            build_fence=build_fence,
        )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory network catalog DDL, staging, indexing, and publication."""

from __future__ import annotations

import hashlib
import os
import time
from typing import Any

from db.models import db
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.options import _clean_source_id_list as _clean_source_id_list
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence as ProviderDirectoryArtifactBuildFence,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryPreparedArtifactStage as ProviderDirectoryPreparedArtifactStage,
)
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.importers.provider_directory.publication import (
    _provider_directory_network_catalog_columns as _provider_directory_network_catalog_columns,
)
from process.importers.provider_directory.publication import (
    _provider_directory_network_catalog_scope_filter as _provider_directory_network_catalog_scope_filter,
)

__all__ = (
    "PROVIDER_DIRECTORY_NETWORK_CATALOG_REQUIRED_TABLES",
    "_copy_existing_network_catalog",
    "_create_provider_directory_network_catalog_indexes",
    "_empty_network_catalog_scope",
    "_ensure_provider_directory_network_catalog_populated",
    "_ensure_provider_directory_network_catalog_table",
    "_has_provider_directory_network_catalog_rows",
    "_network_catalog_index_name",
    "_network_catalog_missing_requirement",
    "_network_catalog_scope_sources",
    "_network_catalog_stage_table_name",
    "_populate_network_catalog_stage",
    "_rename_network_catalog_stage_indexes",
    "_swap_network_catalog_stage",
    "provider_directory_network_catalog_insert_sql",
    "provider_directory_network_catalog_table_sql",
    "publish_provider_directory_network_catalog",
)


def _network_catalog_stage_table_name(run_id: str | None = None) -> str:
    raw_identifier = f"{run_id or 'full'}:{monolith_override('os', os).getpid()}:{monolith_override('time', time).time_ns()}:{monolith_override('os', os).urandom(8).hex()}"
    digest = (
        monolith_override("hashlib", hashlib).sha1(raw_identifier.encode("utf-8", errors="ignore")).hexdigest()[:16]
    )
    return f"{monolith_attr('PROVIDER_DIRECTORY_NETWORK_CATALOG_STAGE_PREFIX')}_{digest}"


def provider_directory_network_catalog_table_sql(
    db_schema: str | None = None,
    table_name: str | None = None,
) -> str:
    """Create the compact Provider Directory network catalog relation."""
    schema = db_schema if db_schema is not None else monolith_attr("_schema")()
    table_ref = monolith_attr("_qt")(schema, table_name or monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE"))
    return f"""
    CREATE TABLE IF NOT EXISTS {table_ref} (
        source_id varchar(64) NOT NULL,
        network_resource_id varchar(256) NOT NULL,
        provider_directory_network_name varchar(512) NOT NULL,
        provider_directory_network_key varchar NOT NULL,
        provider_directory_issuer_key varchar,
        provider_directory_issuer_network_match_key varchar,
        aliases jsonb NOT NULL DEFAULT '[]'::jsonb,
        refs jsonb NOT NULL DEFAULT '[]'::jsonb,
        source_resource_counts jsonb NOT NULL DEFAULT '{{}}'::jsonb,
        insurance_plan_ref_count bigint NOT NULL DEFAULT 0,
        practitioner_role_ref_count bigint NOT NULL DEFAULT 0,
        organization_affiliation_ref_count bigint NOT NULL DEFAULT 0,
        distinct_ref_count bigint NOT NULL DEFAULT 0,
        source_org_name varchar(256),
        source_plan_name varchar(512),
        canonical_api_base text,
        observed_at timestamp,
        published_at timestamp NOT NULL DEFAULT now(),
        PRIMARY KEY (source_id, network_resource_id)
    );
    """


async def _ensure_provider_directory_network_catalog_table(schema: str) -> None:
    await monolith_override("db", db).status(
        monolith_override("provider_directory_network_catalog_table_sql", provider_directory_network_catalog_table_sql)(
            schema
        )
    )
    await monolith_override(
        "_create_provider_directory_network_catalog_indexes", _create_provider_directory_network_catalog_indexes
    )(
        schema,
        monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE"),
    )


async def _has_provider_directory_network_catalog_rows(schema: str) -> bool:
    return bool(
        await monolith_override("db", db).scalar(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM {monolith_attr("_qt")(schema, monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE"))}
                 LIMIT 1
            );
            """
        )
    )


async def _ensure_provider_directory_network_catalog_populated(schema: str) -> dict[str, Any]:
    await monolith_override(
        "_ensure_provider_directory_network_catalog_table", _ensure_provider_directory_network_catalog_table
    )(schema)
    missing_reason = await monolith_override(
        "_network_catalog_missing_requirement", _network_catalog_missing_requirement
    )(schema)
    relation = monolith_attr("_qt")(schema, monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE"))
    if missing_reason:
        return {
            "skipped": True,
            "reason": missing_reason,
            "relation": relation,
        }
    if await monolith_override(
        "_has_provider_directory_network_catalog_rows", _has_provider_directory_network_catalog_rows
    )(schema):
        return {
            "published": False,
            "reason": "already_populated",
            "relation": relation,
        }
    return await monolith_override(
        "publish_provider_directory_network_catalog", publish_provider_directory_network_catalog
    )(schema)


def _network_catalog_index_name(table_name: str, suffix: str) -> str:
    return monolith_attr("_bounded_identifier")(f"{table_name}_{suffix}")


async def _create_provider_directory_network_catalog_indexes(schema: str, table_name: str) -> None:
    table_ref = monolith_attr("_qt")(schema, table_name)
    statements = (
        f"""
        CREATE UNIQUE INDEX IF NOT EXISTS {monolith_attr("_q")(monolith_override("_network_catalog_index_name", _network_catalog_index_name)(table_name, "source_network_idx"))}
            ON {table_ref} (source_id, network_resource_id);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(monolith_override("_network_catalog_index_name", _network_catalog_index_name)(table_name, "source_idx"))}
            ON {table_ref} (source_id);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(monolith_override("_network_catalog_index_name", _network_catalog_index_name)(table_name, "network_key_idx"))}
            ON {table_ref} (provider_directory_network_key);
        """,
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(monolith_override("_network_catalog_index_name", _network_catalog_index_name)(table_name, "issuer_network_key_idx"))}
            ON {table_ref} (provider_directory_issuer_network_match_key)
         WHERE provider_directory_issuer_network_match_key IS NOT NULL;
        """,
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(monolith_override("_network_catalog_index_name", _network_catalog_index_name)(table_name, "name_idx"))}
            ON {table_ref} (provider_directory_network_name);
        """,
    )
    for statement in statements:
        await monolith_override("db", db).status(statement)


async def _rename_network_catalog_stage_indexes(schema: str, stage_table: str) -> None:
    for suffix in monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_INDEX_SUFFIXES"):
        stage_index_name = monolith_override("_network_catalog_index_name", _network_catalog_index_name)(
            stage_table, suffix
        )
        target_index_name = monolith_override("_network_catalog_index_name", _network_catalog_index_name)(
            monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE"), suffix
        )
        if stage_index_name == target_index_name:
            continue
        await monolith_override("db", db).status(
            f"ALTER INDEX IF EXISTS {monolith_attr('_qt')(schema, stage_index_name)} RENAME TO {monolith_attr('_q')(target_index_name)};"
        )


PROVIDER_DIRECTORY_NETWORK_CATALOG_REQUIRED_TABLES = (
    "provider_directory_source",
    "provider_directory_insurance_plan",
    "provider_directory_practitioner_role",
    "provider_directory_organization_affiliation",
    "provider_directory_organization",
)


async def _network_catalog_missing_requirement(schema: str) -> str | None:
    for table_name in monolith_override(
        "PROVIDER_DIRECTORY_NETWORK_CATALOG_REQUIRED_TABLES", PROVIDER_DIRECTORY_NETWORK_CATALOG_REQUIRED_TABLES
    ):
        if not await monolith_attr("_is_table_present")(schema, table_name):
            return f"{table_name}_unavailable"
    return None


async def _network_catalog_scope_sources(
    schema: str,
    *,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...] | None,
) -> list[str]:
    cleaned = monolith_override("_clean_source_id_list", _clean_source_id_list)(source_ids)
    if cleaned or not run_id:
        return cleaned
    source_rows = await monolith_override("db", db).all(
        f"""
        SELECT DISTINCT source_id
          FROM (
                SELECT source_id
                  FROM {monolith_attr("_qt")(schema, "provider_directory_insurance_plan")}
                 WHERE last_seen_run_id = :run_id
                   AND jsonb_array_length(COALESCE(network_refs::jsonb, '[]'::jsonb)) > 0
                UNION
                SELECT source_id
                  FROM {monolith_attr("_qt")(schema, "provider_directory_practitioner_role")}
                 WHERE last_seen_run_id = :run_id
                   AND jsonb_array_length(COALESCE(network_refs::jsonb, '[]'::jsonb)) > 0
                UNION
                SELECT source_id
                  FROM {monolith_attr("_qt")(schema, "provider_directory_organization_affiliation")}
                 WHERE last_seen_run_id = :run_id
                   AND jsonb_array_length(COALESCE(network_refs::jsonb, '[]'::jsonb)) > 0
          ) AS scoped
         WHERE source_id IS NOT NULL
         ORDER BY source_id;
        """,
        run_id=run_id,
    )
    return monolith_override("_clean_source_id_list", _clean_source_id_list)(
        [source_row[0] for source_row in source_rows]
    )


def provider_directory_network_catalog_insert_sql(
    db_schema: str | None = None,
    stage_table: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> str:
    """Build the scoped insert for resolved Provider Directory network Organizations."""
    schema = db_schema if db_schema is not None else monolith_attr("_schema")()
    stage_ref = monolith_attr("_qt")(
        schema,
        stage_table
        or monolith_override("_network_catalog_stage_table_name", _network_catalog_stage_table_name)(run_id),
    )
    ref_resource_id_expr = monolith_attr("_sql_reference_resource_id")("refs_raw.network_ref", "Organization")
    insurance_plan_scope = monolith_override(
        "_provider_directory_network_catalog_scope_filter", _provider_directory_network_catalog_scope_filter
    )(
        "insurance_plan",
        run_id=run_id,
        source_ids=source_ids,
    )
    practitioner_role_scope = monolith_override(
        "_provider_directory_network_catalog_scope_filter", _provider_directory_network_catalog_scope_filter
    )(
        "role",
        run_id=run_id,
        source_ids=source_ids,
    )
    affiliation_scope = monolith_override(
        "_provider_directory_network_catalog_scope_filter", _provider_directory_network_catalog_scope_filter
    )(
        "affiliation",
        run_id=run_id,
        source_ids=source_ids,
    )
    return monolith_attr("_render_provider_directory_sql")(
        "provider_directory_network_catalog_insert.sql",
        {
            "STAGE_REF": stage_ref,
            "COLUMNS_SQL": ", ".join(
                monolith_override(
                    "_provider_directory_network_catalog_columns", _provider_directory_network_catalog_columns
                )()
            ),
            "INSURANCE_PLAN_REF": monolith_attr("_qt")(schema, "provider_directory_insurance_plan"),
            "INSURANCE_PLAN_SCOPE_SQL": insurance_plan_scope,
            "PRACTITIONER_ROLE_REF": monolith_attr("_qt")(schema, "provider_directory_practitioner_role"),
            "PRACTITIONER_ROLE_SCOPE_SQL": practitioner_role_scope,
            "ORGANIZATION_AFFILIATION_REF": monolith_attr("_qt")(schema, "provider_directory_organization_affiliation"),
            "AFFILIATION_SCOPE_SQL": affiliation_scope,
            "NETWORK_RESOURCE_ID_SQL": ref_resource_id_expr,
            "ORGANIZATION_REF": monolith_attr("_qt")(schema, "provider_directory_organization"),
            "SOURCE_REF": monolith_attr("_qt")(schema, "provider_directory_source"),
        },
    )


async def _copy_existing_network_catalog(
    stage_ref: str,
    target_ref: str,
    columns: str,
    source_ids: list[str],
) -> int:
    if not source_ids:
        return 0
    return monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            f"""
            INSERT INTO {stage_ref} ({columns})
            SELECT {columns}
              FROM {target_ref}
             WHERE NOT (source_id = ANY(CAST(:source_ids AS varchar[])));
            """,
            source_ids=source_ids,
        )
    )


async def _swap_network_catalog_stage(
    schema: str,
    stage_table: str,
    stage_ref: str,
    target_ref: str,
    build_fence: ProviderDirectoryArtifactBuildFence | None = None,
) -> None:
    del stage_ref, target_ref
    await monolith_attr("_cutover_provider_directory_artifact_stage")(
        schema=schema,
        stage_table=stage_table,
        target_relation=monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE"),
        rename_stage_indexes=monolith_override(
            "_rename_network_catalog_stage_indexes", _rename_network_catalog_stage_indexes
        ),
        build_fence=build_fence,
    )


def _empty_network_catalog_scope(target_ref: str) -> dict[str, Any]:
    return {
        "skipped": True,
        "reason": "no_scoped_sources",
        "source_ids": [],
        "relation": target_ref,
    }


async def _populate_network_catalog_stage(
    schema: str,
    stage_table: str,
    stage_ref: str,
    target_ref: str,
    run_id: str | None,
    effective_source_ids: list[str],
) -> dict[str, Any]:
    columns = ", ".join(
        monolith_override("_provider_directory_network_catalog_columns", _provider_directory_network_catalog_columns)()
    )
    query_param_dict: dict[str, Any] = {}
    if run_id is not None:
        query_param_dict["run_id"] = run_id
    if effective_source_ids:
        query_param_dict["source_ids"] = effective_source_ids
    from process.provider_directory_cms_preparation import active_nonprofile_sql_transaction, capture_nonprofile_stage

    async with active_nonprofile_sql_transaction(monolith_module()):
        await monolith_override("db", db).status(
            f"CREATE UNLOGGED TABLE {stage_ref} (LIKE {target_ref} INCLUDING DEFAULTS);"
        )
        await capture_nonprofile_stage(monolith_module(), schema, stage_table)
    copied_existing = await monolith_override("_copy_existing_network_catalog", _copy_existing_network_catalog)(
        stage_ref, target_ref, columns, effective_source_ids
    )
    inserted = monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            monolith_override(
                "provider_directory_network_catalog_insert_sql", provider_directory_network_catalog_insert_sql
            )(
                schema,
                stage_table,
                run_id=run_id,
                source_ids=effective_source_ids,
            ),
            **query_param_dict,
        )
    )
    stage_rows = int(await monolith_override("db", db).scalar(f"SELECT COUNT(*) FROM {stage_ref};") or 0)
    await monolith_override(
        "_create_provider_directory_network_catalog_indexes", _create_provider_directory_network_catalog_indexes
    )(schema, stage_table)
    await monolith_override("db", db).status(f"ANALYZE {stage_ref};")
    return {
        "published": True,
        "rows": stage_rows,
        "inserted": inserted,
        "copied_existing": copied_existing,
        "source_ids": effective_source_ids,
        "relation": target_ref,
    }


async def _execute_network_catalog_stage_build(
    schema: str,
    *,
    stage_table: str,
    stage_ref: str,
    target_ref: str,
    run_id: str | None,
    effective_source_ids: list[str],
    defer_cutover: bool,
    build_fence: Any,
) -> Any:
    await monolith_override("db", db).status(f"DROP TABLE IF EXISTS {stage_ref};")
    try:
        publish_metrics_by_field = await monolith_override(
            "_populate_network_catalog_stage", _populate_network_catalog_stage
        )(schema, stage_table, stage_ref, target_ref, run_id, effective_source_ids)
        if defer_cutover:
            await monolith_attr("_prepare_provider_directory_artifact_stage")(schema, stage_table)
            return (
                publish_metrics_by_field,
                monolith_override("ProviderDirectoryPreparedArtifactStage", ProviderDirectoryPreparedArtifactStage)(
                    schema=schema,
                    stage_table=stage_table,
                    target_relation=monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE"),
                    rename_stage_indexes=monolith_override(
                        "_rename_network_catalog_stage_indexes", _rename_network_catalog_stage_indexes
                    ),
                    build_fence=build_fence,
                ),
            )
        await monolith_override("_swap_network_catalog_stage", _swap_network_catalog_stage)(
            schema, stage_table, stage_ref, target_ref, build_fence
        )
        return publish_metrics_by_field
    except Exception:
        try:
            await monolith_override("db", db).status(f"DROP TABLE IF EXISTS {stage_ref};")
        except Exception:  # pragma: no cover - cleanup best effort
            monolith_logger().warning(
                "Failed to clean Provider Directory network catalog stage %s", stage_ref, exc_info=True
            )
        raise


async def publish_provider_directory_network_catalog(
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    defer_cutover: bool = False,
) -> Any:
    """Publish resolved Provider Directory networks without locking source tables."""
    schema = db_schema if db_schema is not None else monolith_attr("_schema")()
    missing_reason = await monolith_override(
        "_network_catalog_missing_requirement", _network_catalog_missing_requirement
    )(schema)
    if missing_reason:
        return {"skipped": True, "reason": missing_reason}
    await monolith_override(
        "_ensure_provider_directory_network_catalog_table", _ensure_provider_directory_network_catalog_table
    )(schema)
    effective_source_ids = await monolith_override("_network_catalog_scope_sources", _network_catalog_scope_sources)(
        schema, run_id=run_id, source_ids=source_ids
    )
    catalog_table = monolith_attr("PROVIDER_DIRECTORY_NETWORK_CATALOG_TABLE")
    target_ref = monolith_attr("_qt")(schema, catalog_table)
    if run_id is not None and not effective_source_ids:
        return monolith_override("_empty_network_catalog_scope", _empty_network_catalog_scope)(target_ref)
    async with monolith_attr("_provider_directory_artifact_build_guard")(schema, catalog_table) as build_fence:
        stage_table = monolith_override("_network_catalog_stage_table_name", _network_catalog_stage_table_name)(run_id)
        stage_ref = monolith_attr("_qt")(schema, stage_table)
        return await _execute_network_catalog_stage_build(
            schema,
            stage_table=stage_table,
            stage_ref=stage_ref,
            target_ref=target_ref,
            run_id=run_id,
            effective_source_ids=effective_source_ids,
            defer_cutover=defer_cutover,
            build_fence=build_fence,
        )

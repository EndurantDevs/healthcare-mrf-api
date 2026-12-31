# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory table bootstrap, column checks, and import seen-stage management."""

from __future__ import annotations

from typing import Any

from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateColumn

from db.models import ProviderDirectoryAPIEndpoint, db
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.options import _clean_source_id_list as _clean_source_id_list
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_PROOF_SHARD_TABLE,
    ensure_dataset_proof_shard_table,
)

__all__ = (
    "_drop_import_seen_stage_table",
    "_ensure_import_seen_stage_table",
    "_ensure_provider_directory_import_seen_table",
    "_ensure_provider_directory_model_columns",
    "_ensure_provider_directory_source_column_types",
    "_ensure_provider_directory_tables",
    "_is_address_corroboration_published",
    "_prepare_import_seen_stage_lookup",
    "_prepare_provider_directory_job_tables",
    "_provider_directory_existing_index_names",
)


async def _is_address_corroboration_published(
    db_schema: str | None = None,
    *,
    refresh_network_catalog: bool = True,
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> bool:
    """Publish provider directory address corroboration if available for provider-directory serving."""
    schema = db_schema or monolith_attr("_schema")()
    if not await monolith_attr("_is_table_present")(schema, "entity_address_unified"):
        return False
    cleaned_source_ids = monolith_override("_clean_source_id_list", _clean_source_id_list)(source_ids)
    await monolith_attr("publish_provider_directory_address_corroboration_table")(
        schema,
        refresh_network_catalog=refresh_network_catalog,
        **({"source_ids": cleaned_source_ids} if cleaned_source_ids else {}),
    )
    return True


async def _prepare_provider_directory_job_tables(ctx, profile_execution, *, overlay_followup=None) -> None:
    """Keep acquisition setup separate from reads of an already published dataset."""
    from process.provider_directory_generic_source_artifacts import prepare_job_tables

    await prepare_job_tables(monolith_module(), ctx, profile_execution, overlay_followup=overlay_followup)


async def _ensure_provider_directory_additional_indexes(schema: str) -> None:
    """Create missing secondary indexes declared on provider-directory models."""
    existing_index_names = await monolith_override(
        "_provider_directory_existing_index_names", _provider_directory_existing_index_names
    )(schema)
    for model in (*monolith_attr("SOURCE_MODELS"), *monolith_attr("CANONICAL_RESOURCE_MODELS")):
        if model.__table__.info.get("managed_immutable_storage") or not getattr(model, "__runtime_schema_sync__", True):
            continue
        for index in getattr(model, "__my_additional_indexes__", []) or []:
            name = index.get("name") or "_".join(index.get("index_elements", ()))
            if name in existing_index_names:
                continue
            using = f"USING {index.get('using')} " if index.get("using") else ""
            where = f" WHERE {index.get('where')}" if index.get("where") else ""
            elements = monolith_attr("_provider_directory_index_elements_sql")(model, index)
            included_columns = ", ".join(monolith_attr("_q")(column_name) for column_name in index.get("include", ()))
            include = f" INCLUDE ({included_columns})" if included_columns else ""
            unique = "UNIQUE " if index.get("unique") else ""
            await monolith_override("db", db).status(
                f"CREATE {unique}INDEX IF NOT EXISTS {name} "
                f"ON {monolith_attr('_qt')(schema, model.__tablename__)} "
                f"{using}({elements}){include}{where};"
            )
            existing_index_names.add(name)


async def _ensure_provider_directory_tables() -> None:
    """Verify required provider-directory tables, columns, and indexes exist."""
    from process.provider_directory_generic_source_adapters import require_generic_source_layout

    if await require_generic_source_layout(monolith_module()) is not None:
        return
    schema = monolith_attr("_schema")()
    if not await monolith_attr("_is_table_present")(
        schema, monolith_override("ProviderDirectoryAPIEndpoint", ProviderDirectoryAPIEndpoint).__tablename__
    ):
        raise RuntimeError("provider_directory_cms_control_administrator_cut_required")
    for model in (*monolith_attr("SOURCE_MODELS"), *monolith_attr("CANONICAL_RESOURCE_MODELS")):
        if model.__table__.info.get("managed_immutable_storage"):
            if not await monolith_attr("_is_table_present")(schema, model.__tablename__):
                raise RuntimeError("provider_directory_generic_source_administrator_cut_required")
            continue
        if not getattr(model, "__runtime_schema_sync__", True):
            await monolith_override(
                "_ensure_provider_directory_model_columns", _ensure_provider_directory_model_columns
            )(model, schema)
            continue
        if not await monolith_attr("_is_table_present")(schema, model.__tablename__):
            await monolith_override("db", db).create_table(model.__table__, checkfirst=True)
        await monolith_override("_ensure_provider_directory_model_columns", _ensure_provider_directory_model_columns)(
            model, schema
        )
    await monolith_override(
        "_ensure_provider_directory_source_column_types", _ensure_provider_directory_source_column_types
    )(schema)
    await _ensure_provider_directory_additional_indexes(schema)
    await monolith_override(
        "_ensure_provider_directory_import_seen_table", _ensure_provider_directory_import_seen_table
    )(schema)
    if not await monolith_attr("_is_table_present")(
        schema,
        monolith_override("PROVIDER_DIRECTORY_PROOF_SHARD_TABLE", PROVIDER_DIRECTORY_PROOF_SHARD_TABLE),
    ):
        await monolith_override("ensure_dataset_proof_shard_table", ensure_dataset_proof_shard_table)(
            monolith_override("db", db), schema
        )


async def _provider_directory_existing_index_names(schema: str) -> set[str]:
    """Read existing index names without taking relation-level DDL locks."""
    rows = await monolith_override("db", db).all(
        """
        SELECT indexname
          FROM pg_indexes
         WHERE schemaname = :schema_name;
        """,
        schema_name=schema,
    )
    names: set[str] = set()
    for row in rows:
        mapping = row._mapping if hasattr(row, "_mapping") else row
        if not hasattr(mapping, "get"):
            continue
        name = monolith_attr("_clean_text")(mapping.get("indexname"))
        if name:
            names.add(name)
    return names


async def _ensure_provider_directory_source_column_types(schema: str) -> None:
    current_data_type = monolith_attr("_clean_text")(
        await monolith_override("db", db).scalar(
            """
            SELECT data_type
              FROM information_schema.columns
             WHERE table_schema = :schema_name
               AND table_name = 'provider_directory_source'
               AND column_name = 'data_quality_checked';
            """,
            schema_name=schema,
        )
    ).lower()
    if current_data_type != "text":
        raise RuntimeError("provider_directory_cms_control_administrator_cut_required")


async def _ensure_provider_directory_model_columns(model: Any, schema: str) -> None:
    if not getattr(model, "__runtime_schema_sync__", True) and not model.__table__.info.get(
        "managed_immutable_storage"
    ):
        from process.provider_directory_cms_control_custody import require_cms_control_model_layout

        try:
            await require_cms_control_model_layout(monolith_override("db", db), model, schema)
        except ValueError as error:
            raise RuntimeError("provider_directory_cms_control_administrator_cut_required") from error
        return
    column_records = await monolith_override("db", db).all(
        """
        SELECT column_name
          FROM information_schema.columns
         WHERE table_schema = :schema
           AND table_name = :table_name
        """,
        schema=schema,
        table_name=model.__tablename__,
    )
    existing_column_names = {
        monolith_attr("_clean_text")(
            (column_record._mapping if hasattr(column_record, "_mapping") else column_record).get("column_name")
        )
        for column_record in column_records
    }
    table_ref = monolith_attr("_qt")(schema, model.__tablename__)
    dialect = monolith_override("postgresql", postgresql).dialect()
    for column in model.__table__.columns:
        if column.name in existing_column_names:
            continue
        column_ddl = str(monolith_override("CreateColumn", CreateColumn)(column).compile(dialect=dialect)).strip()
        if not column_ddl:
            continue
        await monolith_override("db", db).status(f"ALTER TABLE {table_ref} ADD COLUMN IF NOT EXISTS {column_ddl};")


async def _ensure_provider_directory_import_seen_table(schema: str | None = None) -> None:
    schema = schema or monolith_attr("_schema")()
    if await monolith_attr("_is_table_present")(schema, monolith_attr("PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE")):
        return
    seen_ref = monolith_attr("_qt")(schema, monolith_attr("PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE"))
    await monolith_override("db", db).status(
        f"""
        CREATE UNLOGGED TABLE IF NOT EXISTS {seen_ref} (
            run_id varchar(64) NOT NULL,
            resource_type varchar(64) NOT NULL,
            source_id varchar(64) NOT NULL,
            resource_id varchar(256) NOT NULL,
            seen_at timestamp NOT NULL DEFAULT now(),
            PRIMARY KEY (run_id, resource_type, source_id, resource_id)
        );
        """
    )


async def _ensure_import_seen_stage_table(
    run_id: str | None,
    *,
    schema: str | None = None,
) -> str | None:
    if not run_id:
        return None
    schema = schema or monolith_attr("_schema")()
    stage_table = monolith_attr("_import_seen_stage_table_name")(run_id)
    stage_ref = monolith_attr("_qt")(schema, stage_table)
    await monolith_override("db", db).status(
        f"""
        CREATE UNLOGGED TABLE IF NOT EXISTS {stage_ref} (
            run_id varchar(64) NOT NULL,
            resource_type varchar(64) NOT NULL,
            source_id varchar(64) NOT NULL,
            resource_id varchar(256) NOT NULL,
            seen_at timestamp NOT NULL DEFAULT now()
        );
        """
    )
    await monolith_override("db", db).status(f"TRUNCATE TABLE {stage_ref};")
    return stage_table


async def _drop_import_seen_stage_table(
    stage_table: str | None,
    *,
    schema: str | None = None,
) -> None:
    if not stage_table:
        return
    schema = schema or monolith_attr("_schema")()
    await monolith_override("db", db).status(f"DROP TABLE IF EXISTS {monolith_attr('_qt')(schema, stage_table)};")


async def _prepare_import_seen_stage_lookup(
    stage_table: str,
    *,
    schema: str | None = None,
) -> None:
    schema = schema or monolith_attr("_schema")()
    stage_ref = monolith_attr("_qt")(schema, stage_table)
    index_name = f"{stage_table}_lookup_idx"
    await monolith_override("db", db).status(
        f"""
        CREATE INDEX IF NOT EXISTS {monolith_attr("_q")(index_name)}
            ON {stage_ref} (resource_type, source_id, resource_id);
        """
    )
    await monolith_override("db", db).status(f"ANALYZE {stage_ref};")

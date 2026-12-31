# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory address overlay DDL, index definitions, and source scope queries."""

from __future__ import annotations

import hashlib
import os
import time

from db.models import db
from process import provider_directory_address_overlay_keys as overlay_keys
from process import provider_directory_address_overlay_schema as overlay_schema
from process import provider_directory_profile as profile_artifact
from process.ext import address_alias_sql
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.options import _clean_source_id_list as _clean_source_id_list
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX,
)
from process.importers.provider_directory.publication import (
    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE as PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryPreparedArtifactStage as ProviderDirectoryPreparedArtifactStage,
)
from process.importers.provider_directory.publication import (
    _address_overlay_stage_owner_token as _address_overlay_stage_owner_token,
)

__all__ = (
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CATALOG_SCAN_LIMIT",
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_LIMIT",
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_MIN_AGE_SECONDS",
    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_HISTORY_LIMIT",
    "_address_alias_artifact_generation",
    "_address_alias_generation",
    "_address_overlay_index_name",
    "_address_overlay_scope_sources",
    "_address_overlay_stage_table_name",
    "_create_address_overlay_stage_indexes",
    "_create_provider_directory_address_overlay_indexes",
    "_ensure_provider_directory_address_overlay_table",
    "_record_address_alias_artifact_generation",
    "_rename_address_overlay_stage_indexes",
    "address_overlay_coordinate_columns_sql",
    "address_overlay_formatted_address_columns_sql",
    "address_overlay_member_column_sql",
    "address_overlay_premise_key_column_sql",
    "address_overlay_telehealth_column_sql",
    "provider_directory_address_overlay_table_sql",
)


PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_LIMIT = 16


PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CATALOG_SCAN_LIMIT = 512


PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_HISTORY_LIMIT = 16384


PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_CLEANUP_MIN_AGE_SECONDS = 6 * 60 * 60


async def _address_alias_generation(schema: str) -> int:
    """Return the validated generation used by offline serving artifacts."""
    row = await monolith_override("db", db).first(
        monolith_override("address_alias_sql", address_alias_sql).active_alias_generation_sql(schema=schema)
    )
    if row is None:
        raise RuntimeError("address alias singleton state is missing")
    if (
        int(row.schema_version)
        != monolith_override("address_alias_sql", address_alias_sql).ADDRESS_ALIAS_SCHEMA_VERSION
    ):
        raise RuntimeError(f"unsupported address alias schema version: {row.schema_version}")
    if (
        int(row.active_ruleset_version)
        != monolith_override("address_alias_sql", address_alias_sql).ADDRESS_ALIAS_RULESET_VERSION
    ):
        raise RuntimeError(f"unsupported address alias ruleset: {row.active_ruleset_version}")
    return int(row.generation)


async def _address_alias_artifact_generation(
    schema: str,
    artifact_name: str,
) -> int:
    """Return the alias generation last materialized into one serving artifact."""
    value = await monolith_override("db", db).scalar(
        f"""
        SELECT generation
        FROM {monolith_attr("_qt")(schema, monolith_override("address_alias_sql", address_alias_sql).ADDRESS_ALIAS_ARTIFACT_STATE_TABLE)}
        WHERE artifact_name = :artifact_name;
        """,
        artifact_name=artifact_name,
    )
    if value is None:
        raise RuntimeError(f"address alias artifact receipt is missing: {artifact_name}")
    return int(value)


async def _record_address_alias_artifact_generation(
    stage: ProviderDirectoryPreparedArtifactStage,
) -> None:
    """Advance ordinary publication revision inside its existing atomic cutover."""
    if stage.target_relation in {
        monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
        monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
    }:
        return
    await monolith_override("db", db).status(
        f"""
        INSERT INTO {monolith_attr("_qt")(stage.schema, monolith_override("address_alias_sql", address_alias_sql).ADDRESS_ALIAS_ARTIFACT_STATE_TABLE)} AS prior (
            artifact_name,
            generation,
            updated_at
        )
        VALUES (:artifact_name, :generation, clock_timestamp())
        ON CONFLICT (artifact_name) DO UPDATE
        SET generation = EXCLUDED.generation,
            updated_at = GREATEST(EXCLUDED.updated_at, prior.updated_at + interval '1 microsecond');
        """,
        artifact_name=stage.target_relation,
        generation=(stage.build_fence.alias_generation or 0) if stage.build_fence is not None else 0,
    )


def _address_overlay_stage_table_name(run_id: str | None = None) -> str:
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    owner_run_id = overlay_stage_ops.resolve_overlay_stage_owner_run_id(monolith_module(), run_id)
    if owner_run_id:
        owner_token = monolith_override("_address_overlay_stage_owner_token", _address_overlay_stage_owner_token)(
            owner_run_id
        )
        nonce = (
            monolith_override("os", os)
            .urandom(
                monolith_override(
                    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH",
                    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_NONCE_HEX_LENGTH,
                )
                // 2
            )
            .hex()
        )
        digest = f"{owner_token}{nonce}"
    else:
        raw_identifier = f"full:{monolith_override('os', os).getpid()}:{monolith_override('time', time).time_ns()}:{monolith_override('os', os).urandom(8).hex()}"
        digest = (
            monolith_override("hashlib", hashlib)
            .sha1(raw_identifier.encode("utf-8", errors="ignore"))
            .hexdigest()[
                : monolith_override(
                    "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH",
                    PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_IDENTIFIER_HEX_LENGTH,
                )
            ]
        )
    return f"{monolith_override('PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX', PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX)}_{digest}"


def provider_directory_address_overlay_table_sql(db_schema: str | None = None, table_name: str | None = None) -> str:
    """Create the compact Provider Directory address overlay relation."""
    schema = db_schema if db_schema is not None else monolith_attr("_schema")()
    table_ref = monolith_attr("_qt")(
        schema,
        table_name
        or monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
    )
    return f"""
    CREATE TABLE IF NOT EXISTS {table_ref} (
        source_record_id varchar PRIMARY KEY,
        source_id varchar(64) NOT NULL,
        last_seen_run_id varchar(64),
        resource_type varchar(64) NOT NULL,
        resource_id varchar(256) NOT NULL,
        npi bigint NOT NULL,
        address_key uuid NOT NULL,
        premise_key uuid,
        first_line varchar,
        second_line varchar,
        city_name varchar,
        state_name varchar,
        state_code varchar(2),
        postal_code varchar,
        country_code varchar,
        telephone_number varchar,
        fax_number varchar,
        phone_number varchar(15),
        fax_number_digits varchar(15),
        lat numeric,
        long numeric,
        formatted_address varchar,
        formatted_address_version smallint,
        formatted_address_source varchar(32),
        address_precision varchar(32) NOT NULL DEFAULT 'street',
        source_updated_at timestamp,
        published_at timestamp NOT NULL DEFAULT now(),
        member_record_ids varchar[],
        is_telehealth_only boolean NOT NULL DEFAULT false
    );
    """


def address_overlay_coordinate_columns_sql(db_schema: str | None = None, table_name: str | None = None) -> str:
    """Add optional coordinate columns to older Provider Directory overlay tables."""
    return monolith_override("overlay_schema", overlay_schema).coordinate_columns_sql(
        monolith_attr("_schema")() if db_schema is None else db_schema,
        table_name
        or monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
    )


def address_overlay_formatted_address_columns_sql(db_schema: str | None = None, table_name: str | None = None) -> str:
    """Add archive-backed formatted-address columns to older overlay tables."""
    return monolith_override("overlay_schema", overlay_schema).formatted_address_columns_sql(
        monolith_attr("_schema")() if db_schema is None else db_schema,
        table_name
        or monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
    )


def address_overlay_premise_key_column_sql(db_schema: str | None = None, table_name: str | None = None) -> str:
    """Add the archive-backed premise key to older overlay tables."""
    return monolith_override("overlay_schema", overlay_schema).premise_key_column_sql(
        monolith_attr("_schema")() if db_schema is None else db_schema,
        table_name
        or monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
    )


def address_overlay_member_column_sql(db_schema: str | None = None, table_name: str | None = None) -> str:
    """Add nullable member_record_ids to older Provider Directory overlay tables."""
    return monolith_override("overlay_schema", overlay_schema).member_record_ids_column_sql(
        monolith_attr("_schema")() if db_schema is None else db_schema,
        table_name
        or monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
    )


def address_overlay_telehealth_column_sql(db_schema: str | None = None, table_name: str | None = None) -> str:
    """Add is_telehealth_only to older Provider Directory overlay tables."""
    return monolith_override("overlay_schema", overlay_schema).telehealth_only_column_sql(
        monolith_attr("_schema")() if db_schema is None else db_schema,
        table_name
        or monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
    )


async def _ensure_provider_directory_address_overlay_table(schema: str) -> None:
    await monolith_override("overlay_schema", overlay_schema).ensure_address_overlay_table(monolith_module(), schema)


def _address_overlay_index_name(table_name: str, suffix: str) -> str:
    return monolith_attr("_bounded_identifier")(f"{table_name}_{suffix}")


async def _create_provider_directory_address_overlay_indexes(
    schema: str,
    table_name: str,
    *,
    include_premise_index: bool = False,
    include_scope_index: bool = False,
    parallel: bool = False,
) -> None:
    from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast

    await overlay_alias_fast.create_overlay_indexes(
        monolith_module(),
        schema,
        table_name,
        include_premise_index=include_premise_index,
        include_scope_index=include_scope_index,
        parallel=parallel,
    )


async def _create_address_overlay_stage_indexes(schema: str, stage_table: str) -> None:
    await monolith_override("overlay_keys", overlay_keys).report_step("building indexes")
    await monolith_override(
        "_create_provider_directory_address_overlay_indexes", _create_provider_directory_address_overlay_indexes
    )(
        schema,
        stage_table,
        include_premise_index=True,
        include_scope_index=True,
        parallel=True,
    )


async def _rename_address_overlay_stage_indexes(schema: str, stage_table: str) -> None:
    from process.provider_directory_address_overlay_verify import rename_overlay_indexes

    await rename_overlay_indexes(
        monolith_module(),
        schema,
        stage_table,
        monolith_override("PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
    )


async def _address_overlay_scope_sources(
    schema: str,
    *,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...] | None,
) -> list[str]:
    cleaned = monolith_override("_clean_source_id_list", _clean_source_id_list)(source_ids)
    if cleaned or not run_id:
        return cleaned
    rows = await monolith_override("db", db).all(
        f"""
        SELECT DISTINCT source_id
          FROM (
                SELECT source_id FROM {monolith_attr("_qt")(schema, "provider_directory_organization")} WHERE last_seen_run_id = :run_id
                UNION
                SELECT source_id FROM {monolith_attr("_qt")(schema, "provider_directory_practitioner")} WHERE last_seen_run_id = :run_id
                UNION
                SELECT source_id FROM {monolith_attr("_qt")(schema, "provider_directory_practitioner_role")} WHERE last_seen_run_id = :run_id
                UNION
                SELECT source_id FROM {monolith_attr("_qt")(schema, "provider_directory_organization_affiliation")} WHERE last_seen_run_id = :run_id
          ) AS scoped
         WHERE source_id IS NOT NULL
         ORDER BY source_id;
        """,
        run_id=run_id,
    )
    return monolith_override("_clean_source_id_list", _clean_source_id_list)([row[0] for row in rows])

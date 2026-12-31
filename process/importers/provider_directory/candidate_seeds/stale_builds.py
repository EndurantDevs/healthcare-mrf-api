# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory stale profile build reaping and bucket index helpers."""

from __future__ import annotations

from typing import Any

from db.models import ProviderDirectoryOrganizationAffiliation, ProviderDirectoryPractitionerRole, db
from process import provider_directory_profile as profile_artifact
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.projection import _assert_provider_directory_profile_bucket_index
from process.importers.provider_directory.publication import _coerce_rowcount

__all__ = (
    "_PROFILE_BUCKET_INDEX_IDENTITY_SQL",
    "_prepare_provider_directory_profile_bucket_index",
    "_provider_directory_profile_bucket_expression",
    "_provider_directory_profile_bucket_index_sql",
    "_provider_directory_profile_bucket_relations",
    "_provider_directory_profile_temp_bytes",
    "_reap_stale_provider_directory_profile_builds",
)


def _checkpoint_stage_tables(checkpoint_map: dict[str, Any]) -> tuple[str, str, str | None, list[str]]:
    evidence_stage, profile_stage, affected_npi_stage = monolith_attr("_validated_profile_checkpoint_stage_names")(
        checkpoint_map
    )
    stage_tables = [profile_stage, evidence_stage]
    if affected_npi_stage is not None:
        stage_tables.append(affected_npi_stage)
    return evidence_stage, profile_stage, affected_npi_stage, stage_tables


async def _assert_disposed_builds_during_admission(
    schema: str,
    current_build_id: str,
    checkpoint_rows: list[Any],
) -> None:
    from process.provider_directory_profile_failed_cleanup import validate_disposed_checkpoint

    row_mapper = monolith_attr("_pagination_checkpoint_row_mapping")
    clean_text = monolith_attr("_clean_text")
    stage_identity = monolith_attr("_provider_directory_profile_stage_relation_identity")
    for checkpoint_summary in checkpoint_rows:
        checkpoint_map = row_mapper(checkpoint_summary)
        stale_build_id = clean_text(checkpoint_map.get("build_id"))
        if not stale_build_id or stale_build_id == current_build_id:
            continue
        has_cleanup_marker = "[provider_directory_failed_profile_cleanup_v1" in (
            clean_text(checkpoint_map.get("last_error")) or ""
        )
        if not has_cleanup_marker:
            raise RuntimeError("provider_directory_profile_stale_build_present_during_capacity_admission")
        await validate_disposed_checkpoint(monolith_module(), schema, checkpoint_map)
        _, _, _, stage_tables = _checkpoint_stage_tables(checkpoint_map)
        present_stages = [await stage_identity(schema, stage_table) for stage_table in stage_tables]
        if any(present_stages):
            raise RuntimeError("provider_directory_profile_disposed_checkpoint_stage_present")


async def _reap_one_stale_profile_build(schema: str, checkpoint_ref: str, stale_build_id: str) -> int:
    database = monolith_override("db", db)
    stage_identity = monolith_attr("_provider_directory_profile_stage_relation_identity")
    unscoped_qt = monolith_attr("_unscoped_qt")
    async with database.transaction():
        checkpoint_row = await database.first(
            f"SELECT * FROM {checkpoint_ref} WHERE build_id = :build_id FOR UPDATE;",
            build_id=stale_build_id,
        )
        if checkpoint_row is None:
            return 0
        checkpoint_map = monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row)
        evidence_stage, profile_stage, affected_npi_stage, stage_tables = _checkpoint_stage_tables(checkpoint_map)
        has_cleanup_marker = "[provider_directory_failed_profile_cleanup_v1" in (
            monolith_attr("_clean_text")(checkpoint_map.get("last_error")) or ""
        )
        if has_cleanup_marker:
            if not any([await stage_identity(schema, stage_table) for stage_table in stage_tables]):
                return 0
            raise RuntimeError("provider_directory_profile_disposed_checkpoint_stage_present")
        await monolith_attr("_assert_profile_capacity_build_unconsumed")(stale_build_id)
        locked_stages: list[str] = []
        for stage_table in stage_tables:
            identity = await stage_identity(schema, stage_table)
            if identity is None:
                continue
            if identity[1:] != ("r", "p"):
                raise RuntimeError("provider_directory_profile_stale_stage_shape_invalid")
            await database.status(f"LOCK TABLE {unscoped_qt(schema, stage_table)} IN ACCESS EXCLUSIVE MODE;")
            await monolith_attr("_provider_directory_profile_stage_layout")(schema, stage_table, lock_relation=False)
            locked_stages.append(stage_table)
        for stage_table in locked_stages:
            await database.status(f"DROP TABLE {unscoped_qt(schema, stage_table)} RESTRICT;")
        deleted_count = await database.status(
            f"DELETE FROM {checkpoint_ref} "
            "WHERE build_id = :build_id AND evidence_stage = :evidence_stage AND profile_stage = :profile_stage "
            "AND affected_npi_stage IS NOT DISTINCT FROM :affected_npi_stage "
            "AND resume_lineage_hash = :resume_lineage_hash AND owner_run_id IS NOT DISTINCT FROM :owner_run_id;",
            build_id=stale_build_id,
            evidence_stage=evidence_stage,
            profile_stage=profile_stage,
            affected_npi_stage=affected_npi_stage,
            resume_lineage_hash=checkpoint_map["resume_lineage_hash"],
            owner_run_id=checkpoint_map.get("owner_run_id"),
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(deleted_count) != 1:
            raise RuntimeError("provider_directory_profile_stale_checkpoint_delete_lost")
        return 1


async def _reap_stale_provider_directory_profile_builds(
    schema: str,
    *,
    current_build_id: str,
) -> int:
    """Remove exact logged stages for superseded Profile build lineages."""
    checkpoint_ref = monolith_attr("_provider_directory_profile_checkpoint_ref")(schema)
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    checkpoint_rows = await monolith_override("db", db).all(
        f"SELECT * FROM {checkpoint_ref} WHERE build_id <> :current_build_id ORDER BY created_at, build_id;",
        current_build_id=current_build_id,
    )
    if capacity_admission is not None:
        await _assert_disposed_builds_during_admission(schema, current_build_id, checkpoint_rows)
        return 0
    reaped_count = 0
    row_mapper = monolith_attr("_pagination_checkpoint_row_mapping")
    clean_text = monolith_attr("_clean_text")
    for checkpoint_summary in checkpoint_rows:
        stale_build_id = clean_text(row_mapper(checkpoint_summary).get("build_id"))
        if not stale_build_id or stale_build_id == current_build_id:
            continue
        reaped_count += await _reap_one_stale_profile_build(schema, checkpoint_ref, stale_build_id)
    return reaped_count


def _provider_directory_profile_bucket_relations(
    fact_type: str | None,
) -> tuple[str, ...]:
    role_relation = monolith_override(
        "ProviderDirectoryPractitionerRole", ProviderDirectoryPractitionerRole
    ).__tablename__
    affiliation_relation = monolith_override(
        "ProviderDirectoryOrganizationAffiliation", ProviderDirectoryOrganizationAffiliation
    ).__tablename__
    if fact_type == "affiliation":
        return (role_relation,)
    if fact_type == "organization":
        return (role_relation, affiliation_relation)
    if fact_type == "plan_membership":
        return (affiliation_relation,)
    return ()


def _provider_directory_profile_bucket_expression() -> str:
    return (
        "MOD(hashtextextended("
        f"{monolith_attr('_q')('resource_id')}, 0) & 9223372036854775807, "
        f"{monolith_override('profile_artifact', profile_artifact).PROFILE_AFFILIATION_ROLE_BUCKETS})"
    )


def _provider_directory_profile_bucket_index_sql(
    schema: str,
    scope_table: str,
) -> tuple[str, str]:
    index_name = monolith_override("profile_artifact", profile_artifact).profile_index_name(
        scope_table,
        "profile_bucket_idx",
    )
    return (
        index_name,
        f"CREATE INDEX {monolith_attr('_q')(index_name)} "
        f"ON {monolith_attr('_unscoped_qt')(schema, scope_table)} "
        f"({monolith_attr('_q')('source_id')}, "
        f"({monolith_override('_provider_directory_profile_bucket_expression', _provider_directory_profile_bucket_expression)()}));",
    )


async def _provider_directory_profile_temp_bytes() -> int | None:
    try:
        raw_value = await monolith_override("db", db).scalar(
            "SELECT temp_bytes::bigint FROM pg_stat_database WHERE datname = current_database();"
        )
        return int(raw_value) if raw_value is not None else None
    except Exception:
        monolith_logger().debug(
            "Provider Directory Profile temp-byte stats unavailable",
            exc_info=True,
        )
        return None


async def _prepare_provider_directory_profile_bucket_index(
    schema: str,
    relation_name: str,
) -> dict[str, Any] | None:
    """Verify the bucket index built on the empty artifact layout."""

    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None:
        async with monolith_attr("_provider_directory_profile_capacity_transaction")():
            return await monolith_override(
                "_assert_provider_directory_profile_bucket_index", _assert_provider_directory_profile_bucket_index
            )(
                schema,
                relation_name,
                lock_relation=True,
            )
    return await monolith_override(
        "_assert_provider_directory_profile_bucket_index", _assert_provider_directory_profile_bucket_index
    )(
        schema,
        relation_name,
        lock_relation=False,
    )


_PROFILE_BUCKET_INDEX_IDENTITY_SQL = """
        SELECT table_relation.oid::bigint AS table_oid,
               table_relation.relkind::text AS table_kind,
               table_relation.relpersistence::text
                   AS table_persistence,
               index_relation.oid::bigint AS index_oid,
               index_am.amname::text AS index_am,
               index_row.indnatts,
               index_row.indnkeyatts,
               index_row.indisunique,
               index_row.indnullsnotdistinct,
               index_row.indisprimary,
               index_row.indisexclusion,
               index_row.indimmediate,
               index_row.indisclustered,
               index_row.indisvalid,
               index_row.indcheckxmin,
               index_row.indisready,
               index_row.indislive,
               index_row.indisreplident,
               pg_get_indexdef(
                   index_row.indexrelid,
                   1,
                   true
               ) AS first_key,
               pg_get_indexdef(
                   index_row.indexrelid,
                   2,
                   true
               ) AS second_key,
               COALESCE(
                   pg_get_expr(
                       index_row.indpred,
                       index_row.indrelid,
                       true
                   ),
                   ''
               ) AS index_predicate,
               pg_relation_size(index_relation.oid)::bigint
                   AS index_bytes
          FROM pg_class AS table_relation
          JOIN pg_namespace AS table_namespace
            ON table_namespace.oid = table_relation.relnamespace
          JOIN pg_index AS index_row
            ON index_row.indrelid = table_relation.oid
          JOIN pg_class AS index_relation
            ON index_relation.oid = index_row.indexrelid
          JOIN pg_am AS index_am ON index_am.oid = index_relation.relam
         WHERE table_namespace.nspname = :schema_name
           AND table_relation.relname = :table_name
           AND index_relation.relname = :index_name;
        """

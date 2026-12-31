# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stage index profile, naming, DDL flag, and support-class helpers."""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any

from db.models import (
    EntityAddressMedicationBridge,
    EntityAddressProcedureBridge,
    EntityAddressUnified,
)
from db.models import entity_address_unified as address_model
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_publish_validation as publish_guard
from process.addresses.compat import unified_logger, unified_override
from process.addresses.constants import (
    DEFAULT_AGGREGATE_SOURCE_RECORD_IDS,
    DEFAULT_DEFER_PUBLISH_VALIDATION,
    DEFAULT_FINAL_SUMMARY_COUNTS,
    DEFAULT_KEEP_RAW_STAGE,
    DEFAULT_POST_PUBLISH_INDEX_CONCURRENTLY,
    DEFAULT_POST_PUBLISH_INDEX_PROFILE,
    DEFAULT_RAW_GROUP_INDEX_PROFILE,
    DEFAULT_REQUIRE_INLINE_SOURCE_EVIDENCE,
    DEFAULT_STAGE_INDEX_PROFILE,
    DEFAULT_SUPPORT_CODE_LOCATION_INDEXES,
    POST_PUBLISH_INDEX_PROFILES,
    RAW_GROUP_INDEX_PROFILES,
    STAGE_INDEX_PROFILES,
    SUPPORT_TABLE_MODELS,
)
from process.addresses.normalization.sql_exprs import aggregate_shard_expr, dedupe_key_expr
from process.addresses.runtime import (
    archived_identifier,
    is_env_enabled,
    is_task_flag_enabled,
    is_truthy,
)
from process.ext.utils import make_class

__all__ = (
    "compact_stage_table_name",
    "disable_autovacuum_sql",
    "entity_address_unified_columns",
    "evidence_stage_table_name",
    "is_main_index_enabled",
    "is_stage_index_enabled",
    "is_support_code_location_index",
    "post_publish_index_profile",
    "raw_aggregate_group_index_sql",
    "raw_group_index_profile",
    "raw_stage_table_name",
    "replacement_stage_table_name",
    "set_logged_table_sql",
    "set_unlogged_table_sql",
    "should_aggregate_source_record_ids",
    "should_build_post_publish_concurrently",
    "should_compute_final_summary_counts",
    "should_defer_publish_validation",
    "should_keep_raw_stage",
    "should_require_inline_evidence",
    "source_record_ids_select_sql",
    "stage_index_name",
    "stage_index_profile",
    "support_stage_classes",
)


def stage_index_name(stage_table: str, index_name: str) -> str:
    """Return a PostgreSQL-safe stage index name."""
    return archived_identifier(f"{stage_table}_idx", f"_{index_name}")


def disable_autovacuum_sql(db_schema: str, table_name: str) -> str:
    """Build SQL disabling autovacuum on a transient stage table."""
    return f"""
    ALTER TABLE {db_schema}.{table_name}
      SET (autovacuum_enabled = false, toast.autovacuum_enabled = false);
    """


def set_unlogged_table_sql(db_schema: str, table_name: str) -> str:
    """Build SQL switching a table to UNLOGGED persistence."""
    return f"ALTER TABLE {db_schema}.{table_name} SET UNLOGGED;"


def set_logged_table_sql(db_schema: str, table_name: str) -> str:
    """Build SQL switching a table to LOGGED persistence."""
    return f"ALTER TABLE {db_schema}.{table_name} SET LOGGED;"


def is_support_code_location_index(stage_cls: Any, index: Mapping[str, Any]) -> bool:
    """Return whether an index spec is the optional procedure/medication code_location index."""
    index_name = index.get("name", "_".join(index.get("index_elements") or ()))
    if index_name != "code_location":
        return False
    table_name = getattr(stage_cls, "__tablename__", "") or ""
    main_table = getattr(stage_cls, "__main_table__", "") or ""
    code_bridge_tables = {
        EntityAddressProcedureBridge.__main_table__,
        EntityAddressMedicationBridge.__main_table__,
    }
    if main_table in code_bridge_tables:
        return True
    return any(table_name.startswith(f"{bridge_table}_") for bridge_table in code_bridge_tables)


def stage_index_profile() -> str:
    """Resolve the active pre-cutover stage index profile."""
    cand_prep = unified_override("candidate_preparation", candidate_preparation)
    if cand_prep.current() is not None:
        return "all"
    raw = (
        (os.getenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_PROFILE") or DEFAULT_STAGE_INDEX_PROFILE).strip().lower()
    )
    if raw in STAGE_INDEX_PROFILES:
        return raw
    unified_logger().warning(
        "Unsupported HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_PROFILE=%r; using %s",
        raw,
        DEFAULT_STAGE_INDEX_PROFILE,
    )
    return DEFAULT_STAGE_INDEX_PROFILE


def post_publish_index_profile() -> str:
    """Resolve the configured post-publish index warmup profile."""
    raw = (
        (os.getenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE") or DEFAULT_POST_PUBLISH_INDEX_PROFILE)
        .strip()
        .lower()
    )
    if raw in POST_PUBLISH_INDEX_PROFILES:
        return raw
    unified_logger().warning(
        "Unsupported HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE=%r; using %s",
        raw,
        DEFAULT_POST_PUBLISH_INDEX_PROFILE,
    )
    return DEFAULT_POST_PUBLISH_INDEX_PROFILE


def should_build_post_publish_concurrently() -> bool:
    """Return whether post-publish index warmup uses CREATE INDEX CONCURRENTLY."""
    env_enabled = unified_override("_is_env_enabled", is_env_enabled)
    default_concurrently = unified_override(
        "DEFAULT_POST_PUBLISH_INDEX_CONCURRENTLY", DEFAULT_POST_PUBLISH_INDEX_CONCURRENTLY
    )
    return env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_CONCURRENTLY", default_concurrently)


def should_defer_publish_validation() -> bool:
    """Return whether serving-only refresh defers publish validation after swap."""
    env_enabled = unified_override("_is_env_enabled", is_env_enabled)
    default_defer = unified_override("DEFAULT_DEFER_PUBLISH_VALIDATION", DEFAULT_DEFER_PUBLISH_VALIDATION)
    return env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_DEFER_PUBLISH_VALIDATION", default_defer)


def should_aggregate_source_record_ids() -> bool:
    """Return whether materialization aggregates all source_record_ids or FHIR-only IDs."""
    env_enabled = unified_override("_is_env_enabled", is_env_enabled)
    default_aggregate = unified_override("DEFAULT_AGGREGATE_SOURCE_RECORD_IDS", DEFAULT_AGGREGATE_SOURCE_RECORD_IDS)
    return env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_SOURCE_RECORD_IDS", default_aggregate)


def source_record_ids_select_sql() -> str:
    """Return the SQL projection aggregating source_record_ids during materialization."""
    should_agg = unified_override("_should_aggregate_source_record_ids", should_aggregate_source_record_ids)
    if should_agg():
        return (
            "ARRAY_REMOVE(ARRAY_AGG(DISTINCT source_record_id ORDER BY source_record_id), NULL)"
            "::varchar[] AS source_record_ids"
        )
    return (
        "COALESCE(ARRAY_REMOVE("
        "ARRAY_AGG(DISTINCT source_record_id ORDER BY source_record_id) "
        "FILTER (WHERE source_record_id LIKE 'provider_directory_fhir:%'), "
        "NULL), ARRAY[]::varchar[])::varchar[] AS source_record_ids"
    )


def should_require_inline_evidence() -> bool:
    """Return whether inline source evidence is required rather than optional."""
    env_enabled = unified_override("_is_env_enabled", is_env_enabled)
    default_require = unified_override("DEFAULT_REQUIRE_INLINE_SOURCE_EVIDENCE", DEFAULT_REQUIRE_INLINE_SOURCE_EVIDENCE)
    return env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_INLINE_SOURCE_EVIDENCE", default_require)


def should_compute_final_summary_counts() -> bool:
    """Return whether final summary count queries run after materialization."""
    env_enabled = unified_override("_is_env_enabled", is_env_enabled)
    default_summary = unified_override("DEFAULT_FINAL_SUMMARY_COUNTS", DEFAULT_FINAL_SUMMARY_COUNTS)
    return env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_FINAL_SUMMARY_COUNTS", default_summary)


def should_keep_raw_stage(
    task: Mapping[str, Any] | None = None,
    context: Mapping[str, Any] | None = None,
) -> bool:
    """Return whether the raw staging table should be retained after aggregation."""
    if task and task.get("keep_raw_stage") not in (None, ""):
        return is_truthy(task.get("keep_raw_stage"))
    flag_enabled = unified_override("_is_task_flag_enabled", is_task_flag_enabled)
    default_keep = unified_override("DEFAULT_KEEP_RAW_STAGE", DEFAULT_KEEP_RAW_STAGE)
    return flag_enabled(context, "keep_raw_stage", default_keep)


def raw_group_index_profile() -> str:
    """Resolve the raw stage aggregation index profile (group or shard)."""
    raw = (
        (os.getenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_RAW_GROUP_INDEX_PROFILE") or DEFAULT_RAW_GROUP_INDEX_PROFILE)
        .strip()
        .lower()
    )
    if raw in RAW_GROUP_INDEX_PROFILES:
        return raw
    unified_logger().warning(
        "Unsupported HLTHPRT_ENTITY_ADDRESS_UNIFIED_RAW_GROUP_INDEX_PROFILE=%r; using %s",
        raw,
        DEFAULT_RAW_GROUP_INDEX_PROFILE,
    )
    return DEFAULT_RAW_GROUP_INDEX_PROFILE


def is_main_index_enabled(index_name: str, profile: str) -> bool:
    """Return whether a named main-table index is active under the given profile."""
    if profile == "all":
        return True
    if profile == "none":
        return False
    if profile == "serving":
        return index_name in address_model.ENTITY_ADDRESS_UNIFIED_SERVING_STAGE_INDEXES
    return True


def is_stage_index_enabled(stage_cls: Any, index: Mapping[str, Any]) -> bool:
    """Return whether a stage index specification should be built pre-cutover."""
    if is_support_code_location_index(stage_cls, index):
        return bool(
            unified_override(
                "DEFAULT_SUPPORT_CODE_LOCATION_INDEXES",
                DEFAULT_SUPPORT_CODE_LOCATION_INDEXES,
            )
        )
    if getattr(stage_cls, "__main_table__", "") != EntityAddressUnified.__main_table__:
        return True
    index_name = index.get("name", "_".join(index.get("index_elements") or ()))
    profile_fn = unified_override("_stage_index_profile", stage_index_profile)
    return is_main_index_enabled(index_name, profile_fn())


def support_stage_classes(import_date: str, db_schema: str | None = None) -> dict[type, type]:
    """Return dynamically scoped stage model classes for all six support tables."""
    make_cls = unified_override("make_class", make_class)
    support_models = unified_override("SUPPORT_TABLE_MODELS", SUPPORT_TABLE_MODELS)
    return {model: publish_guard.stage_model_class(make_cls, model, import_date, db_schema) for model in support_models}


def compact_stage_table_name(stage_table: str) -> str:
    """Return the transient compacted stage table identifier."""
    return archived_identifier(stage_table, "_compact")


def raw_stage_table_name(stage_table: str) -> str:
    """Return the raw ingestion stage table identifier."""
    return f"{stage_table}_raw"


def evidence_stage_table_name(stage_table: str) -> str:
    """Return the transient multi-source evidence table identifier."""
    return archived_identifier(stage_table, "_evidence")


def replacement_stage_table_name(stage_table: str) -> str:
    """Return the Provider Directory replacement stage table identifier."""
    return archived_identifier(stage_table, "_pd_replacement")


def entity_address_unified_columns() -> list[str]:
    """Return ordered SQLAlchemy column names for EntityAddressUnified."""
    return [column.name for column in EntityAddressUnified.__table__.columns]


def raw_aggregate_group_index_sql(
    db_schema: str,
    raw_table: str,
    *,
    aggregate_shards: int,
    is_address_canon_available: bool = True,
    inline_source_evidence: bool = False,
) -> str:
    """Build SQL indexing the raw stage for sharded or single-pass aggregation."""
    dedupe_key_sql = dedupe_key_expr(is_address_canon_available)
    if aggregate_shards > 1:
        profile_fn = unified_override("_raw_group_index_profile", raw_group_index_profile)
        profile = profile_fn()
        shard_expr = (
            "evidence_shard" if inline_source_evidence else aggregate_shard_expr(dedupe_key_sql, aggregate_shards)
        )
        index_name = (
            stage_index_name(raw_table, "evidence_shard_group")
            if inline_source_evidence
            else stage_index_name(raw_table, "aggregate_shard_group")
        )
        if inline_source_evidence and profile == "shard":
            return f"""
            CREATE INDEX IF NOT EXISTS {stage_index_name(raw_table, "evidence_shard")}
            ON {db_schema}.{raw_table} (evidence_shard);
            """
        return f"""
        CREATE INDEX {index_name}
        ON {db_schema}.{raw_table}
        (({shard_expr}), entity_type, entity_id, type, {dedupe_key_sql});
        """
    return f"""
    CREATE INDEX {stage_index_name(raw_table, "group_key")}
    ON {db_schema}.{raw_table} (entity_type, entity_id, type, {dedupe_key_sql});
    """

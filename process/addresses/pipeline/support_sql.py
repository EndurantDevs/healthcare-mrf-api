# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Support-stage evidence, bridge, patch, and facility-candidate SQL builders."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from db.models import (
    EntityAddressEvidence,
    EntityAddressMedicationBridge,
    EntityAddressNetworkBridge,
    EntityAddressPlanBridge,
    EntityAddressProcedureBridge,
    EntityAddressUnified,
)
from process import addresses as address_sql
from process import entity_address_candidate_preparation as candidate_preparation
from process.addresses.compat import unified_override
from process.addresses.constants import DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_LIMIT
from process.addresses.pipeline.provider_directory_partial import evidence_group_match_sql
from process.addresses.runtime import (
    hospital_facility_taxonomy_codes_sql,
    location_key_shard_filter_sql,
    sql_literal,
)

EVIDENCE_FROM_RAW_SQL = """
    INSERT INTO {db_schema}.{evidence_stage_table} (
        evidence_id,
        location_key,
        address_key,
        premise_key,
        archive_identity_version,
        entity_type,
        entity_id,
        npi,
        tin,
        source_id,
        source_record_key,
        source_run_id,
        source_snapshot_id,
        node_id,
        plan_id,
        network_id,
        ptg_plan_id,
        ptg_source_key,
        ptg_snapshot_id,
        market_type,
        address_role_id,
        location_confidence_id,
        address_precision,
        observed_at,
        last_seen_at,
        retired_at
    )
    SELECT
        ROW_NUMBER() OVER ()::bigint AS evidence_id,
        location_key,
        address_key,
        premise_key,
        archive_identity_version,
        entity_type,
        entity_id,
        npi,
        NULL::varchar AS tin,
        source_id,
        source_record_id AS source_record_key,
        {source_run_literal}::varchar AS source_run_id,
        CASE WHEN address_source = 'ptg' THEN NULLIF(split_part(source_record_id, ':', 3), '') ELSE NULL END::varchar
            AS source_snapshot_id,
        {node_literal}::varchar AS node_id,
        NULL::varchar AS plan_id,
        NULL::varchar AS network_id,
        CASE WHEN CARDINALITY(ptg_plan_array) = 1 THEN ptg_plan_array[1] ELSE NULL END::varchar AS ptg_plan_id,
        CASE WHEN address_source = 'ptg' THEN NULLIF(split_part(source_record_id, ':', 2), '') ELSE NULL END::varchar
            AS ptg_source_key,
        CASE WHEN address_source = 'ptg' THEN NULLIF(split_part(source_record_id, ':', 3), '') ELSE NULL END::varchar
            AS ptg_snapshot_id,
        NULL::varchar AS market_type,
        address_role_id,
        location_confidence_id,
        address_precision,
        {observed_at} AS observed_at,
        {observed_at} AS last_seen_at,
        NULL::timestamptz AS retired_at
      FROM {db_schema}.{raw_table}
     WHERE location_key IS NOT NULL;
"""

EVIDENCE_FROM_STAGE_SQL = """
    INSERT INTO {db_schema}.{evidence_stage_table} (
        evidence_id,
        location_key,
        address_key,
        premise_key,
        archive_identity_version,
        entity_type,
        entity_id,
        npi,
        tin,
        source_id,
        source_record_key,
        source_run_id,
        source_snapshot_id,
        node_id,
        plan_id,
        network_id,
        ptg_plan_id,
        ptg_source_key,
        ptg_snapshot_id,
        market_type,
        address_role_id,
        location_confidence_id,
        address_precision,
        observed_at,
        last_seen_at,
        retired_at
    )
    SELECT
        ROW_NUMBER() OVER ()::bigint AS evidence_id,
        t.location_key,
        t.address_key,
        t.premise_key,
        t.archive_identity_version,
        t.entity_type,
        t.entity_id,
        t.npi,
        NULL::varchar AS tin,
        0::smallint AS source_id,
        t.location_key AS source_record_key,
        {source_run_literal}::varchar AS source_run_id,
        NULL::varchar AS source_snapshot_id,
        {node_literal}::varchar AS node_id,
        NULL::varchar AS plan_id,
        NULL::varchar AS network_id,
        CASE WHEN CARDINALITY(t.ptg_plan_array) = 1 THEN t.ptg_plan_array[1] ELSE NULL END::varchar AS ptg_plan_id,
        CASE WHEN CARDINALITY(t.ptg_source_array) = 1 THEN t.ptg_source_array[1] ELSE NULL END::varchar AS ptg_source_key,
        NULL::varchar AS ptg_snapshot_id,
        NULL::varchar AS market_type,
        NULL::smallint AS address_role_id,
        t.location_confidence_id,
        t.address_precision,
        {observed_at} AS observed_at,
        {last_seen_at} AS last_seen_at,
        NULL::timestamptz AS retired_at
      FROM {db_schema}.{stage_table} AS t
     WHERE t.location_key IS NOT NULL
       {affected_filter};
"""


def truncate_support_stage_sql(db_schema: str, stage_tables: dict[Any, str]) -> str:
    table_names = ", ".join(f"{db_schema}.{table}" for table in stage_tables.values())
    return f"TRUNCATE TABLE {table_names};"


def affected_stage_row_filter_sql(db_schema: str, affected_group_table: str | None, row_alias: str = "t") -> str:
    if not affected_group_table:
        return ""
    return f"""
       AND EXISTS (
            SELECT 1
              FROM {db_schema}.{affected_group_table} AS affected
             WHERE {evidence_group_match_sql("affected", row_alias)}
       )
    """


def copy_unaffected_bridge_rows_sql(
    db_schema: str,
    live_bridge_table: str,
    stage_bridge_table: str,
    columns: Iterable[str],
    affected_group_table: str,
) -> str:
    """Build SQL copying unaffected live bridge rows into a support stage table."""
    column_list = ", ".join(columns)
    selected_columns = ", ".join(f"b.{column}" for column in columns)
    return f"""
    INSERT INTO {db_schema}.{stage_bridge_table} ({column_list})
    SELECT {selected_columns}
      FROM {db_schema}.{live_bridge_table} AS b
      JOIN {db_schema}.{EntityAddressUnified.__main_table__} AS live
        ON live.location_key = b.location_key
     WHERE NOT EXISTS (
           SELECT 1
             FROM {db_schema}.{affected_group_table} AS affected
            WHERE {evidence_group_match_sql("affected", "live")}
     );
    """


def support_patch_models(*, build_network_bridge: bool) -> list[Any]:
    models: list[Any] = [
        EntityAddressEvidence,
        EntityAddressPlanBridge,
        EntityAddressProcedureBridge,
        EntityAddressMedicationBridge,
    ]
    if build_network_bridge:
        models.insert(2, EntityAddressNetworkBridge)
    return models


def model_column_names(model: Any) -> list[str]:
    return [column.name for column in model.__table__.columns]


def delete_affected_group_support_sql(
    db_schema: str,
    live_support_table: str,
    old_entity_table: str,
    affected_group_table: str,
    *,
    replacement_stage_table: str | None = None,
) -> str:
    """Build SQL deleting support rows linked to affected live groups or replacements."""
    replacement_filter = ""
    if replacement_stage_table:
        replacement_filter = f"""
        OR EXISTS (
            SELECT 1
              FROM {db_schema}.{replacement_stage_table} AS replacement
             WHERE replacement.location_key = support.location_key
        )"""
    return f"""
    DELETE FROM {db_schema}.{live_support_table} AS support
     WHERE EXISTS (
            SELECT 1
              FROM {db_schema}.{old_entity_table} AS live
             WHERE live.location_key = support.location_key
               AND EXISTS (
                    SELECT 1
                      FROM {db_schema}.{affected_group_table} AS affected
                     WHERE {evidence_group_match_sql("affected", "live")}
               )
       )
       {replacement_filter};
    """


def insert_stage_support_into_live_sql(
    db_schema: str,
    model: Any,
    live_support_table: str,
    stage_support_table: str,
) -> str:
    """Build SQL inserting staged support rows into the live support table."""
    columns = model_column_names(model)
    column_list = ", ".join(columns)
    if model is EntityAddressEvidence:
        select_list = ", ".join(
            (
                "((SELECT COALESCE(MAX(evidence_id), 0) FROM "
                f"{db_schema}.{live_support_table}) + ROW_NUMBER() OVER ())::bigint AS evidence_id"
            )
            if column == "evidence_id"
            else f"stage.{column}"
            for column in columns
        )
    else:
        select_list = ", ".join(f"stage.{column}" for column in columns)
    return f"""
    INSERT INTO {db_schema}.{live_support_table} ({column_list})
    SELECT {select_list}
      FROM {db_schema}.{stage_support_table} AS stage;
    """


def partial_support_patch_sql(
    db_schema: str,
    stage_classes: dict[Any, Any],
    *,
    old_entity_table: str,
    affected_group_table: str,
    build_network_bridge: bool,
    replacement_stage_table: str | None = None,
) -> list[tuple[str, str]]:
    """Build labeled delete/insert statements patching live support tables."""
    statements: list[tuple[str, str]] = []
    for model in support_patch_models(build_network_bridge=build_network_bridge):
        stage_cls = stage_classes[model]
        label = model.__main_table__.replace("entity_address_", "")
        statements.append(
            (
                f"delete affected {label}",
                delete_affected_group_support_sql(
                    db_schema,
                    model.__main_table__,
                    old_entity_table,
                    affected_group_table,
                    replacement_stage_table=replacement_stage_table,
                ),
            )
        )
        statements.append(
            (
                f"insert affected {label}",
                insert_stage_support_into_live_sql(
                    db_schema,
                    model,
                    model.__main_table__,
                    stage_cls.__tablename__,
                ),
            )
        )
    return statements


def evidence_from_raw_sql(
    db_schema: str,
    evidence_stage_table: str,
    raw_table: str,
    *,
    source_run_id: str,
    node_id: str | None,
) -> str:
    """Build provenance-evidence SQL from normalized raw locations."""
    sql_literal_fn = unified_override("_sql_literal", sql_literal)
    return EVIDENCE_FROM_RAW_SQL.format(
        db_schema=db_schema,
        evidence_stage_table=evidence_stage_table,
        raw_table=raw_table,
        source_run_literal=sql_literal_fn(source_run_id),
        node_literal=sql_literal_fn(node_id),
        observed_at=candidate_preparation.source_observed_at_sql("updated_at"),
    )


def evidence_from_stage_sql(
    db_schema: str,
    evidence_stage_table: str,
    stage_table: str,
    *,
    source_run_id: str,
    node_id: str | None,
    affected_group_table: str | None = None,
) -> str:
    """Build provenance-evidence SQL from unified staged locations."""
    sql_literal_fn = unified_override("_sql_literal", sql_literal)
    affected_filter = affected_stage_row_filter_sql(db_schema, affected_group_table)
    return EVIDENCE_FROM_STAGE_SQL.format(
        db_schema=db_schema,
        evidence_stage_table=evidence_stage_table,
        stage_table=stage_table,
        source_run_literal=sql_literal_fn(source_run_id),
        node_literal=sql_literal_fn(node_id),
        affected_filter=affected_filter,
        observed_at=candidate_preparation.source_observed_at_sql("t.updated_at"),
        last_seen_at=candidate_preparation.source_observed_at_sql("t.last_seen_at"),
    )


def plan_bridge_sql(
    db_schema: str,
    plan_stage_table: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
) -> str:
    """Build SQL populating the entity-address plan bridge stage."""
    affected_filter = affected_stage_row_filter_sql(db_schema, affected_group_table)
    return f"""
    INSERT INTO {db_schema}.{plan_stage_table} (location_key, entity_type, entity_id, plan_id, market_type)
    SELECT DISTINCT
        t.location_key,
        t.entity_type,
        t.entity_id,
        plan_id.value AS plan_id,
        NULL::varchar AS market_type
      FROM {db_schema}.{stage_table} AS t
      JOIN LATERAL unnest(COALESCE(t.aca_plan_array, ARRAY[]::varchar[])) AS plan_id(value) ON TRUE
     WHERE t.location_key IS NOT NULL
       AND t.aca_plan_array <> ARRAY[]::varchar[]
       AND COALESCE(CARDINALITY(t.aca_plan_array), 0) > 0
       {affected_filter}
       AND NULLIF(plan_id.value, '') IS NOT NULL;
    """


def network_bridge_sql(
    db_schema: str,
    network_stage_table: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
) -> str:
    """Build SQL populating the entity-address network bridge stage."""
    affected_filter = affected_stage_row_filter_sql(db_schema, affected_group_table)
    return f"""
    INSERT INTO {db_schema}.{network_stage_table} (location_key, entity_type, entity_id, network_id)
    SELECT DISTINCT location_key, entity_type, entity_id, network_id
      FROM (
        SELECT
            t.location_key,
            t.entity_type,
            t.entity_id,
            legacy_network.value::text AS network_id
          FROM {db_schema}.{stage_table} AS t
          JOIN LATERAL unnest(COALESCE(t.plans_network_array, ARRAY[]::int[])) AS legacy_network(value) ON TRUE
         WHERE t.location_key IS NOT NULL
           AND t.plans_network_array <> ARRAY[0]::int[]
           AND COALESCE(CARDINALITY(t.plans_network_array), 0) > 0
           {affected_filter}
           AND legacy_network.value <> 0
        UNION ALL
        SELECT
            t.location_key,
            t.entity_type,
            t.entity_id,
            aca_network.value AS network_id
          FROM {db_schema}.{stage_table} AS t
          JOIN LATERAL unnest(COALESCE(t.aca_network_array, ARRAY[]::varchar[])) AS aca_network(value) ON TRUE
         WHERE t.location_key IS NOT NULL
           AND t.aca_network_array <> ARRAY[]::varchar[]
           AND COALESCE(CARDINALITY(t.aca_network_array), 0) > 0
           {affected_filter}
           AND NULLIF(aca_network.value, '') IS NOT NULL
      ) AS bridge_rows;
    """


def procedure_bridge_sql(
    db_schema: str,
    procedure_stage_table: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
    bridge_shards: int = 1,
    bridge_shard: int | None = None,
) -> str:
    """Build SQL populating one shard of the procedure code bridge stage."""
    affected_filter = affected_stage_row_filter_sql(db_schema, affected_group_table)
    shard_filter = location_key_shard_filter_sql(
        "t.location_key",
        shards=bridge_shards,
        shard=bridge_shard,
    )
    return f"""
    INSERT INTO {db_schema}.{procedure_stage_table} (location_key, npi, code_system, code)
    SELECT DISTINCT
        t.location_key,
        t.npi,
        'HP_PROCEDURE_CODE'::varchar AS code_system,
        procedure_code.value::text AS code
      FROM {db_schema}.{stage_table} AS t
      JOIN LATERAL unnest(COALESCE(t.procedures_array, ARRAY[]::int[])) AS procedure_code(value) ON TRUE
     WHERE t.location_key IS NOT NULL
       AND t.npi IS NOT NULL
       AND t.procedures_array <> ARRAY[0]::int[]
       AND COALESCE(CARDINALITY(t.procedures_array), 0) > 0
       {affected_filter}
       {shard_filter}
       AND procedure_code.value <> 0;
    """


def medication_bridge_sql(
    db_schema: str,
    medication_stage_table: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
    bridge_shards: int = 1,
    bridge_shard: int | None = None,
) -> str:
    """Build SQL populating one shard of the medication code bridge stage."""
    affected_filter = affected_stage_row_filter_sql(db_schema, affected_group_table)
    shard_filter = location_key_shard_filter_sql(
        "t.location_key",
        shards=bridge_shards,
        shard=bridge_shard,
    )
    return f"""
    INSERT INTO {db_schema}.{medication_stage_table} (location_key, npi, code_system, code)
    SELECT DISTINCT
        t.location_key,
        t.npi,
        'HP_RX_CODE'::varchar AS code_system,
        medication_code.value::text AS code
      FROM {db_schema}.{stage_table} AS t
      JOIN LATERAL unnest(COALESCE(t.medications_array, ARRAY[]::int[])) AS medication_code(value) ON TRUE
     WHERE t.location_key IS NOT NULL
       AND t.npi IS NOT NULL
       AND t.medications_array <> ARRAY[0]::int[]
       AND COALESCE(CARDINALITY(t.medications_array), 0) > 0
       {affected_filter}
       {shard_filter}
       AND medication_code.value <> 0;
    """


def facility_anchor_npi_candidate_sql(
    db_schema: str,
    candidate_stage_table: str,
    stage_table: str,
    *,
    source_run_id: str,
    candidate_options_by_name: Mapping[str, bool] | None = None,
    candidate_shards: int = 1,
    candidate_shard: int | None = None,
) -> str:
    """Build ranked facility-to-NPI candidate materialization SQL."""
    sql_literal_fn = unified_override("_sql_literal", sql_literal)
    candidate_limit = unified_override(
        "DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_LIMIT",
        DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_LIMIT,
    )
    request = address_sql.FacilityCandidateSqlRequest(
        db_schema=db_schema,
        candidate_stage_table=candidate_stage_table,
        stage_table=stage_table,
        source_run_id_sql=sql_literal_fn(source_run_id),
        shard_filter_sql=location_key_shard_filter_sql(
            "t.location_key",
            shards=candidate_shards,
            shard=candidate_shard,
        ),
        candidate_limit=max(1, candidate_limit),
        hospital_taxonomy_codes_sql=hospital_facility_taxonomy_codes_sql("                "),
        candidate_options=dict(candidate_options_by_name or {}),
    )
    return address_sql.build_facility_anchor_npi_candidate_sql(request)

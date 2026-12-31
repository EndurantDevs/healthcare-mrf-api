# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Multi-source evidence hashing, inline/sharded evidence SQL, and payer corroboration runner."""

from __future__ import annotations

from typing import Any

from process import address_corroboration_phase as payer_corroboration_phase
from process import entity_address_batch as address_batches
from process import telehealth_location_modality as telehealth_modality
from process.addresses.compat import unified_module
from process.addresses.pipeline.provider_directory_partial import (
    entity_address_row_npi_expr,
    evidence_group_match_sql,
)
from process.addresses.runtime import archived_identifier

LOAD_MULTI_SOURCE_EVIDENCE_SQL = """
    WITH normalized AS (
        SELECT
            t.location_key,
            t.entity_type,
            t.entity_id,
            t.address_key::uuid AS address_key,
            CASE WHEN t.address_key IS NULL THEN {street_norm} END::varchar AS street_key,
            CASE WHEN t.address_key IS NULL
                THEN COALESCE(NULLIF(t.city_norm, ''), {city_norm})
            END::varchar AS city_key,
            CASE WHEN t.address_key IS NULL
                THEN COALESCE(NULLIF(t.state_code, ''), {state_norm})
            END::varchar AS state_key,
            CASE WHEN t.address_key IS NULL
                THEN COALESCE(NULLIF(t.zip5, ''), {zip_norm})
            END::varchar AS zip_key,
            CASE WHEN t.address_key IS NULL THEN {country_norm} END::varchar AS country_key,
            COALESCE(t.address_sources, ARRAY[]::varchar[])::varchar[] AS address_sources,
            COALESCE(t.source_record_ids, ARRAY[]::varchar[])::varchar[] AS source_record_ids,
            (COALESCE(LOWER(t.type), '') = 'mail')::boolean AS is_mail_type,
            {telehealth_vote}::boolean AS telehealth_vote
          FROM {db_schema}.{stage_table} AS t
          {batch_join}
         WHERE t.location_key IS NOT NULL
           {affected_filter}
    )
    INSERT INTO {db_schema}.{evidence_table} (
        location_key,
        evidence_shard,
        entity_type,
        entity_id,
        address_key,
        street_key,
        city_key,
        state_key,
        zip_key,
        country_key,
        address_sources,
        source_record_ids,
        is_mail_type,
        telehealth_vote
    )
    SELECT
        location_key,
        {group_hash_expr} AS evidence_shard,
        entity_type,
        entity_id,
        address_key,
        street_key,
        city_key,
        state_key,
        zip_key,
        country_key,
        address_sources,
        source_record_ids,
        is_mail_type,
        telehealth_vote
      FROM normalized;
"""


def evidence_group_hash_expr(evidence_shards: int) -> str:
    """Build a non-negative PostgreSQL shard hash expression over evidence group keys."""
    shards = max(int(evidence_shards), 1)
    return f"""
        (((hashtext(CONCAT_WS(
            '|',
            COALESCE(entity_type, ''),
            COALESCE(entity_id, ''),
            COALESCE(address_key::text, ''),
            COALESCE(street_key, ''),
            COALESCE(city_key, ''),
            COALESCE(state_key, ''),
            COALESCE(zip_key, ''),
            COALESCE(country_key, '')
        )) % {shards}) + {shards}) % {shards})::int
    """


def alias_col(alias: str, column: str) -> str:
    return f"{alias}.{column}" if alias else column


def evidence_group_key_exprs(alias: str) -> dict[str, str]:
    return address_batches.evidence_keys(unified_module(), alias)


def evidence_group_hash_expr_for_alias(alias: str, evidence_shards: int) -> str:
    """Build a shard hash expression using normalized evidence keys on an aliased relation."""
    shards = max(int(evidence_shards), 1)
    keys = address_batches.evidence_keys(unified_module(), alias, payload_alias=alias)
    return f"""
        (((hashtext(CONCAT_WS(
            '|',
            COALESCE({alias_col(alias, "entity_type")}, ''),
            COALESCE({alias_col(alias, "entity_id")}, ''),
            COALESCE({alias_col(alias, "address_key")}::text, ''),
            COALESCE(({keys["street"]})::varchar, ''),
            COALESCE(({keys["city"]})::varchar, ''),
            COALESCE(({keys["state"]})::varchar, ''),
            COALESCE(({keys["zip"]})::varchar, ''),
            COALESCE(({keys["country"]})::varchar, '')
        )) % {shards}) + {shards}) % {shards})::int
    """


def inline_source_evidence_sql(sql: str) -> str:
    """Attach inline cross-type source-evidence and 3-valued modality CTEs to aggregated SQL."""
    return telehealth_modality.inline_source_evidence_modality_sql(
        sql,
        agg_keys=evidence_group_key_exprs("agg"),
        joined_keys=evidence_group_key_exprs("aggregated"),
        agg_batch_join=address_batches.join_sql("agg"),
        final_batch_join=address_batches.join_sql("aggregated"),
    )


def prepare_multi_source_evidence_table_sql(
    db_schema: str,
    evidence_table: str,
    *,
    unlogged: bool = True,
) -> str:
    """Build DDL creating the multi-source evidence work table."""
    storage_mode = "UNLOGGED " if unlogged else ""
    return f"""
    CREATE {storage_mode}TABLE {db_schema}.{evidence_table} (
        location_key varchar(64) PRIMARY KEY,
        evidence_shard int NOT NULL,
        entity_type varchar(64) NOT NULL,
        entity_id varchar(128) NOT NULL,
        address_key uuid,
        street_key varchar,
        city_key varchar,
        state_key varchar,
        zip_key varchar,
        country_key varchar,
        address_sources varchar[] NOT NULL DEFAULT '{{}}',
        source_record_ids varchar[] NOT NULL DEFAULT '{{}}',
        evidence_sources varchar[] NOT NULL DEFAULT '{{}}',
        evidence_record_ids varchar[] NOT NULL DEFAULT '{{}}',
        is_mail_type boolean NOT NULL DEFAULT false,
        telehealth_vote boolean,
        evidence_telehealth_only boolean NOT NULL DEFAULT false
    );
    """


def multi_source_affected_filter(
    db_schema: str,
    affected_group_table: str | None,
    affected_scope: str,
) -> str:
    """Build the optional NPI- or group-scoped evidence filter."""
    if not affected_group_table:
        return ""
    if affected_scope == "npi":
        row_npi_expr = entity_address_row_npi_expr("t")
        return f"""
           AND {row_npi_expr} IS NOT NULL
           AND EXISTS (
                SELECT 1
                  FROM {db_schema}.{affected_group_table} AS affected
                 WHERE affected.entity_npi IS NOT NULL
                   AND affected.entity_npi = {row_npi_expr}
           )"""
    return f"""
       AND EXISTS (
            SELECT 1
              FROM {db_schema}.{affected_group_table} AS affected
             WHERE {evidence_group_match_sql("affected", "t")}
       )"""


def load_multi_source_evidence_base_sql(
    db_schema: str,
    stage_table: str,
    evidence_table: str,
    *,
    evidence_shards: int,
    affected_group_table: str | None = None,
    affected_scope: str = "group",
    is_address_canon_available: bool = True,
) -> str:
    """Build SQL that seeds normalized multi-source evidence groups."""
    native_mod = unified_module()
    group_keys = address_batches.group_keys(native_mod, "t")
    return LOAD_MULTI_SOURCE_EVIDENCE_SQL.format(
        db_schema=db_schema,
        stage_table=stage_table,
        evidence_table=evidence_table,
        group_hash_expr=evidence_group_hash_expr(evidence_shards),
        batch_join=address_batches.join_sql("t"),
        affected_filter=multi_source_affected_filter(
            db_schema,
            affected_group_table,
            affected_scope,
        ),
        telehealth_vote=telehealth_modality.stage_telehealth_vote_sql(
            "t", db_schema=db_schema, has_addr_canon_fn=is_address_canon_available
        ),
        street_norm=group_keys["street"],
        city_norm=group_keys["city"],
        state_norm=group_keys["state"],
        zip_norm=group_keys["zip"],
        country_norm=group_keys["country"],
    )


def insert_multi_source_evidence_shard_sql(
    db_schema: str,
    stage_table: str,
    evidence_table: str,
    *,
    evidence_shards: int,
    evidence_shard: int,
) -> str:
    """Build SQL that aggregates one multi-source evidence shard."""
    del stage_table, evidence_shards
    return payer_corroboration_phase.build_evidence_shard_sql(db_schema, evidence_table, evidence_shard)


def index_multi_source_evidence_table_sql(db_schema: str, evidence_table: str) -> str:
    index_name = archived_identifier(f"{evidence_table}_idx_shard_location", "")
    return f"""
    CREATE INDEX IF NOT EXISTS {index_name}
        ON {db_schema}.{evidence_table} (evidence_shard, location_key);
    """


def apply_multi_source_evidence_sql(
    db_schema: str,
    stage_table: str,
    evidence_table: str,
    *,
    evidence_shard: int,
) -> str:
    """Build SQL applying one multi-source evidence shard onto the stage table."""
    return f"""
    UPDATE {db_schema}.{stage_table} AS t
       SET address_sources = CASE WHEN e.is_mail_type THEN t.address_sources ELSE e.evidence_sources END,
           source_record_ids = CASE WHEN e.is_mail_type THEN t.source_record_ids ELSE e.evidence_record_ids END,
           source_count = CASE
               WHEN e.is_mail_type THEN t.source_count
               ELSE COALESCE(CARDINALITY(e.evidence_sources), 0)::int
           END,
           independent_source_count = CASE
               WHEN e.is_mail_type THEN t.independent_source_count
               ELSE COALESCE(CARDINALITY(e.evidence_sources), 0)::int
           END,
           multi_source_confirmed = CASE
               WHEN e.is_mail_type THEN t.multi_source_confirmed
               ELSE COALESCE(CARDINALITY(e.evidence_sources), 0) > 1
           END,
           is_telehealth_only = e.evidence_telehealth_only,
           confidence_score = CASE WHEN e.evidence_telehealth_only THEN 0::smallint ELSE t.confidence_score END
      FROM {db_schema}.{evidence_table} AS e
     WHERE e.evidence_shard = {int(evidence_shard)}
       AND t.location_key = e.location_key
       AND (
            (NOT e.is_mail_type AND (
                COALESCE(t.address_sources, ARRAY[]::varchar[]) IS DISTINCT FROM e.evidence_sources
                OR COALESCE(t.source_record_ids, ARRAY[]::varchar[]) IS DISTINCT FROM e.evidence_record_ids
                OR COALESCE(t.source_count, 0) IS DISTINCT FROM COALESCE(CARDINALITY(e.evidence_sources), 0)
                OR COALESCE(t.independent_source_count, 0)
                    IS DISTINCT FROM COALESCE(CARDINALITY(e.evidence_sources), 0)
                OR COALESCE(t.multi_source_confirmed, FALSE)
                    IS DISTINCT FROM (COALESCE(CARDINALITY(e.evidence_sources), 0) > 1)
            ))
            OR COALESCE(t.is_telehealth_only, FALSE) IS DISTINCT FROM e.evidence_telehealth_only
            OR (e.evidence_telehealth_only AND t.confidence_score IS DISTINCT FROM 0::smallint)
       );
    """


async def run_payer_corroboration_phase(
    db_schema: str,
    stage_table: str,
    *,
    available: dict[str, bool],
    is_address_canon_available: bool,
    affected_group_table: str | None,
    context: dict[str, Any],
    run_id: str | None,
) -> None:
    """Compute building-level cross-payer corroboration and inverse-fanout confidence scores."""
    del is_address_canon_available
    request = payer_corroboration_phase.PayerCorroborationRequest(
        db_schema=db_schema,
        stage_table=stage_table,
        available_by_name=available,
        affected_group_table=affected_group_table,
        context_by_key=context,
        run_id=run_id,
    )
    callbacks = payer_corroboration_phase.PayerCorroborationCallbacks.from_native(unified_module())
    await payer_corroboration_phase.run_payer_corroboration_phase(request, callbacks)

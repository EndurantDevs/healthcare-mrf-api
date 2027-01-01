# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Raw-to-stage and direct source-to-stage entity-address materialization SQL builders."""

from __future__ import annotations

from collections.abc import Iterable

from process import entity_address_aggregation_batch as aggregate_batches
from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_phone_consensus as phone_consensus
from process import entity_address_rows_native as row_preparation
from process.addresses.compat import unified_module, unified_override
from process.addresses.constants import ARCHIVE_IDENTITY_VERSION
from process.addresses.normalization.sql_exprs import (
    aggregate_shard_expr,
    source_priority_expr,
)
from process.addresses.normalization.sql_exprs import (
    dedupe_key_expr as _resolve_dedupe_key_expr,
)
from process.addresses.staging.profiles import source_record_ids_select_sql

__all__ = (
    "direct_aggregated_cte_sql",
    "direct_checksum_sql",
    "direct_header_sql",
    "direct_location_key_sql",
    "direct_normalized_cte_sql",
    "direct_sanitized_cte_sql",
    "direct_select_sql",
    "materialize_from_raw_sql",
    "materialize_sql",
    "raw_aggregate_address_sql",
    "raw_aggregate_identity_sql",
    "raw_array_aggregation_sql",
    "raw_inline_array_agg_sql",
    "raw_insert_header_sql",
    "raw_insert_tail_sql",
    "raw_select_address_sql",
    "raw_select_assurance_sql",
    "raw_shard_filter_sql",
    "raw_split_array_cte_sql",
    "raw_split_array_filter_sql",
    "raw_split_array_join_sql",
    "raw_split_array_selects_sql",
)


def raw_shard_filter_sql(
    dedupe_key_expr: str,
    checksum_modulo: int | None,
    checksum_remainder: int | None,
    *,
    inline_source_evidence: bool,
) -> str:
    """Build the optional raw aggregation shard predicate."""
    if not checksum_modulo or checksum_modulo <= 1 or checksum_remainder is None:
        return ""
    shard_expr = (
        "evidence_shard" if inline_source_evidence else aggregate_shard_expr(dedupe_key_expr, int(checksum_modulo))
    )
    return f" WHERE {shard_expr} = {int(checksum_remainder)}"


def raw_split_array_filter_sql(shard_filter: str) -> str:
    """Build the split-array scan predicate."""
    filter_clauses: list[str] = []
    if shard_filter:
        filter_clauses.append(shard_filter.replace(" WHERE ", "", 1))
    filter_clauses.append(
        "("
        "COALESCE(CARDINALITY(aca_plan_array), 0) > 0 OR "
        "COALESCE(CARDINALITY(aca_network_array), 0) > 0 OR "
        "COALESCE(CARDINALITY(ptg_plan_array), 0) > 0 OR "
        "COALESCE(CARDINALITY(ptg_source_array), 0) > 0 OR "
        "COALESCE(CARDINALITY(group_plan_array), 0) > 0"
        ")"
    )
    return " WHERE " + " AND ".join(filter_clauses)


def raw_split_array_cte_sql(
    db_schema: str,
    raw_table: str,
    dedupe_key_expr: str,
    array_filter: str,
) -> str:
    """Build the split array-aggregation CTE."""
    return f"""
    ),
    array_aggregates AS (
        SELECT
            entity_type AS aggregate_entity_type,
            entity_id AS aggregate_entity_id,
            type AS aggregate_type,
            {dedupe_key_expr} AS aggregate_key,
            ARRAY_REMOVE(
                ARRAY_AGG(DISTINCT array_value.value ORDER BY array_value.value)
                    FILTER (WHERE array_value.kind = 'aca_plan'),
                NULL
            )::varchar[] AS aca_plan_array,
            ARRAY_REMOVE(
                ARRAY_AGG(DISTINCT array_value.value ORDER BY array_value.value)
                    FILTER (WHERE array_value.kind = 'aca_network'),
                NULL
            )::varchar[] AS aca_network_array,
            ARRAY_REMOVE(
                ARRAY_AGG(DISTINCT array_value.value ORDER BY array_value.value)
                    FILTER (WHERE array_value.kind = 'ptg_plan'),
                NULL
            )::varchar[] AS ptg_plan_array,
            ARRAY_REMOVE(
                ARRAY_AGG(DISTINCT array_value.value ORDER BY array_value.value)
                    FILTER (WHERE array_value.kind = 'ptg_source'),
                NULL
            )::varchar[] AS ptg_source_array,
            ARRAY_REMOVE(
                ARRAY_AGG(DISTINCT array_value.value ORDER BY array_value.value)
                    FILTER (WHERE array_value.kind = 'group_plan'),
                NULL
            )::varchar[] AS group_plan_array
          FROM {db_schema}.{raw_table}
          CROSS JOIN LATERAL (
              SELECT 'aca_plan'::varchar AS kind, u.value::varchar AS value
                FROM unnest(COALESCE(aca_plan_array, ARRAY[]::varchar[])) AS u(value)
              UNION ALL
              SELECT 'aca_network'::varchar AS kind, u.value::varchar AS value
                FROM unnest(COALESCE(aca_network_array, ARRAY[]::varchar[])) AS u(value)
              UNION ALL
              SELECT 'ptg_plan'::varchar AS kind, u.value::varchar AS value
                FROM unnest(COALESCE(ptg_plan_array, ARRAY[]::varchar[])) AS u(value)
              UNION ALL
              SELECT 'ptg_source'::varchar AS kind, u.value::varchar AS value
                FROM unnest(COALESCE(ptg_source_array, ARRAY[]::varchar[])) AS u(value)
              UNION ALL
              SELECT 'group_plan'::varchar AS kind, u.value::varchar AS value
                FROM unnest(COALESCE(group_plan_array, ARRAY[]::varchar[])) AS u(value)
          ) AS array_value
         {array_filter}
         GROUP BY entity_type, entity_id, type, {dedupe_key_expr}
    """


def raw_split_array_join_sql(dedupe_key_expr: str) -> str:
    """Build the split array-aggregation join."""
    return f"""
      LEFT JOIN array_aggregates arr
        ON arr.aggregate_entity_type = aggregated.entity_type
       AND arr.aggregate_entity_id = aggregated.entity_id
       AND arr.aggregate_type = aggregated.type
       AND arr.aggregate_key IS NOT DISTINCT FROM aggregated.{dedupe_key_expr}"""


def raw_split_array_selects_sql() -> str:
    """Build split array projections."""
    return (
        "COALESCE(arr.aca_plan_array, ARRAY[]::varchar[]) AS aca_plan_array,\n"
        "        COALESCE(arr.aca_network_array, ARRAY[]::varchar[]) AS aca_network_array,\n"
        "        COALESCE(arr.ptg_plan_array, ARRAY[]::varchar[]) AS ptg_plan_array,\n"
        "        COALESCE(arr.ptg_source_array, ARRAY[]::varchar[]) AS ptg_source_array,\n"
        "        COALESCE(arr.group_plan_array, ARRAY[]::varchar[]) AS group_plan_array"
    )


def raw_inline_array_agg_sql() -> tuple[str, str, str]:
    """Build the legacy lateral array aggregation fragments."""
    raw_array_joins = """
          LEFT JOIN LATERAL unnest(COALESCE(aca_plan_array, ARRAY[]::varchar[])) AS aca_plan(value) ON TRUE
          LEFT JOIN LATERAL unnest(COALESCE(aca_network_array, ARRAY[]::varchar[])) AS aca_network(value) ON TRUE
          LEFT JOIN LATERAL unnest(COALESCE(ptg_plan_array, ARRAY[]::varchar[])) AS ptg_plan(value) ON TRUE
          LEFT JOIN LATERAL unnest(COALESCE(ptg_source_array, ARRAY[]::varchar[])) AS ptg_source(value) ON TRUE
          LEFT JOIN LATERAL unnest(COALESCE(group_plan_array, ARRAY[]::varchar[])) AS group_plan(value) ON TRUE"""
    aggregated_array_columns = """
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT aca_plan.value ORDER BY aca_plan.value), NULL)::varchar[] AS aca_plan_array,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT aca_network.value ORDER BY aca_network.value), NULL)::varchar[] AS aca_network_array,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT ptg_plan.value ORDER BY ptg_plan.value), NULL)::varchar[] AS ptg_plan_array,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT ptg_source.value ORDER BY ptg_source.value), NULL)::varchar[] AS ptg_source_array,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT group_plan.value ORDER BY group_plan.value), NULL)::varchar[] AS group_plan_array,"""
    array_selects = (
        "COALESCE(aca_plan_array, ARRAY[]::varchar[]) AS aca_plan_array,\n"
        "        COALESCE(aca_network_array, ARRAY[]::varchar[]) AS aca_network_array,\n"
        "        COALESCE(ptg_plan_array, ARRAY[]::varchar[]) AS ptg_plan_array,\n"
        "        COALESCE(ptg_source_array, ARRAY[]::varchar[]) AS ptg_source_array,\n"
        "        COALESCE(group_plan_array, ARRAY[]::varchar[]) AS group_plan_array"
    )
    return raw_array_joins, aggregated_array_columns, array_selects


def raw_array_aggregation_sql(
    db_schema: str,
    raw_table: str,
    dedupe_key_expr: str,
    shard_filter: str,
    *,
    should_split: bool,
) -> tuple[str, str, str, str, str]:
    """Return raw array join, column, CTE, join, and select fragments."""
    if should_split:
        return (
            "",
            "",
            raw_split_array_cte_sql(
                db_schema,
                raw_table,
                dedupe_key_expr,
                raw_split_array_filter_sql(shard_filter),
            ),
            raw_split_array_join_sql(dedupe_key_expr),
            raw_split_array_selects_sql(),
        )
    raw_array_joins, aggregated_array_columns, array_selects = raw_inline_array_agg_sql()
    return raw_array_joins, aggregated_array_columns, "", "", array_selects


def raw_insert_header_sql(db_schema: str, stage_table: str) -> str:
    """Build the first half of the raw materialization insert columns."""
    return f"""
    INSERT INTO {db_schema}.{stage_table} (
        entity_type,
        entity_id,
        npi,
        inferred_npi,
        inference_confidence,
        inference_method,
        entity_name,
        entity_subtype,
        location_key,
        row_origin,
        archive_identity_version,
        address_precision,
        premise_key,
        zip5,
        state_code,
        city_norm,
        county_fips,
        source_mask,
        address_source_mask,
        source_count,
        independent_source_count,
        multi_source_confirmed,
        location_confidence_id,
        confidence_score,
        freshness_score,
        address_sources,
        source_record_ids,"""


def raw_insert_tail_sql() -> str:
    """Build the remaining raw materialization insert columns."""
    return """
        aca_plan_array,
        aca_network_array,
        ptg_plan_array,
        ptg_source_array,
        group_plan_array,
        base_address_version,
        checksum,
        type,
        taxonomy_array,
        plans_network_array,
        procedures_array,
        medications_array,
        first_line,
        second_line,
        city_name,
        state_name,
        postal_code,
        country_code,
        telephone_number,
        fax_number,
        phone_number,
        phone_extension,
        fax_number_digits,
        fax_extension,
        formatted_address,
        formatted_address_version,
        formatted_address_source,
        lat,
        long,
        date_added,
        place_id,
        address_key,
        is_telehealth_only,
        updated_at,
        last_seen_at
    )"""


def raw_aggregate_identity_sql() -> str:
    """Build the identity half of raw aggregation."""
    return """
    WITH aggregated AS (
        SELECT
            entity_type,
            entity_id,
            type,
            (ARRAY_AGG(location_key ORDER BY source_priority ASC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS location_key,
            (ARRAY_AGG(row_origin ORDER BY source_priority ASC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS row_origin,
            (ARRAY_AGG(archive_identity_version ORDER BY source_priority ASC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS archive_identity_version,
            (ARRAY_AGG(address_precision ORDER BY source_priority ASC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS address_precision,
            (ARRAY_AGG(premise_key ORDER BY source_priority ASC, (premise_key IS NULL), updated_at DESC NULLS LAST, source_record_id ASC))[1]::uuid AS premise_key,
            (ARRAY_AGG(zip5 ORDER BY source_priority ASC, (zip5 IS NULL), updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS zip5,
            (ARRAY_AGG(state_code ORDER BY source_priority ASC, (state_code IS NULL), updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS state_code,
            (ARRAY_AGG(city_norm ORDER BY source_priority ASC, (city_norm IS NULL), updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS city_norm,
            (ARRAY_AGG(county_fips ORDER BY source_priority ASC, (county_fips IS NULL), updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS county_fips,
            bit_or(COALESCE(source_mask, 0))::bigint AS source_mask,
            bit_or(COALESCE(address_source_mask, 0))::bigint AS address_source_mask,
            MIN(COALESCE(location_confidence_id, 0))::smallint AS location_confidence_id,
            (ARRAY_AGG(base_address_version ORDER BY source_priority ASC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS base_address_version,
            (ARRAY_AGG(checksum ORDER BY address_is_aliased ASC, source_priority ASC, updated_at DESC NULLS LAST, LENGTH(COALESCE(first_line, '')) DESC, source_record_id ASC))[1]::bigint AS checksum,
            MAX(npi)::bigint AS npi,
            MAX(inferred_npi)::bigint AS inferred_npi,
            MAX(inference_confidence)::float8 AS inference_confidence,
            MAX(inference_method)::varchar AS inference_method,
            (ARRAY_AGG(entity_name ORDER BY source_priority ASC, (entity_name IS NULL), LENGTH(COALESCE(entity_name, '')) DESC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS entity_name,
            MAX(entity_subtype)::varchar AS entity_subtype,"""


def raw_aggregate_address_sql(
    db_schema: str,
    raw_table: str,
    dedupe_key_expr: str,
    source_record_ids_select: str,
    aggregated_array_columns: str,
    raw_array_joins: str,
    shard_filter: str,
    array_cte: str,
) -> str:
    """Build address fields and grouping for raw aggregation."""
    return f"""
            COALESCE(MAX(taxonomy_array), ARRAY[0]::int[])::int[] AS taxonomy_array,
            COALESCE(MAX(plans_network_array), ARRAY[0]::int[])::int[] AS plans_network_array,
            COALESCE(MAX(procedures_array), ARRAY[0]::int[])::int[] AS procedures_array,
            COALESCE(MAX(medications_array), ARRAY[0]::int[])::int[] AS medications_array,
            (ARRAY_AGG(first_line ORDER BY address_is_aliased ASC, source_priority ASC, (first_line IS NULL), LENGTH(COALESCE(first_line, '')) DESC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS first_line,
            (ARRAY_AGG(second_line ORDER BY address_is_aliased ASC, source_priority ASC, (second_line IS NULL), LENGTH(COALESCE(second_line, '')) DESC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS second_line,
            (ARRAY_AGG(city_name ORDER BY address_is_aliased ASC, source_priority ASC, (city_name IS NULL), LENGTH(COALESCE(city_name, '')) DESC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS city_name,
            (ARRAY_AGG(state_name ORDER BY address_is_aliased ASC, source_priority ASC, (state_name IS NULL), LENGTH(COALESCE(state_name, '')) DESC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS state_name,
            (ARRAY_AGG(postal_code ORDER BY address_is_aliased ASC, source_priority ASC, (postal_code IS NULL), LENGTH(COALESCE(postal_code, '')) DESC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS postal_code,
            (ARRAY_AGG(country_code ORDER BY address_is_aliased ASC, source_priority ASC, (country_code IS NULL), LENGTH(COALESCE(country_code, '')) DESC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::varchar AS country_code,
{phone_consensus.aggregated_contact_columns_sql()}
            (ARRAY_AGG(lat ORDER BY (lat IS NULL), source_priority ASC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::numeric AS lat,
            (ARRAY_AGG(long ORDER BY (long IS NULL), source_priority ASC, updated_at DESC NULLS LAST, source_record_id ASC))[1]::numeric AS long,
            CASE WHEN bool_or(address_source = 'nppes') THEN MIN(date_added) FILTER (WHERE address_source = 'nppes') ELSE MAX(date_added) END::date AS date_added,
            MAX(place_id)::varchar AS place_id,
            (ARRAY_AGG(address_key ORDER BY source_priority ASC, (address_key IS NULL), updated_at DESC NULLS LAST, source_record_id ASC))[1]::uuid AS address_key,
            BOOL_AND(is_telehealth_only)::boolean AS is_telehealth_only_raw,
            COALESCE(BOOL_AND(is_telehealth_only), false)::boolean AS is_telehealth_only,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT address_source ORDER BY address_source), NULL)::varchar[] AS address_sources,
            {source_record_ids_select},
{aggregated_array_columns}
            MAX(updated_at)::timestamp AS updated_at
          FROM {db_schema}.{raw_table}
{raw_array_joins}
         {shard_filter}
         GROUP BY entity_type, entity_id, type, {dedupe_key_expr}
{array_cte}
    )"""


def raw_select_assurance_sql(array_selects: str) -> str:
    """Build the assurance half of the raw materialization projection."""
    cand_prep = unified_override("candidate_preparation", candidate_preparation)
    return f"""
    SELECT
        entity_type,
        entity_id,
        npi,
        inferred_npi,
        inference_confidence,
        inference_method,
        entity_name,
        entity_subtype,
        location_key,
        COALESCE(row_origin, 'base') AS row_origin,
        COALESCE(archive_identity_version, '{ARCHIVE_IDENTITY_VERSION}') AS archive_identity_version,
        COALESCE(address_precision, 'unknown') AS address_precision,
        premise_key,
        zip5,
        state_code,
        city_norm,
        county_fips,
        COALESCE(source_mask, 0)::bigint AS source_mask,
        COALESCE(address_source_mask, 0)::bigint AS address_source_mask,
        COALESCE(CARDINALITY(address_sources), 0)::int AS source_count,
        COALESCE(CARDINALITY(address_sources), 0)::int AS independent_source_count,
        (COALESCE(CARDINALITY(address_sources), 0) > 1) AS multi_source_confirmed,
        COALESCE(location_confidence_id, 0)::smallint AS location_confidence_id,
        (CASE WHEN COALESCE(is_telehealth_only, false) THEN 0 ELSE LEAST(
            100,
            GREATEST(
                0,
                (CASE WHEN address_precision = 'city_zip' THEN 5 WHEN address_precision = 'unknown' THEN 0 ELSE 35 END)
                + (CASE WHEN address_key IS NOT NULL THEN 25 ELSE 3 END)
                + LEAST(COALESCE(CARDINALITY(address_sources), 0) * 5, 20)
                + (CASE WHEN lat IS NOT NULL AND long IS NOT NULL THEN 10 ELSE 0 END)
                - (CASE WHEN address_precision = 'city_zip' THEN 25 ELSE 0 END)
            )
        ) END)::smallint AS confidence_score,
        (CASE WHEN updated_at >= {cand_prep.semantic_now_sql()} - INTERVAL '12 months' THEN 10 ELSE 0 END)::smallint AS freshness_score,
        COALESCE(address_sources, ARRAY[]::varchar[]) AS address_sources,
        COALESCE(source_record_ids, ARRAY[]::varchar[]) AS source_record_ids,
        {array_selects},"""


def raw_select_address_sql(db_schema: str, array_join: str, *, defer_labels: bool = False) -> str:
    """Build the final projection with the ordinary distinct address cache."""
    batches = unified_override("address_batches", address_batches)
    return batches.raw_materialize_select_address_sql(db_schema, array_join, defer_labels=defer_labels)


def materialize_from_raw_sql(
    db_schema: str,
    stage_table: str,
    raw_table: str,
    *,
    checksum_modulo: int | None = None,
    checksum_remainder: int | None = None,
    is_address_canon_available: bool = True,
    inline_source_evidence: bool = False,
    defer_labels: bool = False,
) -> str:
    """Build SQL that deduplicates raw evidence into unified locations."""
    return aggregate_batches.materialize_sql(
        unified_module(),
        db_schema,
        stage_table,
        raw_table,
        {
            "checksum_modulo": checksum_modulo,
            "checksum_remainder": checksum_remainder,
            "is_address_canon_available": is_address_canon_available,
            "inline_source_evidence": inline_source_evidence,
            "defer_labels": defer_labels,
        },
    )


def direct_location_key_sql(*, native_prepared: bool = False) -> str:
    """Build the shared SQL identity using prepared components when available."""
    return row_preparation.direct_location_key_sql(unified_module(), native_prepared=native_prepared)


def direct_checksum_sql(*, native_prepared: bool = False) -> str:
    """Build the shared SQL identity using prepared components when available."""
    return row_preparation.address_checksum_sql(unified_module(), native_prepared=native_prepared)


def direct_header_sql(
    db_schema: str,
    stage_table: str,
    selects_sql: str,
) -> str:
    """Build the direct materialization insert header and base CTE."""
    return f"""
    INSERT INTO {db_schema}.{stage_table} (
        entity_type,
        entity_id,
        npi,
        inferred_npi,
        inference_confidence,
        inference_method,
        entity_name,
        entity_subtype,
        location_key,
        source_count,
        multi_source_confirmed,
        address_sources,
        source_record_ids,
        checksum,
        type,
        taxonomy_array,
        plans_network_array,
        procedures_array,
        medications_array,
        first_line,
        second_line,
        city_name,
        state_name,
        postal_code,
        country_code,
        telephone_number,
        fax_number,
        phone_number,
        phone_extension,
        fax_number_digits,
        fax_extension,
        formatted_address,
        formatted_address_version,
        formatted_address_source,
        lat,
        long,
        date_added,
        place_id,
        address_key,
        is_telehealth_only,
        updated_at
    )
    WITH base_rows AS (
        {selects_sql}
    ),"""


def direct_sanitized_cte_sql(*, native_prepared: bool = False) -> str:
    """Build direct source value sanitization."""
    expression_by_field = row_preparation.sanitized_value_expressions(
        unified_module(),
        native_prepared=native_prepared,
    )
    prepared_columns = row_preparation.prepared_component_projection_sql() if native_prepared else ""
    return f"""
    sanitized AS (
        SELECT
            entity_type,
            entity_id,
            npi,
            inferred_npi,
            inference_confidence,
            inference_method,
            {expression_by_field["entity_name"]}::varchar AS entity_name,
            {expression_by_field["entity_subtype"]}::varchar AS entity_subtype,
            {expression_by_field["type"]}::varchar AS type,
            COALESCE(taxonomy_array, ARRAY[0]::int[])::int[] AS taxonomy_array,
            COALESCE(plans_network_array, ARRAY[0]::int[])::int[] AS plans_network_array,
            COALESCE(procedures_array, ARRAY[0]::int[])::int[] AS procedures_array,
            COALESCE(medications_array, ARRAY[0]::int[])::int[] AS medications_array,
            {expression_by_field["first_line"]}::varchar AS first_line,
            {expression_by_field["second_line"]}::varchar AS second_line,
            {expression_by_field["city_name"]}::varchar AS city_name,
            {expression_by_field["state_name"]}::varchar AS state_name,
            {expression_by_field["postal_code"]}::varchar AS postal_code,
            {expression_by_field["country_code"]}::varchar AS country_code,
            {expression_by_field["telephone_number"]}::varchar AS telephone_number,
            {expression_by_field["fax_number"]}::varchar AS fax_number,
            {expression_by_field["phone_number"]}::varchar AS phone_number,
            {expression_by_field["phone_extension"]}::varchar AS phone_extension,
            {expression_by_field["fax_number_digits"]}::varchar AS fax_number_digits,
            {expression_by_field["fax_extension"]}::varchar AS fax_extension,
            lat::numeric AS lat,
            long::numeric AS long,
            date_added::date AS date_added,
            {expression_by_field["place_id"]}::varchar AS place_id,
            {source_priority_expr("address_source")}::int AS source_priority,
            address_source::varchar AS address_source,
            source_record_id::varchar AS source_record_id,
            updated_at::timestamp AS updated_at,
            address_key::uuid AS address_key,
            is_telehealth_only::boolean AS is_telehealth_only{prepared_columns}
          FROM base_rows
    ),"""


def direct_normalized_cte_sql(*, native_prepared: bool = False) -> str:
    """Build direct identity fields from the shared prepared components."""
    return row_preparation.direct_normalized_cte_sql(unified_module(), native_prepared=native_prepared)


def direct_aggregated_cte_sql(
    dedupe_key_expr: str,
    source_record_ids_select: str,
) -> str:
    """Build direct address aggregation."""
    return f"""
    aggregated AS (
        SELECT
            entity_type,
            entity_id,
            type,
            (ARRAY_AGG(location_key ORDER BY source_priority ASC, updated_at DESC NULLS LAST))[1]::varchar AS location_key,
            (ARRAY_AGG(checksum ORDER BY source_priority ASC, updated_at DESC NULLS LAST, LENGTH(COALESCE(first_line, '')) DESC, source_record_id ASC))[1]::bigint AS checksum,
            MAX(npi)::bigint AS npi,
            MAX(inferred_npi)::bigint AS inferred_npi,
            MAX(inference_confidence)::float8 AS inference_confidence,
            MAX(inference_method)::varchar AS inference_method,
            (ARRAY_AGG(entity_name ORDER BY source_priority ASC, (entity_name IS NULL), LENGTH(COALESCE(entity_name, '')) DESC, updated_at DESC NULLS LAST))[1]::varchar AS entity_name,
            MAX(entity_subtype)::varchar AS entity_subtype,
            COALESCE(MAX(taxonomy_array), ARRAY[0]::int[])::int[] AS taxonomy_array,
            COALESCE(MAX(plans_network_array), ARRAY[0]::int[])::int[] AS plans_network_array,
            COALESCE(MAX(procedures_array), ARRAY[0]::int[])::int[] AS procedures_array,
            COALESCE(MAX(medications_array), ARRAY[0]::int[])::int[] AS medications_array,
            (ARRAY_AGG(first_line ORDER BY source_priority ASC, (first_line IS NULL), LENGTH(COALESCE(first_line, '')) DESC, updated_at DESC NULLS LAST))[1]::varchar AS first_line,
            (ARRAY_AGG(second_line ORDER BY source_priority ASC, (second_line IS NULL), LENGTH(COALESCE(second_line, '')) DESC, updated_at DESC NULLS LAST))[1]::varchar AS second_line,
            (ARRAY_AGG(city_name ORDER BY source_priority ASC, (city_name IS NULL), LENGTH(COALESCE(city_name, '')) DESC, updated_at DESC NULLS LAST))[1]::varchar AS city_name,
            (ARRAY_AGG(state_name ORDER BY source_priority ASC, (state_name IS NULL), LENGTH(COALESCE(state_name, '')) DESC, updated_at DESC NULLS LAST))[1]::varchar AS state_name,
            (ARRAY_AGG(postal_code ORDER BY source_priority ASC, (postal_code IS NULL), LENGTH(COALESCE(postal_code, '')) DESC, updated_at DESC NULLS LAST))[1]::varchar AS postal_code,
            (ARRAY_AGG(country_code ORDER BY source_priority ASC, (country_code IS NULL), LENGTH(COALESCE(country_code, '')) DESC, updated_at DESC NULLS LAST))[1]::varchar AS country_code,
{phone_consensus.aggregated_contact_columns_sql()}
            (ARRAY_AGG(lat ORDER BY (lat IS NULL), source_priority ASC, updated_at DESC NULLS LAST))[1]::numeric AS lat,
            (ARRAY_AGG(long ORDER BY (long IS NULL), source_priority ASC, updated_at DESC NULLS LAST))[1]::numeric AS long,
            CASE WHEN bool_or(address_source = 'nppes') THEN MIN(date_added) FILTER (WHERE address_source = 'nppes') ELSE MAX(date_added) END::date AS date_added,
            MAX(place_id)::varchar AS place_id,
            (ARRAY_AGG(address_key ORDER BY source_priority ASC, (address_key IS NULL), updated_at DESC NULLS LAST))[1]::uuid AS address_key,
            COALESCE(BOOL_AND(is_telehealth_only), false)::boolean AS is_telehealth_only,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT address_source ORDER BY address_source), NULL)::varchar[] AS address_sources,
            {source_record_ids_select},
            MAX(updated_at)::timestamp AS updated_at
          FROM normalized
      GROUP BY entity_type, entity_id, type, {dedupe_key_expr}
    )"""


def direct_select_sql(db_schema: str, *, defer_labels: bool = False) -> str:
    """Build the final projection with the ordinary distinct address cache."""
    batches = unified_override("address_batches", address_batches)
    return batches.direct_materialize_select_sql(db_schema, defer_labels=defer_labels)


def materialize_sql(
    db_schema: str,
    stage_table: str,
    source_selects: Iterable[str],
    *,
    is_address_canon_available: bool = True,
    native_prepared: bool = False,
    defer_labels: bool = False,
) -> str:
    """Build direct source-to-stage materialization SQL."""
    record_ids_sql_fn = unified_override("_source_record_ids_select_sql", source_record_ids_select_sql)
    dedupe_key_fn = unified_override("_dedupe_key_expr", _resolve_dedupe_key_expr)
    selects_sql = "\nUNION ALL\n".join(select.strip() for select in source_selects)
    return "".join(
        (
            direct_header_sql(db_schema, stage_table, selects_sql),
            direct_sanitized_cte_sql(native_prepared=native_prepared),
            direct_normalized_cte_sql(native_prepared=native_prepared),
            direct_aggregated_cte_sql(
                dedupe_key_fn(is_address_canon_available),
                record_ids_sql_fn(),
            ),
            direct_select_sql(db_schema, defer_labels=defer_labels),
        )
    )

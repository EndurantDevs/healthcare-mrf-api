# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Raw stage table DDL and source-to-raw normalization INSERT SQL builders."""

from __future__ import annotations

from process import entity_address_rows_native as row_preparation
from process.addresses.compat import unified_module, unified_override
from process.addresses.constants import ARCHIVE_IDENTITY_VERSION
from process.addresses.normalization.sql_exprs import source_priority_expr

__all__ = (
    "_RAW_STAGE_COLUMNS_SQL",
    "insert_raw_base_rows_sql",
    "insert_raw_from_source_sql",
    "insert_raw_header_sql",
    "insert_raw_normalized_sql",
    "insert_raw_sanitized_sql",
    "insert_raw_select_sql",
    "prepare_raw_stage_sql",
)

_RAW_STAGE_COLUMNS_SQL = f"""
        entity_type varchar(64) NOT NULL,
        entity_id varchar(128) NOT NULL,
        npi bigint,
        inferred_npi bigint,
        inference_confidence float8,
        inference_method varchar(64),
        entity_name varchar(256),
        entity_subtype varchar(64),
        type varchar(32) NOT NULL,
        taxonomy_array int[] NOT NULL,
        plans_network_array int[] NOT NULL,
        procedures_array int[] NOT NULL,
        medications_array int[] NOT NULL,
        first_line varchar,
        second_line varchar,
        city_name varchar,
        state_name varchar,
        postal_code varchar,
        country_code varchar,
        telephone_number varchar,
        fax_number varchar,
        phone_number varchar(15),
        phone_extension varchar(16),
        fax_number_digits varchar(15),
        fax_extension varchar(16),
        formatted_address varchar,
        formatted_address_version smallint,
        formatted_address_source varchar(32),
        lat numeric(11,8),
        long numeric(11,8),
        date_added date,
        place_id varchar,
        updated_at timestamp,
        source_priority int NOT NULL,
        address_source varchar,
        source_record_id varchar,
        address_key uuid,
        address_is_aliased boolean NOT NULL DEFAULT false,
        is_telehealth_only boolean,
        premise_key uuid,
        archive_identity_version varchar(16) NOT NULL DEFAULT '{ARCHIVE_IDENTITY_VERSION}',
        address_precision varchar(32) NOT NULL DEFAULT 'unknown',
        zip5 varchar(5),
        state_code varchar(2),
        city_norm varchar,
        county_fips varchar(5),
        source_id smallint NOT NULL DEFAULT 0,
        source_mask bigint NOT NULL DEFAULT 0,
        address_source_mask bigint NOT NULL DEFAULT 0,
        address_role_id smallint NOT NULL DEFAULT 0,
        location_confidence_id smallint NOT NULL DEFAULT 0,
        row_origin varchar(32) NOT NULL DEFAULT 'base',
        location_key varchar(64),
        evidence_shard int,
        aca_plan_array varchar[] NOT NULL DEFAULT '{{}}',
        aca_network_array varchar[] NOT NULL DEFAULT '{{}}',
        ptg_plan_array varchar[] NOT NULL DEFAULT '{{}}',
        ptg_source_array varchar[] NOT NULL DEFAULT '{{}}',
        group_plan_array varchar[] NOT NULL DEFAULT '{{}}',
        base_address_version varchar(64),
        checksum bigint NOT NULL
"""


def prepare_raw_stage_sql(db_schema: str, raw_table: str, *, unlogged: bool = True) -> str:
    """Build SQL for the normalized raw entity-address staging table."""
    storage_mode = "UNLOGGED " if unlogged else ""
    return f"CREATE {storage_mode}TABLE {db_schema}.{raw_table} ({_RAW_STAGE_COLUMNS_SQL});"


def insert_raw_header_sql(
    db_schema: str,
    raw_table: str,
) -> str:
    """Build the raw-source insert column header."""
    return f"""
    INSERT INTO {db_schema}.{raw_table} (
        entity_type,
        entity_id,
        npi,
        inferred_npi,
        inference_confidence,
        inference_method,
        entity_name,
        entity_subtype,
        type,
        taxonomy_array,
        plans_network_array,
        procedures_array,
        medications_array,
        aca_plan_array,
        aca_network_array,
        ptg_plan_array,
        ptg_source_array,
        group_plan_array,
        base_address_version,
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
        updated_at,
        source_priority,
        address_source,
        source_record_id,
        address_key,
        is_telehealth_only,
        checksum
    )"""


def insert_raw_base_rows_sql(source_select: str) -> str:
    """Build the caller-supplied raw base-row CTE."""
    return f"""
    WITH base_rows AS (
        {source_select.strip()}
    ),"""


def insert_raw_sanitized_sql(*, native_prepared: bool = False) -> str:
    """Build the raw value-sanitization CTE."""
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
            COALESCE(aca_plan_array, ARRAY[]::varchar[])::varchar[] AS aca_plan_array,
            COALESCE(aca_network_array, ARRAY[]::varchar[])::varchar[] AS aca_network_array,
            COALESCE(ptg_plan_array, ARRAY[]::varchar[])::varchar[] AS ptg_plan_array,
            COALESCE(ptg_source_array, ARRAY[]::varchar[])::varchar[] AS ptg_source_array,
            COALESCE(group_plan_array, ARRAY[]::varchar[])::varchar[] AS group_plan_array,
            {expression_by_field["base_address_version"]}::varchar AS base_address_version,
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


def insert_raw_normalized_sql(*, native_prepared: bool = False) -> str:
    """Build the normalized raw row and checksum CTE."""
    checksum_fn = unified_override(
        "_direct_materialize_checksum_sql",
        lambda *, native_prepared=False: row_preparation.address_checksum_sql(
            unified_module(), native_prepared=native_prepared
        ),
    )
    checksum = checksum_fn(native_prepared=native_prepared)
    return f"""
    normalized AS (
        SELECT
            entity_type,
            entity_id,
            npi,
            inferred_npi,
            inference_confidence,
            inference_method,
            entity_name,
            entity_subtype,
            type,
            taxonomy_array,
            plans_network_array,
            procedures_array,
            medications_array,
            aca_plan_array,
            aca_network_array,
            ptg_plan_array,
            ptg_source_array,
            group_plan_array,
            base_address_version,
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
            lat,
            long,
            date_added,
            place_id,
            source_priority,
            address_source,
            source_record_id,
            updated_at,
            address_key,
            is_telehealth_only,
            {checksum} AS checksum
          FROM sanitized
    )"""


def insert_raw_select_sql() -> str:
    """Build the normalized raw-row projection."""
    return """
    SELECT
        entity_type,
        entity_id,
        npi,
        inferred_npi,
        inference_confidence,
        inference_method,
        entity_name,
        entity_subtype,
        type,
        taxonomy_array,
        plans_network_array,
        procedures_array,
        medications_array,
        aca_plan_array,
        aca_network_array,
        ptg_plan_array,
        ptg_source_array,
        group_plan_array,
        base_address_version,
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
        NULL::varchar AS formatted_address,
        NULL::smallint AS formatted_address_version,
        NULL::varchar AS formatted_address_source,
        lat,
        long,
        date_added,
        place_id,
        updated_at,
        source_priority,
        address_source,
        source_record_id,
        address_key,
        is_telehealth_only,
        checksum
      FROM normalized;
    """


def insert_raw_from_source_sql(
    db_schema: str,
    raw_table: str,
    source_select: str,
    *,
    is_address_canon_available: bool = True,
    native_prepared: bool = False,
) -> str:
    """Build SQL that normalizes one source query into the raw stage."""
    del is_address_canon_available
    header_fn = unified_override("_insert_raw_header_sql", insert_raw_header_sql)
    base_fn = unified_override("_insert_raw_base_rows_cte_sql", insert_raw_base_rows_sql)
    sanitized_fn = unified_override("_insert_raw_sanitized_cte_sql", insert_raw_sanitized_sql)
    normalized_fn = unified_override("_insert_raw_normalized_cte_sql", insert_raw_normalized_sql)
    select_fn = unified_override("_insert_raw_select_sql", insert_raw_select_sql)
    return "".join(
        (
            header_fn(db_schema, raw_table),
            base_fn(source_select),
            sanitized_fn(native_prepared=native_prepared),
            normalized_fn(native_prepared=native_prepared),
            select_fn(),
        )
    )

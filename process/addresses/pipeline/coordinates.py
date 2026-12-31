# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Coordinate backfill, legacy coordinate inheritance, and same-provider contact/coordinate helpers."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from db.models import db as default_db
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_phone_consensus as phone_consensus
from process import entity_address_preparation_admission as preparation_admission
from process.addresses.compat import unified_override
from process.addresses.pipeline.geo_assurance import coordinate_invalid_sql, coordinate_missing_or_invalid_sql
from process.addresses.runtime import row_mapping


def backfill_archive_coordinates_sql(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    """Build SQL backfilling missing or invalid coordinates from address_archive_v2."""
    target_coordinate_missing = coordinate_missing_or_invalid_sql("t")
    archive_coordinate_missing = coordinate_missing_or_invalid_sql("a")
    if coordinate_scope_table:
        return f"""
        WITH scoped_targets AS MATERIALIZED (
            SELECT t.ctid AS target_row_id, t.address_key
              FROM {db_schema}.{coordinate_scope_table} AS scope
              JOIN {db_schema}.{table_name} AS t
                ON t.location_key = scope.location_key
             WHERE t.address_key IS NOT NULL
               AND ({target_coordinate_missing})
        )
        UPDATE {db_schema}.{table_name} AS t
           SET lat = a.lat,
               long = a.long
          FROM scoped_targets AS scoped
          JOIN {db_schema}.{candidate_preparation.table_name("address_archive_v2")} AS a
            ON a.address_key = scoped.address_key
         WHERE t.ctid = scoped.target_row_id
           AND a.merged_into IS NULL
           AND NOT ({archive_coordinate_missing})
           AND ({target_coordinate_missing});
        """
    return f"""
    UPDATE {db_schema}.{table_name} AS t
       SET lat = a.lat,
           long = a.long
      FROM {db_schema}.{candidate_preparation.table_name("address_archive_v2")} AS a
     WHERE t.address_key IS NOT NULL
       AND a.address_key = t.address_key
       AND a.merged_into IS NULL
       AND NOT ({archive_coordinate_missing})
       AND ({target_coordinate_missing});
    """


def archive_coordinate_eligible_targets_sql(
    db_schema: str,
    table_name: str,
    target_coordinate_missing: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    """Build the eligible_targets CTE for archive coordinate inheritance."""
    coordinate_scope_join = ""
    if coordinate_scope_table:
        coordinate_scope_join = f"""
          JOIN {db_schema}.{coordinate_scope_table} AS scope
            ON scope.location_key = target.location_key"""
    return f"""
    eligible_targets AS MATERIALIZED (
        SELECT
            target.ctid AS target_row_id,
            current_archive.address_key AS current_address_key,
            current_archive.identity_version AS current_identity_version,
            current_archive.line1_norm,
            current_archive.city_norm,
            current_archive.state_code,
            current_archive.zip5,
            current_archive.country_code
          FROM {db_schema}.{table_name} AS target
          {coordinate_scope_join}
          JOIN {db_schema}.{candidate_preparation.table_name("address_archive_v2")} AS current_archive
            ON current_archive.address_key = target.address_key
           AND current_archive.merged_into IS NULL
         WHERE ({target_coordinate_missing})
           AND target.address_precision = 'street'
           AND current_archive.precision = 'street'
           AND current_archive.country_code = 'US'
           AND NULLIF(BTRIM(current_archive.line1_norm), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.city_norm), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.state_code), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.zip5), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.country_code), '') IS NOT NULL
    )
    """


def archive_coordinate_candidate_groups_sql(
    db_schema: str,
    legacy_coordinate_missing: str,
) -> str:
    """Build the candidate_groups CTE matching older archive identity rows."""
    return f"""
    candidate_groups AS MATERIALIZED (
        SELECT
            eligible.target_row_id,
            MIN(legacy.lat) AS lat,
            MIN(legacy.long) AS long,
            COUNT(DISTINCT legacy.address_key)::bigint AS candidate_count
          FROM eligible_targets AS eligible
          JOIN {db_schema}.{candidate_preparation.table_name("address_archive_v2")} AS legacy
            ON legacy.identity_version < eligible.current_identity_version
           AND legacy.address_key <> eligible.current_address_key
           AND legacy.line1_norm = eligible.line1_norm
           AND legacy.city_norm = eligible.city_norm
           AND legacy.state_code = eligible.state_code
           AND legacy.zip5 = eligible.zip5
           AND legacy.country_code = eligible.country_code
         WHERE legacy.merged_into IS NULL
           AND legacy.precision = 'street'
           AND legacy.country_code = 'US'
           AND NOT ({legacy_coordinate_missing})
      GROUP BY eligible.target_row_id
    )
    """


def inherit_archive_coordinates_sql(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    """Inherit coordinates from one exact older identity without changing identity fields."""
    target_coordinate_missing = coordinate_missing_or_invalid_sql("target")
    legacy_coordinate_missing = coordinate_missing_or_invalid_sql("legacy")
    eligible_targets_sql = archive_coordinate_eligible_targets_sql(
        db_schema,
        table_name,
        target_coordinate_missing,
        coordinate_scope_table=coordinate_scope_table,
    )
    candidate_groups_sql = archive_coordinate_candidate_groups_sql(
        db_schema,
        legacy_coordinate_missing,
    )
    return f"""
    WITH {eligible_targets_sql},
    {candidate_groups_sql},
    inherited AS (
        UPDATE {db_schema}.{table_name} AS target
           SET lat = candidates.lat,
               long = candidates.long
          FROM candidate_groups AS candidates
         WHERE target.ctid = candidates.target_row_id
           AND candidates.candidate_count = 1
           AND ({target_coordinate_missing})
        RETURNING 1
    )
    SELECT
        (SELECT COUNT(*)::bigint FROM inherited) AS inherited_rows,
        (
            SELECT COUNT(*)::bigint
              FROM candidate_groups
             WHERE candidate_count > 1
        ) AS ambiguous_rows;
    """


async def inherit_archive_coordinates(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
    execute: Callable[[str, str, str | None], Awaitable[dict[str, int]]] | None = None,
) -> dict[str, int]:
    """Run legacy archive coordinate inheritance and return inherited and ambiguous counts."""
    if execute is not None:
        return await execute(db_schema, table_name, coordinate_scope_table)
    database = unified_override("db", default_db)
    inherit_sql_fn = unified_override("_inherit_archive_coordinates_sql", inherit_archive_coordinates_sql)
    outcome_rows = await preparation_admission.read_all(
        database, inherit_sql_fn(db_schema, table_name, coordinate_scope_table=coordinate_scope_table)
    )
    if not outcome_rows:
        return {"inherited_rows": 0, "ambiguous_rows": 0}
    metrics = row_mapping(outcome_rows[0])
    return {
        "inherited_rows": int(metrics.get("inherited_rows") or 0),
        "ambiguous_rows": int(metrics.get("ambiguous_rows") or 0),
    }


def clear_invalid_coordinates_sql(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    """Build SQL nulling out-of-range or zero-island coordinates."""
    if coordinate_scope_table:
        return f"""
        UPDATE {db_schema}.{table_name} AS t
           SET lat = NULL,
               long = NULL
          FROM {db_schema}.{coordinate_scope_table} AS scope
         WHERE t.location_key = scope.location_key
           AND ({coordinate_invalid_sql("t")});
        """
    return f"""
    UPDATE {db_schema}.{table_name} AS t
       SET lat = NULL,
           long = NULL
     WHERE {coordinate_invalid_sql("t")};
    """


def entity_address_provider_npi_expr(row_alias: str | None = None) -> str:
    prefix = f"{row_alias}." if row_alias else ""
    return (
        f"COALESCE({prefix}npi, {prefix}inferred_npi, CASE\n"
        f"            WHEN {prefix}entity_type = 'npi' AND {prefix}entity_id ~ '^[0-9]+$'\n"
        f"                THEN {prefix}entity_id::bigint\n"
        f"            ELSE NULL::bigint\n"
        f"        END)"
    )


def same_provider_field_aggregate(column_name: str, sql_type: str = "varchar") -> str:
    return (
        f"(ARRAY_AGG({column_name} ORDER BY source_count DESC, updated_at DESC NULLS LAST, location_key) "
        f"FILTER (WHERE {column_name} IS NOT NULL))[1]::{sql_type} AS {column_name}"
    )


def same_provider_coordinate_aggregate(column_name: str) -> str:
    order_clause = "ORDER BY source_count DESC, updated_at DESC NULLS LAST, location_key"
    return (
        f"COALESCE((ARRAY_AGG({column_name} {order_clause}) FILTER (WHERE lat IS NOT NULL AND long IS NOT NULL))[1], "
        f"(ARRAY_AGG({column_name} {order_clause}))[1])::numeric AS {column_name}"
    )


def same_provider_update_needed_sql(target_coordinate_missing: str) -> str:
    return f"""
            {phone_consensus.same_provider_contact_update_needed_sql()}
         OR (({target_coordinate_missing}) AND grouped_fields.lat IS NOT NULL AND grouped_fields.long IS NOT NULL)
    """


def same_provider_source_rows_sql(db_schema: str, table_name: str, *, is_scoped: bool) -> str:
    """Build the source_rows CTE for same-provider contact and coordinate backfill."""
    provider_npi_sql = entity_address_provider_npi_expr()
    # Only scoped rows can change, so only their provider addresses need a group. An address key alone
    # would keep most rows: busy addresses are shared by many providers.
    scope_filter = (
        f" AND (address_key, {provider_npi_sql}) IN (SELECT address_key, provider_npi FROM scoped_targets)"
        if is_scoped
        else ""
    )
    return f"""
    source_rows AS MATERIALIZED (
        SELECT
            location_key,
            {provider_npi_sql} AS provider_npi,
            address_key,
            telephone_number,
            phone_number,
            phone_extension,
            fax_number,
            fax_number_digits,
            fax_extension,
            lat,
            long,
            source_count,
            updated_at
          FROM {db_schema}.{table_name}
         WHERE address_key IS NOT NULL{scope_filter}
    )
    """


def same_provider_grouped_fields_sql() -> str:
    """Build the grouped_fields CTE aggregating contacts and coordinates per provider address."""
    return f"""
    grouped_fields AS MATERIALIZED (
        SELECT
            provider_npi,
            address_key,
            {phone_consensus.same_provider_atomic_phone_grouped_sql()},
            {same_provider_coordinate_aggregate("lat")},
            {same_provider_coordinate_aggregate("long")}
          FROM source_rows
         WHERE provider_npi IS NOT NULL
           AND (
                telephone_number IS NOT NULL
             OR phone_number IS NOT NULL
             OR fax_number IS NOT NULL
             OR fax_number_digits IS NOT NULL
             OR (lat IS NOT NULL AND long IS NOT NULL)
           )
      GROUP BY provider_npi, address_key
    )
    """


def same_provider_set_clause_sql(target_coordinate_missing: str) -> str:
    contact_exprs = phone_consensus.same_provider_atomic_contact_expressions()
    return f"""
           telephone_number = {contact_exprs["telephone_number"]},
           phone_number = {contact_exprs["phone_number"]},
           phone_extension = {contact_exprs["phone_extension"]},
           fax_number = {contact_exprs["fax_number"]},
           fax_number_digits = {contact_exprs["fax_number_digits"]},
           fax_extension = {contact_exprs["fax_extension"]},
           lat = CASE WHEN {target_coordinate_missing} THEN grouped_fields.lat ELSE target_row.lat END,
           long = CASE WHEN {target_coordinate_missing} THEN grouped_fields.long ELSE target_row.long END
    """


def backfill_same_provider_address_fields_sql(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    """Fill missing contacts and coordinates from same-provider rows at the same address key."""
    target_coordinate_missing = coordinate_missing_or_invalid_sql("target_row")
    scoped_targets_sql = ""
    target_scope_filter = ""
    if coordinate_scope_table:
        scoped_targets_sql = f"""scoped_targets AS MATERIALIZED (
        SELECT target_row.ctid AS target_row_id, target_row.address_key,
               {entity_address_provider_npi_expr("target_row")} AS provider_npi
          FROM {db_schema}.{coordinate_scope_table} AS scope
          JOIN {db_schema}.{table_name} AS target_row
            ON target_row.location_key = scope.location_key
    ),
    """
        target_scope_filter = "\n       AND target_row.ctid = scoped_targets.target_row_id"
    return f"""
    WITH {scoped_targets_sql}{
        same_provider_source_rows_sql(db_schema, table_name, is_scoped=bool(coordinate_scope_table))
    },
    {same_provider_grouped_fields_sql()}
    UPDATE {db_schema}.{table_name} AS target_row
       SET {same_provider_set_clause_sql(target_coordinate_missing)}
      FROM grouped_fields{", scoped_targets" if coordinate_scope_table else ""}
     WHERE target_row.address_key IS NOT NULL
       AND target_row.address_key = grouped_fields.address_key
       AND {entity_address_provider_npi_expr("target_row")} = grouped_fields.provider_npi
       {target_scope_filter}
       AND ({same_provider_update_needed_sql(target_coordinate_missing)}
       );
    """

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for Provider Directory location coordinate and address-key backfills."""

from __future__ import annotations

from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import (
    _coordinate_from_location_sql,
    _coordinate_pair_plausible_sql,
    _coordinate_text_sql,
)

__all__ = (
    "_location_candidates_cte",
    "_location_key_batch_ctes",
    "_location_key_batch_update_sql",
    "_location_resolved_ctes",
    "_location_resolved_fields_sql",
    "_location_scope_clauses",
    "_location_seen_clause",
    "_provider_directory_location_address_scope_sql",
    "_provider_directory_location_coordinate_batch_body",
    "_provider_directory_location_coordinate_scopes",
    "_provider_directory_location_coordinate_sql_map",
    "_provider_directory_location_coordinate_where_sql",
    "provider_directory_address_key_batch_sql",
    "provider_directory_location_address_key_batch_sql",
    "provider_directory_location_address_key_sql",
    "provider_directory_location_coordinate_batch_sql",
)


def _provider_directory_location_coordinate_sql_map(source_alias: str) -> dict[str, str]:
    location_country_expr = monolith_attr("_country_restore_default_us_sql")(f"{source_alias}.country_code")
    raw_lat = f"({source_alias}.latitude)::numeric"
    raw_long = f"({source_alias}.longitude)::numeric"
    numeric_re = r"^-?[0-9]+(\.[0-9]+)?$"
    numeric_guard = f"{source_alias}.latitude ~ '{numeric_re}' AND {source_alias}.longitude ~ '{numeric_re}'"
    normalized_lat_expr = monolith_override("_coordinate_from_location_sql", _coordinate_from_location_sql)(
        f"{source_alias}.latitude",
        f"{source_alias}.longitude",
        location_country_expr,
        axis="lat",
    )
    normalized_long_expr = monolith_override("_coordinate_from_location_sql", _coordinate_from_location_sql)(
        f"{source_alias}.latitude",
        f"{source_alias}.longitude",
        location_country_expr,
        axis="long",
    )
    return {
        "location_country_expr": location_country_expr,
        "raw_lat": raw_lat,
        "raw_long": raw_long,
        "numeric_guard": numeric_guard,
        "normalized_lat_expr": normalized_lat_expr,
        "normalized_long_expr": normalized_long_expr,
    }


def _provider_directory_location_coordinate_scopes(
    source_alias: str,
    *,
    db_schema: str,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...] | None,
    seen_table: str | None,
) -> list[str]:
    scope_clause_list: list[str] = []
    if run_id is not None and not seen_table:
        scope_clause_list.append(f"{source_alias}.last_seen_run_id = CAST(:run_id AS varchar)")
    if source_ids:
        scope_clause_list.append(f"{source_alias}.source_id = ANY(CAST(:source_ids AS varchar[]))")
    if seen_table:
        seen_ref = monolith_attr("_qt")(db_schema, seen_table)
        seen_run_filter = "AND seen.run_id = CAST(:run_id AS varchar)" if run_id is not None else ""
        scope_clause_list.append(
            f"""EXISTS (
                SELECT 1
                  FROM {seen_ref} AS seen
                 WHERE seen.resource_type = 'Location'
                   {seen_run_filter}
                   AND seen.source_id = {source_alias}.source_id
                   AND seen.resource_id = {source_alias}.resource_id
            )"""
        )
    scope_clause_list.append(
        f"""(
            CAST(:after_source_id AS varchar) IS NULL
            OR ({source_alias}.source_id, {source_alias}.resource_id)
                > (CAST(:after_source_id AS varchar), CAST(:after_resource_id AS varchar))
        )"""
    )
    return scope_clause_list


def _provider_directory_location_coordinate_where_sql(
    source_alias: str,
    coordinate_expr_map: dict[str, str],
    scope_clause_list: list[str],
) -> str:
    where_clause_list = [
        f"NULLIF(BTRIM(COALESCE({source_alias}.latitude, '')), '') IS NOT NULL",
        f"NULLIF(BTRIM(COALESCE({source_alias}.longitude, '')), '') IS NOT NULL",
        coordinate_expr_map["numeric_guard"],
        "NOT ("
        + monolith_override("_coordinate_pair_plausible_sql", _coordinate_pair_plausible_sql)(
            coordinate_expr_map["raw_lat"],
            coordinate_expr_map["raw_long"],
            coordinate_expr_map["location_country_expr"],
        )
        + ")",
        f"({coordinate_expr_map['normalized_lat_expr']}) IS NOT NULL",
        f"({coordinate_expr_map['normalized_long_expr']}) IS NOT NULL",
        *scope_clause_list,
    ]
    return " AND ".join(f"({clause})" for clause in where_clause_list)


def _provider_directory_location_coordinate_batch_body(
    source_alias: str,
    location_ref: str,
    coordinate_expr_map: dict[str, str],
    where_sql: str,
) -> str:
    normalized_latitude_sql = monolith_override("_coordinate_text_sql", _coordinate_text_sql)(
        coordinate_expr_map["normalized_lat_expr"]
    )
    normalized_longitude_sql = monolith_override("_coordinate_text_sql", _coordinate_text_sql)(
        coordinate_expr_map["normalized_long_expr"]
    )
    return f"""
    WITH candidates AS MATERIALIZED (
        SELECT
            {source_alias}.source_id,
            {source_alias}.resource_id,
            {normalized_latitude_sql} AS normalized_latitude,
            {normalized_longitude_sql} AS normalized_longitude
          FROM {location_ref} AS {source_alias}
         WHERE {where_sql}
         ORDER BY {source_alias}.source_id,
                  {source_alias}.resource_id
         LIMIT CAST(:batch_size AS integer)
    ),
    updated AS (
        UPDATE {location_ref} AS loc
           SET latitude = candidates.normalized_latitude,
               longitude = candidates.normalized_longitude,
               updated_at = now()
          FROM candidates
         WHERE loc.source_id = candidates.source_id
           AND loc.resource_id = candidates.resource_id
           AND candidates.normalized_latitude IS NOT NULL
           AND candidates.normalized_longitude IS NOT NULL
           AND (
                loc.latitude IS DISTINCT FROM candidates.normalized_latitude
             OR loc.longitude IS DISTINCT FROM candidates.normalized_longitude
           )
         RETURNING loc.source_id,
                   loc.resource_id
    )
    SELECT
        (SELECT COUNT(*) FROM candidates)::bigint AS candidate_rows,
        (SELECT COUNT(*) FROM updated)::bigint AS updated_rows,
        (SELECT source_id FROM candidates ORDER BY source_id DESC, resource_id DESC LIMIT 1)::varchar
            AS last_source_id,
        (SELECT resource_id FROM candidates ORDER BY source_id DESC, resource_id DESC LIMIT 1)::varchar
            AS last_resource_id;
    """


def provider_directory_location_coordinate_batch_sql(
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    seen_table: str | None = None,
) -> str:
    """Normalize stored FHIR Location coordinates in bounded keyset batches."""

    schema = db_schema or monolith_attr("_schema")()
    source_alias = "loc_src"
    location_ref = monolith_attr("_qt")(schema, "provider_directory_location")
    coordinate_expr_map = monolith_override(
        "_provider_directory_location_coordinate_sql_map", _provider_directory_location_coordinate_sql_map
    )(source_alias)
    scope_clause_list = monolith_override(
        "_provider_directory_location_coordinate_scopes", _provider_directory_location_coordinate_scopes
    )(
        source_alias,
        db_schema=schema,
        run_id=run_id,
        source_ids=source_ids,
        seen_table=seen_table,
    )
    where_sql = monolith_override(
        "_provider_directory_location_coordinate_where_sql", _provider_directory_location_coordinate_where_sql
    )(
        source_alias,
        coordinate_expr_map,
        scope_clause_list,
    )
    return monolith_override(
        "_provider_directory_location_coordinate_batch_body", _provider_directory_location_coordinate_batch_body
    )(
        source_alias,
        location_ref,
        coordinate_expr_map,
        where_sql,
    )


def _provider_directory_location_address_scope_sql(
    schema: str,
    *,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...] | None,
    seen_table: str | None,
) -> tuple[str, str]:
    """Build the legacy unbounded Location source and scope clauses."""

    source_alias = "loc_src"
    location_ref = monolith_attr("_qt")(schema, "provider_directory_location")
    raw_state_expr = f"COALESCE(NULLIF({source_alias}.state_name, ''), {source_alias}.state_code)"
    normalized_country_expr = monolith_attr("_country_restore_sql")(f"{source_alias}.country_code")
    needs_work_clauses = [
        f"{source_alias}.address_key IS NULL",
        f"{source_alias}.zip5 IS NULL",
        f"{source_alias}.city_name IS NULL",
        f"{source_alias}.state_code IS NULL",
        f"{source_alias}.city_norm IS NULL",
        f"{raw_state_expr} ~ '^[0-9]{{1,2}}$'",
        f"(NULLIF({normalized_country_expr}, '') IS NOT NULL AND "
        f"{source_alias}.country_code IS DISTINCT FROM {normalized_country_expr})",
    ]
    scope_clauses: list[str] = []
    from_sql = f"FROM {location_ref} AS {source_alias}"
    if run_id is not None and not seen_table:
        scope_clauses.append(f"{source_alias}.last_seen_run_id = CAST(:run_id AS varchar)")
    if source_ids:
        scope_clauses.append(f"{source_alias}.source_id = ANY(CAST(:source_ids AS varchar[]))")
    if seen_table:
        seen_ref = monolith_attr("_qt")(schema, seen_table)
        seen_run_filter = "AND seen.run_id = CAST(:run_id AS varchar)" if run_id is not None else ""
        from_sql = f"""
          FROM (
                SELECT DISTINCT seen.source_id,
                       seen.resource_id
                  FROM {seen_ref} AS seen
                 WHERE seen.resource_type = 'Location'
                   {seen_run_filter}
               ) AS seen_scope
          JOIN {location_ref} AS {source_alias}
            ON {source_alias}.source_id = seen_scope.source_id
           AND {source_alias}.resource_id = seen_scope.resource_id
        """
    where_clauses = [f"({' OR '.join(needs_work_clauses)})", *scope_clauses]
    return from_sql, " AND ".join(where_clauses)


def provider_directory_location_address_key_sql(
    db_schema: str | None = None,
    *,
    restore_state_from_zip: bool = True,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    seen_table: str | None = None,
) -> str:
    """Stamp imported FHIR Location rows with the shared canonical address key."""

    schema = db_schema or monolith_attr("_schema")()
    qschema = monolith_attr("_q")(schema)
    location_ref = monolith_attr("_qt")(schema, "provider_directory_location")
    source_alias = "loc_src"
    raw_state_expr = f"COALESCE(NULLIF({source_alias}.state_name, ''), {source_alias}.state_code)"
    normalized_state_expr = monolith_attr("_state_fips_restore_sql")(raw_state_expr)
    normalized_country_expr = monolith_attr("_country_restore_sql")(f"{source_alias}.country_code")
    zip_state_select = "geo.state::varchar" if restore_state_from_zip else "NULL::varchar"
    zip_city_select = "geo.city::varchar" if restore_state_from_zip else "NULL::varchar"
    zip_state_join = (
        f"""
          LEFT JOIN {monolith_attr("_qt")(schema, "geo_zip_lookup")} AS geo
            ON geo.zip_code = normalized.source_zip5
        """
        if restore_state_from_zip
        else ""
    )
    from_sql, where_sql = monolith_override(
        "_provider_directory_location_address_scope_sql", _provider_directory_location_address_scope_sql
    )(
        schema,
        run_id=run_id,
        source_ids=source_ids,
        seen_table=seen_table,
    )
    return monolith_attr("_render_provider_directory_sql")(
        "provider_directory_location_address_key.sql",
        {
            "SOURCE_ALIAS": source_alias,
            "SCHEMA_REF": qschema,
            "NORMALIZED_COUNTRY_SQL": normalized_country_expr,
            "RAW_STATE_SQL": raw_state_expr,
            "NORMALIZED_STATE_SQL": normalized_state_expr,
            "FROM_SQL": from_sql,
            "WHERE_SQL": where_sql,
            "ZIP_STATE_SQL": zip_state_select,
            "ZIP_CITY_SQL": zip_city_select,
            "ZIP_STATE_JOIN_SQL": zip_state_join,
            "LOCATION_REF": location_ref,
        },
    )


def _location_seen_clause(
    schema: str,
    seen_table: str,
    run_id: str | None,
    source_alias: str,
) -> str:
    """Return the optional run-owned seen-table predicate."""

    seen_run_filter = "AND seen.run_id = CAST(:run_id AS varchar)" if run_id is not None else ""
    return f"""EXISTS (
        SELECT 1
          FROM {monolith_attr("_qt")(schema, seen_table)} AS seen
         WHERE seen.resource_type = 'Location'
           {seen_run_filter}
           AND seen.source_id = {source_alias}.source_id
           AND seen.resource_id = {source_alias}.resource_id
    )"""


def _location_scope_clauses(
    schema: str,
    source_alias: str,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...] | None,
    seen_table: str | None,
) -> list[str]:
    """Return run, source, and keyset predicates."""

    clauses: list[str] = []
    if run_id is not None and not seen_table:
        clauses.append(f"{source_alias}.last_seen_run_id = CAST(:run_id AS varchar)")
    if source_ids:
        clauses.append(f"{source_alias}.source_id = ANY(CAST(:source_ids AS varchar[]))")
    if seen_table:
        clauses.append(
            monolith_override("_location_seen_clause", _location_seen_clause)(schema, seen_table, run_id, source_alias)
        )
    clauses.append(
        f"""(
            CAST(:after_source_id AS varchar) IS NULL
            OR ({source_alias}.source_id, {source_alias}.resource_id)
                > (CAST(:after_source_id AS varchar), CAST(:after_resource_id AS varchar))
        )"""
    )
    return clauses


def _location_candidates_cte(
    schema: str,
    where_sql: str,
    raw_state_sql: str,
    normalized_state_sql: str,
    normalized_country_sql: str,
) -> str:
    """Return the bounded Location candidate CTE."""

    qschema = monolith_attr("_q")(schema)
    return f"""
    WITH candidates AS MATERIALIZED (
        SELECT loc_src.source_id, loc_src.resource_id,
               loc_src.first_line, loc_src.second_line,
               loc_src.city_name, loc_src.state_name, loc_src.state_code,
               loc_src.postal_code, loc_src.zip5, loc_src.city_norm,
               loc_src.country_code, loc_src.address_key,
               {qschema}.addr_zip5_norm_v1(loc_src.postal_code)::varchar AS source_zip5,
               {normalized_country_sql} AS normalized_country,
               {raw_state_sql} AS raw_state,
               {normalized_state_sql} AS normalized_state
          FROM {monolith_attr("_qt")(schema, "provider_directory_location")} AS loc_src
         WHERE {where_sql}
         ORDER BY loc_src.source_id, loc_src.resource_id
         LIMIT CAST(:batch_size AS integer)
    )
    """


def _location_resolved_ctes(schema: str, restore_state_from_zip: bool) -> str:
    """Return ZIP-enriched Location resolution CTEs."""

    zip_state_sql = "geo.state::varchar" if restore_state_from_zip else "NULL::varchar"
    zip_city_sql = "geo.city::varchar" if restore_state_from_zip else "NULL::varchar"
    zip_join_sql = (
        f"LEFT JOIN {monolith_attr('_qt')(schema, 'geo_zip_lookup')} AS geo ON geo.zip_code = normalized.source_zip5"
        if restore_state_from_zip
        else ""
    )
    return f""",
    normalized AS (SELECT * FROM candidates),
    resolved AS (
        SELECT normalized.*,
               CASE WHEN NULLIF(BTRIM(COALESCE(normalized.normalized_state::varchar, '')), '') IS NULL
                    THEN {zip_state_sql} ELSE NULL::varchar END AS zip_restored_state,
               CASE WHEN NULLIF(BTRIM(COALESCE(normalized.city_name::varchar, '')), '') IS NULL
                    THEN {zip_city_sql} ELSE NULL::varchar END AS zip_restored_city,
               COALESCE(NULLIF(BTRIM(normalized.normalized_state::varchar), ''), {zip_state_sql}) AS resolved_state,
               COALESCE(NULLIF(BTRIM(normalized.city_name::varchar), ''), {zip_city_sql}) AS resolved_city
          FROM normalized {zip_join_sql}
    )
    """


def _location_key_batch_ctes(
    schema: str,
    *,
    restore_state_from_zip: bool,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...] | None,
    seen_table: str | None,
) -> str:
    """Build the shared resolved keyset CTEs for SQL and native stamping."""

    raw_state_sql = "COALESCE(NULLIF(loc_src.state_name, ''), loc_src.state_code)"
    normalized_state_sql = monolith_attr("_state_fips_restore_sql")(raw_state_sql)
    normalized_country_sql = monolith_attr("_country_restore_sql")("loc_src.country_code")
    needs_work_clauses = [
        f"loc_src.{field} IS NULL" for field in ("address_key", "zip5", "city_name", "state_code", "city_norm")
    ]
    needs_work_clauses.extend(
        (
            f"{raw_state_sql} ~ '^[0-9]{{1,2}}$'",
            f"(NULLIF({normalized_country_sql}, '') IS NOT NULL AND "
            f"loc_src.country_code IS DISTINCT FROM {normalized_country_sql})",
        )
    )
    scope = monolith_override("_location_scope_clauses", _location_scope_clauses)(
        schema, "loc_src", run_id, source_ids, seen_table
    )
    where_sql = " AND ".join([f"({' OR '.join(needs_work_clauses)})", *scope])
    return monolith_override("_location_candidates_cte", _location_candidates_cte)(
        schema,
        where_sql,
        raw_state_sql,
        normalized_state_sql,
        normalized_country_sql,
    ) + monolith_override("_location_resolved_ctes", _location_resolved_ctes)(schema, restore_state_from_zip)


def _location_resolved_fields_sql(schema: str) -> str:
    """Return fields whose SQL values must match the native canonicalizer."""

    qschema = monolith_attr("_q")(schema)
    return f"""
            source_zip5 AS computed_zip5,
            {qschema}.addr_state_code_v1(resolved_state)::varchar AS computed_state_code,
            {qschema}.addr_city_norm_v1(resolved_city)::varchar AS computed_city_norm,
            CASE
                WHEN NULLIF(BTRIM(COALESCE(city_name::varchar, '')), '') IS NULL
                 AND zip_restored_city IS NOT NULL
                    THEN zip_restored_city::varchar
                ELSE NULL::varchar
            END AS restored_city_name,
            CASE
                WHEN raw_state ~ '^[0-9]{{1,2}}$'
                    THEN {qschema}.addr_state_code_v1(resolved_state)::varchar
                WHEN NULLIF(BTRIM(COALESCE(raw_state::varchar, '')), '') IS NULL
                 AND zip_restored_state IS NOT NULL
                    THEN {qschema}.addr_state_code_v1(zip_restored_state)::varchar
                ELSE NULL::varchar
            END AS restored_state_name,
            normalized_country
    """


def _location_key_batch_update_sql(location_ref: str) -> str:
    return f"""updated AS (
        UPDATE {location_ref} AS loc
           SET address_key = keyed.computed_address_key::text,
               zip5 = COALESCE(keyed.computed_zip5, loc.zip5),
               city_name = COALESCE(keyed.restored_city_name, loc.city_name),
               state_name = COALESCE(keyed.restored_state_name, loc.state_name),
               state_code = COALESCE(keyed.computed_state_code, loc.state_code),
               city_norm = COALESCE(keyed.computed_city_norm, loc.city_norm),
               country_code = COALESCE(keyed.normalized_country, loc.country_code),
               updated_at = now()
          FROM keyed
         WHERE loc.source_id = keyed.source_id
           AND loc.resource_id = keyed.resource_id
           AND keyed.computed_address_key IS NOT NULL
           AND (
                loc.address_key IS DISTINCT FROM keyed.computed_address_key::text
             OR loc.zip5 IS DISTINCT FROM COALESCE(keyed.computed_zip5, loc.zip5)
             OR loc.city_name IS DISTINCT FROM COALESCE(keyed.restored_city_name, loc.city_name)
             OR loc.state_name IS DISTINCT FROM COALESCE(keyed.restored_state_name, loc.state_name)
             OR loc.state_code IS DISTINCT FROM COALESCE(keyed.computed_state_code, loc.state_code)
             OR loc.city_norm IS DISTINCT FROM COALESCE(keyed.computed_city_norm, loc.city_norm)
             OR loc.country_code IS DISTINCT FROM COALESCE(keyed.normalized_country, loc.country_code)
           )
         RETURNING loc.source_id,
                   loc.resource_id
    )
    SELECT
        (SELECT COUNT(*) FROM candidates)::bigint AS candidate_rows,
        (SELECT COUNT(*) FROM updated)::bigint AS updated_rows,
        (SELECT source_id FROM candidates ORDER BY source_id DESC, resource_id DESC LIMIT 1)::varchar
            AS last_source_id,
        (SELECT resource_id FROM candidates ORDER BY source_id DESC, resource_id DESC LIMIT 1)::varchar
            AS last_resource_id;"""


def provider_directory_address_key_batch_sql(
    db_schema: str | None = None,
    *,
    restore_state_from_zip: bool = True,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    seen_table: str | None = None,
) -> str:
    """Stamp a bounded keyset batch of FHIR Location rows with address keys."""

    schema = db_schema or monolith_attr("_schema")()
    qschema = monolith_attr("_q")(schema)
    location_ref = monolith_attr("_qt")(schema, "provider_directory_location")
    resolved_ctes = monolith_override("_location_key_batch_ctes", _location_key_batch_ctes)(
        schema,
        restore_state_from_zip=restore_state_from_zip,
        run_id=run_id,
        source_ids=source_ids,
        seen_table=seen_table,
    )
    resolved_fields = monolith_override("_location_resolved_fields_sql", _location_resolved_fields_sql)(schema)
    return f"""
    {resolved_ctes},
    keyed AS (
        SELECT
            source_id,
            resource_id,
            {qschema}.addr_key_v1(
                first_line,
                second_line,
                resolved_city,
                resolved_state,
                postal_code,
                COALESCE(NULLIF(normalized_country, ''), 'US')
            ) AS computed_address_key,
            {resolved_fields}
          FROM resolved
    ),
    {monolith_override("_location_key_batch_update_sql", _location_key_batch_update_sql)(location_ref)}
    """


provider_directory_location_address_key_batch_sql = provider_directory_address_key_batch_sql

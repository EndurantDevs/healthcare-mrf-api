# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL pg_temp staging, set-based geocoding, and enrichment for custom network CSV imports."""

from __future__ import annotations

import os
import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text

from process.custom_network_csv_parser import ParsedCustomNetworkCSV
from process.custom_network_schema import (
    CUSTOM_NETWORK_ADDRESS_SCORE,
    CUSTOM_NETWORK_SCHEMA,
)

GEO_DISPERSION_MAX_DEGREES = 0.005
COPY_BATCH_SIZE = 10_000
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_TEMP_TABLE_PG_TYPES: dict[str, tuple[str, ...]] = {
    "cn_member_stage": ("int8", "text", "text", "text"),
    "cn_addr_stage": (
        "uuid",
        "uuid",
        "text",
        "text",
        "text",
        "text",
        "varchar",
        "varchar",
        "varchar",
        "text",
        "text",
        "text",
    ),
    "cn_loc_link_stage": ("int8", "uuid", "varchar", "uuid", "varchar"),
}


@dataclass(frozen=True, slots=True)
class VersionBuildStats:
    """Aggregate member, geocoding, and ungeocoded sample counts for a staged version."""

    member_count: int = 0
    type1_count: int = 0
    type2_count: int = 0
    unknown_npi_count: int = 0
    location_count: int = 0
    geocoded_archive_count: int = 0
    geocoded_openaddresses_count: int = 0
    reused_coord_count: int = 0
    ungeocoded_link_count: int = 0
    ungeocoded_items: tuple[dict[str, Any], ...] = ()


def mrf_schema() -> str:
    """Return the validated MRF database schema identifier from environment."""
    schema = (os.getenv("HLTHPRT_DB_SCHEMA") or "mrf").strip() or "mrf"
    if not _SAFE_IDENT_RE.fullmatch(schema):
        raise ValueError(f"Unsafe DB schema identifier: {schema!r}")
    return schema


def quote_ident(ident: str) -> str:
    """Double-quote a validated PostgreSQL identifier."""
    if not _SAFE_IDENT_RE.fullmatch(ident):
        raise ValueError(f"Unsafe SQL identifier: {ident!r}")
    return f'"{ident}"'


def quote_table(schema: str, table: str) -> str:
    """Return a validated schema-qualified PostgreSQL relation reference."""
    return f"{quote_ident(schema)}.{quote_ident(table)}"


def row_mapping(db_row: Any) -> dict[str, Any]:
    """Convert a SQLAlchemy row or dict into a plain dictionary."""
    if db_row is None:
        return {}
    mapping = getattr(db_row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(db_row, dict):
        return dict(db_row)
    return {}


async def has_readable_table(conn: Any, qualified_name: str) -> bool:
    """Return True if the relation exists and the current role holds SELECT privilege."""
    query_res = await conn.execute(
        text(
            "SELECT to_regclass(:rel) IS NOT NULL "
            "AND COALESCE(pg_catalog.has_table_privilege(to_regclass(:rel), 'SELECT'), false)"
        ),
        {"rel": qualified_name},
    )
    return bool(query_res.scalar())


async def _copy_via_psycopg(
    driver_connection: Any,
    table_name: str,
    columns: Sequence[str],
    staged_tuples: Sequence[tuple[Any, ...]],
    batch_size: int,
) -> None:
    col_sql = ", ".join(quote_ident(col) for col in columns)
    pg_types = _TEMP_TABLE_PG_TYPES.get(table_name)
    async with driver_connection.cursor() as cursor:
        for offset in range(0, len(staged_tuples), batch_size):
            batch = staged_tuples[offset : offset + batch_size]
            copy_sql = f"COPY pg_temp.{quote_ident(table_name)} ({col_sql}) FROM STDIN (FORMAT BINARY)"
            async with cursor.copy(copy_sql) as native_copy:
                if pg_types is not None:
                    native_copy.set_types(pg_types)
                for entry in batch:
                    await native_copy.write_row(entry)


async def copy_temp_rows(
    conn: Any,
    table_name: str,
    columns: Sequence[str],
    staged_tuples: Sequence[tuple[Any, ...]],
    *,
    batch_size: int = COPY_BATCH_SIZE,
) -> None:
    """Load tuples into a `pg_temp` table via bounded native PostgreSQL COPY."""
    if not staged_tuples:
        return None
    direct_copy = getattr(conn, "copy_records_to_table", None)
    if callable(direct_copy):
        for offset in range(0, len(staged_tuples), batch_size):
            await direct_copy(
                table_name,
                schema_name="pg_temp",
                columns=tuple(columns),
                records=staged_tuples[offset : offset + batch_size],
            )
        return None

    raw_connection = await conn.get_raw_connection()
    driver_connection = getattr(raw_connection, "driver_connection", raw_connection)
    driver_name = getattr(getattr(conn, "dialect", None), "driver", "")
    if driver_name == "asyncpg" or callable(getattr(driver_connection, "copy_records_to_table", None)):
        for offset in range(0, len(staged_tuples), batch_size):
            await driver_connection.copy_records_to_table(
                table_name,
                schema_name="pg_temp",
                columns=tuple(columns),
                records=staged_tuples[offset : offset + batch_size],
            )
        return None
    if driver_name == "psycopg":
        await _copy_via_psycopg(driver_connection, table_name, columns, staged_tuples, batch_size)
        return None
    raise RuntimeError(f"Unsupported PostgreSQL COPY driver: {driver_name!r}")


async def _create_temp_staging_tables(conn: Any) -> None:
    await conn.execute(
        text(
            """
            CREATE TEMP TABLE cn_member_stage (
                npi bigint NOT NULL,
                csv_business_name text NULL,
                tin text NULL,
                notes text NULL
            ) ON COMMIT DROP
            """
        )
    )
    await conn.execute(
        text(
            """
            CREATE TEMP TABLE cn_addr_stage (
                address_key uuid NOT NULL,
                premise_key uuid NULL,
                first_line text NULL,
                second_line text NULL,
                city_name text NULL,
                city_norm text NULL,
                state_code varchar(2) NULL,
                zip5 varchar(5) NULL,
                zip4 varchar(4) NULL,
                country_code varchar(8) NOT NULL,
                formatted_address text NULL,
                house_number text NULL,
                street_match_key text NULL,
                lat double precision NULL,
                long double precision NULL,
                geo_source text NULL,
                zip5_valid boolean NOT NULL DEFAULT false
            ) ON COMMIT DROP
            """
        )
    )
    await conn.execute(
        text(
            """
            CREATE TEMP TABLE cn_loc_link_stage (
                npi bigint NOT NULL,
                address_key uuid NOT NULL,
                location_key varchar(64) NOT NULL,
                location_id uuid NOT NULL,
                zip4 varchar(4) NULL
            ) ON COMMIT DROP
            """
        )
    )


async def _copy_parsed_to_temp_tables(conn: Any, parsed: ParsedCustomNetworkCSV) -> int:
    member_tuples = [(member.npi, member.csv_business_name, member.tin, member.notes) for member in parsed.members]
    await copy_temp_rows(conn, "cn_member_stage", ("npi", "csv_business_name", "tin", "notes"), member_tuples)

    unique_addrs_by_key: dict[str, tuple[Any, ...]] = {}
    link_tuples: list[tuple[Any, ...]] = []
    for loc in parsed.locations:
        addr_uuid = uuid.UUID(loc.address_key)
        premise_uuid = uuid.UUID(loc.premise_key) if loc.premise_key else None
        link_tuples.append((loc.npi, addr_uuid, loc.location_key, uuid.UUID(loc.location_id), loc.zip4))
        if loc.address_key not in unique_addrs_by_key:
            unique_addrs_by_key[loc.address_key] = (
                addr_uuid,
                premise_uuid,
                loc.first_line,
                loc.second_line,
                loc.city_name,
                loc.city_norm,
                loc.state_code,
                loc.zip5,
                loc.country_code,
                loc.formatted_address,
                loc.house_number,
                loc.street_match_key,
            )

    addr_cols = (
        "address_key",
        "premise_key",
        "first_line",
        "second_line",
        "city_name",
        "city_norm",
        "state_code",
        "zip5",
        "country_code",
        "formatted_address",
        "house_number",
        "street_match_key",
    )
    await copy_temp_rows(conn, "cn_addr_stage", addr_cols, list(unique_addrs_by_key.values()))
    await copy_temp_rows(
        conn,
        "cn_loc_link_stage",
        ("npi", "address_key", "location_key", "location_id", "zip4"),
        link_tuples,
    )
    for stmt in (
        "CREATE INDEX ON pg_temp.cn_member_stage (npi)",
        "CREATE INDEX ON pg_temp.cn_addr_stage (address_key)",
        "CREATE INDEX ON pg_temp.cn_addr_stage (premise_key) WHERE premise_key IS NOT NULL",
        "ANALYZE pg_temp.cn_member_stage",
        "ANALYZE pg_temp.cn_addr_stage",
        "ANALYZE pg_temp.cn_loc_link_stage",
    ):
        await conn.execute(text(stmt))
    return len(unique_addrs_by_key)


async def _geocode_from_carry_forward(conn: Any, network_id: int, baseline_active_version: int) -> None:
    await conn.execute(
        text(
            f"""
            UPDATE pg_temp.cn_addr_stage AS s
               SET lat = prev.lat,
                   long = prev.long,
                   geo_source = 'carried_forward'
              FROM (
                  SELECT DISTINCT ON (address_key) address_key, lat, long
                    FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_location
                   WHERE network_id = :network_id
                     AND version = :active_version
                   ORDER BY address_key
              ) AS prev
             WHERE s.address_key = prev.address_key
               AND s.lat IS NULL
            """
        ),
        {"network_id": network_id, "active_version": baseline_active_version},
    )


async def _geocode_from_archive_direct(conn: Any, archive_rel: str) -> None:
    await conn.execute(
        text(
            f"""
            UPDATE pg_temp.cn_addr_stage AS s
               SET lat = resolved.lat::double precision,
                   long = resolved.long::double precision,
                   geo_source = 'archive_v2'
              FROM (
                  SELECT
                      st.address_key,
                      CASE
                          WHEN a3.lat IS NOT NULL AND a3.long IS NOT NULL THEN a3.lat
                          WHEN a2.lat IS NOT NULL AND a2.long IS NOT NULL THEN a2.lat
                          WHEN a1.lat IS NOT NULL AND a1.long IS NOT NULL THEN a1.lat
                          WHEN a0.lat IS NOT NULL AND a0.long IS NOT NULL THEN a0.lat
                      END AS lat,
                      CASE
                          WHEN a3.lat IS NOT NULL AND a3.long IS NOT NULL THEN a3.long
                          WHEN a2.lat IS NOT NULL AND a2.long IS NOT NULL THEN a2.long
                          WHEN a1.lat IS NOT NULL AND a1.long IS NOT NULL THEN a1.long
                          WHEN a0.lat IS NOT NULL AND a0.long IS NOT NULL THEN a0.long
                      END AS long
                    FROM pg_temp.cn_addr_stage AS st
                    JOIN {archive_rel} AS a0 ON a0.address_key = st.address_key
                    LEFT JOIN {archive_rel} AS a1
                      ON a0.merged_into IS NOT NULL AND a1.address_key = a0.merged_into
                    LEFT JOIN {archive_rel} AS a2
                      ON a1.merged_into IS NOT NULL AND a2.address_key = a1.merged_into
                    LEFT JOIN {archive_rel} AS a3
                      ON a2.merged_into IS NOT NULL AND a3.address_key = a2.merged_into
                   WHERE st.lat IS NULL
              ) AS resolved
             WHERE s.address_key = resolved.address_key
               AND s.lat IS NULL
               AND resolved.lat IS NOT NULL
               AND resolved.long IS NOT NULL
               AND resolved.lat BETWEEN -15.0 AND 75.0
               AND ((resolved.long BETWEEN -180.0 AND -60.0) OR (resolved.long BETWEEN 140.0 AND 180.0))
            """
        )
    )


async def _geocode_from_archive_premise(conn: Any, archive_rel: str) -> None:
    await conn.execute(
        text(
            f"""
            UPDATE pg_temp.cn_addr_stage AS s
               SET lat = grp.lat,
                   long = grp.long,
                   geo_source = 'archive_v2_premise'
              FROM (
                  SELECT
                      a.premise_key,
                      AVG(a.lat)::double precision AS lat,
                      AVG(a.long)::double precision AS long
                    FROM {archive_rel} AS a
                   WHERE a.premise_key IS NOT NULL
                     AND a.premise_key IN (
                       SELECT DISTINCT premise_key
                         FROM pg_temp.cn_addr_stage
                        WHERE lat IS NULL AND premise_key IS NOT NULL
                   )
                     AND a.merged_into IS NULL
                     AND a.precision = 'street'
                     AND a.lat IS NOT NULL
                     AND a.long IS NOT NULL
                     AND a.lat BETWEEN -15.0 AND 75.0
                     AND ((a.long BETWEEN -180.0 AND -60.0) OR (a.long BETWEEN 140.0 AND 180.0))
                   GROUP BY a.premise_key
                  HAVING COUNT(*) = 1
                      OR (
                          MAX(a.lat) - MIN(a.lat) <= :max_disp
                          AND MAX(a.long) - MIN(a.long) <= :max_disp
                      )
              ) AS grp
             WHERE s.premise_key = grp.premise_key
               AND s.lat IS NULL
            """
        ),
        {"max_disp": GEO_DISPERSION_MAX_DEGREES},
    )


async def _geocode_from_openaddresses_by_key(conn: Any, oa_rel: str) -> None:
    await conn.execute(
        text(
            f"""
            UPDATE pg_temp.cn_addr_stage AS s
               SET lat = grp.lat,
                   long = grp.long,
                   geo_source = 'openaddresses'
              FROM (
                  SELECT
                      oa.address_key,
                      AVG(oa.lat)::double precision AS lat,
                      AVG(oa.long)::double precision AS long
                    FROM {oa_rel} AS oa
                   WHERE oa.address_key IS NOT NULL
                     AND oa.address_key IN (
                       SELECT address_key FROM pg_temp.cn_addr_stage WHERE lat IS NULL
                   )
                     AND oa.lat IS NOT NULL
                     AND oa.long IS NOT NULL
                     AND oa.lat BETWEEN -15.0 AND 75.0
                     AND ((oa.long BETWEEN -180.0 AND -60.0) OR (oa.long BETWEEN 140.0 AND 180.0))
                   GROUP BY oa.address_key
                  HAVING COUNT(*) = 1
                      OR (
                          MAX(oa.lat) - MIN(oa.lat) <= :max_disp
                          AND MAX(oa.long) - MIN(oa.long) <= :max_disp
                      )
              ) AS grp
             WHERE s.address_key = grp.address_key
               AND s.lat IS NULL
            """
        ),
        {"max_disp": GEO_DISPERSION_MAX_DEGREES},
    )


async def _geocode_from_openaddresses_exact(conn: Any, oa_rel: str) -> None:
    await conn.execute(
        text(
            f"""
            UPDATE pg_temp.cn_addr_stage AS s
               SET lat = grp.lat,
                   long = grp.long,
                   geo_source = 'openaddresses'
              FROM (
                  SELECT
                      oa.state_code,
                      oa.zip5,
                      oa.house_number,
                      oa.street_match_key,
                      AVG(oa.lat)::double precision AS lat,
                      AVG(oa.long)::double precision AS long
                    FROM {oa_rel} AS oa
                    JOIN (
                        SELECT DISTINCT state_code, zip5, house_number, street_match_key
                          FROM pg_temp.cn_addr_stage
                         WHERE lat IS NULL
                           AND state_code IS NOT NULL
                           AND zip5 IS NOT NULL
                           AND house_number IS NOT NULL
                           AND street_match_key IS NOT NULL
                    ) AS want
                      ON oa.state_code = want.state_code
                     AND oa.zip5 = want.zip5
                     AND oa.house_number = want.house_number
                     AND oa.street_match_key = want.street_match_key
                   WHERE oa.lat IS NOT NULL
                     AND oa.long IS NOT NULL
                     AND oa.lat BETWEEN -15.0 AND 75.0
                     AND ((oa.long BETWEEN -180.0 AND -60.0) OR (oa.long BETWEEN 140.0 AND 180.0))
                   GROUP BY oa.state_code, oa.zip5, oa.house_number, oa.street_match_key
                  HAVING COUNT(*) = 1
                      OR (
                          MAX(oa.lat) - MIN(oa.lat) <= :max_disp
                          AND MAX(oa.long) - MIN(oa.long) <= :max_disp
                      )
              ) AS grp
             WHERE s.lat IS NULL
               AND s.state_code = grp.state_code
               AND s.zip5 = grp.zip5
               AND s.house_number = grp.house_number
               AND s.street_match_key = grp.street_match_key
            """
        ),
        {"max_disp": GEO_DISPERSION_MAX_DEGREES},
    )


async def _mark_valid_zcta_zips(conn: Any) -> None:
    zcta_rel: str | None = None
    for candidate in ('"tiger"."zcta5"', '"tiger"."zip_zcta5"'):
        if await has_readable_table(conn, candidate):
            zcta_rel = candidate
            break
    if zcta_rel is None:
        return None
    await conn.execute(
        text(
            f"""
            UPDATE pg_temp.cn_addr_stage AS s
               SET zip5_valid = true
              FROM (
                  SELECT DISTINCT z.zcta5ce
                    FROM {zcta_rel} AS z
                   WHERE z.zcta5ce IN (
                       SELECT DISTINCT zip5 FROM pg_temp.cn_addr_stage WHERE zip5 IS NOT NULL
                   )
              ) AS zc
             WHERE s.zip5 = zc.zcta5ce
            """
        )
    )
    return None


async def stage_and_geocode_temp_tables(
    conn: Any,
    *,
    network_id: int,
    baseline_active_version: int | None,
    parsed: ParsedCustomNetworkCSV,
    schema_name: str,
) -> None:
    """Create pg_temp staging tables, COPY parsed rows, ANALYZE, and execute 4-step geocoding."""
    await _create_temp_staging_tables(conn)
    unique_addr_count = await _copy_parsed_to_temp_tables(conn, parsed)
    if unique_addr_count == 0:
        return None
    if baseline_active_version is not None:
        await _geocode_from_carry_forward(conn, network_id, baseline_active_version)
    archive_rel = quote_table(schema_name, "address_archive_v2")
    if await has_readable_table(conn, archive_rel):
        await _geocode_from_archive_direct(conn, archive_rel)
        await _geocode_from_archive_premise(conn, archive_rel)
    oa_rel = quote_table(schema_name, "openaddresses_geocode")
    if await has_readable_table(conn, oa_rel):
        await _geocode_from_openaddresses_by_key(conn, oa_rel)
        await _geocode_from_openaddresses_exact(conn, oa_rel)
    await _mark_valid_zcta_zips(conn)
    return None


def _build_member_insert_sql(
    *,
    has_tax: bool,
    has_npi: bool,
    npi_rel: str,
    npi_tax_rel: str,
    nucc_rel: str,
) -> str:
    if has_tax:
        return f"""
            INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network_member (
                network_id, version, npi, entity_type_code, primary_taxonomy_array, taxonomy_array, npi_exists
            )
            SELECT :network_id, :version, m.npi, _npi.entity_type_code::smallint,
                   COALESCE(_pt.primary_int_codes, '{{}}'::integer[]), _pt.all_int_codes, (_npi.npi IS NOT NULL)
              FROM pg_temp.cn_member_stage AS m
              LEFT JOIN {npi_rel} AS _npi ON _npi.npi = m.npi
              LEFT JOIN (
                  SELECT t.npi,
                         array_agg(DISTINCT nu.int_code ORDER BY nu.int_code)
                           FILTER (
                               WHERE UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'
                                 AND nu.int_code IS NOT NULL
                           ) AS primary_int_codes,
                         array_agg(DISTINCT nu.int_code ORDER BY nu.int_code)
                           FILTER (WHERE nu.int_code IS NOT NULL) AS all_int_codes
                    FROM pg_temp.cn_member_stage AS ms
                    JOIN {npi_tax_rel} AS t ON t.npi = ms.npi
                    JOIN {nucc_rel} AS nu ON nu.code = t.healthcare_provider_taxonomy_code
                   WHERE t.healthcare_provider_taxonomy_code IS NOT NULL
                   GROUP BY t.npi
              ) AS _pt ON _pt.npi = m.npi
        """
    if has_npi:
        return f"""
            INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network_member (
                network_id, version, npi, entity_type_code, primary_taxonomy_array, taxonomy_array, npi_exists
            )
            SELECT :network_id, :version, m.npi, _npi.entity_type_code::smallint,
                   '{{}}'::integer[], NULL::integer[], (_npi.npi IS NOT NULL)
              FROM pg_temp.cn_member_stage AS m
              LEFT JOIN {npi_rel} AS _npi ON _npi.npi = m.npi
        """
    return f"""
        INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network_member (
            network_id, version, npi, entity_type_code, primary_taxonomy_array, taxonomy_array, npi_exists
        )
        SELECT :network_id, :version, m.npi, NULL, '{{}}'::integer[], NULL::integer[], false
          FROM pg_temp.cn_member_stage AS m
    """


async def _insert_enriched_members(
    conn: Any,
    *,
    network_id: int,
    version: int,
    schema_name: str,
) -> None:
    npi_rel = quote_table(schema_name, "npi")
    npi_tax_rel = quote_table(schema_name, "npi_taxonomy")
    nucc_rel = quote_table(schema_name, "nucc_taxonomy")
    has_npi = await has_readable_table(conn, npi_rel)
    has_tax = has_npi and await has_readable_table(conn, npi_tax_rel) and await has_readable_table(conn, nucc_rel)
    member_sql = _build_member_insert_sql(
        has_tax=has_tax, has_npi=has_npi, npi_rel=npi_rel, npi_tax_rel=npi_tax_rel, nucc_rel=nucc_rel
    )
    await conn.execute(text(member_sql), {"network_id": network_id, "version": version})
    await conn.execute(
        text(
            f"""
            INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network_member_private (
                network_id, version, npi, csv_business_name, tin, notes
            )
            SELECT :network_id, :version, m.npi, m.csv_business_name, m.tin, m.notes
              FROM pg_temp.cn_member_stage AS m
            """
        ),
        {"network_id": network_id, "version": version},
    )


async def _insert_staged_locations(
    conn: Any,
    *,
    network_id: int,
    version: int,
    schema_name: str,
) -> None:
    eau_rel = quote_table(schema_name, "entity_address_unified")
    has_eau = await has_readable_table(conn, eau_rel)
    if has_eau:
        origin_expr = f"""
            CASE
                WHEN EXISTS (
                    SELECT 1
                      FROM {eau_rel} AS eau
                     WHERE eau.address_key = l.address_key
                       AND COALESCE(eau.npi, eau.inferred_npi) = l.npi
                       AND eau.row_origin IN ('base', 'ptg_overlay')
                       AND eau.type IN ('primary', 'secondary', 'practice', 'site')
                       AND COALESCE(eau.address_precision, '') <> 'city_zip'
                ) THEN 'csv_asserted_db'
                ELSE 'csv_geocoded'
            END
        """
    else:
        origin_expr = "'csv_geocoded'"

    await conn.execute(
        text(
            f"""
            INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network_location (
                network_id, version, npi, address_key, premise_key,
                location_key, location_id, origin,
                first_line, second_line, city_name, city_norm,
                state_code, zip5, zip4, zip5_valid,
                country_code, formatted_address,
                lat, long, geog, geo_source, address_score,
                entity_type_code, primary_taxonomy_array, taxonomy_array
            )
            SELECT
                :network_id, :version, l.npi, l.address_key, a.premise_key,
                l.location_key, l.location_id, {origin_expr},
                a.first_line, a.second_line, a.city_name, a.city_norm,
                a.state_code, a.zip5, COALESCE(l.zip4, a.zip4), a.zip5_valid,
                a.country_code, a.formatted_address, a.lat, a.long,
                public.ST_SetSRID(public.ST_MakePoint(a.long, a.lat), 4326)::public.geography,
                a.geo_source, :address_score, m.entity_type_code, m.primary_taxonomy_array, m.taxonomy_array
              FROM pg_temp.cn_loc_link_stage AS l
              JOIN pg_temp.cn_addr_stage AS a ON a.address_key = l.address_key
              JOIN {CUSTOM_NETWORK_SCHEMA}.custom_network_member AS m
                ON m.network_id = :network_id AND m.version = :version AND m.npi = l.npi
             WHERE a.lat IS NOT NULL AND a.long IS NOT NULL
            """
        ),
        {"network_id": network_id, "version": version, "address_score": CUSTOM_NETWORK_ADDRESS_SCORE},
    )


async def _validate_version_anti_joins(conn: Any, network_id: int, version: int) -> None:
    """Verify staged locations and private rows have matching member NPIs via anti-joins."""
    for child_table in ("custom_network_location", "custom_network_member_private"):
        has_orphan = bool(
            (
                await conn.execute(
                    text(
                        f"""
                        SELECT EXISTS (
                            SELECT 1
                              FROM {CUSTOM_NETWORK_SCHEMA}.{child_table} AS child
                             WHERE child.network_id = :network_id
                               AND child.version = :version
                               AND NOT EXISTS (
                                   SELECT 1
                                     FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_member AS m
                                    WHERE m.network_id = child.network_id
                                      AND m.version = child.version
                                      AND m.npi = child.npi
                               )
                        )
                        """
                    ),
                    {"network_id": network_id, "version": version},
                )
            ).scalar()
        )
        if has_orphan:
            raise RuntimeError(f"Validation failed: {child_table} contains orphan NPI")


async def _query_version_member_stats(conn: Any, network_id: int, version: int) -> dict[str, Any]:
    return row_mapping(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT
                        COUNT(*)::integer AS member_count,
                        COUNT(*) FILTER (WHERE entity_type_code = 1)::integer AS type1_count,
                        COUNT(*) FILTER (WHERE entity_type_code = 2)::integer AS type2_count,
                        COUNT(*) FILTER (WHERE NOT npi_exists)::integer AS unknown_npi_count
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_member
                     WHERE network_id = :network_id AND version = :version
                    """
                ),
                {"network_id": network_id, "version": version},
            )
        ).first()
    )


async def _query_version_location_stats(conn: Any, network_id: int, version: int) -> dict[str, Any]:
    return row_mapping(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT
                        COUNT(*)::integer AS location_count,
                        COUNT(*) FILTER (WHERE geo_source IN ('archive_v2', 'archive_v2_premise'))::integer AS geocoded_archive_count,
                        COUNT(*) FILTER (WHERE geo_source = 'openaddresses')::integer AS geocoded_openaddresses_count,
                        COUNT(*) FILTER (WHERE geo_source = 'carried_forward')::integer AS reused_coord_count
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_location
                     WHERE network_id = :network_id AND version = :version
                    """
                ),
                {"network_id": network_id, "version": version},
            )
        ).first()
    )


async def _collect_ungeocoded_samples(conn: Any) -> tuple[int, tuple[dict[str, Any], ...]]:
    ungeocoded_link_count = int(
        (
            await conn.execute(
                text(
                    """
                    SELECT COUNT(*)::integer
                      FROM pg_temp.cn_loc_link_stage AS l
                      JOIN pg_temp.cn_addr_stage AS a ON a.address_key = l.address_key
                     WHERE a.lat IS NULL OR a.long IS NULL
                    """
                )
            )
        ).scalar()
        or 0
    )
    sample_entries = (
        await conn.execute(
            text(
                """
                SELECT l.npi, a.formatted_address
                  FROM pg_temp.cn_loc_link_stage AS l
                  JOIN pg_temp.cn_addr_stage AS a ON a.address_key = l.address_key
                 WHERE a.lat IS NULL OR a.long IS NULL
                 ORDER BY l.npi, l.address_key
                 LIMIT 250
                """
            )
        )
    ).all()
    ungeocoded_items = tuple(
        {
            "row": 0,
            "severity": "warning",
            "code": "ungeocoded_address",
            "message": f"Could not geocode street address: {str(entry[1] or 'unknown').replace(chr(0), '')}",
            "npi": str(entry[0]),
        }
        for entry in sample_entries
    )
    return ungeocoded_link_count, ungeocoded_items


async def materialize_and_validate_version(
    conn: Any,
    *,
    network_id: int,
    version: int,
    expected_member_count: int,
    schema_name: str,
) -> VersionBuildStats:
    """Enrich NPIs, materialize member/private/location rows, and validate referential integrity."""
    await _insert_enriched_members(conn, network_id=network_id, version=version, schema_name=schema_name)
    await _insert_staged_locations(conn, network_id=network_id, version=version, schema_name=schema_name)
    await _validate_version_anti_joins(conn, network_id, version)

    member_stats = await _query_version_member_stats(conn, network_id, version)
    actual_member_count = int(member_stats.get("member_count") or 0)
    if actual_member_count != expected_member_count:
        raise RuntimeError(f"Validation failed: member_count={actual_member_count} != expected={expected_member_count}")
    loc_stats = await _query_version_location_stats(conn, network_id, version)
    ungeocoded_link_count, ungeocoded_items = await _collect_ungeocoded_samples(conn)
    return VersionBuildStats(
        member_count=actual_member_count,
        type1_count=int(member_stats.get("type1_count") or 0),
        type2_count=int(member_stats.get("type2_count") or 0),
        unknown_npi_count=int(member_stats.get("unknown_npi_count") or 0),
        location_count=int(loc_stats.get("location_count") or 0),
        geocoded_archive_count=int(loc_stats.get("geocoded_archive_count") or 0),
        geocoded_openaddresses_count=int(loc_stats.get("geocoded_openaddresses_count") or 0),
        reused_coord_count=int(loc_stats.get("reused_coord_count") or 0),
        ungeocoded_link_count=ungeocoded_link_count,
        ungeocoded_items=ungeocoded_items,
    )

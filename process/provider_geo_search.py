# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publish the all-address geo search projection used by nearby reads without a network scope.

Each build writes a new generation table, indexes and analyzes it, and only then publishes it by switching the
current row of the state table. The previous generation stays for rollback. Every generation records the address
and NPI generations it was built from. Readers use it while those are still the published ones and, after an input
is published, for as long as the build of its replacement is running.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from dataclasses import dataclass

import asyncpg

from db.plan_release_storage import storage_identifier, storage_relation
from process.geo_search_office_key import (
    OFFICE_KEY_COLUMN,
    OFFICE_KEY_MIN_SCORE,
    OFFICE_LOCATION_KEYS_COLUMN,
    SHARES_OFFICE_COLUMN,
    create_office_map_table_sql,
    stream_plan_office_map_from_candidates,
)
from process.import_free_space import run_above_free_space_floor

logger = logging.getLogger(__name__)

_IndexDriver = Callable[[], AbstractAsyncContextManager[asyncpg.Connection]]
_BUILD_MEMORY = (
    "SET maintenance_work_mem = '2GB'; SET work_mem = '512MB'; "
    "SET max_parallel_workers_per_gather = 4; SET max_parallel_maintenance_workers = 4"
)
_INDEX_MEMORY = "SET maintenance_work_mem = '2GB'; SET work_mem = '256MB'; SET max_parallel_maintenance_workers = 4"
_COVERING_INDEX_MEMORY = (
    "SET maintenance_work_mem = '3GB'; SET work_mem = '256MB'; SET max_parallel_maintenance_workers = 4"
)

STATE_TABLE = "provider_geo_search_state"
LINEAGE_TABLE = "provider_geo_search_lineage"
HOLD_TABLE = "provider_geo_search_hold"
TABLE_PREFIX = "provider_geo_search_g"
TABLE_NAME_PATTERN = re.compile(r"provider_geo_search_g[1-9][0-9]{0,17}\Z")
LEGACY_SEARCH_COLUMNS = frozenset(
    {
        "npi",
        "address_key",
        "location_key",
        "lat",
        "long",
        "type",
        "address_precision",
        "state_name",
        "taxonomy_array",
        "primary_taxonomy_codes",
        "geo",
    }
)
SEARCH_COLUMNS = LEGACY_SEARCH_COLUMNS | {"zip5", "postal_code"}
ENTITY_TYPE_COLUMN = "entity_type_code"
ADDRESS_SCORE_COLUMN = "address_score"
ZIP5_VALID_COLUMN = "zip5_valid"
SOURCE_COUNT_COLUMN = "source_count"
TELEHEALTH_ONLY_COLUMN = "is_telehealth_only"
DEFAULT_MIN_ADDRESS_SCORE = 45
NPI_INDEX_SUFFIX = "_npi_def45"
# Price pages read plan members by ZIP or state without a per-plan copy of provider addresses, at any score floor.
ZIP_INDEX_SUFFIX = "_zip_npi"
STATE_INDEX_SUFFIX = "_state_npi"
# Same switch as api.endpoint.npi.GEO_SERVICE_LOCATIONS_ENV; a test keeps them equal.
GEO_SERVICE_LOCATIONS_ENV = "HLTHPRT_GEO_INCLUDE_SERVICE_LOCATIONS"
_SERVICE_LOCATION_TYPES = ("primary", "secondary", "practice", "site")
_TYPE_RANK = (
    "CASE a.type WHEN 'primary' THEN 0 WHEN 'practice' THEN 1 WHEN 'site' THEN 2 WHEN 'secondary' THEN 3 ELSE 9 END"
)
# Nearby reads support previous layouts while pricing keys and facility ownership are built.
PRIOR_LEGACY_LAYOUT = 3
LEGACY_LAYOUT = 3
LAYOUT_WITH_ZIP = 4
LAYOUT_WITH_SCORE = 5
LAYOUT_WITH_ZIP_VALID = 6
LAYOUT_WITH_SOURCE_COUNT = 7
LAYOUT_WITH_PRICING_INDEXES = 8
LAYOUT_WITH_FACILITY_OWNERSHIP = 9
LAYOUT_WITH_PUBLIC_ORIGIN = 10
LAYOUT = 10
# A generation without published origin (for example after a manual restore) has no usable identity.
_GENERATION_KEY = (
    "CASE WHEN origin_lineage_id IS NOT NULL AND origin_generation IS NOT NULL THEN "
    "jsonb_build_array(local_lineage_id, local_generation, origin_lineage_id, origin_generation) END"
)
# Held for a whole rebuild or rollback. Readers treat a held lock as "the next generation is being built".
BUILD_LOCK_ID = 7_310_427_651_118_003_201
# Readers hold it shared for their transaction; retiring a table takes it exclusively first.
RETIRE_LOCK_ID = 7_310_427_651_118_003_202
# Serializes maintenance sweeps without triggering the reader-facing BUILD_LOCK_ID rebuild signal.
SWEEP_LOCK_ID = 7_310_427_651_118_003_203
_RETIRE_LOCK_ATTEMPTS = 5
_RETIRE_RETRY_DELAY_SECONDS = 0.05
_BUILD_LOCK_HELD_SQL = (
    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks AS held "
    "WHERE held.locktype = 'advisory' AND held.granted AND held.objsubid = 1 "
    "AND held.pid IS DISTINCT FROM pg_catalog.pg_backend_pid() "
    f"AND held.classid = CAST('{BUILD_LOCK_ID >> 32}' AS oid) "
    f"AND held.objid = CAST('{BUILD_LOCK_ID & 0xFFFFFFFF}' AS oid) "
    "AND held.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()))"
)
_BUILD_ATTEMPTS = 3
_BATCH_START_BLOCKS = 256
_BATCH_MAX_BLOCKS = 65_536
_BATCH_LOCK_TIMEOUT = "1s"
_BATCH_LOCK_TIMEOUT_SECONDS = 1
_BATCH_LOCK_ATTEMPTS = 30


class ProviderGeoSearchError(RuntimeError):
    """The projection could not be built or published; readers keep the previous state."""


@dataclass(frozen=True, slots=True)
class CopyPace:
    """How a copy shares a live relation with its publisher."""

    statement_timeout_ms: int
    gap_seconds: float
    publisher_key: str | None = None


def address_copy_pace(schema: str) -> CopyPace:
    """Pace address copies so the address publisher's NOWAIT cutover always finds a free retry window."""
    # The address publisher takes its cutover key and NOWAIT locks, retrying after 25, 50 and 100 ms. A batch that
    # holds its locks for under 25 ms and is followed by a longer gap leaves every second retry a free window, and
    # sharing the publisher's key keeps batches out of a cutover that is already running.
    return CopyPace(statement_timeout_ms=15, gap_seconds=0.04, publisher_key=f"entity-address-unified:{schema}")


# NPI publication waits for its locks, so a short cap alone keeps batches out of its way.
NPI_COPY_PACE = CopyPace(statement_timeout_ms=40, gap_seconds=0)


def include_service_locations() -> bool:
    """Read the deployment switch that adds practice and site addresses to geo searches."""
    return os.getenv(GEO_SERVICE_LOCATIONS_ENV, "").strip().lower() in {"1", "true", "yes", "on"}


def input_keys_sql(schema: str) -> tuple[str, str]:
    """Return scalar subqueries for the published address and NPI generation keys."""
    return (
        f"SELECT {_GENERATION_KEY} FROM {storage_relation(schema, 'entity_address_result_generation')}",
        f"SELECT {_GENERATION_KEY} FROM {storage_relation(schema, 'npi_result_generation')}",
    )


def geo_entity_type_column_available(relation: str) -> str:
    """Check for the optional integer column on a trusted regclass expression."""
    return (
        "EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
        f"WHERE attrelid = {relation} AND attname = '{ENTITY_TYPE_COLUMN}' "
        "AND attnum > 0 AND NOT attisdropped AND atttypid = 'pg_catalog.int4'::pg_catalog.regtype)"
    )


def geo_address_score_column_available(relation: str) -> str:
    """Check for the optional smallint address_score column on a trusted regclass expression."""
    return (
        "EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
        f"WHERE attrelid = {relation} AND attname = '{ADDRESS_SCORE_COLUMN}' "
        "AND attnum > 0 AND NOT attisdropped AND atttypid = 'pg_catalog.int2'::pg_catalog.regtype)"
    )


def geo_zip5_valid_column_available(relation: str) -> str:
    """Check for the optional boolean zip5_valid column on a trusted regclass expression."""
    return (
        "EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
        f"WHERE attrelid = {relation} AND attname = '{ZIP5_VALID_COLUMN}' "
        "AND attnum > 0 AND NOT attisdropped AND atttypid = 'pg_catalog.bool'::pg_catalog.regtype)"
    )


def geo_source_count_column_available(relation: str) -> str:
    """Check for the optional integer source_count column on a trusted regclass expression."""
    return (
        "EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
        f"WHERE attrelid = {relation} AND attname = '{SOURCE_COUNT_COLUMN}' "
        "AND attnum > 0 AND NOT attisdropped AND atttypid = 'pg_catalog.int4'::pg_catalog.regtype)"
    )


def geo_telehealth_only_column_available(relation: str) -> str:
    """Check for the optional boolean is_telehealth_only column on a trusted regclass expression."""
    return (
        "EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
        f"WHERE attrelid = {relation} AND attname = '{TELEHEALTH_ONLY_COLUMN}' "
        "AND attnum > 0 AND NOT attisdropped AND atttypid = 'pg_catalog.bool'::pg_catalog.regtype)"
    )


def geo_office_key_columns_available(relation: str) -> str:
    """Check that the projection exposes NOT NULL office_key, shares_office, and office_location_keys."""
    return (
        "EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
        f"WHERE attrelid = {relation} AND attname = '{OFFICE_KEY_COLUMN}' "
        "AND attnum > 0 AND NOT attisdropped AND attnotnull "
        "AND atttypid = 'pg_catalog.uuid'::pg_catalog.regtype) "
        "AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
        f"WHERE attrelid = {relation} AND attname = '{SHARES_OFFICE_COLUMN}' "
        "AND attnum > 0 AND NOT attisdropped AND attnotnull "
        "AND atttypid = 'pg_catalog.bool'::pg_catalog.regtype) "
        "AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
        f"WHERE attrelid = {relation} AND attname = '{OFFICE_LOCATION_KEYS_COLUMN}' "
        "AND attnum > 0 AND NOT attisdropped "
        "AND atttypid = 'text[]'::pg_catalog.regtype)"
    )


def geo_npi_index_available(relation: str, suffix: str = NPI_INDEX_SUFFIX) -> str:
    """Check that the current generation has a valid lookup index with the expected keys."""
    key_by_suffix = {ZIP_INDEX_SUFFIX: "pricing_zip5", STATE_INDEX_SUFFIX: "pricing_state"}
    pricing_keys = ""
    if suffix in key_by_suffix:
        pricing_keys = (
            " AND i.indnkeyatts = 2 AND i.indpred IS NULL"
            f" AND pg_catalog.pg_get_indexdef(i.indexrelid, 1, true) = '{key_by_suffix[suffix]}'"
            " AND pg_catalog.pg_get_indexdef(i.indexrelid, 2, true) = 'npi'"
        )
    return (
        "EXISTS (SELECT 1 FROM pg_catalog.pg_index AS i JOIN pg_catalog.pg_class AS c ON c.oid = i.indexrelid "
        f"WHERE i.indrelid = {relation} AND i.indisvalid AND c.relname = s.table_name || '{suffix}'{pricing_keys})"
    )


def _state(schema: str) -> str:
    return storage_relation(schema, STATE_TABLE)


def _lineage(schema: str) -> str:
    return storage_relation(schema, LINEAGE_TABLE)


def _hold(schema: str) -> str:
    return storage_relation(schema, HOLD_TABLE)


_OPTIONAL_OFFICE_ADDRESS_COLUMNS: tuple[tuple[str, str], ...] = (
    ("premise_key", "NULL::uuid"),
    ("first_line", "NULL::text"),
    ("second_line", "NULL::text"),
    ("formatted_address", "NULL::text"),
    ("distinct_payer_count", "0::integer"),
    ("distinct_fhir_payer_count", "0::integer"),
    ("source_record_ids", "0::integer"),
    ("is_pmb", "false::boolean"),
    ("inferred_npi", "false::boolean"),
)
_STAGE_COLUMNS = {
    "addresses": "npi bigint NOT NULL, address_key uuid NOT NULL, location_key text NOT NULL, "
    "entity_type text, lat numeric(11,8), long numeric(11,8), state_name text, state_code text, type text NOT NULL, "
    f"address_precision text, taxonomy_array integer[], zip5 text, postal_code text, "
    f"{ADDRESS_SCORE_COLUMN} smallint, {SOURCE_COUNT_COLUMN} integer NOT NULL, "
    "premise_key uuid, first_line text, second_line text, formatted_address text, "
    "distinct_payer_count integer, distinct_fhir_payer_count integer, srid_count integer, "
    "is_pmb boolean, is_inferred_npi boolean",
    "npis": f"npi bigint NOT NULL, {ENTITY_TYPE_COLUMN} integer",
    "primary": "npi bigint NOT NULL, code text NOT NULL",
    "zcta": "zcta5ce text NOT NULL",
}


def _stage_tables(load_table: str) -> dict[str, str]:
    return {stage: f"{load_table}_{stage}" for stage in _STAGE_COLUMNS}


def _office_stage_tables(load_table: str) -> dict[str, str]:
    return {
        "eligible": f"{load_table}_eligible",
        "office_map": f"{load_table}_office_map",
        "office_raw_sites": f"{load_table}_office_raw_sites",
        "office_site_rows": f"{load_table}_office_site_rows",
        "office_cand_aks": f"{load_table}_office_cand_aks",
        "office_conflicts": f"{load_table}_office_conflicts",
        "office_visible": f"{load_table}_office_visible",
        "office_candidates": f"{load_table}_office_candidates",
        "office_expanded": f"{load_table}_office_expanded",
    }


def _all_stage_table_names(load_table: str) -> tuple[str, ...]:
    return (*_stage_tables(load_table).values(), *_office_stage_tables(load_table).values())


def _address_type_predicate(uses_service_locations: bool, has_entity_type: bool) -> str:
    """Build the SQL type filter for copied provider geo search address rows."""
    types = _SERVICE_LOCATION_TYPES if uses_service_locations else _SERVICE_LOCATION_TYPES[:2]
    type_list = ", ".join(f"'{address_type}'" for address_type in types)
    if not uses_service_locations and has_entity_type:
        extra_types = ", ".join(f"'{address_type}'" for address_type in _SERVICE_LOCATION_TYPES[2:])
        return (
            f"(a.type IN ({type_list}) "
            f"OR (COALESCE(a.entity_type, 'npi') IN ('npi', 'facility_anchor') AND a.type IN ({extra_types})))"
        )
    return f"a.type IN ({type_list})"


_OPTIONAL_OFFICE_COLUMN_SQL: dict[str, str] = {
    "source_record_ids": "COALESCE(cardinality(a.source_record_ids), 0)::integer",
    "is_pmb": "COALESCE(a.is_pmb, false)::boolean",
    "inferred_npi": "(a.npi IS NULL AND a.inferred_npi IS NOT NULL)::boolean",
}


def _optional_office_select_sql(available_office_cols: frozenset[str] | None) -> str:
    office_col_set = (
        frozenset(col for col, _default in _OPTIONAL_OFFICE_ADDRESS_COLUMNS)
        if available_office_cols is None
        else available_office_cols
    )
    return ", ".join(
        _OPTIONAL_OFFICE_COLUMN_SQL.get(col, f"a.{col}") if col in office_col_set else default_sql
        for col, default_sql in _OPTIONAL_OFFICE_ADDRESS_COLUMNS
    )


def _addresses_copy_plan_sql(
    schema: str,
    target_relation: str,
    *,
    uses_service_locations: bool,
    has_entity_type: bool,
    has_row_origin: bool,
    has_telehealth_only: bool = False,
    available_office_cols: frozenset[str] | None,
) -> str:
    type_predicate = _address_type_predicate(uses_service_locations, has_entity_type)
    entity_type_expr = "a.entity_type" if has_entity_type else "'npi'::text"
    has_inferred_npi = available_office_cols is None or "inferred_npi" in available_office_cols
    npi_select = "COALESCE(a.npi, a.inferred_npi)" if has_inferred_npi else "a.npi"
    npi_predicate = "(a.npi IS NOT NULL OR a.inferred_npi IS NOT NULL)" if has_inferred_npi else "a.npi IS NOT NULL"
    direct_npi_override = (
        "\n        OR COALESCE(a.entity_type, 'npi') = 'npi'"
        "\n        OR (a.entity_type = 'facility_anchor' "
        "AND LOWER(BTRIM(COALESCE(a.address_precision, 'street'))) = 'street')"
        if has_entity_type
        else ""
    )
    public_origin_clause = (
        "\n   AND COALESCE(a.row_origin, 'base') IN ('base', 'ptg_overlay')" if has_row_origin else ""
    )
    telehealth_clause = "\n   AND NOT COALESCE(a.is_telehealth_only, false)" if has_telehealth_only else ""
    office_exprs = _optional_office_select_sql(available_office_cols)
    return f"""INSERT INTO {target_relation}
SELECT {npi_select}, a.address_key, a.location_key, {entity_type_expr}, a.lat, a.long, a.state_name, a.state_code, a.type,
       a.address_precision, a.taxonomy_array, a.zip5, a.postal_code, a.confidence_score::smallint,
       COALESCE(a.source_count, 0)::integer, {office_exprs}
  FROM {storage_relation(schema, "entity_address_unified")} AS a
 WHERE {{block_range}}
   AND {npi_predicate}
   AND a.address_key IS NOT NULL
   AND a.location_key IS NOT NULL{public_origin_clause}{telehealth_clause}
   AND ((a.lat IS NOT NULL AND a.long IS NOT NULL AND COALESCE(a.address_precision, '') <> 'city_zip')
        OR COALESCE(a.zip5, LEFT(COALESCE(a.postal_code, ''), 5)) ~ '^[0-9]{{{{5}}}}$'{direct_npi_override})
   AND {type_predicate}"""


def _copy_plans(
    schema: str,
    load_table: str,
    *,
    uses_service_locations: bool,
    has_entity_type: bool = True,
    has_row_origin: bool = False,
    has_telehealth_only: bool = False,
    available_office_cols: frozenset[str] | None = None,
) -> list[tuple[str, str, str, CopyPace]]:
    """Return (live relation, alias, INSERT with a {block_range} placeholder, pace) for each copied input."""
    relation_by_stage = {stage: storage_relation(schema, name) for stage, name in _stage_tables(load_table).items()}
    addresses_sql = _addresses_copy_plan_sql(
        schema,
        relation_by_stage["addresses"],
        uses_service_locations=uses_service_locations,
        has_entity_type=has_entity_type,
        has_row_origin=has_row_origin,
        has_telehealth_only=has_telehealth_only,
        available_office_cols=available_office_cols,
    )
    return [
        ("entity_address_unified", "a", addresses_sql, address_copy_pace(schema)),
        (
            "npi",
            "d",
            f"INSERT INTO {relation_by_stage['npis']} SELECT d.npi, d.{ENTITY_TYPE_COLUMN} "
            f"FROM {storage_relation(schema, 'npi')} AS d "
            "WHERE {block_range}",
            NPI_COPY_PACE,
        ),
        (
            "npi_taxonomy",
            "t",
            f"""INSERT INTO {relation_by_stage["primary"]}
SELECT t.npi, CAST(t.healthcare_provider_taxonomy_code AS text)
  FROM {storage_relation(schema, "npi_taxonomy")} AS t
 WHERE {{block_range}}
   AND UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'
   AND t.healthcare_provider_taxonomy_code IS NOT NULL""",
            NPI_COPY_PACE,
        ),
    ]


def _block_range(alias: str, lower: int, upper: int) -> str:
    return f"{alias}.ctid >= '({int(lower)},0)'::tid AND {alias}.ctid < '({int(upper)},0)'::tid"


def _eligible_offices_sql(addresses: str, npis: str, *, uses_service_locations: bool = True) -> str:
    """Rank nearby points as before, retaining distinct pricing states even when the point is shared."""
    output_type_filter = (
        ""
        if uses_service_locations
        else "\n       AND a.type IN ("
        + ", ".join(f"'{location_type}'" for location_type in _SERVICE_LOCATION_TYPES[:2])
        + ")"
    )
    return f"""offices AS (
    SELECT a.*, d.{ENTITY_TYPE_COLUMN},
           bool_or(COALESCE(a.entity_type, 'npi') = 'npi') OVER (
               PARTITION BY a.npi, a.address_key
           ) AS has_npi_practice_row,
           d.npi IS NOT NULL AND a.lat IS NOT NULL AND a.long IS NOT NULL
               AND COALESCE(a.address_precision, '') <> 'city_zip' AS has_point,
           COALESCE(a.zip5, LEFT(COALESCE(a.postal_code, ''), 5)) AS effective_zip,
           CASE WHEN UPPER(BTRIM(COALESCE(a.state_name, ''))) ~ '^[A-Z]{{2}}$' THEN UPPER(BTRIM(a.state_name))
                WHEN UPPER(BTRIM(COALESCE(a.state_code, ''))) ~ '^[A-Z]{{2}}$' THEN UPPER(BTRIM(a.state_code))
           END AS office_state
      FROM {addresses} AS a
      LEFT JOIN {npis} AS d ON d.npi = a.npi
     WHERE NOT COALESCE(a.is_inferred_npi, false)
), eligible AS (
    SELECT a.*, CASE WHEN a.effective_zip ~ '^[0-9]{{5}}$' THEN a.effective_zip END AS pricing_zip5,
           row_number() OVER office AS group_rank,
           first_value(a.office_state) OVER office AS preferred_state
      FROM offices AS a
     WHERE (a.has_point OR a.effective_zip ~ '^[0-9]{{5}}$')
       AND (COALESCE(a.entity_type, 'npi') <> 'facility_anchor' OR NOT a.has_npi_practice_row){output_type_filter}
    WINDOW office AS (
        PARTITION BY a.npi, a.address_key, a.lat, a.long, a.state_name, a.taxonomy_array,
                     a.effective_zip, a.{ADDRESS_SCORE_COLUMN}, a.{SOURCE_COUNT_COLUMN}
        ORDER BY a.has_point DESC, {_TYPE_RANK}, a.location_key
    )
)"""


def _eligible_source_parts(
    relation_by_stage: dict[str, str],
    *,
    uses_service_locations: bool,
    eligible_relation: str | None,
) -> tuple[str, str, str]:
    if eligible_relation is not None:
        return "", f"{eligible_relation} AS e", ""
    eligible_sql = _eligible_offices_sql(
        relation_by_stage["addresses"], relation_by_stage["npis"], uses_service_locations=uses_service_locations
    )
    eligible_filter = (
        "\n     WHERE e.group_rank = 1"
        "\n        OR (e.pricing_zip5 IS NOT NULL AND e.office_state IS NOT NULL "
        "AND e.office_state IS DISTINCT FROM e.preferred_state)"
    )
    return f"{eligible_sql}, ", "eligible AS e", eligible_filter


def _projection_sql(
    schema: str,
    load_table: str,
    table: str,
    *,
    uses_service_locations: bool = True,
    eligible_relation: str | None = None,
) -> str:
    """Build the projection from the staged copies only; no live relation is read."""
    relation_by_stage = {stage: storage_relation(schema, name) for stage, name in _stage_tables(load_table).items()}
    office_map = storage_relation(schema, _office_stage_tables(load_table)["office_map"])
    eligible_cte_prefix, eligible_source, eligible_filter = _eligible_source_parts(
        relation_by_stage, uses_service_locations=uses_service_locations, eligible_relation=eligible_relation
    )
    return f"""CREATE TABLE {storage_relation(schema, table)} AS
WITH {eligible_cte_prefix}primary_taxonomy AS (
    SELECT t.npi, array_agg(DISTINCT t.code ORDER BY t.code) AS codes
      FROM {relation_by_stage["primary"]} AS t
     GROUP BY t.npi
), zcta_flag AS (
    SELECT EXISTS (SELECT 1 FROM {relation_by_stage["zcta"]}) AS has_zcta
), zcta_codes AS (
    SELECT DISTINCT zcta5ce FROM {relation_by_stage["zcta"]}
), placed AS (
    -- Keep one preferred row per score and source count so a lower-scoring or lower-count primary
    -- cannot hide an eligible practice. The reader applies both floors before ranking the office.
    SELECT e.npi, e.address_key, e.location_key, e.lat, e.long, e.state_name, e.type, e.address_precision,
           e.taxonomy_array, e.zip5, e.postal_code, e.{ADDRESS_SCORE_COLUMN}, e.{SOURCE_COUNT_COLUMN},
           e.{ENTITY_TYPE_COLUMN}, e.pricing_zip5,
           CASE WHEN e.pricing_zip5 IS NOT NULL THEN e.office_state END AS pricing_state,
           primary_taxonomy.codes AS primary_taxonomy_codes,
           (e.zip5 IS NULL OR NOT zcta_flag.has_zcta OR z.zcta5ce IS NOT NULL) AS {ZIP5_VALID_COLUMN},
           CASE WHEN e.has_point AND e.group_rank = 1 THEN
               public.Geography(public.ST_MakePoint(e.long::double precision, e.lat::double precision))
           END AS geo,
           count(*) OVER (PARTITION BY e.npi, e.address_key) > 1 AS shares_identity,
           COALESCE(om.{OFFICE_KEY_COLUMN}, e.address_key) AS {OFFICE_KEY_COLUMN},
           (om.npi IS NOT NULL OR count(*) OVER (PARTITION BY e.npi, e.address_key) > 1)
               AS {SHARES_OFFICE_COLUMN},
           om.{OFFICE_LOCATION_KEYS_COLUMN},
           false::boolean AS {TELEHEALTH_ONLY_COLUMN}
      FROM {eligible_source}
      CROSS JOIN zcta_flag
      LEFT JOIN primary_taxonomy ON primary_taxonomy.npi = e.npi
      LEFT JOIN zcta_codes AS z ON z.zcta5ce = e.zip5
      LEFT JOIN {office_map} AS om ON om.npi = e.npi AND om.address_key = e.address_key{eligible_filter}
)
SELECT * FROM placed
 ORDER BY COALESCE({ADDRESS_SCORE_COLUMN} >= {DEFAULT_MIN_ADDRESS_SCORE}, false) DESC,
          (CASE WHEN geo IS NOT NULL THEN public.ST_GeoHash(
              public.ST_MakePoint(long::double precision, lat::double precision), 9
          ) END) COLLATE "C"
"""


async def _ensure_state_table(connection, schema: str) -> None:
    state = _state(schema)
    await connection.execute(
        f"""CREATE TABLE IF NOT EXISTS {state} (
            generation bigint PRIMARY KEY CHECK (generation > 0),
            table_name text NOT NULL UNIQUE,
            address_input jsonb NOT NULL,
            npi_input jsonb NOT NULL,
            include_service_locations boolean NOT NULL,
            row_count bigint NOT NULL CHECK (row_count > 0),
            identity_unique boolean NOT NULL,
            built_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            published_at timestamptz,
            is_current boolean NOT NULL DEFAULT false
        )"""
    )
    has_layout = await connection.fetchval(
        "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1) AND attname = 'layout')", state
    )
    if not has_layout:
        # Only a table created before layouts takes this exclusive lock, and never waits long for readers.
        async with connection.transaction():
            await connection.execute("SET LOCAL lock_timeout = '5s'")
            await connection.execute(f"ALTER TABLE {state} ADD COLUMN layout integer NOT NULL DEFAULT 1")
    await connection.execute(
        f"""CREATE TABLE IF NOT EXISTS {_lineage(schema)} (
            generation bigint PRIMARY KEY CHECK (generation > 0),
            previous_generation bigint CHECK (previous_generation IS NULL OR previous_generation > 0),
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE IF NOT EXISTS {_hold(schema)} (
            hold_key text PRIMARY KEY,
            generation bigint NOT NULL CHECK (generation > 0),
            updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )"""
    )
    await connection.execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS {STATE_TABLE}_current ON {state} (is_current) WHERE is_current"
    )


async def _has_relation(connection, relation: str) -> bool:
    return bool(await connection.fetchval("SELECT pg_catalog.to_regclass($1) IS NOT NULL", relation))


async def _grant_address_readers(connection, schema: str, relation: str) -> None:
    """Give a new relation the same SELECT grantees as the address table it is derived from."""
    grantees = await connection.fetch(
        """SELECT DISTINCT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(r.rolname) END AS grantee
             FROM pg_class AS c
            CROSS JOIN LATERAL aclexplode(c.relacl) AS a
             LEFT JOIN pg_roles AS r ON r.oid = a.grantee
            WHERE c.oid = to_regclass($1) AND a.privilege_type = 'SELECT' AND a.grantee <> c.relowner
            ORDER BY 1""",
        storage_relation(schema, "entity_address_unified"),
    )
    if grantees:
        await connection.execute(f"GRANT SELECT ON {relation} TO {', '.join(row['grantee'] for row in grantees)}")


async def _is_current(connection, schema: str, *, uses_service_locations: bool) -> bool:
    address_sql, npi_sql = input_keys_sql(schema)
    current_relation = "pg_catalog.to_regclass(pg_catalog.format('%I.%I', $3::text, s.table_name))"
    return bool(
        await connection.fetchval(
            f"""SELECT EXISTS (SELECT 1 FROM {_state(schema)} AS s
                 WHERE s.is_current AND s.layout = $2 AND s.include_service_locations = $1
                   AND s.address_input = ({address_sql}) AND s.npi_input = ({npi_sql})
                   AND {geo_entity_type_column_available(current_relation)}
                   AND {geo_zip5_valid_column_available(current_relation)}
                   AND {geo_source_count_column_available(current_relation)}
                   AND {geo_telehealth_only_column_available(current_relation)}
                   AND {geo_office_key_columns_available(current_relation)}
                   AND {geo_npi_index_available(current_relation, ZIP_INDEX_SUFFIX)}
                   AND {geo_npi_index_available(current_relation, STATE_INDEX_SUFFIX)})""",
            uses_service_locations,
            LAYOUT,
            schema,
        )
    )


async def _captured_inputs(connection, schema: str) -> tuple[str | None, str | None]:
    address_sql, npi_sql = input_keys_sql(schema)
    keys = await connection.fetchrow(f"SELECT ({address_sql})::text AS address_input, ({npi_sql})::text AS npi_input")
    return keys["address_input"], keys["npi_input"]


class _PublisherActive(Exception):
    """The live relation's publisher holds its cutover key; the batch waits instead of colliding."""


async def _load_batch(connection, sql: str, pace: CopyPace) -> None:
    """Run one statement capped by the pace, never inside a running cutover."""
    for attempt in range(_BATCH_LOCK_ATTEMPTS):
        try:
            async with connection.transaction():
                await connection.execute(f"SET LOCAL lock_timeout = '{_BATCH_LOCK_TIMEOUT}'")
                if pace.publisher_key is not None and not await connection.fetchval(
                    "SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1, 0))", pace.publisher_key
                ):
                    raise _PublisherActive
                await connection.execute(f"SET LOCAL statement_timeout = '{pace.statement_timeout_ms}ms'")
                await connection.execute(sql)
                # A timeout firing as the insert ends must not land on COMMIT instead.
                await connection.execute("SET LOCAL statement_timeout = 0")
            return
        except asyncpg.LockNotAvailableError, _PublisherActive:
            await _end_aborted_transaction(connection)
            if attempt + 1 == _BATCH_LOCK_ATTEMPTS:
                raise
            await asyncio.sleep(_BATCH_LOCK_TIMEOUT_SECONDS)
        except BaseException:
            await _end_aborted_transaction(connection)
            raise


async def _end_aborted_transaction(connection) -> None:
    """Roll back a transaction the driver no longer tracks, so the next batch or cleanup can run."""
    if connection.is_in_transaction():
        await connection.execute("ROLLBACK")


async def _copy_in_block_ranges(connection, template: str, alias: str, blocks: int, pace: CopyPace) -> None:
    """Copy physical block ranges, halving a range that overruns the cap; one 8 kB block always fits."""
    lower, width = 0, _BATCH_START_BLOCKS
    while lower < blocks:
        upper = min(lower + width, blocks)
        started = time.monotonic()
        try:
            await _load_batch(connection, template.format(block_range=_block_range(alias, lower, upper)), pace)
        except asyncpg.QueryCanceledError:
            if upper - lower == 1:
                raise
            width = (upper - lower) // 2
            # A timed-out batch held its locks too; pausing here keeps consecutive halvings from chaining.
            if pace.gap_seconds:
                await asyncio.sleep(pace.gap_seconds)
            continue
        if (time.monotonic() - started) * 1000 < pace.statement_timeout_ms / 2:
            width = min(width * 2, _BATCH_MAX_BLOCKS)
        lower = upper
        if pace.gap_seconds:
            await asyncio.sleep(pace.gap_seconds)


_ADDRESS_COLUMN_PROBES = {
    "entity_type": "attname = 'entity_type'",
    "row_origin": "attname = 'row_origin'",
    TELEHEALTH_ONLY_COLUMN: f"attname = '{TELEHEALTH_ONLY_COLUMN}'",
}


async def _has_address_column(connection, schema: str, column_name: str) -> bool:
    """Check whether entity_address_unified exposes an active column by name."""
    attname_predicate = _ADDRESS_COLUMN_PROBES[column_name]
    return bool(
        await connection.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute "
            f"WHERE attrelid = to_regclass($1) AND {attname_predicate} AND attnum > 0 AND NOT attisdropped)",
            storage_relation(schema, "entity_address_unified"),
        )
    )


async def _available_optional_office_columns(connection, schema: str) -> frozenset[str]:
    """Probe which optional office-collapse columns exist on entity_address_unified."""
    names = [col for col, _default in _OPTIONAL_OFFICE_ADDRESS_COLUMNS]
    rows = await connection.fetch(
        "SELECT attname FROM pg_attribute "
        "WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped AND attname = ANY($2::text[])",
        storage_relation(schema, "entity_address_unified"),
        names,
    )
    return frozenset(str(row["attname"]) for row in rows if "attname" in row)


async def _load_rows(connection, schema: str, load_table: str, *, uses_service_locations: bool) -> frozenset[str]:
    """Copy the eligible live rows into unlogged stage tables in short statements."""
    for stage, name in _stage_tables(load_table).items():
        relation = storage_relation(schema, name)
        await connection.execute(f"DROP TABLE IF EXISTS {relation}")
        await connection.execute(f"CREATE UNLOGGED TABLE {relation} ({_STAGE_COLUMNS[stage]})")
    office_map = storage_relation(schema, _office_stage_tables(load_table)["office_map"])
    await connection.execute(f"DROP TABLE IF EXISTS {office_map}")
    await connection.execute(create_office_map_table_sql(office_map))
    has_entity_type = await _has_address_column(connection, schema, "entity_type")
    has_row_origin = await _has_address_column(connection, schema, "row_origin")
    has_telehealth_only = await _has_address_column(connection, schema, TELEHEALTH_ONLY_COLUMN)
    available_office_cols = await _available_optional_office_columns(connection, schema)
    for source_table, alias, template, pace in _copy_plans(
        schema,
        load_table,
        uses_service_locations=uses_service_locations,
        has_entity_type=has_entity_type,
        has_row_origin=has_row_origin,
        has_telehealth_only=has_telehealth_only,
        available_office_cols=available_office_cols,
    ):
        blocks = await connection.fetchval(
            "SELECT pg_relation_size(to_regclass($1)) / current_setting('block_size')::bigint",
            storage_relation(schema, source_table),
        )
        await _copy_in_block_ranges(connection, template, alias, int(blocks or 0), pace)
    await _load_zcta_stage(connection, schema, load_table)
    for name in _stage_tables(load_table).values():
        await connection.execute(f"ANALYZE {storage_relation(schema, name)}")
    return available_office_cols


async def _load_zcta_stage(connection, schema: str, load_table: str) -> None:
    """Copy Census ZCTA5 codes once when tiger.zcta5 is present and readable.

    tiger.zcta5 is a read-only inheritance parent (pg_relation_size is 0 on the parent),
    so copy its distinct zcta5ce values directly instead of scanning by ctid blocks.
    """
    has_zcta = await connection.fetchval(
        "SELECT to_regclass('tiger.zcta5') IS NOT NULL "
        "AND COALESCE(has_table_privilege(to_regclass('tiger.zcta5'), 'SELECT'), false)"
    )
    if not has_zcta:
        return
    zcta_stage = storage_relation(schema, _stage_tables(load_table)["zcta"])
    async with connection.transaction():
        await connection.execute(f"SET LOCAL lock_timeout = '{_BATCH_LOCK_TIMEOUT}'")
        await connection.execute(
            f"INSERT INTO {zcta_stage} SELECT DISTINCT CAST(zcta5ce AS text) FROM tiger.zcta5 WHERE zcta5ce IS NOT NULL"
        )


async def _index_projection(connection, table: str, relation: str, index_driver: _IndexDriver | None) -> None:
    """Overlap the largest index with the other six only on a finished, unpublished projection."""
    geo = f"CREATE INDEX {table}_geo ON {relation} USING gist (geo) INCLUDE ({ADDRESS_SCORE_COLUMN})"
    covering = (
        f"CREATE INDEX {table}_geo_taxonomy ON {relation} "
        f"USING gist (geo, taxonomy_array public.gist__intbig_ops) INCLUDE ({ADDRESS_SCORE_COLUMN})"
    )
    remaining_statements = [
        f"CREATE INDEX {table}_geo_def45 ON {relation} USING gist (geo) "
        f"WHERE {ADDRESS_SCORE_COLUMN} >= {DEFAULT_MIN_ADDRESS_SCORE}",
        f"CREATE INDEX {table}_geo_taxonomy_def45 ON {relation} "
        f"USING gist (geo, taxonomy_array public.gist__intbig_ops) "
        f"WHERE {ADDRESS_SCORE_COLUMN} >= {DEFAULT_MIN_ADDRESS_SCORE}",
        f"CREATE INDEX {table}{NPI_INDEX_SUFFIX} ON {relation} (npi) INCLUDE (geo, address_key, location_key, type, "
        f"zip5, {ZIP5_VALID_COLUMN}, state_name, lat, long, address_precision, shares_identity, {ENTITY_TYPE_COLUMN}, "
        f"{ADDRESS_SCORE_COLUMN}, {OFFICE_KEY_COLUMN}, {SHARES_OFFICE_COLUMN}) "
        f"WHERE {ADDRESS_SCORE_COLUMN} >= {DEFAULT_MIN_ADDRESS_SCORE}",
    ]
    for suffix, key in ((ZIP_INDEX_SUFFIX, "pricing_zip5"), (STATE_INDEX_SUFFIX, "pricing_state")):
        remaining_statements.append(
            f"CREATE INDEX {table}{suffix} ON {relation} ({key}, npi) "
            f"INCLUDE ({ENTITY_TYPE_COLUMN}, taxonomy_array, {ADDRESS_SCORE_COLUMN})"
        )
    if index_driver is None:
        for statement in (geo, covering, *remaining_statements):
            await connection.execute(statement)
        return

    # Give the dominant covering GiST build a dedicated 3 GB buffer while the primary session builds the rest.
    async with index_driver() as other:
        await other.execute("SET statement_timeout = 0; " + _COVERING_INDEX_MEMORY)
        await connection.execute(_INDEX_MEMORY)
        async with asyncio.TaskGroup() as builds:
            auxiliary = builds.create_task(other.execute(covering))
            for statement in (geo, *remaining_statements):
                await connection.execute(statement)
        # TaskGroup allows a child to cancel itself. An incomplete index set must never publish.
        auxiliary.result()
    await connection.execute(_BUILD_MEMORY)


async def _populate_eligible_stage(
    connection,
    schema: str,
    load_table: str,
    *,
    uses_service_locations: bool = True,
) -> str:
    """Materialize the filtered eligible-office window once for both office planning and final projection."""
    relation_by_stage = {stage: storage_relation(schema, name) for stage, name in _stage_tables(load_table).items()}
    eligible_relation = storage_relation(schema, _office_stage_tables(load_table)["eligible"])
    eligible_sql = _eligible_offices_sql(
        relation_by_stage["addresses"], relation_by_stage["npis"], uses_service_locations=uses_service_locations
    )
    await connection.execute(f"DROP TABLE IF EXISTS {eligible_relation}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {eligible_relation} WITH (autovacuum_enabled = false) AS
WITH {eligible_sql}
SELECT e.npi, e.premise_key, e.address_key, e.location_key, e.entity_type, e.lat, e.long, e.state_name, e.type,
       e.address_precision, e.taxonomy_array, e.zip5, e.postal_code, e.{ADDRESS_SCORE_COLUMN},
       e.{SOURCE_COUNT_COLUMN}, e.{ENTITY_TYPE_COLUMN}, e.pricing_zip5, e.office_state,
       e.preferred_state, e.has_point, e.group_rank
  FROM eligible AS e
 WHERE e.group_rank = 1
    OR (e.pricing_zip5 IS NOT NULL AND e.office_state IS NOT NULL AND e.office_state IS DISTINCT FROM e.preferred_state)"""
    )
    await connection.execute(f"ANALYZE {eligible_relation}")
    return eligible_relation


def _pgs_visible_predicate_sql(alias: str = "e") -> str:
    return (
        f"{alias}.group_rank = 1"
        f" AND {alias}.{ADDRESS_SCORE_COLUMN} >= {OFFICE_KEY_MIN_SCORE}"
        f" AND {alias}.has_point"
        f" AND LOWER(BTRIM(COALESCE({alias}.address_precision, 'street'))) = 'street'"
        f" AND LOWER(BTRIM(COALESCE({alias}.type, ''))) <> 'mail'"
        f" AND LOWER(BTRIM(COALESCE({alias}.entity_type, 'npi'))) <> 'facility_anchor'"
    )


async def _build_pgs_site_and_conflict_stages(
    connection,
    *,
    addresses_relation: str,
    relation_by_stage: dict[str, str],
) -> None:
    """Populate analyzed site_rows, candidate address keys, and global premise conflicts."""
    raw_sites = relation_by_stage["office_raw_sites"]
    site_rows = relation_by_stage["office_site_rows"]
    cand_aks = relation_by_stage["office_cand_aks"]
    conflicts = relation_by_stage["office_conflicts"]
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {site_rows} WITH (autovacuum_enabled = false) AS
SELECT a.npi, a.premise_key, a.address_key, a.location_key, a.entity_type, a.type,
       a.address_precision, a.first_line, a.second_line, a.formatted_address,
       a.{ADDRESS_SCORE_COLUMN}, a.{SOURCE_COUNT_COLUMN}, a.distinct_payer_count,
       a.distinct_fhir_payer_count, a.srid_count, a.is_pmb, a.is_inferred_npi
  FROM {addresses_relation} AS a
  JOIN {raw_sites} AS rcs ON rcs.npi = a.npi AND rcs.premise_key = a.premise_key"""
    )
    await connection.execute(f"ANALYZE {site_rows}")
    await connection.execute(
        f"CREATE UNLOGGED TABLE {cand_aks} WITH (autovacuum_enabled = false) AS "
        f"SELECT DISTINCT npi, address_key FROM {site_rows}"
    )
    await connection.execute(f"ANALYZE {cand_aks}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {conflicts} WITH (autovacuum_enabled = false) AS
SELECT a.npi, a.address_key
  FROM {addresses_relation} AS a
  JOIN {cand_aks} AS ca ON ca.npi = a.npi AND ca.address_key = a.address_key
 GROUP BY a.npi, a.address_key
HAVING bool_or(a.premise_key IS NULL)
    OR min(a.premise_key::text COLLATE "C") <> max(a.premise_key::text COLLATE "C")"""
    )
    await connection.execute(f"ANALYZE {conflicts}")


def _pgs_candidates_projection_sql(relation_by_stage: dict[str, str]) -> str:
    """Assemble final candidate rows from analyzed site_rows, conflicts, and visible stages."""
    site_rows = relation_by_stage["office_site_rows"]
    conflicts = relation_by_stage["office_conflicts"]
    visible = relation_by_stage["office_visible"]
    candidates = relation_by_stage["office_candidates"]
    return f"""CREATE UNLOGGED TABLE {candidates} WITH (autovacuum_enabled = false) AS
WITH candidate_sites AS MATERIALIZED (
    SELECT npi, premise_key
      FROM {visible}
     GROUP BY npi, premise_key
    HAVING min(address_key::text COLLATE "C") <> max(address_key::text COLLATE "C")
)
SELECT s.npi, s.premise_key, s.address_key, s.location_key, s.entity_type, s.type,
       s.address_precision, s.first_line, s.second_line, s.formatted_address,
       s.{ADDRESS_SCORE_COLUMN}, s.{SOURCE_COUNT_COLUMN}, s.distinct_payer_count,
       s.distinct_fhir_payer_count, s.srid_count, s.is_pmb, s.is_inferred_npi,
       (ck.npi IS NOT NULL) AS has_conflicting_premise,
       (v.location_key IS NOT NULL) AS is_visible_eligible
  FROM {site_rows} AS s
  JOIN candidate_sites AS cs ON cs.npi = s.npi AND cs.premise_key = s.premise_key
  LEFT JOIN {conflicts} AS ck ON ck.npi = s.npi AND ck.address_key = s.address_key
  LEFT JOIN {visible} AS v ON v.location_key = s.location_key"""


async def _stage_pgs_office_candidates(
    connection,
    *,
    addresses_relation: str,
    eligible_cte_prefix: str,
    eligible_source: str,
    relation_by_stage: dict[str, str],
) -> str | None:
    """Build analyzed UNLOGGED candidate stages under transaction-local enable_nestloop=off; return relation or None."""
    raw_sites = relation_by_stage["office_raw_sites"]
    conflicts = relation_by_stage["office_conflicts"]
    visible = relation_by_stage["office_visible"]
    candidates = relation_by_stage["office_candidates"]
    intermediates = (
        raw_sites,
        relation_by_stage["office_site_rows"],
        relation_by_stage["office_cand_aks"],
        conflicts,
        visible,
    )
    visible_where = _pgs_visible_predicate_sql("e")
    cte_prefix = f"WITH {eligible_cte_prefix.rstrip(', ')}\n" if eligible_cte_prefix else ""
    async with connection.transaction():
        await connection.execute("SET LOCAL enable_nestloop = off")
        await connection.execute("DROP TABLE IF EXISTS " + ", ".join((*intermediates, candidates)))
        await connection.execute(
            f"""CREATE UNLOGGED TABLE {raw_sites} WITH (autovacuum_enabled = false) AS
{cte_prefix}SELECT e.npi, e.premise_key
  FROM {eligible_source}
 WHERE {visible_where}
   AND e.premise_key IS NOT NULL
 GROUP BY e.npi, e.premise_key
HAVING min(e.address_key::text COLLATE "C") <> max(e.address_key::text COLLATE "C")"""
        )
        if await connection.fetchval(f"SELECT 1 FROM {raw_sites} LIMIT 1") is None:
            await connection.execute(f"DROP TABLE IF EXISTS {raw_sites}")
            return None
        await connection.execute(f"ANALYZE {raw_sites}")
        await _build_pgs_site_and_conflict_stages(
            connection, addresses_relation=addresses_relation, relation_by_stage=relation_by_stage
        )
        await connection.execute(
            f"""CREATE UNLOGGED TABLE {visible} WITH (autovacuum_enabled = false) AS
{cte_prefix}SELECT e.location_key, e.npi, e.premise_key, e.address_key
  FROM {eligible_source}
  JOIN {raw_sites} AS rcs ON rcs.npi = e.npi AND rcs.premise_key = e.premise_key
 WHERE {visible_where}
   AND NOT EXISTS (
       SELECT 1 FROM {conflicts} AS ck WHERE ck.npi = e.npi AND ck.address_key = e.address_key
   )"""
        )
        await connection.execute(f"ANALYZE {visible}")
        await connection.execute(_pgs_candidates_projection_sql(relation_by_stage))
        await connection.execute("DROP TABLE IF EXISTS " + ", ".join(intermediates))
    return candidates


async def _expand_pgs_office_location_keys(
    connection, office_map: str, eligible_relation: str, expanded_relation: str
) -> None:
    """Expand office_location_keys via parallel CTAS before updating the small office_map table."""
    async with connection.transaction():
        await connection.execute("SET LOCAL enable_nestloop = off")
        await connection.execute(f"DROP TABLE IF EXISTS {expanded_relation}")
        await connection.execute(
            f"""CREATE UNLOGGED TABLE {expanded_relation} WITH (autovacuum_enabled = false) AS
SELECT om.npi, om.office_key, array_agg(DISTINCT e.location_key ORDER BY e.location_key) AS all_location_keys
  FROM {office_map} AS om
  JOIN {eligible_relation} AS e ON e.npi = om.npi AND e.address_key = om.address_key
 GROUP BY om.npi, om.office_key"""
        )
        await connection.execute(f"ANALYZE {expanded_relation}")
        await connection.execute(
            f"""UPDATE {office_map} AS om
   SET office_location_keys = ex.all_location_keys
  FROM {expanded_relation} AS ex
 WHERE om.npi = ex.npi AND om.office_key = ex.office_key"""
        )
        await connection.execute(f"DROP TABLE IF EXISTS {expanded_relation}")


_PGS_CANDIDATE_SELECT_COLUMNS: tuple[str, ...] = (
    "c.npi",
    "c.premise_key::text AS premise_key",
    "c.address_key::text AS address_key",
    "c.location_key",
    "c.entity_type",
    "c.type",
    "c.address_precision",
    "c.first_line",
    "c.second_line",
    "c.formatted_address",
    f"c.{ADDRESS_SCORE_COLUMN}",
    f"c.{SOURCE_COUNT_COLUMN}",
    "c.distinct_payer_count",
    "c.distinct_fhir_payer_count",
    "c.srid_count",
    "c.is_pmb",
    "c.is_inferred_npi",
    "c.has_conflicting_premise",
    "c.is_visible_eligible",
)


async def _populate_office_map(
    connection,
    schema: str,
    load_table: str,
    *,
    uses_service_locations: bool = True,
    eligible_relation: str | None = None,
    can_plan_same_site: bool = True,
) -> None:
    """Plan sparse office_key groups from staged multi-row >=45 sites via Rust + binary COPY."""
    relation_by_stage = {stage: storage_relation(schema, name) for stage, name in _stage_tables(load_table).items()}
    office_tables = _office_stage_tables(load_table)
    office_relation_by_stage = {key: storage_relation(schema, name) for key, name in office_tables.items()}
    office_map_name = office_tables["office_map"]
    office_map = office_relation_by_stage["office_map"]
    candidates = office_relation_by_stage["office_candidates"]
    await connection.execute(f"DROP TABLE IF EXISTS {office_map}, {candidates}")
    await connection.execute(create_office_map_table_sql(office_map))
    staged_candidates: str | None = None
    if can_plan_same_site:
        eligible_cte_prefix, eligible_source, _filter = _eligible_source_parts(
            relation_by_stage, uses_service_locations=uses_service_locations, eligible_relation=eligible_relation
        )
        staged_candidates = await _stage_pgs_office_candidates(
            connection,
            addresses_relation=relation_by_stage["addresses"],
            eligible_cte_prefix=eligible_cte_prefix,
            eligible_source=eligible_source,
            relation_by_stage=office_relation_by_stage,
        )
    if staged_candidates is not None:
        await connection.execute(f"CREATE INDEX ON {staged_candidates} (npi, premise_key, address_key, location_key)")
        await connection.execute(f"ANALYZE {staged_candidates}")
        await stream_plan_office_map_from_candidates(
            connection,
            schema_name=schema,
            office_map_table_name=office_map_name,
            candidates_relation=staged_candidates,
            projection_name="provider_geo_search",
            candidate_columns=_PGS_CANDIDATE_SELECT_COLUMNS,
        )
        await connection.execute(f"DROP TABLE IF EXISTS {staged_candidates}")
    await connection.execute(f"CREATE UNIQUE INDEX ON {office_map} (npi, address_key)")
    await connection.execute(f"ANALYZE {office_map}")
    if staged_candidates is not None and eligible_relation is not None:
        await _expand_pgs_office_location_keys(
            connection, office_map, eligible_relation, office_relation_by_stage["office_expanded"]
        )
        await connection.execute(f"ANALYZE {office_map}")


def _projection_count_validation_sql(relation: str, *, has_office_cols: bool) -> str:
    office_identity_select = (
        f",\n                   COALESCE(bool_or({OFFICE_KEY_COLUMN} IS NULL), false) AS has_null_office,"
        f"\n                   COALESCE("
        f'min({OFFICE_KEY_COLUMN}::text COLLATE "C") <> max({OFFICE_KEY_COLUMN}::text COLLATE "C"), false)'
        f" AS has_split_office_mapping"
        if has_office_cols
        else ",\n                   false AS has_null_office,\n                   false AS has_split_office_mapping"
    )
    office_groups_cte = (
        f"""office_groups AS (
            SELECT (count(*) > 1 AND NOT COALESCE(bool_and({SHARES_OFFICE_COLUMN} IS TRUE), false))
                   OR (count(*) = 1 AND COALESCE(bool_or({SHARES_OFFICE_COLUMN} IS DISTINCT FROM FALSE), false))
                   AS has_office_flag_mismatch
              FROM {relation}
             GROUP BY npi, {OFFICE_KEY_COLUMN}
        ), """
        if has_office_cols
        else "office_groups AS (SELECT false AS has_office_flag_mismatch), "
    )
    return f"""WITH identity_groups AS (
            SELECT count(*) AS group_rows,
                   (count(*) > 1 AND NOT COALESCE(bool_and(shares_identity IS TRUE), false))
                   OR (count(*) = 1 AND COALESCE(bool_or(shares_identity IS DISTINCT FROM FALSE), false))
                   AS has_flag_mismatch,
                   COALESCE(bool_or(location_key IS NULL), false) AS has_null_location{office_identity_select}
              FROM {relation}
             GROUP BY npi, address_key
        ), {office_groups_cte}identity_summary AS (
            SELECT COALESCE(sum(group_rows), 0)::bigint AS row_count,
                   count(*)::bigint AS identity_count,
                   COALESCE(bool_or(has_flag_mismatch), false) AS has_flag_mismatch,
                   COALESCE(bool_or(has_null_location), false) AS has_null_location,
                   COALESCE(bool_or(has_null_office), false) AS has_null_office,
                   COALESCE(bool_or(has_split_office_mapping), false) AS has_split_office_mapping
              FROM identity_groups
        ), office_summary AS (
            SELECT COALESCE(bool_or(has_office_flag_mismatch), false) AS has_office_flag_mismatch
              FROM office_groups
        ), duplicate_location AS (
            SELECT EXISTS (SELECT 1 FROM {relation} GROUP BY location_key HAVING count(*) > 1) AS has_duplicate
        )
        SELECT identity_summary.row_count,
               identity_summary.identity_count,
               CASE WHEN identity_summary.has_null_location OR duplicate_location.has_duplicate
                    THEN identity_summary.row_count - 1
                    ELSE identity_summary.row_count END AS location_count,
               CASE WHEN identity_summary.has_flag_mismatch
                    THEN identity_summary.identity_count + 1
                    ELSE identity_summary.identity_count END AS split_identity_count,
               (identity_summary.has_null_office
                OR identity_summary.has_split_office_mapping
                OR office_summary.has_office_flag_mismatch) AS has_office_mismatch
          FROM identity_summary
          CROSS JOIN office_summary
          CROSS JOIN duplicate_location"""


async def _validate_projection_counts(
    connection, relation: str, *, has_office_cols: bool | None = None
) -> dict[str, int]:
    """Verify non-empty rows, unique location_key, exact shares_identity/shares_office, and office_key invariants."""
    if has_office_cols is None:
        has_office_cols = bool(
            await connection.fetchval(
                "SELECT count(*) = 2 FROM pg_attribute "
                "WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped "
                f"AND attname IN ('{OFFICE_KEY_COLUMN}', '{SHARES_OFFICE_COLUMN}')",
                relation,
            )
        )
    counts = await connection.fetchrow(_projection_count_validation_sql(relation, has_office_cols=has_office_cols))
    if counts["row_count"] == 0 or counts["location_count"] != counts["row_count"]:
        raise ProviderGeoSearchError("projection rows must be non-empty with one row per location")
    if counts["split_identity_count"] != counts["identity_count"]:
        raise ProviderGeoSearchError("projection shared-identity flags do not match its rows")
    if counts.get("has_office_mismatch"):
        raise ProviderGeoSearchError("projection office_key or shares_office flags do not match its rows")
    return {
        "row_count": counts["row_count"],
        "identity_count": counts["identity_count"],
        "location_count": counts["location_count"],
        "split_identity_count": counts["split_identity_count"],
    }


async def _finish_generation(
    connection,
    schema: str,
    load_table: str,
    table: str,
    index_driver: _IndexDriver | None,
    *,
    uses_service_locations: bool = True,
    can_plan_same_site: bool = True,
) -> dict[str, int]:
    """Build, order, index, analyze and validate the unpublished table; no live relation is read here."""
    relation = storage_relation(schema, table)
    await connection.execute(f"DROP TABLE IF EXISTS {relation}")
    eligible_relation = await _populate_eligible_stage(
        connection, schema, load_table, uses_service_locations=uses_service_locations
    )
    await _populate_office_map(
        connection,
        schema,
        load_table,
        uses_service_locations=uses_service_locations,
        eligible_relation=eligible_relation,
        can_plan_same_site=can_plan_same_site,
    )
    await connection.execute(
        _projection_sql(
            schema,
            load_table,
            table,
            uses_service_locations=uses_service_locations,
            eligible_relation=eligible_relation,
        )
    )
    await connection.execute(
        f"ALTER TABLE {relation} ALTER COLUMN {ZIP5_VALID_COLUMN} SET NOT NULL, "
        f"ALTER COLUMN {SOURCE_COUNT_COLUMN} SET NOT NULL, "
        f"ALTER COLUMN {TELEHEALTH_ONLY_COLUMN} SET NOT NULL, "
        f"ALTER COLUMN {OFFICE_KEY_COLUMN} SET NOT NULL, "
        f"ALTER COLUMN {SHARES_OFFICE_COLUMN} SET NOT NULL"
    )
    # Index-only lookups need the visibility map from the first read, not from the first autovacuum.
    await connection.execute(f"VACUUM {relation}")
    for name in _all_stage_table_names(load_table):
        await connection.execute(f"DROP TABLE IF EXISTS {storage_relation(schema, name)}")
    await _index_projection(connection, table, relation, index_driver)
    await connection.execute(f"ANALYZE {relation}")
    counts = await _validate_projection_counts(connection, relation, has_office_cols=True)
    await _grant_address_readers(connection, schema, relation)
    return counts


async def _build_generation(
    connection, schema: str, *, uses_service_locations: bool, index_driver: _IndexDriver | None
) -> tuple[int, str] | None:
    """Load from consistent inputs in short batches, then prepare the unpublished table without live locks.

    Returns None when an input was published during the load; the caller builds again.
    """
    state = _state(schema)
    generation = await connection.fetchval(f"SELECT COALESCE(max(generation), 0) + 1 FROM {state}")
    table, load_table = f"{TABLE_PREFIX}{generation}", f"{TABLE_PREFIX}{generation}_load"
    await connection.execute("SET statement_timeout = 0")
    await connection.execute(_BUILD_MEMORY)
    try:
        captured = await _captured_inputs(connection, schema)
        if None in captured:
            raise ProviderGeoSearchError("address and NPI generations must be published before the projection")
        available_office_cols = await _load_rows(
            connection, schema, load_table, uses_service_locations=uses_service_locations
        )
        if await _captured_inputs(connection, schema) != captured:
            await _drop_unpublished(connection, schema, _all_stage_table_names(load_table))
            return None
        can_plan_same_site = (
            available_office_cols is None or {"premise_key", "first_line", "second_line"} <= available_office_cols
        )
        counts = await _finish_generation(
            connection,
            schema,
            load_table,
            table,
            index_driver,
            uses_service_locations=uses_service_locations,
            can_plan_same_site=can_plan_same_site,
        )
        await connection.execute(
            f"""INSERT INTO {state} (generation, table_name, address_input, npi_input, include_service_locations,
                                     row_count, identity_unique, layout)
                VALUES ($1, $2, $3::jsonb, $4::jsonb, $5, $6, $7, $8)""",
            generation,
            table,
            *captured,
            uses_service_locations,
            counts["row_count"],
            counts["identity_count"] == counts["row_count"],
            LAYOUT,
        )
    except BaseException:
        await _drop_unpublished(connection, schema, (*_all_stage_table_names(load_table), table))
        raise
    finally:
        await connection.execute(
            "RESET statement_timeout; RESET maintenance_work_mem; RESET work_mem; "
            "RESET max_parallel_workers_per_gather; RESET max_parallel_maintenance_workers"
        )
    return generation, table


async def _drop_unpublished(connection, schema: str, tables: tuple[str, ...]) -> None:
    try:
        for name in tables:
            await connection.execute(f"DROP TABLE IF EXISTS {storage_relation(schema, name)}")
    except Exception as error:  # The original failure matters more than cleanup; the next build drops these.
        logger.warning("Could not drop unpublished provider geo search tables %s: %s", tables, error)


async def _has_published(connection, schema: str, generation: int) -> bool:
    """Switch the current pointer if the generation's inputs are still the published ones."""
    state = _state(schema)
    address_sql, npi_sql = input_keys_sql(schema)
    async with connection.transaction():
        await connection.execute("SET LOCAL lock_timeout = '10s'")
        is_fresh = await connection.fetchval(
            f"""SELECT s.address_input = ({address_sql}) AND s.npi_input = ({npi_sql})
                  FROM {state} AS s WHERE s.generation = $1 FOR UPDATE""",
            generation,
        )
        if not is_fresh:
            return False
        prior_generation = await connection.fetchval(f"SELECT generation FROM {state} WHERE is_current FOR UPDATE")
        await connection.execute(f"UPDATE {state} SET is_current = false WHERE is_current")
        await connection.execute(
            f"UPDATE {state} SET is_current = true, published_at = clock_timestamp() WHERE generation = $1",
            generation,
        )
        await connection.execute(
            f"INSERT INTO {_lineage(schema)} (generation, previous_generation, recorded_at) "
            "VALUES ($1, $2, clock_timestamp()) "
            "ON CONFLICT (generation) DO UPDATE SET previous_generation = EXCLUDED.previous_generation, "
            "recorded_at = clock_timestamp()",
            generation,
            prior_generation,
        )
    return True


async def _drop_generation(connection, schema: str, generation: int, table: str) -> None:
    """Remove one non-serving generation; a busy table is left for the next build."""
    if not TABLE_NAME_PATTERN.fullmatch(table):
        raise ProviderGeoSearchError("projection table name is invalid")
    try:
        async with connection.transaction():
            await connection.execute("SET LOCAL lock_timeout = '2s'")
            await connection.execute("SELECT pg_advisory_xact_lock($1)", RETIRE_LOCK_ID)
            await connection.execute(f"DROP TABLE IF EXISTS {storage_relation(schema, table)}")
            await connection.execute(
                f"DELETE FROM {_state(schema)} WHERE generation = $1 AND NOT is_current", generation
            )
    except Exception as error:  # Retention must never fail a published rebuild.
        logger.warning("Could not drop provider geo search generation %s: %s", generation, error)


_RETIRE_QUIET_ERRORS = (
    asyncpg.LockNotAvailableError,
    asyncpg.QueryCanceledError,
)


def _retirable_generations_sql(
    state: str,
    *,
    lineage_table: str | None = None,
    hold_table: str | None = None,
) -> str:
    """Select retired or abandoned generations below current while keeping rollback targets, holds, and high-water IDs."""
    cur_gen = f"COALESCE((SELECT max(generation) FROM {state} WHERE is_current), 0)"
    newest_overall = (
        f"(SELECT generation FROM {state} WHERE published_at IS NOT NULL AND NOT is_current "
        "AND pg_catalog.to_regclass(format('%I.%I', $1::text, table_name)) IS NOT NULL "
        "ORDER BY published_at DESC, generation DESC LIMIT 1)"
    )
    newest_below = (
        f"(SELECT generation FROM {state} WHERE published_at IS NOT NULL AND NOT is_current "
        f"AND generation < {cur_gen} "
        "AND pg_catalog.to_regclass(format('%I.%I', $1::text, table_name)) IS NOT NULL "
        "ORDER BY published_at DESC, generation DESC LIMIT 1)"
    )
    if lineage_table is None or hold_table is None:
        # Before destination-local lineage/hold tracking exists, reclaim only abandoned unpublished builds.
        return f"""SELECT s.generation, s.table_name FROM {state} AS s
                 WHERE $1::text IS NOT NULL
                   AND NOT s.is_current AND s.generation < {cur_gen} AND s.published_at IS NULL
                 ORDER BY s.generation"""
    cur_prev = f"(SELECT l.previous_generation FROM {lineage_table} AS l WHERE l.generation = {cur_gen})"
    # Retire published rows only once both current and its rollback target(s) have destination-local lineage rows.
    lineage_ready = (
        f"EXISTS (SELECT 1 FROM {lineage_table} AS lc WHERE lc.generation = {cur_gen}) "
        f"AND NOT EXISTS (SELECT 1 FROM {state} AS p WHERE p.published_at IS NOT NULL AND NOT p.is_current "
        f"AND p.generation = {cur_prev} "
        f"AND NOT EXISTS (SELECT 1 FROM {lineage_table} AS lp WHERE lp.generation = p.generation)) "
        f"AND NOT EXISTS (SELECT 1 FROM {state} AS r WHERE r.generation = {newest_below} "
        f"AND NOT EXISTS (SELECT 1 FROM {lineage_table} AS lr WHERE lr.generation = r.generation))"
    )
    return f"""SELECT s.generation, s.table_name FROM {state} AS s
             WHERE NOT s.is_current
               AND s.generation < {cur_gen}
               AND (s.published_at IS NULL OR ({lineage_ready}))
               AND s.generation IS DISTINCT FROM {cur_prev}
               AND NOT EXISTS (SELECT 1 FROM {hold_table} AS h WHERE h.generation = s.generation)
               AND s.generation IS DISTINCT FROM {newest_overall}
               AND s.generation IS DISTINCT FROM {newest_below}
             ORDER BY s.generation"""


async def _fetch_retirable_generations(connection, state_table: str, schema: str) -> list[object]:
    """Read retirable generations inside a lock-bounded transaction so DDL on state never stalls discovery."""
    lineage_table, hold_table = _lineage(schema), _hold(schema)
    async with connection.transaction():
        await connection.execute("SET LOCAL lock_timeout = '500ms'")
        active_lineage = lineage_table if await _has_relation(connection, lineage_table) else None
        active_hold = hold_table if await _has_relation(connection, hold_table) else None
        query_sql = _retirable_generations_sql(state_table, lineage_table=active_lineage, hold_table=active_hold)
        return await connection.fetch(query_sql, schema)


async def _attempt_drop_retired_generation(connection, schema: str, generation: int, table: str) -> str:
    """Attempt one non-blocking retirement transaction; return 'dropped', 'busy', or 'deferred'."""
    if not TABLE_NAME_PATTERN.fullmatch(table):
        logger.warning("Deferred retirement drop of invalid provider geo search table %r", table)
        return "deferred"
    relation = storage_relation(schema, table)
    state_table, lineage_table, hold_table = _state(schema), _lineage(schema), _hold(schema)
    try:
        async with connection.transaction():
            await connection.execute("SET LOCAL lock_timeout = '500ms'")
            if not await connection.fetchval("SELECT pg_try_advisory_xact_lock($1)", RETIRE_LOCK_ID):
                return "busy"
            await connection.fetchval(f"SELECT generation FROM {state_table} WHERE is_current FOR SHARE NOWAIT")
            active_lineage = lineage_table if await _has_relation(connection, lineage_table) else None
            active_hold = hold_table if await _has_relation(connection, hold_table) else None
            eligible_sql = _retirable_generations_sql(state_table, lineage_table=active_lineage, hold_table=active_hold)
            is_still_eligible = await connection.fetchval(
                f"SELECT 1 FROM ({eligible_sql}) AS eligible WHERE eligible.generation = $2",
                schema,
                generation,
            )
            if is_still_eligible is None:
                return "deferred"
            is_retirable = await connection.fetchval(
                f"SELECT 1 FROM {state_table} WHERE generation = $1 AND NOT is_current FOR UPDATE NOWAIT",
                generation,
            )
            if is_retirable is None:
                return "deferred"
            if await connection.fetchval("SELECT pg_catalog.to_regclass($1) IS NOT NULL", relation):
                await connection.execute(f"LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE NOWAIT")
                await connection.execute(f"DROP TABLE {relation} RESTRICT")
            await connection.execute(f"DELETE FROM {state_table} WHERE generation = $1 AND NOT is_current", generation)
            if active_lineage is not None:
                await connection.execute(f"DELETE FROM {active_lineage} WHERE generation = $1", generation)
    except _RETIRE_QUIET_ERRORS:
        return "deferred"
    except Exception as error:
        logger.warning("Deferred retirement drop of provider geo search generation %s: %s", generation, error)
        return "deferred"
    return "dropped"


async def _has_dropped_retired_generation(connection, schema: str, generation: int, table: str) -> bool:
    """Drop one retired projection non-blockingly with short lock-free retries on RETIRE_LOCK_ID."""
    for attempt in range(_RETIRE_LOCK_ATTEMPTS):
        outcome = await _attempt_drop_retired_generation(connection, schema, generation, table)
        if outcome == "dropped":
            return True
        if outcome != "busy" or attempt + 1 >= _RETIRE_LOCK_ATTEMPTS:
            return False
        await asyncio.sleep(_RETIRE_RETRY_DELAY_SECONDS)
    return False


async def retire_provider_geo_search_generations(
    connection,
    *,
    schema: str = "mrf",
    should_execute: bool = True,
) -> dict[str, object]:
    """Retire superseded provider_geo_search generations without acquiring BUILD_LOCK_ID or blocking readers."""
    storage_identifier(schema)
    state_table = _state(schema)
    if await connection.fetchval("SELECT pg_catalog.to_regclass($1) IS NOT NULL", state_table) is not True:
        return {"state": "skipped", "reason": "state_table_missing", "tables": []}
    if not should_execute:
        try:
            listed_rows = await _fetch_retirable_generations(connection, state_table, schema)
        except Exception as error:
            logger.warning("Deferred provider geo search retirement listing: %s", error)
            return {"state": "deferred", "reason": "query_failed", "tables": []}
        return {"state": "listed", "tables": [str(entry["table_name"]) for entry in listed_rows]}
    if not await connection.fetchval("SELECT pg_try_advisory_lock($1)", SWEEP_LOCK_ID):
        return {"state": "deferred", "reason": "sweep_lock_busy", "tables": []}
    try:
        if await connection.fetchval(_BUILD_LOCK_HELD_SQL) is True:
            return {"state": "deferred", "reason": "build_in_progress", "tables": []}
        try:
            retired_rows = await _fetch_retirable_generations(connection, state_table, schema)
        except Exception as error:
            logger.warning("Deferred provider geo search retirement query: %s", error)
            return {"state": "deferred", "reason": "query_failed", "tables": []}
        dropped_tables: list[str] = []
        deferred_tables: list[str] = []
        for entry in retired_rows:
            table_name = str(entry["table_name"])
            is_dropped = await _has_dropped_retired_generation(connection, schema, int(entry["generation"]), table_name)
            (dropped_tables if is_dropped else deferred_tables).append(table_name)
        return {"state": "retired", "tables": dropped_tables, "deferred": deferred_tables}
    finally:
        with suppress(Exception):
            await connection.execute("SELECT pg_advisory_unlock($1)", SWEEP_LOCK_ID)


async def _drop_retired(connection, schema: str) -> None:
    """Keep the current generation, usable rollback targets, and the high-water generation."""
    state_table = _state(schema)
    try:
        retired_rows = await _fetch_retirable_generations(connection, state_table, schema)
    except Exception as error:  # Retention must never fail a published rebuild.
        logger.warning("Could not query retired provider geo search generations: %s", error)
        return
    for entry in retired_rows:
        await _has_dropped_retired_generation(connection, schema, int(entry["generation"]), str(entry["table_name"]))


async def rebuild_provider_geo_search(
    connection,
    *,
    schema: str = "mrf",
    uses_service_locations: bool | None = None,
    force: bool = False,
    waits_for_build: bool = True,
    index_driver: _IndexDriver | None = None,
) -> dict[str, object]:
    """Build and publish generations until the current one matches the published inputs."""
    storage_identifier(schema)
    if uses_service_locations is None:
        uses_service_locations = include_service_locations()
    outcome_by_field = {"status": "busy", "include_service_locations": uses_service_locations}
    should_wait, needs_build = waits_for_build, force
    for _round in range(_BUILD_ATTEMPTS):
        if should_wait:
            await connection.execute("SELECT pg_advisory_lock($1)", BUILD_LOCK_ID)
        elif not await connection.fetchval("SELECT pg_try_advisory_lock($1)", BUILD_LOCK_ID):
            return outcome_by_field
        try:
            outcome_by_field = await _rebuild_locked(
                connection,
                schema,
                uses_service_locations=uses_service_locations,
                needs_build=needs_build,
                index_driver=index_driver,
            )
        finally:
            await connection.execute("SELECT pg_advisory_unlock($1)", BUILD_LOCK_ID)
        # A caller refused as busy while this build finished relies on this check after the unlock.
        if await _is_current(connection, schema, uses_service_locations=uses_service_locations):
            return outcome_by_field
        should_wait = needs_build = False
    raise ProviderGeoSearchError("projection inputs kept changing during the build")


async def _rebuild_locked(
    connection, schema: str, *, uses_service_locations: bool, needs_build: bool, index_driver: _IndexDriver | None
):
    await _ensure_state_table(connection, schema)
    await _grant_address_readers(connection, schema, _state(schema))
    await _grant_address_readers(connection, schema, _lineage(schema))
    await _grant_address_readers(connection, schema, _hold(schema))
    # Retired here, never right after a publish: a read that picked a generation just before the switch
    # still finds its table, since anything dropped stopped serving at least one publish earlier.
    await _drop_retired(connection, schema)
    outcome_by_field = {"status": "current", "include_service_locations": uses_service_locations}
    for _attempt in range(_BUILD_ATTEMPTS):
        # Rechecked after each publish: an input may have been published while this build ran.
        if not needs_build and await _is_current(connection, schema, uses_service_locations=uses_service_locations):
            return outcome_by_field
        needs_build = False
        built = await _build_generation(
            connection, schema, uses_service_locations=uses_service_locations, index_driver=index_driver
        )
        if built is None:
            logger.info("Provider geo search inputs were published during the load; loading again")
            continue
        generation, table = built
        if await _has_published(connection, schema, generation):
            outcome_by_field = {
                "status": "published",
                "generation": generation,
                "table": f"{schema}.{table}",
                "include_service_locations": uses_service_locations,
            }
        else:
            logger.info("Provider geo search inputs changed while building generation %s", generation)
            await _drop_generation(connection, schema, generation, table)
    if await _is_current(connection, schema, uses_service_locations=uses_service_locations):
        return outcome_by_field
    raise ProviderGeoSearchError("projection inputs kept changing during the build")


async def _resolve_rollback_target_tx(connection, schema: str, state: str, current: int) -> int:
    """Resolve an unambiguous rollback target using verified local lineage or fail closed when ambiguous."""
    lineage = _lineage(schema)
    recorded_prev = (
        await connection.fetchval(f"SELECT previous_generation FROM {lineage} WHERE generation = $1", current)
        if await _has_relation(connection, lineage)
        else None
    )
    if recorded_prev is not None:
        previous = await connection.fetchval(
            f"""SELECT generation FROM {state}
                 WHERE generation = $2 AND published_at IS NOT NULL AND NOT is_current
                   AND to_regclass(format('%I.%I', $1::text, table_name)) IS NOT NULL""",
            schema,
            recorded_prev,
        )
        if previous is not None:
            return int(previous)
    candidate_rows = await connection.fetch(
        f"""SELECT generation FROM {state}
             WHERE published_at IS NOT NULL AND NOT is_current
               AND to_regclass(format('%I.%I', $1::text, table_name)) IS NOT NULL
             ORDER BY published_at DESC, generation DESC
             LIMIT 2""",
        schema,
    )
    if not candidate_rows:
        raise ProviderGeoSearchError("no earlier provider geo search generation to roll back to")
    if len(candidate_rows) > 1:
        raise ProviderGeoSearchError(
            "ambiguous provider geo search rollback target without verified destination-local lineage"
        )
    return int(candidate_rows[0]["generation"])


async def rollback_provider_geo_search(connection, *, schema: str = "mrf") -> dict[str, object]:
    """Point readers back at the verified local predecessor, or fail closed if multiple predecessors exist."""
    state = _state(schema)
    await connection.execute("SELECT pg_advisory_lock($1)", BUILD_LOCK_ID)
    try:
        async with connection.transaction():
            current = await connection.fetchval(f"SELECT generation FROM {state} WHERE is_current FOR UPDATE")
            if current is None:
                raise ProviderGeoSearchError("no earlier provider geo search generation to roll back to")
            previous = await _resolve_rollback_target_tx(connection, schema, state, int(current))
            await connection.execute(f"UPDATE {state} SET is_current = false WHERE is_current")
            await connection.execute(
                f"UPDATE {state} SET is_current = true, published_at = clock_timestamp() WHERE generation = $1",
                previous,
            )
        return {"status": "rolled_back", "from": current, "to": previous}
    finally:
        await connection.execute("SELECT pg_advisory_unlock($1)", BUILD_LOCK_ID)


@asynccontextmanager
async def _build_driver():
    """Close the detached session on failure before the pool invalidates its connection proxy."""
    from db.connection import db

    async with db.acquire_driver(detached=True) as connection:
        try:
            yield connection
        except BaseException:
            try:
                await connection.close(timeout=5)
            except Exception:
                logger.warning("Failed to close detached projection connection", exc_info=True)
            raise


async def run_provider_geo_search(*, rollback: bool = False, force: bool = False) -> dict[str, object]:
    """Run a rebuild (or rollback) on the configured database for the CLI and importer hooks."""
    from process.ext.utils import ensure_database

    schema = os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"
    await ensure_database(False)
    async with _build_driver() as connection:
        if rollback:
            return await rollback_provider_geo_search(connection, schema=schema)
        return await rebuild_provider_geo_search(connection, schema=schema, force=force, index_driver=_build_driver)


async def refresh_after_publication(source: str, *, test_mode: bool = False) -> None:
    """Rebuild after an address or NPI publication committed; readers keep the previous generation meanwhile.

    A failed rebuild, or one stopped because the disk is nearly full, drops its unpublished tables and
    releases the build lock, which leaves readers on the address table.
    """
    if test_mode:
        return

    async def rebuild():
        """Own the connection inside the guarded step, so a stop also ends its running statement."""
        async with _build_driver() as connection:
            return await rebuild_provider_geo_search(
                connection,
                schema=os.getenv("HLTHPRT_DB_SCHEMA") or "mrf",
                waits_for_build=False,
                index_driver=_build_driver,
            )

    try:
        result = await run_above_free_space_floor("provider-geo-search", rebuild)
        logger.info("Provider geo search after %s publication: %s", source, result)
    except Exception:  # The input publication already committed and must stay successful.
        logger.exception("Provider geo search rebuild after %s publication failed; reads use addresses", source)

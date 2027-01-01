# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL templates and static query fragments for membership lookups."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text

from api.address_source_filter import parse_min_address_sources
from api.provider_specialty_filters import resolve_provider_specialty_filter
from api.ptg2_address_assurance_sql import UNIFIED_ASSURED_LOCATION_CTES_SQL as _UNIFIED_ASSURED_LOCATION_CTES_SQL
from api.ptg2_address_assurance_sql import geo_envelope_bounds
from api.ptg2_address_policy import PTG2_LEGACY_ADDRESS_COLUMNS as _PTG2_LEGACY_ADDRESS_COLUMNS
from api.ptg2_address_policy import PTG2_UNIFIED_ADDRESS_COLUMNS as _PTG2_UNIFIED_ADDRESS_COLUMNS
from api.ptg2_geo_policy import is_provider_address_geo_capability_available
from api.ptg2_serving_utils import (
    _normalize_zip5,
    _row_mapping,
)
from api.ptg2_serving_utils import has_location_filter as _has_location_filter
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.contact import (
    _ptg2_individual_npi_exists_sql,
    _request_value_or_none,
)
from api.ptg_serving.address.corroboration import (
    _inferred_provider_taxonomy_code_sql,
    _inferred_provider_taxonomy_rule,
    _ptg2_address_serving_table,
    _ptg2_manifest_id,
)
from api.ptg_serving.address.models import (
    PTG2_SCHEMA,
    _is_unified_address_table,
    _ManifestRateScope,
    _ptg2_geo_assured_address_sql,
    _ptg2_geo_distance_miles_sql,
    _ptg2_geo_dwithin_sql,
    _ptg2_geo_knn_meters_sql,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.scope import _ptg2_manifest_id_bytes
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


def _has_rate_scope_group(rate_scope: _ManifestRateScope, value: Any) -> bool:
    group_id = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)(value)
    if not group_id:
        return False
    binary_group_id = _ptg2_manifest_id_bytes(group_id)
    return bool(binary_group_id and binary_group_id in rate_scope.group_id_bytes)


@dataclass(frozen=True)
class _MembershipLocationQuery:
    address_table: str
    npi_scope_table: str
    filter_sql: str
    parameter_map: dict[str, Any]
    distance_sql: str
    knn_order_sql: str | None
    address_assurance_sql: str = "TRUE"
    address_filter_sql: str | None = None
    taxonomy_index_sql: str | None = None
    knn_prefilter_sql: str = "TRUE"
    provider_filter_sql: str = "TRUE"
    zcta_relation_sql: str | None = None
    address_only_filter_sql: str | None = None
    has_spatial_identity_coherence: bool = False


_MEMBERSHIP_NPI_SQL = """
WITH matched AS MATERIALIZED (
    SELECT
        addr.npi,
        {distance_sql} AS distance_miles,
        ROW_NUMBER() OVER (
            PARTITION BY addr.npi
            ORDER BY {distance_sql} ASC NULLS LAST,
                     CASE addr.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 ELSE 2 END,
                     addr.checksum,
                     addr.location_key
        ) AS address_rank
    FROM {address_table} addr
    WHERE {address_filter_sql}
      AND {address_assurance_sql}
      AND EXISTS (
          SELECT 1
          FROM {npi_scope_table} npi_scope
          WHERE npi_scope.snapshot_key = :shared_snapshot_key
            AND npi_scope.npi = addr.npi
          OFFSET 0
      )
)
SELECT npi, distance_miles, address_rank
FROM matched
WHERE address_rank = 1
ORDER BY distance_miles ASC NULLS LAST, npi
LIMIT :limit OFFSET :offset
"""


_MEMBERSHIP_CANDIDATE_NPI_SQL = """
WITH scoped AS MATERIALIZED (
    SELECT sc.npi
    FROM (
        SELECT DISTINCT candidate_npi AS npi
        FROM unnest(CAST(:candidate_npis AS bigint[])) AS candidate_list(candidate_npi)
    ) c
    JOIN {npi_scope_table} sc
      ON sc.snapshot_key = :shared_snapshot_key
     AND sc.npi = c.npi
    WHERE ({sc_provider_filter_sql})
)
SELECT sc.npi
FROM scoped sc
CROSS JOIN LATERAL (
    SELECT 1
    FROM {address_table} addr
    WHERE addr.npi = sc.npi
      AND {fenced_address_filter_sql}
      AND {address_assurance_sql}
    LIMIT 1
) hit
LIMIT :limit
"""


_ELIGIBLE_ZIPS_CTE_SQL = """eligible_zips AS MATERIALIZED (
    SELECT zip5, MIN(zip_dist_sq) AS zip_dist_sq
    FROM (
        SELECT
            z.zcta5ce::varchar AS zip5,
            (
                POWER(((public.ST_XMin(z.the_geom) + public.ST_XMax(z.the_geom)) * 0.5) - CAST(:geo_long AS double precision), 2)
                + POWER(((public.ST_YMin(z.the_geom) + public.ST_YMax(z.the_geom)) * 0.5) - CAST(:geo_lat AS double precision), 2)
            ) AS zip_dist_sq
        FROM {zcta_relation_sql} z
        WHERE z.the_geom && public.ST_MakeEnvelope(
            CAST(:geo_min_long AS double precision),
            CAST(:geo_min_lat AS double precision),
            CAST(:geo_max_long AS double precision),
            CAST(:geo_max_lat AS double precision),
            4269
        )
        AND (
            public.Geography(public.ST_MakePoint(
                LEAST(GREATEST(CAST(:geo_long AS double precision), public.ST_XMin(z.the_geom)), public.ST_XMax(z.the_geom)),
                LEAST(GREATEST(CAST(:geo_lat AS double precision), public.ST_YMin(z.the_geom)), public.ST_YMax(z.the_geom))
            )) <-> public.Geography(public.ST_MakePoint(
                CAST(:geo_long AS double precision), CAST(:geo_lat AS double precision)
            ))
        ) <= (CAST(:geo_radius_miles AS double precision) * 1609.344 + 50.0)
        {exact_zip_union_sql}
    ) raw_zips
    GROUP BY zip5
)"""


_MEMBERSHIP_ZCTA_NPI_SQL = (
    "WITH "
    + _ELIGIBLE_ZIPS_CTE_SQL
    + """, {eligible_zip_state_map_cte_sql}ordered_zips AS MATERIALIZED (
    SELECT zip5, ROW_NUMBER() OVER (ORDER BY zip_dist_sq ASC, zip5 ASC) AS zip_rank
    FROM eligible_zips
), ring1_distinct AS MATERIALIZED (
    SELECT zin.npi, ARRAY_AGG(DISTINCT zin.zip5) AS matched_zips
    FROM (
        SELECT addr.npi, addr.zip5
        FROM ordered_zips ez
        JOIN {address_table} addr ON addr.zip5 = ez.zip5
        WHERE ez.zip_rank <= 12
          AND addr.npi IS NOT NULL
          AND addr.type IN ('primary', 'secondary', 'practice', 'site')
        OFFSET 0
    ) zin
    GROUP BY zin.npi
), ring1_candidates AS MATERIALIZED (
    SELECT d.npi, d.matched_zips
    FROM ring1_distinct d
    JOIN {npi_scope_table} sc
      ON sc.snapshot_key = :shared_snapshot_key
     AND sc.npi = d.npi
    WHERE ({sc_provider_filter_sql})
), ring1_assured AS MATERIALIZED (
    SELECT c.npi
    FROM ring1_candidates c
    CROSS JOIN LATERAL (
        SELECT 1
        FROM {address_table} addr
        WHERE addr.zip5 = ANY(c.matched_zips)
          AND addr.npi = c.npi
          AND {fenced_address_filter_sql}
          AND {address_assurance_sql}
        LIMIT 1
    ) hit
    LIMIT :probe_limit_plus_one
), ring1_stats AS MATERIALIZED (
    SELECT
        COUNT(*)::bigint AS hit_count,
        COALESCE(jsonb_object_agg(npi::text, true), '{{}}'::jsonb) AS npi_map
    FROM ring1_assured
), ring2_distinct AS MATERIALIZED (
    SELECT zin.npi, ARRAY_AGG(DISTINCT zin.zip5) AS matched_zips
    FROM (
        SELECT addr.npi, addr.zip5
        FROM ordered_zips ez
        JOIN {address_table} addr ON addr.zip5 = ez.zip5
        WHERE (SELECT hit_count < :probe_limit_plus_one FROM ring1_stats)
          AND ez.zip_rank > 12
          AND addr.npi IS NOT NULL
          AND addr.type IN ('primary', 'secondary', 'practice', 'site')
        OFFSET 0
    ) zin
    GROUP BY zin.npi
), ring2_candidates AS MATERIALIZED (
    SELECT d.npi, d.matched_zips
    FROM ring2_distinct d
    JOIN {npi_scope_table} sc
      ON sc.snapshot_key = :shared_snapshot_key
     AND sc.npi = d.npi
    WHERE ({sc_provider_filter_sql})
      AND NOT ((SELECT npi_map FROM ring1_stats) ? d.npi::text)
), ring2_assured AS MATERIALIZED (
    SELECT c.npi
    FROM ring2_candidates c
    CROSS JOIN LATERAL (
        SELECT 1
        FROM {address_table} addr
        WHERE addr.zip5 = ANY(c.matched_zips)
          AND addr.npi = c.npi
          AND {fenced_address_filter_sql}
          AND {address_assurance_sql}
        LIMIT 1
    ) hit
    WHERE (SELECT hit_count < :probe_limit_plus_one FROM ring1_stats)
    LIMIT GREATEST(:probe_limit_plus_one - (SELECT hit_count FROM ring1_stats), 0)
), combined AS MATERIALIZED (
    SELECT npi FROM ring1_assured
    UNION ALL
    SELECT npi FROM ring2_assured
), combined_stats AS MATERIALIZED (
    SELECT COUNT(*)::bigint AS total_count FROM combined
)
SELECT
    selected.npi,
    (combined_stats.total_count <= :limit) AS _ptg_source_exhausted,
    (selected.npi IS NULL) AS _ptg_probe_empty
FROM combined_stats
LEFT JOIN LATERAL (
    SELECT npi
    FROM combined
    ORDER BY npi
    LIMIT :limit
) selected ON TRUE
ORDER BY selected.npi
"""
)


_MEMBERSHIP_ZCTA_FILTERED_DEFAULT_ASSURANCE_CTES_SQL = """combined AS MATERIALIZED (
    SELECT c.npi
    FROM scoped_candidates c
    CROSS JOIN LATERAL (
        SELECT 1
        FROM {address_table} addr
        WHERE addr.zip5 = ANY(c.matched_zips)
          AND addr.npi = c.npi
          AND {fenced_address_filter_sql}
          AND {address_assurance_sql}
        LIMIT 1
    ) hit
    LIMIT :probe_limit_plus_one
), """


_MEMBERSHIP_ZCTA_FILTERED_PROJECTED_ASSURANCE_CTES_SQL = """filtered_addrs AS MATERIALIZED (
    SELECT
        addr.npi,
        addr.address_key,
        addr.premise_key,
        addr.address_source_mask,
        addr.geo_assurance_version,
        addr.geo_evidence_source_id
    FROM scoped_candidates c
    JOIN {address_table} addr
      ON addr.zip5 = ANY(c.matched_zips)
     AND addr.npi = c.npi
    WHERE {fenced_address_filter_sql}
), nppes_assured AS MATERIALIZED (
    SELECT DISTINCT npi
    FROM filtered_addrs
    WHERE geo_assurance_version = {geo_assurance_version}
      AND geo_evidence_source_id = {geo_evidence_nppes}
    LIMIT :probe_limit_plus_one
), nppes_stats AS MATERIALIZED (
    SELECT
        COUNT(*)::bigint AS hit_count,
        COALESCE(jsonb_object_agg(npi::text, true), '{{}}'::jsonb) AS npi_map
    FROM nppes_assured
), fallback_candidates AS MATERIALIZED (
    SELECT DISTINCT
        addr.npi,
        addr.address_key,
        addr.premise_key,
        addr.address_source_mask,
        addr.geo_assurance_version,
        addr.geo_evidence_source_id
    FROM filtered_addrs addr
    WHERE (SELECT hit_count < :probe_limit_plus_one FROM nppes_stats)
      AND NOT (
          addr.geo_assurance_version = {geo_assurance_version}
          AND addr.geo_evidence_source_id = {geo_evidence_nppes}
      )
      AND NOT ((SELECT npi_map FROM nppes_stats) ? addr.npi::text)
), fallback_assured AS MATERIALIZED (
    SELECT DISTINCT addr.npi
    FROM fallback_candidates addr
    WHERE {fallback_assurance_sql}
    LIMIT GREATEST(:probe_limit_plus_one - (SELECT hit_count FROM nppes_stats), 0)
), combined AS MATERIALIZED (
    SELECT npi FROM nppes_assured
    UNION ALL
    SELECT npi FROM fallback_assured
), """


_MEMBERSHIP_ZCTA_FILTERED_NPI_SQL = (
    "WITH "
    + _ELIGIBLE_ZIPS_CTE_SQL
    + """, {eligible_zip_state_map_cte_sql}scoped_candidates AS MATERIALIZED (
    SELECT d.npi, d.matched_zips
    FROM (
        SELECT zin.npi, ARRAY_AGG(DISTINCT zin.zip5) AS matched_zips
        FROM (
            SELECT addr.npi, addr.zip5
            FROM eligible_zips ez
            JOIN {address_table} addr ON addr.zip5 = ez.zip5
            WHERE addr.npi IS NOT NULL
              AND addr.type IN ('primary', 'secondary', 'practice', 'site')
            OFFSET 0
        ) zin
        WHERE ({zin_provider_filter_sql})
        GROUP BY zin.npi
    ) d
    JOIN {npi_scope_table} sc
      ON sc.snapshot_key = :shared_snapshot_key
     AND sc.npi = d.npi
), {filtered_assurance_ctes_sql}combined_stats AS MATERIALIZED (
    SELECT COUNT(*)::bigint AS total_count FROM combined
)
SELECT
    selected.npi,
    (combined_stats.total_count <= :limit) AS _ptg_source_exhausted,
    (selected.npi IS NULL) AS _ptg_probe_empty
FROM combined_stats
LEFT JOIN LATERAL (
    SELECT npi
    FROM combined
    ORDER BY npi
    LIMIT :limit
) selected ON TRUE
ORDER BY selected.npi
"""
)


_MEMBERSHIP_LOCATION_SQL = """
WITH matched AS MATERIALIZED (
    SELECT
        addr.npi,
        {location_hash_sql} AS location_hash,
        addr.state_name AS state,
        addr.city_name AS city,
        LEFT(COALESCE(addr.postal_code, ''), 5) AS zip5,
        {distance_sql} AS distance_miles,
        addr.type,
        addr.checksum,
        {telephone_sql} AS telephone_number,
        {fax_sql} AS fax_number,
        addr.phone_number,
        addr.phone_extension,
        addr.fax_number_digits,
        addr.fax_extension,
        jsonb_build_object(
            'first_line', addr.first_line,
            'second_line', addr.second_line,
            'city', addr.city_name,
            'state', addr.state_name,
            'postal_code', addr.postal_code,
            'country_code', addr.country_code,
            'telephone_number', {telephone_sql},
            'fax_number', {fax_sql},
            'phone_number', addr.phone_number,
            'phone_extension', addr.phone_extension,
            'fax_number_digits', addr.fax_number_digits,
            'fax_extension', addr.fax_extension,
            'address_key', addr.address_key::text,
            {address_site_key_json_pair_sql}
            'location_key', {location_key_sql},
            'address_sources', {address_sources_sql},
            'source_record_ids', {source_record_ids_sql},
            'source_count', {source_count_sql},
            'multi_source_confirmed', {multi_source_sql},
            'source_mask', {source_mask_sql},
            'address_source_mask', {address_source_mask_sql},
            'location_confidence_id', {location_confidence_sql},
            'lat', addr.lat,
            'long', addr.long
        )::text AS address_payload,
        ROW_NUMBER() OVER (
            PARTITION BY addr.npi
            ORDER BY {postal_box_rank_sql},
                     {distance_sql} ASC NULLS LAST,
                     CASE addr.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 ELSE 2 END,
                     addr.checksum,
                     {location_tiebreak_sql}
        ) AS address_rank
    FROM {address_table} addr
    JOIN {npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
    WHERE {filter_sql}
      AND {address_assurance_sql}
)
SELECT *
FROM matched
WHERE address_rank = 1
ORDER BY distance_miles ASC NULLS LAST, npi
LIMIT :limit OFFSET :offset
"""


_MEMBERSHIP_UNIFIED_ASSURED_LOCATION_SQL = (
    _UNIFIED_ASSURED_LOCATION_CTES_SQL
    + """, ranked AS MATERIALIZED (
    SELECT
        classified.location_key,
        classified.npi,
        classified.distance_miles,
        classified.geo_evidence_level,
        ROW_NUMBER() OVER (
            PARTITION BY classified.npi
            ORDER BY classified.distance_miles ASC NULLS LAST,
                     CASE classified.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 ELSE 2 END,
                     classified.checksum,
                     classified.location_key
        ) AS address_rank
    FROM classified_locations AS classified
    WHERE classified.geo_evidence_level IS NOT NULL
), selected AS MATERIALIZED (
    SELECT *
    FROM ranked
    WHERE address_rank = 1
    ORDER BY distance_miles ASC NULLS LAST, npi
    LIMIT :limit OFFSET :offset
)
SELECT
    addr.npi,
    {location_hash_sql} AS location_hash,
    addr.state_name AS state,
    addr.city_name AS city,
    LEFT(COALESCE(addr.postal_code, ''), 5) AS zip5,
    selected.distance_miles,
    addr.type,
    addr.checksum,
    {telephone_sql} AS telephone_number,
    {fax_sql} AS fax_number,
    addr.phone_number,
    addr.phone_extension,
    addr.fax_number_digits,
    addr.fax_extension,
    selected.geo_evidence_level AS _geo_evidence_level,
    {selected_geo_evidence_source_id_sql} AS _geo_evidence_source_id,
    jsonb_build_object(
        'first_line', addr.first_line,
        'second_line', addr.second_line,
        'city', addr.city_name,
        'state', addr.state_name,
        'postal_code', addr.postal_code,
        'country_code', addr.country_code,
        'telephone_number', {telephone_sql},
        'fax_number', {fax_sql},
        'phone_number', addr.phone_number,
        'phone_extension', addr.phone_extension,
        'fax_number_digits', addr.fax_number_digits,
        'fax_extension', addr.fax_extension,
        'address_key', addr.address_key::text,
        {address_site_key_json_pair_sql}
        'location_key', {location_key_sql},
        'address_sources', {address_sources_sql},
        'source_record_ids', {source_record_ids_sql},
        'source_count', {source_count_sql},
        'multi_source_confirmed', {multi_source_sql},
        'source_mask', {source_mask_sql},
        'address_source_mask', {address_source_mask_sql},
        'location_confidence_id', {location_confidence_sql},
        'lat', addr.lat,
        'long', addr.long
    )::text AS address_payload,
    selected.address_rank
FROM selected
JOIN {address_table} addr ON addr.location_key = selected.location_key
ORDER BY selected.distance_miles ASC NULLS LAST, addr.npi
"""
)


_MEMBERSHIP_KNN_SPARSE_SCOPE_LIMIT = 4096


_MEMBERSHIP_EXACT_NPI_SCOPE_LIMIT = 16384


_MEMBERSHIP_LOCATION_KNN_SQL = """
WITH scope_probe AS MATERIALIZED (
    SELECT COUNT(*)::bigint AS npi_count
    FROM (
        SELECT 1
        FROM {npi_scope_table}
        WHERE snapshot_key = :shared_snapshot_key
        LIMIT {scope_probe_limit}
    ) scoped_npis
), sparse_geocoded_candidates AS MATERIALIZED (
    SELECT
        addr.location_key,
        {distance_sql} AS candidate_distance_miles
    FROM {address_table} addr
    JOIN {npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
    WHERE (SELECT npi_count < {scope_probe_limit} FROM scope_probe)
      AND npi_scope.snapshot_key = :shared_snapshot_key
      AND addr.npi IS NOT NULL
      AND CASE
              WHEN (SELECT npi_count < {scope_probe_limit} FROM scope_probe)
              THEN ({knn_prefilter_sql})
              ELSE FALSE
          END
      AND addr.type IN ('primary', 'secondary', 'practice', 'site')
      AND COALESCE(addr.address_precision, '') <> 'city_zip'
      AND addr.lat IS NOT NULL
      AND addr.long IS NOT NULL
      -- A scalar fence keeps sparse scopes on their NPI-first plan.
      AND (SELECT {raw_geo_radius_sql} OFFSET 0)
    ORDER BY {knn_order_sql},
             addr.npi,
             CASE addr.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 ELSE 2 END,
             addr.checksum,
             addr.location_key
    LIMIT :raw_probe_limit
), broad_geocoded_candidates AS MATERIALIZED (
    SELECT
        addr.location_key,
        {distance_sql} AS candidate_distance_miles
    FROM {address_table} addr
    JOIN {npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
    WHERE (SELECT npi_count >= {scope_probe_limit} FROM scope_probe)
      AND npi_scope.snapshot_key = :shared_snapshot_key
      AND addr.npi IS NOT NULL
      AND CASE
              WHEN (SELECT npi_count >= {scope_probe_limit} FROM scope_probe)
              THEN ({knn_prefilter_sql})
              ELSE FALSE
          END
      AND addr.type IN ('primary', 'secondary', 'practice', 'site')
      AND COALESCE(addr.address_precision, '') <> 'city_zip'
      AND addr.lat IS NOT NULL
      AND addr.long IS NOT NULL
      -- Keep the radius planner-visible so underfilled broad scans can stop.
      AND {raw_geo_radius_sql}
    ORDER BY {knn_order_sql},
             addr.npi,
             CASE addr.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 ELSE 2 END,
             addr.checksum,
             addr.location_key
    LIMIT :raw_probe_limit
), geocoded_candidates AS MATERIALIZED (
    SELECT * FROM sparse_geocoded_candidates
    UNION ALL
    SELECT * FROM broad_geocoded_candidates
), geocoded_probe_stats AS MATERIALIZED (
    SELECT COUNT(*)::bigint AS raw_probe_count
    FROM geocoded_candidates
), exact_zip_candidates AS MATERIALIZED (
    SELECT
        exact_zip.location_key,
        NULL::double precision AS candidate_distance_miles
    FROM geocoded_probe_stats
    CROSS JOIN LATERAL (
        SELECT addr.location_key
        FROM {address_table} addr
        JOIN {npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
        WHERE geocoded_probe_stats.raw_probe_count < :raw_probe_limit
          AND npi_scope.snapshot_key = :shared_snapshot_key
          AND addr.npi IS NOT NULL
          AND CASE
                  WHEN geocoded_probe_stats.raw_probe_count < :raw_probe_limit
                  THEN ({knn_prefilter_sql})
                  ELSE FALSE
              END
          AND addr.type IN ('primary', 'secondary', 'practice', 'site')
          AND {exact_zip_candidate_filter_sql}
        ORDER BY addr.npi,
                 CASE addr.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 ELSE 2 END,
                 addr.checksum,
                 addr.location_key
        LIMIT GREATEST(
            :raw_probe_limit - geocoded_probe_stats.raw_probe_count,
            0
        )
    ) exact_zip
), exact_zip_probe_stats AS MATERIALIZED (
    SELECT COUNT(*)::bigint AS raw_probe_count
    FROM exact_zip_candidates
), candidate_keys AS MATERIALIZED (
    SELECT * FROM geocoded_candidates
    UNION ALL
    SELECT * FROM exact_zip_candidates
), nearest_addresses AS MATERIALIZED (
    SELECT
        addr.npi,
        addr.state_name,
        addr.city_name,
        addr.postal_code,
        addr.lat,
        addr.long,
        addr.type,
        addr.checksum,
        addr.telephone_number,
        addr.fax_number,
        addr.phone_number,
        addr.phone_extension,
        addr.fax_number_digits,
        addr.fax_extension,
        addr.first_line,
        addr.second_line,
        addr.country_code,
        addr.address_key,
        addr.premise_key,
        {location_key_sql} AS location_key,
        {address_sources_sql} AS address_sources,
        {source_record_ids_sql} AS source_record_ids,
        {source_count_sql} AS source_count,
        {multi_source_sql} AS multi_source_confirmed,
        {source_mask_sql} AS source_mask,
        {address_source_mask_sql} AS address_source_mask,
        {location_confidence_sql} AS location_confidence_id,
        {geo_evidence_level_sql} AS geo_evidence_level,
        candidate.candidate_distance_miles
    FROM candidate_keys candidate
    CROSS JOIN LATERAL (
        SELECT candidate_address.*
        FROM {address_table} candidate_address
        WHERE candidate_address.location_key = candidate.location_key
        -- Fence the bounded candidates onto the location-key PK lookup.
        OFFSET 0
    ) addr
    JOIN {npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
    WHERE {filter_sql}
), probe_stats AS MATERIALIZED (
    SELECT
        geocoded.raw_probe_count AS geocoded_probe_count,
        exact_zip.raw_probe_count AS exact_zip_probe_count
    FROM geocoded_probe_stats geocoded
    CROSS JOIN exact_zip_probe_stats exact_zip
), matched AS MATERIALIZED (
    SELECT
        addr.npi,
        {location_hash_sql} AS location_hash,
        addr.state_name AS state,
        addr.city_name AS city,
        LEFT(COALESCE(addr.postal_code, ''), 5) AS zip5,
        addr.candidate_distance_miles AS distance_miles,
        addr.type,
        addr.checksum,
        {telephone_sql} AS telephone_number,
        {fax_sql} AS fax_number,
        addr.phone_number,
        addr.phone_extension,
        addr.fax_number_digits,
        addr.fax_extension,
        addr.geo_evidence_level AS _geo_evidence_level,
        {knn_geo_evidence_source_id_sql} AS _geo_evidence_source_id,
        jsonb_build_object(
            'first_line', addr.first_line,
            'second_line', addr.second_line,
            'city', addr.city_name,
            'state', addr.state_name,
            'postal_code', addr.postal_code,
            'country_code', addr.country_code,
            'telephone_number', {telephone_sql},
            'fax_number', {fax_sql},
            'phone_number', addr.phone_number,
            'phone_extension', addr.phone_extension,
            'fax_number_digits', addr.fax_number_digits,
            'fax_extension', addr.fax_extension,
            'address_key', addr.address_key::text,
            {address_site_key_json_pair_sql}
            'location_key', addr.location_key,
            'address_sources', addr.address_sources,
            'source_record_ids', addr.source_record_ids,
            'source_count', addr.source_count,
            'multi_source_confirmed', addr.multi_source_confirmed,
            'source_mask', addr.source_mask,
            'address_source_mask', addr.address_source_mask,
            'location_confidence_id', addr.location_confidence_id,
            'lat', addr.lat,
            'long', addr.long
        )::text AS address_payload,
        ROW_NUMBER() OVER (
            PARTITION BY addr.npi
            ORDER BY addr.candidate_distance_miles ASC NULLS LAST,
                     CASE addr.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 ELSE 2 END,
                     addr.checksum,
                     addr.location_key
        ) AS address_rank
    FROM nearest_addresses addr
    WHERE addr.geo_evidence_level IS NOT NULL
)
SELECT selected.*,
       (
           probe_stats.geocoded_probe_count + probe_stats.exact_zip_probe_count < :raw_probe_limit
           AND NOT EXISTS (SELECT 1 FROM matched WHERE address_rank = 1 OFFSET :limit)
       ) AS _ptg_source_exhausted,
       (selected.npi IS NULL) AS _ptg_probe_empty
FROM probe_stats
LEFT JOIN LATERAL (
    SELECT matched.*
    FROM matched
    WHERE address_rank = 1
    ORDER BY distance_miles ASC NULLS LAST, npi
    LIMIT :limit
) selected ON TRUE
ORDER BY selected.distance_miles ASC NULLS LAST, selected.npi
"""


def _membership_geo_sql(
    args: Mapping[str, Any],
    *,
    uses_unified_addresses: bool,
    parameter_map: dict[str, Any],
) -> tuple[str, list[str]] | None:
    """Build distance projection and indexable geo predicates."""
    has_geo_filter = args.get("lat") not in (None, "", "null") or args.get("long") not in (None, "", "null")
    if not has_geo_filter:
        if args.get("radius_miles") not in (None, "", "null"):
            return None
        return "NULL::double precision", []
    raw_lat = args.get("lat")
    raw_long = args.get("long")
    if raw_lat is None or raw_long is None:
        return None
    try:
        geo_lat = float(raw_lat)
        geo_long = float(raw_long)
        requested_radius = _request_value_or_none(args.get("radius_miles"))
        geo_radius = max(
            float(25.0 if requested_radius is None else requested_radius),
            0.0,
        )
    except TypeError, ValueError:
        return None
    parameter_map.update(
        geo_lat=geo_lat,
        geo_long=geo_long,
        geo_radius_miles=geo_radius,
        **geo_envelope_bounds(geo_lat, geo_long, geo_radius),
    )
    distance_sql = _ptg2_geo_distance_miles_sql("addr.lat::float8", "addr.long::float8")
    if uses_unified_addresses:
        return distance_sql, [
            "addr.lat IS NOT NULL",
            "addr.long IS NOT NULL",
            "COALESCE(addr.address_precision, '') <> 'city_zip'",
            _ptg2_geo_dwithin_sql("addr.lat", "addr.long"),
        ]
    return distance_sql, [
        "addr.lat::float8 BETWEEN :geo_min_lat AND :geo_max_lat",
        "addr.long::float8 BETWEEN :geo_min_long AND :geo_max_long",
        f"{distance_sql} <= CAST(:geo_radius_miles AS double precision)",
    ]


def _membership_inferred_taxonomy_filters(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
) -> list[str]:
    """Build the exact inferred-taxonomy predicates shared by geo paths."""

    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    filter_clauses: list[str] = []
    inferred_taxonomy_sql = _inferred_provider_taxonomy_code_sql(
        dict(args),
        nt_alias="membership_location_nt",
        schema=schema,
        params=parameter_map,
        param_prefix="membership_location_inferred_taxonomy",
    )
    if inferred_taxonomy_sql:
        filter_clauses.append(
            f"addr.npi IN (SELECT membership_location_nt.npi FROM {schema}.npi_taxonomy "
            f"membership_location_nt WHERE {inferred_taxonomy_sql})"
        )
        filter_clauses.append(_ptg2_individual_npi_exists_sql("addr.npi"))
    return filter_clauses


def _membership_taxonomy_index_sql(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
) -> str | None:
    """Build the coarse unified-address taxonomy admission predicate."""

    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    specialty_filter = serving_override("resolve_provider_specialty_filter", resolve_provider_specialty_filter)(args)
    taxonomy_codes = list(specialty_filter.taxonomy_codes)
    inferred_rule = serving_override("_inferred_provider_taxonomy_rule", _inferred_provider_taxonomy_rule)(dict(args))
    if inferred_rule is not None:
        taxonomy_codes.extend(inferred_rule.taxonomy_codes)
    normalized_codes = tuple(dict.fromkeys(str(code or "").strip().upper() for code in taxonomy_codes))
    normalized_codes = tuple(code for code in normalized_codes if code)
    if not normalized_codes:
        return None
    parameter_map["membership_index_taxonomy_codes"] = list(normalized_codes)
    return (
        "addr.taxonomy_array && ARRAY("
        f"SELECT nucc.int_code::integer FROM {schema}.nucc_taxonomy nucc "
        "WHERE nucc.code = ANY(CAST(:membership_index_taxonomy_codes AS varchar[])) "
        "AND nucc.int_code IS NOT NULL)"
    )


def _membership_knn_order_sql(
    args: dict[str, Any],
    *,
    candidate_npis: tuple[int, ...] | None,
    uses_unified_addresses: bool,
    offset: int,
) -> str | None:
    """Select indexed coordinate ordering for an unscoped first-page probe."""
    if not uses_unified_addresses or candidate_npis is not None or offset != 0:
        return None
    has_coordinate_pair = all(args.get(field) not in (None, "", "null") for field in ("lat", "long"))
    has_conflicting_locator = any(args.get(field) not in (None, "", "null") for field in ("state", "city", "npi"))
    if not has_coordinate_pair or has_conflicting_locator:
        return None
    return _ptg2_geo_knn_meters_sql("addr.lat", "addr.long")


def _ptg2_npi_scope_table(
    serving_tables: PTG2ServingTables,
    *,
    schema_name: str = PTG2_SCHEMA,
) -> str:
    """Choose the generation-local NPI dictionary without duplicating V4 rows."""

    table_name = "ptg2_v4_npi_scope" if bool(getattr(serving_tables, "uses_v4_graph", False)) else "ptg2_v3_npi_scope"
    binding = getattr(serving_tables, "physical_binding", None)
    return binding.relation(table_name) if binding else f"{schema_name}.{table_name}"


def _uses_npi_search_taxonomy_projection() -> bool:
    """Return whether startup attested the sealed taxonomy projection."""

    return str(os.getenv("HLTHPRT_NPI_SEARCH_TAXONOMY_PROJECTION_ENABLED") or "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def _membership_address_assurance_sql(args: Mapping[str, Any], uses_unified_addresses: bool) -> str:
    """Apply evidence assurance outside every location-predicate branch."""

    if not uses_unified_addresses or not _has_location_filter(dict(args), include_npi=False):
        return "TRUE"
    return serving_override("_ptg2_geo_assured_address_sql", _ptg2_geo_assured_address_sql)("addr")


async def _membership_address_table_for_request(
    session: Any,
    request_arg_map: Mapping[str, Any],
) -> str | None:
    """Select an address table and require spatial reference capability."""

    has_geo_filter = request_arg_map.get("lat") not in (
        None,
        "",
        "null",
    ) or request_arg_map.get("long") not in (None, "", "null")
    has_zip_filter = bool(_normalize_zip5(request_arg_map.get("zip5") or request_arg_map.get("zip")))
    has_spatial_filter = has_geo_filter or has_zip_filter
    has_address_filter = any(
        request_arg_map.get(parameter_name) not in (None, "", "null")
        for parameter_name in ("state", "city", "zip5", "zip", "lat", "long")
    )
    minimum_sources = parse_min_address_sources(request_arg_map)
    has_address_filter = has_address_filter or minimum_sources > 0
    required_columns = _PTG2_UNIFIED_ADDRESS_COLUMNS if has_address_filter else _PTG2_LEGACY_ADDRESS_COLUMNS
    if minimum_sources:
        required_columns = {*required_columns, "source_count"}
    address_table = await serving_override("_ptg2_address_serving_table", _ptg2_address_serving_table)(
        session,
        required_columns,
        require_legacy_available=True,
    )
    if not address_table or not has_address_filter:
        return address_table
    if not _is_unified_address_table(address_table):
        raise PTG2ManifestArtifactError("PTG2 location filtering requires unified source-backed addresses")
    if not has_spatial_filter:
        return address_table
    if not await serving_override(
        "is_provider_address_geo_capability_available",
        is_provider_address_geo_capability_available,
    )(
        session,
        schema_name=serving_override("PTG2_SCHEMA", PTG2_SCHEMA),
    ):
        raise PTG2ManifestArtifactError("PTG2 spatial filtering requires canonical ZIP geometry")
    return address_table


def _membership_location_parameters(*, uses_unified_addresses: bool, limit: int, offset: int) -> dict[str, Any]:
    """Build the bounded location-query parameters."""

    return {
        "limit": max(int(limit), 1),
        "offset": max(int(offset), 0),
        "address_types": ["practice", "primary", "secondary", "site"]
        if uses_unified_addresses
        else ["primary", "secondary"],
    }


async def _enable_serial_knn_planning(session) -> tuple[str, str, str]:
    """Apply request-local KNN planner settings and return their prior values."""
    settings_result = await session.execute(
        text(
            """
            WITH previous_settings AS MATERIALIZED (
                SELECT current_setting('plan_cache_mode') AS plan_cache_mode,
                       current_setting('max_parallel_workers_per_gather') AS parallel_workers,
                       current_setting('jit') AS jit
            )
            SELECT previous_settings.plan_cache_mode,
                   previous_settings.parallel_workers,
                   previous_settings.jit,
                   set_config('plan_cache_mode', 'force_custom_plan', true),
                   set_config('max_parallel_workers_per_gather', '0', true),
                   set_config('jit', 'off', true)
              FROM previous_settings
            """
        )
    )
    settings_row = _row_mapping(settings_result.first())
    return (
        str(settings_row["plan_cache_mode"]),
        str(settings_row["parallel_workers"]),
        str(settings_row["jit"]),
    )


async def _restore_knn_planning(session, prior_settings: tuple[str, str, str]) -> None:
    """Restore planner settings after the bounded KNN statement finishes."""
    await session.execute(
        text(
            """
            SELECT set_config('plan_cache_mode', :plan_cache_mode, true),
                   set_config('max_parallel_workers_per_gather', :parallel_workers, true),
                   set_config('jit', :jit, true)
            """
        ),
        {
            "plan_cache_mode": prior_settings[0],
            "parallel_workers": prior_settings[1],
            "jit": prior_settings[2],
        },
    )

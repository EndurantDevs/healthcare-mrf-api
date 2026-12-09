# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared complete-address assurance SQL before optional provider ranking."""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

from api.ptg2_geo_policy import _reference_relation

_UNIFIED_ZIP5_SQL = "addr.zip5"
_MISSING_POINT_SQL = "(addr.lat IS NULL AND addr.long IS NULL)"
_SPARSE_CANDIDATE_NPI_LIMIT = 4096
_ZCTA_ZIP5_MAX_RADIUS_MILES = 50.0
_ASSURED_TAIL_MARKER = "\n), selected AS MATERIALIZED ("


def resolve_zcta_relation_sql(
    schema_name: str,
    *,
    uses_unified: bool,
    parameter_map: Mapping[str, Any],
) -> str | None:
    """Resolve the snapshot-pinned ZCTA relation while geo reference bindings are active."""
    if not uses_unified or "geo_min_lat" not in parameter_map:
        return None
    return _reference_relation(schema_name, "zcta5")


_ASSURED_JSONB_REWRITES = (
    (
        "), nppes_assured AS MATERIALIZED (\n    SELECT requested.npi, requested.address_key",
        "), nppes_assured AS MATERIALIZED (\n    SELECT COALESCE(\n"
        "        jsonb_object_agg(requested.npi::text || ':' || requested.address_key::text, true),\n"
        "        '{}'::jsonb\n    ) AS keys",
    ),
    (
        "    FROM located\n    LEFT JOIN nppes_assured nppes\n"
        "      ON nppes.npi = located.npi\n     AND nppes.address_key = located.address_key\n    WHERE",
        "    FROM located\n    CROSS JOIN nppes_assured nppes_map\n    WHERE",
    ),
    (
        "), mrf_assured AS MATERIALIZED (\n    SELECT requested.npi, requested.address_key",
        "), mrf_assured AS MATERIALIZED (\n    SELECT COALESCE(\n"
        "        jsonb_object_agg(requested.npi::text || ':' || requested.address_key::text, true),\n"
        "        '{}'::jsonb\n    ) AS keys",
    ),
    (
        "    FROM located\n    LEFT JOIN nppes_assured nppes\n"
        "      ON nppes.npi = located.npi\n     AND nppes.address_key = located.address_key\n"
        "    LEFT JOIN mrf_assured mrf\n      ON mrf.npi = located.npi\n"
        "     AND mrf.address_key = located.address_key\n    WHERE",
        "    FROM located\n    CROSS JOIN nppes_assured nppes_map\n    CROSS JOIN mrf_assured mrf_map\n    WHERE",
    ),
    (
        "OR nppes.npi IS NULL",
        "OR NOT (nppes_map.keys ? (located.npi::text || ':' || located.address_key::text))",
    ),
    (
        "AND mrf.npi IS NULL",
        "AND NOT (mrf_map.keys ? (located.npi::text || ':' || located.address_key::text))",
    ),
    (
        "), cms_assured AS MATERIALIZED (\n    SELECT requested.npi, requested.address_key, requested.premise_key",
        "), cms_assured AS MATERIALIZED (\n    SELECT COALESCE(\n"
        "        jsonb_object_agg(\n"
        "            jsonb_build_array(requested.npi, requested.address_key, requested.premise_key)::text,\n"
        "            true\n        ),\n        '{}'::jsonb\n    ) AS keys",
    ),
    (
        "    FROM located\n"
        "    LEFT JOIN nppes_assured nppes\n"
        "      ON nppes.npi = located.npi\n"
        "     AND nppes.address_key = located.address_key\n"
        "    LEFT JOIN mrf_assured mrf\n"
        "      ON mrf.npi = located.npi\n"
        "     AND mrf.address_key = located.address_key\n"
        "    LEFT JOIN cms_assured cms\n"
        "      ON cms.npi = located.npi\n"
        "     AND cms.address_key = located.address_key\n"
        "     AND cms.premise_key = located.premise_key",
        "    FROM located\n"
        "    CROSS JOIN nppes_assured nppes_map\n"
        "    CROSS JOIN mrf_assured mrf_map\n"
        "    CROSS JOIN cms_assured cms_map\n"
        "    LEFT JOIN LATERAL (\n"
        "        SELECT located.npi AS npi\n"
        "        WHERE located.npi IS NOT NULL\n"
        "          AND located.address_key IS NOT NULL\n"
        "          AND nppes_map.keys ? (located.npi::text || ':' || located.address_key::text)\n"
        "    ) nppes ON TRUE\n"
        "    LEFT JOIN LATERAL (\n"
        "        SELECT located.npi AS npi\n"
        "        WHERE located.npi IS NOT NULL\n"
        "          AND located.address_key IS NOT NULL\n"
        "          AND mrf_map.keys ? (located.npi::text || ':' || located.address_key::text)\n"
        "    ) mrf ON TRUE\n"
        "    LEFT JOIN LATERAL (\n"
        "        SELECT located.npi AS npi\n"
        "        WHERE located.npi IS NOT NULL\n"
        "          AND located.address_key IS NOT NULL\n"
        "          AND located.premise_key IS NOT NULL\n"
        "          AND cms_map.keys ? jsonb_build_array(located.npi, located.address_key, located.premise_key)::text\n"
        "    ) cms ON TRUE",
    ),
)


def _rewrite_unpaged_assurance_to_jsonb_maps(prefix_sql: str) -> str:
    """Replace 1-row-estimated assurance LEFT JOINs with jsonb keyset lookups on unpaged scans."""
    rewritten = prefix_sql
    for target_fragment, replacement_fragment in _ASSURED_JSONB_REWRITES:
        if target_fragment not in rewritten:
            return prefix_sql
        rewritten = rewritten.replace(target_fragment, replacement_fragment)
    return rewritten


def trim_unpaged_assured_location_sql(
    unpaged_sql: str,
    *,
    uses_unified: bool,
    location_hash_sql: str,
) -> str:
    """Project unpaged assured (npi, distance_miles, location_hash) without JSON hydration."""
    if not uses_unified or _ASSURED_TAIL_MARKER not in unpaged_sql:
        return unpaged_sql
    prefix_sql, _ = unpaged_sql.split(_ASSURED_TAIL_MARKER, 1)
    prefix_sql = _rewrite_unpaged_assurance_to_jsonb_maps(prefix_sql)
    return (
        f"{prefix_sql}\n)\n"
        "SELECT\n"
        "    ranked.npi,\n"
        "    ranked.distance_miles,\n"
        f"    {location_hash_sql} AS location_hash\n"
        "FROM ranked\n"
        "WHERE ranked.address_rank = 1\n"
    )


UNIFIED_ASSURED_LOCATION_CTES_SQL = """
WITH located AS MATERIALIZED (
    {located_scan_sql}
), nppes_requested AS MATERIALIZED (
    SELECT DISTINCT located.npi, located.address_key
    FROM located
    WHERE {legacy_geo_evidence_required_sql}
      AND (located.address_source_mask & 1) <> 0
      AND located.address_key IS NOT NULL
), nppes_assured AS MATERIALIZED (
    SELECT requested.npi, requested.address_key
    FROM nppes_requested requested
    CROSS JOIN LATERAL (
        SELECT 1
        FROM {ptg2_schema}.npi_address nppes
        WHERE nppes.npi = requested.npi
          AND nppes.address_key = requested.address_key
          AND nppes.date_added IS NOT NULL
        LIMIT 1
    ) complete_nppes
), mrf_requested AS MATERIALIZED (
    SELECT DISTINCT located.npi, located.address_key
    FROM located
    LEFT JOIN nppes_assured nppes
      ON nppes.npi = located.npi
     AND nppes.address_key = located.address_key
    WHERE {legacy_geo_evidence_required_sql}
      AND located.address_key IS NOT NULL
      AND (
          (located.address_source_mask & 1) = 0
          OR nppes.npi IS NULL
      )
), mrf_assured AS MATERIALIZED (
    SELECT requested.npi, requested.address_key
    FROM mrf_requested requested
    CROSS JOIN LATERAL (
        SELECT 1
        FROM {ptg2_schema}.mrf_address mrf
        WHERE mrf.npi = requested.npi
          AND mrf.address_key = requested.address_key
          AND {mrf_issuer_assurance_sql}
          AND {mrf_lineage_complete_sql}
        LIMIT 1
    ) assured
), cms_requested AS MATERIALIZED (
    SELECT DISTINCT located.npi, located.address_key, located.premise_key
    FROM located
    LEFT JOIN nppes_assured nppes
      ON nppes.npi = located.npi
     AND nppes.address_key = located.address_key
    LEFT JOIN mrf_assured mrf
      ON mrf.npi = located.npi
     AND mrf.address_key = located.address_key
    WHERE {legacy_geo_evidence_required_sql}
      AND (located.address_source_mask & 4) <> 0
      AND located.address_key IS NOT NULL
      AND located.premise_key IS NOT NULL
      AND (
          (located.address_source_mask & 1) = 0
          OR nppes.npi IS NULL
      )
      AND mrf.npi IS NULL
), cms_assured AS MATERIALIZED (
    SELECT requested.npi, requested.address_key, requested.premise_key
    FROM cms_requested requested
    CROSS JOIN LATERAL (
        SELECT 1
        FROM {ptg2_schema}.entity_address_unified candidate
        JOIN {ptg2_schema}.npi_address anchor_source
          ON anchor_source.npi = candidate.npi
         AND anchor_source.address_key = candidate.address_key
         AND anchor_source.date_added IS NOT NULL
        WHERE candidate.npi = requested.npi
          AND candidate.premise_key = requested.premise_key
          AND (candidate.address_source_mask & 1) <> 0
          AND candidate.type IN ('primary', 'secondary', 'practice', 'site')
          AND EXISTS (
              SELECT 1
              FROM {ptg2_schema}.doctor_clinician_address doctor
              WHERE doctor.npi = requested.npi
                AND doctor.address_key = requested.address_key
                AND doctor.updated_at IS NOT NULL
          )
        LIMIT 1
    ) nppes
), classified_locations AS MATERIALIZED (
    SELECT
        located.*,
        {assured_geo_evidence_level_sql} AS geo_evidence_level
    FROM located
    LEFT JOIN nppes_assured nppes
      ON nppes.npi = located.npi
     AND nppes.address_key = located.address_key
    LEFT JOIN mrf_assured mrf
      ON mrf.npi = located.npi
     AND mrf.address_key = located.address_key
    LEFT JOIN cms_assured cms
      ON cms.npi = located.npi
     AND cms.address_key = located.address_key
     AND cms.premise_key = located.premise_key
)"""


def geo_envelope_bounds(geo_lat: float, geo_long: float, geo_radius: float) -> dict[str, float]:
    """Return a strict outer WGS84 degree envelope for one statute-mile radius."""
    lat_delta = geo_radius / 68.0 + 0.01
    min_lat = max(geo_lat - lat_delta, -90.0)
    max_lat = min(geo_lat + lat_delta, 90.0)
    max_abs_lat = max(abs(min_lat), abs(max_lat))
    if max_abs_lat >= 89.0:
        min_long, max_long = -180.0, 180.0
    else:
        lon_miles_per_deg = max(68.0 * math.cos(math.radians(max_abs_lat)), 0.01)
        lon_delta = geo_radius / lon_miles_per_deg + 0.01
        if geo_long - lon_delta < -180.0 or geo_long + lon_delta > 180.0:
            min_long, max_long = -180.0, 180.0
        else:
            min_long = geo_long - lon_delta
            max_long = geo_long + lon_delta
    return {
        "geo_min_lat": min_lat,
        "geo_max_lat": max_lat,
        "geo_min_long": min_long,
        "geo_max_long": max_long,
    }


def _split_combined_zip_radius_filter(
    filter_sql: str,
    parameter_map: Mapping[str, Any],
) -> tuple[str, str | None]:
    """Separate disjoint missing-point exact-ZIP and geocoded radius arms."""
    if "zip5" not in parameter_map or "geo_lat" not in parameter_map:
        return filter_sql, None
    exact_without_point = f"({_UNIFIED_ZIP5_SQL} = :zip5 AND {_MISSING_POINT_SQL})"
    or_prefix = f"({exact_without_point} OR "
    start_offset = filter_sql.find(or_prefix)
    if start_offset < 0:
        return filter_sql, None
    paren_depth = 0
    end_offset = -1
    for char_offset in range(start_offset, len(filter_sql)):
        character = filter_sql[char_offset]
        if character == "(":
            paren_depth += 1
        elif character == ")":
            paren_depth -= 1
            if paren_depth == 0:
                end_offset = char_offset
                break
    if end_offset < 0:
        return filter_sql, None
    combined_expr = filter_sql[start_offset : end_offset + 1]
    radius_branch = filter_sql[start_offset + len(or_prefix) : end_offset]
    geocoded_sql = filter_sql.replace(combined_expr, radius_branch, 1)
    missing_point_sql = filter_sql.replace(combined_expr, exact_without_point, 1)
    return geocoded_sql, missing_point_sql


def _fence_geo_dwithin_sql(filter_sql: str, dwithin_sql: str | None) -> str:
    """Keep selective NPI/ZIP/address-key scans off the broad GiST BitmapAnd."""
    if not dwithin_sql or dwithin_sql not in filter_sql:
        return filter_sql
    return filter_sql.replace(dwithin_sql, f"(SELECT {dwithin_sql} OFFSET 0)", 1)


def _located_projection_columns_sql(distance_sql: str) -> str:
    """Render the shared projection list for located unified address scans."""
    return (
        "addr.location_key, addr.npi, addr.address_key, addr.premise_key, "
        "addr.address_source_mask, addr.geo_evidence_source_id, addr.geo_assurance_version, "
        f"{distance_sql} AS distance_miles, addr.type, addr.checksum"
    )


def _located_select_sql(
    address_table: str,
    npi_scope_table: str,
    distance_sql: str,
    where_sql: str,
) -> str:
    """Render one located-address projection branch."""
    projection_sql = _located_projection_columns_sql(distance_sql)
    return f"""
        SELECT {projection_sql}
        FROM {address_table} addr
        JOIN {npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
        WHERE {where_sql}"""


def _zcta_eligible_zips_cte_sql(zcta_relation: str, *, include_exact_zip: bool) -> str:
    """Render the ZCTA envelope + bound exact-ZIP union CTE."""
    exact_zip_union_sql = (
        "\n            UNION\n            SELECT CAST(:zip5 AS varchar) AS zip5" if include_exact_zip else ""
    )
    return f"""SELECT DISTINCT z.zcta5ce::varchar AS zip5
            FROM {zcta_relation} z
            WHERE z.the_geom && public.ST_MakeEnvelope(
                CAST(:geo_min_long AS double precision),
                CAST(:geo_min_lat AS double precision),
                CAST(:geo_max_long AS double precision),
                CAST(:geo_max_lat AS double precision),
                4269
            ){exact_zip_union_sql}"""


def _zcta_zip5_indexed_scan_sql(
    query_context: Any,
    fenced_where_sql: str,
    *,
    has_missing_point_arm: bool,
) -> str:
    """Drive bounded radius lookups via ZCTA envelope + plain (zip5, npi) Index-Only Scan."""
    eligible_zips_sql = _zcta_eligible_zips_cte_sql(
        query_context.zcta_relation_sql,
        include_exact_zip="zip5" in query_context.parameter_map,
    )
    distance_expr_sql = (
        f"CASE WHEN {_MISSING_POINT_SQL} THEN NULL::double precision ELSE {query_context.distance_sql} END"
        if has_missing_point_arm
        else query_context.distance_sql
    )
    provider_filter_sql = getattr(query_context, "provider_filter_sql", None) or "TRUE"
    projection_sql = _located_projection_columns_sql(distance_expr_sql)
    return f"""
        WITH eligible_npis AS MATERIALIZED (
            SELECT DISTINCT addr.npi
            FROM {query_context.npi_scope_table} addr
            WHERE addr.snapshot_key = :shared_snapshot_key
              AND ({provider_filter_sql})
        ), eligible_zips AS MATERIALIZED (
            {eligible_zips_sql}
        ), zip_npi_hits AS MATERIALIZED (
            SELECT DISTINCT zin.zip5, zin.npi
            FROM (
                SELECT ez.zip5, addr.npi
                FROM eligible_zips ez
                JOIN {query_context.address_table} addr ON addr.zip5 = ez.zip5
                WHERE addr.type IN ('practice', 'site', 'primary', 'secondary') AND addr.npi IS NOT NULL
                OFFSET 0
            ) zin
            JOIN eligible_npis en ON en.npi = zin.npi
        ), null_zip_npi_hits AS MATERIALIZED (
            SELECT DISTINCT addr.npi
            FROM {query_context.address_table} addr
            JOIN eligible_npis en ON en.npi = addr.npi
            WHERE addr.zip5 IS NULL
              AND addr.type IN ('practice', 'site', 'primary', 'secondary')
              AND addr.npi IS NOT NULL
        )
        SELECT {projection_sql}
        FROM zip_npi_hits hit
        JOIN {query_context.address_table} addr ON addr.zip5 = hit.zip5 AND addr.npi = hit.npi
        JOIN {query_context.npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
        WHERE {fenced_where_sql}
        UNION ALL
        SELECT {projection_sql}
        FROM null_zip_npi_hits null_hit
        JOIN {query_context.address_table} addr ON addr.zip5 IS NULL AND addr.npi = null_hit.npi
        JOIN {query_context.npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
        WHERE {fenced_where_sql}"""


def _bbox_stale_keys_ctes_sql(query_context: Any, fast_branch_sql: str) -> str:
    """Render count-verified geo_bbox CTEs for wide-radius stale taxonomy fallback."""
    return f"""
        WITH fast_located AS MATERIALIZED (
            {fast_branch_sql}
        ), fast_counts AS MATERIALIZED (
            SELECT fl.address_key, fl.npi, COUNT(*)::integer AS fast_row_count
            FROM fast_located fl
            GROUP BY fl.address_key, fl.npi
        ), bbox_counts AS MATERIALIZED (
            SELECT addr.address_key, addr.npi, COUNT(*)::integer AS bbox_row_count
            FROM {query_context.address_table} addr
            JOIN {query_context.npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
            WHERE npi_scope.snapshot_key = :shared_snapshot_key
              AND addr.npi IS NOT NULL
              AND addr.address_key IS NOT NULL
              AND addr.type IN ('primary', 'secondary', 'practice', 'site')
              AND COALESCE(addr.address_precision, '') <> 'city_zip'
              AND addr.lat IS NOT NULL
              AND addr.long IS NOT NULL
              AND addr.lat BETWEEN CAST(:geo_min_lat AS numeric) AND CAST(:geo_max_lat AS numeric)
              AND addr.long BETWEEN CAST(:geo_min_long AS numeric) AND CAST(:geo_max_long AS numeric)
              AND ({query_context.provider_filter_sql})
            GROUP BY addr.address_key, addr.npi
        ), stale_keys AS MATERIALIZED (
            SELECT bc.address_key, bc.npi
            FROM bbox_counts bc
            LEFT JOIN fast_counts fc
              ON fc.address_key = bc.address_key
             AND fc.npi = bc.npi
            WHERE COALESCE(fc.fast_row_count, 0) < bc.bbox_row_count
        )"""


def _bbox_indexed_taxonomy_scan_sql(
    query_context: Any,
    geocoded_filter_sql: str,
    fenced_geocoded_filter_sql: str,
) -> str:
    """Use composite geo+taxonomy GiST plus short-circuited geo_bbox fallback."""
    fast_branch_sql = _located_select_sql(
        query_context.address_table,
        query_context.npi_scope_table,
        query_context.distance_sql,
        f"{geocoded_filter_sql}\n          AND {query_context.taxonomy_index_sql}",
    )
    ctes_sql = _bbox_stale_keys_ctes_sql(query_context, fast_branch_sql)
    return f"""{ctes_sql}
        SELECT * FROM fast_located
        UNION ALL
        SELECT
            addr.location_key,
            addr.npi,
            addr.address_key,
            addr.premise_key,
            addr.address_source_mask,
            addr.geo_evidence_source_id,
            addr.geo_assurance_version,
            {query_context.distance_sql} AS distance_miles,
            addr.type,
            addr.checksum
        FROM stale_keys sk
        JOIN {query_context.address_table} addr
          ON addr.address_key = sk.address_key
         AND addr.npi = sk.npi
        JOIN {query_context.npi_scope_table} npi_scope ON npi_scope.npi = addr.npi
        WHERE CASE
            WHEN ({query_context.taxonomy_index_sql}) IS NOT TRUE THEN ({fenced_geocoded_filter_sql})
            ELSE FALSE
        END"""


def _can_use_zcta_zip5_scan(
    query_context: Any,
    geocoded_filter_sql: str,
    *,
    is_sparse_candidates: bool,
) -> bool:
    zcta_relation = getattr(query_context, "zcta_relation_sql", None)
    if not zcta_relation:
        return False
    parameter_map = query_context.parameter_map
    if is_sparse_candidates or "geo_min_lat" not in parameter_map:
        return False
    try:
        radius_miles = float(parameter_map.get("geo_radius_miles") or 0.0)
    except TypeError, ValueError:
        return False
    return (
        0.0 < radius_miles <= _ZCTA_ZIP5_MAX_RADIUS_MILES
        and query_context.address_table.endswith(".entity_address_unified")
        and "addr.address_key IS NOT NULL" in geocoded_filter_sql
        and "addr.type IN ('primary', 'secondary', 'practice', 'site')" in geocoded_filter_sql
    )


def build_unified_located_scan_sql(query_context: Any, *, dwithin_sql: str | None = None) -> str:
    """Render a ZCTA (zip5, npi) Index-Only Scan or indexed taxonomy scan."""
    parameter_map = query_context.parameter_map
    geocoded_filter_sql, missing_point_filter_sql = _split_combined_zip_radius_filter(
        query_context.filter_sql,
        parameter_map,
    )
    candidate_npis = parameter_map.get("candidate_npis")
    is_sparse_candidates = (
        isinstance(candidate_npis, (list, tuple)) and 0 < len(candidate_npis) <= _SPARSE_CANDIDATE_NPI_LIMIT
    )
    if is_sparse_candidates:
        geocoded_filter_sql = _fence_geo_dwithin_sql(geocoded_filter_sql, dwithin_sql)
    if _can_use_zcta_zip5_scan(query_context, geocoded_filter_sql, is_sparse_candidates=is_sparse_candidates):
        fenced_full_sql = _fence_geo_dwithin_sql(query_context.filter_sql, dwithin_sql)
        return _zcta_zip5_indexed_scan_sql(
            query_context,
            fenced_full_sql,
            has_missing_point_arm=missing_point_filter_sql is not None,
        )
    taxonomy_index_sql = query_context.taxonomy_index_sql
    uses_bbox_fallback = (
        not is_sparse_candidates
        and taxonomy_index_sql is not None
        and "geo_min_lat" in parameter_map
        and query_context.address_table.endswith(".entity_address_unified")
        and "addr.address_key IS NOT NULL" in geocoded_filter_sql
        and "addr.type IN ('primary', 'secondary', 'practice', 'site')" in geocoded_filter_sql
    )
    if taxonomy_index_sql is None:
        scan_sql = _located_select_sql(
            query_context.address_table,
            query_context.npi_scope_table,
            query_context.distance_sql,
            geocoded_filter_sql,
        )
    elif uses_bbox_fallback:
        fenced_sql = _fence_geo_dwithin_sql(geocoded_filter_sql, dwithin_sql)
        scan_sql = _bbox_indexed_taxonomy_scan_sql(query_context, geocoded_filter_sql, fenced_sql)
    else:
        base_scan_sql = _located_select_sql(
            query_context.address_table,
            query_context.npi_scope_table,
            query_context.distance_sql,
            geocoded_filter_sql,
        )
        scan_sql = (
            f"{base_scan_sql}\n          AND {taxonomy_index_sql}\n"
            "        UNION ALL\n"
            f"{base_scan_sql}\n          AND ({taxonomy_index_sql}) IS NOT TRUE"
        )
    if missing_point_filter_sql is None:
        return scan_sql
    missing_branch_sql = _located_select_sql(
        query_context.address_table,
        query_context.npi_scope_table,
        "NULL::double precision",
        missing_point_filter_sql,
    )
    return f"{scan_sql}\n        UNION ALL\n{missing_branch_sql}"

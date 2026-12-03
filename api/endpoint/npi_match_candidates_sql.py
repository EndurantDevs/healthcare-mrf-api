# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL helpers for provider match-candidate distance and taxonomy filtering."""

from __future__ import annotations

from typing import Any


def _match_geo_distance_expr(params: dict[str, Any], alias: str = "a", *, use_postgis: bool = False) -> str:
    """Build SQL distance-in-miles expression for match-candidate queries."""
    if params.get("lat") is None or params.get("long") is None:
        return "NULL::double precision"
    if use_postgis:
        return (
            f"ST_Distance(Geography(ST_MakePoint(({alias}.long)::double precision, "
            f"({alias}.lat)::double precision)), "
            "Geography(ST_MakePoint(CAST(:long AS double precision), CAST(:lat AS double precision)))) / 1609.34"
        )
    return (
        "3958.8 * 2 * ASIN(LEAST(1.0, SQRT("
        f"POWER(SIN(RADIANS(({alias}.lat::double precision - :lat) / 2)), 2) + "
        f"COS(RADIANS(:lat)) * COS(RADIANS({alias}.lat::double precision)) * "
        f"POWER(SIN(RADIANS(({alias}.long::double precision - :long) / 2)), 2)"
        ")))"
    )


def _taxonomy_filter_conditions(
    params: dict[str, Any],
    query_params: dict[str, Any],
) -> tuple[list[str], list[str], bool]:
    """Collect taxonomy SQL predicates and bind parameters for match candidates."""
    specialty_filter = params.get("specialty_filter")
    taxonomy_codes = list(params.get("taxonomy_exact") or [])
    has_explicit_scope = bool(taxonomy_codes or params.get("taxonomy_prefixes"))
    if specialty_filter is not None and not has_explicit_scope:
        taxonomy_codes.extend(str(code).upper() for code in specialty_filter.taxonomy_codes)
    taxonomy_codes = list(dict.fromkeys(code for code in taxonomy_codes if code))
    taxonomy_conditions: list[str] = []
    nucc_conditions: list[str] = []
    needs_nucc_join = False
    if taxonomy_codes:
        query_params["match_taxonomy_codes"] = taxonomy_codes
        taxonomy_conditions.append("t.healthcare_provider_taxonomy_code = ANY(:match_taxonomy_codes)")
        nucc_conditions.append("nu.code = ANY(:match_taxonomy_codes)")
    for idx, prefix in enumerate(params.get("taxonomy_prefixes") or []):
        key = f"match_taxonomy_prefix_{idx}"
        query_params[key] = f"{prefix}%"
        taxonomy_conditions.append(f"t.healthcare_provider_taxonomy_code LIKE :{key}")
        nucc_conditions.append(f"nu.code LIKE :{key}")
    if (
        specialty_filter is not None
        and not has_explicit_scope
        and specialty_filter.classification
        and not specialty_filter.taxonomy_codes
    ):
        query_params["match_taxonomy_classification"] = specialty_filter.classification
        taxonomy_conditions.append("nu.classification = :match_taxonomy_classification")
        nucc_conditions.append("nu.classification = :match_taxonomy_classification")
        needs_nucc_join = True
    return taxonomy_conditions, nucc_conditions, needs_nucc_join


def build_match_candidate_taxonomy_filter_sql(
    params: dict[str, Any],
    query_params: dict[str, Any],
    *,
    taxonomy_table_sql: str,
    nucc_table_sql: str,
    npi_sql: str = "cl.npi",
    use_taxonomy_array: bool = False,
) -> str:
    """Build taxonomy filter SQL using taxonomy_array on unified rows when enabled."""
    taxonomy_conditions, nucc_conditions, needs_nucc_join = _taxonomy_filter_conditions(params, query_params)
    if not taxonomy_conditions:
        return "1=1"
    nucc_join_sql = (
        f"\n         LEFT JOIN {nucc_table_sql} AS nu\n                ON nu.code = t.healthcare_provider_taxonomy_code"
        if needs_nucc_join
        else ""
    )
    exists_sql = f"""
        EXISTS (
            SELECT 1
              FROM {taxonomy_table_sql} AS t{nucc_join_sql}
             WHERE t.npi = {npi_sql}
               AND ({" OR ".join(taxonomy_conditions)})
        )
    """
    if not use_taxonomy_array or params.get("taxonomy_prefixes"):
        return exists_sql
    unmapped_code_guard_sql = (
        f" OR EXISTS (SELECT 1 FROM UNNEST(CAST(:match_taxonomy_codes AS varchar[])) AS req_code "
        f"WHERE NOT EXISTS (SELECT 1 FROM {nucc_table_sql} AS nu WHERE nu.code = req_code))"
        if "match_taxonomy_codes" in query_params
        else ""
    )
    # Use precomputed taxonomy_array on unified rows when predicates resolve via exact codes or
    # classification; retain direct EXISTS for prefixes and fall back for facility anchors,
    # empty/sentinel/null arrays, or requested exact codes absent from the NUCC integer code table.
    return f"""(
        a.taxonomy_array && (
            SELECT ARRAY_AGG(nu.int_code)
              FROM {nucc_table_sql} AS nu
             WHERE {" OR ".join(nucc_conditions)}
        )
        OR (
            (
                a.entity_type = 'facility_anchor'
                OR a.taxonomy_array IS NULL
                OR cardinality(a.taxonomy_array) = 0
                OR 0 = ANY(a.taxonomy_array){unmapped_code_guard_sql}
            )
            AND {exists_sql.strip()}
        )
    )"""

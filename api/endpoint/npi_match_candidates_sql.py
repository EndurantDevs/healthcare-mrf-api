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


def _taxonomy_sql_parts(
    params: dict[str, Any],
    query_params: dict[str, Any],
    *,
    taxonomy_table_sql: str,
    nucc_table_sql: str,
    npi_sql: str,
) -> tuple[str, str, str, list[str]] | None:
    """Build shared exists, resolved NUCC array, and unmapped-term SQL fragments."""
    taxonomy_conditions, nucc_conditions, needs_nucc_join = _taxonomy_filter_conditions(params, query_params)
    if not taxonomy_conditions:
        return None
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
    unmapped_guards: list[str] = []
    if "match_taxonomy_codes" in query_params:
        unmapped_guards.append(
            f"EXISTS (SELECT 1 FROM UNNEST(CAST(:match_taxonomy_codes AS varchar[])) AS req_code "
            f"WHERE NOT EXISTS (SELECT 1 FROM {nucc_table_sql} AS nu WHERE nu.code = req_code))"
        )
    for idx in range(len(params.get("taxonomy_prefixes") or [])):
        key = f"match_taxonomy_prefix_{idx}"
        unmapped_guards.append(f"NOT EXISTS (SELECT 1 FROM {nucc_table_sql} AS nu WHERE nu.code LIKE :{key})")
    resolved_int_codes_sql = (
        f"COALESCE((SELECT ARRAY_AGG(nu.int_code) FROM {nucc_table_sql} AS nu WHERE {' OR '.join(nucc_conditions)}), "
        "ARRAY[]::integer[])"
    )
    return exists_sql, resolved_int_codes_sql, " OR ".join(unmapped_guards), unmapped_guards


def build_match_candidate_taxonomy_filter_sql(
    params: dict[str, Any],
    query_params: dict[str, Any],
    *,
    taxonomy_table_sql: str,
    nucc_table_sql: str,
    npi_sql: str = "cl.npi",
    use_taxonomy_array: bool = False,
) -> str:
    """Build single-predicate taxonomy filter SQL with lossless fallback branches."""
    parts = _taxonomy_sql_parts(
        params,
        query_params,
        taxonomy_table_sql=taxonomy_table_sql,
        nucc_table_sql=nucc_table_sql,
        npi_sql=npi_sql,
    )
    if parts is None:
        return "1=1"
    exists_sql, resolved_int_codes_sql, unmapped_sql, _unmapped_guards = parts
    if not use_taxonomy_array:
        return exists_sql
    unmapped_clause = f" OR {unmapped_sql}" if unmapped_sql else ""
    return f"""(
        a.taxonomy_array && {resolved_int_codes_sql}
        OR (
            (
                a.entity_type = 'facility_anchor'
                OR a.taxonomy_array IS NULL
                OR cardinality(a.taxonomy_array) = 0
                OR 0 = ANY(a.taxonomy_array){unmapped_clause}
            )
            AND {exists_sql.strip()}
        )
    )"""


def build_match_candidate_taxonomy_arms(
    params: dict[str, Any],
    query_params: dict[str, Any],
    *,
    taxonomy_table_sql: str,
    nucc_table_sql: str,
    npi_sql: str = "cl.npi",
    use_taxonomy_array: bool = False,
) -> list[str]:
    """Build index-backed mapped arm plus one-time-filtered unmapped fallback arm.

    Unified address builders emit ``taxonomy_array int[] NOT NULL`` and always assign
    ``ARRAY[0]`` to ``facility_anchor`` rows (grouped by ``entity_type``), so every
    published facility anchor and sentinel row matches ``ARRAY[0] || resolved`` while
    unmapped exact codes or prefixes route to the second ``InitPlan``-gated arm.
    """
    parts = _taxonomy_sql_parts(
        params,
        query_params,
        taxonomy_table_sql=taxonomy_table_sql,
        nucc_table_sql=nucc_table_sql,
        npi_sql=npi_sql,
    )
    if parts is None:
        return []
    exists_sql, resolved_int_codes_sql, unmapped_sql, _unmapped_guards = parts
    if not use_taxonomy_array:
        return [exists_sql]
    mapped_predicate = f"""(
        a.taxonomy_array && (ARRAY[0] || {resolved_int_codes_sql})
        AND (
            a.taxonomy_array && {resolved_int_codes_sql}
            OR (0 = ANY(a.taxonomy_array) AND {exists_sql.strip()})
        )
    )"""
    if not unmapped_sql:
        return [mapped_predicate]
    return [
        f"(NOT ({unmapped_sql}) AND {mapped_predicate})",
        f"(({unmapped_sql}) AND {exists_sql.strip()})",
    ]


def build_matched_npis_address_from_sql(address_table_sql: str, service_types_sql: str) -> str:
    """Pre-scope unified candidate lookups by direct and inferred NPI B-tree indexes."""
    direct_types = service_types_sql.replace("a.", "a_direct.")
    inferred_types = service_types_sql.replace("a.", "a_inf.")
    return (
        "FROM ("
        f"SELECT * FROM {address_table_sql} AS a_direct "
        f"WHERE a_direct.npi = ANY(CAST(:matched_npis AS bigint[])) AND {direct_types} "
        "UNION ALL "
        "SELECT * FROM ("
        f"SELECT * FROM {address_table_sql} AS a_inf "
        "WHERE a_inf.inferred_npi = ANY(CAST(:matched_npis AS bigint[])) "
        f"AND {inferred_types} "
        "OFFSET 0"
        ") AS a_inferred "
        "WHERE a_inferred.npi IS NULL "
        "OFFSET 0"
        ") AS a"
    )


def build_match_candidate_locations_sql(
    select_columns_sql: str,
    from_join_sql: str,
    shared_predicates: list[str],
    taxonomy_arms: list[str],
    order_clauses_sql: tuple[str, str],
) -> str:
    """Assemble candidate_locations CTE SQL, using gated UNION ALL when two taxonomy arms exist."""
    provider_npi_sql, order_tail_sql = order_clauses_sql
    if len(taxonomy_arms) <= 1:
        predicates = [*shared_predicates, *taxonomy_arms]
        return f"""
            SELECT DISTINCT ON ({provider_npi_sql})
                   {select_columns_sql}
              {from_join_sql}
             WHERE {" AND ".join(predicates)}
          ORDER BY {provider_npi_sql},
                   {order_tail_sql}
             LIMIT :candidate_limit
        """
    arm_selects = [
        f"""(
                SELECT {select_columns_sql}
                  {from_join_sql}
                 WHERE {" AND ".join([*shared_predicates, arm_sql])}
            )"""
        for arm_sql in taxonomy_arms
    ]
    return f"""
            SELECT DISTINCT ON (candidate.npi)
                   candidate.*
              FROM (
                {" UNION ALL ".join(arm_selects)}
              ) AS candidate
          ORDER BY candidate.npi,
                   {order_tail_sql}
             LIMIT :candidate_limit
        """

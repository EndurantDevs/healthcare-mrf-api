# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from textwrap import dedent
from typing import Any, NamedTuple

from api.plan_release_serving import resolve_plan_release_serving
from api.plan_scope_selection import (
    parse_mixed_plan_scope_tokens,
    resolve_current_plan_release_ids,
)
from api.ptg2_serving import _ptg2_npi_scope_table


def build_provider_name_where(
    *,
    prefix: str,
    name_clause: str,
    name_parameters: dict[str, object],
    first_name: str | None,
    last_name: str | None,
    organization_name: str | None,
    organization_expression: str,
    entity_type_code: int | None,
) -> tuple[str, dict[str, object]]:
    """Combine normalized provider-name predicates and parameters."""

    clauses = [name_clause] if name_clause else []
    parameters_by_name = dict(name_parameters)
    if first_name:
        clauses.append(f"LOWER(COALESCE({prefix}provider_first_name, '')) LIKE :first_name")
        parameters_by_name["first_name"] = f"%{first_name.lower()}%"
    if last_name:
        clauses.append(f"LOWER(COALESCE({prefix}provider_last_name, '')) LIKE :last_name")
        parameters_by_name["last_name"] = f"%{last_name.lower()}%"
    if organization_name:
        clauses.append(f"({organization_expression} LIKE :organization_name)")
        parameters_by_name["organization_name"] = f"%{organization_name.lower()}%"
    if entity_type_code is not None:
        clauses.append(f"{prefix}entity_type_code = :entity_type_code")
        parameters_by_name["entity_type_code"] = entity_type_code
    return " AND ".join(clauses), parameters_by_name


def broad_name_page_sql(
    npi_where: str,
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
) -> str:
    """Build a bounded NPI-ordered broad-name page with eligible addresses."""

    return f"""
    SELECT b.npi
      FROM mrf.npi AS b
     WHERE {npi_where}
       AND EXISTS (
           SELECT 1
             FROM {address_table_sql} AS c
            WHERE {provider_npi_sql} = b.npi
              AND {" and ".join(address_clauses)}
       )
    """


def can_use_name_driven_npi_page(
    filters_by_name: Mapping[str, Any],
    *,
    is_eligible_mode: bool,
    has_selective_name: bool,
    address_site_key: Any = None,
    has_dynamic_code_filters: bool = False,
) -> bool:
    """Drive NPI-ordered broad name+location pages from sorted name matches via correlated EXISTS."""

    if not is_eligible_mode or not has_selective_name or has_dynamic_code_filters:
        return False
    selective_address_filters = (
        filters_by_name.get("zip_code"),
        filters_by_name.get("phone_digits"),
        filters_by_name.get("address_key"),
        address_site_key,
        filters_by_name.get("npi"),
        filters_by_name.get("plan_network"),
    )
    return not any(value not in (None, "", (), [], {}) for value in selective_address_filters)


def name_driven_npi_page_sql(
    cte_name: str,
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
) -> str:
    """Build an NPI-ordered page from sorted name-matched NPIs using correlated address EXISTS."""

    address_filter = " AND ".join(address_clauses)
    return f"""
    SELECT fn.npi
      FROM (
          SELECT ranked.npi
            FROM {cte_name} AS ranked
           ORDER BY ranked.npi ASC
          OFFSET 0
      ) AS fn
     WHERE EXISTS (
         SELECT 1
           FROM {address_table_sql} AS c
          WHERE {provider_npi_sql} = fn.npi
            AND {address_filter}
         OFFSET 0
     )
    """


def relevance_page_sql(
    address_source: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    *,
    name_only: bool,
) -> str:
    """Return one score per eligible provider."""
    address_filter = " and ".join(address_clauses)
    if name_only:
        # Keep the sort ahead of correlated address probes so the page can stop early.
        return f"""
        SELECT fn.npi, fn.relevance_score
          FROM (
              SELECT ranked.npi, ranked.relevance_score
                FROM filtered_npi AS ranked
               ORDER BY ranked.relevance_score DESC, ranked.npi ASC
              OFFSET 0
          ) AS fn
         WHERE EXISTS (
             SELECT 1
               FROM {address_source}
              WHERE {provider_npi_sql} = fn.npi AND {address_filter}
             OFFSET 0
         )
        """
    return f"""
    SELECT {provider_npi_sql} AS npi,
           MAX(fn.relevance_score) AS relevance_score
      FROM {address_source}
     WHERE {address_filter}
     GROUP BY {provider_npi_sql}
    """


def provider_page_npis_sql(
    source: ProviderPageSource,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    zip_plan_scope: str | None,
) -> str:
    """Apply ZIP eligibility before probing a plan's nationwide membership."""
    plan_predicate = f"{provider_npi_sql} IN ({zip_plan_scope})" if zip_plan_scope is not None else None
    address_npis = f"""
    SELECT DISTINCT {provider_npi_sql} AS npi
      FROM {source.addresses}
     WHERE {" and ".join(clause for clause in address_clauses if clause != plan_predicate)}
    """
    if source.bounded_addresses is not None:
        return _bounded_primary_taxonomy_page_sql(
            source.bounded_addresses, provider_npi_sql, address_clauses, address_npis
        )
    if zip_plan_scope is None:
        return address_npis
    return f"""
    WITH location_npis AS MATERIALIZED ({address_npis})
    SELECT npi FROM location_npis
    WHERE npi IN ({zip_plan_scope})
    """


def can_use_plan_first_search(
    *,
    plan_member_sql: str | None,
    is_unified_search: bool,
    npi_where: str,
    order_by: str,
    selective_locators: Sequence[Any],
) -> bool:
    """Drive broad plan-scoped searches from sorted plan members instead of scanning addresses."""
    return (
        plan_member_sql is not None
        and is_unified_search
        and not npi_where
        and order_by == "npi"
        and not any(locator not in (None, "", (), [], {}) for locator in selective_locators)
    )


def strip_plan_first_clauses(
    clauses: Sequence[str],
    plan_predicate: str | None,
    *,
    strip_taxonomy: bool = False,
) -> list[str]:
    """Remove predicates already satisfied by plan-member staging or taxonomy semi-joins."""
    return [
        clause
        for clause in clauses
        if clause != plan_predicate
        and not (
            strip_taxonomy
            and (
                clause.startswith("c.taxonomy_array && ")
                or clause.startswith("EXISTS (SELECT 1 FROM mrf.nucc_taxonomy")
            )
        )
    ]


def plan_first_taxonomy_exists_sql(
    taxonomy_filter: str,
    code_placeholders: Sequence[str],
    primary_only: bool,
) -> str:
    """Build a semi-join taxonomy check driven by sorted plan-member NPIs."""
    primary_predicate = primary_taxonomy_predicate("           ") if primary_only else ""
    if code_placeholders:
        return f"""EXISTS (
        SELECT 1
          FROM mrf.npi_taxonomy AS provider_taxonomy
         WHERE provider_taxonomy.npi = pm.npi
           AND provider_taxonomy.healthcare_provider_taxonomy_code IN ({", ".join(code_placeholders)}){primary_predicate}
    )"""
    return f"""EXISTS (
        SELECT 1
          FROM mrf.npi_taxonomy AS provider_taxonomy
          JOIN mrf.nucc_taxonomy AS nucc
            ON nucc.code = provider_taxonomy.healthcare_provider_taxonomy_code
         WHERE provider_taxonomy.npi = pm.npi
           AND ({taxonomy_filter}){primary_predicate}
    )"""


def _plan_first_where_sql(
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    *,
    taxonomy_exists_sql: str = "",
) -> str:
    predicates = [taxonomy_exists_sql] if taxonomy_exists_sql else []
    address_filter = " AND ".join(address_clauses)
    predicates.append(
        f"""EXISTS (
        SELECT 1
          FROM {address_table_sql} AS c
         WHERE {provider_npi_sql} = pm.npi
           AND {address_filter}
    )"""
    )
    return "\n       AND ".join(predicates)


def plan_first_page_npis_sql(
    plan_member_sql: str,
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    *,
    taxonomy_exists_sql: str = "",
    ordered: bool = True,
) -> str:
    """Build a plan-driven provider NPI set, ordered for paged limits or unordered for set joins."""
    where_sql = _plan_first_where_sql(
        address_table_sql, provider_npi_sql, address_clauses, taxonomy_exists_sql=taxonomy_exists_sql
    )
    order_clause = "\n         ORDER BY npi" if ordered else ""
    from_clause = "(SELECT npi FROM plan_members ORDER BY npi OFFSET 0) AS pm" if ordered else "plan_members AS pm"
    return f"""
    WITH plan_members AS MATERIALIZED (
        SELECT DISTINCT npi
          FROM ({plan_member_sql}) AS _plan_scope
         WHERE npi IS NOT NULL{order_clause}
    )
    SELECT pm.npi
      FROM {from_clause}
     WHERE {where_sql}
    """


def plan_first_count_sql(
    plan_member_sql: str,
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    *,
    taxonomy_exists_sql: str = "",
    prefix_cte: str | None = None,
) -> str:
    """Build an exact provider count driven from plan members without an OFFSET fence."""
    where_sql = _plan_first_where_sql(
        address_table_sql, provider_npi_sql, address_clauses, taxonomy_exists_sql=taxonomy_exists_sql
    )
    plan_cte = f"""plan_members AS MATERIALIZED (
        SELECT DISTINCT npi
          FROM ({plan_member_sql}) AS _plan_scope
         WHERE npi IS NOT NULL
    )"""
    ctes = f"{prefix_cte},\n    {plan_cte}" if prefix_cte else plan_cte
    return f"""
    WITH {ctes}
    SELECT COUNT(*)
      FROM plan_members AS pm
     WHERE {where_sql}
    """


def _taxonomy_parallel_plan_sql(
    plan_member_sql: str,
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    taxonomy_spec: tuple[str, Sequence[str], bool],
    *,
    select_expr: str,
    prefix_cte: str | None = None,
) -> str:
    """Drive unordered plan-scoped taxonomy counts/sets from the code-leading taxonomy index in parallel."""
    taxonomy_filter, code_placeholders, primary_only = taxonomy_spec
    # Equivalent to UPPER(COALESCE(switch, '')) = 'Y' without tripping the (npi, code) partial index full scan.
    primary_clause = (
        "\n       AND provider_taxonomy.healthcare_provider_primary_taxonomy_switch IN ('Y', 'y')"
        if primary_only
        else ""
    )
    if code_placeholders:
        from_sql = "mrf.npi_taxonomy AS provider_taxonomy"
        tax_where = f"provider_taxonomy.healthcare_provider_taxonomy_code IN ({', '.join(code_placeholders)})"
    else:
        from_sql = (
            "mrf.npi_taxonomy AS provider_taxonomy\n"
            "      JOIN mrf.nucc_taxonomy AS nucc\n"
            "        ON nucc.code = provider_taxonomy.healthcare_provider_taxonomy_code"
        )
        tax_where = f"({taxonomy_filter})"
    address_filter = " AND ".join(address_clauses)
    with_prefix = f"WITH {prefix_cte}\n    " if prefix_cte else ""
    return f"""
    {with_prefix}SELECT {select_expr}
      FROM {from_sql}
     WHERE {tax_where}{primary_clause}
       AND EXISTS (
           SELECT 1
             FROM ({plan_member_sql}) AS _plan_scope
            WHERE _plan_scope.npi = provider_taxonomy.npi
       )
       AND EXISTS (
           SELECT 1
             FROM {address_table_sql} AS c
            WHERE {provider_npi_sql} = provider_taxonomy.npi
              AND {address_filter}
       )
    """


def build_plan_first_count_sql(
    plan_member_sql: str,
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    *,
    taxonomy_spec: tuple[str, Sequence[str], bool] | None = None,
    prefix_cte: str | None = None,
) -> str:
    """Strip redundant plan/taxonomy predicates and build the plan-first count query."""
    plan_predicate = f"{provider_npi_sql} IN ({plan_member_sql})"
    clauses = strip_plan_first_clauses(address_clauses, plan_predicate, strip_taxonomy=taxonomy_spec is not None)
    if taxonomy_spec is not None:
        return _taxonomy_parallel_plan_sql(
            plan_member_sql,
            address_table_sql,
            provider_npi_sql,
            clauses,
            taxonomy_spec,
            select_expr="COUNT(DISTINCT provider_taxonomy.npi)",
            prefix_cte=prefix_cte,
        )
    return plan_first_count_sql(
        plan_member_sql,
        address_table_sql,
        provider_npi_sql,
        clauses,
        prefix_cte=prefix_cte,
    )


def build_plan_first_page_sql(
    plan_member_sql: str,
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    *,
    taxonomy_spec: tuple[str, Sequence[str], bool] | None = None,
    ordered: bool = True,
) -> str:
    """Strip redundant plan/taxonomy predicates and build the plan-first page query."""
    plan_predicate = f"{provider_npi_sql} IN ({plan_member_sql})"
    clauses = strip_plan_first_clauses(address_clauses, plan_predicate, strip_taxonomy=taxonomy_spec is not None)
    if not ordered and taxonomy_spec is not None:
        return _taxonomy_parallel_plan_sql(
            plan_member_sql,
            address_table_sql,
            provider_npi_sql,
            clauses,
            taxonomy_spec,
            select_expr="DISTINCT provider_taxonomy.npi AS npi",
        )
    taxonomy_exists = plan_first_taxonomy_exists_sql(*taxonomy_spec) if taxonomy_spec is not None else ""
    return plan_first_page_npis_sql(
        plan_member_sql,
        address_table_sql,
        provider_npi_sql,
        clauses,
        taxonomy_exists_sql=taxonomy_exists,
        ordered=ordered,
    )


def plan_first_page_builder(*, ordered: bool):
    """Return a plan-first page SQL builder configured for ordered paging or unordered sets."""
    if ordered:
        return build_plan_first_page_sql

    def _unordered(
        plan_member_sql: str,
        address_table_sql: str,
        provider_npi_sql: str,
        address_clauses: Sequence[str],
        *,
        taxonomy_spec: tuple[str, Sequence[str], bool] | None = None,
    ) -> str:
        return build_plan_first_page_sql(
            plan_member_sql,
            address_table_sql,
            provider_npi_sql,
            address_clauses,
            taxonomy_spec=taxonomy_spec,
            ordered=False,
        )

    return _unordered


class ProviderPageSource(NamedTuple):
    """The address source for discovery and its optional indexed lookup relation."""

    addresses: str
    bounded_addresses: str | None = None


def _bounded_primary_taxonomy_page_sql(
    address_relation: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    staged_page: str,
) -> str:
    """Try an ordered taxonomy prefix before discovering all selected offices."""
    # The prefix is exact once it fills the requested window or exhausts the taxonomy.
    page_end = "(CAST(:limit AS bigint) + CAST(:start AS bigint))"
    prefix_limit = f"GREATEST(2048, LEAST(64, {page_end}) * 128)"
    # Small memberships cannot fill the window, and the staged query can read them directly.
    can_fill = f"(SELECT upper_bound >= {page_end} FROM selected_membership_bound)"
    taxonomy = taxonomy_codes_subquery("code = ANY(:codes)")
    return f"""
    WITH taxonomy_prefix AS MATERIALIZED (
        SELECT DISTINCT provider_taxonomy.npi
          FROM mrf.npi_taxonomy AS provider_taxonomy
         WHERE provider_taxonomy.healthcare_provider_taxonomy_code = (CAST(:codes AS varchar[]))[1]
           {primary_taxonomy_predicate("           ")}
           AND {can_fill}
         ORDER BY provider_taxonomy.npi
         LIMIT {prefix_limit}
    ), prefix_matches AS MATERIALIZED (
        SELECT candidate.npi
          FROM taxonomy_prefix AS candidate
         CROSS JOIN {taxonomy}
          JOIN LATERAL (
            SELECT 1 FROM {address_relation} AS c
             WHERE {provider_npi_sql} = candidate.npi
               AND {" AND ".join(address_clauses)}
             LIMIT 1
          ) AS matched_office ON TRUE
         ORDER BY candidate.npi
         LIMIT {page_end}
    ), prefix_complete AS MATERIALIZED (
        SELECT {can_fill} AND (
            (SELECT COUNT(*) FROM prefix_matches) = {page_end}
            OR (SELECT COUNT(*) FROM taxonomy_prefix) < {prefix_limit}
        ) AS sufficient
    )
    SELECT npi FROM prefix_matches WHERE (SELECT sufficient FROM prefix_complete)
    UNION ALL
    SELECT npi FROM ({staged_page}) AS staged_npis
     WHERE NOT (SELECT sufficient FROM prefix_complete)
    """


def provider_taxonomy_clauses(filters: Mapping[str, Any]) -> list[str]:
    """Keep the same taxonomy predicates in provider count and page queries."""

    predicates = (
        ("classification", "classification = :classification"),
        ("specialization", "specialization = :specialization"),
        ("section", "section = :section"),
        ("display_name", "display_name = :display_name"),
        ("codes", "code = ANY(:codes)"),
    )
    return [predicate for field, predicate in predicates if filters.get(field)]


def taxonomy_codes_subquery(conditions: str) -> str:
    """Build the NUCC code-array subquery used by provider searches."""

    return (
        dedent(
            """
            (
                SELECT ARRAY_AGG(code) AS codes,
                       ARRAY_AGG(int_code) AS int_codes
                  FROM mrf.nucc_taxonomy
                 WHERE {conditions}
            ) AS q
            """
        )
        .strip()
        .format(conditions=conditions)
    )


def primary_taxonomy_predicate(indent: str) -> str:
    """Build an indented primary-taxonomy SQL predicate."""

    return f"\n{indent}AND UPPER(COALESCE(provider_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'"


def provider_taxonomy_lateral_join(
    address_alias: str = "c",
    taxonomy_alias: str = "q",
    code_placeholders: Sequence[str] = (),
    provider_npi_sql: str | None = None,
    primary_only: bool = False,
) -> str:
    """Return an NPI-first taxonomy probe for selective provider searches."""

    taxonomy_code_predicate = (
        f"provider_taxonomy.healthcare_provider_taxonomy_code IN ({', '.join(code_placeholders)})"
        if code_placeholders
        else f"provider_taxonomy.healthcare_provider_taxonomy_code = ANY({taxonomy_alias}.codes)"
    )
    provider_npi = provider_npi_sql or f"{address_alias}.npi"
    primary_predicate = primary_taxonomy_predicate("           ") if primary_only else ""
    return f"""
    JOIN LATERAL (
        SELECT 1
          FROM mrf.npi_taxonomy AS provider_taxonomy
         WHERE provider_taxonomy.npi = {provider_npi}
           AND {taxonomy_code_predicate}{primary_predicate}
         LIMIT 1
    ) AS provider_taxonomy_match ON TRUE
    """


def provider_taxonomy_code_parameters(
    taxonomy_codes: Sequence[str],
    parameter_prefix: str,
) -> tuple[dict[str, str], tuple[str, ...]]:
    """Return scalar taxonomy parameters that keep composite indexes usable."""

    parameters_by_name = {
        f"{parameter_prefix}_{index}": str(taxonomy_code).upper() for index, taxonomy_code in enumerate(taxonomy_codes)
    }
    placeholders = tuple(f":{parameter_name}" for parameter_name in parameters_by_name)
    return parameters_by_name, placeholders


def direct_name_taxonomy_cte(
    code_placeholders: Sequence[str],
    npi_where: str,
    npi_projection: str,
    primary_only: bool,
) -> str:
    """Build the normalized-taxonomy CTE for a name and code search."""

    primary_predicate = primary_taxonomy_predicate("           ") if primary_only else ""
    return f"""
    taxonomy_matched_npi AS MATERIALIZED (
        SELECT DISTINCT {npi_projection}
          FROM mrf.npi_taxonomy AS provider_taxonomy
          JOIN mrf.npi AS b
            ON b.npi = provider_taxonomy.npi
         WHERE provider_taxonomy.healthcare_provider_taxonomy_code IN ({", ".join(code_placeholders)})
           AND ({npi_where}){primary_predicate}
    )
    """


def projected_name_taxonomy_cte(
    code_placeholders: Sequence[str],
    npi_where: str,
    npi_projection: str,
) -> str:
    """Build the projected-taxonomy CTE for a name and code search."""

    return f"""
    taxonomy_matched_npi AS MATERIALIZED (
        SELECT {npi_projection}
          FROM mrf.npi AS b
         WHERE b.search_taxonomy_codes && ARRAY[{", ".join(code_placeholders)}]::varchar[]
           AND ({npi_where})
    )
    """


def taxonomy_match_sql(
    taxonomy_conditions: str,
    code_placeholders: Sequence[str],
    primary_only: bool,
) -> str:
    """Build the taxonomy portion of a provider membership join."""

    primary_predicate = primary_taxonomy_predicate("           ") if primary_only else ""
    if code_placeholders:
        return (
            "WHERE provider_taxonomy.healthcare_provider_taxonomy_code "
            f"IN ({', '.join(code_placeholders)}){primary_predicate}"
        )
    primary_where = primary_taxonomy_predicate("         ").replace("AND ", "WHERE ", 1) if primary_only else ""
    return f"""
          JOIN (
                SELECT code
                  FROM mrf.nucc_taxonomy
                 WHERE {taxonomy_conditions}
          ) AS matched_taxonomy
            ON matched_taxonomy.code =
               provider_taxonomy.healthcare_provider_taxonomy_code
          {primary_where}
        """


def provider_taxonomy_matched_npi_cte(
    taxonomy_conditions: str,
    *,
    code_placeholders: Sequence[str] = (),
    npi_where: str = "",
    npi_projection: str = "b.npi",
    primary_only: bool = False,
    is_projection_enabled: bool = True,
) -> str:
    """Materialize the smaller side of a provider/taxonomy intersection."""

    if code_placeholders and npi_where:
        if primary_only or not is_projection_enabled:
            return direct_name_taxonomy_cte(code_placeholders, npi_where, npi_projection, primary_only)
        return projected_name_taxonomy_cte(code_placeholders, npi_where, npi_projection)
    match_sql = taxonomy_match_sql(
        taxonomy_conditions,
        code_placeholders,
        primary_only,
    )
    return f"""
    taxonomy_matched_npi AS MATERIALIZED (
        SELECT DISTINCT fn.*
          FROM filtered_npi AS fn
          JOIN mrf.npi_taxonomy AS provider_taxonomy
            ON provider_taxonomy.npi = fn.npi
          {match_sql}
    )
    """


def is_location_first_taxonomy_filter(
    use_taxonomy_filter: bool,
    candidate_filters: Iterable[Any],
) -> bool:
    """Return whether selective candidates should drive taxonomy probes."""

    return use_taxonomy_filter and any(candidate not in (None, "", (), [], {}) for candidate in candidate_filters)


def split_entity_type_only_npi_filter(
    npi_where: str,
    npi_params: Mapping[str, Any],
    provider_npi_sql: str,
) -> tuple[str, str | None]:
    """Move a standalone entity_type_code filter to a correlated EXISTS predicate.

    Without a selective provider-name filter, leaving entity_type_code in npi_where
    causes list queries to materialize nationwide registry or taxonomy CTEs before
    applying selective location filters such as zip_code.
    """

    if npi_where == "b.entity_type_code = :entity_type_code" and set(npi_params.keys()) == {"entity_type_code"}:
        return (
            "",
            "EXISTS ("
            "SELECT 1 FROM mrf.npi AS entity_type_provider "
            f"WHERE entity_type_provider.npi = {provider_npi_sql} "
            "AND entity_type_provider.entity_type_code = :entity_type_code"
            ")",
        )
    return npi_where, None


class LocationTaxonomyContext(NamedTuple):
    """Execution flags deciding plan-first, location-first, or taxonomy-first search."""

    is_ordinary: bool
    is_unified_search: bool
    network_scope: Any
    plan_member_sql: str | None
    npi_where: str = ""
    address_site_key: Any = None
    native_npis: Any = None
    order_by: str = "npi"
    is_count_query: bool = False


def location_taxonomy_strategy(
    filters_by_name: Mapping[str, Any],
    context: LocationTaxonomyContext,
) -> tuple[bool, bool, bool]:
    """Return (use_plan_first, use_location_first_taxonomy, use_taxonomy_first_location)."""

    zip_code = filters_by_name.get("zip_code")
    phone_digits = filters_by_name.get("phone_digits")
    address_key = filters_by_name.get("address_key")
    exact_npi = filters_by_name.get("npi")
    use_plan_first = can_use_plan_first_search(
        plan_member_sql=context.plan_member_sql,
        is_unified_search=context.is_unified_search,
        npi_where=context.npi_where,
        order_by=context.order_by,
        selective_locators=(
            zip_code,
            phone_digits,
            address_key,
            context.address_site_key,
            exact_npi,
            context.native_npis,
        ),
    )
    taxonomy_clauses = provider_taxonomy_clauses(filters_by_name)
    use_taxonomy_filter = bool(taxonomy_clauses)
    is_compact_network = context.network_scope is not None and context.network_scope.is_compact_network_selection
    has_indexed_city_state = (not context.is_unified_search) or is_compact_network
    city = filters_by_name.get("city")
    state = filters_by_name.get("state")
    use_location_first = is_location_first_taxonomy_filter(
        use_taxonomy_filter,
        (
            context.npi_where,
            city if has_indexed_city_state else None,
            state if has_indexed_city_state else None,
            zip_code,
            phone_digits,
            address_key,
            context.address_site_key,
            exact_npi,
        ),
    )
    use_taxonomy_first = (
        context.is_ordinary
        and context.is_unified_search
        and use_taxonomy_filter
        and bool(filters_by_name.get("codes"))
        and len(taxonomy_clauses) == 1
        and not context.npi_where
        and not use_location_first
        and not use_plan_first
        and (bool(city or state) or (not context.is_count_query and len(filters_by_name.get("codes") or ()) > 1))
        and context.order_by == "npi"
    )
    return use_plan_first, use_location_first, use_taxonomy_first


def build_taxonomy_first_location_sql(
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    code_placeholders: Sequence[str],
    *,
    primary_only: bool,
    count_only: bool = False,
    prefix_cte: str | None = None,
) -> str:
    """Build an NPI-ordered taxonomy-driven query with correlated address EXISTS."""

    clauses = strip_plan_first_clauses(address_clauses, None, strip_taxonomy=True)
    primary_predicate = primary_taxonomy_predicate("       ") if primary_only else ""
    address_filter = " AND ".join(clauses)
    select_expr = "COUNT(DISTINCT provider_taxonomy.npi)" if count_only else "DISTINCT provider_taxonomy.npi AS npi"
    with_prefix = f"WITH {prefix_cte}\n    " if prefix_cte else ""
    return f"""
    {with_prefix}SELECT {select_expr}
      FROM mrf.npi_taxonomy AS provider_taxonomy
     WHERE provider_taxonomy.healthcare_provider_taxonomy_code IN ({", ".join(code_placeholders)}){primary_predicate}
       AND EXISTS (
           SELECT 1
             FROM {address_table_sql} AS c
            WHERE {provider_npi_sql} = provider_taxonomy.npi
              AND {address_filter}
       )
    """


def build_driven_count_sql(
    plan_member_sql: str | None,
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    *,
    taxonomy_spec: tuple[str, Sequence[str], bool] | None = None,
    prefix_cte: str | None = None,
) -> str:
    """Build either a plan-first or taxonomy-first count query."""

    if plan_member_sql is not None:
        return build_plan_first_count_sql(
            plan_member_sql,
            address_table_sql,
            provider_npi_sql,
            address_clauses,
            taxonomy_spec=taxonomy_spec,
            prefix_cte=prefix_cte,
        )
    _, code_placeholders, primary_only = taxonomy_spec
    return build_taxonomy_first_location_sql(
        address_table_sql,
        provider_npi_sql,
        address_clauses,
        code_placeholders,
        primary_only=primary_only,
        count_only=True,
        prefix_cte=prefix_cte,
    )


def build_driven_page_sql(
    plan_member_sql: str | None,
    address_table_sql: str,
    provider_npi_sql: str,
    address_clauses: Sequence[str],
    *,
    taxonomy_spec: tuple[str, Sequence[str], bool] | None = None,
    ordered: bool = True,
) -> str:
    """Build either a plan-first or taxonomy-first provider page query."""

    if plan_member_sql is not None:
        return build_plan_first_page_sql(
            plan_member_sql,
            address_table_sql,
            provider_npi_sql,
            address_clauses,
            taxonomy_spec=taxonomy_spec,
            ordered=ordered,
        )
    _, code_placeholders, primary_only = taxonomy_spec
    return build_taxonomy_first_location_sql(
        address_table_sql,
        provider_npi_sql,
        address_clauses,
        code_placeholders,
        primary_only=primary_only,
    )


def taxonomy_classification_subquery(conditions: str) -> str:
    """Build a NUCC classification subquery for grouped counts."""

    return (
        dedent(
            """
            (
                SELECT int_code,
                       classification
                  FROM mrf.nucc_taxonomy
                 WHERE {conditions}
            ) AS q
            """
        )
        .strip()
        .format(conditions=conditions)
    )


def normalized_plan_release_id(raw_plan_release_id: Any) -> str | None:
    """Validate and normalize one or more immutable release or logical plan IDs."""

    release_ids, plan_ids = parse_mixed_plan_scope_tokens(raw_plan_release_id)
    if release_ids:
        return ",".join(release_ids)
    if plan_ids:
        return ",".join(plan_ids)
    return None


def session_bind_cache_id(session: Any) -> int | None:
    """Return an engine-level cache key when a real SQLAlchemy bind backs the session."""
    bind = getattr(session, "bind", None)
    if bind is None:
        get_bind = getattr(session, "get_bind", None)
        if callable(get_bind):
            try:
                bind = get_bind()
            except Exception:
                bind = None
    if bind is None:
        return None
    engine = getattr(bind, "engine", bind)
    return id(engine)


def _session_scope_cache(session: Any) -> dict[str, tuple[str, dict[str, list[int]]]] | None:
    session_info = getattr(session, "info", None)
    if not isinstance(session_info, dict):
        return None
    scope_by_id = session_info.get("plan_release_npi_scope_by_id")
    if scope_by_id is None:
        scope_by_id = {}
        session_info["plan_release_npi_scope_by_id"] = scope_by_id
    return scope_by_id


async def _collect_release_snapshot_keys(
    session: Any,
    release_ids: Sequence[str],
) -> dict[str, set[int]]:
    snapshot_keys_by_table: dict[str, set[int]] = defaultdict(set)
    for release_id in release_ids:
        selection = await resolve_plan_release_serving(session, release_id)
        if selection is None:
            continue
        tables_by_snapshot = selection.network_tables_by_snapshot()
        if tables_by_snapshot is None:
            raise RuntimeError("published plan release has incomplete network bindings")
        for binding in selection.in_network_bindings:
            serving_tables = tables_by_snapshot[binding.snapshot_id]
            if serving_tables.shared_snapshot_key is None:
                raise RuntimeError("published plan snapshot is not bound to strict shared-block storage")
            snapshot_keys_by_table[_ptg2_npi_scope_table(serving_tables)].add(int(serving_tables.shared_snapshot_key))
    return snapshot_keys_by_table


async def plan_release_npi_scope(
    session: Any,
    raw_plan_release_id: Any,
) -> tuple[str | None, dict[str, list[int]]]:
    """Return an exact immutable provider-membership subquery for one or more plan releases."""

    release_ids, plan_ids = parse_mixed_plan_scope_tokens(raw_plan_release_id)
    if not release_ids and not plan_ids:
        return None, {}
    if session is None:
        raise RuntimeError("SQLAlchemy session not available on request context")

    cache_key = ",".join(release_ids) if release_ids else ",".join(plan_ids)
    scope_by_id = _session_scope_cache(session)
    if scope_by_id is not None and cache_key in scope_by_id:
        cached_sql, cached_params_by_name = scope_by_id[cache_key]
        return cached_sql, {
            param_name: list(snapshot_keys) for param_name, snapshot_keys in cached_params_by_name.items()
        }

    effective_release_ids = (
        await resolve_current_plan_release_ids(session, plan_ids, strict_not_found=False) if plan_ids else release_ids
    )
    if not effective_release_ids:
        return "SELECT NULL::BIGINT AS npi WHERE FALSE", {}

    snapshot_keys_by_table = await _collect_release_snapshot_keys(session, effective_release_ids)
    if not snapshot_keys_by_table:
        return "SELECT NULL::BIGINT AS npi WHERE FALSE", {}
    scope_sql, params_by_name = plan_scope_query(snapshot_keys_by_table)
    if scope_by_id is not None:
        copied_params_by_name = {
            param_name: list(snapshot_keys) for param_name, snapshot_keys in params_by_name.items()
        }
        scope_by_id[cache_key] = (scope_sql, copied_params_by_name)
    return scope_sql, params_by_name


def plan_scope_query(
    snapshot_keys_by_table: dict[str, set[int]],
) -> tuple[str, dict[str, list[int]]]:
    """Build a parameterized union across plan-scope storage versions."""

    query_parameters_by_name: dict[str, list[int]] = {}
    scope_queries = []
    for index, (table_name, snapshot_keys) in enumerate(sorted(snapshot_keys_by_table.items())):
        parameter_name = f"plan_scope_snapshot_keys_{index}"
        query_parameters_by_name[parameter_name] = sorted(snapshot_keys)
        scope_queries.append(f"SELECT npi FROM {table_name} WHERE snapshot_key = ANY(:{parameter_name})")
    return " UNION ALL ".join(scope_queries), query_parameters_by_name

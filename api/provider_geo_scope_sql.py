# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Materialized plan-scope and name-scope SQL builders for provider_geo_search reads."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any

from process.provider_geo_search import DEFAULT_MIN_ADDRESS_SCORE

_PROVIDER_COLUMN = re.compile(r"(?<![\w.])d\s*\.")
_SEARCH_ADDRESS_COLUMN = re.compile(r"(?<![\w.])a\s*\.\s*([a-z_][a-z0-9_]*)", re.IGNORECASE)
_MIN_ADDRESS_SCORE = re.compile(r"(?<![\w.])a\.address_score >= (\d+)")
# A wider radius holds more rows to scan, so it pays to look up more matched names instead.
_NPI_LOOKUPS_PER_MILE = 2_000.0
PROJECTED_TOTAL_SQL = (
    "COUNT(*) FILTER (WHERE NOT a.shares_identity) "
    "+ COUNT(DISTINCT (a.npi, a.address_key)) FILTER (WHERE a.shares_identity)"
)
_GEO_CENTER = "Geography(ST_MakePoint(CAST(:in_long AS double precision), CAST(:in_lat AS double precision)))"


def _is_balanced_parentheses(sql_fragment: str) -> bool:
    depth = 0
    is_in_quote = False
    for char in sql_fragment:
        if char == "'":
            is_in_quote = not is_in_quote
            continue
        if is_in_quote:
            continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                return False
    return depth == 0 and not is_in_quote


def strip_plan_membership_clause(extra_clause: str, plan_member_sql: str | None) -> tuple[str, bool]:
    """Remove an exact top-level plan-membership predicate so projected queries materialize it once."""
    if not plan_member_sql:
        return extra_clause, False
    membership_clause = f"\n          AND a.npi IN ({plan_member_sql})"
    if membership_clause in extra_clause:
        return extra_clause.replace(membership_clause, "", 1), True
    return extra_clause, False


def split_deferred_npi_exists(extra_clause: str) -> tuple[str, str]:
    """Separate top-level NPI/location_key EXISTS predicates to evaluate after plan/name filtering."""
    separator = "\n          AND "
    if not extra_clause or not extra_clause.startswith(separator):
        return extra_clause, ""
    kept_clauses: list[str] = []
    deferred_clauses: list[str] = []
    for part in extra_clause[len(separator) :].split(separator):
        stripped = part.strip()
        referenced_columns = {col.lower() for col in _SEARCH_ADDRESS_COLUMN.findall(stripped)}
        if (
            stripped.startswith("EXISTS (")
            and stripped.endswith(")")
            and not _PROVIDER_COLUMN.search(stripped)
            and _is_balanced_parentheses(stripped)
            and bool(referenced_columns)
            and referenced_columns <= {"npi", "location_key"}
        ):
            deferred_clauses.append(part)
        else:
            kept_clauses.append(part)
    kept_sql = separator + separator.join(kept_clauses) if kept_clauses else ""
    deferred_sql = separator + separator.join(deferred_clauses) if deferred_clauses else ""
    return kept_sql, deferred_sql


def _needs_deferred_location_key(deferred_exists: str) -> bool:
    """Return whether deferred post-join predicates reference a.location_key."""
    return bool(deferred_exists) and "location_key" in {
        col.lower() for col in _SEARCH_ADDRESS_COLUMN.findall(deferred_exists)
    }


def search_scope_cte(nearby: Any) -> tuple[str, str, str, str, bool]:
    """Build a materialized plan and/or name NPI scope CTE for provider_geo_search queries."""
    if not nearby.search_provider_facts:
        return "", "", nearby.search_extra_clause, "", False
    stripped_extra, has_plan = strip_plan_membership_clause(nearby.search_extra_clause, nearby.plan_member_sql)
    can_materialize_name = bool(nearby.ilike_clause) and not _PROVIDER_COLUMN.search(stripped_extra)
    if not has_plan and not can_materialize_name:
        return "", "", nearby.search_extra_clause, "", False
    local_extra, deferred_exists = split_deferred_npi_exists(stripped_extra)
    if can_materialize_name:
        if has_plan:
            cte_sql = (
                "matched_npis AS MATERIALIZED (\n"
                "    SELECT DISTINCT d.npi\n"
                f"      FROM ({nearby.plan_member_sql}) AS _plan_scope\n"
                "      JOIN mrf.npi AS d ON d.npi = _plan_scope.npi\n"
                f"     WHERE TRUE{nearby.ilike_clause}\n"
                ")"
            )
        else:
            cte_sql = (
                f"matched_npis AS MATERIALIZED (\n    SELECT d.npi FROM mrf.npi AS d WHERE TRUE{nearby.ilike_clause}\n)"
            )
        return cte_sql, "matched_npis", local_extra, deferred_exists, True
    cte_sql = (
        "plan_members AS MATERIALIZED (\n"
        f"    SELECT DISTINCT npi FROM ({nearby.plan_member_sql}) AS _plan_scope WHERE npi IS NOT NULL\n"
        ")"
    )
    return cte_sql, "plan_members", local_extra, deferred_exists, False


def _radius_rows_sql(nearby: Any, scope_name: str, columns: str, source_sql: str, predicates: str) -> str:
    """Read the rows in the radius, or only those of the matched providers when few names match."""
    min_score = _MIN_ADDRESS_SCORE.search(nearby.search_extra_clause)
    can_look_up = (
        nearby.search_has_npi_index
        and scope_name == "matched_npis"
        and not nearby.use_taxonomy_filter
        and source_sql == f"{nearby.search_table_sql} AS a"
        and min_score is not None
        and int(min_score[1]) >= DEFAULT_MIN_ADDRESS_SCORE
    )
    if not can_look_up:
        return f"""SELECT {columns}
              FROM {source_sql}
             WHERE EXISTS (SELECT 1 FROM {scope_name})
               AND {predicates}"""
    # OFFSET 0 keeps the radius out of the lookup, so the planner cannot scan the radius once per provider.
    return f"""SELECT {columns}
              FROM {source_sql}
             WHERE (SELECT COUNT(*) FROM {scope_name}) > :radius * {_NPI_LOOKUPS_PER_MILE}
               AND {predicates}
            UNION ALL
            SELECT {columns}
              FROM {scope_name} AS named
             CROSS JOIN LATERAL (
                SELECT *
                  FROM {source_sql}
                 WHERE a.npi = named.npi
                   AND a.address_score >= {DEFAULT_MIN_ADDRESS_SCORE}
                OFFSET 0
             ) AS a
             WHERE (SELECT COUNT(*) FROM {scope_name}) <= :radius * {_NPI_LOOKUPS_PER_MILE}
               AND {predicates}"""


def _inline_plan_full_join_count_sql(
    *,
    total_expr: str,
    local_cols: str,
    inner_cols: str,
    search_table_sql: str,
    join_sql: str,
    plan_member_sql: str,
    predicates: str,
    deferred_exists: str,
) -> str:
    """Build parallel-safe inline plan FULL JOIN count SQL without CTE materialization barriers."""
    return f"""SELECT {total_expr} AS total_count
  FROM (
      SELECT {local_cols}, plan_members.npi AS _scope_npi
        FROM (
            SELECT {inner_cols}
              FROM {search_table_sql} AS a{join_sql}
             WHERE EXISTS (SELECT 1 FROM ({plan_member_sql}) AS _plan_probe WHERE _plan_probe.npi IS NOT NULL)
               AND {predicates}
        ) AS local_a
   FULL JOIN (
        SELECT DISTINCT npi FROM ({plan_member_sql}) AS _plan_scope WHERE npi IS NOT NULL
   ) AS plan_members
          ON plan_members.npi = local_a.npi
  ) AS a
 WHERE a.npi IS NOT NULL
   AND a._scope_npi IS NOT NULL{deferred_exists};"""


def projected_full_join_count_sql(
    nearby: Any,
    *,
    taxonomy_where: str,
    bbox_clause: str,
    total_expr: str,
    search_geo_predicates,
    search_npi_source,
) -> str:
    """Count plan- or name-scoped projected offices via a hash-forced FULL JOIN."""
    scope_cte, scope_name, local_extra, deferred_exists, clears_ilike = search_scope_cte(nearby)
    scoped_nearby = replace(
        nearby,
        extra_clause=local_extra,
        ilike_clause="" if clears_ilike else nearby.ilike_clause,
        plan_member_sql=None,
    )
    predicates = search_geo_predicates(scoped_nearby, taxonomy_where) + ("\n   " + bbox_clause if bbox_clause else "")
    needs_location_key = _needs_deferred_location_key(deferred_exists)
    local_cols = (
        "local_a.npi, local_a.address_key, local_a.shares_identity, local_a.location_key"
        if needs_location_key
        else "local_a.npi, local_a.address_key, local_a.shares_identity"
    )
    inner_cols = (
        "a.npi, a.address_key, a.shares_identity, a.location_key"
        if needs_location_key
        else "a.npi, a.address_key, a.shares_identity"
    )
    join_sql = search_npi_source(scoped_nearby)[1]
    if needs_location_key and scope_name == "plan_members" and nearby.plan_member_sql:
        return _inline_plan_full_join_count_sql(
            total_expr=total_expr,
            local_cols=local_cols,
            inner_cols=inner_cols,
            search_table_sql=nearby.search_table_sql,
            join_sql=join_sql,
            plan_member_sql=nearby.plan_member_sql,
            predicates=predicates,
            deferred_exists=deferred_exists,
        )
    source_sql = f"{nearby.search_table_sql} AS a{join_sql}"
    radius_rows = _radius_rows_sql(nearby, scope_name, inner_cols, source_sql, predicates)
    return f"""WITH {scope_cte}
SELECT {total_expr} AS total_count
  FROM (
      SELECT {local_cols}, {scope_name}.npi AS _scope_npi
        FROM (
            {radius_rows}
        ) AS local_a
   FULL JOIN {scope_name}
          ON {scope_name}.npi = local_a.npi
      OFFSET 0
  ) AS a
 WHERE a.npi IS NOT NULL
   AND a._scope_npi IS NOT NULL{deferred_exists};"""


def projected_full_join_page_sql(
    nearby: Any,
    scope: tuple[str, str, str, str],
    *,
    taxonomy_where: str,
    search_geo_predicates,
    hydrated_geo_cte,
) -> str:
    """Build a name-filtered projected first page, with the total, via a hash-forced FULL JOIN."""
    scope_cte, scope_name, local_extra, deferred_exists = scope
    scoped_nearby = replace(nearby, extra_clause=local_extra, ilike_clause="", plan_member_sql=None)
    predicates = search_geo_predicates(scoped_nearby, taxonomy_where)
    page_columns = "a.npi, a.address_key, a.location_key, a.type, a.geo, a.shares_identity"
    radius_rows = _radius_rows_sql(nearby, scope_name, page_columns, f"{nearby.search_table_sql} AS a", predicates)
    return f"""WITH {scope_cte},
named_geo AS MATERIALIZED (
    SELECT a.*
      FROM (
          SELECT local_a.*, {scope_name}.npi AS _scope_npi
            FROM (
            {radius_rows}
            ) AS local_a
       FULL JOIN {scope_name}
              ON {scope_name}.npi = local_a.npi
          OFFSET 0
      ) AS a
     WHERE a.npi IS NOT NULL
       AND a._scope_npi IS NOT NULL{deferred_exists}
),
page_geo AS MATERIALIZED (
    SELECT a.npi AS npi_code, a.address_key, a.location_key AS _geo_address_location_key,
           a.geo <-> {_GEO_CENTER} AS cursor_distance_meters
      FROM named_geo AS a
     ORDER BY a.geo <-> {_GEO_CENTER},
              a.npi, a.address_key,
              CASE a.type WHEN 'primary' THEN 0 WHEN 'practice' THEN 1 WHEN 'site' THEN 2 WHEN 'secondary' THEN 3 ELSE 9 END,
              a.location_key
     LIMIT :limit
),
{hydrated_geo_cte(None, nearby, include_position=False)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display,
       (SELECT {PROJECTED_TOTAL_SQL} FROM named_geo AS a) AS _geo_total
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo.cursor_distance_meters, hydrated_geo.npi_code, hydrated_geo.address_key,
          CASE hydrated_geo.type WHEN 'primary' THEN 0 WHEN 'practice' THEN 1 WHEN 'site' THEN 2 WHEN 'secondary' THEN 3 ELSE 9 END,
          hydrated_geo.location_key;"""


def projected_full_join_eligible_cte(
    nearby: Any,
    scope: tuple[str, str, str],
    *,
    relation_name: str,
    geo_source: str,
    filters: str,
    radius: str,
    row_keys: tuple[str, ...],
    tiebreaker: str,
) -> str:
    """Build the eligible-geo CTE with a hash-forced FULL JOIN on provider_geo_search."""
    scope_cte, scope_name, deferred_exists = scope
    address_key_columns = ",\n           ".join(f"a.{column} AS _geo_address_{column}" for column in row_keys)
    projected_columns = tuple(dict.fromkeys(("npi", "address_key", "geo", "type", *row_keys)))
    local_columns = ", ".join(f"a.{column}" for column in projected_columns)
    joined_columns = ", ".join(f"local_a.{column}" for column in projected_columns)
    predicates = f"ST_DWithin(a.geo, {_GEO_CENTER}, {radius}){filters}"
    radius_rows = _radius_rows_sql(nearby, scope_name, local_columns, geo_source, predicates)
    return f"""{scope_cte},
{relation_name} AS MATERIALIZED (
    SELECT DISTINCT ON (a.npi, a.address_key)
           a.npi AS npi_code,
           a.address_key,
           a.geo <-> {_GEO_CENTER} AS cursor_distance_meters,
           {address_key_columns}
      FROM (
          SELECT {joined_columns}, {scope_name}.npi AS _scope_npi
            FROM (
            {radius_rows}
            ) AS local_a
       FULL JOIN {scope_name}
              ON {scope_name}.npi = local_a.npi
          OFFSET 0
      ) AS a
     WHERE a.npi IS NOT NULL
       AND a._scope_npi IS NOT NULL{deferred_exists}
     ORDER BY a.npi ASC,
              a.address_key ASC,
              a.geo <-> {_GEO_CENTER} ASC,
              CASE a.type
                  WHEN 'primary' THEN 0
                  WHEN 'practice' THEN 1
                  WHEN 'site' THEN 2
                  WHEN 'secondary' THEN 3
                  ELSE 9
              END ASC,
              {tiebreaker}
)"""


def _procedure_filter_clause(
    relation: str,
    parameter_name: str,
    *,
    filter_year: int | None,
    has_array: bool,
    has_table: bool,
) -> str:
    array_clause = f"a.procedures_array @> ARRAY[:{parameter_name}]::INTEGER[]"
    year_clause = " AND pp.year = :filter_year" if filter_year is not None else ""
    exists_clause = (
        f"EXISTS (SELECT 1 FROM {relation} AS pp "
        f"WHERE pp.npi = a.npi AND pp.procedure_code = :{parameter_name}{year_clause})"
    )
    if has_array:
        return f"({array_clause} OR {exists_clause})" if has_table else array_clause
    return exists_clause if has_table else "1=0"


def _medication_filter_clause(
    relation: str,
    parameter_name: str,
    *,
    filter_year: int | None,
    has_array: bool,
    has_table: bool,
) -> str:
    array_clause = f"a.medications_array @> ARRAY[:{parameter_name}]::INTEGER[]"
    year_clause = "AND pr.year = :filter_year " if filter_year is not None else ""
    exists_clause = (
        f"EXISTS (SELECT 1 FROM {relation} AS pr WHERE pr.npi = a.npi "
        f"AND pr.rx_code_system = 'HP_RX_CODE' {year_clause}"
        f"AND CASE WHEN pr.rx_code ~ '^-?[0-9]+$' THEN pr.rx_code::INTEGER END = :{parameter_name})"
    )
    if has_array:
        return f"({array_clause} OR {exists_clause})" if has_table else array_clause
    return exists_clause if has_table else "1=0"


def nearby_claims_code_filters(
    *,
    procedure_codes: Sequence[int],
    medication_codes: Sequence[int],
    filter_year: int | None,
    capabilities_by_name: Mapping[str, Any],
    is_verified_reader: bool,
) -> tuple[list[str], dict[str, int]]:
    """Build procedure and medication filter clauses and parameter bindings for nearby search."""
    from api.network_read_execution import qualified_relation_sql

    clauses: list[str] = []
    parameters_by_name: dict[str, int] = {}
    if filter_year is not None and (procedure_codes or medication_codes):
        parameters_by_name["filter_year"] = int(filter_year)
    pp_relation = (
        qualified_relation_sql("mrf", "pricing_provider_procedure")
        if is_verified_reader
        else "mrf.pricing_provider_procedure"
    )
    pr_relation = (
        qualified_relation_sql("mrf", "pricing_provider_prescription")
        if is_verified_reader
        else "mrf.pricing_provider_prescription"
    )
    for index, code in enumerate(procedure_codes):
        parameter_name = f"procedure_code_{index}"
        parameters_by_name[parameter_name] = int(code)
        clauses.append(
            _procedure_filter_clause(
                pp_relation,
                parameter_name,
                filter_year=filter_year,
                has_array=bool(capabilities_by_name.get("npi_procedures_array_available", True)),
                has_table=bool(capabilities_by_name.get("pricing_provider_procedure_available", False)),
            )
        )
    for index, code in enumerate(medication_codes):
        parameter_name = f"medication_code_{index}"
        parameters_by_name[parameter_name] = int(code)
        clauses.append(
            _medication_filter_clause(
                pr_relation,
                parameter_name,
                filter_year=filter_year,
                has_array=bool(capabilities_by_name.get("npi_medications_array_available", True)),
                has_table=bool(capabilities_by_name.get("pricing_provider_prescription_available", False)),
            )
        )
    return clauses, parameters_by_name

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Materialized plan-scope and name-scope SQL builders for provider_geo_search reads."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any

from sqlalchemy import text

from api.provider_geo_office import (
    OfficeEligibleCteSpec,
    nearby_identity_column,
    nearby_office_member_tie_order,
    nearby_office_page_columns,
    nearby_projected_total_sql,
    nearby_shares_column,
    render_office_eligible_cte_sql,
)
from process.provider_geo_search import DEFAULT_MIN_ADDRESS_SCORE

_PROVIDER_COLUMN = re.compile(r"(?<![\w.])d\s*\.")
_SEARCH_ADDRESS_COLUMN = re.compile(r"(?<![\w.])a\s*\.\s*([a-z_][a-z0-9_]*)", re.IGNORECASE)
_MIN_ADDRESS_SCORE = re.compile(r"(?<![\w.])a\.address_score >= (\d+)")
# A wider radius holds more rows to scan, so it pays to look up more matched names instead.
_NPI_LOOKUPS_PER_MILE = 2_000.0
_MAX_NAME_LOOKUP_NPIS = 5_000
_MAX_TAXONOMY_NAME_LOOKUP_NPIS = 2_000
_MAX_NETWORK_NAME_PROBE_NPIS = 5_000
_MAX_FALLBACK_NAME_PROBE_NPIS = 2_000
# Beyond this local radius row count, a trigram scan on mrf.npi + hash join beats per-NPI PK probes.
_LOCAL_PK_PROBE_MAX_ROWS = 20_000
PROJECTED_TOTAL_SQL = (
    "COUNT(*) FILTER (WHERE NOT a.shares_identity) "
    "+ COUNT(DISTINCT (a.npi, a.address_key)) FILTER (WHERE a.shares_identity)"
)
_GEO_CENTER = "Geography(ST_MakePoint(CAST(:in_long AS double precision), CAST(:in_lat AS double precision)))"
_TYPE_ORDER = "CASE {alias}.type WHEN 'primary' THEN 0 WHEN 'practice' THEN 1 WHEN 'site' THEN 2 WHEN 'secondary' THEN 3 ELSE 9 END"
_NPI_INDEX_COVERED_COLUMNS = frozenset(
    {
        "npi",
        "geo",
        "address_key",
        "location_key",
        "type",
        "zip5",
        "zip5_valid",
        "state_name",
        "lat",
        "long",
        "address_precision",
        "shares_identity",
        "entity_type_code",
        "address_score",
        "office_key",
        "shares_office",
    }
)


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


def can_lookup_name_npis(nearby: Any) -> bool:
    """Return whether selective name matches can probe provider_geo_search via its NPI index."""
    min_score = _MIN_ADDRESS_SCORE.search(nearby.search_extra_clause)
    return nearby.search_has_npi_index and min_score is not None and int(min_score[1]) >= DEFAULT_MIN_ADDRESS_SCORE


def _max_lookup_cap(nearby: Any | None = None, *, use_taxonomy_filter: bool = False) -> int:
    has_taxonomy = use_taxonomy_filter or bool(nearby is not None and getattr(nearby, "use_taxonomy_filter", False))
    return _MAX_TAXONOMY_NAME_LOOKUP_NPIS if has_taxonomy else _MAX_NAME_LOOKUP_NPIS


def name_probe_cap(radius: float, *, use_taxonomy_filter: bool = False) -> int:
    """Return the maximum matched-NPI count that uses direct NPI lookups for this radius."""
    return min(
        max(int(float(radius) * _NPI_LOOKUPS_PER_MILE), 0), _max_lookup_cap(use_taxonomy_filter=use_taxonomy_filter)
    )


def _name_lookup_cap_sql(nearby: Any | None = None) -> str:
    return f"LEAST(:radius * {_NPI_LOOKUPS_PER_MILE}, {_max_lookup_cap(nearby)}.0)"


def _name_probe_limit_sql(nearby: Any | None = None) -> str:
    return (
        f"CAST(FLOOR(LEAST(GREATEST(:radius * {_NPI_LOOKUPS_PER_MILE}, 0.0), "
        f"{_max_lookup_cap(nearby)}.0)) AS integer) + 1"
    )


def extract_probe_npis(probe_entries: Sequence[Any]) -> list[int]:
    """Extract integer NPIs from bounded probe query result rows."""
    return [
        int(entry._mapping["npi"]) if hasattr(entry, "_mapping") and "npi" in entry._mapping else int(entry[0])
        for entry in probe_entries
    ]


def unscoped_name_scope(nearby: Any) -> tuple[str, str, bool] | None:
    """Return local filters, deferred EXISTS, and capped-probe eligibility for unscoped name geo reads."""
    if not nearby.search_provider_facts or not nearby.ilike_clause:
        return None
    stripped_extra, has_plan = strip_plan_membership_clause(nearby.search_extra_clause, nearby.plan_member_sql)
    if has_plan or _PROVIDER_COLUMN.search(stripped_extra):
        return None
    local_extra, deferred_exists = split_deferred_npi_exists(stripped_extra)
    use_capped_probe = bool(nearby.name_has_trigram and can_lookup_name_npis(nearby))
    return local_extra, deferred_exists, use_capped_probe


def search_scope_cte(nearby: Any) -> tuple[str, str, str, str, bool]:
    """Build a materialized plan-scope (or plan+name) NPI CTE for provider_geo_search queries."""
    if not nearby.search_provider_facts:
        return "", "", nearby.search_extra_clause, "", False
    stripped_extra, has_plan = strip_plan_membership_clause(nearby.search_extra_clause, nearby.plan_member_sql)
    if not has_plan:
        return "", "", nearby.search_extra_clause, "", False
    local_extra, deferred_exists = split_deferred_npi_exists(stripped_extra)
    can_materialize_name = bool(nearby.ilike_clause) and not _PROVIDER_COLUMN.search(stripped_extra)
    if can_materialize_name:
        cte_sql = (
            "matched_npis AS MATERIALIZED (\n"
            "    SELECT DISTINCT d.npi\n"
            f"      FROM ({nearby.plan_member_sql}) AS _plan_scope\n"
            "      JOIN mrf.npi AS d ON d.npi = _plan_scope.npi\n"
            f"     WHERE TRUE{nearby.ilike_clause}\n"
            ")"
        )
        return cte_sql, "matched_npis", local_extra, deferred_exists, True
    cte_sql = (
        "plan_members AS MATERIALIZED (\n"
        f"    SELECT DISTINCT npi FROM ({nearby.plan_member_sql}) AS _plan_scope WHERE npi IS NOT NULL\n"
        ")"
    )
    return cte_sql, "plan_members", local_extra, deferred_exists, False


def _radius_rows_sql(nearby: Any, scope_name: str, columns: str, source_sql: str, predicates: str) -> str:
    """Read the rows in the radius, or only those of the matched providers when few NPIs match."""
    min_score = _MIN_ADDRESS_SCORE.search(nearby.search_extra_clause)
    can_look_up = (
        nearby.search_has_npi_index
        and scope_name in {"matched_npis", "plan_members"}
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
    cap_sql = _name_lookup_cap_sql(nearby)
    over_cap_sql = f"EXISTS (SELECT 1 FROM {scope_name} OFFSET CAST(FLOOR({cap_sql}) AS bigint) LIMIT 1)"
    lateral_cols = ", ".join(
        f"a.{col}"
        for col in dict.fromkeys(col.lower() for col in _SEARCH_ADDRESS_COLUMN.findall(f"{columns} {predicates}"))
    )
    return f"""SELECT {columns}
              FROM {source_sql}
             WHERE {over_cap_sql}
               AND {predicates}
            UNION ALL
            SELECT {columns}
              FROM {scope_name} AS named
             CROSS JOIN LATERAL (
                SELECT {lateral_cols}
                  FROM {source_sql}
                 WHERE a.npi = named.npi
                   AND a.address_score >= {DEFAULT_MIN_ADDRESS_SCORE}
                OFFSET 0
             ) AS a
             WHERE NOT {over_cap_sql}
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
    id_col = nearby_identity_column(nearby)
    shares_col = nearby_shares_column(nearby)
    local_cols = (
        f"local_a.npi, local_a.{id_col}, local_a.{shares_col}, local_a.location_key"
        if needs_location_key
        else f"local_a.npi, local_a.{id_col}, local_a.{shares_col}"
    )
    inner_cols = (
        f"a.npi, a.{id_col}, a.{shares_col}, a.location_key"
        if needs_location_key
        else f"a.npi, a.{id_col}, a.{shares_col}"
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
    score_col = ", a.address_score" if nearby.search_has_address_score else ""
    id_col = nearby_identity_column(nearby)
    shares_col = nearby_shares_column(nearby)
    office_cols = ", a.office_key" if getattr(nearby, "use_office_identity", False) else ""
    page_columns = f"a.npi, a.address_key, a.location_key, a.type, a.geo, a.{shares_col}{score_col}{office_cols}"
    office_tie_order = nearby_office_member_tie_order(nearby, alias="a")
    office_page_cols = nearby_office_page_columns(nearby, alias="a")
    score_order = "a.address_score DESC NULLS LAST,\n              " if nearby.search_has_address_score else ""
    total_sql = nearby_projected_total_sql(nearby)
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
    SELECT pg_rows.*,
           ROW_NUMBER() OVER () AS _geo_page_position
      FROM (
          SELECT a.npi AS npi_code, a.address_key, a.location_key AS _geo_address_location_key,
                 a.geo <-> {_GEO_CENTER} AS cursor_distance_meters{office_page_cols}
            FROM named_geo AS a
           ORDER BY a.geo <-> {_GEO_CENTER},
                    a.npi, a.{id_col},
                    {office_tie_order}{score_order}CASE a.type WHEN 'primary' THEN 0 WHEN 'practice' THEN 1 WHEN 'site' THEN 2 WHEN 'secondary' THEN 3 ELSE 9 END,
                    a.location_key
           LIMIT :limit
      ) AS pg_rows
),
{hydrated_geo_cte(None, nearby, include_position=True)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display,
       (SELECT {total_sql} FROM named_geo AS a) AS _geo_total
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC, hydrated_geo.npi_code ASC, hydrated_geo.address_key ASC;"""


def _eligible_projected_columns(nearby: Any, row_keys: tuple[str, ...]) -> tuple[str, ...]:
    score_cols = ("address_score",) if nearby.search_has_address_score else ()
    office_cols = ("office_key", "shares_office") if getattr(nearby, "use_office_identity", False) else ()
    return tuple(dict.fromkeys(("npi", "address_key", "geo", "type", *score_cols, *office_cols, *row_keys)))


def _full_join_scope_from_where(
    nearby: Any,
    scope: tuple[str, str, str],
    *,
    geo_source: str,
    filters: str,
    radius: str,
    row_keys: tuple[str, ...],
) -> tuple[str, str, str]:
    scope_cte, scope_name, deferred_exists = scope
    projected_columns = _eligible_projected_columns(nearby, row_keys)
    local_columns = ", ".join(f"a.{column}" for column in projected_columns)
    joined_columns = ", ".join(f"local_a.{column}" for column in projected_columns)
    predicates = f"ST_DWithin(a.geo, {_GEO_CENTER}, {radius}){filters}"
    radius_rows = _radius_rows_sql(nearby, scope_name, local_columns, geo_source, predicates)
    joined_from = (
        f"(\n          SELECT {joined_columns}, {scope_name}.npi AS _scope_npi\n"
        f"            FROM (\n            {radius_rows}\n            ) AS local_a\n"
        f"       FULL JOIN {scope_name}\n              ON {scope_name}.npi = local_a.npi\n"
        "          OFFSET 0\n      ) AS a"
    )
    where_sql = f"a.npi IS NOT NULL\n       AND a._scope_npi IS NOT NULL{deferred_exists}"
    return scope_cte, joined_from, where_sql


def projected_full_join_raw_geo_cte(
    nearby: Any,
    scope: tuple[str, str, str],
    *,
    relation_name: str,
    geo_source: str,
    filters: str,
    radius: str,
    row_keys: tuple[str, ...],
) -> str:
    """Build an uncollapsed eligible-geo CTE with a hash-forced FULL JOIN on provider_geo_search."""
    from api.provider_geo_import_sql import RawGeoCteSpec, render_raw_geo_cte_sql

    scope_cte, joined_from, where_sql = _full_join_scope_from_where(
        nearby, scope, geo_source=geo_source, filters=filters, radius=radius, row_keys=row_keys
    )
    score_expr = "a.address_score" if nearby.search_has_address_score else None
    return render_raw_geo_cte_sql(
        RawGeoCteSpec(
            nearby=nearby,
            preceding_ctes=f"{scope_cte},\n",
            relation_name=relation_name,
            npi_column="a.npi",
            geography="a.geo",
            from_sql=joined_from,
            where_sql=where_sql,
            row_keys=row_keys,
            score_expr=score_expr,
            calibrated_score_expr=score_expr,
        )
    )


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
    scope_cte, joined_from, where_sql = _full_join_scope_from_where(
        nearby, scope, geo_source=geo_source, filters=filters, radius=radius, row_keys=row_keys
    )
    score_expr = "a.address_score" if nearby.search_has_address_score else None
    office_page_cols = nearby_office_page_columns(nearby, alias="a")
    if getattr(nearby, "use_office_identity", False):
        return render_office_eligible_cte_sql(
            OfficeEligibleCteSpec(
                f"{scope_cte},\n",
                relation_name,
                "a.npi",
                "a.geo",
                _GEO_CENTER,
                joined_from,
                where_sql,
                row_keys,
                office_page_cols,
                score_expr,
                score_expr,
            )
        )
    address_key_columns = ",\n           ".join(f"a.{column} AS _geo_address_{column}" for column in row_keys)
    id_col = nearby_identity_column(nearby)
    score_order = "a.address_score DESC NULLS LAST,\n              " if nearby.search_has_address_score else ""
    return f"""{scope_cte},
{relation_name} AS MATERIALIZED (
    SELECT DISTINCT ON (a.npi, a.{id_col})
           a.npi AS npi_code, a.address_key, a.geo <-> {_GEO_CENTER} AS cursor_distance_meters,
           {address_key_columns}{office_page_cols}
      FROM {joined_from}
     WHERE {where_sql}
     ORDER BY a.npi ASC, a.{id_col} ASC, a.geo <-> {_GEO_CENTER} ASC,
              {nearby_office_member_tie_order(nearby, alias="a")}{score_order}{_TYPE_ORDER.format(alias="a")} ASC, {tiebreaker}
)"""


def _local_matched_ctes(nearby: Any, *, columns: str, predicates: str, gate_sql: str = "") -> str:
    """Scan local projected rows in the radius, then match NPIs by PK probes or trigram hash join."""
    if not nearby.name_has_trigram:
        return f"""local_rows AS MATERIALIZED (
    SELECT {columns}
      FROM {nearby.search_table_sql} AS a
     WHERE {gate_sql}{predicates}
),
local_matched AS MATERIALIZED (
    SELECT u.npi
      FROM (SELECT DISTINCT npi FROM local_rows) AS u
     WHERE EXISTS (
         SELECT 1
           FROM mrf.npi AS d
          WHERE d.npi = u.npi{nearby.ilike_clause}
         OFFSET 0
     )
)"""
    return f"""local_rows AS MATERIALIZED (
    SELECT {columns}
      FROM {nearby.search_table_sql} AS a
     WHERE {gate_sql}{predicates}
),
local_row_count AS MATERIALIZED (
    SELECT COUNT(*) AS row_count FROM local_rows
),
local_matched AS MATERIALIZED (
    SELECT u.npi
      FROM (
          SELECT DISTINCT npi
            FROM local_rows
           WHERE (SELECT row_count FROM local_row_count) <= {_LOCAL_PK_PROBE_MAX_ROWS}
      ) AS u
     WHERE EXISTS (
         SELECT 1
           FROM mrf.npi AS d
          WHERE d.npi = u.npi{nearby.ilike_clause}
         OFFSET 0
     )
    UNION ALL
    SELECT d.npi
      FROM mrf.npi AS d
     WHERE (SELECT row_count FROM local_row_count) > {_LOCAL_PK_PROBE_MAX_ROWS}{nearby.ilike_clause}
)"""


def _npi_lookup_projection(columns: str, predicates: str, deferred_exists: str) -> str:
    """Select only covered npi_def45 columns when possible so Postgres can use an Index Only Scan."""
    referenced_columns = {
        col.lower()
        for fragment in (columns, predicates, deferred_exists)
        for col in _SEARCH_ADDRESS_COLUMN.findall(fragment)
    }
    if referenced_columns and referenced_columns <= _NPI_INDEX_COVERED_COLUMNS:
        return ", ".join(f"a.{col}" for col in sorted(referenced_columns))
    return "*"


def _npi_lookup_predicates(
    scoped_nearby: Any,
    predicates: str,
    *,
    taxonomy_where: str | None = None,
    bbox_clause: str = "",
    search_geo_predicates=None,
) -> str:
    """Keep covered zip5_valid predicates in npi_def45 lookups so ZCTA subqueries are avoided."""
    _ = (scoped_nearby, taxonomy_where, bbox_clause, search_geo_predicates)
    return predicates


def _unscoped_name_source_ctes(
    nearby: Any,
    *,
    columns: str,
    predicates: str,
    lookup_predicates: str,
    deferred_exists: str,
    use_capped_probe: bool,
) -> tuple[str, str]:
    """Build bounded CTEs and FROM SQL for unscoped name-filtered provider_geo_search queries."""
    if not use_capped_probe:
        ctes = _local_matched_ctes(nearby, columns=columns, predicates=predicates)
        from_sql = "local_rows AS a\n      JOIN local_matched AS matched_local ON matched_local.npi = a.npi"
        return ctes, from_sql
    cap_sql = _name_lookup_cap_sql(nearby)
    probe_limit_sql = _name_probe_limit_sql(nearby)
    lookup_projection = _npi_lookup_projection(columns, lookup_predicates, deferred_exists)
    ctes = (
        "matched_npis AS MATERIALIZED (\n"
        f"    SELECT d.npi FROM mrf.npi AS d WHERE TRUE{nearby.ilike_clause}\n"
        f"     LIMIT {probe_limit_sql}\n"
        "),\n"
        + _local_matched_ctes(
            nearby,
            columns=columns,
            predicates=predicates,
            gate_sql=f"(SELECT COUNT(*) FROM matched_npis) > {cap_sql}\n       AND ",
        )
    )
    from_sql = f"""(
          SELECT {columns}
            FROM matched_npis AS named
           CROSS JOIN LATERAL (
              SELECT {lookup_projection}
                FROM {nearby.search_table_sql} AS a
               WHERE a.npi = named.npi
                 AND a.address_score >= {DEFAULT_MIN_ADDRESS_SCORE}
              OFFSET 0
           ) AS a
           WHERE (SELECT COUNT(*) FROM matched_npis) <= {cap_sql}
             AND {lookup_predicates}
          UNION ALL
          SELECT local_a.*
            FROM local_rows AS local_a
            JOIN local_matched AS matched_local
              ON matched_local.npi = local_a.npi
      ) AS a"""
    return ctes, from_sql


def name_probe_sql(nearby: Any, *, provider_predicates: str | None = None) -> str:
    """Return a bounded probe of nationwide NPIs matching the name filter."""
    predicates = nearby.ilike_clause if provider_predicates is None else provider_predicates
    return f"SELECT d.npi FROM mrf.npi AS d WHERE TRUE{predicates} LIMIT :_name_probe_limit"


async def fetch_unscoped_name_page(
    connection,
    nearby: Any,
    batch_parameters_by_name: Mapping[str, Any],
    *,
    taxonomy_where: str,
    search_geo_predicates,
    hydrated_geo_cte,
    nearest_first_pages,
) -> Sequence[Any] | None:
    """Serve an uncounted first page for unscoped name search without scanning all nationwide NPIs."""
    scope = unscoped_name_scope(nearby)
    if scope is None or nearby.include_total:
        return None
    _local_extra, _deferred_exists, use_capped_probe = scope
    if nearby.name_has_trigram:
        cap = (
            name_probe_cap(float(batch_parameters_by_name["radius"]), use_taxonomy_filter=nearby.use_taxonomy_filter)
            if use_capped_probe
            else 0
        )
        probe_limit = cap + 1 if use_capped_probe else 1
        probe_entries = await connection.all(
            text(name_probe_sql(nearby)),
            **batch_parameters_by_name,
            _name_probe_limit=probe_limit,
        )
        if not probe_entries:
            return []
        if use_capped_probe and len(probe_entries) <= cap:
            probed_sql = projected_probed_name_page_sql(
                nearby,
                scope,
                taxonomy_where=taxonomy_where,
                search_geo_predicates=search_geo_predicates,
                hydrated_geo_cte=hydrated_geo_cte,
            )
            matched_ids = extract_probe_npis(probe_entries)
            return await connection.all(text(probed_sql), **batch_parameters_by_name, _probe_matched_npis=matched_ids)
        broad_sql = projected_unscoped_name_page_sql(
            nearby,
            scope,
            taxonomy_where=taxonomy_where,
            search_geo_predicates=search_geo_predicates,
            hydrated_geo_cte=hydrated_geo_cte,
            include_total=False,
            use_capped_probe_override=False,
        )
        return await connection.all(text(broad_sql), **batch_parameters_by_name)
    knn_sql = projected_knn_name_page_sql(
        nearby,
        scope,
        taxonomy_where=taxonomy_where,
        search_geo_predicates=search_geo_predicates,
        hydrated_geo_cte=hydrated_geo_cte,
    )
    async with nearest_first_pages(connection, True):
        return await connection.all(text(knn_sql), **batch_parameters_by_name)


def projected_unscoped_name_count_sql(
    nearby: Any,
    scope: tuple[str, str, bool],
    *,
    taxonomy_where: str,
    bbox_clause: str,
    total_expr: str,
    search_geo_predicates,
) -> str:
    """Count unscoped name-filtered projected offices without an unbounded nationwide NPI scan."""
    local_extra, deferred_exists, use_capped_probe = scope
    scoped_nearby = replace(nearby, extra_clause=local_extra, ilike_clause="", plan_member_sql=None)
    predicates = search_geo_predicates(scoped_nearby, taxonomy_where) + ("\n   " + bbox_clause if bbox_clause else "")
    lookup_predicates = _npi_lookup_predicates(
        scoped_nearby,
        predicates,
        taxonomy_where=taxonomy_where,
        bbox_clause=bbox_clause,
        search_geo_predicates=search_geo_predicates,
    )
    id_col = nearby_identity_column(nearby)
    shares_col = nearby_shares_column(nearby)
    inner_cols = (
        f"a.npi, a.{id_col}, a.{shares_col}, a.location_key"
        if _needs_deferred_location_key(deferred_exists)
        else f"a.npi, a.{id_col}, a.{shares_col}"
    )
    ctes, from_sql = _unscoped_name_source_ctes(
        nearby,
        columns=inner_cols,
        predicates=predicates,
        lookup_predicates=lookup_predicates,
        deferred_exists=deferred_exists,
        use_capped_probe=use_capped_probe,
    )
    return f"""WITH {ctes}
SELECT {total_expr} AS total_count
  FROM {from_sql}
 WHERE TRUE{deferred_exists};"""


def _projected_name_page_spec(nearby: Any) -> tuple[str, str, str, str, str, str]:
    score_col = ", a.address_score" if nearby.search_has_address_score else ""
    id_col = nearby_identity_column(nearby)
    shares_col = nearby_shares_column(nearby)
    office_cols = ", a.office_key" if getattr(nearby, "use_office_identity", False) else ""
    page_columns = f"a.npi, a.address_key, a.location_key, a.type, a.geo, a.{shares_col}{score_col}{office_cols}"
    office_tie_order = nearby_office_member_tie_order(nearby, alias="a")
    office_page_cols = nearby_office_page_columns(nearby, alias="a")
    score_order = "a.address_score DESC NULLS LAST,\n                    " if nearby.search_has_address_score else ""
    return id_col, page_columns, office_tie_order, office_page_cols, score_order, nearby_projected_total_sql(nearby)


def projected_unscoped_name_page_sql(
    nearby: Any,
    scope: tuple[str, str, bool],
    *,
    taxonomy_where: str,
    search_geo_predicates,
    hydrated_geo_cte,
    include_total: bool = True,
    use_capped_probe_override: bool | None = None,
) -> str:
    """Build an unscoped name-filtered projected first page with optional exact total."""
    local_extra, deferred_exists, use_capped_probe = scope
    effective_capped_probe = use_capped_probe if use_capped_probe_override is None else use_capped_probe_override
    scoped_nearby = replace(nearby, extra_clause=local_extra, ilike_clause="", plan_member_sql=None)
    predicates = search_geo_predicates(scoped_nearby, taxonomy_where)
    lookup_predicates = _npi_lookup_predicates(
        scoped_nearby,
        predicates,
        taxonomy_where=taxonomy_where,
        search_geo_predicates=search_geo_predicates,
    )
    id_col, page_columns, office_tie_order, office_page_cols, score_order, total_sql = _projected_name_page_spec(nearby)
    ctes, from_sql = _unscoped_name_source_ctes(
        nearby,
        columns=page_columns,
        predicates=predicates,
        lookup_predicates=lookup_predicates,
        deferred_exists=deferred_exists,
        use_capped_probe=effective_capped_probe,
    )
    total_select = f",\n       (SELECT {total_sql} FROM named_geo AS a) AS _geo_total" if include_total else ""
    return f"""WITH {ctes},
named_geo AS MATERIALIZED (
    SELECT a.*
      FROM {from_sql}
     WHERE TRUE{deferred_exists}
),
page_geo AS MATERIALIZED (
    SELECT pg_rows.*,
           ROW_NUMBER() OVER () AS _geo_page_position
      FROM (
          SELECT a.npi AS npi_code, a.address_key, a.location_key AS _geo_address_location_key,
                 a.geo <-> {_GEO_CENTER} AS cursor_distance_meters{office_page_cols}
            FROM named_geo AS a
           ORDER BY a.geo <-> {_GEO_CENTER},
                    a.npi, a.{id_col},
                    {office_tie_order}{score_order}{_TYPE_ORDER.format(alias="a")},
                    a.location_key
           LIMIT :limit
      ) AS pg_rows
),
{hydrated_geo_cte(None, nearby, include_position=True)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display{total_select}
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC, hydrated_geo.npi_code ASC, hydrated_geo.address_key ASC;"""


def projected_knn_name_page_sql(
    nearby: Any,
    scope: tuple[str, str, bool],
    *,
    taxonomy_where: str,
    search_geo_predicates,
    hydrated_geo_cte,
) -> str:
    """Build an uncounted nearest-first KNN first page with per-NPI PK name probes."""
    local_extra, deferred_exists, _use_capped_probe = scope
    scoped_nearby = replace(nearby, extra_clause=local_extra, ilike_clause="", plan_member_sql=None)
    predicates = search_geo_predicates(scoped_nearby, taxonomy_where)
    id_col = nearby_identity_column(nearby)
    office_tie_order = nearby_office_member_tie_order(nearby, alias="a")
    office_page_cols = nearby_office_page_columns(nearby, alias="a")
    score_order = "a.address_score DESC NULLS LAST,\n                    " if nearby.search_has_address_score else ""
    return f"""WITH page_geo AS MATERIALIZED (
    SELECT pg_rows.*,
           ROW_NUMBER() OVER () AS _geo_page_position
      FROM (
          SELECT a.npi AS npi_code, a.address_key, a.location_key AS _geo_address_location_key,
                 a.geo <-> {_GEO_CENTER} AS cursor_distance_meters{office_page_cols}
            FROM {nearby.search_table_sql} AS a
           WHERE {predicates}
             AND EXISTS (
                 SELECT 1
                   FROM mrf.npi AS d
                  WHERE d.npi = a.npi{nearby.ilike_clause}
                 OFFSET 0
             ){deferred_exists}
           ORDER BY a.geo <-> {_GEO_CENTER},
                    a.npi, a.{id_col},
                    {office_tie_order}{score_order}{_TYPE_ORDER.format(alias="a")},
                    a.location_key
           LIMIT :limit
      ) AS pg_rows
),
{hydrated_geo_cte(None, nearby, include_position=True)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC, hydrated_geo.npi_code ASC, hydrated_geo.address_key ASC;"""


def projected_probed_name_page_sql(
    nearby: Any,
    scope: tuple[str, str, bool],
    *,
    taxonomy_where: str,
    search_geo_predicates,
    hydrated_geo_cte,
) -> str:
    """Build an uncounted first page from a selective probed NPI array via the NPI covering index."""
    local_extra, deferred_exists, _use_capped_probe = scope
    scoped_nearby = replace(nearby, extra_clause=local_extra, ilike_clause="", plan_member_sql=None)
    predicates = search_geo_predicates(scoped_nearby, taxonomy_where)
    lookup_predicates = _npi_lookup_predicates(
        scoped_nearby,
        predicates,
        taxonomy_where=taxonomy_where,
        search_geo_predicates=search_geo_predicates,
    )
    score_col = ", a.address_score" if nearby.search_has_address_score else ""
    id_col = nearby_identity_column(nearby)
    office_cols = ", a.office_key, a.shares_office" if getattr(nearby, "use_office_identity", False) else ""
    page_columns = f"a.npi, a.address_key, a.location_key, a.type, a.geo{score_col}{office_cols}"
    office_tie_order = nearby_office_member_tie_order(nearby, alias="a")
    office_page_cols = nearby_office_page_columns(nearby, alias="a")
    score_order = "a.address_score DESC NULLS LAST,\n                    " if nearby.search_has_address_score else ""
    lookup_projection = _npi_lookup_projection(page_columns, lookup_predicates, deferred_exists)
    return f"""WITH page_geo AS MATERIALIZED (
    SELECT pg_rows.*,
           ROW_NUMBER() OVER () AS _geo_page_position
      FROM (
          SELECT a.npi AS npi_code, a.address_key, a.location_key AS _geo_address_location_key,
                 a.geo <-> {_GEO_CENTER} AS cursor_distance_meters{office_page_cols}
            FROM UNNEST(CAST(:_probe_matched_npis AS bigint[])) AS named(npi)
           CROSS JOIN LATERAL (
              SELECT {lookup_projection}
                FROM {nearby.search_table_sql} AS a
               WHERE a.npi = named.npi
                 AND a.address_score >= {DEFAULT_MIN_ADDRESS_SCORE}
              OFFSET 0
           ) AS a
           WHERE {lookup_predicates}{deferred_exists}
           ORDER BY a.geo <-> {_GEO_CENTER},
                    a.npi, a.{id_col},
                    {office_tie_order}{score_order}{_TYPE_ORDER.format(alias="a")},
                    a.location_key
           LIMIT :limit
      ) AS pg_rows
),
{hydrated_geo_cte(None, nearby, include_position=True)}
SELECT hydrated_geo.*, taxonomy.*, nucc.display_name AS taxonomy_display
  FROM hydrated_geo
  LEFT JOIN mrf.npi_taxonomy AS taxonomy ON hydrated_geo.npi_code = taxonomy.npi
  LEFT JOIN mrf.nucc_taxonomy AS nucc ON nucc.code = taxonomy.healthcare_provider_taxonomy_code
 ORDER BY hydrated_geo._geo_page_position ASC, hydrated_geo.npi_code ASC, hydrated_geo.address_key ASC;"""


def projected_unscoped_name_raw_geo_cte(
    nearby: Any,
    scope: tuple[str, str, bool],
    *,
    relation_name: str,
    filters: str,
    lookup_filters: str,
    radius: str,
    row_keys: tuple[str, ...],
) -> str:
    """Build an uncollapsed eligible-geo CTE for unscoped name-filtered imported geo queries."""
    from api.provider_geo_import_sql import RawGeoCteSpec, render_raw_geo_cte_sql

    _local_extra, deferred_exists, use_capped_probe = scope
    local_columns = ", ".join(f"a.{column}" for column in _eligible_projected_columns(nearby, row_keys))
    ctes, from_sql = _unscoped_name_source_ctes(
        nearby,
        columns=local_columns,
        predicates=f"ST_DWithin(a.geo, {_GEO_CENTER}, {radius}){filters}",
        lookup_predicates=f"ST_DWithin(a.geo, {_GEO_CENTER}, {radius}){lookup_filters}",
        deferred_exists=deferred_exists,
        use_capped_probe=use_capped_probe,
    )
    score_expr = "a.address_score" if nearby.search_has_address_score else None
    return render_raw_geo_cte_sql(
        RawGeoCteSpec(
            nearby=nearby,
            preceding_ctes=f"{ctes},\n",
            relation_name=relation_name,
            npi_column="a.npi",
            geography="a.geo",
            from_sql=from_sql,
            where_sql=f"TRUE{deferred_exists}",
            row_keys=row_keys,
            score_expr=score_expr,
            calibrated_score_expr=score_expr,
        )
    )


def projected_unscoped_name_eligible_cte(
    nearby: Any,
    scope: tuple[str, str, bool],
    *,
    relation_name: str,
    filters: str,
    lookup_filters: str,
    radius: str,
    row_keys: tuple[str, ...],
    tiebreaker: str,
) -> str:
    """Build the eligible-geo CTE for unscoped name-filtered cursor and imported geo queries."""
    _local_extra, deferred_exists, use_capped_probe = scope
    local_columns = ", ".join(f"a.{column}" for column in _eligible_projected_columns(nearby, row_keys))
    ctes, from_sql = _unscoped_name_source_ctes(
        nearby,
        columns=local_columns,
        predicates=f"ST_DWithin(a.geo, {_GEO_CENTER}, {radius}){filters}",
        lookup_predicates=f"ST_DWithin(a.geo, {_GEO_CENTER}, {radius}){lookup_filters}",
        deferred_exists=deferred_exists,
        use_capped_probe=use_capped_probe,
    )
    score_expr = "a.address_score" if nearby.search_has_address_score else None
    office_page_cols = nearby_office_page_columns(nearby, alias="a")
    if getattr(nearby, "use_office_identity", False):
        return render_office_eligible_cte_sql(
            OfficeEligibleCteSpec(
                f"{ctes},\n",
                relation_name,
                "a.npi",
                "a.geo",
                _GEO_CENTER,
                from_sql,
                f"TRUE{deferred_exists}",
                row_keys,
                office_page_cols,
                score_expr,
                score_expr,
            )
        )
    address_key_columns = ",\n           ".join(f"a.{column} AS _geo_address_{column}" for column in row_keys)
    id_col = nearby_identity_column(nearby)
    score_order = "a.address_score DESC NULLS LAST,\n              " if nearby.search_has_address_score else ""
    return f"""{ctes},
{relation_name} AS MATERIALIZED (
    SELECT DISTINCT ON (a.npi, a.{id_col})
           a.npi AS npi_code, a.address_key, a.geo <-> {_GEO_CENTER} AS cursor_distance_meters,
           {address_key_columns}{office_page_cols}
      FROM {from_sql}
     WHERE TRUE{deferred_exists}
     ORDER BY a.npi ASC, a.{id_col} ASC, a.geo <-> {_GEO_CENTER} ASC,
              {nearby_office_member_tie_order(nearby, alias="a")}{score_order}{_TYPE_ORDER.format(alias="a")} ASC, {tiebreaker}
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

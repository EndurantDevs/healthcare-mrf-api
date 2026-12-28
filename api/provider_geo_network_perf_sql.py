# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Execution-stage SQL optimizations for multi-network and combined-PO geo search.

Keeps logical ``extra_clause`` strings unchanged for cursor fingerprinting while:
1. Replacing wide per-network OR / GREATEST score chains with a single
   ``intarray`` intersection ``CROSS JOIN LATERAL`` (preserving exact ``GREATEST``
   missing/NULL/negative/zero-based semantics and distinct filter vs office ID sets).
2. Isolating correlated ``type = 'site'`` ``facility_anchor`` ownership checks
   above ``Gather`` in full-radius scans so PostgreSQL uses parallel bitmap scans.
3. Sharing a bounded ``mrf.npi`` name probe across combined office + PO branches.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

_SITE_GUARD_PREFIX = "(COALESCE(a.type, '') <> 'site' OR NOT EXISTS ("
_MAX_SCORE_AND_RE = re.compile(r"\(\s*a\.max_network_score\s*>=\s*(\d+)\s+AND\s+\(")
_LOO_TERM_RE = re.compile(
    r"COALESCE\(\s*a\.network_scores\[public\.idx\(\s*a\.canonical_network_ids\s*,\s*(\d+)\s*\)\]\s*,\s*-1\s*\)\s*>=\s*(\d+)"
)
_TYPE_IN_CLAUSE_RE = re.compile(r"\ba\.type\s+IN\s*\(([^)]*)\)", re.IGNORECASE)
_SCORE_COL_ALIAS = "_geo_cand_score"


@dataclass(frozen=True, slots=True)
class NetworkGeoScanPlan:
    """Rewritten FROM, WHERE, score expression, and optional post-Gather CTE for network geo."""

    from_sql: str
    where_sql: str
    score_expr: str | None
    site_ownership_guard_sql: str | None
    uses_lateral_scores: bool
    needs_candidate_isolation: bool


def _dedupe_positive_ids(raw_ids: Sequence[int] | None) -> tuple[int, ...]:
    seen_ids: set[int] = set()
    ordered_ids: list[int] = []
    for raw in raw_ids or ():
        nid = int(raw)
        if nid > 0 and nid not in seen_ids:
            seen_ids.add(nid)
            ordered_ids.append(nid)
    return tuple(ordered_ids)


def _find_matching_paren(text: str, open_idx: int) -> int | None:
    depth = 0
    is_in_quote = False
    idx = open_idx
    length = len(text)
    while idx < length:
        ch = text[idx]
        if is_in_quote and ch == "'" and idx + 1 < length and text[idx + 1] == "'":
            idx += 2
            continue
        if ch == "'":
            is_in_quote = not is_in_quote
            idx += 1
            continue
        if is_in_quote:
            idx += 1
            continue
        if ch == "(":
            depth += 1
        if ch == ")":
            depth -= 1
            if depth == 0:
                return idx
        idx += 1
    return None


def _extract_site_ownership_guard(sql: str) -> tuple[str, str | None]:
    """Extract the site-only facility_anchor NOT EXISTS guard if present once."""
    start = sql.find(_SITE_GUARD_PREFIX)
    if start < 0:
        return sql, None
    end = _find_matching_paren(sql, start)
    if end is None:
        return sql, None
    guard = sql[start : end + 1]
    if "_fac.location_key = a.location_key" not in guard or "facility_anchor" not in guard:
        return sql, None
    stripped = sql[:start] + "TRUE" + sql[end + 1 :]
    return stripped, guard


def _extract_network_score_or_clause(sql: str) -> tuple[tuple[int, int, int, tuple[int, ...]] | None]:
    """Locate ``(a.max_network_score >= N AND (COALESCE(...) >= N OR ...))`` in ``sql``."""
    match = _MAX_SCORE_AND_RE.search(sql)
    if match is None:
        return (None,)
    outer_start = match.start()
    outer_end = _find_matching_paren(sql, outer_start)
    if outer_end is None:
        return (None,)
    inner_open = match.end() - 1
    inner_end = _find_matching_paren(sql, inner_open)
    if inner_end is None or inner_end >= outer_end:
        return (None,)
    if sql[inner_end + 1 : outer_end].strip():
        return (None,)
    min_score = int(match.group(1))
    inner_body = sql[inner_open + 1 : inner_end]
    parts = [part.strip() for part in inner_body.split(" OR ")]
    parsed_ids: list[int] = []
    for part in parts:
        term_match = _LOO_TERM_RE.fullmatch(part)
        if term_match is None or int(term_match.group(2)) != min_score:
            return (None,)
        parsed_ids.append(int(term_match.group(1)))
    ids = _dedupe_positive_ids(parsed_ids)
    if not ids:
        return (None,)
    return ((outer_start, outer_end + 1, min_score, ids),)


def _has_site_excluded_geo_type(geo_type_clause: str) -> bool:
    """Return True when ``geo_type_clause`` explicitly restricts ``a.type IN (...)`` without ``'site'``."""
    match = _TYPE_IN_CLAUSE_RE.search(geo_type_clause or "")
    if match is None:
        return False
    allowed_types = {token.strip().strip("'").lower() for token in match.group(1).split(",") if token.strip()}
    return bool(allowed_types) and "site" not in allowed_types


def _int_array_literal(ids: Sequence[int]) -> str:
    return "ARRAY[" + ",".join(str(int(nid)) for nid in ids) + "]::integer[]"


def _reconstructed_greatest_sql(max_col: str, hits_col: str, expected_count: int) -> str:
    """Exact multi-ID GREATEST equivalence preserving -1, NULL, negative, and 0-based arrays."""
    return (
        f"GREATEST(_ns.{max_col}, "
        f"CASE WHEN _ns.{hits_col} < {expected_count} THEN COALESCE(a.network_scores[0], -1) END)"
    )


def _render_single_set_lateral_sql(ids: tuple[int, ...]) -> tuple[str, str]:
    arr = _int_array_literal(ids)
    lateral = (
        "\n      CROSS JOIN LATERAL (\n"
        "          SELECT MAX(COALESCE(v, -1)) AS _ns_max,\n"
        "                 COUNT(*) AS _ns_hits\n"
        "            FROM (\n"
        "                SELECT a.network_scores[public.idx(a.canonical_network_ids, _x.nid)] AS v\n"
        f"                  FROM unnest(a.canonical_network_ids OPERATOR(public.&) {arr}) AS _x(nid)\n"
        "                OFFSET 0\n"
        "            ) AS _ns_m\n"
        "      ) AS _ns"
    )
    return lateral, _reconstructed_greatest_sql("_ns_max", "_ns_hits", len(ids))


def _render_dual_set_lateral_sql(filter_ids: tuple[int, ...], order_ids: tuple[int, ...]) -> tuple[str, str, str]:
    union_ids = tuple(sorted(set(filter_ids) | set(order_ids)))
    union_arr = _int_array_literal(union_ids)
    is_filter_union = len(filter_ids) == len(union_ids)
    is_order_union = len(order_ids) == len(union_ids)
    inner_cols = ["a.network_scores[public.idx(a.canonical_network_ids, _x.nid)] AS v"]
    if not is_filter_union:
        inner_cols.append(f"_x.nid = ANY({_int_array_literal(filter_ids)}) AS _in_f")
    if not is_order_union:
        inner_cols.append(f"_x.nid = ANY({_int_array_literal(order_ids)}) AS _in_o")
    f_agg = (
        "MAX(COALESCE(v, -1)) AS _ns_f_max, COUNT(*) AS _ns_f_hits"
        if is_filter_union
        else "MAX(COALESCE(v, -1)) FILTER (WHERE _in_f) AS _ns_f_max, COUNT(*) FILTER (WHERE _in_f) AS _ns_f_hits"
    )
    o_agg = (
        "MAX(COALESCE(v, -1)) AS _ns_o_max, COUNT(*) AS _ns_o_hits"
        if is_order_union
        else "MAX(COALESCE(v, -1)) FILTER (WHERE _in_o) AS _ns_o_max, COUNT(*) FILTER (WHERE _in_o) AS _ns_o_hits"
    )
    inner_select = ",\n                       ".join(inner_cols)
    lateral = (
        "\n      CROSS JOIN LATERAL (\n"
        f"          SELECT {f_agg},\n"
        f"                 {o_agg}\n"
        "            FROM (\n"
        f"                SELECT {inner_select}\n"
        f"                  FROM unnest(a.canonical_network_ids OPERATOR(public.&) {union_arr}) AS _x(nid)\n"
        "                OFFSET 0\n"
        "            ) AS _ns_m\n"
        "      ) AS _ns"
    )
    filter_expr = _reconstructed_greatest_sql("_ns_f_max", "_ns_f_hits", len(filter_ids))
    order_expr = _reconstructed_greatest_sql("_ns_o_max", "_ns_o_hits", len(order_ids))
    return lateral, filter_expr, order_expr


def _build_score_lateral_sql(
    filter_ids: tuple[int, ...],
    order_ids: tuple[int, ...],
    *,
    need_filter: bool,
    need_order: bool,
) -> tuple[str, str | None, str | None]:
    """Build one ``CROSS JOIN LATERAL`` computing filter and/or order multi-network scores."""
    use_filter = need_filter and len(filter_ids) >= 2
    use_order = need_order and len(order_ids) >= 2
    if not use_filter and not use_order:
        return "", None, None
    if use_filter and use_order and set(filter_ids) == set(order_ids):
        lateral, expr = _render_single_set_lateral_sql(filter_ids)
        return lateral, expr, expr
    if use_filter and use_order:
        return _render_dual_set_lateral_sql(filter_ids, order_ids)
    active_ids = filter_ids if use_filter else order_ids
    lateral, expr = _render_single_set_lateral_sql(active_ids)
    return lateral, (expr if use_filter else None), (expr if use_order else None)


def optimize_network_geo_scan(
    nearby: Any,
    *,
    from_sql: str,
    where_sql: str,
    default_score_expr: str | None,
    need_order_score: bool = True,
    isolate_ownership: bool = False,
) -> NetworkGeoScanPlan:
    """Rewrite multi-network score OR/GREATEST and isolate site ownership guard on network_geo_search."""
    if not (getattr(nearby, "search_table_sql", None) and getattr(nearby, "search_has_network_scores", False)):
        return NetworkGeoScanPlan(from_sql, where_sql, default_score_expr, None, False, False)

    working_where = where_sql
    site_guard: str | None = None
    if isolate_ownership:
        working_where, site_guard = _extract_site_ownership_guard(working_where)
        if site_guard is not None and _has_site_excluded_geo_type(getattr(nearby, "geo_type_clause", "")):
            site_guard = None

    score_match = _extract_network_score_or_clause(working_where)[0]
    filter_ids = score_match[3] if score_match is not None else ()
    order_ids = _dedupe_positive_ids(getattr(nearby, "search_network_ids", ()))
    lateral_sql, filter_score_expr, order_score_expr = _build_score_lateral_sql(
        filter_ids,
        order_ids,
        need_filter=score_match is not None,
        need_order=need_order_score,
    )

    if lateral_sql and score_match is not None and filter_score_expr is not None:
        start, end, min_score, _ids = score_match
        replacement = f"(a.max_network_score >= {min_score} AND {filter_score_expr} >= {min_score})"
        working_where = working_where[:start] + replacement + working_where[end:]

    effective_from = f"{from_sql}{lateral_sql}" if lateral_sql else from_sql
    effective_score = order_score_expr if order_score_expr is not None else default_score_expr
    needs_isolation = bool(isolate_ownership and site_guard is not None)
    return NetworkGeoScanPlan(
        from_sql=effective_from,
        where_sql=working_where,
        score_expr=effective_score,
        site_ownership_guard_sql=site_guard,
        uses_lateral_scores=bool(lateral_sql),
        needs_candidate_isolation=needs_isolation,
    )


def wrap_isolated_network_candidates(
    *,
    preceding_ctes: str,
    relation_name: str,
    npi_column: str,
    geography: str,
    row_keys: Sequence[str],
    use_office_identity: bool,
    calibrated_score_expr: str | None,
    plan: NetworkGeoScanPlan,
) -> tuple[str, str, str, str, str | None, str | None]:
    """Emit a narrow parallel-safe candidate CTE and return outer ``(ctes, npi, from, where, score, cal)``."""
    cand_name = f"_{relation_name}_candidates"
    select_cols: list[str] = [
        f"{npi_column} AS npi",
        "a.address_key",
        f"{geography} AS geo",
        "a.type",
        *(f"a.{col}" for col in row_keys if col not in {"npi", "address_key", "geo", "type"}),
    ]
    if use_office_identity:
        select_cols.extend(("a.office_key", "a.shares_office"))
    outer_cal: str | None = None
    if calibrated_score_expr:
        if calibrated_score_expr == plan.score_expr:
            outer_cal = f"a.{_SCORE_COL_ALIAS}"
        elif calibrated_score_expr == "a.confidence_score":
            select_cols.append("a.confidence_score")
            outer_cal = "a.confidence_score"
        else:
            select_cols.append(f"{calibrated_score_expr} AS _geo_cand_cal_score")
            outer_cal = "a._geo_cand_cal_score"
    outer_score: str | None = None
    if plan.score_expr:
        select_cols.append(f"{plan.score_expr} AS {_SCORE_COL_ALIAS}")
        outer_score = f"a.{_SCORE_COL_ALIAS}"

    cols_sql = ",\n           ".join(select_cols)
    cand_cte = (
        f"{preceding_ctes}{cand_name} AS MATERIALIZED (\n"
        f"    SELECT {cols_sql}\n"
        f"      FROM {plan.from_sql}\n"
        f"     WHERE {plan.where_sql}\n"
        "),\n"
    )
    outer_where = plan.site_ownership_guard_sql or "TRUE"
    return cand_cte, "a.npi", f"{cand_name} AS a", outer_where, outer_score, outer_cal


def render_isolated_network_count_sql(
    *,
    plan: NetworkGeoScanPlan,
    total_expr: str,
    use_office_identity: bool,
    id_col: str,
    shares_col: str,
) -> str:
    """Render a parallel-safe candidate CTE + post-Gather ownership guard for network geo counts."""
    cols = ["a.npi", f"a.{id_col}", "a.type", "a.location_key"]
    if use_office_identity:
        cols.append(f"a.{shares_col}")
    unique_cols = ", ".join(dict.fromkeys(cols))
    guard = plan.site_ownership_guard_sql or "TRUE"
    return (
        "WITH _count_candidates AS MATERIALIZED (\n"
        f"    SELECT {unique_cols}\n"
        f"      FROM {plan.from_sql}\n"
        f"     WHERE {plan.where_sql}\n"
        ")\n"
        f"SELECT {total_expr} AS total_count\n"
        "  FROM _count_candidates AS a\n"
        f" WHERE {guard};"
    )


def render_isolated_deferred_count_sql(
    *,
    plan: NetworkGeoScanPlan,
    id_col: str,
    plan_check: str,
    provider_check: str,
    primary_check: str,
) -> str:
    """Render deferred per-NPI count with parallel-safe candidate isolation above Gather."""
    guard = plan.site_ownership_guard_sql or "TRUE"
    cols = ", ".join(dict.fromkeys(("a.npi", f"a.{id_col}", "a.type", "a.location_key")))
    return (
        "WITH _count_candidates AS MATERIALIZED (\n"
        f"    SELECT {cols}\n"
        f"      FROM {plan.from_sql}\n"
        f"     WHERE {plan.where_sql}\n"
        "),\n"
        "nearby_npis AS MATERIALIZED (\n"
        f"    SELECT a.npi, COUNT(DISTINCT a.{id_col}) AS office_count\n"
        "      FROM _count_candidates AS a\n"
        f"     WHERE {guard}\n"
        "     GROUP BY a.npi\n"
        ")\n"
        "SELECT COALESCE(sum(nearby_npis.office_count), 0)::bigint AS total_count\n"
        "  FROM nearby_npis\n"
        f" WHERE {plan_check}{provider_check}{primary_check};"
    )


_CONFIDENCE_FLOOR_RE = re.compile(r"\bconfidence_score\s*>=\s*(\d+)")
_COMBINED_NAME_PROBE_LIMIT = 5_000
COMBINED_NAME_PROBE_GATE_SQL = "(SELECT n FROM _combined_name_probe_count) > 0"


def combined_po_probed_evidence_prefilter(po_branch: Any) -> Any | None:
    """Build a bounded probed-NPI evidence prefilter for combined-PO text searches (1..5,000 matches)."""
    from api.network_provider_only_scope import _po_evidence_network_ids_expr
    from api.provider_geo_sql import PoEvidencePrefilter

    if getattr(po_branch, "search_table_sql", None):
        return None
    po_scope = getattr(po_branch, "po_spatial_scope", None)
    if po_scope is None:
        return None
    geo_type_clause = getattr(po_branch, "geo_type_clause", "")
    score_match = _CONFIDENCE_FLOOR_RE.search(getattr(po_branch, "extra_clause", "") or "")
    has_default_floor = score_match is not None and int(score_match.group(1)) >= 45
    can_use_scored = (
        "'primary'" in geo_type_clause
        and bool(getattr(po_scope, "has_inferred_npi", True))
        and bool(getattr(po_scope, "has_npi_score_index", False))
        and has_default_floor
    )
    if can_use_scored:
        npi_expr = po_scope.effective_npi_expr("a")
        lookup_predicate = (
            f"{npi_expr} = _pk.npi\n"
            "             AND a.type IN ('primary', 'secondary', 'practice', 'site')\n"
            "             AND (a.confidence_score IS NULL OR a.confidence_score >= 45)"
        )
    elif bool(getattr(po_scope, "has_npi_index", False)):
        lookup_predicate = "a.npi = _pk.npi"
    else:
        return None
    network_ids_expr = _po_evidence_network_ids_expr(po_scope)
    evidence_npis_sql = (
        "SELECT DISTINCT _pn.npi\n"
        "      FROM unnest(CAST(:_probe_matched_npis AS bigint[])) AS _pn(npi)\n"
        f"      JOIN {po_scope.evidence_relation_sql} AS _po\n"
        f"        ON _po.network_id = ANY({network_ids_expr})\n"
        "       AND _po.provider_system = 'npi'\n"
        "       AND _po.provider_id = lpad(_pn.npi::text, 10, '0') COLLATE \"C\""
    )
    return PoEvidencePrefilter(
        evidence_npis_sql=evidence_npis_sql,
        npi_lookup_predicate_sql=lookup_predicate,
        npi_filter_sql="",
    )


def combined_name_probe_ctes_sql(provider_predicates: str, *, cap: int = _COMBINED_NAME_PROBE_LIMIT) -> str:
    """Emit shared bounded mrf.npi name probe CTEs gating both combined-PO geo branches."""
    return (
        "_combined_name_probe AS MATERIALIZED (\n"
        f"    SELECT d.npi FROM mrf.npi AS d WHERE TRUE{provider_predicates} LIMIT {cap + 1}\n"
        "),\n"
        "_combined_name_probe_count AS MATERIALIZED (\n"
        "    SELECT COUNT(*) AS n FROM _combined_name_probe\n"
        "),\n"
    )


def combined_name_probe_spatial_gate_sql(cap: int = _COMBINED_NAME_PROBE_LIMIT) -> str:
    """Return spatial-branch predicate gating scans on the shared combined-PO name probe."""
    return (
        f"\n       AND {COMBINED_NAME_PROBE_GATE_SQL}"
        f"\n       AND ((SELECT n FROM _combined_name_probe_count) > {cap}"
        " OR a.npi = ANY(ARRAY(SELECT npi FROM _combined_name_probe)))"
    )


def combined_name_probe_matched_npis_sql(provider_predicates: str, cap: int = _COMBINED_NAME_PROBE_LIMIT) -> str:
    """Return matched_provider_npis body backed by _combined_name_probe with over-cap fallback."""
    return (
        "    SELECT npi FROM _combined_name_probe\n"
        f"     WHERE (SELECT n FROM _combined_name_probe_count) <= {cap}\n"
        "    UNION ALL\n"
        "    SELECT d.npi FROM mrf.npi AS d\n"
        f"     WHERE (SELECT n FROM _combined_name_probe_count) > {cap}{provider_predicates}"
    )


def render_optimized_network_count_sql(
    nearby: Any,
    *,
    from_sql: str,
    where_sql: str,
    total_expr: str,
) -> str:
    """Optimize a network_geo_search count query with lateral scoring and post-Gather isolation."""
    from api.provider_geo_office import nearby_identity_column, nearby_shares_column

    count_plan = optimize_network_geo_scan(
        nearby,
        from_sql=from_sql,
        where_sql=where_sql,
        default_score_expr=None,
        need_order_score=False,
        isolate_ownership=True,
    )
    if count_plan.needs_candidate_isolation:
        return render_isolated_network_count_sql(
            plan=count_plan,
            total_expr=total_expr,
            use_office_identity=bool(getattr(nearby, "use_office_identity", False)),
            id_col=nearby_identity_column(nearby),
            shares_col=nearby_shares_column(nearby),
        )
    return f"SELECT {total_expr} AS total_count\n  FROM {count_plan.from_sql}\n WHERE {count_plan.where_sql};"


@dataclass(frozen=True, slots=True)
class EligibleGeoScanRequest:
    """Inputs for optimizing an eligible-geo CTE scan with lateral scoring and candidate isolation."""

    preceding_ctes: str
    relation_name: str
    npi_column: str
    geography: str
    geo_source: str
    where_sql: str
    row_keys: Sequence[str]
    default_score: str | None
    cal_score: str | None


def resolve_eligible_geo_scan(
    nearby: Any,
    request: EligibleGeoScanRequest,
) -> tuple[str, str, str, str, str, str | None, str | None]:
    """Apply P0.1 lateral scoring and P0.2 post-Gather isolation for eligible geo CTEs."""
    plan = optimize_network_geo_scan(
        nearby,
        from_sql=request.geo_source,
        where_sql=request.where_sql,
        default_score_expr=request.default_score,
        need_order_score=True,
        isolate_ownership=True,
    )
    if plan.needs_candidate_isolation:
        wrapped = wrap_isolated_network_candidates(
            preceding_ctes=request.preceding_ctes,
            relation_name=request.relation_name,
            npi_column=request.npi_column,
            geography=request.geography,
            row_keys=request.row_keys,
            use_office_identity=bool(getattr(nearby, "use_office_identity", False)),
            calibrated_score_expr=request.cal_score,
            plan=plan,
        )
        return wrapped[0], wrapped[1], "a.geo", wrapped[2], wrapped[3], wrapped[4], wrapped[5]
    return (
        request.preceding_ctes,
        request.npi_column,
        request.geography,
        plan.from_sql,
        plan.where_sql,
        plan.score_expr,
        request.cal_score,
    )


def optimize_native_search_page_scan(
    nearby: Any,
    *,
    from_sql: str,
    where_sql: str,
    default_score_expr: str | None,
    fallback_order_sql: str,
) -> tuple[str, str, str]:
    """Optimize a KNN first-page network_geo_search scan with lateral scoring (no isolation)."""
    page_plan = optimize_network_geo_scan(
        nearby,
        from_sql=from_sql,
        where_sql=where_sql,
        default_score_expr=default_score_expr,
        need_order_score=True,
        isolate_ownership=False,
    )
    score_order = (
        f"{page_plan.score_expr} DESC NULLS LAST,\n              " if page_plan.score_expr else fallback_order_sql
    )
    return page_plan.from_sql, page_plan.where_sql, score_order

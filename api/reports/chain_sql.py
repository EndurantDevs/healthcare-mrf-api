# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pharmacy chain matching, SQL builders, and summary queries."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from sanic.exceptions import InvalidUsage
from sqlalchemy import text

from api.reports.compat import reports_facade

CHAIN_NAME_TEMPLATE = (
    "LOWER("
    "COALESCE({alias}provider_first_name,'') || ' ' || "
    "COALESCE({alias}provider_last_name,'') || ' ' || "
    "COALESCE({alias}provider_organization_name,'') || ' ' || "
    "COALESCE({alias}provider_other_organization_name,'') || ' ' || "
    "COALESCE({alias}do_business_as_text,'')"
    ")"
)

CHAIN_RULES: list[tuple[str, tuple[str, ...]]] = [
    ("CVS", ("cvs", "caremark", "omnicare", "longs drug")),
    ("Walgreens", ("walgreen", "duane reade", "boots alliance")),
    ("Walmart", ("wal-mart", "walmart", "sams club", "sam's club")),
    ("Rite Aid", ("rite aid",)),
    ("Costco", ("costco",)),
    ("Kroger", ("kroger",)),
    ("Albertsons", ("albertsons", "safeway", "vons", "jewel osco", "acme markets", "shaw's")),
    ("Publix", ("publix",)),
    ("H-E-B", ("h-e-b", "heb")),
    ("Giant Eagle", ("giant eagle",)),
]

_CHAIN_HISTOGRAM_CASE_LINES = "\n".join(
    f"            WHEN pharmacist_count = {count} THEN '{count}'" for count in range(26)
)
_CHAIN_SUMMARY_SELECT_SQL = """
summary AS (
    SELECT
        COUNT(*)::int AS pharmacy_npi_count,
        COUNT(*) FILTER (WHERE has_insurance)::int AS insured_pharmacy_npi_count,
        COUNT(*) FILTER (WHERE pharmacist_count > 0)::int AS active_pharmacy_count,
        COALESCE(SUM(pharmacist_count), 0)::int AS pharmacist_count
    FROM chain_pharmacies
),
histogram AS (
    SELECT
        CASE
__HISTOGRAM_CASES__
            ELSE '25+'
        END AS pharmacist_group,
        CASE WHEN pharmacist_count <= 25 THEN pharmacist_count ELSE 26 END AS sort_key,
        COUNT(*)::int AS pharmacy_count
    FROM chain_pharmacies
    GROUP BY pharmacist_group, sort_key
),
state_rows AS (
    SELECT
        state_name AS state,
        COUNT(*) FILTER (WHERE pharmacist_count > 0)::int AS active_pharmacy_count,
        COUNT(*)::int AS pharmacy_npi_count,
        COUNT(*) FILTER (WHERE has_insurance)::int AS insured_pharmacy_npi_count,
        COALESCE(SUM(pharmacist_count), 0)::int AS pharmacist_count
    FROM chain_pharmacies
    GROUP BY state_name
)
SELECT
    json_build_object(
        'pharmacy_npi_count', s.pharmacy_npi_count,
        'insured_pharmacy_npi_count', s.insured_pharmacy_npi_count,
        'active_pharmacy_count', s.active_pharmacy_count,
        'pharmacist_count', s.pharmacist_count
    ) AS summary,
    COALESCE(
        (
            SELECT json_agg(
                json_build_object('label', h.pharmacist_group, 'count', h.pharmacy_count)
                ORDER BY h.sort_key ASC
            )
            FROM histogram AS h
        ),
        '[]'::json
    ) AS histogram,
    CASE
        WHEN :include_states THEN COALESCE(
            (
                SELECT json_agg(
                    json_build_object(
                        'state', sr.state,
                        'active_pharmacy_count', sr.active_pharmacy_count,
                        'pharmacy_npi_count', sr.pharmacy_npi_count,
                        'insured_pharmacy_npi_count', sr.insured_pharmacy_npi_count,
                        'pharmacist_count', sr.pharmacist_count
                    )
                    ORDER BY sr.active_pharmacy_count DESC, sr.state ASC
                )
                FROM state_rows AS sr
            ),
            '[]'::json
        )
        ELSE '[]'::json
    END AS states
FROM summary AS s
""".replace("__HISTOGRAM_CASES__", _CHAIN_HISTOGRAM_CASE_LINES)


def canonical_chain(raw_chain: str | None) -> str | None:
    """Resolve an input pharmacy chain filter to its canonical label."""
    if raw_chain in (None, "", "null"):
        return None
    raw = str(raw_chain).strip()
    if not raw:
        return None
    lowered = raw.lower()
    if lowered in {"independent", "indy", "ind"}:
        return "independent"
    for canonical, aliases in CHAIN_RULES:
        if lowered == canonical.lower() or lowered in aliases:
            return canonical
    for canonical, aliases in CHAIN_RULES:
        if any(alias in lowered for alias in aliases):
            return canonical
    return raw


def chain_case_sql(name_expr: str) -> str:
    """Build a SQL CASE expression classifying a lowercased name expression by chain."""
    lines = ["CASE"]
    for canonical, aliases in CHAIN_RULES:
        like_clauses = [f"{name_expr} LIKE '%{alias.replace(chr(39), chr(39) * 2)}%'" for alias in aliases]
        match_clause = " OR ".join(like_clauses)
        escaped_canonical = canonical.replace("'", "''")
        lines.append(f"    WHEN {match_clause} THEN '{escaped_canonical}'")
    lines.append("    ELSE NULL")
    lines.append("END")
    return "\n".join(lines)


def extract_name_like_filters(args: Any) -> list[str]:
    """Extract deduplicated lowercase name_like filters from request arguments."""
    facade = reports_facade()
    names: list[str] = []
    if hasattr(args, "getlist"):
        names.extend(args.getlist("name_like"))
    elif hasattr(args, "getall"):
        try:
            names.extend(args.getall("name_like"))
        except Exception as exc:
            facade.logger.debug("failed to read report name_like filters with getall: %s", exc)
    single = args.get("name_like") if hasattr(args, "get") else None
    if single:
        names.append(single)
    normalized_names: list[str] = []
    seen_names: set[str] = set()
    for raw_name in names:
        text_value = str(raw_name or "").strip().lower()
        if not text_value or text_value in seen_names:
            continue
        seen_names.add(text_value)
        normalized_names.append(text_value)
    return normalized_names


def name_like_clauses(alias: str, names: list[str], base_param: str = "name_like") -> tuple[str, dict[str, Any]]:
    """Build parameterized LIKE disjunction predicates for organization/DBA names."""
    if not names:
        return "", {}
    prefix = alias if alias.endswith(".") or not alias else f"{alias}."
    expr = CHAIN_NAME_TEMPLATE.format(alias=prefix)
    clauses: list[str] = []
    parameter_map: dict[str, Any] = {}
    for idx, name in enumerate(names):
        param_name = f"{base_param}_{idx}"
        clauses.append(f"({expr} LIKE :{param_name})")
        parameter_map[param_name] = f"%{name}%"
    return f"({' OR '.join(clauses)})", parameter_map


def is_match_all_name_filters(names: Sequence[str]) -> bool:
    """Return True when every supplied name_like pattern is a wildcard-only filter."""
    normalized_names = [str(name or "").strip() for name in names if str(name or "").strip()]
    if not normalized_names:
        return False
    return all(set(name) <= {"%"} for name in normalized_names)


def _chain_staffing_cte(*, has_staffing_helper: bool, address_table_sql: str) -> str:
    facade = reports_facade()
    if has_staffing_helper:
        staffing_table = facade._qualified_table_name(facade.NPIPhoneStaffing.__table__)
        return f"""
staffing_by_phone AS (
    SELECT
        state_name,
        telephone_number,
        pharmacist_count
    FROM {staffing_table}
)"""
    return f"""
staffing_by_phone AS (
    SELECT
        a.state_name,
        REGEXP_REPLACE(a.telephone_number, '[^0-9]', '', 'g') AS telephone_number,
        COUNT(DISTINCT a.npi)::int AS pharmacist_count
    FROM {address_table_sql} AS a
    CROSS JOIN pharmacist_taxonomy AS pt
    WHERE {facade._report_address_type_clause("a")}
      AND a.state_name IS NOT NULL
      AND a.state_name <> ''
      AND a.telephone_number IS NOT NULL
      AND a.telephone_number <> ''
      AND a.taxonomy_array && pt.codes
    GROUP BY a.state_name, REGEXP_REPLACE(a.telephone_number, '[^0-9]', '', 'g')
)"""


def _chain_pharmacies_cte(
    *,
    filtered_address_sql: str,
    address_order_expr: str,
    should_match_all_names: bool,
    name_clause: str,
) -> str:
    facade = reports_facade()
    insurance_expr = (
        facade.scoped_address_insurance_predicate()
        if facade.current_network_address_scope() is not None
        else "CASE WHEN a.plans_network_array IS NULL THEN FALSE WHEN a.plans_network_array @@ '0'::query_int THEN FALSE ELSE TRUE END"
    )
    npi_join = "JOIN mrf.npi AS d ON d.npi = a.npi" if not should_match_all_names else ""
    name_filter_sql = f"AND {name_clause}" if not should_match_all_names else ""
    return f"""chain_pharmacies AS (
    SELECT DISTINCT ON (a.npi)
        a.npi::bigint AS npi,
        COALESCE(NULLIF(a.state_name, ''), 'NA') AS state_name,
        REGEXP_REPLACE(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g') AS telephone_number,
        {insurance_expr} AS has_insurance,
        COALESCE(s.pharmacist_count, 0)::int AS pharmacist_count
    FROM {filtered_address_sql} AS a
    CROSS JOIN pharmacy_taxonomy AS pt
    {npi_join}
    LEFT JOIN staffing_by_phone AS s
      ON s.state_name = a.state_name
     AND s.telephone_number = REGEXP_REPLACE(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g')
    WHERE {facade._report_address_type_clause("a")}
      AND a.taxonomy_array && pt.codes
      {name_filter_sql}
    ORDER BY {address_order_expr}
)"""


def build_chain_summary_sql(
    *,
    names: list[str],
    has_staffing_helper: bool,
    include_states: bool,
    address_table_sql: str | None = None,
    min_address_sources: int = 0,
) -> tuple[str, dict[str, Any]]:
    """Build parameterized SQL and bindings for pharmacy chain summary reports."""
    facade = reports_facade()
    resolved_address_table = address_table_sql or facade._pharmacy_address_table_sql()
    address_order_expr = facade._pharmacy_address_order_expr("a", resolved_address_table)
    filtered_address_sql = facade._source_filtered_report_addresses(resolved_address_table, min_address_sources)
    should_match_all_names = is_match_all_name_filters(names)
    name_clause, parameter_map = ("", {}) if should_match_all_names else name_like_clauses("d", names)
    if not name_clause and not should_match_all_names:
        raise InvalidUsage("At least one name_like value is required")
    parameter_map["include_states"] = include_states
    if min_address_sources:
        parameter_map["min_address_sources"] = min_address_sources
    staffing_cte = _chain_staffing_cte(has_staffing_helper=has_staffing_helper, address_table_sql=filtered_address_sql)
    chain_cte = _chain_pharmacies_cte(
        filtered_address_sql=filtered_address_sql,
        address_order_expr=address_order_expr,
        should_match_all_names=should_match_all_names,
        name_clause=name_clause,
    )
    sql = f"""
WITH pharmacy_taxonomy AS (
    SELECT ARRAY_AGG(int_code) AS codes
    FROM mrf.nucc_taxonomy
    WHERE classification = 'Pharmacy'
),
pharmacist_taxonomy AS (
    SELECT ARRAY_AGG(int_code) AS codes
    FROM mrf.nucc_taxonomy
    WHERE classification = 'Pharmacist'
),
{staffing_cte},
{chain_cte},
{_CHAIN_SUMMARY_SELECT_SQL}"""
    return sql, parameter_map


async def query_chain_summary(
    session: Any,
    *,
    names: list[str],
    include_states: bool = True,
    min_address_sources: int = 0,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], bool]:
    """Execute the pharmacy chain summary query and unpack JSON sections."""
    facade = reports_facade()
    has_staffing_helper = (
        not min_address_sources
        and facade.current_network_address_scope() is None
        and await facade._is_table_available(session, facade.NPIPhoneStaffing.__table__)
    )
    address_table_sql = await facade._resolve_pharmacy_address_table_sql(session)
    sql, params = facade._build_chain_summary_sql(
        names=names,
        has_staffing_helper=has_staffing_helper,
        include_states=include_states,
        address_table_sql=address_table_sql,
        **({"min_address_sources": min_address_sources} if min_address_sources else {}),
    )
    query_cursor = await session.execute(text(sql), facade.scoped_address_parameters(params))
    summary_row = query_cursor.mappings().first() or {}
    summary = facade._ensure_json_dict(summary_row.get("summary"))
    histogram_entries = [
        entry for entry in facade._ensure_json_list(summary_row.get("histogram")) if isinstance(entry, dict)
    ]
    states = [entry for entry in facade._ensure_json_list(summary_row.get("states")) if isinstance(entry, dict)]
    return summary, histogram_entries, states, has_staffing_helper


def pharmacy_chain_summary_methodology(*, staffing_helper_available: bool) -> dict[str, Any]:
    """Return methodology metadata for chain summary responses."""
    is_scoped = reports_facade().current_network_address_scope() is not None
    return {
        "version": "v1",
        "sources": [
            (
                "NPPES/NPI provider names and eligible retained offices"
                if is_scoped
                else "NPPES/NPI provider names and primary addresses"
            ),
            "NUCC taxonomy classification mapping",
            (
                "Live pharmacist matches restricted to eligible retained offices"
                if is_scoped
                else "HealthPorta NPI staffing helper derived from pharmacist primary addresses"
            ),
        ],
        "notes": [
            "Chain matching uses organization and DBA name-like filters supplied by the caller.",
            (
                "Pharmacy counts use eligible retained offices before selecting one office per NPI and matching chain filters."
                if is_scoped
                else "Pharmacy counts are based on primary-address pharmacy NPIs matched to the chain filters."
            ),
            "Active pharmacy count means at least one pharmacist matched on the same state and phone number.",
            (
                "Insured pharmacy count requires permitted approved canonical membership at the selected office."
                if is_scoped
                else "Insured pharmacy count means the primary NPI address carries a non-zero plans_network_array."
            ),
        ],
        "staffing_helper_available": staffing_helper_available,
        "staffing_mode": "helper_table" if staffing_helper_available else "live_fallback_query",
    }

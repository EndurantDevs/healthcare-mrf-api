# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pharmacy state-level access statistics SQL builders and canonicalization."""

from __future__ import annotations

import re
from typing import Any

from sqlalchemy import text

from api.reports.compat import reports_facade

US_STATE_DIMENSION: list[tuple[str, str]] = [
    ("AL", "Alabama"),
    ("AK", "Alaska"),
    ("AZ", "Arizona"),
    ("AR", "Arkansas"),
    ("CA", "California"),
    ("CO", "Colorado"),
    ("CT", "Connecticut"),
    ("DE", "Delaware"),
    ("DC", "District of Columbia"),
    ("FL", "Florida"),
    ("GA", "Georgia"),
    ("HI", "Hawaii"),
    ("ID", "Idaho"),
    ("IL", "Illinois"),
    ("IN", "Indiana"),
    ("IA", "Iowa"),
    ("KS", "Kansas"),
    ("KY", "Kentucky"),
    ("LA", "Louisiana"),
    ("ME", "Maine"),
    ("MD", "Maryland"),
    ("MA", "Massachusetts"),
    ("MI", "Michigan"),
    ("MN", "Minnesota"),
    ("MS", "Mississippi"),
    ("MO", "Missouri"),
    ("MT", "Montana"),
    ("NE", "Nebraska"),
    ("NV", "Nevada"),
    ("NH", "New Hampshire"),
    ("NJ", "New Jersey"),
    ("NM", "New Mexico"),
    ("NY", "New York"),
    ("NC", "North Carolina"),
    ("ND", "North Dakota"),
    ("OH", "Ohio"),
    ("OK", "Oklahoma"),
    ("OR", "Oregon"),
    ("PA", "Pennsylvania"),
    ("RI", "Rhode Island"),
    ("SC", "South Carolina"),
    ("SD", "South Dakota"),
    ("TN", "Tennessee"),
    ("TX", "Texas"),
    ("UT", "Utah"),
    ("VT", "Vermont"),
    ("VA", "Virginia"),
    ("WA", "Washington"),
    ("WV", "West Virginia"),
    ("WI", "Wisconsin"),
    ("WY", "Wyoming"),
]
US_STATE_CODES = {code for code, _ in US_STATE_DIMENSION}
US_STATE_NORMALIZATION = {
    **{code: code for code, _ in US_STATE_DIMENSION},
    **{name.upper(): code for code, name in US_STATE_DIMENSION},
    "D.C.": "DC",
    "WASHINGTON DC": "DC",
}


def normalize_us_state_code(raw_state: Any) -> str | None:
    """Normalize a state code or full US state/DC name to its 2-letter code."""
    text_value = str(raw_state or "").strip().upper()
    if not text_value:
        return None
    text_value = re.sub(r"\s+", " ", text_value)
    return US_STATE_NORMALIZATION.get(text_value)


def canonicalize_pharmacy_state_stats_rows(state_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aggregate raw state rows into a fixed 51-row US states + DC table."""
    facade = reports_facade()
    stats_by_state = {
        code: {
            "state": code,
            "nppes_pharmacies": 0,
            "nppes_pharmacists": 0,
            "active_pharmacists": 0,
            "active_pharmacies": 0,
            "aca_pharmacies": 0,
        }
        for code, _ in US_STATE_DIMENSION
    }
    for state_row in state_rows:
        state_code = normalize_us_state_code(state_row.get("state"))
        if state_code not in US_STATE_CODES:
            continue
        state_entry = stats_by_state[state_code]
        state_entry["nppes_pharmacies"] += facade._coerce_int(state_row.get("nppes_pharmacies"))
        state_entry["nppes_pharmacists"] += facade._coerce_int(state_row.get("nppes_pharmacists"))
        state_entry["active_pharmacists"] += facade._coerce_int(state_row.get("active_pharmacists"))
        state_entry["active_pharmacies"] += facade._coerce_int(state_row.get("active_pharmacies"))
        state_entry["aca_pharmacies"] += facade._coerce_int(state_row.get("aca_pharmacies"))
    return [stats_by_state[code] for code, _ in US_STATE_DIMENSION]


def _state_stats_helper_ctes(staffing_table: str) -> tuple[str, str, str]:
    staffing_cte = f"""
staffing_by_phone AS (
    SELECT
        state_name,
        telephone_number,
        pharmacist_count
    FROM {staffing_table}
    WHERE state_name IS NOT NULL
      AND state_name <> ''
      AND telephone_number IS NOT NULL
      AND telephone_number <> ''
)"""
    pharmacist_counts_cte = """
pharmacist_counts AS (
    SELECT
        COALESCE(NULLIF(state_name, ''), 'NA') AS state,
        SUM(COALESCE(pharmacist_count, 0))::int AS nppes_pharmacists
    FROM staffing_by_phone
    GROUP BY 1
),
active_pharmacist_counts AS (
    SELECT
        p.state_name AS state,
        SUM(COALESCE(s.pharmacist_count, 0))::int AS active_pharmacists
    FROM (
        SELECT DISTINCT state_name, telephone_number
        FROM pharmacy_base
        WHERE telephone_number <> ''
    ) AS p
    JOIN staffing_by_phone AS s
      ON s.state_name = p.state_name
     AND s.telephone_number = p.telephone_number
    GROUP BY p.state_name
)"""
    return "", staffing_cte, pharmacist_counts_cte


def _state_stats_live_ctes(address_table_sql: str, address_order_expr: str) -> tuple[str, str, str]:
    facade = reports_facade()
    type_clause = facade._report_address_type_clause("a")
    us_filter = "(a.country_code IS NULL OR UPPER(a.country_code) IN ('US', 'USA'))"
    pharmacist_taxonomy_cte = """
pharmacist_taxonomy AS (
    SELECT ARRAY_AGG(int_code) AS codes FROM mrf.nucc_taxonomy WHERE classification = 'Pharmacist'
),"""
    staffing_cte = f"""
staffing_by_phone AS (
    SELECT
        a.state_name,
        REGEXP_REPLACE(a.telephone_number, '[^0-9]', '', 'g') AS telephone_number,
        COUNT(DISTINCT a.npi)::int AS pharmacist_count
    FROM {address_table_sql} AS a
    CROSS JOIN pharmacist_taxonomy AS pt
    WHERE {type_clause}
      AND {us_filter}
      AND a.state_name IS NOT NULL AND a.state_name <> ''
      AND a.telephone_number IS NOT NULL AND a.telephone_number <> ''
      AND a.taxonomy_array && pt.codes
    GROUP BY a.state_name, REGEXP_REPLACE(a.telephone_number, '[^0-9]', '', 'g')
)"""
    pharmacist_counts_cte = f"""
pharmacist_base AS (
    SELECT DISTINCT ON (a.npi)
        a.npi::bigint AS npi,
        COALESCE(NULLIF(a.state_name, ''), 'NA') AS state_name,
        REGEXP_REPLACE(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g') AS telephone_number
    FROM {address_table_sql} AS a
    CROSS JOIN pharmacist_taxonomy AS pt
    WHERE {type_clause} AND {us_filter} AND a.taxonomy_array && pt.codes
    ORDER BY {address_order_expr}
),
pharmacist_counts AS (
    SELECT state_name AS state, COUNT(*)::int AS nppes_pharmacists
    FROM pharmacist_base GROUP BY state_name
),
active_pharmacist_counts AS (
    SELECT phm.state_name AS state, COUNT(DISTINCT phm.npi)::int AS active_pharmacists
    FROM pharmacist_base AS phm
    WHERE EXISTS (
        SELECT 1 FROM pharmacy_base AS ph
        WHERE ph.state_name = phm.state_name AND ph.telephone_number = phm.telephone_number
    )
    GROUP BY phm.state_name
)"""
    return pharmacist_taxonomy_cte, staffing_cte, pharmacist_counts_cte


_STATE_STATS_FINAL_SELECT_SQL = """
all_states AS (
    SELECT state FROM pharmacy_counts
    UNION
    SELECT state FROM pharmacist_counts
    UNION
    SELECT state FROM active_pharmacist_counts
)
SELECT
    s.state,
    COALESCE(pc.nppes_pharmacies, 0)::int AS nppes_pharmacies,
    COALESCE(phc.nppes_pharmacists, 0)::int AS nppes_pharmacists,
    COALESCE(apc.active_pharmacists, 0)::int AS active_pharmacists,
    COALESCE(pc.active_pharmacies, 0)::int AS active_pharmacies,
    COALESCE(pc.aca_pharmacies, 0)::int AS aca_pharmacies
FROM all_states AS s
LEFT JOIN pharmacy_counts AS pc ON pc.state = s.state
LEFT JOIN pharmacist_counts AS phc ON phc.state = s.state
LEFT JOIN active_pharmacist_counts AS apc ON apc.state = s.state
ORDER BY s.state ASC
"""


def build_pharmacy_state_stats_sql(
    *,
    has_staffing_helper: bool,
    address_table_sql: str | None = None,
    min_address_sources: int = 0,
) -> str:
    """Build SQL aggregating pharmacy and pharmacist counts per state."""
    facade = reports_facade()
    resolved_address_table = address_table_sql or facade._pharmacy_address_table_sql()
    address_order_expr = facade._pharmacy_address_order_expr("a", resolved_address_table)
    filtered_address_sql = facade._source_filtered_report_addresses(resolved_address_table, min_address_sources)
    staffing_table = facade._qualified_table_name(facade.NPIPhoneStaffing.__table__)
    if has_staffing_helper:
        pharmacist_taxonomy_cte, staffing_cte, pharmacist_counts_cte = _state_stats_helper_ctes(staffing_table)
    else:
        pharmacist_taxonomy_cte, staffing_cte, pharmacist_counts_cte = _state_stats_live_ctes(
            filtered_address_sql, address_order_expr
        )
    insurance_expr = (
        facade.scoped_address_aca_insurance_predicate()
        if facade.current_network_address_scope() is not None
        else "CASE WHEN a.plans_network_array IS NULL THEN FALSE WHEN a.plans_network_array @@ '0'::query_int THEN FALSE ELSE TRUE END"
    )
    return f"""
WITH pharmacy_taxonomy AS (
    SELECT ARRAY_AGG(int_code) AS codes
    FROM mrf.nucc_taxonomy
    WHERE classification = 'Pharmacy'
),
{pharmacist_taxonomy_cte}
{staffing_cte},
pharmacy_base AS (
    SELECT DISTINCT ON (a.npi)
        a.npi::bigint AS npi,
        COALESCE(NULLIF(a.state_name, ''), 'NA') AS state_name,
        REGEXP_REPLACE(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g') AS telephone_number,
        {insurance_expr} AS has_insurance
    FROM {filtered_address_sql} AS a
    CROSS JOIN pharmacy_taxonomy AS pt
    WHERE {facade._report_address_type_clause("a")}
      AND (a.country_code IS NULL OR UPPER(a.country_code) IN ('US', 'USA'))
      AND a.taxonomy_array && pt.codes
    ORDER BY {address_order_expr}
),
pharmacy_counts AS (
    SELECT
        p.state_name AS state,
        COUNT(*)::int AS nppes_pharmacies,
        COUNT(*) FILTER (WHERE p.has_insurance)::int AS aca_pharmacies,
        COUNT(*) FILTER (WHERE COALESCE(s.pharmacist_count, 0) > 0)::int AS active_pharmacies
    FROM pharmacy_base AS p
    LEFT JOIN staffing_by_phone AS s
      ON s.state_name = p.state_name
     AND s.telephone_number = p.telephone_number
    GROUP BY p.state_name
),
{pharmacist_counts_cte},
{_STATE_STATS_FINAL_SELECT_SQL}"""


def pharmacy_state_stats_methodology(*, staffing_helper_available: bool) -> dict[str, Any]:
    """Return methodology metadata for state-level pharmacy access reports."""
    is_scoped = reports_facade().current_network_address_scope() is not None
    return {
        "version": "v1",
        "sources": [
            ("NPPES/NPI eligible retained offices" if is_scoped else "NPPES/NPI primary provider addresses"),
            "NUCC taxonomy classification mapping",
            (
                "Live pharmacist matches restricted to eligible retained offices"
                if is_scoped
                else "HealthPorta NPI staffing helper derived from pharmacist primary addresses"
            ),
        ],
        "notes": [
            (
                "Rows use eligible retained offices before selecting one office per NPI and grouping by state."
                if is_scoped
                else "Rows are grouped by primary-address state across pharmacy and pharmacist NPIs."
            ),
            (
                "Active pharmacists require a state-and-phone match within eligible retained offices."
                if is_scoped
                else "Active pharmacists require a state-and-phone match to at least one pharmacy primary address."
            ),
            "Active pharmacies require at least one matched pharmacist on the same state and phone number.",
            (
                "ACA pharmacy count means an eligible office belongs to an active approved ACA-bound canonical network."
                if is_scoped
                else "ACA pharmacy count means the primary NPI address carries a non-zero plans_network_array."
            ),
            "Output is normalized to US states plus District of Columbia (51 rows); unknown labels are excluded.",
        ],
        "staffing_helper_available": staffing_helper_available,
        "staffing_mode": "helper_table" if staffing_helper_available else "live_fallback_query",
    }


async def query_pharmacy_state_stats(
    session: Any, *, min_address_sources: int = 0
) -> tuple[list[dict[str, Any]], bool]:
    """Query and canonicalize state-level pharmacy and pharmacist counts."""
    facade = reports_facade()
    has_staffing_helper = (
        not min_address_sources
        and facade.current_network_address_scope() is None
        and await facade._is_table_available(session, facade.NPIPhoneStaffing.__table__)
    )
    address_table_sql = await facade._resolve_pharmacy_address_table_sql(session)
    statement_sql = facade._build_pharmacy_state_stats_sql(
        has_staffing_helper=has_staffing_helper,
        address_table_sql=address_table_sql,
        **({"min_address_sources": min_address_sources} if min_address_sources else {}),
    )
    state_cursor = (
        await session.execute(
            text(statement_sql),
            facade.scoped_address_parameters(
                {"min_address_sources": min_address_sources} if min_address_sources else {}
            ),
        )
        if facade.current_network_address_scope() is not None or min_address_sources
        else await session.execute(text(statement_sql))
    )
    state_rows = [
        {
            "state": str(state_entry.get("state") or "").upper(),
            "nppes_pharmacies": facade._coerce_int(state_entry.get("nppes_pharmacies")),
            "nppes_pharmacists": facade._coerce_int(state_entry.get("nppes_pharmacists")),
            "active_pharmacists": facade._coerce_int(state_entry.get("active_pharmacists")),
            "active_pharmacies": facade._coerce_int(state_entry.get("active_pharmacies")),
            "aca_pharmacies": facade._coerce_int(state_entry.get("aca_pharmacies")),
        }
        for state_entry in state_cursor.mappings().all()
    ]
    return canonicalize_pharmacy_state_stats_rows(state_rows), has_staffing_helper


def build_pharmacy_state_stats_payload(
    states: list[dict[str, Any]],
    *,
    staffing_helper_available: bool,
) -> dict[str, Any]:
    """Assemble the public pharmacy state-stats response body."""
    return {
        "states": states,
        "methodology": pharmacy_state_stats_methodology(staffing_helper_available=staffing_helper_available),
    }

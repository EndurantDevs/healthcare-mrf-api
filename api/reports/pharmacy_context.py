# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Single-pharmacy context lookup and SQL composition for market context reports."""

from __future__ import annotations

import datetime
from typing import Any

from sqlalchemy import text

from api.reports.compat import reports_facade
from api.reports.market_sql import _OTHER_ID_AGGREGATIONS_SQL


def pharmacy_context_params(
    npi: int,
    as_of: datetime.date,
    *,
    has_partd: bool,
    min_address_sources: int,
) -> dict[str, Any]:
    """Build bound SQL parameters for single-pharmacy context lookups."""
    facade = reports_facade()
    param_by_name: dict[str, Any] = {"npi": npi, "as_of": as_of}
    if has_partd:
        npi9 = int(npi) // 10
        param_by_name["npi9"] = npi9
        param_by_name["npi10_min"] = max(npi9 * 10, 1000000000)
        param_by_name["npi10_max"] = min(npi9 * 10 + 9, 9223372036854775807)
    if min_address_sources:
        param_by_name["min_address_sources"] = min_address_sources
    return facade.scoped_address_parameters(param_by_name)


def _context_partd_sql(*, has_partd: bool, partd_table: str) -> tuple[str, str, str]:
    if not has_partd:
        return "", "", "FALSE AS medicare_active, FALSE AS mail_order, NULL::text AS pharmacy_type"
    partd_cte = f"""
, partd_by_npi AS (
    SELECT
        CAST(:npi9 AS bigint) AS npi9,
        BOOL_OR(matched.medicare_active) FILTER (
            WHERE matched.effective_from <= :as_of
              AND (matched.effective_to IS NULL OR matched.effective_to >= :as_of)
        ) AS medicare_active,
        BOOL_OR(COALESCE(matched.mail_order, FALSE)) FILTER (
            WHERE matched.effective_from <= :as_of
              AND (matched.effective_to IS NULL OR matched.effective_to >= :as_of)
        ) AS mail_order,
        MAX(matched.pharmacy_type) FILTER (
            WHERE matched.effective_from <= :as_of
              AND (matched.effective_to IS NULL OR matched.effective_to >= :as_of)
        ) AS pharmacy_type
    FROM (
        SELECT medicare_active, mail_order, pharmacy_type, effective_from, effective_to
        FROM {partd_table}
        WHERE npi < 1000000000
          AND npi = :npi9
        UNION ALL
        SELECT medicare_active, mail_order, pharmacy_type, effective_from, effective_to
        FROM {partd_table}
        WHERE npi >= 1000000000
          AND npi >= :npi10_min
          AND npi <= :npi10_max
    ) matched
    HAVING COUNT(*) > 0
)"""
    partd_join = "LEFT JOIN partd_by_npi pd ON pd.npi9 = (a.npi / 10)"
    partd_fields = (
        "COALESCE(pd.medicare_active, FALSE) AS medicare_active, "
        "COALESCE(pd.mail_order, FALSE) AS mail_order, pd.pharmacy_type"
    )
    return partd_cte, partd_join, partd_fields


def _context_license_sql(*, has_license: bool, license_table: str) -> tuple[str, str, str]:
    if not has_license:
        return "", "", "FALSE AS has_active_state_license, FALSE AS disciplinary_flag_any"
    license_cte = f"""
, license_by_npi AS (
    SELECT
        npi::bigint AS npi,
        BOOL_OR(
            LOWER(COALESCE(license_status, '')) = 'active'
            AND (license_expiration_date IS NULL OR license_expiration_date >= :as_of)
        ) AS has_active_state_license,
        BOOL_OR(COALESCE(disciplinary_flag, FALSE)) AS disciplinary_flag_any
    FROM {license_table}
    WHERE npi = :npi
    GROUP BY npi
)"""
    license_join = "LEFT JOIN license_by_npi pl ON pl.npi = a.npi"
    license_fields = (
        "COALESCE(pl.has_active_state_license, FALSE) AS has_active_state_license, "
        "COALESCE(pl.disciplinary_flag_any, FALSE) AS disciplinary_flag_any"
    )
    return license_cte, license_join, license_fields


def _context_other_id_sql(*, has_other_id: bool, other_id_table: str) -> tuple[str, str]:
    if not has_other_id:
        return (
            "",
            "FALSE AS has_ncpdp_identifier, FALSE AS has_medicaid_identifier, "
            "FALSE AS has_railroad_medicare_identifier, FALSE AS has_ptan_identifier, "
            "FALSE AS has_clia_identifier, FALSE AS has_medicare_identifier, 0::int AS other_identifier_count",
        )
    other_id_join = f"""
LEFT JOIN LATERAL (
    SELECT{_OTHER_ID_AGGREGATIONS_SQL}
    FROM {other_id_table} oi
    WHERE oi.npi = a.npi
) ib ON TRUE"""
    other_id_fields = (
        "COALESCE(ib.has_ncpdp_identifier, FALSE) AS has_ncpdp_identifier, "
        "COALESCE(ib.has_medicaid_identifier, FALSE) AS has_medicaid_identifier, "
        "COALESCE(ib.has_railroad_medicare_identifier, FALSE) AS has_railroad_medicare_identifier, "
        "COALESCE(ib.has_ptan_identifier, FALSE) AS has_ptan_identifier, "
        "COALESCE(ib.has_clia_identifier, FALSE) AS has_clia_identifier, "
        "COALESCE(ib.has_medicare_identifier, FALSE) AS has_medicare_identifier, "
        "COALESCE(ib.other_identifier_count, 0)::int AS other_identifier_count"
    )
    return other_id_join, other_id_fields


def _serialize_pharmacy_context(pharmacy_row_dict: dict[str, Any]) -> dict[str, Any]:
    facade = reports_facade()
    return {
        "npi": facade._coerce_int(pharmacy_row_dict.get("npi")),
        "name": pharmacy_row_dict.get("provider_organization_name") or pharmacy_row_dict.get("do_business_as_text"),
        "chain_name": pharmacy_row_dict.get("chain_name"),
        "state": pharmacy_row_dict.get("state_name"),
        "city": pharmacy_row_dict.get("city_name"),
        "county": pharmacy_row_dict.get("county_name"),
        "zip_code": pharmacy_row_dict.get("zip_code"),
        "medicare_active": bool(pharmacy_row_dict.get("medicare_active")),
        "mail_order": bool(pharmacy_row_dict.get("mail_order")),
        "pharmacy_type": pharmacy_row_dict.get("pharmacy_type"),
        "has_active_state_license": bool(pharmacy_row_dict.get("has_active_state_license")),
        "disciplinary_flag_any": bool(pharmacy_row_dict.get("disciplinary_flag_any")),
        "has_ncpdp_identifier": bool(pharmacy_row_dict.get("has_ncpdp_identifier")),
        "has_medicaid_identifier": bool(pharmacy_row_dict.get("has_medicaid_identifier")),
        "has_railroad_medicare_identifier": bool(pharmacy_row_dict.get("has_railroad_medicare_identifier")),
        "has_ptan_identifier": bool(pharmacy_row_dict.get("has_ptan_identifier")),
        "has_clia_identifier": bool(pharmacy_row_dict.get("has_clia_identifier")),
        "has_medicare_identifier": bool(pharmacy_row_dict.get("has_medicare_identifier")),
        "other_identifier_count": facade._coerce_int(pharmacy_row_dict.get("other_identifier_count")),
    }


def _build_pharmacy_context_sql(
    *,
    address_table: str,
    min_address_sources: int,
    has_partd: bool,
    has_license: bool,
    has_other_id: bool,
) -> str:
    facade = reports_facade()
    address_zip5_expr = facade._pharmacy_address_zip5_expr("a", address_table)
    chain_case = facade._chain_case_sql(
        "LOWER(COALESCE(n.provider_organization_name, '') || ' ' || COALESCE(n.do_business_as_text, ''))"
    )
    partd_cte, partd_join, partd_fields = _context_partd_sql(
        has_partd=has_partd, partd_table=facade._qualified_table_name(facade.PartDPharmacyActivity.__table__)
    )
    license_cte, license_join, license_fields = _context_license_sql(
        has_license=has_license, license_table=facade._qualified_table_name(facade.PharmacyLicenseRecord.__table__)
    )
    other_id_join, other_id_fields = _context_other_id_sql(
        has_other_id=has_other_id, other_id_table=facade._qualified_table_name(facade.NPIDataOtherIdentifier.__table__)
    )
    order_clause = (
        f"ORDER BY {facade._pharmacy_address_order_expr('a', address_table)}"
        if facade.current_network_address_scope() is not None
        else ""
    )
    return f"""
WITH pharmacy_codes AS (
    SELECT COALESCE(ARRAY_AGG(int_code), ARRAY[]::integer[]) AS codes
    FROM mrf.nucc_taxonomy
    WHERE classification = 'Pharmacy'
)
{partd_cte}
{license_cte}
SELECT
    a.npi::bigint AS npi, a.city_name, a.state_name, {address_zip5_expr} AS zip_code, g.county_name,
    n.provider_organization_name, n.do_business_as_text, {chain_case} AS chain_name,
    {partd_fields}, {license_fields}, {other_id_fields}
FROM {facade._source_filtered_report_addresses(address_table, min_address_sources)} a
JOIN mrf.npi n ON n.npi = a.npi
LEFT JOIN mrf.geo_zip_lookup g ON g.zip_code = {address_zip5_expr}
{partd_join}
{license_join}
{other_id_join}
CROSS JOIN pharmacy_codes pc
WHERE {facade._report_address_type_clause("a")}
  AND a.npi = :npi
  AND a.taxonomy_array && pc.codes
{order_clause}
LIMIT 1;
"""


async def fetch_pharmacy_context(
    session: Any,
    *,
    npi: int,
    as_of: datetime.date,
    min_address_sources: int = 0,
) -> dict[str, Any] | None:
    """Load enriched pharmacy identity, license, Part D, and identifier context for one NPI."""
    facade = reports_facade()
    has_partd = await facade._is_table_available(session, facade.PartDPharmacyActivity.__table__)
    has_license = await facade._is_table_available(session, facade.PharmacyLicenseRecord.__table__)
    has_other_id = await facade._is_table_available(session, facade.NPIDataOtherIdentifier.__table__)
    address_table = await facade._resolve_pharmacy_address_table_sql(session)
    sql = _build_pharmacy_context_sql(
        address_table=address_table,
        min_address_sources=min_address_sources,
        has_partd=has_partd,
        has_license=has_license,
        has_other_id=has_other_id,
    )
    params = facade._pharmacy_context_params(npi, as_of, has_partd=has_partd, min_address_sources=min_address_sources)
    pharmacy_row = (await session.execute(text(sql), params)).mappings().first()
    if not pharmacy_row:
        return None
    return _serialize_pharmacy_context(dict(pharmacy_row))

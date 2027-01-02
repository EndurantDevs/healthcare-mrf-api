# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pharmacy market summary SQL builders, scoring, and metric normalization."""

from __future__ import annotations

import datetime
import json
from dataclasses import dataclass
from typing import Any

from api.reports.compat import reports_facade

MARKET_INTEGER_METRICS = (
    ("pharmacy_count", "pharmacy_count"),
    ("active_medicare_pharmacy_count", "active_medicare_pharmacy_count"),
    ("chain_count", "chain_count"),
    ("independent_count", "independent_count"),
    ("mail_order_count", "mail_order_count"),
    ("retail_count", "retail_count"),
    ("license_coverage_count", "license_coverage_count"),
    ("disciplinary_flag_count", "disciplinary_flag_count"),
    ("ncpdp_registered_count", "ncpdp_registered_count"),
    ("medicaid_identifier_count", "medicaid_identifier_count"),
    ("railroad_medicare_identifier_count", "railroad_medicare_identifier_count"),
    ("ptan_identifier_count", "ptan_identifier_count"),
    ("clia_identifier_count", "clia_identifier_count"),
    ("medicare_identifier_count", "medicare_identifier_count"),
    ("medicare_license_count", "medicare_identifier_count"),
    ("other_identifier_npi_count", "other_identifier_npi_count"),
    ("population", "population"),
)
MARKET_FLOAT_METRICS = (
    ("pharmacies_per_100k", "pharmacies_per_100k"),
    ("active_medicare_share", "active_medicare_share"),
    ("license_coverage_share", "license_coverage_share"),
    ("mail_order_share", "mail_order_share"),
    ("ncpdp_registered_share", "ncpdp_registered_share"),
    ("medicaid_identifier_share", "medicaid_identifier_share"),
    ("railroad_medicare_identifier_share", "railroad_medicare_identifier_share"),
    ("ptan_identifier_share", "ptan_identifier_share"),
    ("clia_identifier_share", "clia_identifier_share"),
    ("medicare_identifier_share", "medicare_identifier_share"),
    ("medicare_license_share", "medicare_identifier_share"),
    ("other_identifier_share", "other_identifier_share"),
    ("chain_concentration", "chain_concentration"),
    ("access_score", "access_score"),
)

_MARKET_SHARE_COLUMNS = (
    ("active_medicare_pharmacy_count", "active_medicare_share"),
    ("license_coverage_count", "license_coverage_share"),
    ("mail_order_count", "mail_order_share"),
    ("ncpdp_registered_count", "ncpdp_registered_share"),
    ("medicaid_identifier_count", "medicaid_identifier_share"),
    ("railroad_medicare_identifier_count", "railroad_medicare_identifier_share"),
    ("ptan_identifier_count", "ptan_identifier_share"),
    ("clia_identifier_count", "clia_identifier_share"),
    ("medicare_identifier_count", "medicare_identifier_share"),
    ("other_identifier_npi_count", "other_identifier_share"),
)


@dataclass(frozen=True, slots=True)
class MarketSqlSpec:
    """Complete query specification for building pharmacy market summary SQL."""

    scope: str
    sort: str
    order: str
    include_staffing: bool
    has_partd: bool
    has_license: bool
    has_other_id: bool
    market_id_filter: str | None = None
    state: str | None = None
    city: str | None = None
    county: str | None = None
    zip_code: str | None = None
    chain: str | None = None
    address_table_sql: str | None = None
    min_address_sources: int = 0


@dataclass(frozen=True, slots=True)
class _MarketAddressParts:
    filtered_address_sql: str
    address_zip5_expr: str
    base_filters: list[str]
    parameter_map: dict[str, Any]
    zip_parameter: str | None
    market_address_source: str
    zip_address_cte: str
    address_cte: str
    pharmacy_code_materialization: str


@dataclass(frozen=True, slots=True)
class _OptionalDimensionSql:
    cte: str
    join: str
    fields: tuple[str, ...]


def scope_sql(scope: str) -> dict[str, str]:
    """Return SQL projection expressions defining market identity for one scope."""
    if scope == "state":
        return {
            "market_id": "CONCAT('state:', UPPER(COALESCE(s.state_name, 'NA')))",
            "market_name": "COALESCE(s.state_name, 'NA')",
            "market_state": "UPPER(COALESCE(s.state_name, 'NA'))",
            "market_city": "NULL::text",
            "market_county": "NULL::text",
            "market_zip": "NULL::text",
        }
    if scope == "county":
        return {
            "market_id": (
                "CONCAT('county:', UPPER(COALESCE(s.state_name, 'NA')), ':', "
                "TRIM(BOTH '-' FROM REGEXP_REPLACE(LOWER(COALESCE(s.county_name, 'unknown')), '[^a-z0-9]+', '-', 'g')))"
            ),
            "market_name": "COALESCE(s.county_name, 'Unknown County')",
            "market_state": "UPPER(COALESCE(s.state_name, 'NA'))",
            "market_city": "NULL::text",
            "market_county": "COALESCE(s.county_name, 'Unknown County')",
            "market_zip": "NULL::text",
        }
    if scope == "zip":
        return {
            "market_id": "CONCAT('zip:', COALESCE(s.zip5, '00000'))",
            "market_name": "COALESCE(s.zip5, '00000')",
            "market_state": "UPPER(COALESCE(s.state_name, 'NA'))",
            "market_city": "COALESCE(s.city_name, 'Unknown City')",
            "market_county": "COALESCE(s.county_name, 'Unknown County')",
            "market_zip": "COALESCE(s.zip5, '00000')",
        }
    return {
        "market_id": (
            "CONCAT('city:', UPPER(COALESCE(s.state_name, 'NA')), ':', "
            "TRIM(BOTH '-' FROM REGEXP_REPLACE(LOWER(COALESCE(s.city_name, 'unknown')), '[^a-z0-9]+', '-', 'g')))"
        ),
        "market_name": "COALESCE(s.city_name, 'Unknown City')",
        "market_state": "UPPER(COALESCE(s.state_name, 'NA'))",
        "market_city": "COALESCE(s.city_name, 'Unknown City')",
        "market_county": "NULL::text",
        "market_zip": "NULL::text",
    }


def hydrate_top_chains(raw: Any) -> list[dict[str, Any]]:
    """Parse JSON or list top_chains column values into dictionary entries."""
    if raw is None:
        return []
    if isinstance(raw, list):
        return [entry for entry in raw if isinstance(entry, dict)]
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return []
        if isinstance(parsed, list):
            return [entry for entry in parsed if isinstance(entry, dict)]
    return []


def score_components(mapping: dict[str, Any]) -> dict[str, float]:
    """Compute density, share, competition, and composite access score metrics."""
    pharmacy_count = float(mapping.get("pharmacy_count") or 0)
    population = float(mapping.get("population") or 0)
    density = (pharmacy_count * 100000.0) / population if population > 0 else 0.0
    density_norm = min(max(density / 40.0, 0.0), 1.0)
    medicare_share = float(mapping.get("active_medicare_share") or 0.0)
    mail_share = float(mapping.get("mail_order_share") or 0.0)
    license_share = float(mapping.get("license_coverage_share") or 0.0)
    chain_concentration = float(mapping.get("chain_concentration") or 0.0)
    competition_factor = 1.0 - min(max(chain_concentration, 0.0), 1.0)
    access_score = 100.0 * (
        0.35 * density_norm
        + 0.25 * medicare_share
        + 0.10 * mail_share
        + 0.15 * license_share
        + 0.15 * competition_factor
    )
    return {
        "density_per_100k": round(density, 2),
        "density_norm": round(density_norm, 4),
        "medicare_share": round(medicare_share, 4),
        "mail_order_share": round(mail_share, 4),
        "license_share": round(license_share, 4),
        "competition_factor": round(competition_factor, 4),
        "access_score": round(access_score, 2),
    }


def sort_expression(sort: str) -> str:
    """Resolve a validated market sort key to its SQL column expression."""
    expression_by_sort = {
        "pharmacy_count": "f.pharmacy_count",
        "pharmacies_per_100k": "f.pharmacies_per_100k",
        "access_score": "f.access_score",
        "active_medicare_share": "f.active_medicare_share",
        "license_coverage_share": "f.license_coverage_share",
    }
    return expression_by_sort.get(sort, "f.access_score")


def pharmacy_market_methodology(as_of: datetime.date, include_staffing: bool) -> dict[str, Any]:
    """Return methodology metadata for pharmacy market summary responses."""
    return {
        "version": "v1",
        "as_of": as_of.isoformat(),
        "sources": [
            "NPPES (pharmacy NPI/address and organization names)",
            "CMS Part D pharmacy activity (medicare_active, mail_order, pharmacy_type)",
            "State board pharmacy licenses (active license and disciplinary flags)",
            "NPPES other identifiers (NCPDP and Medicare/PTAN markers)",
            "ZIP/city/county population lookups",
        ],
        "access_score_formula": {
            "density_norm_weight": 0.35,
            "medicare_share_weight": 0.25,
            "mail_order_share_weight": 0.10,
            "license_share_weight": 0.15,
            "competition_weight": 0.15,
            "density_normalization_per_100k_cap": 40.0,
        },
        "notes": [
            "Chain classification uses organization-name heuristics.",
            "NCPDP/Medicare/Medicaid/PTAN/CLIA identifier counts are inferred from NPPES other identifier issuer/type markers.",
            "Pharmacies per 100k uses ZIP population rollups deduplicated by ZIP within each market.",
            "Staffing proxy is derived from pharmacist/pharmacy phone-match heuristics only when include_staffing=true.",
        ],
        "include_staffing": include_staffing,
    }


def _build_market_address_parts(spec: MarketSqlSpec) -> _MarketAddressParts:
    facade = reports_facade()
    raw_address_table = spec.address_table_sql or facade._pharmacy_address_table_sql()
    has_unified_addresses = facade._is_pharmacy_address_unified(raw_address_table)
    address_zip5_expr = facade._pharmacy_address_zip5_expr("a", raw_address_table)
    filtered_address_sql = facade._source_filtered_report_addresses(raw_address_table, spec.min_address_sources)
    parameter_map: dict[str, Any] = {}
    if spec.min_address_sources:
        parameter_map["min_address_sources"] = spec.min_address_sources
    address_type_filter = facade._report_address_type_clause("a")
    base_filters: list[str] = [address_type_filter, "a.taxonomy_array && pc.codes"]
    if spec.state:
        base_filters.append("a.state_name = :state")
        parameter_map["state"] = spec.state
    if spec.city:
        base_filters.append("a.city_name = :city")
        parameter_map["city"] = spec.city
    if spec.county:
        base_filters.append("LOWER(COALESCE(g.county_name, '')) = :county")
        parameter_map["county"] = spec.county.lower()
    zip_parameter: str | None = None
    if spec.zip_code:
        zip_parameter = "zip_code"
        parameter_map["zip_code"] = spec.zip_code
    elif spec.scope == "zip" and spec.market_id_filter and spec.market_id_filter != "zip:00000":
        zip_parameter = "market_zip"
        parameter_map["market_zip"] = spec.market_id_filter.removeprefix("zip:")
    market_address_source = filtered_address_sql
    zip_address_cte = ""
    if zip_parameter:
        zip_filter = f"{address_zip5_expr} = :{zip_parameter}"
        base_filters.append(zip_filter)
        if has_unified_addresses and (spec.state or spec.city or spec.county):
            market_address_source = "market_zip_addresses"
            zip_address_cte = f"""
market_zip_addresses AS MATERIALIZED (
    SELECT a.npi, a.city_name, a.state_name, a.zip5, a.telephone_number, a.taxonomy_array, a.type
    FROM {filtered_address_sql} a
    WHERE {address_type_filter} AND {zip_filter}
),"""
    address_cte = "MATERIALIZED" if any((spec.state, spec.city, spec.county, zip_parameter)) else "NOT MATERIALIZED"
    return _MarketAddressParts(
        filtered_address_sql=filtered_address_sql,
        address_zip5_expr=address_zip5_expr,
        base_filters=base_filters,
        parameter_map=parameter_map,
        zip_parameter=zip_parameter,
        market_address_source=market_address_source,
        zip_address_cte=zip_address_cte,
        address_cte=address_cte,
        pharmacy_code_materialization="MATERIALIZED " if zip_address_cte else "",
    )


def _partd_narrow_geo_cte(partd_table: str) -> str:
    return f"""
partd_by_npi AS (
    SELECT
        matched.npi9::bigint AS npi9,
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
    FROM (SELECT DISTINCT npi / 10 AS npi9 FROM market_addresses) market_npis
    JOIN LATERAL (
        SELECT market_npis.npi9, activity.medicare_active, activity.mail_order,
               activity.pharmacy_type, activity.effective_from, activity.effective_to
        FROM {partd_table} activity
        WHERE activity.npi < 1000000000 AND activity.npi = market_npis.npi9
        UNION ALL
        SELECT market_npis.npi9, activity.medicare_active, activity.mail_order,
               activity.pharmacy_type, activity.effective_from, activity.effective_to
        FROM {partd_table} activity
        WHERE activity.npi >= 1000000000
          AND activity.npi >= market_npis.npi9 * 10
          AND activity.npi <= LEAST(market_npis.npi9::numeric * 10 + 9, 9223372036854775807)::bigint
    ) matched ON TRUE
    GROUP BY 1
)"""


def _partd_market_dimension(*, has_partd: bool, is_narrow_geo: bool) -> _OptionalDimensionSql:
    facade = reports_facade()
    if not has_partd:
        empty_cte = """
partd_by_npi AS (
    SELECT NULL::bigint AS npi9, FALSE AS medicare_active, FALSE AS mail_order, NULL::text AS pharmacy_type
    WHERE FALSE
)"""
        return _OptionalDimensionSql(empty_cte, "", ("FALSE", "FALSE", "NULL::text"))
    partd_table = facade._qualified_table_name(facade.PartDPharmacyActivity.__table__)
    if is_narrow_geo:
        partd_cte = _partd_narrow_geo_cte(partd_table)
    else:
        partd_cte = f"""
partd_by_npi AS (
    SELECT
        (CASE WHEN npi >= 1000000000 THEN (npi / 10) ELSE npi END)::bigint AS npi9,
        BOOL_OR(medicare_active) FILTER (
            WHERE effective_from <= :as_of AND (effective_to IS NULL OR effective_to >= :as_of)
        ) AS medicare_active,
        BOOL_OR(COALESCE(mail_order, FALSE)) FILTER (
            WHERE effective_from <= :as_of AND (effective_to IS NULL OR effective_to >= :as_of)
        ) AS mail_order,
        MAX(pharmacy_type) FILTER (
            WHERE effective_from <= :as_of AND (effective_to IS NULL OR effective_to >= :as_of)
        ) AS pharmacy_type
    FROM {partd_table} activity
    GROUP BY 1
)"""
    return _OptionalDimensionSql(
        partd_cte,
        "LEFT JOIN partd_by_npi pd ON pd.npi9 = (a.npi / 10)",
        ("COALESCE(pd.medicare_active, FALSE)", "COALESCE(pd.mail_order, FALSE)", "pd.pharmacy_type"),
    )


def _license_market_dimension(*, has_license: bool, is_geo_filtered: bool) -> _OptionalDimensionSql:
    facade = reports_facade()
    if not has_license:
        empty_cte = """
license_by_npi AS (
    SELECT NULL::bigint AS npi, FALSE AS has_active_state_license, FALSE AS disciplinary_flag_any
    WHERE FALSE
)"""
        return _OptionalDimensionSql(empty_cte, "", ("FALSE", "FALSE"))
    license_table = facade._qualified_table_name(facade.PharmacyLicenseRecord.__table__)
    license_scope = (
        "\n    JOIN (SELECT DISTINCT npi::bigint AS npi FROM market_addresses) market_npis\n"
        "      ON market_npis.npi = license_record.npi"
        if is_geo_filtered
        else ""
    )
    license_cte = f"""
license_by_npi AS (
    SELECT
        license_record.npi::bigint AS npi,
        BOOL_OR(
            LOWER(COALESCE(license_record.license_status, '')) = 'active'
            AND (license_record.license_expiration_date IS NULL OR license_record.license_expiration_date >= :as_of)
        ) AS has_active_state_license,
        BOOL_OR(COALESCE(license_record.disciplinary_flag, FALSE)) AS disciplinary_flag_any
    FROM {license_table} license_record{license_scope}
    GROUP BY license_record.npi
)"""
    return _OptionalDimensionSql(
        license_cte,
        "LEFT JOIN license_by_npi pl ON pl.npi = a.npi",
        ("COALESCE(pl.has_active_state_license, FALSE)", "COALESCE(pl.disciplinary_flag_any, FALSE)"),
    )


_OTHER_ID_AGGREGATIONS_SQL = """
        BOOL_OR(
            LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%ncpdp%'
        ) AS has_ncpdp_identifier,
        BOOL_OR(
            REGEXP_REPLACE(COALESCE(oi.other_provider_identifier_type_code, ''), '^0+', '') = '1'
        ) AS has_medicaid_identifier,
        BOOL_OR(
            LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%railroad medicare%'
            OR LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%rr medicare%'
            OR LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%medicare railroad%'
        ) AS has_railroad_medicare_identifier,
        BOOL_OR(
            LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%ptan%'
            OR (
                REGEXP_REPLACE(COALESCE(oi.other_provider_identifier_type_code, ''), '^0+', '') = '1'
                AND (
                    LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%medicare%'
                    OR LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%rr medicare%'
                    OR LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%railroad medicare%'
                )
            )
        ) AS has_ptan_identifier,
        BOOL_OR(
            LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%clia%'
        ) AS has_clia_identifier,
        BOOL_OR(
            REGEXP_REPLACE(COALESCE(oi.other_provider_identifier_type_code, ''), '^0+', '') = '5'
            OR LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%medicare%'
            OR LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%ptan%'
            OR LOWER(COALESCE(oi.other_provider_identifier_issuer, '')) LIKE '%rr medicare%'
        ) AS has_medicare_identifier,
        COUNT(*) FILTER (
            WHERE COALESCE(oi.other_provider_identifier, '') <> ''
        )::int AS other_identifier_count"""


def _other_id_market_dimension(*, has_other_id: bool) -> _OptionalDimensionSql:
    facade = reports_facade()
    if not has_other_id:
        empty_cte = """
identifier_by_npi AS (
    SELECT
        NULL::bigint AS npi,
        FALSE AS has_ncpdp_identifier,
        FALSE AS has_medicaid_identifier,
        FALSE AS has_railroad_medicare_identifier,
        FALSE AS has_ptan_identifier,
        FALSE AS has_clia_identifier,
        FALSE AS has_medicare_identifier,
        0::int AS other_identifier_count
    WHERE FALSE
)"""
        empty_select = (
            "FALSE AS has_ncpdp_identifier, FALSE AS has_medicaid_identifier, "
            "FALSE AS has_railroad_medicare_identifier, FALSE AS has_ptan_identifier, "
            "FALSE AS has_clia_identifier, FALSE AS has_medicare_identifier, 0::int AS other_identifier_count"
        )
        return _OptionalDimensionSql(empty_cte, "", (empty_select,))
    other_id_table = facade._qualified_table_name(facade.NPIDataOtherIdentifier.__table__)
    other_id_cte = f"""
identifier_by_npi AS (
    SELECT
        b.npi,{_OTHER_ID_AGGREGATIONS_SQL}
    FROM (SELECT DISTINCT npi FROM base) b
    LEFT JOIN {other_id_table} oi ON oi.npi = b.npi
    GROUP BY b.npi
)"""
    other_id_select = (
        "COALESCE(ib.has_ncpdp_identifier, FALSE) AS has_ncpdp_identifier, "
        "COALESCE(ib.has_medicaid_identifier, FALSE) AS has_medicaid_identifier, "
        "COALESCE(ib.has_railroad_medicare_identifier, FALSE) AS has_railroad_medicare_identifier, "
        "COALESCE(ib.has_ptan_identifier, FALSE) AS has_ptan_identifier, "
        "COALESCE(ib.has_clia_identifier, FALSE) AS has_clia_identifier, "
        "COALESCE(ib.has_medicare_identifier, FALSE) AS has_medicare_identifier, "
        "COALESCE(ib.other_identifier_count, 0)::int AS other_identifier_count"
    )
    return _OptionalDimensionSql(other_id_cte, "LEFT JOIN identifier_by_npi ib ON ib.npi = s.npi", (other_id_select,))


def _staffing_market_dimension(*, include_staffing: bool, address_table_sql: str) -> _OptionalDimensionSql:
    facade = reports_facade()
    if not include_staffing:
        return _OptionalDimensionSql("", "", ("NULL::int AS estimated_pharmacist_count_proxy",))
    staffing_cte = f"""
, pharmacist_codes AS (
    SELECT COALESCE(ARRAY_AGG(int_code), ARRAY[]::integer[]) AS codes
    FROM mrf.nucc_taxonomy
    WHERE classification = 'Pharmacist'
)
, pharmacist_addresses AS (
    SELECT
        p.npi::bigint AS npi,
        UPPER(COALESCE(p.state_name, '')) AS state_code,
        REGEXP_REPLACE(COALESCE(p.telephone_number, ''), '[^0-9]', '', 'g') AS phone_digits
    FROM {address_table_sql} p
    CROSS JOIN pharmacist_codes pc
    WHERE {facade._report_address_type_clause("p")}
      AND p.taxonomy_array && pc.codes
      AND REGEXP_REPLACE(COALESCE(p.telephone_number, ''), '[^0-9]', '', 'g') <> ''
)
, staffing AS (
    SELECT
        swm.market_id,
        COALESCE(SUM(match_counts.pharmacist_count), 0)::int AS estimated_pharmacist_count_proxy
    FROM (
        SELECT DISTINCT market_id, npi, UPPER(COALESCE(state_name, '')) AS state_code, phone_digits
        FROM filtered_markets
        WHERE phone_digits <> ''
    ) swm
    LEFT JOIN LATERAL (
        SELECT COUNT(DISTINCT pa.npi)::int AS pharmacist_count
        FROM pharmacist_addresses pa
        WHERE pa.state_code = swm.state_code AND pa.phone_digits = swm.phone_digits
    ) match_counts ON TRUE
    GROUP BY swm.market_id
)"""
    return _OptionalDimensionSql(
        staffing_cte,
        "LEFT JOIN staffing st ON st.market_id = f.market_id",
        ("COALESCE(st.estimated_pharmacist_count_proxy, 0)::int AS estimated_pharmacist_count_proxy",),
    )


_MARKET_SHARE_SELECT_SQL = ",\n".join(
    f"""        CASE
            WHEN g.pharmacy_count > 0
            THEN ROUND((g.{count_col}::numeric / g.pharmacy_count), 4)
            ELSE 0
        END AS {share_col}"""
    for count_col, share_col in _MARKET_SHARE_COLUMNS
)

_MARKET_ROLLUP_CTES_SQL = f"""
grouped AS (
    SELECT
        market_id,
        MIN(market_scope) AS market_scope,
        MIN(market_name) AS market_name,
        MIN(market_state) AS market_state,
        MIN(market_city) AS market_city,
        MIN(market_county) AS market_county,
        MIN(market_zip) AS market_zip,
        COUNT(DISTINCT npi)::int AS pharmacy_count,
        COUNT(DISTINCT npi) FILTER (WHERE medicare_active)::int AS active_medicare_pharmacy_count,
        COUNT(DISTINCT npi) FILTER (WHERE chain_name IS NOT NULL)::int AS chain_count,
        COUNT(DISTINCT npi) FILTER (WHERE chain_name IS NULL)::int AS independent_count,
        COUNT(DISTINCT npi) FILTER (WHERE mail_order IS TRUE)::int AS mail_order_count,
        COUNT(DISTINCT npi) FILTER (WHERE mail_order IS NOT TRUE)::int AS retail_count,
        COUNT(DISTINCT npi) FILTER (WHERE has_active_state_license)::int AS license_coverage_count,
        COUNT(DISTINCT npi) FILTER (WHERE disciplinary_flag)::int AS disciplinary_flag_count,
        COUNT(DISTINCT npi) FILTER (WHERE has_ncpdp_identifier)::int AS ncpdp_registered_count,
        COUNT(DISTINCT npi) FILTER (WHERE has_medicaid_identifier)::int AS medicaid_identifier_count,
        COUNT(DISTINCT npi) FILTER (WHERE has_railroad_medicare_identifier)::int AS railroad_medicare_identifier_count,
        COUNT(DISTINCT npi) FILTER (WHERE has_ptan_identifier)::int AS ptan_identifier_count,
        COUNT(DISTINCT npi) FILTER (WHERE has_clia_identifier)::int AS clia_identifier_count,
        COUNT(DISTINCT npi) FILTER (WHERE has_medicare_identifier)::int AS medicare_identifier_count,
        COUNT(DISTINCT npi) FILTER (WHERE other_identifier_count > 0)::int AS other_identifier_npi_count
    FROM filtered_markets
    GROUP BY market_id
),
population_agg AS (
    SELECT market_id, COALESCE(SUM(zip_population), 0)::bigint AS population
    FROM (SELECT DISTINCT market_id, zip5, zip_population FROM filtered_markets) z
    GROUP BY market_id
),
chain_counts AS (
    SELECT market_id, chain_name, COUNT(DISTINCT npi)::int AS pharmacy_count
    FROM filtered_markets
    WHERE chain_name IS NOT NULL
    GROUP BY market_id, chain_name
),
chain_top AS (
    SELECT
        market_id,
        COALESCE(
            json_agg(
                json_build_object('chain', chain_name, 'pharmacy_count', pharmacy_count)
                ORDER BY pharmacy_count DESC, chain_name ASC
            ),
            '[]'::json
        ) AS top_chains
    FROM (
        SELECT market_id, chain_name, pharmacy_count,
               ROW_NUMBER() OVER (PARTITION BY market_id ORDER BY pharmacy_count DESC, chain_name ASC) AS rn
        FROM chain_counts
    ) ranked
    WHERE rn <= 5
    GROUP BY market_id
),
chain_max AS (
    SELECT market_id, COALESCE(MAX(pharmacy_count), 0)::int AS max_chain_count
    FROM chain_counts
    GROUP BY market_id
),
final AS (
    SELECT
        g.market_id, g.market_scope, g.market_name,
        g.market_state AS state, g.market_city AS city, g.market_county AS county, g.market_zip AS zip_code,
        g.pharmacy_count, g.active_medicare_pharmacy_count, g.chain_count, g.independent_count,
        g.mail_order_count, g.retail_count, g.license_coverage_count, g.disciplinary_flag_count,
        g.ncpdp_registered_count, g.medicaid_identifier_count, g.railroad_medicare_identifier_count,
        g.ptan_identifier_count, g.clia_identifier_count, g.medicare_identifier_count,
        g.other_identifier_npi_count,
        COALESCE(p.population, 0)::bigint AS population,
        CASE
            WHEN COALESCE(p.population, 0) > 0
            THEN ROUND((g.pharmacy_count::numeric * 100000.0) / p.population, 2)
            ELSE NULL
        END AS pharmacies_per_100k,
{_MARKET_SHARE_SELECT_SQL},
        CASE
            WHEN g.pharmacy_count > 0
            THEN ROUND((COALESCE(cm.max_chain_count, 0)::numeric / g.pharmacy_count), 4)
            ELSE 0
        END AS chain_concentration,
        CASE
            WHEN g.pharmacy_count > 0
            THEN ROUND(
                100.0 * (
                    0.35 * LEAST(
                        COALESCE((g.pharmacy_count::numeric * 100000.0) / NULLIF(p.population, 0), 0) / 40.0, 1.0
                    )
                    + 0.25 * (g.active_medicare_pharmacy_count::numeric / g.pharmacy_count)
                    + 0.10 * (g.mail_order_count::numeric / g.pharmacy_count)
                    + 0.15 * (g.license_coverage_count::numeric / g.pharmacy_count)
                    + 0.15 * (1.0 - (COALESCE(cm.max_chain_count, 0)::numeric / g.pharmacy_count))
                ), 2
            )
            ELSE 0
        END AS access_score,
        COALESCE(ct.top_chains, '[]'::json) AS top_chains
    FROM grouped g
    LEFT JOIN population_agg p ON p.market_id = g.market_id
    LEFT JOIN chain_top ct ON ct.market_id = g.market_id
    LEFT JOIN chain_max cm ON cm.market_id = g.market_id
)"""


def _build_scoped_market_ctes(
    spec: MarketSqlSpec,
    other_id_dim: _OptionalDimensionSql,
    parameter_map: dict[str, Any],
) -> str:
    scope_cfg = scope_sql(spec.scope)
    scoped_filters: list[str] = []
    if spec.chain:
        if spec.chain == "independent":
            scoped_filters.append("s.chain_name IS NULL")
        else:
            scoped_filters.append("s.chain_name = :chain")
            parameter_map["chain"] = spec.chain
    scoped_where = " AND ".join(scoped_filters) if scoped_filters else "1=1"
    if spec.market_id_filter:
        parameter_map["market_id"] = spec.market_id_filter
    return f"""{other_id_dim.cte},
scoped AS (
    SELECT s.*, {other_id_dim.fields[0]}
    FROM base s
    {other_id_dim.join}
    WHERE {scoped_where if not spec.market_id_filter else "1=1"}
),
scoped_with_market AS (
    SELECT s.*, {scope_cfg["market_id"]} AS market_id, '{spec.scope}'::text AS market_scope,
           {scope_cfg["market_name"]} AS market_name, {scope_cfg["market_state"]} AS market_state,
           {scope_cfg["market_city"]} AS market_city, {scope_cfg["market_county"]} AS market_county,
           {scope_cfg["market_zip"]} AS market_zip
    FROM scoped s
),
filtered_markets AS (
    SELECT * FROM scoped_with_market swm
    WHERE {("swm.market_id = :market_id" if spec.market_id_filter else "1=1")}
),"""


def _build_market_base_cte(
    spec: MarketSqlSpec,
    address_parts: _MarketAddressParts,
    partd_dim: _OptionalDimensionSql,
    license_dim: _OptionalDimensionSql,
    other_id_dim: _OptionalDimensionSql,
) -> str:
    facade = reports_facade()
    chain_case = facade._chain_case_sql(
        "LOWER(COALESCE(n.provider_organization_name, '') || ' ' || COALESCE(n.do_business_as_text, ''))"
    )
    partd_active, partd_mail_order, partd_type = partd_dim.fields
    license_active, disciplinary_flag = license_dim.fields
    scoped_ctes = _build_scoped_market_ctes(spec, other_id_dim, address_parts.parameter_map)
    return f"""
WITH pharmacy_codes AS {address_parts.pharmacy_code_materialization}(
    SELECT COALESCE(ARRAY_AGG(int_code), ARRAY[]::integer[]) AS codes
    FROM mrf.nucc_taxonomy
    WHERE classification = 'Pharmacy'
),{address_parts.zip_address_cte}
market_addresses AS {address_parts.address_cte} (
    SELECT a.npi, a.city_name, a.state_name, {address_parts.address_zip5_expr} AS zip5,
           a.telephone_number, g.county_name, COALESCE(g.population, 0)::bigint AS zip_population
    FROM {address_parts.market_address_source} a
    LEFT JOIN mrf.geo_zip_lookup g ON g.zip_code = {address_parts.address_zip5_expr}
    CROSS JOIN pharmacy_codes pc
    WHERE {" AND ".join(address_parts.base_filters)}
),
{partd_dim.cte},
{license_dim.cte},
base AS (
    SELECT a.npi::bigint AS npi, a.city_name, a.state_name, a.zip5, a.county_name, a.zip_population,
           REGEXP_REPLACE(COALESCE(a.telephone_number, ''), '[^0-9]', '', 'g') AS phone_digits,
           n.provider_organization_name, n.do_business_as_text, {chain_case} AS chain_name,
           {partd_active} AS medicare_active, {partd_mail_order} AS mail_order, {partd_type} AS pharmacy_type,
           {license_active} AS has_active_state_license, {disciplinary_flag} AS disciplinary_flag
    FROM market_addresses a
    JOIN mrf.npi n ON n.npi = a.npi
    {partd_dim.join}
    {license_dim.join}
),
{scoped_ctes}"""


def build_market_sql(spec: MarketSqlSpec) -> tuple[str, str, dict[str, Any]]:
    """Build count SQL, paginated data SQL, and bound parameters for market summaries."""
    address_parts = _build_market_address_parts(spec)
    is_narrow_geo = bool(address_parts.zip_parameter or spec.city or spec.county)
    is_geo_filtered = any((spec.state, spec.city, spec.county, address_parts.zip_parameter))
    partd_dim = _partd_market_dimension(has_partd=spec.has_partd, is_narrow_geo=is_narrow_geo)
    license_dim = _license_market_dimension(has_license=spec.has_license, is_geo_filtered=is_geo_filtered)
    other_id_dim = _other_id_market_dimension(has_other_id=spec.has_other_id)
    staffing_dim = _staffing_market_dimension(
        include_staffing=spec.include_staffing, address_table_sql=address_parts.filtered_address_sql
    )
    base_cte = _build_market_base_cte(spec, address_parts, partd_dim, license_dim, other_id_dim)
    cte = f"{base_cte}\n{_MARKET_ROLLUP_CTES_SQL}\n{staffing_dim.cte}\n"
    count_sql = cte + "\nSELECT COUNT(*)::int AS total FROM final f;"
    data_sql = (
        cte
        + f"""
SELECT
    f.*,
    {staffing_dim.fields[0]},
    COUNT(*) OVER()::int AS total_count
FROM final f
{staffing_dim.join}
ORDER BY {sort_expression(spec.sort)} {spec.order.upper()} NULLS LAST, f.market_id ASC
LIMIT :limit OFFSET :offset;
"""
    )
    return count_sql, data_sql, address_parts.parameter_map


def normalize_market_summary_metrics(market_row_dict: dict[str, Any], *, include_staffing: bool) -> dict[str, Any]:
    """Normalize integer/float market metrics and recompute deterministic access score."""
    facade = reports_facade()
    metric_by_name: dict[str, Any] = {
        metric_name: facade._coerce_int(market_row_dict.get(column_name))
        for metric_name, column_name in MARKET_INTEGER_METRICS
    }
    metric_by_name.update(
        {
            metric_name: facade._coerce_float(market_row_dict.get(column_name))
            for metric_name, column_name in MARKET_FLOAT_METRICS
        }
    )
    metric_by_name["estimated_pharmacist_count_proxy"] = (
        facade._coerce_int(market_row_dict.get("estimated_pharmacist_count_proxy")) if include_staffing else None
    )
    metric_by_name["top_chains"] = hydrate_top_chains(market_row_dict.get("top_chains"))
    score = score_components(metric_by_name)
    metric_by_name.update(
        {
            "pharmacies_per_100k": score["density_per_100k"],
            "active_medicare_share": score["medicare_share"],
            "mail_order_share": score["mail_order_share"],
            "license_coverage_share": score["license_share"],
            "access_score": score["access_score"],
        }
    )
    return metric_by_name


def normalize_market_summary(market_row: Any, query: Any) -> dict[str, Any]:
    """Shape one database market summary row into the public API response entry."""
    market_row_dict = dict(market_row)
    market_row_dict.pop("total_count", None)
    return {
        "market_id": str(market_row_dict.get("market_id") or ""),
        "market_scope": str(market_row_dict.get("market_scope") or query.scope),
        "market_name": market_row_dict.get("market_name"),
        "state": market_row_dict.get("state"),
        "city": market_row_dict.get("city"),
        "county": market_row_dict.get("county"),
        "zip_code": market_row_dict.get("zip_code"),
        "metrics": normalize_market_summary_metrics(
            market_row_dict,
            include_staffing=query.include_staffing,
        ),
    }

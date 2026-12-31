# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Index status, pharmacy staffing, and enrolled facility-provider route handlers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import sanic.exceptions
from sanic import response
from sqlalchemy.sql import text

from api.network_address_scope import _request_selector
from api.npi import npi_endpoint
from api.provider_autocomplete_sql import _provider_display_name_from_mapping
from api.provider_geo_sql import normalize_state_filter as _normalize_state_filter
from api.provider_list_sql import _extract_name_filters
from db.models import NPIData, NPIDataTaxonomy, NUCCTaxonomy


@dataclass(frozen=True, slots=True)
class _FacilityProviderQuery:
    facility_type: str
    enrollment_model: Any
    ccn: str | None
    organization_name: str | None
    city: str | None
    state: str | None
    reporting_year: int | None
    limit: int
    offset: int
    stats_limit: int
    include_specialty_stats: bool


async def run_npi_index_status(request: Any) -> Any:
    """Return NPI dataset counts and service release metadata."""
    ep = npi_endpoint()
    npi_count, npi_address_count = await ep._compute_npi_counts()
    status_map = {
        "date": datetime.now(UTC).replace(tzinfo=None).isoformat(),
        "release": request.app.config.get("RELEASE"),
        "environment": request.app.config.get("ENVIRONMENT"),
        "product_count": npi_count,
        "import_log_errors": npi_address_count,
    }
    return response.json(status_map)


async def run_active_pharmacists(request: Any) -> Any:
    """Count active pharmacists linked to pharmacies by contact data."""
    ep = npi_endpoint()
    request_session = ep._request_session(request)
    state = request.args.get("state", None)
    specialization = request.args.get("specialization", None)
    state = state.upper() if state and len(state) == 2 else None
    address_table_sql = await ep._address_serving_table_sql(
        {"npi", "type", "state_name", "telephone_number", "taxonomy_array"},
        session=request_session,
    )
    sql = text(
        """
        WITH pharmacy_taxonomy AS (
            SELECT ARRAY_AGG(int_code) AS codes
            FROM mrf.nucc_taxonomy
            WHERE classification = 'Pharmacy'
        ),
        pharmacist_taxonomy AS (
            SELECT ARRAY_AGG(int_code) AS codes
            FROM mrf.nucc_taxonomy
            WHERE
               """
        + ("specialization= :specialization" if specialization else "classification = 'Pharmacist'")
        + f"""
        )
        SELECT COUNT(DISTINCT phm.npi) AS active_pharmacist_count
        FROM {address_table_sql} ph
        JOIN {address_table_sql} phm
          ON ph.telephone_number = phm.telephone_number
         AND phm.type = 'primary'
         AND ph.type = 'primary'
         AND ph.state_name = phm.state_name
        WHERE ph.taxonomy_array && (SELECT codes FROM pharmacy_taxonomy)
          AND phm.taxonomy_array && (SELECT codes FROM pharmacist_taxonomy)
        """
        + ("\n          AND ph.state_name = :state" if state else "")
    )
    async with ep.db.acquire() as conn:
        pharmacist_count_row = await conn.first(sql, state=state, specialization=specialization)
    return response.json({"count": pharmacist_count_row[0] if pharmacist_count_row else 0})


async def run_pharmacists_in_pharmacies(request: Any) -> Any:
    """Count pharmacists linked to pharmacies matching requested names."""
    ep = npi_endpoint()
    request_session = ep._request_session(request)
    names = _extract_name_filters(request)
    if not names:
        return response.json({"count": 0})
    name_clause, name_params = ep._names_like_filter_clause("d", names)
    address_table_sql = await ep._address_serving_table_sql(
        {"npi", "type", "state_name", "telephone_number", "taxonomy_array"},
        session=request_session,
    )
    sql = text(
        f"""
        WITH pharmacy_taxonomy AS (
            SELECT ARRAY_AGG(int_code) AS codes
            FROM mrf.nucc_taxonomy
            WHERE classification = 'Pharmacy'
        ),
        pharmacist_taxonomy AS (
            SELECT ARRAY_AGG(int_code) AS codes
            FROM mrf.nucc_taxonomy
            WHERE classification = 'Pharmacist'
        )
        SELECT COUNT(DISTINCT phm.npi) AS pharmacist_count
        FROM {address_table_sql} ph
        JOIN {address_table_sql} phm
          ON ph.telephone_number = phm.telephone_number
         AND phm.type = 'primary'
         AND ph.type = 'primary'
         AND ph.state_name = phm.state_name
        JOIN mrf.npi d ON ph.npi = d.npi
        WHERE ph.taxonomy_array && (SELECT codes FROM pharmacy_taxonomy)
          AND phm.taxonomy_array && (SELECT codes FROM pharmacist_taxonomy)
          AND ({name_clause})
    """
    )
    async with ep.db.acquire() as conn:
        pharmacist_count_row = await conn.first(sql, **name_params)
    return response.json({"count": pharmacist_count_row[0] if pharmacist_count_row else 0})


_PHARMACY_HISTOGRAM_BUCKETS_SQL = "\n".join(
    f"            WHEN pharmacist_count = {bucket} THEN '{bucket}'" for bucket in range(26)
)


def _pharmacy_staffing_base_cte(
    address_table_sql: str,
    *,
    name_clause: str,
    state: str | None,
) -> str:
    state_filter_addr = "AND a.state_name = :state" if state else ""
    state_filter_join = "AND ph.state_name = pc.state_name" + (" AND ph.state_name = :state" if state else "")
    return f"""
        WITH target_npi AS (
            SELECT npi
              FROM mrf.npi AS d
             WHERE {"1=1" if not name_clause else name_clause}
        ),
        pharmacy_taxonomy AS (
            SELECT ARRAY_AGG(int_code) AS codes
            FROM mrf.nucc_taxonomy
            WHERE classification = 'Pharmacy'
        ),
        pharmacist_taxonomy AS (
            SELECT ARRAY_AGG(int_code) AS codes
            FROM mrf.nucc_taxonomy
            WHERE classification = 'Pharmacist'
        ),
        pharmacy_subset AS (
            SELECT a.npi, a.telephone_number, a.state_name
              FROM {address_table_sql} AS a, pharmacy_taxonomy AS pc
             WHERE a.npi IN (SELECT npi FROM target_npi)
               AND a.type = 'primary'
               AND a.taxonomy_array && pc.codes
               AND a.telephone_number IS NOT NULL
               {state_filter_addr}
        ),
        pharmacist_subset AS (
            SELECT a.npi, a.telephone_number, a.state_name
              FROM {address_table_sql} AS a, pharmacist_taxonomy AS pc
             WHERE a.type = 'primary'
               AND a.taxonomy_array && pc.codes
               {("AND a.state_name = :state" if state else "")}
        ),
        pharmacist_counts AS (
            SELECT phm.telephone_number,
                   phm.state_name,
                   COUNT(DISTINCT phm.npi) AS pharmacist_count
              FROM pharmacist_subset AS phm
             WHERE phm.telephone_number IN (SELECT telephone_number FROM pharmacy_subset)
          GROUP BY phm.telephone_number, phm.state_name
        ),
        pharmacy_counts AS (
            SELECT ph.npi AS pharmacy_npi,
                   COALESCE(d.provider_organization_name, d.provider_last_name) AS pharmacy_name,
                   COALESCE(pc.pharmacist_count, 0) AS pharmacist_count
              FROM pharmacy_subset AS ph
              JOIN mrf.npi AS d ON ph.npi = d.npi
         LEFT JOIN pharmacist_counts AS pc
                ON pc.telephone_number = ph.telephone_number
               {state_filter_join}
        )
    """


async def run_pharmacists_per_pharmacy(request: Any) -> Any:
    """Return pharmacist staffing counts grouped by pharmacy."""
    ep = npi_endpoint()
    request_session = ep._request_session(request)
    raw_state = request.args.get("state", None)
    state = raw_state.upper() if raw_state and len(raw_state) == 2 else None
    names = _extract_name_filters(request)
    is_detailed = str(request.args.get("detailed", "")).lower() in ("1", "true", "yes")
    query_param_map: dict[str, Any] = {"state": state} if state else {}
    name_clause = ""
    if names:
        name_clause, name_query_param_map = ep._names_like_filter_clause("d", names)
        query_param_map.update(name_query_param_map)
    address_table_sql = await ep._address_serving_table_sql(
        {"npi", "type", "state_name", "telephone_number", "taxonomy_array"},
        session=request_session,
    )
    base_cte = _pharmacy_staffing_base_cte(address_table_sql, name_clause=name_clause, state=state)
    histogram_sql = text(
        base_cte
        + f"""
        SELECT CASE
{_PHARMACY_HISTOGRAM_BUCKETS_SQL}
            ELSE '25+'
        END AS pharmacist_group,
        COUNT(*) AS pharmacy_count
        FROM pharmacy_counts
        GROUP BY pharmacist_group
        ORDER BY pharmacist_group DESC
    """
    )
    detail_sql = text(
        base_cte
        + """
        SELECT pharmacy_npi, pharmacy_name, pharmacist_count
          FROM pharmacy_counts
         ORDER BY pharmacist_count DESC, pharmacy_npi
        """
    )
    async with ep.db.acquire() as conn:
        histogram_rows = await conn.all(histogram_sql, **query_param_map)
        detail_rows = await conn.all(detail_sql, **query_param_map) if is_detailed else []
    response_map: dict[str, Any] = {
        "histogram": [
            {"pharmacist_group": histogram_row[0], "pharmacy_count": histogram_row[1]}
            for histogram_row in histogram_rows
        ]
    }
    if is_detailed:
        response_map["rows"] = [
            {
                "pharmacy_npi": detail_row[0],
                "pharmacy_name": detail_row[1],
                "pharmacist_count": detail_row[2],
            }
            for detail_row in detail_rows
        ]
    return response.json(response_map)


def _parse_facility_provider_query(request: Any) -> _FacilityProviderQuery:
    ep = npi_endpoint()
    facility_type_raw = ep._normalize_text_filter(
        request.args.get("facility_type"),
        param_name="facility_type",
        max_length=32,
    )
    facility_type = (facility_type_raw or "hospital").lower()
    enrollment_model = ep.FACILITY_ENROLLMENT_MODELS.get(facility_type)
    if enrollment_model is None:
        allowed = ", ".join(sorted(ep.FACILITY_ENROLLMENT_MODELS.keys()))
        raise sanic.exceptions.InvalidUsage(f"Parameter 'facility_type' must be one of: {allowed}")
    ccn = ep._normalize_ccn_filter(request.args.get("ccn"))
    organization_name = ep._normalize_text_filter(
        request.args.get("organization_name"),
        param_name="organization_name",
        max_length=256,
    )
    city = ep._normalize_text_filter(request.args.get("city"), param_name="city", max_length=128)
    state = _normalize_state_filter(request.args.get("state"))
    reporting_year = ep._parse_optional_bounded_int(
        request.args.get("reporting_year"),
        param_name="reporting_year",
        minimum=1990,
        maximum=3000,
    )
    limit = ep._parse_bounded_int(request.args.get("limit"), param_name="limit", default=50, minimum=1, maximum=200)
    offset = ep._parse_bounded_int(
        request.args.get("offset"), param_name="offset", default=0, minimum=0, maximum=1_000_000
    )
    stats_limit = ep._parse_bounded_int(
        request.args.get("stats_limit"), param_name="stats_limit", default=100, minimum=1, maximum=500
    )
    include_specialty_stats = ep._is_truthy_arg(request.args.get("include_specialty_stats"), default=True)
    if ccn is None and organization_name is None:
        raise sanic.exceptions.InvalidUsage("At least one facility locator is required: ccn or organization_name")
    return _FacilityProviderQuery(
        facility_type=facility_type,
        enrollment_model=enrollment_model,
        ccn=ccn,
        organization_name=organization_name,
        city=city,
        state=state,
        reporting_year=reporting_year,
        limit=limit,
        offset=offset,
        stats_limit=stats_limit,
        include_specialty_stats=include_specialty_stats,
    )


def _facility_where_clause(query: _FacilityProviderQuery, facility_ccn_expr: str) -> tuple[str, dict[str, Any]]:
    where_clauses = ["1=1"]
    query_parameter_map: dict[str, Any] = {}
    if query.ccn:
        where_clauses.append(f"UPPER(REPLACE({facility_ccn_expr}, ' ', '')) = :ccn")
        query_parameter_map["ccn"] = query.ccn
    if query.organization_name:
        where_clauses.append(
            "LOWER(COALESCE(h.organization_name, '') || ' ' || COALESCE(h.doing_business_as_name, '')) "
            "LIKE :organization_name"
        )
        query_parameter_map["organization_name"] = f"%{query.organization_name.lower()}%"
    if query.city:
        where_clauses.append("UPPER(COALESCE(h.city, '')) = :city")
        query_parameter_map["city"] = query.city.upper()
    if query.state:
        where_clauses.append("UPPER(COALESCE(h.state, '')) = :state")
        query_parameter_map["state"] = query.state
    if query.reporting_year is not None:
        where_clauses.append("h.reporting_year = :reporting_year")
        query_parameter_map["reporting_year"] = query.reporting_year
    return " AND ".join(where_clauses), query_parameter_map


def _facility_summary_queries(
    table_name: str,
    where_sql: str,
    facility_ccn_expr: str,
) -> tuple[Any, Any]:
    total_sql = text(
        f"""
        SELECT COUNT(DISTINCT h.npi) AS total_providers
          FROM mrf.{table_name} h
         WHERE {where_sql}
        """
    )
    facilities_sql = text(
        f"""
        SELECT
            x.facility_ccn,
            x.organization_name,
            x.doing_business_as_name,
            x.city,
            x.state,
            COUNT(DISTINCT x.npi) AS provider_count
          FROM (
                SELECT
                    h.npi,
                    {facility_ccn_expr} AS facility_ccn,
                    h.organization_name,
                    h.doing_business_as_name,
                    h.city,
                    h.state
                  FROM mrf.{table_name} h
                 WHERE {where_sql}
          ) AS x
         GROUP BY x.facility_ccn, x.organization_name, x.doing_business_as_name, x.city, x.state
         ORDER BY provider_count DESC, x.organization_name ASC NULLS LAST, x.facility_ccn ASC NULLS LAST
         LIMIT 25
        """
    )
    return total_sql, facilities_sql


def _facility_providers_query(
    table_name: str,
    where_sql: str,
    facility_ccn_expr: str,
    practice_location_expr: str,
) -> Any:
    return text(
        f"""
        WITH filtered AS (
            SELECT h.*
              FROM mrf.{table_name} h
             WHERE {where_sql}
        ),
        latest AS (
            SELECT DISTINCT ON (h.npi)
                h.npi, h.reporting_year, {facility_ccn_expr} AS facility_ccn,
                h.organization_name, h.doing_business_as_name,
                h.city AS facility_city, h.state AS facility_state, h.zip_code AS facility_zip_code,
                h.provider_type_code AS enrollment_provider_type_code,
                h.provider_type_text AS enrollment_provider_type_text,
                {practice_location_expr}
              FROM filtered h
             ORDER BY h.npi, h.reporting_year DESC NULLS LAST, h.imported_at DESC NULLS LAST
        ),
        taxonomy_choice AS (
            SELECT DISTINCT ON (t.npi)
                t.npi, t.healthcare_provider_taxonomy_code AS taxonomy_code
              FROM mrf.{NPIDataTaxonomy.__tablename__} t
             WHERE t.npi IN (SELECT npi FROM latest)
             ORDER BY
                t.npi,
                CASE WHEN UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y' THEN 0 ELSE 1 END,
                t.checksum
        )
        SELECT
            l.npi, l.reporting_year, l.facility_ccn, l.organization_name, l.doing_business_as_name,
            l.facility_city, l.facility_state, l.facility_zip_code,
            l.enrollment_provider_type_code, l.enrollment_provider_type_text, l.practice_location_type,
            d.entity_type_code, d.provider_first_name, d.provider_last_name, d.provider_organization_name,
            d.city_name AS provider_city, d.state_name AS provider_state,
            tc.taxonomy_code, nt.display_name AS specialty_display_name,
            nt.classification AS specialty_classification, nt.section AS specialty_section
          FROM latest l
          LEFT JOIN mrf.{NPIData.__tablename__} d ON d.npi = l.npi
          LEFT JOIN taxonomy_choice tc ON tc.npi = l.npi
          LEFT JOIN mrf.{NUCCTaxonomy.__tablename__} nt ON nt.code = tc.taxonomy_code
         ORDER BY l.reporting_year DESC NULLS LAST, l.npi
         LIMIT :limit OFFSET :offset
        """
    )


def _facility_specialty_query(table_name: str, where_sql: str) -> Any:
    return text(
        f"""
        WITH filtered AS (
            SELECT h.npi FROM mrf.{table_name} h WHERE {where_sql} GROUP BY h.npi
        ),
        taxonomy_choice AS (
            SELECT DISTINCT ON (t.npi)
                t.npi, t.healthcare_provider_taxonomy_code AS taxonomy_code
              FROM mrf.{NPIDataTaxonomy.__tablename__} t
             WHERE t.npi IN (SELECT npi FROM filtered)
             ORDER BY
                t.npi,
                CASE WHEN UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y' THEN 0 ELSE 1 END,
                t.checksum
        )
        SELECT
            COALESCE(nt.display_name, 'Unknown') AS specialty,
            COALESCE(nt.classification, 'Unknown') AS classification,
            COUNT(*) AS provider_count
          FROM filtered f
          LEFT JOIN taxonomy_choice tc ON tc.npi = f.npi
          LEFT JOIN mrf.{NUCCTaxonomy.__tablename__} nt ON nt.code = tc.taxonomy_code
         GROUP BY specialty, classification
         ORDER BY provider_count DESC, specialty ASC
         LIMIT :stats_limit
        """
    )


async def _execute_facility_queries(
    request_session: Any,
    statements: tuple[Any, Any, Any, Any],
    query_parameter_map: dict[str, Any],
    execute_parameter_map: dict[str, Any],
    *,
    include_specialty_stats: bool,
) -> tuple[Any, Any, Any, Any]:
    total_sql, facilities_sql, providers_sql, specialty_sql = statements
    if request_session is not None:
        return (
            await request_session.execute(total_sql, query_parameter_map),
            await request_session.execute(facilities_sql, query_parameter_map),
            await request_session.execute(providers_sql, execute_parameter_map),
            await request_session.execute(specialty_sql, execute_parameter_map) if include_specialty_stats else None,
        )
    async with npi_endpoint().db.session() as session:
        return (
            await session.execute(total_sql, query_parameter_map),
            await session.execute(facilities_sql, query_parameter_map),
            await session.execute(providers_sql, execute_parameter_map),
            await session.execute(specialty_sql, execute_parameter_map) if include_specialty_stats else None,
        )


def _format_facility_provider_rows(
    provider_records: list[Any],
    facility_type: str,
) -> list[dict[str, Any]]:
    providers: list[dict[str, Any]] = []
    for provider_record in provider_records:
        mapping = provider_record._mapping
        providers.append(
            {
                "npi": int(mapping.get("npi")) if mapping.get("npi") is not None else None,
                "provider_name": _provider_display_name_from_mapping(mapping),
                "entity_type_code": mapping.get("entity_type_code"),
                "provider_city": mapping.get("provider_city"),
                "provider_state": mapping.get("provider_state"),
                "taxonomy_code": mapping.get("taxonomy_code"),
                "specialty": mapping.get("specialty_display_name") or "Unknown",
                "specialty_classification": mapping.get("specialty_classification"),
                "specialty_section": mapping.get("specialty_section"),
                "facility": {
                    "facility_type": facility_type,
                    "ccn": mapping.get("facility_ccn"),
                    "organization_name": mapping.get("organization_name"),
                    "doing_business_as_name": mapping.get("doing_business_as_name"),
                    "city": mapping.get("facility_city"),
                    "state": mapping.get("facility_state"),
                    "zip_code": mapping.get("facility_zip_code"),
                    "reporting_year": mapping.get("reporting_year"),
                    "practice_location_type": mapping.get("practice_location_type"),
                    "provider_type_code": mapping.get("enrollment_provider_type_code"),
                    "provider_type_text": mapping.get("enrollment_provider_type_text"),
                },
            }
        )
    return providers


def _facility_base_query_map(query: _FacilityProviderQuery) -> dict[str, Any]:
    return {
        "facility_type": query.facility_type,
        "ccn": query.ccn,
        "organization_name": query.organization_name,
        "city": query.city,
        "state": query.state,
        "reporting_year": query.reporting_year,
        "limit": query.limit,
        "offset": query.offset,
    }


def _build_facility_response_map(
    query: _FacilityProviderQuery,
    base_query_map: dict[str, Any],
    total_result: Any,
    facility_result: Any,
    providers_result: Any,
    specialty_result: Any,
) -> dict[str, Any]:
    total_row = total_result.first()
    response_map: dict[str, Any] = {
        "query": {
            **base_query_map,
            "include_specialty_stats": query.include_specialty_stats,
            "stats_limit": query.stats_limit,
        },
        "total_providers": int((total_row._mapping.get("total_providers") if total_row else 0) or 0),
        "matched_facilities": [
            {
                "ccn": facility_record._mapping.get("facility_ccn"),
                "organization_name": facility_record._mapping.get("organization_name"),
                "doing_business_as_name": facility_record._mapping.get("doing_business_as_name"),
                "city": facility_record._mapping.get("city"),
                "state": facility_record._mapping.get("state"),
                "provider_count": int(facility_record._mapping.get("provider_count") or 0),
            }
            for facility_record in facility_result.all()
        ],
        "providers": _format_facility_provider_rows(providers_result.all(), query.facility_type),
    }
    if query.include_specialty_stats and specialty_result is not None:
        response_map["specialty_stats"] = [
            {
                "specialty": specialty_record._mapping.get("specialty"),
                "classification": specialty_record._mapping.get("classification"),
                "provider_count": int(specialty_record._mapping.get("provider_count") or 0),
            }
            for specialty_record in specialty_result.all()
        ]
    return response_map


async def run_facility_connected_providers(request: Any) -> Any:
    """Return providers connected to a requested enrolled facility."""
    ep = npi_endpoint()
    if _request_selector(request, None) is not None:
        raise sanic.exceptions.InvalidUsage("Canonical network selectors are not supported for facility relationships.")
    request_session = ep._request_session(request)
    query = _parse_facility_provider_query(request)
    table_name = query.enrollment_model.__tablename__
    base_query_map = _facility_base_query_map(query)
    if not await ep._is_table_available(table_name, session=request_session):
        empty_map: dict[str, Any] = {
            "query": base_query_map,
            "total_providers": 0,
            "matched_facilities": [],
            "providers": [],
        }
        if query.include_specialty_stats:
            empty_map["specialty_stats"] = []
        return response.json(empty_map, default=str)
    model_columns = ep._model_table_columns(query.enrollment_model)
    facility_ccn_expr = (
        "COALESCE(NULLIF(BTRIM(h.cah_or_hospital_ccn), ''), NULLIF(BTRIM(h.ccn), ''))"
        if "cah_or_hospital_ccn" in model_columns
        else "NULLIF(BTRIM(h.ccn), '')"
    )
    practice_location_expr = (
        "h.practice_location_type AS practice_location_type"
        if "practice_location_type" in model_columns
        else "NULL::varchar AS practice_location_type"
    )
    where_sql, query_parameter_map = _facility_where_clause(query, facility_ccn_expr)
    total_sql, facilities_sql = _facility_summary_queries(table_name, where_sql, facility_ccn_expr)
    providers_sql = _facility_providers_query(table_name, where_sql, facility_ccn_expr, practice_location_expr)
    specialty_sql = _facility_specialty_query(table_name, where_sql)
    execute_parameter_map = {
        **query_parameter_map,
        "limit": query.limit,
        "offset": query.offset,
        "stats_limit": query.stats_limit,
    }
    total_result, facility_result, providers_result, specialty_result = await _execute_facility_queries(
        request_session,
        (total_sql, facilities_sql, providers_sql, specialty_sql),
        query_parameter_map,
        execute_parameter_map,
        include_specialty_stats=query.include_specialty_stats,
    )
    return response.json(
        _build_facility_response_map(
            query, base_query_map, total_result, facility_result, providers_result, specialty_result
        ),
        default=str,
    )

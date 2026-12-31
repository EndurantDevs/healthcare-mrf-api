# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prescription provider search, provider utilization, detail, and benchmark services."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, NamedTuple

import sanic.exceptions
from sanic import response
from sanic.exceptions import InvalidUsage
from sqlalchemy import String, and_, cast, func, literal, or_, select

from api.address_source_filter import parse_min_address_sources
from api.code_systems import INTERNAL_RX_CODE_SYSTEM
from api.endpoint.pagination import PaginationParams, parse_pagination
from api.pricing.parsing import (
    MAX_LIMIT,
    apply_ordering,
    get_session,
    normalize_code_system,
    normalize_order,
    parse_float,
    parse_int,
    row_to_dict,
)
from api.pricing.taxonomy_evidence import apply_prescription_code_preferences
from api.pricing_response_aliases import (
    _normalize_prescription_payload,
    _normalize_prescription_provider_aggregate,
)
from api.provider_detail_sql import any_string_filter


@dataclass(frozen=True)
class PrescriptionsDeps:
    """Injected table metadata and lookup hooks for prescription pricing endpoints."""

    provider_prescription_table: Any
    is_table_available: Callable[[Any, str], Awaitable[bool]]
    resolve_year: Callable[[Any, Any, int | None], Awaitable[tuple[int, str]]]
    provider_type_filter_clause: Callable[..., Awaitable[tuple[Any, Any]]]
    query_terminology: Callable[..., Awaitable[list[dict[str, Any]]]]
    internal_rx_codes_from_terminology: Callable[[Any, list[dict[str, Any]]], Awaitable[list[str]]]
    resolve_internal_rx_codes_for_request: Callable[..., Awaitable[tuple[list[str], dict[str, Any]]]]
    resolve_external_rx_codes_for_internal: Callable[[Any, list[str]], Awaitable[dict[str, dict[str, list[str]]]]]
    provider_prescription_list_where: Callable[..., Awaitable[tuple[Any, dict[str, Any] | None]]] | None = None
    prescription_provider_where_clause: Callable[..., Any] | None = None


class _ProvidersByPrescriptionInput(NamedTuple):
    minimum_sources: int
    pagination: PaginationParams
    year: int | None
    min_claims: float | None
    min_total_cost: float | None
    state: str
    city: str
    zip5: str
    specialty: str
    query_text: str
    code: str


class PrescriptionProviderFilters(NamedTuple):
    """Normalized filter predicates for prescription-provider listing queries."""

    state: str
    city: str
    specialty: str
    search_query: str
    min_claims: float | None
    min_total_cost: float | None


class PrescriptionProviderRequest(NamedTuple):
    """Parsed pagination, year, and filter parameters for prescription providers."""

    pagination: PaginationParams
    requested_year: int | None
    filters: PrescriptionProviderFilters


class PrescriptionProviderResult(NamedTuple):
    """Resolved entries, count, and metadata for one prescription-provider page."""

    entries: list[dict[str, Any]]
    total: int
    year: int
    year_source: str
    order_by: str
    order: str
    code_context: dict[str, Any]


def _parse_providers_by_prescription(args: Any) -> _ProvidersByPrescriptionInput:
    minimum_sources = parse_min_address_sources(args)
    request_input = _ProvidersByPrescriptionInput(
        minimum_sources=minimum_sources,
        pagination=parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT),
        year=parse_int(args.get("year"), "year", minimum=2013),
        min_claims=parse_float(args.get("min_claims"), "min_claims", minimum=0),
        min_total_cost=parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0),
        state=str(args.get("state", "")).strip().upper(),
        city=str(args.get("city", "")).strip().lower(),
        zip5=str(args.get("zip5", "")).strip(),
        specialty=str(args.get("specialty", "")).strip().lower(),
        query_text=str(args.get("q", "")).strip().lower(),
        code=str(args.get("code", "")).strip(),
    )
    if not request_input.query_text and not request_input.code:
        raise InvalidUsage("Provide at least one of 'q' or 'code'")
    return request_input


def _unavailable_providers_by_prescription(request_input: _ProvidersByPrescriptionInput) -> Any:
    pagination = request_input.pagination
    return response.json(
        {
            "items": [],
            "pagination": {
                "total": 0,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "q": request_input.query_text or None,
                "code": request_input.code or None,
                "year": request_input.year,
                "year_used": request_input.year,
                "year_source": "request" if request_input.year is not None else "env",
                "data_status": "unavailable",
            },
        }
    )


async def _providers_by_prescription_text_clause(
    session: Any,
    query_text: str,
    table: Any,
    deps: PrescriptionsDeps,
) -> tuple[Any, dict[str, Any] | None]:
    q_like = f"%{query_text}%"
    q_clauses = [
        func.lower(table.c.rx_name).like(q_like),
        func.lower(table.c.generic_name).like(q_like),
        func.lower(table.c.brand_name).like(q_like),
    ]
    terminology_matches = await deps.query_terminology(
        session,
        domain="medication",
        term=query_text,
        exact=True,
        include_broad=True,
        limit=50,
    )
    terminology_internal_codes = await deps.internal_rx_codes_from_terminology(session, terminology_matches)
    if terminology_internal_codes:
        q_clauses.append(any_string_filter(table.c.rx_code, terminology_internal_codes, "term_rx_codes"))
    medication_resolution_by_field = (
        {
            "input": query_text,
            "matches": terminology_matches,
            "internal_codes": terminology_internal_codes,
        }
        if terminology_matches
        else None
    )
    return or_(*q_clauses), medication_resolution_by_field


async def _providers_by_prescription_filters(
    session: Any,
    args: Any,
    request_input: _ProvidersByPrescriptionInput,
    year: int,
    *,
    deps: PrescriptionsDeps,
) -> tuple[list[Any], Any, dict[str, Any] | None, dict[str, Any] | None]:
    table = deps.provider_prescription_table
    filters: list[Any] = [
        table.c.year == year,
        table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
    ]
    if request_input.minimum_sources:
        filters.append(literal(False))
    if request_input.state:
        filters.append(func.upper(table.c.state) == request_input.state)
    if request_input.city:
        filters.append(func.lower(table.c.city).like(f"%{request_input.city}%"))
    if request_input.zip5:
        filters.append(table.c.zip5 == request_input.zip5)
    provider_type_clause, provider_type_resolution = await deps.provider_type_filter_clause(
        session,
        args,
        table.c.provider_type,
        request_input.specialty,
    )
    if provider_type_clause is not None:
        filters.append(provider_type_clause)
    medication_resolution_by_field: dict[str, Any] | None = None
    if request_input.query_text:
        text_clause, medication_resolution_by_field = await _providers_by_prescription_text_clause(
            session,
            request_input.query_text,
            table,
            deps,
        )
        filters.append(text_clause)
    code_context: dict[str, Any] | None = None
    if request_input.code:
        internal_rx_codes, code_context = await deps.resolve_internal_rx_codes_for_request(
            session,
            request_input.code,
            args,
            default_system=args.get("rx_code_system") or INTERNAL_RX_CODE_SYSTEM,
        )
        filters.append(any_string_filter(table.c.rx_code, internal_rx_codes, "rx_codes"))
    if request_input.min_claims is not None:
        filters.append(table.c.total_claims >= request_input.min_claims)
    if request_input.min_total_cost is not None:
        filters.append(table.c.total_drug_cost >= request_input.min_total_cost)
    return filters, provider_type_resolution, medication_resolution_by_field, code_context


async def _providers_by_prescription_page(
    session: Any,
    filters: list[Any],
    pagination: PaginationParams,
    order_by: str,
    order: str,
    *,
    table: Any,
) -> tuple[list[dict[str, Any]], int]:
    provider_group_fields = ("npi", "provider_name", "provider_type", "city", "state", "zip5")
    provider_group_columns = tuple(table.c[field] for field in provider_group_fields)
    grouped_subquery = (
        select(
            *provider_group_columns,
            func.sum(table.c.total_claims).label("total_claims"),
            func.sum(table.c.total_drug_cost).label("total_drug_cost"),
            func.sum(table.c.total_benes).label("total_benes"),
            func.count(func.distinct(table.c.rx_code)).label("matched_prescription_codes"),
        )
        .where(and_(*filters))
        .group_by(*provider_group_columns)
        .subquery()
    )
    query = apply_ordering(
        select(grouped_subquery, func.count().over().label("_pagination_total")),
        order_by,
        order,
        {
            "npi": grouped_subquery.c.npi,
            "provider_name": grouped_subquery.c.provider_name,
            "total_claims": grouped_subquery.c.total_claims,
            "total_drug_cost": grouped_subquery.c.total_drug_cost,
            "total_benes": grouped_subquery.c.total_benes,
            "matched_prescription_codes": grouped_subquery.c.matched_prescription_codes,
        },
    )
    query = query.order_by(*(grouped_subquery.c[field].asc() for field in provider_group_fields if field != order_by))
    page_result = await session.execute(query.limit(pagination.limit).offset(pagination.offset))
    provider_rows = [row_to_dict(provider_row) for provider_row in page_result]
    total = int(provider_rows[0]["_pagination_total"]) if provider_rows else 0
    if not provider_rows and pagination.offset:
        count_result = await session.execute(select(func.count()).select_from(grouped_subquery))
        total = int(count_result.scalar() or 0)
    for provider_row in provider_rows:
        provider_row.pop("_pagination_total")
    return [_normalize_prescription_provider_aggregate(provider_row) for provider_row in provider_rows], total


def _providers_by_prescription_query_map(
    request_input: _ProvidersByPrescriptionInput,
    *,
    year: int,
    year_source: str,
    provider_type_resolution: Any,
    medication_resolution_by_field: dict[str, Any] | None,
    order_by: str,
    order: str,
    code_context: dict[str, Any] | None,
) -> dict[str, Any]:
    query_by_field: dict[str, Any] = {
        "q": request_input.query_text or None,
        "code": request_input.code or None,
        "year": year,
        "year_used": year,
        "year_source": year_source,
        "state": request_input.state or None,
        "city": request_input.city or None,
        "zip5": request_input.zip5 or None,
        "specialty": request_input.specialty or None,
        "provider_type_resolution": provider_type_resolution,
        "medication_term_resolution": medication_resolution_by_field,
        "min_claims": request_input.min_claims,
        "min_total_cost": request_input.min_total_cost,
        "order_by": order_by,
        "order": order,
    }
    if code_context is not None:
        query_by_field.update(
            {
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            }
        )
    return query_by_field


async def execute_providers_by_prescription(
    request: Any,
    *,
    deps: PrescriptionsDeps,
) -> Any:
    """List providers with prescription records matching a medication term or code."""

    session = get_session(request)
    args = request.args
    request_input = _parse_providers_by_prescription(args)
    table = deps.provider_prescription_table
    if not await deps.is_table_available(session, table.name):
        return _unavailable_providers_by_prescription(request_input)

    year, year_source = await deps.resolve_year(session, table, request_input.year)
    (
        filters,
        provider_type_resolution,
        medication_resolution_by_field,
        code_context,
    ) = await _providers_by_prescription_filters(session, args, request_input, year, deps=deps)
    order = normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_drug_cost")
    provider_items, total = await _providers_by_prescription_page(
        session, filters, request_input.pagination, order_by, order, table=table
    )
    query_by_field = _providers_by_prescription_query_map(
        request_input,
        year=year,
        year_source=year_source,
        provider_type_resolution=provider_type_resolution,
        medication_resolution_by_field=medication_resolution_by_field,
        order_by=order_by,
        order=order,
        code_context=code_context,
    )
    pagination = request_input.pagination
    return response.json(
        {
            "items": provider_items,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": query_by_field,
        }
    )


def provider_prescription_unavailable_document(
    provider_npi: int,
    year: int | None,
    pagination: PaginationParams,
) -> dict[str, Any]:
    """Return the empty response payload when provider prescription data is unavailable."""

    return {
        "items": [],
        "pagination": {
            "total": 0,
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": {
            "npi": provider_npi,
            "year": year,
            "year_used": year,
            "year_source": "request" if year is not None else "env",
            "data_status": "unavailable",
        },
    }


async def provider_prescription_list_where(
    session: Any,
    args: Any,
    provider_npi: int,
    year: int,
    list_values_by_name: dict[str, Any],
    *,
    deps: PrescriptionsDeps,
) -> tuple[Any, dict[str, Any] | None]:
    """Build SQLAlchemy WHERE predicates for one provider's prescriptions."""

    table = deps.provider_prescription_table
    filters: list[Any] = [
        table.c.npi == provider_npi,
        table.c.year == year,
    ]
    for field_name in ("generic_name", "brand_name", "rx_name"):
        if list_values_by_name[field_name]:
            filters.append(func.lower(getattr(table.c, field_name)).like(f"%{list_values_by_name[field_name]}%"))
    if list_values_by_name["query_text"]:
        query_like = f"%{list_values_by_name['query_text']}%"
        filters.append(
            or_(
                func.lower(table.c.rx_name).like(query_like),
                func.lower(table.c.generic_name).like(query_like),
                func.lower(table.c.brand_name).like(query_like),
                func.upper(table.c.rx_code).like(f"%{list_values_by_name['query_text'].upper()}%"),
            )
        )
    code_context: dict[str, Any] | None = None
    if list_values_by_name["code"]:
        internal_rx_codes, code_context = await deps.resolve_internal_rx_codes_for_request(
            session,
            list_values_by_name["code"],
            args,
            default_system=list_values_by_name["rx_code_system"],
        )
        filters.extend(
            (
                table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
                any_string_filter(table.c.rx_code, internal_rx_codes, "rx_code"),
            )
        )
    if list_values_by_name["min_claims"] is not None:
        filters.append(table.c.total_claims >= list_values_by_name["min_claims"])
    if list_values_by_name["min_total_cost"] is not None:
        filters.append(table.c.total_drug_cost >= list_values_by_name["min_total_cost"])
    return and_(*filters), code_context


async def _apply_external_rx_preferences(
    session: Any,
    prescription_items: list[dict[str, Any]],
    *,
    deps: PrescriptionsDeps,
) -> None:
    if not prescription_items:
        return
    try:
        external_codes_by_internal = await deps.resolve_external_rx_codes_for_internal(
            session,
            [str(prescription_item.get("rx_code") or "") for prescription_item in prescription_items],
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:
        external_codes_by_internal = {}
    apply_prescription_code_preferences(prescription_items, external_codes_by_internal)


async def provider_prescription_list_page(
    session: Any,
    pagination: PaginationParams,
    where_clause: Any,
    order_by: str,
    order: str,
    *,
    min_address_sources: int = 0,
    deps: PrescriptionsDeps,
) -> dict[str, Any]:
    """Execute count, ordered page query, and external-code enrichment for provider prescriptions."""

    table = deps.provider_prescription_table
    count_result = await session.execute(select(func.count()).select_from(table).where(where_clause))
    query = (
        apply_ordering(
            select(table).where(where_clause),
            order_by,
            order,
            {
                "rx_code": table.c.rx_code,
                "rx_name": table.c.rx_name,
                "generic_name": table.c.generic_name,
                "brand_name": table.c.brand_name,
                "total_claims": table.c.total_claims,
                "total_drug_cost": table.c.total_drug_cost,
                "total_benes": table.c.total_benes,
            },
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    query_result = await session.execute(query)
    prescription_items = [
        _normalize_prescription_payload(row_to_dict(prescription_record), min_address_sources)
        for prescription_record in query_result
    ]
    await _apply_external_rx_preferences(session, prescription_items, deps=deps)
    return {
        "total": int(count_result.scalar() or 0),
        "order": order,
        "order_by": order_by,
        "items": prescription_items,
    }


def provider_prescription_list_document(
    page: dict[str, Any],
    pagination: PaginationParams,
    provider_npi: int,
    year: int,
    year_source: str,
    list_values_by_name: dict[str, Any],
    code_context: dict[str, Any] | None,
) -> dict[str, Any]:
    """Assemble the response payload for one provider's prescription list."""

    query_by_field: dict[str, Any] = {
        "npi": provider_npi,
        "year": year,
        "year_used": year,
        "year_source": year_source,
        "rx_name": list_values_by_name["rx_name"] or None,
        "generic_name": list_values_by_name["generic_name"] or None,
        "brand_name": list_values_by_name["brand_name"] or None,
        "q": list_values_by_name["query_text"] or None,
        "code": list_values_by_name["code"] or None,
        "min_claims": list_values_by_name["min_claims"],
        "min_total_cost": list_values_by_name["min_total_cost"],
        "order_by": page["order_by"],
        "order": page["order"],
    }
    if code_context is not None:
        query_by_field.update(
            {
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            }
        )
    return {
        "items": page["items"],
        "pagination": {
            "total": page["total"],
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": query_by_field,
    }


async def execute_list_provider_prescriptions(
    request: Any,
    npi: str,
    *,
    deps: PrescriptionsDeps,
) -> Any:
    """List a provider's prescription utilization records with optional filters."""

    session = get_session(request)
    args = request.args
    minimum_sources = parse_min_address_sources(args)
    provider_npi = parse_int(npi, "npi", minimum=1)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    year = parse_int(args.get("year"), "year", minimum=2013)
    list_values_by_name = {
        "min_claims": parse_float(args.get("min_claims"), "min_claims", minimum=0),
        "min_total_cost": parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0),
        "query_text": str(args.get("q", "")).strip().lower(),
        "generic_name": str(args.get("generic_name", "")).strip().lower(),
        "brand_name": str(args.get("brand_name", "")).strip().lower(),
        "rx_name": str(args.get("rx_name", "")).strip().lower(),
        "code": str(args.get("code", "")).strip(),
        "rx_code_system": args.get("rx_code_system") or INTERNAL_RX_CODE_SYSTEM,
    }
    order = normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_drug_cost")
    table = deps.provider_prescription_table
    if not await deps.is_table_available(session, table.name):
        return response.json(provider_prescription_unavailable_document(provider_npi, year, pagination))
    year, year_source = await deps.resolve_year(session, table, year)
    if deps.provider_prescription_list_where is not None:
        where_clause, code_context = await deps.provider_prescription_list_where(
            session, args, provider_npi, year, list_values_by_name
        )
    else:
        where_clause, code_context = await provider_prescription_list_where(
            session, args, provider_npi, year, list_values_by_name, deps=deps
        )
    page = await provider_prescription_list_page(
        session,
        pagination,
        where_clause,
        order_by,
        order,
        min_address_sources=minimum_sources,
        deps=deps,
    )
    return response.json(
        provider_prescription_list_document(
            page,
            pagination,
            provider_npi,
            year,
            year_source,
            list_values_by_name,
            code_context,
        )
    )


async def execute_provider_prescription_detail(
    request: Any,
    npi: str,
    rx_code_system: str,
    rx_code: str,
    *,
    deps: PrescriptionsDeps,
) -> Any:
    """Build one provider prescription response for a resolved drug code."""

    session = get_session(request)
    args = request.args
    minimum_sources = parse_min_address_sources(args)
    provider_npi = parse_int(npi, "npi", minimum=1)
    year = parse_int(args.get("year"), "year", minimum=2013)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")
    table = deps.provider_prescription_table
    if not await deps.is_table_available(session, table.name):
        raise sanic.exceptions.NotFound("Prescription data is not available; run drug-claims import.")

    year, year_source = await deps.resolve_year(session, table, year)
    internal_rx_codes, code_context = await deps.resolve_internal_rx_codes_for_request(
        session,
        rx_code,
        dict({"rx_code_system": rx_code_system}, **dict(args)),
        default_system=rx_code_system,
    )
    query = (
        select(table)
        .where(
            and_(
                table.c.npi == provider_npi,
                table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
                any_string_filter(table.c.rx_code, internal_rx_codes, "rx_code"),
                table.c.year == year,
            )
        )
        .order_by(table.c.total_claims.desc().nullslast())
        .limit(1)
    )
    prescription_row = (await session.execute(query)).first()
    if prescription_row is None:
        raise sanic.exceptions.NotFound("Provider prescription not found")

    prescription_payload = _normalize_prescription_payload(row_to_dict(prescription_row), minimum_sources)
    await _apply_external_rx_preferences(session, [prescription_payload], deps=deps)
    prescription_payload["year_used"] = year
    prescription_payload["year_source"] = year_source
    prescription_payload["input_code"] = code_context["input_code"]
    prescription_payload["resolved_codes"] = code_context["resolved_codes"]
    prescription_payload["matched_via"] = code_context["matched_via"]
    return response.json(prescription_payload)


def unavailable_prescription_providers(
    provider_request: PrescriptionProviderRequest,
    rx_code_system: str,
    rx_code: str,
) -> Any:
    """Return the empty response before code resolution when prescription data is absent."""

    pagination = provider_request.pagination
    year = provider_request.requested_year
    return response.json(
        {
            "items": [],
            "pagination": {
                "total": 0,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "year": year,
                "year_used": year,
                "year_source": "request" if year is not None else "env",
                "data_status": "unavailable",
                "input_code": {
                    "code_system": normalize_code_system(rx_code_system),
                    "code": str(rx_code).strip().upper(),
                },
                "resolved_codes": [],
                "matched_via": [],
            },
        }
    )


def prescription_provider_where_clause(
    internal_rx_codes: list[str],
    year: int,
    request_filters: PrescriptionProviderFilters,
    *,
    table: Any,
) -> Any:
    """Build SQLAlchemy WHERE predicates for prescription-provider lookups."""

    filters: list[Any] = [
        table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
        any_string_filter(table.c.rx_code, internal_rx_codes, "rx_code"),
        table.c.year == year,
    ]
    if request_filters.state:
        filters.append(func.upper(table.c.state) == request_filters.state)
    if request_filters.city:
        filters.append(func.lower(table.c.city).like(f"%{request_filters.city}%"))
    if request_filters.specialty:
        filters.append(func.lower(table.c.provider_type).like(f"%{request_filters.specialty}%"))
    if request_filters.search_query:
        q_like = f"%{request_filters.search_query}%"
        filters.append(
            or_(
                func.lower(table.c.provider_name).like(q_like),
                func.lower(table.c.provider_type).like(q_like),
                cast(table.c.npi, String).like(q_like),
            )
        )
    if request_filters.min_claims is not None:
        filters.append(table.c.total_claims >= request_filters.min_claims)
    if request_filters.min_total_cost is not None:
        filters.append(table.c.total_drug_cost >= request_filters.min_total_cost)
    return and_(*filters)


def prescription_provider_grouped_query(where_clause: Any, *, table: Any) -> Any:
    """Build the grouped provider aggregate subquery used by count and page reads."""

    return (
        select(
            table.c.npi.label("npi"),
            table.c.provider_name.label("provider_name"),
            table.c.provider_type.label("provider_type"),
            table.c.city.label("city"),
            table.c.state.label("state"),
            table.c.zip5.label("zip5"),
            func.sum(table.c.total_claims).label("total_claims"),
            func.sum(table.c.total_drug_cost).label("total_drug_cost"),
            func.sum(table.c.total_benes).label("total_benes"),
            func.count().label("matched_rows"),
        )
        .select_from(table)
        .where(where_clause)
        .group_by(
            table.c.npi,
            table.c.provider_name,
            table.c.provider_type,
            table.c.city,
            table.c.state,
            table.c.zip5,
        )
        .subquery()
    )


async def prescription_provider_total(session: Any, grouped_subquery: Any) -> int:
    """Count grouped providers before validating page ordering."""

    count_result = await session.execute(select(func.count()).select_from(grouped_subquery))
    return int(count_result.scalar() or 0)


async def load_prescription_provider_entries(
    session: Any,
    grouped_subquery: Any,
    pagination: PaginationParams,
    order_by: str,
    order: str,
) -> list[dict[str, Any]]:
    """Load and normalize one ordered prescription-provider page."""

    query = (
        apply_ordering(
            select(grouped_subquery),
            order_by,
            order,
            {
                "npi": grouped_subquery.c.npi,
                "provider_name": grouped_subquery.c.provider_name,
                "total_claims": grouped_subquery.c.total_claims,
                "total_drug_cost": grouped_subquery.c.total_drug_cost,
                "total_benes": grouped_subquery.c.total_benes,
                "matched_rows": grouped_subquery.c.matched_rows,
            },
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    query_result = await session.execute(query)
    return [_normalize_prescription_provider_aggregate(row_to_dict(row)) for row in query_result]


def prescription_provider_response(
    provider_request: PrescriptionProviderRequest,
    provider_result: PrescriptionProviderResult,
) -> Any:
    """Shape the prescription-provider listing response document."""

    request_filters = provider_request.filters
    pagination = provider_request.pagination
    return response.json(
        {
            "items": provider_result.entries,
            "pagination": {
                "total": provider_result.total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "year": provider_result.year,
                "year_used": provider_result.year,
                "year_source": provider_result.year_source,
                "state": request_filters.state or None,
                "city": request_filters.city or None,
                "specialty": request_filters.specialty or None,
                "q": request_filters.search_query or None,
                "min_claims": request_filters.min_claims,
                "min_total_cost": request_filters.min_total_cost,
                "order_by": provider_result.order_by,
                "order": provider_result.order,
                "input_code": provider_result.code_context["input_code"],
                "resolved_codes": provider_result.code_context["resolved_codes"],
                "matched_via": provider_result.code_context["matched_via"],
            },
        }
    )


def _parse_prescription_provider_request(args: Any) -> PrescriptionProviderRequest:
    parse_min_address_sources(args)
    return PrescriptionProviderRequest(
        pagination=parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT),
        requested_year=parse_int(args.get("year"), "year", minimum=2013),
        filters=PrescriptionProviderFilters(
            state=str(args.get("state", "")).strip().upper(),
            city=str(args.get("city", "")).strip().lower(),
            specialty=str(args.get("specialty", "")).strip().lower(),
            search_query=str(args.get("q", "")).strip().lower(),
            min_claims=parse_float(args.get("min_claims"), "min_claims", minimum=0),
            min_total_cost=parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0),
        ),
    )


async def execute_list_prescription_providers(
    request: Any,
    rx_code_system: str,
    rx_code: str,
    *,
    deps: PrescriptionsDeps,
) -> Any:
    """List providers with prescription records matching a code and optional filters."""

    session = get_session(request)
    args = request.args
    provider_request = _parse_prescription_provider_request(args)
    table = deps.provider_prescription_table
    if not await deps.is_table_available(session, table.name):
        return unavailable_prescription_providers(provider_request, rx_code_system, rx_code)
    year, year_source = await deps.resolve_year(session, table, provider_request.requested_year)
    internal_rx_codes, code_context = await deps.resolve_internal_rx_codes_for_request(
        session, rx_code, dict({"rx_code_system": rx_code_system}, **dict(args)), default_system=rx_code_system
    )
    where_clause = (
        deps.prescription_provider_where_clause(internal_rx_codes, year, provider_request.filters)
        if deps.prescription_provider_where_clause is not None
        else prescription_provider_where_clause(internal_rx_codes, year, provider_request.filters, table=table)
    )
    if parse_min_address_sources(args):
        where_clause = and_(where_clause, literal(False))
    grouped_subquery = prescription_provider_grouped_query(where_clause, table=table)
    total = await prescription_provider_total(session, grouped_subquery)
    order = normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_drug_cost")
    entries = await load_prescription_provider_entries(
        session, grouped_subquery, provider_request.pagination, order_by, order
    )
    return prescription_provider_response(
        provider_request,
        PrescriptionProviderResult(
            entries=entries,
            total=total,
            year=year,
            year_source=year_source,
            order_by=order_by,
            order=order,
            code_context=code_context,
        ),
    )


async def prescription_benchmark_values(
    session: Any,
    where_clause: Any,
    *,
    table: Any,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Compute prescription aggregate totals and provider cost-level percentile thresholds."""

    aggregate_query = (
        select(
            func.count().label("matched_rows"),
            func.count(func.distinct(table.c.npi)).label("provider_count"),
            func.sum(table.c.total_claims).label("total_claims"),
            func.sum(table.c.total_drug_cost).label("total_drug_cost"),
            func.avg(table.c.total_drug_cost).label("avg_total_drug_cost"),
            func.min(table.c.total_drug_cost).label("min_total_drug_cost"),
            func.max(table.c.total_drug_cost).label("max_total_drug_cost"),
        )
        .select_from(table)
        .where(where_clause)
    )
    aggregate = row_to_dict((await session.execute(aggregate_query)).first() or {})

    provider_costs_subquery = (
        select(
            table.c.npi.label("npi"),
            func.sum(table.c.total_drug_cost).label("provider_total_drug_cost"),
        )
        .select_from(table)
        .where(where_clause)
        .group_by(table.c.npi)
    ).subquery()

    threshold_query = select(
        func.percentile_cont(0.20).within_group(provider_costs_subquery.c.provider_total_drug_cost).label("p20"),
        func.percentile_cont(0.40).within_group(provider_costs_subquery.c.provider_total_drug_cost).label("p40"),
        func.percentile_cont(0.60).within_group(provider_costs_subquery.c.provider_total_drug_cost).label("p60"),
        func.percentile_cont(0.80).within_group(provider_costs_subquery.c.provider_total_drug_cost).label("p80"),
    )
    thresholds = row_to_dict((await session.execute(threshold_query)).first() or {})
    return aggregate, thresholds


def prescription_benchmark_payload(
    aggregate: dict[str, Any],
    thresholds: dict[str, Any],
) -> dict[str, Any]:
    """Format aggregate prescription benchmark statistics and percentile thresholds."""

    return {
        "matched_rows": int(aggregate.get("matched_rows") or 0),
        "provider_count": int(aggregate.get("provider_count") or 0),
        "total_prescriptions": float(aggregate.get("total_claims") or 0.0),
        "total_allowed_amount": float(aggregate.get("total_drug_cost") or 0.0),
        "avg_total_allowed_amount": float(aggregate.get("avg_total_drug_cost") or 0.0),
        "min_total_allowed_amount": float(aggregate.get("min_total_drug_cost") or 0.0),
        "max_total_allowed_amount": float(aggregate.get("max_total_drug_cost") or 0.0),
        "estimated_cost_level_thresholds": {
            "$": {"max_total_allowed_amount": thresholds.get("p20")},
            "$$": {"max_total_allowed_amount": thresholds.get("p40")},
            "$$$": {"max_total_allowed_amount": thresholds.get("p60")},
            "$$$$": {"max_total_allowed_amount": thresholds.get("p80")},
            "$$$$$": {"min_total_allowed_amount": thresholds.get("p80")},
        },
    }


def unavailable_prescription_benchmarks(
    year: int | None,
    state: str,
    city: str,
    rx_code_system: str,
    rx_code: str,
) -> Any:
    """Return the empty response when prescription benchmark tables are unavailable."""

    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": "request" if year is not None else "env",
                "state": state or None,
                "city": city or None,
                "data_status": "unavailable",
                "input_code": {
                    "code_system": normalize_code_system(rx_code_system),
                    "code": str(rx_code).strip().upper(),
                },
                "resolved_codes": [],
                "matched_via": [],
            },
            "benchmark": {
                "matched_rows": 0,
                "provider_count": 0,
                "total_prescriptions": 0.0,
                "total_allowed_amount": 0.0,
                "avg_total_allowed_amount": 0.0,
                "min_total_allowed_amount": 0.0,
                "max_total_allowed_amount": 0.0,
                "estimated_cost_level_thresholds": {},
            },
        }
    )


async def execute_prescription_benchmarks(
    request: Any,
    rx_code_system: str,
    rx_code: str,
    *,
    deps: PrescriptionsDeps,
) -> Any:
    """Return aggregate prescription benchmarks for a code and optional geography."""

    session = get_session(request)
    args = request.args
    year = parse_int(args.get("year"), "year", minimum=2013)
    state = str(args.get("state", "")).strip().upper()
    city = str(args.get("city", "")).strip().lower()
    table = deps.provider_prescription_table
    if not await deps.is_table_available(session, table.name):
        return unavailable_prescription_benchmarks(year, state, city, rx_code_system, rx_code)
    year, year_source = await deps.resolve_year(session, table, year)
    internal_rx_codes, code_context = await deps.resolve_internal_rx_codes_for_request(
        session,
        rx_code,
        dict({"rx_code_system": rx_code_system}, **dict(args)),
        default_system=rx_code_system,
    )
    filters = [
        table.c.rx_code_system == INTERNAL_RX_CODE_SYSTEM,
        any_string_filter(table.c.rx_code, internal_rx_codes, "rx_code"),
        table.c.year == year,
    ]
    if state:
        filters.append(func.upper(table.c.state) == state)
    if city:
        filters.append(func.lower(table.c.city).like(f"%{city}%"))
    aggregate, thresholds = await prescription_benchmark_values(session, and_(*filters), table=table)
    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": year_source,
                "state": state or None,
                "city": city or None,
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            },
            "benchmark": prescription_benchmark_payload(aggregate, thresholds),
        }
    )

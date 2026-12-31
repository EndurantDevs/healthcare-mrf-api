# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-procedure listing, detail, location, provider-list, and benchmark services."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any, NamedTuple

import sanic.exceptions
from sanic import response
from sanic.exceptions import InvalidUsage
from sqlalchemy import String, and_, cast, func, literal, or_, select

from api.address_source_filter import parse_min_address_sources
from api.endpoint.pagination import PaginationParams, parse_pagination
from api.pricing.parsing import (
    INTERNAL_CODE_SYSTEM,
    MAX_LIMIT,
    annotate_ptg2_query_payload,
    annotate_ptg2_result_state,
    apply_ordering,
    as_float,
    get_session,
    has_ptg2_location_filter,
    is_boolean_arg_enabled,
    normalize_code,
    normalize_code_system,
    normalize_order,
    normalize_provider_service_aggregate,
    normalize_service_payload,
    parse_float,
    parse_int,
    ptg2_empty_result_state,
    row_to_dict,
    validated_plan_release_id,
)
from api.pricing.responses import json_response
from api.provider_detail_sql import any_bigint_filter
from api.ptg2_serving import normalize_ptg2_mode


@dataclass(frozen=True)
class ProviderProceduresDeps:
    """Injected table definitions and lookup hooks for provider-procedure endpoints."""

    provider_procedure_table: Any
    provider_table: Any
    procedure_table: Any
    location_table: Any
    procedure_geo_benchmark_table: Any
    search_ptg2_provider_procedures: Callable[..., Awaitable[dict[str, Any] | None]]
    is_table_available: Callable[[Any, str], Awaitable[bool]]
    resolve_year: Callable[[Any, Any, int | None], Awaitable[tuple[int, str]]]
    resolve_internal_codes_for_request: Callable[..., Awaitable[tuple[list[int], dict[str, Any]]]]
    provider_type_filter_clause: Callable[..., Awaitable[tuple[Any, Any]]]
    query_provider_procedure_location_page: Callable[..., Awaitable[dict[str, Any]]] | None = None
    procedure_provider_list_where: Callable[..., Awaitable[tuple[Any, Any]]] | None = None
    procedure_geo_scope_benchmark: Callable[..., Awaitable[dict[str, Any] | None]] | None = None


class ProviderProceduresInput(NamedTuple):
    """Parsed query parameters for listing one provider's procedures."""

    provider_npi: int
    pagination: PaginationParams
    year: int | None
    min_claims: float | None
    min_total_cost: float | None
    query_text: str
    service_name: str
    reported_code: str
    code: str
    include_legacy_fields: bool
    plan_id: str
    plan_external_id: str
    plan_id_type: str
    plan_market_type: str
    source_key: str
    snapshot_id: str
    plan_release_id: str
    mode: str


def _parse_provider_procedures_input(args: Any, npi: str) -> ProviderProceduresInput:
    parse_min_address_sources(args)
    provider_npi = parse_int(npi, "npi", minimum=1)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")

    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    year = parse_int(args.get("year"), "year", minimum=2013)
    min_claims = parse_float(args.get("min_claims"), "min_claims", minimum=0)
    min_total_cost = parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0)
    query_text = str(args.get("q", "")).strip().lower()
    service_name = str(args.get("service_name", args.get("generic_name", ""))).strip().lower()
    reported_code = str(args.get("reported_code", args.get("brand_name", ""))).strip().lower()
    code = str(args.get("code", "")).strip()
    include_legacy_fields = is_boolean_arg_enabled(
        args.get("include_legacy_fields"), "include_legacy_fields", default=False
    )
    plan_id = str(args.get("plan_id", "")).strip()
    plan_external_id = str(args.get("plan_external_id", "")).strip()
    plan_id_type = str(args.get("plan_id_type") or "").strip().lower()
    if plan_id_type and plan_id_type not in {"ein", "hios"}:
        raise InvalidUsage("Parameter 'plan_id_type' must be one of: ein, hios")
    plan_market_type = str(args.get("plan_market_type") or args.get("market_type") or "").strip().lower()
    source_key = str(args.get("source_key", "")).strip().lower()
    snapshot_id = str(args.get("snapshot_id", "")).strip()
    plan_release_id = validated_plan_release_id(args)
    mode = str(args.get("mode", "")).strip()
    if mode:
        try:
            normalize_ptg2_mode(mode)
        except ValueError as exc:
            raise InvalidUsage(str(exc)) from exc

    return ProviderProceduresInput(
        provider_npi=provider_npi,
        pagination=pagination,
        year=year,
        min_claims=min_claims,
        min_total_cost=min_total_cost,
        query_text=query_text,
        service_name=service_name,
        reported_code=reported_code,
        code=code,
        include_legacy_fields=include_legacy_fields,
        plan_id=plan_id,
        plan_external_id=plan_external_id,
        plan_id_type=plan_id_type,
        plan_market_type=plan_market_type,
        source_key=source_key,
        snapshot_id=snapshot_id,
        plan_release_id=plan_release_id,
        mode=mode,
    )


def _ptg2_provider_procedures_args(args: Any, request_input: ProviderProceduresInput) -> dict[str, Any]:
    return {
        **({"min_address_sources": parse_min_address_sources(args)} if "min_address_sources" in args else {}),
        "plan_id": request_input.plan_id or None,
        "plan_external_id": request_input.plan_external_id or None,
        "plan_release_id": request_input.plan_release_id or None,
        "plan_id_type": request_input.plan_id_type or None,
        "plan_market_type": request_input.plan_market_type or None,
        "source_key": request_input.source_key or None,
        "snapshot_id": request_input.snapshot_id or None,
        "mode": request_input.mode or None,
        "code": request_input.code or request_input.reported_code or None,
        "code_system": args.get("code_system") or None,
        "q": request_input.query_text or request_input.service_name or None,
        "pos": args.get("pos") or args.get("place_of_service") or None,
        "service_code": args.get("service_code") or None,
        "modifier": args.get("modifier") or args.get("modifiers") or None,
        "billing_code_modifier": args.get("billing_code_modifier") or None,
        "rate": args.get("rate") or None,
        "negotiated_rate": args.get("negotiated_rate") or None,
        "rate_tolerance": args.get("rate_tolerance") or None,
        "negotiated_rate_tolerance": args.get("negotiated_rate_tolerance") or None,
        "include_sources": args.get("include_sources") or None,
        "include_details": args.get("include_details") or None,
        "include_debug": args.get("include_debug") or None,
    }


def _ptg2_provider_procedures_empty(args: Any, request_input: ProviderProceduresInput) -> Any:
    ptg_empty_status = "no_match" if (request_input.source_key or request_input.snapshot_id) else "no_route"
    has_location_filter = has_ptg2_location_filter(args)
    query_by_field: dict[str, Any] = {
        "npi": request_input.provider_npi,
        "plan_id": request_input.plan_id or None,
        "plan_external_id": request_input.plan_external_id or None,
        "plan_release_id": request_input.plan_release_id or None,
        "plan_id_type": request_input.plan_id_type or None,
        "plan_market_type": request_input.plan_market_type or None,
        "source_key": request_input.source_key or None,
        "snapshot_id": request_input.snapshot_id or None,
        "mode": request_input.mode or "product_search",
        "code": request_input.code or request_input.reported_code or None,
        "q": request_input.query_text or request_input.service_name or None,
        "source": "ptg2",
        "status": ptg_empty_status,
    }
    if request_input.year is not None:
        query_by_field["ignored_params"] = ["year"]
        query_by_field["year_semantics"] = "ignored_for_plan_scoped_ptg_rates"
    pagination = request_input.pagination
    reason_by_field = (
        {
            "reason": (
                "no complete published serving revision for this plan_release_id"
                if request_input.plan_release_id
                else "no published serving snapshot for this plan_id + market_type"
            )
        }
        if ptg_empty_status == "no_route"
        else {}
    )
    return response.json(
        {
            "result_state": ptg2_empty_result_state(ptg_empty_status, has_location_filter=has_location_filter),
            "pricing_scope": "plan_scoped_ptg",
            "resolved": ptg_empty_status == "no_match",
            **reason_by_field,
            "items": [],
            "pagination": {
                "total": 0,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": query_by_field,
        }
    )


async def _execute_ptg2_provider_procedures(
    session: Any,
    args: Any,
    request_input: ProviderProceduresInput,
    deps: ProviderProceduresDeps,
) -> Any:
    ptg2_payload = await deps.search_ptg2_provider_procedures(
        session,
        request_input.provider_npi,
        _ptg2_provider_procedures_args(args, request_input),
        request_input.pagination,
    )
    if ptg2_payload is None:
        return _ptg2_provider_procedures_empty(args, request_input)
    has_plan_scope = bool(
        request_input.plan_id
        or request_input.plan_external_id
        or request_input.snapshot_id
        or request_input.plan_release_id
    )
    annotate_ptg2_query_payload(
        ptg2_payload,
        plan_id_type=request_input.plan_id_type,
        year=request_input.year,
        has_plan_scope=has_plan_scope,
    )
    annotate_ptg2_result_state(
        ptg2_payload,
        has_plan_scope=has_plan_scope,
        has_location_filter=has_ptg2_location_filter(args),
    )
    return json_response(ptg2_payload)


async def _provider_procedures_claims_where(
    session: Any,
    args: Any,
    request_input: ProviderProceduresInput,
    year: int,
    deps: ProviderProceduresDeps,
) -> tuple[Any, dict[str, Any] | None]:
    table = deps.provider_procedure_table
    code_context: dict[str, Any] | None = None
    filters: list[Any] = [table.c.npi == request_input.provider_npi, table.c.year == year]
    if request_input.service_name:
        filters.append(func.lower(table.c.service_description).like(f"%{request_input.service_name}%"))
    if request_input.reported_code:
        filters.append(func.lower(table.c.reported_code).like(f"%{request_input.reported_code}%"))
    if request_input.query_text:
        q_like = f"%{request_input.query_text}%"
        filters.append(
            or_(
                func.lower(table.c.service_description).like(q_like),
                func.lower(table.c.reported_code).like(q_like),
            )
        )
    if request_input.code:
        internal_codes, code_context = await deps.resolve_internal_codes_for_request(
            session,
            request_input.code,
            args,
        )
        filters.append(any_bigint_filter(table.c.procedure_code, internal_codes, "procedure_codes"))
    if request_input.min_claims is not None:
        filters.append(table.c.total_services >= request_input.min_claims)
    if request_input.min_total_cost is not None:
        filters.append(table.c.total_allowed_amount >= request_input.min_total_cost)
    return and_(*filters), code_context


async def _provider_procedures_claims_page(
    session: Any,
    args: Any,
    where_clause: Any,
    request_input: ProviderProceduresInput,
    deps: ProviderProceduresDeps,
) -> tuple[list[dict[str, Any]], int, str, str]:
    table = deps.provider_procedure_table
    count_result = await session.execute(select(func.count()).select_from(table).where(where_clause))
    total = int(count_result.scalar() or 0)
    order = normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_allowed_amount")
    query = apply_ordering(
        select(table).where(where_clause),
        order_by,
        order,
        {
            "procedure_code": table.c.procedure_code,
            "service_description": table.c.service_description,
            "reported_code": table.c.reported_code,
            "total_services": table.c.total_services,
            "total_allowed_amount": table.c.total_allowed_amount,
            "total_beneficiaries": table.c.total_beneficiaries,
            "generic_name": table.c.service_description,
            "brand_name": table.c.reported_code,
            "total_claims": table.c.total_services,
            "total_30day_fills": table.c.total_beneficiary_day_services,
            "total_day_supply": table.c.total_submitted_charges,
            "total_drug_cost": table.c.total_allowed_amount,
            "total_benes": table.c.total_beneficiaries,
        },
    )
    query = query.limit(request_input.pagination.limit).offset(request_input.pagination.offset)
    query_result = await session.execute(query)
    procedure_items = [
        normalize_service_payload(
            {**row_to_dict(procedure_record), "__include_legacy_fields__": request_input.include_legacy_fields}
        )
        for procedure_record in query_result
    ]
    return procedure_items, total, order_by, order


def _provider_procedures_claims_response(
    request_input: ProviderProceduresInput,
    procedure_items: list[dict[str, Any]],
    total: int,
    *,
    year: int,
    year_source: str,
    order_by: str,
    order: str,
    code_context: dict[str, Any] | None,
) -> Any:
    query_by_field: dict[str, Any] = {
        "npi": request_input.provider_npi,
        "year": year,
        "year_used": year,
        "year_source": year_source,
        "service_name": request_input.service_name or None,
        "reported_code": request_input.reported_code or None,
        "q": request_input.query_text or None,
        "code": request_input.code or None,
        "min_claims": request_input.min_claims,
        "min_total_cost": request_input.min_total_cost,
        "include_legacy_fields": request_input.include_legacy_fields,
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
    pagination = request_input.pagination
    return response.json(
        {
            "items": procedure_items,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": query_by_field,
        }
    )


async def execute_list_provider_procedures(
    request: Any,
    npi: str,
    *,
    deps: ProviderProceduresDeps,
) -> Any:
    """List procedure pricing records reported for a provider across PTG2 or claims."""

    session = get_session(request)
    args = request.args
    request_input = _parse_provider_procedures_input(args, npi)
    has_ptg2_selector = bool(
        request_input.plan_id
        or request_input.plan_external_id
        or request_input.source_key
        or request_input.snapshot_id
        or request_input.plan_release_id
    )
    if has_ptg2_selector:
        return await _execute_ptg2_provider_procedures(session, args, request_input, deps)

    year, year_source = await deps.resolve_year(session, deps.provider_procedure_table, request_input.year)
    where_clause, code_context = await _provider_procedures_claims_where(session, args, request_input, year, deps)
    procedure_items, total, order_by, order = await _provider_procedures_claims_page(
        session,
        args,
        where_clause,
        request_input,
        deps,
    )
    return _provider_procedures_claims_response(
        request_input,
        procedure_items,
        total,
        year=year,
        year_source=year_source,
        order_by=order_by,
        order=order,
        code_context=code_context,
    )


def provider_procedure_detail_query(
    provider_npi: int,
    internal_codes: Sequence[int],
    year: int,
    *,
    deps: ProviderProceduresDeps,
) -> Any:
    """Build the bounded provider-procedure lookup query."""

    provider_procedure_table = deps.provider_procedure_table
    procedure_table = deps.procedure_table
    return (
        select(
            provider_procedure_table,
            procedure_table.c.avg_submitted_charge,
            procedure_table.c.avg_allowed_amount,
            procedure_table.c.avg_payment_amount,
            procedure_table.c.avg_standardized_amount,
            procedure_table.c.total_allowed_amount,
            procedure_table.c.total_services.label("market_total_services"),
            procedure_table.c.total_beneficiaries.label("market_total_beneficiaries"),
            procedure_table.c.source_year,
        )
        .select_from(
            provider_procedure_table.outerjoin(
                procedure_table,
                provider_procedure_table.c.procedure_code == procedure_table.c.procedure_code,
            )
        )
        .where(
            and_(
                provider_procedure_table.c.npi == provider_npi,
                any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"),
                provider_procedure_table.c.year == year,
            )
        )
        .order_by(provider_procedure_table.c.total_services.desc().nullslast())
        .limit(1)
    )


async def execute_provider_procedure_detail(
    request: Any,
    npi: str,
    code_value: str,
    *,
    default_code_system: str = INTERNAL_CODE_SYSTEM,
    deps: ProviderProceduresDeps,
) -> Any:
    """Build the provider procedure detail response for an internal or external service code."""

    session = get_session(request)
    args = request.args
    provider_npi = parse_int(npi, "npi", minimum=1)
    year = parse_int(args.get("year"), "year", minimum=2013)
    include_legacy_fields = is_boolean_arg_enabled(
        args.get("include_legacy_fields"), "include_legacy_fields", default=False
    )
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")

    year, year_source = await deps.resolve_year(session, deps.provider_procedure_table, year)
    internal_codes, code_context = await deps.resolve_internal_codes_for_request(
        session,
        code_value,
        args,
        default_system=default_code_system,
    )
    query_result = await session.execute(provider_procedure_detail_query(provider_npi, internal_codes, year, deps=deps))
    procedure_row = query_result.first()
    if procedure_row is None:
        raise sanic.exceptions.NotFound("Provider procedure not found")

    procedure_payload = normalize_service_payload(
        {
            **row_to_dict(procedure_row),
            "__include_legacy_fields__": include_legacy_fields,
        }
    )
    procedure_payload["year_used"] = year
    procedure_payload["year_source"] = year_source
    procedure_payload["input_code"] = code_context["input_code"]
    procedure_payload["resolved_codes"] = code_context["resolved_codes"]
    procedure_payload["matched_via"] = code_context["matched_via"]
    return response.json(procedure_payload)


def provider_procedure_location_filters(
    provider_npi: int,
    internal_codes: list[int],
    year: int,
    state: str,
    city: str,
    zip5: str,
    *,
    location_table: Any,
) -> list[Any]:
    """Build SQLAlchemy WHERE predicates for provider-procedure location queries."""

    filters: list[Any] = [
        location_table.c.npi == provider_npi,
        any_bigint_filter(location_table.c.procedure_code, internal_codes, "procedure_codes"),
        location_table.c.year == year,
    ]
    if state:
        filters.append(func.upper(location_table.c.state) == state)
    if city:
        filters.append(func.lower(location_table.c.city).like(f"%{city}%"))
    if zip5:
        filters.append(location_table.c.zip5 == zip5)
    return filters


async def query_provider_procedure_locations(
    session: Any,
    args: Any,
    pagination: PaginationParams,
    filters: list[Any],
    include_legacy_fields: bool,
    *,
    location_table: Any,
) -> dict[str, Any]:
    """Execute count and ordered page queries against provider-procedure locations."""

    active_filters = [*filters, literal(False)] if parse_min_address_sources(args) else filters
    where_clause = and_(*active_filters)
    total = int(
        (await session.execute(select(func.count()).select_from(location_table).where(where_clause))).scalar() or 0
    )

    order = normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "city")
    query = apply_ordering(
        select(location_table).where(where_clause),
        order_by,
        order,
        {
            "city": location_table.c.city,
            "state": location_table.c.state,
            "zip5": location_table.c.zip5,
            "npi": location_table.c.npi,
        },
    )
    query = query.limit(pagination.limit).offset(pagination.offset)

    location_query_result = await session.execute(query)
    location_entries = [
        normalize_service_payload(
            {
                **row_to_dict(location_row),
                "__include_legacy_fields__": include_legacy_fields,
            }
        )
        for location_row in location_query_result
    ]
    return {
        "items": location_entries,
        "total": total,
        "order_by": order_by,
        "order": order,
    }


def provider_procedure_location_document(
    page_by_field: dict[str, Any],
    pagination: PaginationParams,
    query_by_field: dict[str, Any],
) -> dict[str, Any]:
    """Assemble the paginated provider-procedure location response payload."""

    return {
        "items": page_by_field["items"],
        "pagination": {
            "total": page_by_field["total"],
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": query_by_field,
    }


async def _load_provider_location_page(
    session: Any,
    args: Any,
    pagination: PaginationParams,
    filters: list[Any],
    include_legacy_fields: bool,
    *,
    deps: ProviderProceduresDeps,
) -> dict[str, Any]:
    if deps.query_provider_procedure_location_page is not None:
        return await deps.query_provider_procedure_location_page(
            session, args, pagination, filters, include_legacy_fields
        )
    return await query_provider_procedure_locations(
        session, args, pagination, filters, include_legacy_fields, location_table=deps.location_table
    )


async def execute_provider_procedure_locations(
    request: Any,
    npi: str,
    code_value: str,
    *,
    default_code_system: str = INTERNAL_CODE_SYSTEM,
    deps: ProviderProceduresDeps,
) -> Any:
    """Build the provider procedure location list response for a service code."""

    session = get_session(request)
    args = request.args
    parse_min_address_sources(args)
    provider_npi = parse_int(npi, "npi", minimum=1)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    year = parse_int(args.get("year"), "year", minimum=2013)
    state = str(args.get("state", "")).strip().upper()
    city = str(args.get("city", "")).strip().lower()
    zip5 = str(args.get("zip5", "")).strip()
    include_legacy_fields = is_boolean_arg_enabled(
        args.get("include_legacy_fields"), "include_legacy_fields", default=False
    )
    year, year_source = await deps.resolve_year(session, deps.location_table, year)
    internal_codes, code_context = await deps.resolve_internal_codes_for_request(
        session, code_value, args, default_system=default_code_system
    )
    filters = provider_procedure_location_filters(
        provider_npi, internal_codes, year, state, city, zip5, location_table=deps.location_table
    )
    page_by_field = await _load_provider_location_page(
        session, args, pagination, filters, include_legacy_fields, deps=deps
    )
    query_by_field = {
        "npi": provider_npi,
        "year": year,
        "year_used": year,
        "year_source": year_source,
        "state": state or None,
        "city": city or None,
        "zip5": zip5 or None,
        "include_legacy_fields": include_legacy_fields,
        "order_by": page_by_field["order_by"],
        "order": page_by_field["order"],
        "input_code": code_context["input_code"],
        "resolved_codes": code_context["resolved_codes"],
        "matched_via": code_context["matched_via"],
    }
    return response.json(provider_procedure_location_document(page_by_field, pagination, query_by_field))


async def procedure_provider_list_where(
    session: Any,
    args: Any,
    year: int,
    internal_codes: Sequence[int],
    list_values_by_name: dict[str, Any],
    *,
    deps: ProviderProceduresDeps,
) -> tuple[Any, Any]:
    """Build SQLAlchemy filters and provider-type resolution for procedure-provider listings."""

    provider_procedure_table = deps.provider_procedure_table
    provider_table = deps.provider_table
    filters: list[Any] = [
        any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"),
        provider_procedure_table.c.year == year,
        provider_table.c.year == year,
        provider_table.c.npi == provider_procedure_table.c.npi,
    ]
    if parse_min_address_sources(args):
        filters.append(literal(False))
    if list_values_by_name["state"]:
        filters.append(func.upper(provider_table.c.state) == list_values_by_name["state"])
    if list_values_by_name["city"]:
        filters.append(func.lower(provider_table.c.city).like(f"%{list_values_by_name['city']}%"))
    provider_type_clause, provider_type_resolution = await deps.provider_type_filter_clause(
        session,
        args,
        provider_table.c.provider_type,
        list_values_by_name["specialty"],
    )
    if provider_type_clause is not None:
        filters.append(provider_type_clause)
    if list_values_by_name["query_text"]:
        query_like = f"%{list_values_by_name['query_text']}%"
        filters.append(
            or_(
                func.lower(provider_table.c.provider_name).like(query_like),
                func.lower(provider_table.c.provider_type).like(query_like),
                cast(provider_table.c.npi, String).like(query_like),
            )
        )
    if list_values_by_name["min_claims"] is not None:
        filters.append(provider_procedure_table.c.total_services >= list_values_by_name["min_claims"])
    if list_values_by_name["min_total_cost"] is not None:
        filters.append(provider_procedure_table.c.total_allowed_amount >= list_values_by_name["min_total_cost"])
    return and_(*filters), provider_type_resolution


def procedure_provider_grouped_query(where_clause: Any, *, deps: ProviderProceduresDeps) -> Any:
    """Build grouped provider-level procedure totals query."""

    provider_procedure_table = deps.provider_procedure_table
    provider_table = deps.provider_table
    return (
        select(
            provider_procedure_table.c.npi.label("npi"),
            provider_table.c.provider_name.label("provider_name"),
            provider_table.c.provider_type.label("provider_type"),
            provider_table.c.city.label("city"),
            provider_table.c.state.label("state"),
            provider_table.c.zip5.label("zip5"),
            func.sum(provider_procedure_table.c.total_services).label("total_services"),
            func.sum(provider_procedure_table.c.total_submitted_charges).label("total_submitted_charges"),
            func.sum(provider_procedure_table.c.total_allowed_amount).label("total_allowed_amount"),
            func.sum(provider_procedure_table.c.total_beneficiaries).label("total_beneficiaries"),
            func.count().label("matched_rows"),
        )
        .select_from(
            provider_procedure_table.join(
                provider_table,
                provider_table.c.npi == provider_procedure_table.c.npi,
            )
        )
        .where(where_clause)
        .group_by(
            provider_procedure_table.c.npi,
            provider_table.c.provider_name,
            provider_table.c.provider_type,
            provider_table.c.city,
            provider_table.c.state,
            provider_table.c.zip5,
        )
    )


async def procedure_provider_list_page(
    session: Any,
    pagination: PaginationParams,
    where_clause: Any,
    include_legacy_fields: bool,
    order_by: str,
    order: str,
    *,
    deps: ProviderProceduresDeps,
) -> dict[str, Any]:
    """Execute count and ordered page queries for providers delivering a procedure."""

    grouped_subquery = procedure_provider_grouped_query(where_clause, deps=deps).subquery()
    count_result = await session.execute(select(func.count()).select_from(grouped_subquery))
    query = (
        apply_ordering(
            select(grouped_subquery),
            order_by,
            order,
            {
                "npi": grouped_subquery.c.npi,
                "provider_name": grouped_subquery.c.provider_name,
                "total_services": grouped_subquery.c.total_services,
                "total_submitted_charges": grouped_subquery.c.total_submitted_charges,
                "total_allowed_amount": grouped_subquery.c.total_allowed_amount,
                "total_beneficiaries": grouped_subquery.c.total_beneficiaries,
                "matched_rows": grouped_subquery.c.matched_rows,
                "total_claims": grouped_subquery.c.total_services,
                "total_day_supply": grouped_subquery.c.total_submitted_charges,
                "total_drug_cost": grouped_subquery.c.total_allowed_amount,
                "total_benes": grouped_subquery.c.total_beneficiaries,
            },
        )
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    query_result = await session.execute(query)
    return {
        "total": int(count_result.scalar() or 0),
        "order": order,
        "order_by": order_by,
        "items": [
            normalize_provider_service_aggregate(
                row_to_dict(provider_record),
                include_legacy=include_legacy_fields,
            )
            for provider_record in query_result
        ],
    }


def procedure_provider_list_document(
    page: dict[str, Any],
    pagination: PaginationParams,
    year: int,
    year_source: str,
    list_values_by_name: dict[str, Any],
    provider_type_resolution: Any,
    code_context: dict[str, Any],
) -> dict[str, Any]:
    """Assemble the response payload for procedure-provider listings."""

    return {
        "items": page["items"],
        "pagination": {
            "total": page["total"],
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": {
            "year": year,
            "year_used": year,
            "year_source": year_source,
            "state": list_values_by_name["state"] or None,
            "city": list_values_by_name["city"] or None,
            "specialty": list_values_by_name["specialty"] or None,
            "provider_type_resolution": provider_type_resolution,
            "q": list_values_by_name["query_text"] or None,
            "min_claims": list_values_by_name["min_claims"],
            "min_total_cost": list_values_by_name["min_total_cost"],
            "include_legacy_fields": list_values_by_name["include_legacy_fields"],
            "order_by": page["order_by"],
            "order": page["order"],
            "input_code": code_context["input_code"],
            "resolved_codes": code_context["resolved_codes"],
            "matched_via": code_context["matched_via"],
        },
    }


def _parse_procedure_provider_values(args: Any) -> dict[str, Any]:
    return {
        "min_claims": parse_float(args.get("min_claims"), "min_claims", minimum=0),
        "min_total_cost": parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0),
        "state": str(args.get("state", "")).strip().upper(),
        "city": str(args.get("city", "")).strip().lower(),
        "specialty": str(args.get("specialty", "")).strip().lower(),
        "query_text": str(args.get("q", "")).strip().lower(),
        "include_legacy_fields": is_boolean_arg_enabled(
            args.get("include_legacy_fields"), "include_legacy_fields", default=False
        ),
    }


async def execute_list_procedure_providers(
    request: Any,
    code_system: str,
    code: str,
    *,
    deps: ProviderProceduresDeps,
) -> Any:
    """List providers with claims history for the requested procedure or service code."""

    session = get_session(request)
    args = request.args
    parse_min_address_sources(args)
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    list_values_by_name = _parse_procedure_provider_values(args)
    order = normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_allowed_amount")
    year, year_source = await deps.resolve_year(
        session, deps.provider_procedure_table, parse_int(args.get("year"), "year", minimum=2013)
    )
    internal_codes, code_context = await deps.resolve_internal_codes_for_request(
        session, code, args, default_system=code_system
    )
    if deps.procedure_provider_list_where is not None:
        where_clause, provider_type_resolution = await deps.procedure_provider_list_where(
            session, args, year, internal_codes, list_values_by_name
        )
    else:
        where_clause, provider_type_resolution = await procedure_provider_list_where(
            session, args, year, internal_codes, list_values_by_name, deps=deps
        )
    page = await procedure_provider_list_page(
        session,
        pagination,
        where_clause,
        list_values_by_name["include_legacy_fields"],
        order_by,
        order,
        deps=deps,
    )
    return response.json(
        procedure_provider_list_document(
            page, pagination, year, year_source, list_values_by_name, provider_type_resolution, code_context
        )
    )


async def procedure_benchmark_values(
    session: Any,
    where_clause: Any,
    *,
    deps: ProviderProceduresDeps,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Compute procedure aggregate metrics and provider cost-level percentile thresholds."""

    provider_procedure_table = deps.provider_procedure_table
    provider_table = deps.provider_table
    aggregate_query = (
        select(
            func.count().label("matched_rows"),
            func.count(func.distinct(provider_procedure_table.c.npi)).label("provider_count"),
            func.sum(provider_procedure_table.c.total_services).label("total_services"),
            func.sum(provider_procedure_table.c.total_submitted_charges).label("total_submitted_charges"),
            func.sum(provider_procedure_table.c.total_allowed_amount).label("total_allowed_amount"),
            func.avg(provider_procedure_table.c.total_allowed_amount).label("avg_total_allowed_amount"),
            func.min(provider_procedure_table.c.total_allowed_amount).label("min_total_allowed_amount"),
            func.max(provider_procedure_table.c.total_allowed_amount).label("max_total_allowed_amount"),
        )
        .select_from(
            provider_procedure_table.join(provider_table, provider_table.c.npi == provider_procedure_table.c.npi)
        )
        .where(where_clause)
    )
    aggregate_result = await session.execute(aggregate_query)
    aggregate = row_to_dict(aggregate_result.first() or {})

    provider_costs_subquery = (
        select(
            provider_procedure_table.c.npi.label("npi"),
            func.sum(provider_procedure_table.c.total_allowed_amount).label("provider_total_allowed_amount"),
        )
        .select_from(
            provider_procedure_table.join(provider_table, provider_table.c.npi == provider_procedure_table.c.npi)
        )
        .where(where_clause)
        .group_by(provider_procedure_table.c.npi)
    ).subquery()

    threshold_query = select(
        func.percentile_cont(0.20).within_group(provider_costs_subquery.c.provider_total_allowed_amount).label("p20"),
        func.percentile_cont(0.40).within_group(provider_costs_subquery.c.provider_total_allowed_amount).label("p40"),
        func.percentile_cont(0.60).within_group(provider_costs_subquery.c.provider_total_allowed_amount).label("p60"),
        func.percentile_cont(0.80).within_group(provider_costs_subquery.c.provider_total_allowed_amount).label("p80"),
    )
    threshold_result = await session.execute(threshold_query)
    thresholds = row_to_dict(threshold_result.first() or {})
    return aggregate, thresholds


def procedure_benchmark_payload(
    aggregate: dict[str, Any],
    thresholds: dict[str, Any],
    include_legacy_fields: bool,
) -> dict[str, Any]:
    """Shape national/state procedure benchmark metrics and optional legacy aliases."""

    benchmark_payload_map: dict[str, Any] = {
        "matched_rows": int(aggregate.get("matched_rows") or 0),
        "provider_count": int(aggregate.get("provider_count") or 0),
        "total_services": float(aggregate.get("total_services") or 0.0),
        "total_submitted_charges": float(aggregate.get("total_submitted_charges") or 0.0),
        "total_allowed_amount": float(aggregate.get("total_allowed_amount") or 0.0),
        "avg_total_allowed_amount": float(aggregate.get("avg_total_allowed_amount") or 0.0),
        "min_total_allowed_amount": float(aggregate.get("min_total_allowed_amount") or 0.0),
        "max_total_allowed_amount": float(aggregate.get("max_total_allowed_amount") or 0.0),
        "estimated_cost_level_thresholds": {
            "$": {"max_total_allowed_amount": thresholds.get("p20")},
            "$$": {"max_total_allowed_amount": thresholds.get("p40")},
            "$$$": {"max_total_allowed_amount": thresholds.get("p60")},
            "$$$$": {"max_total_allowed_amount": thresholds.get("p80")},
            "$$$$$": {"min_total_allowed_amount": thresholds.get("p80")},
        },
    }
    if include_legacy_fields:
        benchmark_payload_map.update(
            {
                "total_claims": benchmark_payload_map["total_services"],
                "total_day_supply": benchmark_payload_map["total_submitted_charges"],
                "total_drug_cost": benchmark_payload_map["total_allowed_amount"],
                "avg_total_drug_cost": benchmark_payload_map["avg_total_allowed_amount"],
                "min_total_drug_cost": benchmark_payload_map["min_total_allowed_amount"],
                "max_total_drug_cost": benchmark_payload_map["max_total_allowed_amount"],
            }
        )
    return benchmark_payload_map


async def execute_procedure_benchmarks(
    request: Any,
    code_system: str,
    code: str,
    *,
    deps: ProviderProceduresDeps,
) -> Any:
    """Return national and state pricing benchmarks for a procedure or service code."""

    session = get_session(request)
    args = request.args
    year = parse_int(args.get("year"), "year", minimum=2013)
    state = str(args.get("state", "")).strip().upper()
    city = str(args.get("city", "")).strip().lower()
    include_legacy_fields = is_boolean_arg_enabled(
        args.get("include_legacy_fields"), "include_legacy_fields", default=False
    )
    provider_procedure_table = deps.provider_procedure_table
    provider_table = deps.provider_table
    year, year_source = await deps.resolve_year(session, provider_procedure_table, year)
    internal_codes, code_context = await deps.resolve_internal_codes_for_request(
        session,
        code,
        args,
        default_system=code_system,
    )
    filters = [
        any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"),
        provider_procedure_table.c.year == year,
        provider_table.c.npi == provider_procedure_table.c.npi,
        provider_table.c.year == provider_procedure_table.c.year,
    ]
    if state:
        filters.append(func.upper(provider_table.c.state) == state)
    if city:
        filters.append(func.lower(provider_table.c.city).like(f"%{city}%"))
    aggregate, thresholds = await procedure_benchmark_values(session, and_(*filters), deps=deps)
    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": year_source,
                "state": state or None,
                "city": city or None,
                "include_legacy_fields": include_legacy_fields,
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            },
            "benchmark": procedure_benchmark_payload(aggregate, thresholds, include_legacy_fields),
        }
    )


def procedure_geo_benchmark_payload(
    benchmark_row: dict[str, Any],
    scope: str,
    geography_value: str | None,
) -> dict[str, Any] | None:
    """Format one weighted geographic benchmark row or return None if empty."""

    if int(benchmark_row.get("rows") or 0) <= 0:
        return None
    return {
        "geography_scope": scope,
        "geography_value": geography_value or ("US" if scope == "national" else None),
        "total_services": as_float(benchmark_row.get("total_services")),
        "avg_submitted_charge": as_float(benchmark_row.get("avg_submitted_charge")),
        "avg_payment_amount": as_float(benchmark_row.get("avg_payment_amount")),
        "avg_standardized_amount": as_float(benchmark_row.get("avg_standardized_amount")),
    }


async def procedure_geo_scope_benchmark(
    session: Any,
    *,
    year: int,
    internal_codes: Sequence[int],
    scope: str,
    geography_value: str | None,
    geo_table: Any,
) -> dict[str, Any] | None:
    """Compute service-weighted geographic benchmarks for one scope."""

    filters = [
        geo_table.c.year == year,
        any_bigint_filter(geo_table.c.procedure_code, internal_codes, "procedure_code"),
        geo_table.c.geography_scope == scope,
    ]
    if geography_value is not None:
        filters.append(geo_table.c.geography_value == geography_value)
    total_services_expr = func.sum(geo_table.c.total_services)

    def _weighted_average(column: Any) -> Any:
        return func.sum(column * geo_table.c.total_services) / func.nullif(total_services_expr, 0)

    query = (
        select(
            func.count().label("rows"),
            total_services_expr.label("total_services"),
            _weighted_average(geo_table.c.avg_submitted_charge).label("avg_submitted_charge"),
            _weighted_average(geo_table.c.avg_payment_amount).label("avg_payment_amount"),
            _weighted_average(geo_table.c.avg_standardized_amount).label("avg_standardized_amount"),
        )
        .select_from(geo_table)
        .where(and_(*filters))
    )
    benchmark_query_result = await session.execute(query)
    benchmark_row = row_to_dict(benchmark_query_result.first() or {})
    return procedure_geo_benchmark_payload(benchmark_row, scope, geography_value)


def unavailable_procedure_geo_benchmarks(
    year: int | None,
    state: str,
    code_system: str,
    code: str,
) -> Any:
    """Return the empty unavailable response when geographic benchmark tables are absent."""

    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": "request" if year is not None else "env",
                "state": state or None,
                "data_status": "unavailable",
                "input_code": {
                    "code_system": normalize_code_system(code_system),
                    "code": normalize_code(code),
                },
                "resolved_codes": [],
                "matched_via": [],
            },
            "benchmarks": {"national": None, "state": None},
        }
    )


async def execute_procedure_geo_benchmarks(
    request: Any,
    code_system: str,
    code: str,
    *,
    deps: ProviderProceduresDeps,
) -> Any:
    """Return geographic pricing benchmarks for a procedure or service code."""

    session = get_session(request)
    args = request.args
    year = parse_int(args.get("year"), "year", minimum=2013)
    state = str(args.get("state", "")).strip().upper()
    geo_table = deps.procedure_geo_benchmark_table
    if not await deps.is_table_available(session, geo_table.name):
        return unavailable_procedure_geo_benchmarks(year, state, code_system, code)
    year, year_source = await deps.resolve_year(session, geo_table, year)
    internal_codes, code_context = await deps.resolve_internal_codes_for_request(
        session,
        code,
        args,
        default_system=code_system,
    )

    async def _geo_scope(scope: str, geography_value: str | None) -> dict[str, Any] | None:
        if deps.procedure_geo_scope_benchmark is not None:
            return await deps.procedure_geo_scope_benchmark(
                session, year=year, internal_codes=internal_codes, scope=scope, geography_value=geography_value
            )
        return await procedure_geo_scope_benchmark(
            session,
            year=year,
            internal_codes=internal_codes,
            scope=scope,
            geography_value=geography_value,
            geo_table=geo_table,
        )

    national = await _geo_scope("national", "US")
    state_benchmark = await _geo_scope("state", state) if state else None
    return response.json(
        {
            "query": {
                "year": year,
                "year_used": year,
                "year_source": year_source,
                "state": state or None,
                "input_code": code_context["input_code"],
                "resolved_codes": code_context["resolved_codes"],
                "matched_via": code_context["matched_via"],
            },
            "benchmarks": {
                "national": national,
                "state": state_benchmark,
            },
        }
    )

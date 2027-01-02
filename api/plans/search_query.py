# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Plan search query parsing, filtering, CTE assembly, and response hydration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sanic import response
from sqlalchemy import and_, func, or_, select

from api.endpoint.pagination import parse_bool_alias, parse_pagination
from api.plan_local_pricing import (
    FIND_PLAN_SUMMARY_FIELD_NAMES,
    MAX_INT32,
    MAX_VALID_AGE,
    MAX_VALID_YEAR,
    MIN_VALID_AGE,
    MIN_VALID_YEAR,
    LocalPriceScope,
    PlanSearchCteInputs,
    apply_scoped_price_bounds,
    build_find_plan_response_body,
    build_per_issuer_ranked_cte,
    build_plan_order_expressions,
    build_plan_query_text_clause,
    build_plan_search_ctes,
    effective_age_band_clause,
    hydrate_find_plan_rows,
    parse_bounded_int,
    parse_find_plan_extras,
    resolved_rating_area_list,
)
from api.plans.compat import plan_facade
from api.provider_detail_sql import any_int_filter, any_string_filter
from process.plan_network_state_filter import (
    PlanNetworkStatsUnavailable,
    parse_plan_network_state_params,
    resolve_plan_network_state_clause,
)


@dataclass(frozen=True)
class PlanSearchParams:
    """Normalized query inputs for `/plan/search`."""

    age: int | None
    rating_area: str | None
    zip_code: str
    year: int | None
    order: str
    order_by: str
    issuer_filters: list[int]
    plan_id_filter: str
    query_text: str
    state: str
    network_states: tuple[str, ...]
    network_state_mode: str
    network_state_scope: str
    search_extras: Any
    boolean_filter_by_name: dict[str, bool | None]
    numeric_bounds: dict[str, float | None]
    plan_types: list[str]
    metal_levels: list[str]
    csr_variations: list[str]
    pagination: Any
    include_facets: bool


def _parse_boolean_and_numeric_filters(args: Any) -> tuple[dict[str, bool | None], dict[str, float | None]]:
    facade = plan_facade()
    boolean_filter_by_name = {name: facade._parse_bool(args.get(name), name) for name in facade.SUMMARY_BOOLEAN_COLUMNS}
    numeric_bounds = {
        name: facade._parse_float(args.get(name), name)
        for name in (
            "deductible_min",
            "deductible_max",
            "moop_min",
            "moop_max",
            "premium_min",
            "premium_max",
        )
    }
    return boolean_filter_by_name, numeric_bounds


def _parse_issuer_filters(args: Any) -> list[int]:
    facade = plan_facade()
    issuer_id_raw = args.get("issuer_id")
    issuer_id = (
        parse_bounded_int(issuer_id_raw, "issuer_id", min_value=1, max_value=MAX_INT32) if issuer_id_raw else None
    )
    requested_issuer_ids = [
        parse_bounded_int(
            issuer_id_value,
            "issuer_ids",
            min_value=1,
            max_value=MAX_INT32,
            error_message="issuer_ids must be integers",
        )
        for issuer_id_value in facade._get_list_param(args, "issuer_ids")
    ]
    issuer_filters = list(requested_issuer_ids)
    if issuer_id is not None:
        issuer_filters.append(issuer_id)
    return sorted(set(issuer_filters))


def parse_plan_search_params(args: Any) -> PlanSearchParams:
    """Parse and validate `/plan/search` query arguments."""
    facade = plan_facade()
    network_states, network_state_mode, network_state_scope = parse_plan_network_state_params(args)
    search_extras = parse_find_plan_extras(args, parse_bool=facade._parse_bool, get_list_param=facade._get_list_param)
    boolean_filter_by_name, numeric_bounds = _parse_boolean_and_numeric_filters(args)
    pagination = parse_pagination(
        args,
        default_limit=100,
        max_limit=200,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )
    include_facets = parse_bool_alias(args, "include_facets", "include_aggregations", default=True)
    year_raw = args.get("year")
    age_raw = args.get("age")
    year = parse_bounded_int(year_raw, "year", min_value=MIN_VALID_YEAR, max_value=MAX_VALID_YEAR) if year_raw else None
    age = parse_bounded_int(age_raw, "age", min_value=MIN_VALID_AGE, max_value=MAX_VALID_AGE) if age_raw else None
    issuer_filters = _parse_issuer_filters(args)
    state = (args.get("state") or "").strip().upper()
    if state and len(state) != 2:
        raise sanic.exceptions.BadRequest("state must be a 2-letter code")

    return PlanSearchParams(
        age=age,
        rating_area=args.get("rating_area"),
        zip_code=(args.get("zip_code") or "").strip(),
        year=year,
        order=(args.get("order") or "asc").lower(),
        order_by=(args.get("order_by") or "plan_id").lower(),
        issuer_filters=issuer_filters,
        plan_id_filter=(args.get("plan_id") or "").strip(),
        query_text=(args.get("q") or "").strip(),
        state=state,
        network_states=tuple(network_states),
        network_state_mode=network_state_mode,
        network_state_scope=network_state_scope,
        search_extras=search_extras,
        boolean_filter_by_name=boolean_filter_by_name,
        numeric_bounds=numeric_bounds,
        plan_types=[plan_type.upper() for plan_type in facade._get_list_param(args, "plan_types")],
        metal_levels=facade._get_list_param(args, "metal_levels"),
        csr_variations=facade._get_list_param(args, "csr_variations"),
        pagination=pagination,
        include_facets=include_facets,
    )


async def _append_core_plan_filters(
    session: Any,
    params: PlanSearchParams,
    plan_filters: list[Any],
    filters_by_name: dict[str, Any],
) -> None:
    facade = plan_facade()
    plan_tbl = facade.plan_table
    if params.state:
        plan_filters.append(plan_tbl.c.state == params.state)
        facade._append_filter(filters_by_name, "state", params.state)
    if params.network_states:
        facade._append_filter(filters_by_name, "network_state", list(params.network_states))
        facade._append_filter(filters_by_name, "network_state_mode", params.network_state_mode)
        facade._append_filter(filters_by_name, "network_state_scope", params.network_state_scope)
        try:
            plan_filters.append(
                await resolve_plan_network_state_clause(
                    session,
                    states=params.network_states,
                    state_mode=params.network_state_mode,
                    state_scope=params.network_state_scope,
                    plan_table=plan_tbl,
                    plan_network_tier_table=facade.plan_network_tier_table,
                )
            )
        except PlanNetworkStatsUnavailable as exc:
            raise sanic.exceptions.ServiceUnavailable(
                "Precomputed network statistics are unavailable for the current serving generation."
            ) from exc
    if params.year is not None:
        plan_filters.append(plan_tbl.c.year == params.year)
        facade._append_filter(filters_by_name, "year", params.year)
    if params.issuer_filters:
        plan_filters.append(any_int_filter(plan_tbl.c.issuer_id, params.issuer_filters, "issuer_ids"))
        key = "issuer_id" if len(params.issuer_filters) == 1 else "issuer_ids"
        facade._append_filter(
            filters_by_name, key, params.issuer_filters[0] if key == "issuer_id" else params.issuer_filters
        )
    if params.search_extras.exclude_issuer_ids:
        plan_filters.append(
            or_(
                plan_tbl.c.issuer_id.is_(None),
                ~any_int_filter(plan_tbl.c.issuer_id, params.search_extras.exclude_issuer_ids, "exclude_issuer_ids"),
            )
        )
        facade._append_filter(filters_by_name, "exclude_issuer_ids", params.search_extras.exclude_issuer_ids)
    if params.search_extras.has_tobacco_param:
        facade._append_filter(filters_by_name, "tobacco", params.search_extras.is_tobacco)
    if params.search_extras.top_plans_per_issuer is not None:
        facade._append_filter(filters_by_name, "top_plans_per_issuer", params.search_extras.top_plans_per_issuer)
    if params.plan_id_filter:
        plan_filters.append(plan_tbl.c.plan_id.ilike(f"%{params.plan_id_filter}%"))
        facade._append_filter(filters_by_name, "plan_id", params.plan_id_filter)
    if params.query_text:
        plan_filters.append(build_plan_query_text_clause(plan_tbl, facade.issuer_table, params.query_text))
        facade._append_filter(filters_by_name, "q", params.query_text)


async def _resolve_zip_filters(
    session: Any,
    params: PlanSearchParams,
    plan_filters: list[Any],
    filters_by_name: dict[str, Any],
    warnings: list[dict[str, str]],
) -> tuple[list[str], dict[str, list[str]], bool]:
    facade = plan_facade()
    if not params.zip_code:
        return [], {}, False
    facade._append_filter(filters_by_name, "zip_code", params.zip_code)
    zip_states = await facade._states_for_zip(session, params.zip_code)
    if not zip_states:
        warnings.append({"code": "zip_not_found", "message": f"Could not resolve states for ZIP '{params.zip_code}'"})
        return [], {}, True
    plan_filters.append(any_string_filter(facade.plan_table.c.state, zip_states, "zip_states"))
    zip_rating_areas_by_state: dict[str, list[str]] = {}
    if not params.rating_area:
        target_zip_states = [params.state] if params.state else zip_states
        zip_rating_areas_by_state = await facade._rating_areas_for_zip(session, params.zip_code, target_zip_states)
        missing_ra_states = [st for st in target_zip_states if not zip_rating_areas_by_state.get(st)]
        if missing_ra_states:
            warnings.append(
                {
                    "code": "rating_area_fallback",
                    "message": (
                        f"Could not resolve a specific rating area for ZIP '{params.zip_code}'; "
                        "returning state-level plans."
                    ),
                }
            )
    return zip_states, zip_rating_areas_by_state, False


def _append_price_existence_filter(
    params: PlanSearchParams,
    zip_states: list[str],
    zip_rating_areas_by_state: dict[str, list[str]],
    plan_filters: list[Any],
) -> None:
    facade = plan_facade()
    has_explicit_price_filter = bool(params.age is not None or params.rating_area)
    if not (has_explicit_price_filter or zip_rating_areas_by_state):
        return
    plan_tbl = facade.plan_table
    prices_tbl = facade.plan_prices_table
    base_price_clauses = [
        prices_tbl.c.plan_id == plan_tbl.c.plan_id,
        prices_tbl.c.year == plan_tbl.c.year,
    ]
    price_conditions = list(base_price_clauses)
    if params.rating_area:
        price_conditions.append(prices_tbl.c.rating_area_id == params.rating_area)
    elif zip_rating_areas_by_state:
        price_conditions.append(
            facade._paired_rating_area_clause(
                plan_tbl.c.state, zip_rating_areas_by_state, "zip_ra", all_states=zip_states
            )
        )
    if params.age is not None:
        price_conditions.append(effective_age_band_clause(prices_tbl, params.age))
    local_price_exists = select(prices_tbl.c.plan_id).where(and_(*price_conditions)).exists()
    if has_explicit_price_filter:
        plan_filters.append(local_price_exists)
    else:
        any_price_exists = select(prices_tbl.c.plan_id).where(and_(*base_price_clauses)).exists()
        plan_filters.append(or_(local_price_exists, ~any_price_exists))


def _record_scope_and_summary_filters(
    params: PlanSearchParams,
    summary_filters: list[Any],
    filters_by_name: dict[str, Any],
) -> None:
    facade = plan_facade()
    summary_tbl = facade.plan_search_summary_table
    if params.rating_area:
        facade._append_filter(filters_by_name, "rating_area", params.rating_area)
    if params.age is not None:
        facade._append_filter(filters_by_name, "age", params.age)
    for key, param_val in (
        ("limit", params.pagination.limit),
        ("page", params.pagination.page),
        ("offset", params.pagination.offset),
        ("include_facets", params.include_facets),
        ("order", params.order),
        ("order_by", params.order_by),
    ):
        facade._append_filter(filters_by_name, key, param_val)

    for key, filter_value in params.boolean_filter_by_name.items():
        if filter_value is None:
            continue
        column = facade.SUMMARY_BOOLEAN_COLUMNS.get(key)
        if column is not None:
            summary_filters.append(column.is_(True) if filter_value else column.is_(False))
            facade._append_filter(filters_by_name, key, filter_value)

    bounds = params.numeric_bounds
    for key, column, is_min in (
        ("deductible_min", summary_tbl.c.deductible_inn_individual, True),
        ("deductible_max", summary_tbl.c.deductible_inn_individual, False),
        ("moop_min", summary_tbl.c.moop_inn_individual, True),
        ("moop_max", summary_tbl.c.moop_inn_individual, False),
    ):
        bound_val = bounds[key]
        if bound_val is not None:
            summary_filters.append(column >= bound_val if is_min else column <= bound_val)
            facade._append_filter(filters_by_name, key, bound_val)
    for key in ("premium_min", "premium_max"):
        if bounds[key] is not None:
            facade._append_filter(filters_by_name, key, bounds[key])
    if params.plan_types:
        summary_filters.append(any_string_filter(summary_tbl.c.plan_type, params.plan_types, "plan_types"))
        facade._append_filter(filters_by_name, "plan_types", params.plan_types)
    if params.metal_levels:
        lowered_levels = [metal_level.lower() for metal_level in params.metal_levels]
        summary_filters.append(any_string_filter(func.lower(summary_tbl.c.metal_level), lowered_levels, "metal_levels"))
        facade._append_filter(filters_by_name, "metal_levels", params.metal_levels)
    if params.csr_variations:
        lowered_csr_values = [csr_variation.lower() for csr_variation in params.csr_variations]
        summary_filters.append(
            any_string_filter(func.lower(summary_tbl.c.csr_variation), lowered_csr_values, "csr_variations")
        )
        facade._append_filter(filters_by_name, "csr_variations", params.csr_variations)


async def _fetch_search_page_rows(
    session: Any,
    filtered_plans: Any,
    local_price_cte: Any,
    order_expression: Any,
    secondary_order: Any,
    pagination: Any,
) -> tuple[list[dict[str, Any]], list[tuple[Any, Any]], dict[tuple[Any, Any], dict[str, Any]]]:
    facade = plan_facade()
    plan_tbl = facade.plan_table
    summary_tbl = facade.plan_search_summary_table
    select_columns = [
        plan_tbl,
        *[summary_tbl.c[field_name] for field_name in FIND_PLAN_SUMMARY_FIELD_NAMES],
        summary_tbl.c.attributes,
        summary_tbl.c.plan_benefits,
    ]
    from_clause = plan_tbl.join(
        filtered_plans,
        and_(plan_tbl.c.plan_id == filtered_plans.c.plan_id, plan_tbl.c.year == filtered_plans.c.year),
    ).join(
        summary_tbl,
        and_(summary_tbl.c.plan_id == filtered_plans.c.plan_id, summary_tbl.c.year == filtered_plans.c.year),
    )
    if local_price_cte is not None:
        from_clause = from_clause.outerjoin(
            local_price_cte,
            and_(
                local_price_cte.c.plan_id == filtered_plans.c.plan_id,
                local_price_cte.c.year == filtered_plans.c.year,
            ),
        )
    data_stmt = (
        select(*select_columns)
        .select_from(from_clause)
        .order_by(order_expression, *secondary_order)
        .offset(pagination.offset)
        .limit(pagination.limit)
    )
    plans_rows = facade._result_rows(await session.execute(data_stmt))
    return hydrate_find_plan_rows(
        plans_rows,
        row_to_dict=facade._row_to_dict,
        normalize_attributes=facade._normalize_attribute_map,
        summary_attributes_to_dict=facade._summary_attributes_to_dict,
        summary_benefits_to_dict=facade._summary_benefits_to_dict,
    )


async def _fetch_scoped_price_bounds(
    session: Any,
    plan_keys: list[tuple[Any, Any]],
    params: PlanSearchParams,
    zip_states: list[str],
    zip_rating_areas_by_state: dict[str, list[str]],
) -> dict[Any, Any]:
    facade = plan_facade()
    plan_ids = sorted({key[0] for key in plan_keys})
    plan_years = sorted({key[1] for key in plan_keys})
    if not plan_ids:
        return {}
    prices_tbl = facade.plan_prices_table
    price_stmt = select(prices_tbl).where(any_string_filter(prices_tbl.c.plan_id, plan_ids, "plan_ids"))
    if plan_years:
        price_stmt = price_stmt.where(any_int_filter(prices_tbl.c.year, plan_years, "plan_years"))
    if params.rating_area:
        price_stmt = price_stmt.where(prices_tbl.c.rating_area_id == params.rating_area)
    elif zip_rating_areas_by_state:
        price_stmt = price_stmt.where(
            facade._paired_rating_area_clause(
                prices_tbl.c.state, zip_rating_areas_by_state, "price_zip_ra", all_states=zip_states
            )
        )
    if params.age is not None:
        price_stmt = price_stmt.where(effective_age_band_clause(prices_tbl, params.age))
    if params.state:
        price_stmt = price_stmt.where(prices_tbl.c.state == params.state)
    price_cursor = await session.execute(price_stmt)
    return facade._collect_price_bounds(price_cursor, is_tobacco=params.search_extras.is_tobacco, age=params.age)


async def _fetch_issuer_counts(session: Any, filtered_plans: Any) -> list[dict[str, Any]]:
    facade = plan_facade()
    plan_tbl = facade.plan_table
    issuer_tbl = facade.issuer_table
    issuer_join = plan_tbl.join(
        filtered_plans,
        and_(plan_tbl.c.plan_id == filtered_plans.c.plan_id, plan_tbl.c.year == filtered_plans.c.year),
    ).join(issuer_tbl, issuer_tbl.c.issuer_id == plan_tbl.c.issuer_id, isouter=True)
    issuer_stmt = (
        select(
            plan_tbl.c.issuer_id.label("issuer_id"),
            func.max(issuer_tbl.c.issuer_name).label("issuer_name"),
            func.count().label("plan_count"),
        )
        .select_from(issuer_join)
        .group_by(plan_tbl.c.issuer_id)
        .order_by(func.count().desc(), plan_tbl.c.issuer_id)
    )
    issuers: list[dict[str, Any]] = []
    for issuer_row in facade._result_rows(await session.execute(issuer_stmt)):
        row_dict = facade._row_to_dict(issuer_row)
        issuers.append(
            {
                "issuer_id": row_dict.get("issuer_id"),
                "issuer_name": row_dict.get("issuer_name"),
                "plan_count": row_dict.get("plan_count"),
            }
        )
    return issuers


def _build_filtered_plan_ctes(
    params: PlanSearchParams,
    plan_filters: list[Any],
    summary_filters: list[Any],
    zip_states: list[str],
    zip_rating_areas_by_state: dict[str, list[str]],
) -> tuple[Any, Any, Any, Any, LocalPriceScope, list[dict[str, str]]]:
    facade = plan_facade()
    price_scope = LocalPriceScope(
        rating_area=params.rating_area,
        zip_rating_areas_by_state=zip_rating_areas_by_state or None,
        zip_states=zip_states or None,
        age=params.age,
        state=params.state or None,
        year=params.year,
        is_tobacco=params.search_extras.is_tobacco,
    )
    premium_min = params.numeric_bounds["premium_min"]
    premium_max = params.numeric_bounds["premium_max"]
    wants_local_price_cte = (price_scope.has_local_scope or params.search_extras.is_tobacco) and (
        premium_min is not None or premium_max is not None or params.order_by in {"premium_min", "premium_max"}
    )
    has_narrow_scope = bool(
        params.state or zip_states or params.rating_area or params.issuer_filters or params.plan_id_filter
    )
    filtered_plans, local_price_cte, scope_warnings = build_plan_search_ctes(
        PlanSearchCteInputs(
            plan_table=facade.plan_table,
            summary_table=facade.plan_search_summary_table,
            plan_prices_table=facade.plan_prices_table,
            plan_filters=plan_filters,
            summary_filters=summary_filters,
            price_scope=price_scope,
            wants_local_price_cte=wants_local_price_cte,
            has_narrow_scope=has_narrow_scope,
            premium_min=premium_min,
            premium_max=premium_max,
            paired_rating_area_clause=facade._paired_rating_area_clause,
        )
    )
    order_expression, secondary_order = build_plan_order_expressions(
        order_by=params.order_by,
        order=params.order,
        plan_table=facade.plan_table,
        summary_table=facade.plan_search_summary_table,
        local_price_cte=local_price_cte,
    )
    if params.search_extras.top_plans_per_issuer is not None:
        filtered_plans = build_per_issuer_ranked_cte(
            filtered_plans,
            plan_table=facade.plan_table,
            summary_table=facade.plan_search_summary_table,
            local_price_cte=local_price_cte,
            primary_order=order_expression,
            secondary_order=secondary_order,
            top_plans_per_issuer=params.search_extras.top_plans_per_issuer,
        )
    return filtered_plans, local_price_cte, order_expression, secondary_order, price_scope, scope_warnings


async def _execute_filtered_plan_search(
    session: Any,
    params: PlanSearchParams,
    cte_bundle: tuple[Any, Any, Any, Any, LocalPriceScope],
    zip_context: tuple[list[str], dict[str, list[str]]],
    response_context: tuple[dict[str, Any], dict[str, Any], list[dict[str, str]]],
) -> Any:
    facade = plan_facade()
    filtered_plans, local_price_cte, order_expression, secondary_order, price_scope = cte_bundle
    zip_states, zip_rating_areas_by_state = zip_context
    facets_by_category, filters_by_name, warnings = response_context
    page_tuple = (params.pagination.page, params.pagination.limit, params.pagination.offset)

    total = facade._result_scalar(await session.execute(select(func.count()).select_from(filtered_plans))) or 0
    if params.include_facets and total > 0:
        facets_by_category = await facade._compute_facets(session, filtered_plans)
    plan_results, plan_keys, result_lookup = await _fetch_search_page_rows(
        session, filtered_plans, local_price_cte, order_expression, secondary_order, params.pagination
    )
    resolved_areas = (
        resolved_rating_area_list(params.rating_area, zip_rating_areas_by_state)
        if (params.zip_code or params.rating_area)
        else None
    )
    if not plan_results:
        return response.json(
            build_find_plan_response_body(
                total=total,
                pagination=page_tuple,
                results=[],
                issuers=[],
                facets=facets_by_category,
                applied_filters=filters_by_name,
                warnings=warnings,
                resolved_areas=resolved_areas,
            ),
            default=str,
        )
    price_bounds_by_plan = await _fetch_scoped_price_bounds(
        session, plan_keys, params, zip_states, zip_rating_areas_by_state
    )
    apply_scoped_price_bounds(result_lookup, price_bounds_by_plan, scope=price_scope)
    issuers = await _fetch_issuer_counts(session, filtered_plans)
    return response.json(
        build_find_plan_response_body(
            total=total,
            pagination=page_tuple,
            results=plan_results,
            issuers=issuers,
            facets=facets_by_category,
            applied_filters=filters_by_name,
            warnings=warnings,
            resolved_areas=resolved_areas,
        ),
        default=str,
    )


async def run_find_a_plan(request: Any) -> Any:
    """Execute `/plan/search` with full filtering, facet computation, and price hydration."""
    facade = plan_facade()
    params = parse_plan_search_params(request.args)
    session = facade._get_session(request)
    filters_by_name: dict[str, Any] = {}
    warnings: list[dict[str, str]] = []
    facets_by_category = facade._empty_facets() if params.include_facets else {}
    plan_filters: list[Any] = []
    summary_filters: list[Any] = []

    await _append_core_plan_filters(session, params, plan_filters, filters_by_name)
    zip_states, zip_rating_areas_by_state, is_zip_missing = await _resolve_zip_filters(
        session, params, plan_filters, filters_by_name, warnings
    )
    if is_zip_missing:
        page_tuple = (params.pagination.page, params.pagination.limit, params.pagination.offset)
        return response.json(
            build_find_plan_response_body(
                total=0,
                pagination=page_tuple,
                results=[],
                issuers=[],
                facets=facets_by_category,
                applied_filters=filters_by_name,
                warnings=warnings,
                resolved_areas=[],
            ),
            default=str,
        )
    _append_price_existence_filter(params, zip_states, zip_rating_areas_by_state, plan_filters)
    _record_scope_and_summary_filters(params, summary_filters, filters_by_name)
    filtered_plans, local_price_cte, order_expression, secondary_order, price_scope, scope_warnings = (
        _build_filtered_plan_ctes(params, plan_filters, summary_filters, zip_states, zip_rating_areas_by_state)
    )
    warnings.extend(scope_warnings)
    return await _execute_filtered_plan_search(
        session,
        params,
        (filtered_plans, local_price_cte, order_expression, secondary_order, price_scope),
        (zip_states, zip_rating_areas_by_state),
        (facets_by_category, filters_by_name, warnings),
    )

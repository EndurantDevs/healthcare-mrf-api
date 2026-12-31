# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Claims-lane procedure provider search extracted from ``api.endpoint.pricing``."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sanic import response
from sanic.exceptions import InvalidUsage
from sqlalchemy import and_, func, literal, or_, select

from api.custom_import_provider_service_sql import (
    build_provider_service_claims_statements,
    provider_service_zip_filter,
    single_procedure_provider_page_query,
)
from api.pricing.parsing import (
    as_float,
    distance_bucket,
    normalize_provider_service_aggregate,
    normalize_zip5,
    row_to_dict,
)
from api.provider_detail_sql import any_bigint_filter
from api.provider_service_scope import (
    _canonical_network_procedure_clause,
    _canonical_procedure_location_filter,
    _provider_service_evidence,
)


@dataclass(frozen=True)
class _ClaimsSearchState:
    year: int
    year_source: str
    canonical_network_clause: Any
    canonical_location_filter: Any
    zip_distance_map: dict[str, dict[str, Any]]
    zip_filter_values: list[str]
    provider_type_clause: Any
    provider_type_resolution: Any
    procedure_resolution_by_field: dict[str, Any] | None
    internal_codes: list[int]
    code_context: dict[str, Any] | None
    provider_procedure_from: Any
    where_clause: Any


async def _load_claims_zip_distance_map(
    session: Any,
    parsed: Any,
    deps: Any,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    zip_distance_map: dict[str, dict[str, Any]] = {}
    zip_filter_values: list[str] = []
    if not (parsed.zip5 and parsed.zip_radius_miles > 0):
        return zip_distance_map, zip_filter_values
    zip_entries = await deps.zip_radius_rows(
        session,
        zip5=parsed.zip5,
        radius_miles=parsed.zip_radius_miles,
        state_hint=parsed.state or None,
    )
    for zip_entry in sorted(
        zip_entries,
        key=lambda entry_by_field: (
            as_float(entry_by_field.get("distance_miles")) or 0.0,
            str(entry_by_field.get("zip5") or ""),
        ),
    ):
        candidate_zip = normalize_zip5(zip_entry.get("zip5"))
        if candidate_zip is None or candidate_zip in zip_distance_map:
            continue
        distance_value = as_float(zip_entry.get("distance_miles"))
        zip_distance_map[candidate_zip] = {
            "distance_miles": distance_value,
            "distance_bucket": distance_bucket(distance_value),
        }
        zip_filter_values.append(candidate_zip)
    if parsed.zip5 not in zip_distance_map:
        zip_distance_map[parsed.zip5] = {"distance_miles": 0.0, "distance_bucket": "zip_exact"}
        zip_filter_values.insert(0, parsed.zip5)
    return zip_distance_map, zip_filter_values


async def _build_claims_text_clause(
    session: Any,
    query_text: str,
    provider_procedure_table: Any,
    deps: Any,
) -> tuple[Any, dict[str, Any] | None]:
    q_like = f"%{query_text}%"
    q_clauses = [
        func.lower(provider_procedure_table.c.service_description).like(q_like),
        func.lower(provider_procedure_table.c.reported_code).like(q_like),
    ]
    terminology_matches = await deps.query_terminology(
        session, domain="procedure", term=query_text, exact=True, include_broad=True, limit=50
    )
    terminology_internal_codes = await deps.internal_procedure_codes_from_terminology(session, terminology_matches)
    if terminology_internal_codes:
        q_clauses.append(
            any_bigint_filter(provider_procedure_table.c.procedure_code, terminology_internal_codes, "term_codes")
        )
    procedure_resolution_by_field = (
        {
            "input": query_text,
            "matches": terminology_matches,
            "internal_codes": [str(code_val) for code_val in terminology_internal_codes],
        }
        if terminology_matches
        else None
    )
    return or_(*q_clauses), procedure_resolution_by_field


def _assemble_claims_base_filters(
    search_input: Any,
    parsed: Any,
    year: int,
    canonical_network_clause: Any,
    zip_filter_values: list[str],
    deps: Any,
) -> list[Any]:
    provider_table = deps.provider_table
    provider_procedure_table = deps.provider_procedure_table
    filters: list[Any] = [
        provider_procedure_table.c.year == year,
        provider_table.c.year == year,
        provider_table.c.npi == provider_procedure_table.c.npi,
    ]
    if canonical_network_clause is not None:
        filters.append(canonical_network_clause)
    elif search_input.minimum_sources:
        filters.append(literal(False))
    if parsed.npi is not None:
        filters.append(provider_procedure_table.c.npi == parsed.npi)
    if canonical_network_clause is None and parsed.state:
        filters.append(func.upper(provider_table.c.state) == parsed.state)
    if canonical_network_clause is None and parsed.city and not (parsed.zip5 and parsed.zip_radius_miles > 0):
        filters.append(func.lower(provider_table.c.city).like(f"%{parsed.city}%"))
    zip_filter = provider_service_zip_filter(
        provider_table.c.zip5,
        deps.geo_zip_table,
        parsed.zip5,
        zip_filter_values,
        (parsed.latitude, parsed.longitude, parsed.coordinate_radius_miles),
        deps.distance_miles_expression,
    )
    if canonical_network_clause is None and zip_filter is not None:
        filters.append(zip_filter)
    if search_input.import_context is None:
        if parsed.min_claims is not None:
            filters.append(provider_procedure_table.c.total_services >= parsed.min_claims)
        if parsed.min_total_cost is not None:
            filters.append(provider_procedure_table.c.total_allowed_amount >= parsed.min_total_cost)
    return filters


async def _resolve_claims_geography_scope(
    search_input: Any,
    parsed: Any,
    deps: Any,
) -> tuple[Any, Any, dict[str, dict[str, Any]], list[str]]:
    canonical_network_clause = search_input.canonical_network_clause
    if canonical_network_clause is None:
        zip_distance_map, zip_filter_values = await _load_claims_zip_distance_map(search_input.session, parsed, deps)
        return None, None, zip_distance_map, zip_filter_values
    anchor = (
        await deps.canonical_procedure_zip_anchor(search_input.session, parsed.zip5)
        if parsed.zip5 and parsed.zip_radius_miles > 0
        else None
    )
    canonical_location_filter = _canonical_procedure_location_filter(
        state=parsed.state,
        city=parsed.city,
        zip5=parsed.zip5,
        zip_radius=parsed.zip_radius_miles,
        coordinates=(parsed.latitude, parsed.longitude, parsed.coordinate_radius_miles),
        zip_anchor=anchor,
        min_address_sources=search_input.minimum_sources,
    )
    updated_clause = _canonical_network_procedure_clause(
        search_input.args,
        search_input.import_context,
        deps.provider_procedure_table.c.npi,
        location_filter=canonical_location_filter,
    )
    return updated_clause, canonical_location_filter, {}, []


async def _build_claims_search_state(
    search_input: Any,
    parsed: Any,
    deps: Any,
) -> _ClaimsSearchState:
    session = search_input.session
    provider_procedure_table = deps.provider_procedure_table
    year, year_source = await deps.resolve_year(session, provider_procedure_table, parsed.year)
    canonical_clause, canonical_loc_filter, zip_distance_map, zip_filter_values = await _resolve_claims_geography_scope(
        search_input, parsed, deps
    )
    filters = _assemble_claims_base_filters(search_input, parsed, year, canonical_clause, zip_filter_values, deps)
    provider_type_clause, provider_type_resolution = await deps.provider_type_filter_clause(
        session, search_input.args, deps.provider_table.c.provider_type, parsed.specialty
    )
    if provider_type_clause is not None:
        filters.append(provider_type_clause)
    procedure_resolution_by_field = None
    if parsed.query_text:
        text_clause, procedure_resolution_by_field = await _build_claims_text_clause(
            session, parsed.query_text, provider_procedure_table, deps
        )
        filters.append(text_clause)
    internal_codes: list[int] = []
    code_context: dict[str, Any] | None = None
    if parsed.code:
        internal_codes, code_context = await deps.resolve_internal_codes_for_request(
            session, parsed.code, search_input.args
        )
        filters.append(any_bigint_filter(provider_procedure_table.c.procedure_code, internal_codes, "procedure_codes"))
    provider_procedure_from = provider_procedure_table.join(
        deps.provider_table, deps.provider_table.c.npi == provider_procedure_table.c.npi
    )
    if parsed.provider_sex_code is not None:
        provider_procedure_from = provider_procedure_from.join(
            deps.npi_data_table, deps.npi_data_table.c.npi == provider_procedure_table.c.npi
        )
        filters.append(deps.npi_data_table.c.provider_sex_code == parsed.provider_sex_code)
    return _ClaimsSearchState(
        year=year,
        year_source=year_source,
        canonical_network_clause=canonical_clause,
        canonical_location_filter=canonical_loc_filter,
        zip_distance_map=zip_distance_map,
        zip_filter_values=zip_filter_values,
        provider_type_clause=provider_type_clause,
        provider_type_resolution=provider_type_resolution,
        procedure_resolution_by_field=procedure_resolution_by_field,
        internal_codes=internal_codes,
        code_context=code_context,
        provider_procedure_from=provider_procedure_from,
        where_clause=and_(*filters),
    )


def _can_use_single_procedure_fast_path(
    search_input: Any,
    parsed: Any,
    claims_state: _ClaimsSearchState,
) -> bool:
    return (
        search_input.import_context is None
        and claims_state.canonical_network_clause is None
        and not search_input.minimum_sources
        and len(claims_state.internal_codes) == 1
        and not parsed.query_text
        and not parsed.state
        and not parsed.city
        and not parsed.zip5
        and parsed.npi is None
        and parsed.latitude is None
        and claims_state.provider_type_clause is None
        and parsed.provider_sex_code is None
        and parsed.min_claims is None
        and parsed.min_total_cost is None
        and parsed.order_by == "total_allowed_amount"
    )


def _build_claims_grouped_query(claims_state: _ClaimsSearchState, deps: Any) -> Any:
    provider_table = deps.provider_table
    provider_procedure_table = deps.provider_procedure_table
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
            func.count(func.distinct(provider_procedure_table.c.procedure_code)).label("matched_service_codes"),
        )
        .select_from(claims_state.provider_procedure_from)
        .where(claims_state.where_clause)
        .group_by(
            provider_procedure_table.c.npi,
            provider_table.c.provider_name,
            provider_table.c.provider_type,
            provider_table.c.city,
            provider_table.c.state,
            provider_table.c.zip5,
        )
    )


async def _execute_claims_page_query(
    search_input: Any,
    parsed: Any,
    claims_state: _ClaimsSearchState,
    deps: Any,
) -> tuple[int, list[dict[str, Any]]]:
    session = search_input.session
    pagination = search_input.pagination
    if _can_use_single_procedure_fast_path(search_input, parsed, claims_state):
        total = await deps.precomputed_procedure_provider_count(
            session, year=claims_state.year, procedure_code=claims_state.internal_codes[0]
        )
        page_query = single_procedure_provider_page_query(
            year=claims_state.year,
            procedure_code=claims_state.internal_codes[0],
            order=parsed.order,
            limit=pagination.limit,
            offset=pagination.offset,
            reverse_ascending_ties=total is not None,
        )
        if total is None:
            count_scalar = await session.execute(
                select(func.count()).select_from(claims_state.provider_procedure_from).where(claims_state.where_clause)
            )
            total = int(count_scalar.scalar() or 0)
    else:
        grouped = _build_claims_grouped_query(claims_state, deps)
        claims_statements = await build_provider_service_claims_statements(
            grouped,
            search_input.import_context,
            parsed.min_claims,
            parsed.min_total_cost,
            parsed.order_by,
            parsed.order,
        )
        count_scalar = await session.execute(claims_statements.count_statement)
        total = int(count_scalar.scalar() or 0)
        page_query = claims_statements.page_statement.limit(pagination.limit).offset(pagination.offset)
    fetched_providers = await session.execute(page_query)
    provider_entries = [
        normalize_provider_service_aggregate(row_to_dict(provider_entry), include_legacy=parsed.include_legacy_fields)
        for provider_entry in fetched_providers
    ]
    return total, provider_entries


async def _enrich_claims_provider_entries(
    search_input: Any,
    parsed: Any,
    claims_state: _ClaimsSearchState,
    provider_entries: list[dict[str, Any]],
    deps: Any,
) -> None:
    if claims_state.canonical_network_clause is None and parsed.zip5 and provider_entries:
        for provider_entry_by_field in provider_entries:
            entry_zip = normalize_zip5(provider_entry_by_field.get("zip5"))
            if entry_zip is None:
                continue
            distance_by_field = claims_state.zip_distance_map.get(entry_zip)
            if distance_by_field is None:
                if entry_zip != parsed.zip5:
                    continue
                distance_by_field = {"distance_miles": 0.0, "distance_bucket": "zip_exact"}
            provider_entry_by_field["distance_miles"] = as_float(distance_by_field.get("distance_miles"))
            provider_entry_by_field["distance_bucket"] = distance_by_field.get("distance_bucket")
            provider_entry_by_field["anchor_zip5"] = parsed.zip5
    if parsed.code and claims_state.internal_codes and provider_entries:
        await deps.enrich_provider_service_cost_indices(
            search_input.session,
            provider_entries,
            year=claims_state.year,
            internal_codes=claims_state.internal_codes,
            fallback_state=(parsed.state or None) if claims_state.canonical_network_clause is None else None,
            fallback_city=(parsed.city or None) if claims_state.canonical_network_clause is None else None,
            fallback_zip5=(parsed.zip5 or None) if claims_state.canonical_network_clause is None else None,
        )
    if claims_state.canonical_network_clause is not None:
        await deps.canonical_procedure_locations(
            search_input.session, provider_entries, claims_state.canonical_location_filter
        )


def _build_claims_query_summary(parsed: Any, claims_state: _ClaimsSearchState) -> dict[str, Any]:
    query_by_field: dict[str, Any] = {
        "q": parsed.query_text or None,
        "code": parsed.code or None,
        "year": claims_state.year,
        "year_used": claims_state.year,
        "year_source": claims_state.year_source,
        "state": parsed.state or None,
        "city": parsed.city or None,
        "zip5": parsed.zip5 or None,
        "zip_radius_miles": parsed.zip_radius_miles if parsed.zip5 else None,
        "zip_candidate_count": (
            len(claims_state.zip_filter_values) if claims_state.zip_filter_values else (1 if parsed.zip5 else None)
        ),
        "specialty": parsed.specialty or None,
        "provider_sex_code": parsed.provider_sex_code,
        "provider_type_resolution": claims_state.provider_type_resolution,
        "procedure_term_resolution": claims_state.procedure_resolution_by_field,
        "min_claims": parsed.min_claims,
        "min_total_cost": parsed.min_total_cost,
        "include_legacy_fields": parsed.include_legacy_fields,
        "include_sources": parsed.include_sources,
        "include_evidence": parsed.include_evidence,
        "include_debug": parsed.include_debug,
        "order_by": parsed.order_by,
        "order": parsed.order,
    }
    if claims_state.code_context is not None:
        query_by_field.update(
            {
                "input_code": claims_state.code_context["input_code"],
                "resolved_codes": claims_state.code_context["resolved_codes"],
                "matched_via": claims_state.code_context["matched_via"],
            }
        )
    return query_by_field


def _build_claims_response(
    search_input: Any,
    parsed: Any,
    claims_state: _ClaimsSearchState,
    total: int,
    provider_entries: list[dict[str, Any]],
) -> Any:
    response_by_field: dict[str, Any] = {
        "items": provider_entries,
        "pagination": {
            "total": total,
            "limit": search_input.pagination.limit,
            "offset": search_input.pagination.offset,
            "page": search_input.pagination.page,
        },
        "query": _build_claims_query_summary(parsed, claims_state),
    }
    _provider_service_evidence(
        response_by_field,
        claims_state.code_context,
        canonical=claims_state.canonical_network_clause is not None,
    )
    reply = response.json(response_by_field)
    if claims_state.canonical_network_clause is not None:
        from api.network_provider_read import MAX_RESPONSE_BYTES

        if len(reply.body or b"") > MAX_RESPONSE_BYTES:
            raise sanic.exceptions.ServiceUnavailable("Complete selected-office evidence is unavailable.")
    return reply


async def serve_claims_procedure_search(
    search_input: Any,
    parsed: Any,
    deps: Any,
) -> Any:
    """Execute the claims-lane procedure provider search and build its JSON response."""
    if parsed.order_by == "cost_index":
        if not parsed.code:
            raise InvalidUsage("Parameter 'order_by=cost_index' requires 'code'")
        if not (parsed.zip5 or (parsed.state and parsed.city)):
            raise InvalidUsage("Parameter 'order_by=cost_index' requires either 'zip5' or both 'state' and 'city'")
    claims_state = await _build_claims_search_state(search_input, parsed, deps)
    total, provider_entries = await _execute_claims_page_query(search_input, parsed, claims_state, deps)
    await _enrich_claims_provider_entries(search_input, parsed, claims_state, provider_entries, deps)
    return _build_claims_response(search_input, parsed, claims_state, total, provider_entries)

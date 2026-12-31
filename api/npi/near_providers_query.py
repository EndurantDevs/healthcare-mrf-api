# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Query parsing and context preparation for nearby geographic provider search (/npi/near/)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

import sanic.exceptions
from sanic import response

import api.plan_scope_selection as plan_scope_selection
from api import network_provider_only_npi as po_npi
from api import provider_geo_claims_sql as claims_geo
from api import provider_geo_office as geo_office
from api.address_score_filter import parse_min_address_score_with_flag
from api.address_source_filter import parse_min_address_sources
from api.custom_import_provider_sql import ProviderImportQuery
from api.match_candidate_parameters import _normalize_match_candidate_entity_type, _normalize_match_candidate_float
from api.network_address_scope import (
    has_scoped_geo_search_address_scores,
    has_scoped_geo_search_telehealth_only,
    scoped_address_parameters,
)
from api.npi import npi_endpoint
from api.npi_address_score_helpers import (
    _append_nearby_score_and_ownership_filters,
    _NearbyScoreFilterContext,
)
from api.provider_demographic_filters import normalize_provider_sex_code
from api.provider_geo_cursor import decode_nearby_cursor as _decode_nearby_cursor
from api.provider_geo_search import (
    prepare_nearby_projection_filters,
    resolve_nearby_taxonomy_arrays,
    usable_provider_geo_search_for_modality,
)
from api.provider_geo_sql import canonical_zip_anchor_statement, nearby_extra_clauses
from api.provider_geo_sql import normalize_state_filter as _normalize_state_filter
from api.provider_list_sql import _address_zip5_filter, _extract_name_filters, _is_unified_address_table
from api.provider_name_search_sql import nearby_name_filter_clause as _nearby_name_filter_clause
from api.provider_name_search_sql import parse_provider_query as _parse_provider_query
from api.telehealth_filter import reject_include_telehealth_param


@dataclass(frozen=True, slots=True)
class _NearQueryInputs:
    args: Any
    minimum_sources: int
    min_score: int
    is_score_explicit: bool
    view_mode: str
    in_long: float | None
    in_lat: float | None
    state_filter: str | None
    codes: list[str] | str | None
    plan_network_ids: list[int] | str | None
    classification: Any
    specialization: Any
    section: Any
    display_name: Any
    plan_release_id_raw: Any
    is_primary_only: bool
    entity_type_code: int | None
    provider_sex_code: str | None
    parsed_near_q: Any
    near_exact_npi: int | None
    ilike_clause: str
    name_parameters: dict[str, Any]
    name_has_trigram: bool
    exclude_npi: int
    limit: int
    include_total: bool
    is_count_only: bool
    is_pagination_requested: bool
    cursor_raw: str
    cursor_scope: Any
    initial_cursor: Any
    zip_codes: list[str]
    has_coordinates: bool
    radius: float
    requested_procedure_codes: list[str]
    requested_medication_codes: list[str]
    procedure_code_system: str | None
    medication_code_system: str | None
    requested_year: int | None


@dataclass(frozen=True, slots=True)
class _NearSourceState:
    in_lat: float | None
    in_long: float | None
    active_network_scope: Any
    po_scope: Any
    is_pure_po_geo: bool
    is_combined_po_geo: bool
    address_table_sql: str
    is_unified_geo: bool
    extra_filters: list[str]
    plan_filter_position: int
    taxonomy_clauses: list[str]
    taxonomy_conditions: str
    plan_member_sql: str | None
    plan_scope_parameters: Mapping[str, Any]
    dynamic_code_parameters_by_name: Mapping[str, Any]
    claims_scope: Any
    provider_search: Any
    unified_cols: Any


@dataclass(frozen=True, slots=True)
class _NearQueryContext:
    nearby_query: Any
    query_parameters_by_name: dict[str, Any]
    extra_filters: list[str]
    legacy_page_clauses: Any
    plan_member_sql: str | None
    plan_scope_parameters: Mapping[str, Any]
    dynamic_code_parameters_by_name: Mapping[str, Any]
    po_scope: Any
    is_pure_po_geo: bool
    provider_search: Any
    address_table_sql: str
    taxonomy_clauses: list[str]
    taxonomy_conditions: str
    extra_clause: str
    geo_precision_clause: str
    cursor_scope: Any
    initial_cursor: Any
    in_lat: float | None
    in_long: float | None


def _validate_near_import_args(
    request: Any,
    native_args: Any,
    import_context: Any,
    prepare_cursor: Any,
    native_scope_preparer: Any,
) -> Any:
    ep = npi_endpoint()
    if (native_args is None) != (import_context is None) and (
        native_args is None or ep.current_network_address_scope() is None
    ):
        raise sanic.exceptions.InvalidUsage("custom-import geo arguments are invalid")
    if import_context is not None and type(import_context) is not ProviderImportQuery:
        raise sanic.exceptions.InvalidUsage("custom-import geo context is invalid")
    if (prepare_cursor is None) != (import_context is None):
        raise sanic.exceptions.InvalidUsage("custom-import geo cursor is invalid")
    if native_scope_preparer is not None and import_context is None:
        raise sanic.exceptions.InvalidUsage("custom-import geo scope is invalid")
    request_session = ep._request_session(request)
    if import_context is not None and request_session is None:
        raise RuntimeError("custom-import geo query requires a request session")
    return request_session


def _parse_near_code_filters(args: Any) -> tuple[list[str], list[str], str | None, str | None, int | None]:
    ep = npi_endpoint()
    requested_procedure_codes = ep._parse_code_tokens(args.get("procedure_codes"), "procedure_codes")
    requested_medication_codes = ep._parse_code_tokens(args.get("medication_codes"), "medication_codes")
    requested_year = ep._parse_optional_year(args.get("year"), "year")
    procedure_code_system_raw = args.get("procedure_code_system")
    medication_code_system_raw = args.get("medication_code_system")
    procedure_code_system = None
    medication_code_system = None
    if requested_procedure_codes:
        procedure_code_system = ep._normalize_code_system(
            procedure_code_system_raw or ep.INTERNAL_PROCEDURE_CODE_SYSTEM,
            "procedure_code_system",
            ep.PROCEDURE_ALLOWED_CODE_SYSTEMS,
        )
    elif procedure_code_system_raw:
        ep._normalize_code_system(procedure_code_system_raw, "procedure_code_system", ep.PROCEDURE_ALLOWED_CODE_SYSTEMS)
    if requested_medication_codes:
        medication_code_system = ep._normalize_code_system(
            medication_code_system_raw or ep.INTERNAL_MEDICATION_CODE_SYSTEM,
            "medication_code_system",
            ep.MEDICATION_ALLOWED_CODE_SYSTEMS,
        )
    elif medication_code_system_raw:
        ep._normalize_code_system(
            medication_code_system_raw, "medication_code_system", ep.MEDICATION_ALLOWED_CODE_SYSTEMS
        )
    return (
        requested_procedure_codes,
        requested_medication_codes,
        procedure_code_system,
        medication_code_system,
        requested_year,
    )


def _parse_near_coordinates(args: Any) -> tuple[float | None, float | None]:
    in_long: float | None = None
    in_lat: float | None = None
    try:
        if args.get("long"):
            in_long = float(args.get("long"))
        if args.get("lat"):
            in_lat = float(args.get("lat"))
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.InvalidUsage("lat and long must be numbers") from exc
    return in_long, in_lat


def _parse_near_zip_and_radius(args: Any, *, has_coordinates: bool) -> tuple[list[str], float]:
    ep = npi_endpoint()
    zip_codes = [
        ep._normalize_zip_code(zip_c.strip().rjust(5, "0"), "zip_codes")
        for zip_c in args.get("zip_codes", "").split(",")
        if zip_c
    ]
    radius = _normalize_match_candidate_float(
        args.get("radius"),
        param_name="radius",
        minimum=0.0,
        maximum=ep._MATCH_CANDIDATES_MAX_RADIUS_MILES,
    )
    if radius is None:
        radius = 25.0 if zip_codes and not has_coordinates else 10.0
    return zip_codes, radius


def _parse_near_name_and_pagination(
    request: Any,
    args: Any,
    *,
    min_score: int,
    import_context: Any,
) -> dict[str, Any]:
    ep = npi_endpoint()
    if _extract_name_filters(request, args=args):
        raise sanic.exceptions.InvalidUsage("name_like is no longer supported on /npi/near/; use q")
    name_query = str(args.get("q") or "").strip()
    parsed_near_q = _parse_provider_query(name_query) if name_query else None
    near_exact_npi = parsed_near_q.exact_npi if parsed_near_q is not None else None
    if name_query and near_exact_npi is None:
        ilike_clause, name_parameters, name_has_trigram = _nearby_name_filter_clause("d", name_query, "q")
    elif near_exact_npi is not None:
        ilike_clause, name_parameters, name_has_trigram = "", {"q_npi": near_exact_npi}, True
    else:
        ilike_clause, name_parameters, name_has_trigram = "", {}, True
    try:
        exclude_npi = int(args.get("exclude_npi", 0))
        limit = int(args.get("limit", 5))
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.InvalidUsage("exclude_npi and limit must be integers") from exc
    if limit < 1:
        raise sanic.exceptions.InvalidUsage("limit must be at least 1")
    if import_context is not None and limit > 50:
        raise sanic.exceptions.InvalidUsage("custom-import geo limit must not exceed 50")
    include_total = ep._is_truthy_arg(args.get("include_total"), default=False)
    is_paginate_requested = ep._is_truthy_arg(args.get("paginate"), default=False)
    is_count_only = ep._is_truthy_arg(args.get("count_only"), default=False)
    cursor_raw = str(args.get("cursor") or "").strip()
    if import_context is not None:
        is_pagination_requested, cursor_scope, initial_cursor = True, None, None
    else:
        is_pagination_requested = include_total or is_paginate_requested or bool(cursor_raw)
        cursor_scope, initial_cursor = (
            (None, None)
            if geo_office.should_defer_office_cursor(min_score)
            else po_npi.initial_nearby_po_cursor(args, cursor_raw, ep._nearby_cursor_scope, _decode_nearby_cursor)
        )
    return {
        "parsed_near_q": parsed_near_q,
        "near_exact_npi": near_exact_npi,
        "ilike_clause": ilike_clause,
        "name_parameters": name_parameters,
        "name_has_trigram": name_has_trigram,
        "exclude_npi": exclude_npi,
        "limit": limit,
        "include_total": include_total,
        "is_count_only": is_count_only,
        "is_pagination_requested": is_pagination_requested,
        "cursor_raw": cursor_raw,
        "cursor_scope": cursor_scope,
        "initial_cursor": initial_cursor,
    }


def _parse_near_filter_flags(args: Any) -> dict[str, Any]:
    ep = npi_endpoint()
    state_filter = _normalize_state_filter(args.get("state"))
    codes: list[str] | str | None = args.get("codes")
    if codes:
        codes = [code_token.strip() for code_token in str(codes).split(",")]
    plan_network_ids: list[int] | str | None = args.get("plan_network")
    if plan_network_ids:
        try:
            plan_network_ids = [int(net_id) for net_id in str(plan_network_ids).split(",")]
        except AttributeError, TypeError, ValueError:
            raise sanic.exceptions.InvalidUsage("plan_network must contain integers") from None
    return {
        "state_filter": state_filter,
        "codes": codes,
        "plan_network_ids": plan_network_ids,
        "classification": args.get("classification"),
        "specialization": args.get("specialization"),
        "section": args.get("section"),
        "display_name": args.get("display_name"),
        "plan_release_id_raw": plan_scope_selection.canonical_plan_scope_arg(args),
        "is_primary_only": ep._is_boolean_query_arg(args.get("primary_only"), "primary_only", default=True),
    }


def _parse_near_demographic_filters(args: Any) -> tuple[int | None, str | None]:
    entity_type_code = _normalize_match_candidate_entity_type(args.get("entity_type_code"), None)
    provider_sex_code = normalize_provider_sex_code(args.get("provider_sex_code"))
    if entity_type_code == 2 and provider_sex_code is not None:
        raise sanic.exceptions.InvalidUsage("provider_sex_code cannot be combined with entity_type_code=2")
    return entity_type_code, provider_sex_code


def _parse_near_request_args(request: Any, args: Any, *, import_context: Any) -> _NearQueryInputs:
    ep = npi_endpoint()
    reject_include_telehealth_param(args, request=request if args is getattr(request, "args", None) else None)
    minimum_sources = parse_min_address_sources(args)
    min_score, is_score_explicit = parse_min_address_score_with_flag(args)
    view_mode = str(args.get("view") or "").strip().lower()
    if view_mode not in {"", "card"}:
        raise sanic.exceptions.InvalidUsage("view must be: card")
    in_long, in_lat = _parse_near_coordinates(args)
    filter_flags = _parse_near_filter_flags(args)
    proc_codes, med_codes, proc_system, med_system, req_year = _parse_near_code_filters(args)
    page_params = _parse_near_name_and_pagination(request, args, min_score=min_score, import_context=import_context)
    has_coordinates = in_long is not None and in_lat is not None
    zip_codes, radius = _parse_near_zip_and_radius(args, has_coordinates=has_coordinates)
    entity_type_code, provider_sex_code = _parse_near_demographic_filters(args)
    ep._validate_section_filters(filter_flags["section"], filter_flags["classification"], filter_flags["codes"])
    return _NearQueryInputs(
        args=args,
        minimum_sources=minimum_sources,
        min_score=min_score,
        is_score_explicit=is_score_explicit,
        view_mode=view_mode,
        in_long=in_long,
        in_lat=in_lat,
        zip_codes=zip_codes,
        has_coordinates=has_coordinates,
        radius=radius,
        entity_type_code=entity_type_code,
        provider_sex_code=provider_sex_code,
        requested_procedure_codes=proc_codes,
        requested_medication_codes=med_codes,
        procedure_code_system=proc_system,
        medication_code_system=med_system,
        requested_year=req_year,
        **filter_flags,
        **page_params,
    )


async def _resolve_near_filter_codes(
    inputs: _NearQueryInputs,
    request_session: Any,
) -> tuple[int | None, list[int], list[int], bool]:
    ep = npi_endpoint()
    if inputs.requested_procedure_codes or inputs.requested_medication_codes or inputs.requested_year is not None:
        filter_year, _filter_year_source = await ep._resolve_filter_year(
            inputs.requested_year,
            include_procedures=bool(inputs.requested_procedure_codes),
            include_medications=bool(inputs.requested_medication_codes),
            session=request_session,
        )
    else:
        filter_year = None
    procedure_internal_codes: list[int] = []
    medication_internal_codes: list[int] = []
    if inputs.requested_procedure_codes:
        procedure_internal_codes, _ = await ep._resolve_internal_filter_codes(
            inputs.requested_procedure_codes,
            inputs.procedure_code_system or ep.INTERNAL_PROCEDURE_CODE_SYSTEM,
            ep.INTERNAL_PROCEDURE_CODE_SYSTEM,
            "procedure_codes",
            session=request_session,
        )
    if inputs.requested_medication_codes:
        medication_internal_codes, _ = await ep._resolve_internal_filter_codes(
            inputs.requested_medication_codes,
            inputs.medication_code_system or ep.INTERNAL_MEDICATION_CODE_SYSTEM,
            ep.INTERNAL_MEDICATION_CODE_SYSTEM,
            "medication_codes",
            session=request_session,
        )
    is_unresolved = bool(
        (inputs.requested_procedure_codes and not procedure_internal_codes)
        or (inputs.requested_medication_codes and not medication_internal_codes)
    )
    return filter_year, procedure_internal_codes, medication_internal_codes, is_unresolved


def _empty_near_response(inputs: _NearQueryInputs) -> Any:
    if inputs.cursor_raw and inputs.cursor_scope is None:
        raise sanic.exceptions.InvalidUsage("cursor is invalid or does not match the current geo filters")
    if inputs.is_count_only:
        return response.json({"rows": 0}, default=str)
    if inputs.is_pagination_requested:
        return response.json(
            {
                "items": [],
                "total_count": 0 if inputs.include_total else None,
                "next_cursor": None,
                "has_more": False,
                "result_identity": ["npi", "address_key"],
            },
            default=str,
        )
    return response.json([], default=str)


async def _resolve_near_zip_anchor(
    inputs: _NearQueryInputs,
    import_context: Any,
    request_session: Any,
) -> tuple[float | None, float | None]:
    in_lat, in_long = inputs.in_lat, inputs.in_long
    if not inputs.has_coordinates and inputs.zip_codes and inputs.zip_codes[0]:
        ep = npi_endpoint()
        async with ep._provider_list_connection(ep.db, import_context, request_session) as conn_zip:
            zip_rows = await conn_zip.all(canonical_zip_anchor_statement(), zip_code=inputs.zip_codes[0])
        for coordinate_record in zip_rows:
            try:
                in_long = float(coordinate_record["intptlon"])
                in_lat = float(coordinate_record["intptlat"])
            except Exception:
                in_lat = float(coordinate_record[0])
                in_long = float(coordinate_record[1])
    return in_lat, in_long


def _build_near_base_filters(
    inputs: _NearQueryInputs,
    *,
    is_unresolved_code_filter: bool,
    claims_code_clauses: Sequence[str],
    address_table_sql: str,
    in_lat: float | None,
) -> tuple[list[str], int, list[str], str]:
    extra_filters = [
        clause
        for is_active, clause in (
            (inputs.state_filter is not None, "a.state_name = :state"),
            (is_unresolved_code_filter, "1=0"),
            (bool(inputs.exclude_npi), "a.npi <> :exclude_npi"),
            (inputs.near_exact_npi is not None, "a.npi = :q_npi"),
            (bool(inputs.plan_network_ids), "a.plans_network_array && (:plan_network_array)"),
            (inputs.entity_type_code is not None, "d.entity_type_code = :entity_type_code"),
        )
        if is_active
    ]
    plan_filter_position = len(extra_filters)
    if inputs.provider_sex_code is not None:
        extra_filters.append(
            "EXISTS (SELECT 1 FROM mrf.npi AS sex_provider "
            "WHERE sex_provider.npi = a.npi AND sex_provider.provider_sex_code = :provider_sex_code)"
        )
    extra_filters.extend(claims_code_clauses)
    if inputs.zip_codes and (
        inputs.args.get("lat") or inputs.args.get("long") or len(inputs.zip_codes) > 1 or in_lat is None
    ):
        extra_filters.append(_address_zip5_filter("a", address_table_sql, any_array=True))
    taxonomy_clauses = [
        clause
        for is_active, clause in (
            (bool(inputs.classification), "classification = :classification"),
            (bool(inputs.specialization), "specialization = :specialization"),
            (bool(inputs.section), "section = :section"),
            (bool(inputs.display_name), "display_name = :display_name"),
            (bool(inputs.codes), "code = ANY(:codes)"),
        )
        if is_active
    ]
    return (
        extra_filters,
        plan_filter_position,
        taxonomy_clauses,
        " AND ".join(taxonomy_clauses) if taxonomy_clauses else "1=1",
    )


def _build_near_query_parameters(
    inputs: _NearQueryInputs,
    *,
    in_lat: float | None,
    in_long: float | None,
    plan_scope_parameters: Mapping[str, Any],
    dynamic_code_parameters_by_name: Mapping[str, Any],
) -> dict[str, Any]:
    query_parameters_by_name: dict[str, Any] = {
        **({"min_address_sources": inputs.minimum_sources} if inputs.minimum_sources else {}),
        "in_long": in_long,
        "in_lat": in_lat,
        "classification": inputs.classification,
        "specialization": inputs.specialization,
        "radius": inputs.radius,
        "exclude_npi": inputs.exclude_npi,
        "section": inputs.section,
        "display_name": inputs.display_name,
        "q": inputs.name_parameters.get("q"),
        "codes": inputs.codes,
        "zip_codes": inputs.zip_codes,
        "plan_network_array": inputs.plan_network_ids,
        "provider_sex_code": inputs.provider_sex_code,
        "entity_type_code": inputs.entity_type_code,
        **inputs.name_parameters,
        **plan_scope_parameters,
        **dynamic_code_parameters_by_name,
    }
    if inputs.state_filter is not None:
        query_parameters_by_name["state"] = inputs.state_filter
    return scoped_address_parameters(query_parameters_by_name)


@dataclass(frozen=True, slots=True)
class _NearServingSources:
    in_lat: float | None
    in_long: float | None
    active_network_scope: Any
    po_scope: Any
    is_pure_po_geo: bool
    is_combined_po_geo: bool
    address_table_sql: str
    plan_member_sql: str | None
    plan_scope_parameters: Mapping[str, Any]
    provider_search: Any


async def _resolve_near_serving_sources(
    inputs: _NearQueryInputs,
    *,
    request_session: Any,
    import_context: Any,
) -> _NearServingSources:
    ep = npi_endpoint()
    in_lat, in_long = await _resolve_near_zip_anchor(inputs, import_context, request_session)
    active_scope = ep.current_network_address_scope()
    po_scope, is_pure_po, is_combined_po, address_table_sql = await po_npi.resolve_nearby_po_sources(
        active_scope,
        in_lat=in_lat,
        in_long=in_long,
        schema_name=ep._runtime_db_schema(),
        default_address_sql=lambda: ep._address_serving_table_sql(
            ep._public_address_serving_column_keys(), session=request_session
        ),
    )
    plan_member_sql, plan_scope_params = await ep._plan_release_npi_scope(request_session, inputs.plan_release_id_raw)
    plan_member_sql = po_npi.resolve_po_plan_member(active_scope, plan_member_sql)
    provider_search = await ep.request_geo_search(
        ep._provider_list_connection(ep.db, import_context, request_session),
        address_table_sql,
        schema=ep._runtime_db_schema(),
        include_service_locations=ep._should_include_geo_service_locations(),
    )
    return _NearServingSources(
        in_lat=in_lat,
        in_long=in_long,
        active_network_scope=active_scope,
        po_scope=po_scope,
        is_pure_po_geo=is_pure_po,
        is_combined_po_geo=is_combined_po,
        address_table_sql=address_table_sql,
        plan_member_sql=plan_member_sql,
        plan_scope_parameters=plan_scope_params,
        provider_search=provider_search,
    )


def _build_near_source_state(
    serving: _NearServingSources,
    filter_bundle: tuple[bool, list[str], int, list[str], str, Mapping[str, Any], Any, Any, Any],
) -> _NearSourceState:
    (
        is_unified_geo,
        extra_filters,
        plan_pos,
        tax_clauses,
        tax_conditions,
        code_params,
        claims_scope,
        provider_search,
        unified_cols,
    ) = filter_bundle
    return _NearSourceState(
        in_lat=serving.in_lat,
        in_long=serving.in_long,
        active_network_scope=serving.active_network_scope,
        po_scope=serving.po_scope,
        is_pure_po_geo=serving.is_pure_po_geo,
        is_combined_po_geo=serving.is_combined_po_geo,
        address_table_sql=serving.address_table_sql,
        is_unified_geo=is_unified_geo,
        extra_filters=extra_filters,
        plan_filter_position=plan_pos,
        taxonomy_clauses=tax_clauses,
        taxonomy_conditions=tax_conditions,
        plan_member_sql=serving.plan_member_sql,
        plan_scope_parameters=serving.plan_scope_parameters,
        dynamic_code_parameters_by_name=code_params,
        claims_scope=claims_scope,
        provider_search=provider_search,
        unified_cols=unified_cols,
    )


async def _resolve_near_source_state(
    inputs: _NearQueryInputs,
    *,
    request_session: Any,
    import_context: Any,
    code_resolution: tuple[int | None, list[int], list[int], bool],
) -> _NearSourceState:
    ep = npi_endpoint()
    filter_year, proc_codes, med_codes, is_unresolved = code_resolution
    capability_by_name = await claims_geo.resolve_claims_capabilities(
        request_session,
        has_codes=bool(inputs.requested_procedure_codes or inputs.requested_medication_codes),
        resolve_fn=ep._resolve_npi_filter_capabilities,
    )
    serving = await _resolve_near_serving_sources(
        inputs, request_session=request_session, import_context=import_context
    )
    is_unified_geo = _is_unified_address_table(serving.address_table_sql)
    claims_clauses, code_params, claims_scope = claims_geo.resolve_nearby_claims_filters(
        procedure_codes=proc_codes,
        medication_codes=med_codes,
        filter_year=filter_year,
        capabilities_by_name=capability_by_name,
        is_verified_reader=getattr(request_session, "info", {}).get("api_reader_verified") is True,
        address_table_sql=serving.address_table_sql,
        is_unified_geo=is_unified_geo,
    )
    extra_filters, plan_pos, tax_clauses, tax_conditions = _build_near_base_filters(
        inputs,
        is_unresolved_code_filter=is_unresolved,
        claims_code_clauses=claims_clauses,
        address_table_sql=serving.address_table_sql,
        in_lat=serving.in_lat,
    )
    unified_cols = await ep._warm_unified_table_columns(is_unified_geo, request_session)
    provider_search = (
        None
        if ep._should_bypass_provider_geo_search(
            serving.provider_search, is_unified_geo, unified_cols, inputs.min_score
        )
        else serving.provider_search
    )
    return _build_near_source_state(
        serving,
        (
            is_unified_geo,
            extra_filters,
            plan_pos,
            tax_clauses,
            tax_conditions,
            code_params,
            claims_scope,
            provider_search,
            unified_cols,
        ),
    )


def _has_near_telehealth_column(
    state: _NearSourceState,
    office_provider_search: Any,
    *,
    has_net_proj: bool,
    has_prov_proj: bool,
) -> bool:
    if has_net_proj:
        return has_scoped_geo_search_telehealth_only()
    if has_prov_proj:
        return bool(
            office_provider_search is not None and getattr(office_provider_search, "has_telehealth_only", False)
        )
    if state.active_network_scope is not None:
        manifest = getattr(state.active_network_scope, "manifest", None)
        if getattr(manifest, "compact_layout", None) is not None:
            return True
        address_cols = getattr(manifest, "address_columns", None)
        if address_cols is not None:
            return "is_telehealth_only" in address_cols
    return bool(state.is_unified_geo and ("is_telehealth_only" in state.unified_cols))


def _build_near_score_filter_context(
    inputs: _NearQueryInputs,
    state: _NearSourceState,
    office_provider_search: Any,
    *,
    has_net_proj: bool,
    has_prov_proj: bool,
) -> _NearbyScoreFilterContext:
    return _NearbyScoreFilterContext(
        min_score=inputs.min_score,
        is_score_explicit=inputs.is_score_explicit,
        address_table_sql=state.address_table_sql,
        is_unified_geo=state.is_unified_geo,
        has_network_projection=has_net_proj,
        has_scoped_scores=has_scoped_geo_search_address_scores() if has_net_proj else False,
        active_network_scope=state.active_network_scope if has_net_proj else None,
        has_provider_projection=has_prov_proj,
        has_provider_scores=bool(office_provider_search is not None and office_provider_search.has_address_score),
        has_facility_ownership=bool(
            office_provider_search is not None and office_provider_search.has_facility_ownership
        ),
        has_telehealth_only=_has_near_telehealth_column(
            state, office_provider_search, has_net_proj=has_net_proj, has_prov_proj=has_prov_proj
        ),
    )


async def _apply_near_projection_and_score_filters(
    inputs: _NearQueryInputs,
    state: _NearSourceState,
) -> tuple[str | None, Any, str, Any, Any, int]:
    """Attach nearby projection, source-count, score, and facility-ownership filters."""
    ep = npi_endpoint()
    po_geo_filter = (
        inputs.min_score,
        inputs.is_score_explicit,
        state.in_lat,
        state.in_long,
        inputs.radius,
        inputs.state_filter,
    )
    plan_member_sql, office_provider_search = po_npi.prepare_nearby_po_filters(
        state.po_scope, state.extra_filters, state.plan_member_sql, state.provider_search, score_filter=po_geo_filter
    )
    office_provider_search = usable_provider_geo_search_for_modality(
        office_provider_search, state.unified_cols if state.is_unified_geo else None
    )
    pre_extra = nearby_extra_clauses(state.extra_filters, plan_member_sql, state.plan_filter_position)[0]
    has_net_proj, has_prov_proj, source_shift = prepare_nearby_projection_filters(
        state.extra_filters,
        state.address_table_sql,
        office_provider_search,
        {
            "minimum": inputs.minimum_sources,
            "min_score": inputs.min_score,
            "pre_extra_clause": pre_extra,
            "ilike_clause": inputs.ilike_clause,
            "is_unified_geo": state.is_unified_geo,
            "claims_scope": state.claims_scope,
        },
        {
            "scoped_relation": ep.scoped_geo_search_relation_sql,
            "has_network_source_count": ep.has_scoped_geo_search_source_count,
        },
    )
    plan_pos = state.plan_filter_position + source_shift
    score_ctx = _build_near_score_filter_context(
        inputs, state, office_provider_search, has_net_proj=has_net_proj, has_prov_proj=has_prov_proj
    )
    await _append_nearby_score_and_ownership_filters(state.extra_filters, score_ctx, state.unified_cols)
    extra_clause, legacy_page_clauses = nearby_extra_clauses(state.extra_filters, plan_member_sql, plan_pos)
    return plan_member_sql, office_provider_search, extra_clause, legacy_page_clauses, po_geo_filter, plan_pos


def _build_near_combined_po_context(
    inputs: _NearQueryInputs,
    state: _NearSourceState,
    po_base_extra_filters: Any,
    po_geo_filter: Any,
    *,
    has_resolved_taxonomy: bool,
) -> Any:
    if po_base_extra_filters is None:
        return None
    return po_npi.CombinedPoGeoContext(
        state.po_scope,
        po_base_extra_filters,
        state.plan_filter_position,
        state.provider_search,
        inputs.minimum_sources,
        po_geo_filter,
        inputs.ilike_clause,
        state.taxonomy_conditions,
        (bool(state.taxonomy_clauses), inputs.is_primary_only, has_resolved_taxonomy, inputs.name_has_trigram),
        state.unified_cols,
        state.claims_scope,
    )


async def _build_near_combined_po_query(
    inputs: _NearQueryInputs,
    state: _NearSourceState,
    filter_parts: tuple[str | None, Any, str, str, Any, Any, bool],
) -> Any:
    ep = npi_endpoint()
    (
        plan_member_sql,
        office_provider_search,
        extra_clause,
        geo_precision_clause,
        po_base_extra_filters,
        po_geo_filter,
        has_resolved_taxonomy,
    ) = filter_parts
    base_query = replace(
        claims_geo.attach_claims_scope_to_nearby(
            ep._nearby_sql_query(
                state.taxonomy_conditions,
                extra_clause,
                inputs.ilike_clause,
                use_taxonomy_filter=bool(state.taxonomy_clauses),
                primary_only=inputs.is_primary_only,
                address_table_sql=state.address_table_sql,
                geo_precision_clause=geo_precision_clause,
                provider_search=office_provider_search,
            ),
            office_provider_search,
            state.claims_scope,
        ),
        plan_member_sql=plan_member_sql,
        use_resolved_taxonomy_arrays=has_resolved_taxonomy,
        name_has_trigram=inputs.name_has_trigram,
        include_total=inputs.include_total and inputs.is_pagination_requested,
    )
    combined_ctx = _build_near_combined_po_context(
        inputs, state, po_base_extra_filters, po_geo_filter, has_resolved_taxonomy=has_resolved_taxonomy
    )
    return geo_office.apply_geo_office_identity(
        await po_npi.apply_nearby_po_queries(
            base_query,
            combined_ctx,
            is_combined_po_geo=state.is_combined_po_geo,
            score_ctx_cls=_NearbyScoreFilterContext,
            append_scores=_append_nearby_score_and_ownership_filters,
            build_nearby_query=ep._nearby_sql_query,
            exact_geo_precision=ep._exact_geo_precision_clause,
        ),
        min_score=inputs.min_score,
    )


def _finalize_near_cursor(
    inputs: _NearQueryInputs,
    state: _NearSourceState,
    nearby_query: Any,
    *,
    import_context: Any,
) -> tuple[Any, Any]:
    ep = npi_endpoint()
    cursor_scope, initial_cursor = inputs.cursor_scope, inputs.initial_cursor
    if import_context is None and (
        state.po_scope is not None or geo_office.should_defer_office_cursor(inputs.min_score)
    ):
        cursor_scope, initial_cursor = geo_office.resolve_deferred_nearby_cursor(
            inputs.args,
            inputs.cursor_raw,
            po_scope=state.po_scope,
            provider_search=state.provider_search,
            nearby_query=nearby_query,
            build_scope=ep._nearby_cursor_scope,
            decode_cursor=_decode_nearby_cursor,
        )
    return cursor_scope, initial_cursor


async def _has_resolved_near_taxonomy(
    state: _NearSourceState,
    query_params: dict[str, Any],
    request_session: Any,
) -> bool:
    if not state.taxonomy_clauses:
        return False
    resolved = await resolve_nearby_taxonomy_arrays(request_session, state.taxonomy_conditions, query_params)
    if resolved is None:
        return False
    query_params.update(_resolved_taxonomy_int_codes=resolved[0], _resolved_taxonomy_codes=resolved[1])
    return True


def _build_near_query_context(
    state: _NearSourceState,
    nearby_query: Any,
    query_params: dict[str, Any],
    filter_meta: tuple[str | None, Any, str, str, Any, Any],
) -> _NearQueryContext:
    plan_member_sql, legacy_clauses, extra_clause, geo_precision_clause, cursor_scope, initial_cursor = filter_meta
    return _NearQueryContext(
        nearby_query=nearby_query,
        query_parameters_by_name=query_params,
        extra_filters=state.extra_filters,
        legacy_page_clauses=legacy_clauses,
        plan_member_sql=plan_member_sql,
        plan_scope_parameters=state.plan_scope_parameters,
        dynamic_code_parameters_by_name=state.dynamic_code_parameters_by_name,
        po_scope=state.po_scope,
        is_pure_po_geo=state.is_pure_po_geo,
        provider_search=state.provider_search,
        address_table_sql=state.address_table_sql,
        taxonomy_clauses=state.taxonomy_clauses,
        taxonomy_conditions=state.taxonomy_conditions,
        extra_clause=extra_clause,
        geo_precision_clause=geo_precision_clause,
        cursor_scope=cursor_scope,
        initial_cursor=initial_cursor,
        in_lat=state.in_lat,
        in_long=state.in_long,
    )


async def _prepare_near_query_context(
    inputs: _NearQueryInputs,
    *,
    request_session: Any,
    import_context: Any,
    code_resolution: tuple[int | None, list[int], list[int], bool],
) -> _NearQueryContext:
    ep = npi_endpoint()
    state = await _resolve_near_source_state(
        inputs, request_session=request_session, import_context=import_context, code_resolution=code_resolution
    )
    po_base_extra_filters = po_npi.capture_geo_base_filters(state.extra_filters, state.active_network_scope)
    (
        plan_member_sql,
        office_search,
        extra_clause,
        legacy_clauses,
        po_geo_filter,
        _,
    ) = await _apply_near_projection_and_score_filters(inputs, state)
    query_params = _build_near_query_parameters(
        inputs,
        in_lat=state.in_lat,
        in_long=state.in_long,
        plan_scope_parameters=state.plan_scope_parameters,
        dynamic_code_parameters_by_name=state.dynamic_code_parameters_by_name,
    )
    has_resolved_taxonomy = await _has_resolved_near_taxonomy(state, query_params, request_session)
    geo_precision_clause = ep._exact_geo_precision_clause(state.address_table_sql)
    filter_parts = (
        plan_member_sql,
        office_search,
        extra_clause,
        geo_precision_clause,
        po_base_extra_filters,
        po_geo_filter,
        has_resolved_taxonomy,
    )
    nearby_query = await _build_near_combined_po_query(inputs, state, filter_parts)
    cursor_scope, initial_cursor = _finalize_near_cursor(inputs, state, nearby_query, import_context=import_context)
    return _build_near_query_context(
        state,
        nearby_query,
        query_params,
        (plan_member_sql, legacy_clauses, extra_clause, geo_precision_clause, cursor_scope, initial_cursor),
    )

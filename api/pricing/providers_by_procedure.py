# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Procedure provider search service extracted from ``api.endpoint.pricing``."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

from sanic.exceptions import InvalidUsage
from sqlalchemy import text

from api.billing_search_cursor import (
    BillingSearchCursorError,
    BillingSearchCursorGenerationExpired,
)
from api.billing_search_cursor_keys import BillingSearchCursorKeyringError
from api.code_systems import reported_procedure_code_system
from api.endpoint.pagination import PaginationParams
from api.plan_pricing_em_distance import (
    _request_code_index as em_distance_request_code_index,
)
from api.plan_pricing_em_distance import em_distance_retry_option
from api.plan_pricing_projection import (
    PlanPricingProjectionUnavailable,
    PlanPricingProjectionUnsupported,
    projection_result_type,
)
from api.plan_pricing_state_scan import PlanPricingStateScanBudgetExceeded
from api.plan_release_serving_resolution import _release_market_type_for_guard
from api.pricing.parsing import (
    PROCEDURE_SEARCH_ZIP_RADIUS_DEFAULT_MILES,
    annotate_ptg2_query_payload,
    annotate_ptg2_result_state,
    as_float,
    has_no_ptg2_priced_items,
    has_ptg2_location_filter,
    is_boolean_arg_enabled,
    is_broad_office_visit_cpt,
    is_plan_pricing_projection_payload,
    normalize_order,
    normalize_zip5,
    parse_float,
    parse_int,
    parse_zip_radius_miles,
    projected_score_args,
    ptg2_empty_result_state,
    raise_unresolved_specialty,
    reject_broad_group_plan_expansion,
    release_selection_args_by_name,
    request_value_or_none,
    validated_plan_release_id,
)
from api.pricing.procedure_claims import serve_claims_procedure_search
from api.pricing.responses import (
    projection_unavailable_response,
    ptg_json_response,
    state_scan_generation_expired_response,
)
from api.pricing_provider_scope import _is_bounded_provider_expansion
from api.provider_demographic_filters import normalize_provider_sex_code
from api.ptg2_candidate_audit import attach_candidate_audit_access
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_serving import (
    PTG2LocationScopeError,
    PTG2ProviderFilterScopeError,
    PTG2ProviderFilterUnsupportedError,
    normalize_ptg2_mode,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ProcedureSearchDeps:
    """Runtime dependencies injected from ``api.endpoint.pricing``."""

    provider_table: Any
    provider_procedure_table: Any
    geo_zip_table: Any
    npi_data_table: Any
    is_owned_reader: Callable[[Any], bool]
    resolve_ptg_specialty_or_raise: Callable[..., Awaitable[Any]]
    resolve_plan_release_serving: Callable[..., Awaitable[Any]]
    resolve_plan_release_guard_selection: Callable[..., Awaitable[Any]]
    search_plan_pricing_state_scan: Callable[..., Awaitable[Any]]
    is_em_distance_projection_ready: Callable[..., Awaitable[bool]]
    lookup_zip_context: Callable[..., Awaitable[dict[str, Any] | None]]
    search_current_ptg2_index: Callable[..., Awaitable[Any]]
    search_ptg_allowed_amount_evidence: Callable[..., Awaitable[Any]]
    resolve_year: Callable[..., Awaitable[tuple[int, str]]]
    zip_radius_rows: Callable[..., Awaitable[list[dict[str, Any]]]]
    distance_miles_expression: Callable[[float, float], Any]
    provider_type_filter_clause: Callable[..., Awaitable[tuple[Any, Any]]]
    query_terminology: Callable[..., Awaitable[list[dict[str, Any]]]]
    internal_procedure_codes_from_terminology: Callable[..., Awaitable[list[int]]]
    resolve_internal_codes_for_request: Callable[..., Awaitable[tuple[list[int], dict[str, Any]]]]
    precomputed_procedure_provider_count: Callable[..., Awaitable[int | None]]
    enrich_provider_service_cost_indices: Callable[..., Awaitable[None]]
    canonical_procedure_zip_anchor: Callable[..., Awaitable[Any]]
    canonical_procedure_locations: Callable[..., Awaitable[None]]


@dataclass(frozen=True)
class ProcedureSearchInput:
    """Validated request inputs for procedure provider search."""

    request: Any
    session: Any
    args: Mapping[str, Any]
    raw_query_by_name: Mapping[str, Any]
    pagination: PaginationParams
    minimum_sources: int | None
    canonical_network_clause: Any
    native_args: Any
    import_context: Any
    is_state_scan: bool


@dataclass(frozen=True)
class _ParsedProcedureQuery:
    year: int | None
    min_claims: float | None
    min_total_cost: float | None
    state: str
    city: str
    zip5: str | None
    zip_radius_miles: float
    latitude: float | None
    longitude: float | None
    coordinate_radius_miles: float
    specialty: str
    query_text: str
    code: str
    order: str
    order_by: str
    ptg_code_system: str | None
    include_legacy_fields: bool
    include_sources: bool
    include_evidence: bool
    include_debug: bool
    include_allowed_amounts: bool
    legacy_include_allowed_amounts: bool
    raw_view: Any
    view: str
    plan_id: str
    plan_external_id: str
    plan_id_type: str
    plan_market_type: str
    source_key: str
    snapshot_id: str
    plan_release_id: str
    projected_result_type: str | None
    mode: str
    npi: int | None
    provider_sex_code: str | None

    @property
    def has_plan_route(self) -> bool:
        return bool(
            self.plan_id or self.plan_external_id or self.source_key or self.snapshot_id or self.plan_release_id
        )

    @property
    def has_plan_scope(self) -> bool:
        return bool(self.plan_id or self.plan_external_id or self.snapshot_id or self.plan_release_id)


@dataclass(frozen=True)
class _OfficeVisitGuardState:
    release_selection: Any
    guard_release_selection: Any
    release_selection_args_by_name: dict[str, Any]
    broad_expansion_market_type: str


def _parse_coordinate_filters(raw_query_by_name: Mapping[str, Any]) -> tuple[float | None, float | None, float]:
    latitude = parse_float(raw_query_by_name["lat"], "lat")
    longitude = parse_float(raw_query_by_name["long"], "long")
    coordinate_radius_raw = raw_query_by_name["radius_miles"]
    coordinate_radius_param = "radius_miles"
    if coordinate_radius_raw in (None, "", "null") and raw_query_by_name["radius"] not in (None, "", "null"):
        coordinate_radius_raw = raw_query_by_name["radius"]
        coordinate_radius_param = "radius"
    coordinate_radius_miles = parse_zip_radius_miles(coordinate_radius_raw, param=coordinate_radius_param, default=10.0)
    if (latitude is None) ^ (longitude is None):
        raise InvalidUsage("Parameters 'lat' and 'long' must be provided together")
    if latitude is not None and not -90 <= latitude <= 90:
        raise InvalidUsage("Parameter 'lat' must be between -90 and 90")
    if longitude is not None and not -180 <= longitude <= 180:
        raise InvalidUsage("Parameter 'long' must be between -180 and 180")
    if latitude is None and coordinate_radius_raw not in (None, "", "null"):
        raise InvalidUsage("Parameter 'radius_miles' requires 'lat' and 'long'")
    return latitude, longitude, coordinate_radius_miles


@dataclass(frozen=True)
class _ProcedureFlags:
    include_legacy_fields: bool
    include_sources: bool
    include_evidence: bool
    include_debug: bool


@dataclass(frozen=True)
class _PlanScopeConfig:
    include_allowed_amounts: bool
    legacy_include_allowed_amounts: bool
    raw_view: Any
    view: str
    plan_id: str
    plan_external_id: str
    plan_id_type: str
    plan_market_type: str
    source_key: str
    snapshot_id: str
    plan_release_id: str
    projected_result_type: str | None


def _parse_view_and_plan_scope(
    args: Mapping[str, Any],
    raw_query_by_name: Mapping[str, Any],
    import_context: Any,
) -> _PlanScopeConfig:
    include_allowed_amounts = is_boolean_arg_enabled(
        raw_query_by_name["include_allowed_amounts"], "include_allowed_amounts", default=True
    )
    legacy_include_allowed_amounts = include_allowed_amounts
    raw_view = raw_query_by_name["view"]
    view = str(raw_view or "full").strip().lower()
    if view not in {"full", "card"}:
        raise InvalidUsage("Parameter 'view' must be one of: full, card")
    plan_id = str(raw_query_by_name["plan_id"] or "").strip()
    plan_external_id = str(raw_query_by_name["plan_external_id"] or "").strip()
    plan_id_type = str(raw_query_by_name["plan_id_type"] or "").strip().lower()
    if plan_id_type and plan_id_type not in {"ein", "hios"}:
        raise InvalidUsage("Parameter 'plan_id_type' must be one of: ein, hios")
    plan_market_type = (
        str(raw_query_by_name["plan_market_type"] or raw_query_by_name["market_type"] or "").strip().lower()
    )
    source_key = str(raw_query_by_name["source_key"] or "").strip().lower()
    snapshot_id = str(raw_query_by_name["snapshot_id"] or "").strip()
    plan_release_id = validated_plan_release_id(args)
    if import_context is not None and (plan_id or plan_external_id or source_key or snapshot_id):
        raise InvalidUsage("custom-import provider-service queries require the claims lane")
    if view == "card" and not plan_release_id:
        raise InvalidUsage("Parameter 'view=card' requires plan_release_id")
    projected_result_type = projection_result_type(args) if plan_release_id else None
    if projected_result_type is not None:
        if raw_query_by_name["include_allowed_amounts"] not in (None, "", "null") and include_allowed_amounts:
            raise InvalidUsage("Card and aggregate projections do not support include_allowed_amounts=true")
        include_allowed_amounts = False
    return _PlanScopeConfig(
        include_allowed_amounts=include_allowed_amounts,
        legacy_include_allowed_amounts=legacy_include_allowed_amounts,
        raw_view=raw_view,
        view=view,
        plan_id=plan_id,
        plan_external_id=plan_external_id,
        plan_id_type=plan_id_type,
        plan_market_type=plan_market_type,
        source_key=source_key,
        snapshot_id=snapshot_id,
        plan_release_id=plan_release_id,
        projected_result_type=projected_result_type,
    )


def _parse_procedure_flags(raw_by_name: Mapping[str, Any]) -> _ProcedureFlags:
    return _ProcedureFlags(
        include_legacy_fields=is_boolean_arg_enabled(
            raw_by_name["include_legacy_fields"], "include_legacy_fields", default=False
        ),
        include_sources=is_boolean_arg_enabled(raw_by_name["include_sources"], "include_sources", default=False),
        include_evidence=is_boolean_arg_enabled(raw_by_name["include_evidence"], "include_evidence", default=False),
        include_debug=(
            is_boolean_arg_enabled(raw_by_name["include_debug"], "include_debug", default=False)
            or is_boolean_arg_enabled(raw_by_name["include_details"], "include_details", default=False)
        ),
    )


def _validate_custom_import_ordering(import_context: Any, raw_by_name: Mapping[str, Any]) -> None:
    if (
        import_context is not None
        and import_context.prepared.normalized_order_terms
        and any(request_value_or_none(raw_by_name[name]) is not None for name in ("order", "order_by"))
    ):
        raise InvalidUsage("custom-import ordering cannot be combined with native ordering")


@dataclass(frozen=True)
class _BasicProcedureFilters:
    year: int | None
    min_claims: float | None
    min_total_cost: float | None
    state: str
    city: str
    zip5: str | None
    zip_radius_miles: float


def _parse_basic_procedure_filters(raw_by_name: Mapping[str, Any]) -> _BasicProcedureFilters:
    return _BasicProcedureFilters(
        year=parse_int(raw_by_name["year"], "year", minimum=2013),
        min_claims=parse_float(raw_by_name["min_claims"], "min_claims", minimum=0),
        min_total_cost=parse_float(raw_by_name["min_total_cost"], "min_total_cost", minimum=0),
        state=str(raw_by_name["state"] or "").strip().upper(),
        city=str(raw_by_name["city"] or "").strip().lower(),
        zip5=normalize_zip5(raw_by_name["zip5"]),
        zip_radius_miles=parse_zip_radius_miles(
            raw_by_name["zip_radius_miles"],
            param="zip_radius_miles",
            default=PROCEDURE_SEARCH_ZIP_RADIUS_DEFAULT_MILES,
        ),
    )


def _parse_procedure_query(search_input: ProcedureSearchInput) -> _ParsedProcedureQuery:
    raw_by_name = search_input.raw_query_by_name
    basic = _parse_basic_procedure_filters(raw_by_name)
    latitude, longitude, coordinate_radius_miles = _parse_coordinate_filters(raw_by_name)
    specialty = str(raw_by_name["specialty"] or "").strip().lower()
    query_text = str(raw_by_name["q"] or "").strip().lower()
    code = str(raw_by_name["code"] or "").strip()
    order = normalize_order(request_value_or_none(raw_by_name["order"]))
    order_by = str(raw_by_name["order_by"] or "total_allowed_amount")
    _validate_custom_import_ordering(search_input.import_context, raw_by_name)
    flags = _parse_procedure_flags(raw_by_name)
    scope = _parse_view_and_plan_scope(search_input.args, raw_by_name, search_input.import_context)
    npi = parse_int(raw_by_name["npi"] or None, "npi", minimum=1)
    provider_sex_code = normalize_provider_sex_code(raw_by_name["provider_sex_code"])
    if not query_text and not code:
        raise InvalidUsage("Provide at least one of 'q' or 'code'")
    return _ParsedProcedureQuery(
        year=basic.year,
        min_claims=basic.min_claims,
        min_total_cost=basic.min_total_cost,
        state=basic.state,
        city=basic.city,
        zip5=basic.zip5,
        zip_radius_miles=basic.zip_radius_miles,
        latitude=latitude,
        longitude=longitude,
        coordinate_radius_miles=coordinate_radius_miles,
        specialty=specialty,
        query_text=query_text,
        code=code,
        order=order,
        order_by=order_by,
        ptg_code_system=raw_by_name["code_system"] or (reported_procedure_code_system(code) if code else None),
        mode=str(raw_by_name["mode"] or "").strip(),
        npi=npi,
        provider_sex_code=provider_sex_code,
        include_legacy_fields=flags.include_legacy_fields,
        include_sources=flags.include_sources,
        include_evidence=flags.include_evidence,
        include_debug=flags.include_debug,
        include_allowed_amounts=scope.include_allowed_amounts,
        legacy_include_allowed_amounts=scope.legacy_include_allowed_amounts,
        raw_view=scope.raw_view,
        view=scope.view,
        plan_id=scope.plan_id,
        plan_external_id=scope.plan_external_id,
        plan_id_type=scope.plan_id_type,
        plan_market_type=scope.plan_market_type,
        source_key=scope.source_key,
        snapshot_id=scope.snapshot_id,
        plan_release_id=scope.plan_release_id,
        projected_result_type=scope.projected_result_type,
    )


async def _configure_owned_reader_session(
    search_input: ProcedureSearchInput,
    parsed: _ParsedProcedureQuery,
    deps: ProcedureSearchDeps,
) -> None:
    if (
        parsed.plan_release_id
        and search_input.native_args is None
        and search_input.import_context is None
        and not search_input.is_state_scan
        and parsed.projected_result_type is None
        and is_boolean_arg_enabled(
            search_input.raw_query_by_name["include_providers"], "include_providers", default=True
        )
        and getattr(search_input.request.ctx, "_sa_reader_scope", None) is not None
        and deps.is_owned_reader(search_input.session)
    ):
        await search_input.session.execute(
            text("SELECT set_config('jit', 'off', true), set_config('plan_cache_mode', 'force_custom_plan', true)"),
        )


async def _serve_state_scan_request(
    search_input: ProcedureSearchInput,
    parsed: _ParsedProcedureQuery,
    deps: ProcedureSearchDeps,
) -> Any:
    request = search_input.request
    args = search_input.args
    has_cursor = search_input.raw_query_by_name["cursor"] not in (None, "", "null")
    release_selection = await deps.resolve_plan_release_serving(search_input.session, parsed.plan_release_id)
    if release_selection is None:
        if has_cursor:
            return state_scan_generation_expired_response(request)
        return projection_unavailable_response(
            request, "The selected release is not ready for exact state-scan serving."
        )
    state_scan_args_by_name = {key: args.get(key) for key in args.keys()}
    state_scan_args_by_name.update(projected_score_args(args, release_selection))
    try:
        state_scan_doc = await deps.search_plan_pricing_state_scan(
            search_input.session, release_selection, state_scan_args_by_name, search_input.pagination
        )
    except BillingSearchCursorGenerationExpired:
        return state_scan_generation_expired_response(request)
    except (PlanPricingProjectionUnsupported, BillingSearchCursorError) as exc:
        raise InvalidUsage(str(exc)) from exc
    except PlanPricingStateScanBudgetExceeded:
        return ptg_json_response(
            request,
            {
                "status": 422,
                "code": "ptg2_online_work_budget_exceeded",
                "message": ("This NPI page exceeds the fixed complete-rate-group budget."),
                "fix_it": {
                    "reason": ("No verified interactive retry shape is available for this page."),
                    "retry_options": [],
                },
            },
            status=422,
        )
    except PlanPricingProjectionUnavailable as exc:
        if has_cursor:
            return state_scan_generation_expired_response(request)
        return projection_unavailable_response(request, str(exc))
    except (BillingSearchCursorKeyringError, PTG2ManifestArtifactError) as exc:
        logger.warning(
            "plan pricing state scan could not serve an exact page",
            extra={"plan_pricing_state_scan_failure_class": type(exc).__name__},
        )
        return projection_unavailable_response(
            request, "The selected release is not ready for exact state-scan serving."
        )
    return ptg_json_response(request, state_scan_doc)


async def _resolve_office_visit_guard(
    search_input: ProcedureSearchInput,
    parsed: _ParsedProcedureQuery,
    ptg_specialty_filter: Any,
    deps: ProcedureSearchDeps,
) -> _OfficeVisitGuardState:
    args = search_input.args
    broad_expansion_market_type = parsed.plan_market_type
    release_selection = None
    guard_release_selection = None
    release_args_by_name: dict[str, Any] = {}
    include_providers_requested = is_boolean_arg_enabled(
        search_input.raw_query_by_name["include_providers"], "include_providers", default=True
    )
    has_taxonomy_scope = bool(
        getattr(ptg_specialty_filter, "is_active", False)
        or search_input.raw_query_by_name["taxonomy_code"]
        or search_input.raw_query_by_name["taxonomy_classification"]
    )
    if parsed.plan_release_id and parsed.npi is None and is_broad_office_visit_cpt(parsed.ptg_code_system, parsed.code):
        if (
            em_distance_request_code_index(args) is not None
            and em_distance_retry_option(args, search_input.pagination) is not None
        ):
            release_selection = await deps.resolve_plan_release_serving(
                search_input.session, parsed.plan_release_id, projection_only=True
            )
            guard_release_selection = release_selection
            release_args_by_name = release_selection_args_by_name(release_selection)
        elif (
            search_input.native_args is not None
            or search_input.import_context is not None
            or parsed.view != "full"
            or parsed.projected_result_type is not None
            or (
                (include_providers_requested or has_taxonomy_scope)
                and not _is_bounded_provider_expansion(
                    args,
                    zip5=parsed.zip5,
                    latitude=parsed.latitude,
                    longitude=parsed.longitude,
                    has_taxonomy_scope=has_taxonomy_scope,
                )
            )
        ):
            guard_release_selection = await deps.resolve_plan_release_guard_selection(
                search_input.session, parsed.plan_release_id
            )
        broad_expansion_market_type = _release_market_type_for_guard(guard_release_selection)
    return _OfficeVisitGuardState(
        release_selection=release_selection,
        guard_release_selection=guard_release_selection,
        release_selection_args_by_name=release_args_by_name,
        broad_expansion_market_type=broad_expansion_market_type,
    )


async def _enforce_office_visit_guard(
    search_input: ProcedureSearchInput,
    parsed: _ParsedProcedureQuery,
    guard_state: _OfficeVisitGuardState,
    ptg_specialty_filter: Any,
    deps: ProcedureSearchDeps,
) -> Any | None:
    office_visit_retry_by_field = (
        em_distance_retry_option(search_input.args, search_input.pagination)
        if guard_state.guard_release_selection is not None
        else None
    )
    is_boolean_arg_enabled(search_input.raw_query_by_name["include_providers"], "include_providers", default=True)
    context_by_field = {
        "code": parsed.code,
        "code_system": parsed.ptg_code_system,
        "plan_id": parsed.plan_id,
        "plan_external_id": parsed.plan_external_id or parsed.plan_release_id,
        "plan_market_type": guard_state.broad_expansion_market_type,
        "state": parsed.state,
        "city": parsed.city,
        "zip5": parsed.zip5,
        "latitude": parsed.latitude,
        "longitude": parsed.longitude,
        "npi": parsed.npi,
        "provider_sex_code": parsed.provider_sex_code,
    }
    try:
        if search_input.import_context is None or search_input.raw_query_by_name["plan_release_id"]:
            reject_broad_group_plan_expansion(
                search_input.args, context_by_field, specialty_filter=ptg_specialty_filter
            )
        return None
    except InvalidUsage:
        if guard_state.guard_release_selection is None or office_visit_retry_by_field is None:
            raise
    is_projection_ready = await deps.is_em_distance_projection_ready(
        search_input.session, guard_state.guard_release_selection
    )
    return ptg_json_response(
        search_input.request,
        {
            "status": 422,
            "code": "ptg2_provider_scope_refused",
            "message": ("This cost-ordered geographic procedure search exceeds the interactive scope limit."),
            "fix_it": {
                "reason": (
                    "Use the bounded ascending-distance provider lane."
                    if is_projection_ready
                    else "No verified interactive retry shape is available for this release."
                ),
                "retry_options": ([office_visit_retry_by_field] if is_projection_ready else []),
            },
        },
        status=422,
    )


async def _resolve_ptg_geo_and_order(
    search_input: ProcedureSearchInput,
    parsed: _ParsedProcedureQuery,
    deps: ProcedureSearchDeps,
) -> tuple[str, str, float | None, float | None, float | None]:
    raw_by_name = search_input.raw_query_by_name
    ptg_order_by = parsed.order_by
    if (
        request_value_or_none(raw_by_name["order_by"]) is None
        and parsed.ptg_code_system == "HCPCS"
        and parsed.code[:1].isalpha()
        and (parsed.zip5 or (parsed.latitude is not None and parsed.longitude is not None))
        and is_boolean_arg_enabled(raw_by_name["include_providers"], "include_providers", default=True)
    ):
        ptg_order_by = "distance"
    ptg_latitude = parsed.latitude
    ptg_longitude = parsed.longitude
    ptg_radius_miles = parsed.coordinate_radius_miles if parsed.latitude is not None else None
    if parsed.zip5 and parsed.latitude is None and parsed.zip_radius_miles > 0:
        zip_context = await deps.lookup_zip_context(search_input.session, parsed.zip5)
        if zip_context is not None:
            zip_latitude = as_float(zip_context.get("latitude"))
            zip_longitude = as_float(zip_context.get("longitude"))
            if zip_latitude is not None and zip_longitude is not None:
                ptg_latitude = zip_latitude
                ptg_longitude = zip_longitude
                ptg_radius_miles = parsed.zip_radius_miles
    ptg_order = "asc" if request_value_or_none(raw_by_name["order"]) is None else parsed.order
    return ptg_order_by, ptg_order, ptg_latitude, ptg_longitude, ptg_radius_miles


def _ptg_passthrough_args(raw_by_name: Mapping[str, Any], specialty_probe: Any) -> dict[str, Any]:
    return {
        "provider_type": raw_by_name["provider_type"] or None,
        "classification": raw_by_name["classification"] or None,
        "taxonomy_codes": (
            raw_by_name["taxonomy_codes"] or raw_by_name["taxonomy_code"] or specialty_probe.taxonomy_codes or None
        ),
        "include_subspecialties": raw_by_name["include_subspecialties"] or None,
        "primary_only": raw_by_name["primary_only"] or None,
        "taxonomy_code": raw_by_name["taxonomy_code"] or None,
        "taxonomy_classification": raw_by_name["taxonomy_classification"] or None,
        "taxonomy_specialization": raw_by_name["taxonomy_specialization"] or None,
        "taxonomy_section": raw_by_name["taxonomy_section"] or None,
        "pos": raw_by_name["pos"] or raw_by_name["place_of_service"] or None,
        "service_code": raw_by_name["service_code"] or None,
        "modifier": raw_by_name["modifier"] or raw_by_name["modifiers"] or None,
        "billing_code_modifier": raw_by_name["billing_code_modifier"] or None,
        "rate": raw_by_name["rate"] or None,
        "negotiated_rate": raw_by_name["negotiated_rate"] or None,
        "rate_tolerance": raw_by_name["rate_tolerance"] or None,
        "negotiated_rate_tolerance": raw_by_name["negotiated_rate_tolerance"] or None,
        "include_providers": raw_by_name["include_providers"] or None,
        "include_code_details": raw_by_name["include_code_details"] or None,
        "include_sources": raw_by_name["include_sources"] or None,
        "include_evidence": raw_by_name["include_evidence"] or None,
        "include_unverified_addresses": raw_by_name["include_unverified_addresses"] or None,
        "include_details": raw_by_name["include_details"] or None,
        "include_debug": raw_by_name["include_debug"] or None,
    }


async def _build_ptg_search_args(
    search_input: ProcedureSearchInput,
    parsed: _ParsedProcedureQuery,
    release_selection: Any,
    specialty_probe: Any,
    deps: ProcedureSearchDeps,
) -> dict[str, Any]:
    ptg_order_by, ptg_order, ptg_latitude, ptg_longitude, ptg_radius_miles = await _resolve_ptg_geo_and_order(
        search_input, parsed, deps
    )
    ptg_args_by_name: dict[str, Any] = {
        **({"min_address_sources": search_input.minimum_sources} if "min_address_sources" in search_input.args else {}),
        **(projected_score_args(search_input.args, release_selection) if parsed.projected_result_type else {}),
        "plan_id": parsed.plan_id or None,
        "plan_external_id": parsed.plan_external_id or None,
        "plan_release_id": parsed.plan_release_id or None,
        "plan_id_type": parsed.plan_id_type or None,
        "plan_market_type": parsed.plan_market_type or None,
        "source_key": parsed.source_key or None,
        "snapshot_id": parsed.snapshot_id or None,
        "mode": parsed.mode or None,
        "code": parsed.code or None,
        "code_system": parsed.ptg_code_system or None,
        "q": parsed.query_text or None,
        "specialty": parsed.specialty or None,
        "provider_sex_code": parsed.provider_sex_code,
        "order_by": ptg_order_by or None,
        "order": ptg_order or None,
        "state": parsed.state or None,
        "city": parsed.city or None,
        "zip5": parsed.zip5 or None,
        "zip_radius_miles": parsed.zip_radius_miles if parsed.zip5 else None,
        "lat": ptg_latitude,
        "long": ptg_longitude,
        "radius_miles": ptg_radius_miles,
        "view": parsed.raw_view,
        "npi": parsed.npi,
        **_ptg_passthrough_args(search_input.raw_query_by_name, specialty_probe),
    }
    route_name = str(getattr(getattr(search_input.request, "route", None), "name", ""))
    if route_name.endswith("pricing.providers.audit_search_by_procedure"):
        attach_candidate_audit_access(search_input.request, ptg_args_by_name)
    return ptg_args_by_name


async def _ptg_scope_refusal_response(
    search_input: ProcedureSearchInput,
    exc: PTG2ProviderFilterScopeError,
    ptg_args_by_name: Mapping[str, Any],
    release_selection: Any,
    deps: ProcedureSearchDeps,
) -> Any:
    allows_distance_retry = bool(isinstance(exc, PTG2LocationScopeError) and exc.allows_distance_retry)
    is_release_bound_office_visit = release_selection is not None and is_broad_office_visit_cpt(
        ptg_args_by_name.get("code_system"),
        str(ptg_args_by_name.get("code") or ""),
    )
    retry_option_by_field = None
    is_retry_ready = False
    if is_release_bound_office_visit:
        retry_option_by_field = em_distance_retry_option(ptg_args_by_name, search_input.pagination)
        is_retry_ready = bool(
            retry_option_by_field is not None
            and await deps.is_em_distance_projection_ready(search_input.session, release_selection)
        )
    return ptg_json_response(
        search_input.request,
        {
            "status": 422,
            "code": exc.error_code,
            "message": (
                "This cost-ordered geographic procedure search exceeds the interactive scope limit."
                if isinstance(exc, PTG2LocationScopeError)
                else "This provider-filtered procedure search exceeds the supported interactive scope."
            ),
            "fix_it": {
                "reason": (
                    "Use the bounded ascending-distance provider lane."
                    if allows_distance_retry and is_retry_ready
                    else "No verified interactive retry shape is available for this request."
                ),
                "retry_options": ([retry_option_by_field] if allows_distance_retry and is_retry_ready else []),
            },
        },
        status=422,
    )


async def _try_allowed_amount_fallback(
    search_input: ProcedureSearchInput,
    parsed: _ParsedProcedureQuery,
    ptg_args_by_name: Mapping[str, Any],
    release_args_by_name: Mapping[str, Any],
    deps: ProcedureSearchDeps,
) -> Any | None:
    allowed_amount_doc = await deps.search_ptg_allowed_amount_evidence(
        search_input.session, ptg_args_by_name, search_input.pagination, **release_args_by_name
    )
    if allowed_amount_doc is None:
        return None
    annotate_ptg2_query_payload(
        allowed_amount_doc, plan_id_type=parsed.plan_id_type, year=parsed.year, has_plan_scope=parsed.has_plan_scope
    )
    return ptg_json_response(search_input.request, allowed_amount_doc)


def _ptg_empty_response(search_input: ProcedureSearchInput, parsed: _ParsedProcedureQuery) -> Any:
    raw_by_name = search_input.raw_query_by_name
    ptg_empty_status = "no_match" if (parsed.source_key or parsed.snapshot_id) else "no_route"
    has_location_filter = has_ptg2_location_filter(search_input.args)
    query_by_field: dict[str, Any] = {
        "plan_id": parsed.plan_id or None,
        "plan_external_id": parsed.plan_external_id or None,
        "plan_release_id": parsed.plan_release_id or None,
        "plan_id_type": parsed.plan_id_type or None,
        "plan_market_type": parsed.plan_market_type or None,
        "source_key": parsed.source_key or None,
        "snapshot_id": parsed.snapshot_id or None,
        "mode": parsed.mode or "product_search",
        "code": parsed.code or None,
        "q": parsed.query_text or None,
        "specialty": parsed.specialty or None,
        "taxonomy_code": raw_by_name["taxonomy_code"] or None,
        "taxonomy_classification": raw_by_name["taxonomy_classification"] or None,
        "taxonomy_specialization": raw_by_name["taxonomy_specialization"] or None,
        "taxonomy_section": raw_by_name["taxonomy_section"] or None,
        "provider_sex_code": parsed.provider_sex_code,
        "state": parsed.state or None,
        "city": parsed.city or None,
        "zip5": parsed.zip5 or None,
        "zip_radius_miles": parsed.zip_radius_miles if parsed.zip5 else None,
        "npi": parsed.npi,
        "source": "ptg2",
        "status": ptg_empty_status,
    }
    if parsed.year is not None:
        query_by_field["ignored_params"] = ["year"]
        query_by_field["year_semantics"] = "ignored_for_plan_scoped_ptg_rates"
    reason_by_field = (
        {
            "reason": (
                "no complete published serving revision for this plan_release_id"
                if parsed.plan_release_id
                else "no published serving snapshot for this plan_id + market_type"
            )
        }
        if ptg_empty_status == "no_route"
        else {}
    )
    pagination = search_input.pagination
    return ptg_json_response(
        search_input.request,
        {
            "result_state": ptg2_empty_result_state(ptg_empty_status, has_location_filter=has_location_filter),
            "pricing_scope": "plan_scoped_ptg",
            "resolved": ptg_empty_status == "no_match",
            **reason_by_field,
            "items": [],
            "pagination": {"total": 0, "limit": pagination.limit, "offset": pagination.offset, "page": pagination.page},
            "query": query_by_field,
        },
    )


async def _run_ptg_index_query(
    search_input: ProcedureSearchInput,
    ptg_args_by_name: Mapping[str, Any],
    release_selection: Any,
    release_args_by_name: dict[str, Any],
    deps: ProcedureSearchDeps,
) -> tuple[Any, Any | None]:
    try:
        if search_input.import_context is not None:
            release_args_by_name["import_context"] = search_input.import_context
        ptg2_doc = await deps.search_current_ptg2_index(
            search_input.session, ptg_args_by_name, search_input.pagination, **release_args_by_name
        )
        return ptg2_doc, None
    except PTG2ProviderFilterUnsupportedError as exc:
        return None, ptg_json_response(
            search_input.request, {"error": {"code": exc.error_code, "message": str(exc)}}, status=400
        )
    except PTG2ProviderFilterScopeError as exc:
        return None, await _ptg_scope_refusal_response(search_input, exc, ptg_args_by_name, release_selection, deps)
    except PlanPricingProjectionUnsupported as exc:
        raise InvalidUsage(str(exc)) from exc
    except PlanPricingProjectionUnavailable as exc:
        return None, projection_unavailable_response(search_input.request, str(exc))
    except PTG2OnlineWorkBudgetExceeded as exc:
        logger.info(
            "PTG2 exact query exceeded its sealed online-work budget",
            extra={"ptg2_budget_dimension": exc.dimension},
        )
        return None, ptg_json_response(
            search_input.request,
            {
                "error": {
                    "code": exc.error_code,
                    "message": ("The exact query exceeds this snapshot's sealed online work budget."),
                    "dimension": exc.dimension,
                }
            },
            status=503,
        )


async def _serve_ptg_procedure_search(
    search_input: ProcedureSearchInput,
    parsed: _ParsedProcedureQuery,
    release_selection: Any,
    release_args_by_name: dict[str, Any],
    specialty_probe: Any,
    deps: ProcedureSearchDeps,
) -> Any:
    ptg_args_by_name = await _build_ptg_search_args(search_input, parsed, release_selection, specialty_probe, deps)
    ptg2_doc, error_reply = await _run_ptg_index_query(
        search_input, ptg_args_by_name, release_selection, release_args_by_name, deps
    )
    if error_reply is not None:
        return error_reply
    include_allowed_amounts = parsed.include_allowed_amounts
    if (
        parsed.projected_result_type == "rate_aggregates"
        and parsed.raw_view is None
        and not is_plan_pricing_projection_payload(ptg2_doc)
    ):
        include_allowed_amounts = parsed.legacy_include_allowed_amounts
    if ptg2_doc is None or has_no_ptg2_priced_items(ptg2_doc):
        if include_allowed_amounts and search_input.import_context is None:
            fallback_reply = await _try_allowed_amount_fallback(
                search_input, parsed, ptg_args_by_name, release_args_by_name, deps
            )
            if fallback_reply is not None:
                return fallback_reply
        if ptg2_doc is None:
            return _ptg_empty_response(search_input, parsed)
    annotate_ptg2_query_payload(
        ptg2_doc, plan_id_type=parsed.plan_id_type, year=parsed.year, has_plan_scope=parsed.has_plan_scope
    )
    annotate_ptg2_result_state(
        ptg2_doc, has_plan_scope=parsed.has_plan_scope, has_location_filter=has_ptg2_location_filter(search_input.args)
    )
    return ptg_json_response(search_input.request, ptg2_doc)


async def execute_providers_by_procedure(
    search_input: ProcedureSearchInput,
    *,
    deps: ProcedureSearchDeps,
) -> Any:
    """List providers with pricing records matching a procedure or service code."""
    parsed = _parse_procedure_query(search_input)
    await _configure_owned_reader_session(search_input, parsed, deps)
    specialty_probe = None
    if parsed.has_plan_route:
        specialty_probe = await deps.resolve_ptg_specialty_or_raise(search_input.session, search_input.args)
        if specialty_probe.unresolved_specialty and not (
            search_input.raw_query_by_name["taxonomy_code"] or search_input.raw_query_by_name["taxonomy_classification"]
        ):
            raise_unresolved_specialty(specialty_probe)
    if parsed.mode:
        try:
            normalize_ptg2_mode(parsed.mode)
        except ValueError as exc:
            raise InvalidUsage(str(exc)) from exc
    if search_input.is_state_scan:
        return await _serve_state_scan_request(search_input, parsed, deps)
    guard_state = await _resolve_office_visit_guard(search_input, parsed, specialty_probe, deps)
    refusal_reply = await _enforce_office_visit_guard(search_input, parsed, guard_state, specialty_probe, deps)
    if refusal_reply is not None:
        return refusal_reply
    release_selection = guard_state.release_selection
    release_args_by_name = dict(guard_state.release_selection_args_by_name)
    if parsed.plan_release_id and not release_args_by_name:
        release_selection = await deps.resolve_plan_release_serving(
            search_input.session, parsed.plan_release_id, projection_only=parsed.projected_result_type is not None
        )
        release_args_by_name = release_selection_args_by_name(release_selection)
    if parsed.has_plan_route:
        return await _serve_ptg_procedure_search(
            search_input, parsed, release_selection, release_args_by_name, specialty_probe, deps
        )
    return await serve_claims_procedure_search(search_input, parsed, deps)

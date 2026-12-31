# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider procedure estimated cost-level service extracted from ``api.endpoint.pricing``."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sanic import response
from sanic.exceptions import InvalidUsage
from sqlalchemy import and_, case, func, or_, select

from api.code_systems import reported_procedure_code_system
from api.pricing.parsing import (
    INTERNAL_CODE_SYSTEM,
    PROCEDURE_COST_COHORT_STRATEGY_NEAR_DYNAMIC,
    PROCEDURE_COST_COHORT_STRATEGY_PRECOMPUTED,
    PROCEDURE_COST_LEVEL_ZIP_RADIUS_DEFAULT_MILES,
    as_float,
    cohort_type_from_scope,
    confidence_label_from_claim_count,
    cost_level_from_thresholds,
    get_session,
    normalize_zip5,
    parse_int,
    parse_procedure_cost_cohort_strategy,
    parse_setting_key,
    parse_specialty_key,
    parse_zip_radius_miles,
    row_to_dict,
    specialty_scope_label,
    zip_ring_candidates,
)
from api.provider_detail_sql import any_bigint_filter, any_string_filter
from api.reference_family_reads import claims_dictionary_tables


@dataclass(frozen=True)
class ProcedureCostLevelDeps:
    """Runtime dependencies injected from ``api.endpoint.pricing``."""

    provider_procedure_cost_profile_table: Any
    procedure_peer_stats_table: Any
    provider_procedure_table: Any
    is_table_available: Callable[..., Awaitable[bool]]
    lookup_zip_context: Callable[..., Awaitable[dict[str, Any] | None]]
    resolve_year: Callable[..., Awaitable[tuple[int, str]]]
    resolve_internal_codes_for_request: Callable[..., Awaitable[tuple[list[int], dict[str, Any]]]]
    zip_radius_rows: Callable[..., Awaitable[list[dict[str, Any]]]]
    build_dynamic_zip_peer_stats: Callable[..., Awaitable[tuple[dict[str, Any], str] | None]]
    geography_candidates: Callable[..., Iterable[tuple[str, str]]]


@dataclass(frozen=True)
class _CostLevelQuery:
    provider_npi: int
    year: int | None
    state: str
    city: str
    zip5: str | None
    zip_radius_miles: float
    cohort_strategy_requested: str
    specialty_key: str | None
    setting_key: str


@dataclass(frozen=True)
class _SelectedPeerGroup:
    peer_by_field: dict[str, Any]
    scope: str | None
    geography_value: str | None
    specialty_key: str | None
    cohort_strategy_used: str


def _parse_cost_level_query(provider_npi: int, args: Mapping[str, Any]) -> _CostLevelQuery:
    return _CostLevelQuery(
        provider_npi=provider_npi,
        year=parse_int(args.get("year"), "year", minimum=2013),
        state=str(args.get("state", "")).strip().upper(),
        city=str(args.get("city", "")).strip().lower(),
        zip5=normalize_zip5(args.get("zip5")),
        zip_radius_miles=parse_zip_radius_miles(
            args.get("zip_radius_miles"),
            param="zip_radius_miles",
            default=PROCEDURE_COST_LEVEL_ZIP_RADIUS_DEFAULT_MILES,
        ),
        cohort_strategy_requested=parse_procedure_cost_cohort_strategy(args.get("cohort_strategy")),
        specialty_key=parse_specialty_key(args.get("specialty")),
        setting_key=parse_setting_key(args.get("setting")),
    )


async def _load_provider_cost_profile(
    session: Any,
    provider_npi: int,
    year: int,
    internal_codes: list[int],
    setting_key: str,
    specialty_key: str | None,
    profile_table: Any,
) -> dict[str, Any]:
    profile_order = case(
        (profile_table.c.geography_scope == "national", 0),
        (profile_table.c.geography_scope == "state", 1),
        (profile_table.c.geography_scope == "state_city", 2),
        (profile_table.c.geography_scope == "zip5", 3),
        else_=4,
    )
    base_filters = [
        profile_table.c.npi == provider_npi,
        profile_table.c.year == year,
        any_bigint_filter(profile_table.c.procedure_code, internal_codes, "procedure_codes"),
        profile_table.c.setting_key == setting_key,
    ]
    filter_groups = (
        [[*base_filters, profile_table.c.specialty_key == specialty_key], base_filters]
        if specialty_key
        else [base_filters]
    )
    for active_filters in filter_groups:
        fetched = await session.execute(
            select(profile_table)
            .where(and_(*active_filters))
            .order_by(
                profile_order.asc(),
                profile_table.c.claim_count.desc().nullslast(),
                profile_table.c.avg_submitted_charge.desc().nullslast(),
            )
            .limit(1),
        )
        matched_profile = fetched.first()
        if matched_profile is not None:
            return row_to_dict(matched_profile)
    raise sanic.exceptions.NotFound("Provider procedure cost profile not found.")


def _resolve_specialty_candidates(
    requested_specialty: str | None,
    selected_profile: Mapping[str, Any],
) -> list[str]:
    provider_specialty = str(selected_profile.get("specialty_key") or "").strip().lower()
    specialty_candidates: list[str] = []
    if requested_specialty:
        specialty_candidates.append(requested_specialty)
    elif provider_specialty:
        specialty_candidates.append(provider_specialty)
    specialty_candidates.append("__all__")
    return list(dict.fromkeys(specialty_candidates))


async def _resolve_ordered_geographies(
    session: Any,
    state: str,
    city: str,
    zip5: str | None,
    zip_radius_miles: float,
    zip_context: dict[str, Any] | None,
    deps: ProcedureCostLevelDeps,
) -> tuple[list[str], dict[str, dict[str, Any]], list[tuple[str, str]]]:
    zip_candidates: list[str] = []
    zip_meta_by_code: dict[str, dict[str, Any]] = {}
    if zip5:
        zip_entries = await deps.zip_radius_rows(
            session,
            zip5=zip5,
            radius_miles=zip_radius_miles,
            state_hint=state or None,
            anchor_context=zip_context,
        )
        zip_candidates, zip_meta_by_code = zip_ring_candidates(
            zip_entries,
            anchor_zip5=zip5,
            radius_miles=zip_radius_miles,
        )
        if not zip_candidates:
            zip_candidates = [zip5]
            zip_meta_by_code[zip5] = {
                "distance_miles": 0.0,
                "distance_bucket": "zip_exact",
                "selected_radius_miles": 0.0,
                "is_anchor": True,
            }
    raw_geographies: list[tuple[str, str]] = [("zip5", candidate_zip) for candidate_zip in zip_candidates]
    raw_geographies.extend(deps.geography_candidates(state_raw=state, city_raw=city, zip5_raw=None))
    seen_geographies: set[tuple[str, str]] = set()
    ordered_geographies: list[tuple[str, str]] = []
    for scope_name, scope_value in raw_geographies:
        normalized_pair = (str(scope_name).strip(), str(scope_value).strip())
        if not normalized_pair[0] or not normalized_pair[1] or normalized_pair in seen_geographies:
            continue
        seen_geographies.add(normalized_pair)
        ordered_geographies.append(normalized_pair)
    return zip_candidates, zip_meta_by_code, ordered_geographies


async def _load_precomputed_peer_group(
    session: Any,
    year: int,
    procedure_code: int,
    setting_key: str,
    specialty_candidates: list[str],
    ordered_geographies: list[tuple[str, str]],
    peer_stats_table: Any,
) -> _SelectedPeerGroup | None:
    geography_clauses = [
        and_(
            peer_stats_table.c.geography_scope == scope,
            peer_stats_table.c.geography_value == geo_val,
        )
        for scope, geo_val in ordered_geographies
    ] or [
        and_(
            peer_stats_table.c.geography_scope == "national",
            peer_stats_table.c.geography_value == "US",
        )
    ]
    fetched_peers = await session.execute(
        select(peer_stats_table).where(
            and_(
                peer_stats_table.c.procedure_code == procedure_code,
                peer_stats_table.c.year == year,
                peer_stats_table.c.setting_key == setting_key,
                any_string_filter(peer_stats_table.c.specialty_key, specialty_candidates, "specialty_key"),
                or_(*geography_clauses),
            )
        ),
    )
    peer_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    for peer_entry in fetched_peers:
        peer_dict = row_to_dict(peer_entry)
        key = (
            str(peer_dict.get("geography_scope") or "").strip(),
            str(peer_dict.get("geography_value") or "").strip(),
            str(peer_dict.get("specialty_key") or "").strip().lower(),
        )
        if all(key):
            peer_by_key[key] = peer_dict
    for geography_scope, geography_value in ordered_geographies:
        for peer_specialty in specialty_candidates:
            matched_peer = peer_by_key.get((geography_scope, geography_value, peer_specialty))
            if matched_peer is not None:
                return _SelectedPeerGroup(
                    peer_by_field=matched_peer,
                    scope=geography_scope,
                    geography_value=geography_value,
                    specialty_key=peer_specialty,
                    cohort_strategy_used=PROCEDURE_COST_COHORT_STRATEGY_PRECOMPUTED,
                )
    return None


async def _select_procedure_peer_group(
    session: Any,
    parsed: _CostLevelQuery,
    year: int,
    procedure_code: int,
    specialty_candidates: list[str],
    ordered_geographies: list[tuple[str, str]],
    zip_candidates: list[str],
    deps: ProcedureCostLevelDeps,
) -> _SelectedPeerGroup:
    if parsed.cohort_strategy_requested == PROCEDURE_COST_COHORT_STRATEGY_NEAR_DYNAMIC and zip_candidates:
        dynamic_peer = await deps.build_dynamic_zip_peer_stats(
            session,
            year=year,
            procedure_code=procedure_code,
            setting_key=parsed.setting_key,
            specialty_candidates=specialty_candidates,
            zip_candidates=zip_candidates,
        )
        if dynamic_peer is not None:
            dynamic_peer_by_field, dynamic_specialty = dynamic_peer
            return _SelectedPeerGroup(
                peer_by_field=dynamic_peer_by_field,
                scope="zip_radius",
                geography_value=f"{parsed.zip5}|{int(round(parsed.zip_radius_miles))}mi",
                specialty_key=dynamic_specialty,
                cohort_strategy_used=PROCEDURE_COST_COHORT_STRATEGY_NEAR_DYNAMIC,
            )
    precomputed = await _load_precomputed_peer_group(
        session,
        year,
        procedure_code,
        parsed.setting_key,
        specialty_candidates,
        ordered_geographies,
        deps.procedure_peer_stats_table,
    )
    if precomputed is None:
        raise sanic.exceptions.NotFound(
            "Peer group is not available for this provider procedure in the requested region."
        )
    return precomputed


async def _load_procedure_display_details(
    session: Any,
    provider_npi: int,
    year: int,
    procedure_internal_code: int,
    provider_procedure_table: Any,
    code_catalog_table: Any,
) -> tuple[str | None, str | None]:
    procedure_name: str | None = None
    reported_code: str | None = None
    detail_query = await session.execute(
        select(
            provider_procedure_table.c.service_description,
            provider_procedure_table.c.reported_code,
        )
        .where(
            and_(
                provider_procedure_table.c.npi == provider_npi,
                provider_procedure_table.c.year == year,
                provider_procedure_table.c.procedure_code == procedure_internal_code,
            )
        )
        .order_by(provider_procedure_table.c.total_services.desc().nullslast())
        .limit(1),
    )
    detail_entry = detail_query.first()
    if detail_entry is not None:
        detail_by_field = row_to_dict(detail_entry)
        procedure_name = detail_by_field.get("service_description")
        reported_code_raw = detail_by_field.get("reported_code")
        if reported_code_raw is not None:
            reported_code = str(reported_code_raw).strip().upper() or None
    if not procedure_name:
        catalog_query = await session.execute(
            select(code_catalog_table.c.display_name, code_catalog_table.c.short_description)
            .where(
                and_(
                    func.upper(code_catalog_table.c.code_system) == INTERNAL_CODE_SYSTEM,
                    func.upper(code_catalog_table.c.code) == str(procedure_internal_code),
                )
            )
            .limit(1),
        )
        catalog_entry = catalog_query.first()
        if catalog_entry is not None:
            catalog_by_field = row_to_dict(catalog_entry)
            procedure_name = catalog_by_field.get("display_name") or catalog_by_field.get("short_description")
    return procedure_name, reported_code


@dataclass(frozen=True)
class _CostLevelResponseInputs:
    parsed: _CostLevelQuery
    state: str
    city: str
    year: int
    year_source: str
    selected_profile: Mapping[str, Any]
    selected_peer_group: _SelectedPeerGroup
    display_details: tuple[str | None, str | None]
    code_context: Mapping[str, Any]
    zip_meta_by_code: Mapping[str, dict[str, Any]]


def _build_peer_group_section(
    inputs: _CostLevelResponseInputs,
    peer_thresholds: tuple[float | None, float | None, float | None, float | None],
) -> dict[str, Any]:
    peer_by_field = inputs.selected_peer_group.peer_by_field
    peer_p20, peer_p40, peer_p60, peer_p80 = peer_thresholds
    selected_zip_meta = (
        inputs.zip_meta_by_code.get(str(inputs.selected_peer_group.geography_value or "").strip())
        if inputs.selected_peer_group.scope == "zip5"
        else None
    )
    return {
        "provider_count": int(peer_by_field.get("provider_count") or 0),
        "median_avg_submitted_charge": as_float(peer_by_field.get("p50")),
        "typical_range": {"p10": as_float(peer_by_field.get("p10")), "p90": as_float(peer_by_field.get("p90"))},
        "estimated_cost_level_thresholds": {
            "$": {"max_avg_submitted_charge": peer_p20},
            "$$": {"max_avg_submitted_charge": peer_p40},
            "$$$": {"max_avg_submitted_charge": peer_p60},
            "$$$$": {"max_avg_submitted_charge": peer_p80},
            "$$$$$": {"min_avg_submitted_charge": peer_p80},
        },
        "geography_scope": inputs.selected_peer_group.scope,
        "geography_value": inputs.selected_peer_group.geography_value,
        "specialty_key": inputs.selected_peer_group.specialty_key,
        "cohort_type": cohort_type_from_scope(inputs.selected_peer_group.scope),
        "specialty_scope": specialty_scope_label(inputs.selected_peer_group.specialty_key),
        "setting_key": inputs.parsed.setting_key,
        "min_claim_count": as_float(peer_by_field.get("min_claim_count")),
        "max_claim_count": as_float(peer_by_field.get("max_claim_count")),
        "anchor_zip5": inputs.parsed.zip5,
        "distance_miles": as_float((selected_zip_meta or {}).get("distance_miles")),
        "distance_bucket": (selected_zip_meta or {}).get("distance_bucket"),
        "selected_radius_miles": as_float((selected_zip_meta or {}).get("selected_radius_miles")),
        "cohort_strategy_used": inputs.selected_peer_group.cohort_strategy_used,
    }


def _build_cost_level_response(inputs: _CostLevelResponseInputs) -> Any:
    procedure_internal_code = int(inputs.selected_profile["procedure_code"])
    procedure_name, reported_code = inputs.display_details
    peer_by_field = inputs.selected_peer_group.peer_by_field
    provider_avg = as_float(inputs.selected_profile.get("avg_submitted_charge"))
    provider_claim_count = as_float(inputs.selected_profile.get("claim_count"))
    peer_thresholds = (
        as_float(peer_by_field.get("p20")),
        as_float(peer_by_field.get("p40")),
        as_float(peer_by_field.get("p60")),
        as_float(peer_by_field.get("p80")),
    )
    return response.json(
        {
            "npi": inputs.parsed.provider_npi,
            "year_used": inputs.year,
            "year_source": inputs.year_source,
            "estimated_cost_level": cost_level_from_thresholds(provider_avg, *peer_thresholds),
            "confidence": confidence_label_from_claim_count(provider_claim_count),
            "procedure": {
                "code_system": INTERNAL_CODE_SYSTEM,
                "code": str(procedure_internal_code),
                "name": procedure_name,
                "description": procedure_name,
                "reported_code": reported_code,
                "reported_code_system": reported_procedure_code_system(reported_code),
            },
            "provider": {
                "procedure_code": procedure_internal_code,
                "claim_count": provider_claim_count,
                "avg_submitted_charge": provider_avg,
                "total_submitted_charge": as_float(inputs.selected_profile.get("total_submitted_charge")),
                "specialty_key": inputs.selected_profile.get("specialty_key"),
                "setting_key": inputs.selected_profile.get("setting_key"),
            },
            "peer_group": _build_peer_group_section(inputs, peer_thresholds),
            "query": {
                "state": inputs.state or None,
                "city": inputs.city or None,
                "zip5": inputs.parsed.zip5 or None,
                "zip_radius_miles": inputs.parsed.zip_radius_miles if inputs.parsed.zip5 else None,
                "cohort_strategy": inputs.parsed.cohort_strategy_requested,
                "cohort_strategy_used": inputs.selected_peer_group.cohort_strategy_used,
                "specialty": inputs.parsed.specialty_key,
                "setting": inputs.parsed.setting_key,
                "input_code": inputs.code_context["input_code"],
                "resolved_codes": inputs.code_context["resolved_codes"],
                "matched_via": inputs.code_context["matched_via"],
            },
        }
    )


async def _ensure_cost_level_tables(session: Any, deps: ProcedureCostLevelDeps) -> None:
    if not await deps.is_table_available(session, deps.provider_procedure_cost_profile_table.name):
        raise sanic.exceptions.NotFound("Cost profile data is not available; run claims-pricing import.")
    if not await deps.is_table_available(session, deps.procedure_peer_stats_table.name):
        raise sanic.exceptions.NotFound("Peer stats data is not available; run claims-pricing import.")


async def execute_procedure_cost_level(
    request: Any,
    npi: str,
    code_value: str,
    *,
    default_code_system: str = INTERNAL_CODE_SYSTEM,
    deps: ProcedureCostLevelDeps,
) -> Any:
    """Build the provider procedure estimated cost-level response from peer cost profiles."""
    session = get_session(request)
    code_catalog_table = claims_dictionary_tables(session)[0]
    provider_npi = parse_int(npi, "npi", minimum=1)
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")
    await _ensure_cost_level_tables(session, deps)
    parsed = _parse_cost_level_query(provider_npi, request.args)
    zip_context = await deps.lookup_zip_context(session, parsed.zip5)
    state = parsed.state or (str(zip_context.get("state") or "").strip().upper() if zip_context else "")
    city = parsed.city or (str(zip_context.get("city_lower") or "").strip().lower() if zip_context else "")
    year, year_source = await deps.resolve_year(session, deps.provider_procedure_cost_profile_table, parsed.year)
    internal_codes, code_context = await deps.resolve_internal_codes_for_request(
        session, code_value, request.args, default_system=default_code_system
    )
    selected_profile = await _load_provider_cost_profile(
        session,
        parsed.provider_npi,
        year,
        internal_codes,
        parsed.setting_key,
        parsed.specialty_key,
        deps.provider_procedure_cost_profile_table,
    )
    procedure_internal_code = int(selected_profile["procedure_code"])
    specialty_candidates = _resolve_specialty_candidates(parsed.specialty_key, selected_profile)
    zip_candidates, zip_meta_by_code, ordered_geographies = await _resolve_ordered_geographies(
        session, state, city, parsed.zip5, parsed.zip_radius_miles, zip_context, deps
    )
    selected_peer_group = await _select_procedure_peer_group(
        session, parsed, year, procedure_internal_code, specialty_candidates, ordered_geographies, zip_candidates, deps
    )
    display_details = await _load_procedure_display_details(
        session, parsed.provider_npi, year, procedure_internal_code, deps.provider_procedure_table, code_catalog_table
    )
    return _build_cost_level_response(
        _CostLevelResponseInputs(
            parsed=parsed,
            state=state,
            city=city,
            year=year,
            year_source=year_source,
            selected_profile=selected_profile,
            selected_peer_group=selected_peer_group,
            display_details=display_details,
            code_context=code_context,
            zip_meta_by_code=zip_meta_by_code,
        )
    )

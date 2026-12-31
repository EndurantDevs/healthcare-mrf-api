# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Group-plan provider enumeration service extracted from ``api.endpoint.pricing``."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sanic import response
from sanic.exceptions import InvalidUsage
from sqlalchemy import select, text

from api.address_source_filter import address_source_filter_sql
from api.plan_pricing_projection import PlanPricingProjectionUnavailable
from api.plan_release_readiness import is_release_binding_serving_scope_exact
from api.plan_release_serving import annotate_plan_release_response
from api.pricing.parsing import (
    GROUP_PLAN_LEGACY_ADDRESS_TYPES,
    GROUP_PLAN_UNIFIED_ADDRESS_TYPES,
    NPI_MAX,
    NPI_MIN,
    get_session,
    is_boolean_arg_enabled,
    normalize_zip5,
    parse_zip_radius_miles,
    validated_plan_release_id,
)
from api.provider_demographic_filters import normalize_provider_sex_code, provider_sex_exists_sql
from api.provider_detail_sql import any_bigint_filter
from api.provider_group_plan_network_read import (
    group_plan_address_source,
    group_plan_member_queries,
    group_plan_release_bindings,
)
from api.provider_specialty_filters import provider_specialty_taxonomy_exists_sql
from api.ptg2_serving_utils import ein_plan_id_variants
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


@dataclass(frozen=True)
class GroupPlanDeps:
    """Runtime dependencies injected from ``api.endpoint.pricing``."""

    schema: str
    npi_data_table: Any
    resolve_plan_release_serving: Callable[..., Awaitable[Any]]
    prepare_plan_release_bindings: Callable[..., Awaitable[Any]]
    snapshot_serving_tables: Callable[..., Awaitable[Any]]
    ptg2_npi_scope_table: Callable[..., str]
    resolve_ptg_specialty_or_raise: Callable[..., Awaitable[Any]]
    current_source_snapshot_pairs_for_plan: Callable[..., Awaitable[list[tuple[str, str]]]]
    group_plan_provider_address_source: Callable[..., Awaitable[tuple[str, bool, bool, bool]]]
    group_plan_provider_address_type_sql: Callable[[tuple[str, ...]], str]
    group_plan_provider_coverage_match_sql: Callable[..., str]
    zip_radius_rows: Callable[..., Awaitable[list[dict[str, Any]]]]


@dataclass(frozen=True)
class _GroupPlanQuery:
    plan_release_id: str
    plan_id: str | None
    market_type: str | None
    limit: int
    cursor_npi: int
    include_enrichment: bool
    city: str
    state: str
    zip5: str | None
    zip_radius_miles: float
    include_mail_addresses: bool
    provider_sex_code: str | None
    requested_source_key: str
    minimum_sources: int | None
    is_count_requested: bool


@dataclass(frozen=True)
class _GroupPlanReleaseState:
    plan_id: str | None
    market_type: str | None
    resolved_plan_ids: list[str]
    resolved_market_types: list[str]
    release_selection: Any
    contributing_bindings: tuple[Any, ...]
    snapshot_pairs: list[tuple[str, str]]


@dataclass(frozen=True)
class _GroupPlanAddressContext:
    address_table: str
    uses_unified_addresses: bool
    supports_array_coverage: bool
    supports_plan_bridge: bool
    needs_address_scope: bool
    has_location_filter: bool
    has_managed_addresses: bool
    address_types: tuple[str, ...]
    state_expr: str
    zip_any_clause: str
    policy_params_by_name: dict[str, Any]


@dataclass(frozen=True)
class _SnapshotScopeInfo:
    selected_source_key: str
    snapshot_id: str
    snapshots: list[dict[str, Any]]
    shared_snapshot_keys: list[int]
    npi_scope_table_by_key: dict[int, str]
    group_member_table: str


def _parse_optional_int_default(raw_value: Any, default: int) -> int:
    try:
        return int(raw_value) if raw_value else default
    except TypeError, ValueError:
        return default


def _parse_group_plan_query(
    args: Mapping[str, Any],
    raw_query_by_name: Mapping[str, Any],
    minimum_sources: int | None,
) -> _GroupPlanQuery:
    plan_release_id = validated_plan_release_id(args)
    plan_id = (raw_query_by_name["plan_id"] or "").strip()
    if not plan_id and not plan_release_id:
        raise InvalidUsage("plan_id (EIN) or plan_release_id is required")
    market_type = (raw_query_by_name["market_type"] or "group").strip().lower()
    raw_limit = _parse_optional_int_default(raw_query_by_name["limit"], 200)
    clamped_limit = max(1, min(raw_limit, 1000))
    cursor_raw = (raw_query_by_name["cursor"] or "").strip()
    cursor_npi = _parse_optional_int_default(cursor_raw, 0)
    include_enrichment = (raw_query_by_name["enrich"] or "").strip().lower() in ("1", "true", "yes")
    zip5 = normalize_zip5(raw_query_by_name["zip5"])
    zip_radius_miles = parse_zip_radius_miles(
        raw_query_by_name["zip_radius_miles"],
        param="zip_radius_miles",
        default=10.0 if zip5 else 0.0,
    )
    include_mail_addresses = is_boolean_arg_enabled(
        raw_query_by_name["include_mail_addresses"],
        "include_mail_addresses",
        default=False,
    )
    is_count_requested = (raw_query_by_name["count"] or "").strip().lower() in ("1", "true", "yes")
    return _GroupPlanQuery(
        plan_release_id=plan_release_id,
        plan_id=plan_id,
        market_type=market_type,
        limit=clamped_limit,
        cursor_npi=cursor_npi,
        include_enrichment=include_enrichment,
        city=(raw_query_by_name["city"] or "").strip().lower(),
        state=(raw_query_by_name["state"] or "").strip().upper(),
        zip5=zip5,
        zip_radius_miles=zip_radius_miles,
        include_mail_addresses=include_mail_addresses,
        provider_sex_code=normalize_provider_sex_code(raw_query_by_name["provider_sex_code"]),
        requested_source_key=(raw_query_by_name["source_key"] or "").strip().lower(),
        minimum_sources=minimum_sources,
        is_count_requested=is_count_requested,
    )


async def _resolve_group_plan_snapshots(
    session: Any,
    parsed: _GroupPlanQuery,
    deps: GroupPlanDeps,
) -> _GroupPlanReleaseState:
    plan_id = parsed.plan_id
    market_type = parsed.market_type
    resolved_plan_ids = [plan_id] if plan_id else []
    resolved_market_types = [market_type] if market_type and not parsed.plan_release_id else []
    if not parsed.plan_release_id:
        snapshot_pairs = await deps.current_source_snapshot_pairs_for_plan(
            session,
            {
                "plan_id": plan_id,
                "plan_market_type": market_type,
                "source_key": parsed.requested_source_key or None,
            },
        )
        return _GroupPlanReleaseState(
            plan_id=plan_id,
            market_type=market_type,
            resolved_plan_ids=resolved_plan_ids,
            resolved_market_types=resolved_market_types,
            release_selection=None,
            contributing_bindings=(),
            snapshot_pairs=snapshot_pairs,
        )
    market_type = None
    release_selection = await deps.resolve_plan_release_serving(session, parsed.plan_release_id)
    release_bindings = release_selection.in_network_bindings if release_selection is not None else ()
    contributing_bindings = await group_plan_release_bindings(session, release_selection)
    try:
        release_selection = await deps.prepare_plan_release_bindings(session, release_selection, contributing_bindings)
    except PlanPricingProjectionUnavailable:
        raise sanic.exceptions.ServiceUnavailable("Managed group directory sources are unavailable.") from None
    snapshot_pairs = [(binding.source_key, binding.snapshot_id) for binding in contributing_bindings]
    if release_bindings:
        resolved_plan_ids = sorted({binding.plan_id for binding in release_bindings})
        resolved_market_types = sorted(
            {binding.plan_market_type for binding in release_bindings if binding.plan_market_type}
        )
        plan_id = resolved_plan_ids[0] if len(resolved_plan_ids) == 1 else None
        market_type = resolved_market_types[0] if len(resolved_market_types) == 1 else None
    return _GroupPlanReleaseState(
        plan_id=plan_id,
        market_type=market_type,
        resolved_plan_ids=resolved_plan_ids,
        resolved_market_types=resolved_market_types,
        release_selection=release_selection,
        contributing_bindings=tuple(contributing_bindings),
        snapshot_pairs=snapshot_pairs,
    )


def _build_no_route_response(
    parsed: _GroupPlanQuery,
    managed_addresses: Any,
    release_state: _GroupPlanReleaseState,
    specialty_filter: Any,
) -> Any:
    is_canonical_release_resolved = release_state.release_selection is not None
    reason_text = (
        "published plan release has no in-network provider binding"
        if is_canonical_release_resolved
        else "no complete published serving revision for this plan_release_id"
        if parsed.plan_release_id
        else "no published serving snapshot for this plan_id + market_type"
    )
    no_route_by_field: dict[str, Any] = {
        "ok": True,
        "plan_id": release_state.plan_id,
        "market_type": release_state.market_type,
        "plan_ids": release_state.resolved_plan_ids,
        "plan_market_types": release_state.resolved_market_types,
        "plan_release_id": parsed.plan_release_id or None,
        "snapshot_id": None,
        "snapshots": [],
        "resolved": is_canonical_release_resolved,
        "result_state": ("no_matching_providers" if is_canonical_release_resolved else "no_snapshot_for_plan"),
        "reason": reason_text,
        "providers": {"count": 0, "items": [], "next_cursor": None},
        "provider_sex_code": parsed.provider_sex_code,
        "taxonomy_filter": specialty_filter.response_payload(),
        "specialty_warning": None,
        "exhausted": True,
        "query": {"status": ("no_match" if is_canonical_release_resolved else "no_route")},
    }
    if managed_addresses is not None and parsed.is_count_requested:
        no_route_by_field["providers"].update(total_distinct=0, total=0)
    if release_state.release_selection is not None:
        annotate_plan_release_response(
            no_route_by_field,
            release_state.release_selection,
            contributing_bindings=release_state.contributing_bindings,
        )
    return response.json(no_route_by_field)


def _validate_release_binding_scope(
    release_binding_by_snapshot: Mapping[tuple[str, str], Any],
    pair_source_key: str,
    pair_snapshot_id: str,
    pair_tables: Any,
) -> tuple[str | None, str | None]:
    release_binding = release_binding_by_snapshot.get((pair_source_key, pair_snapshot_id))
    if release_binding is None:
        raise PTG2ManifestArtifactError("canonical plan release is missing a frozen network binding")
    if not is_release_binding_serving_scope_exact(pair_tables, release_binding):
        raise PTG2ManifestArtifactError(
            "canonical plan release binding does not match the snapshot's attested plan, market, and source scope"
        )
    return release_binding.plan_id, release_binding.plan_market_type


@dataclass(frozen=True)
class _GroupPlanMemberPage:
    provider_npis: list[int]
    total_distinct: int | None
    is_exact_count: bool


def _append_snapshot_entry(
    pair_source_key: str,
    pair_snapshot_id: str,
    pair_tables: Any,
    release_state: _GroupPlanReleaseState,
    release_binding_by_snapshot: Mapping[tuple[str, str], Any],
    deps: GroupPlanDeps,
) -> tuple[dict[str, Any], int | None, str | None]:
    pair_plan_id = release_state.plan_id
    pair_market_type = release_state.market_type
    if release_state.release_selection is not None:
        pair_plan_id, pair_market_type = _validate_release_binding_scope(
            release_binding_by_snapshot,
            pair_source_key,
            pair_snapshot_id,
            pair_tables,
        )
    pair_snapshot_key = (
        int(pair_tables.shared_snapshot_key)
        if pair_tables.uses_shared_blocks and pair_tables.shared_snapshot_key is not None
        else None
    )
    snapshot_entry = {
        "source_key": pair_source_key,
        "snapshot_id": pair_snapshot_id,
        "plan_id": pair_plan_id,
        "plan_market_type": pair_market_type,
        "enumerated": pair_snapshot_key is not None,
    }
    scope_table = (
        deps.ptg2_npi_scope_table(pair_tables, schema_name=deps.schema) if pair_snapshot_key is not None else None
    )
    return snapshot_entry, pair_snapshot_key, scope_table


async def _collect_shared_snapshot_tables(
    session: Any,
    release_state: _GroupPlanReleaseState,
    managed_addresses: Any,
    deps: GroupPlanDeps,
) -> _SnapshotScopeInfo:
    selected_source_key, snapshot_id = release_state.snapshot_pairs[0]
    snapshots: list[dict[str, Any]] = []
    shared_snapshot_keys: list[int] = []
    npi_scope_table_by_key: dict[int, str] = {}
    release_selection = release_state.release_selection
    release_binding_by_snapshot = {
        (binding.source_key, binding.snapshot_id): binding
        for binding in (release_selection.in_network_bindings if release_selection is not None else ())
    }
    for pair_source_key, pair_snapshot_id in release_state.snapshot_pairs:
        pair_tables = (
            release_selection.serving_tables_for_snapshot(pair_snapshot_id)
            if managed_addresses is not None and release_selection is not None
            else await deps.snapshot_serving_tables(session, pair_snapshot_id)
        )
        snapshot_entry, pair_snapshot_key, scope_table = _append_snapshot_entry(
            pair_source_key,
            pair_snapshot_id,
            pair_tables,
            release_state,
            release_binding_by_snapshot,
            deps,
        )
        snapshots.append(snapshot_entry)
        if pair_snapshot_key is not None and scope_table is not None:
            shared_snapshot_keys.append(pair_snapshot_key)
            npi_scope_table_by_key[pair_snapshot_key] = scope_table
    if len(shared_snapshot_keys) != len(release_state.snapshot_pairs):
        raise RuntimeError("published plan snapshot is not bound to strict shared-block V3 storage")
    npi_scope_tables = tuple(sorted(set(npi_scope_table_by_key.values())))
    group_member_table = (
        "("
        + " UNION ALL ".join(
            f"SELECT npi FROM {table_name} WHERE snapshot_key = ANY(:snapshot_keys)" for table_name in npi_scope_tables
        )
        + ")"
    )
    return _SnapshotScopeInfo(
        selected_source_key=selected_source_key,
        snapshot_id=snapshot_id,
        snapshots=snapshots,
        shared_snapshot_keys=shared_snapshot_keys,
        npi_scope_table_by_key=npi_scope_table_by_key,
        group_member_table=group_member_table,
    )


async def _resolve_address_context(
    session: Any,
    parsed: _GroupPlanQuery,
    managed_addresses: Any,
    deps: GroupPlanDeps,
) -> _GroupPlanAddressContext:
    has_location_filter = bool(parsed.city or parsed.state or parsed.zip5 or parsed.minimum_sources)
    address_table = f"{deps.schema}.npi_address"
    uses_unified_addresses = False
    supports_array_coverage = False
    supports_plan_bridge = False
    policy_params_by_name: dict[str, Any] = {}
    needs_address_scope = has_location_filter or managed_addresses is not None
    if managed_addresses is not None:
        (address_table, uses_unified_addresses, supports_array_coverage, supports_plan_bridge), policy_parameters = (
            managed_addresses
        )
        policy_params_by_name = dict(policy_parameters)
    elif has_location_filter:
        (
            address_table,
            uses_unified_addresses,
            supports_array_coverage,
            supports_plan_bridge,
        ) = await deps.group_plan_provider_address_source(session)
    address_types = GROUP_PLAN_UNIFIED_ADDRESS_TYPES if uses_unified_addresses else GROUP_PLAN_LEGACY_ADDRESS_TYPES
    state_expr = (
        "UPPER(COALESCE(addr.state_code, addr.state_name, ''))"
        if uses_unified_addresses
        else "UPPER(COALESCE(addr.state_name, ''))"
    )
    zip_any_clause = (
        "(COALESCE(addr.zip5, LEFT(COALESCE(addr.postal_code, ''), 5)) = ANY(:location_zips) "
        "AND (addr.zip5 = ANY(:location_zips) OR addr.zip5 IS NULL))"
        if uses_unified_addresses
        else "LEFT(COALESCE(addr.postal_code, ''), 5) = ANY(:location_zips)"
    )
    return _GroupPlanAddressContext(
        address_table=address_table,
        uses_unified_addresses=uses_unified_addresses,
        supports_array_coverage=supports_array_coverage,
        supports_plan_bridge=supports_plan_bridge,
        needs_address_scope=needs_address_scope,
        has_location_filter=has_location_filter,
        has_managed_addresses=managed_addresses is not None,
        address_types=address_types,
        state_expr=state_expr,
        zip_any_clause=zip_any_clause,
        policy_params_by_name=policy_params_by_name,
    )


async def _resolve_location_zips(
    session: Any,
    parsed: _GroupPlanQuery,
    deps: GroupPlanDeps,
) -> list[str]:
    if not parsed.zip5:
        return []
    if parsed.zip_radius_miles > 0:
        radius_entries = await deps.zip_radius_rows(
            session,
            zip5=parsed.zip5,
            radius_miles=parsed.zip_radius_miles,
            state_hint=parsed.state or None,
        )
        return sorted(
            {str(radius_entry.get("zip5")) for radius_entry in radius_entries if radius_entry.get("zip5")}
            | {parsed.zip5}
        )
    return [parsed.zip5]


def _build_location_clauses(
    parsed: _GroupPlanQuery,
    address_context: _GroupPlanAddressContext,
    location_zips: list[str],
    params_by_name: dict[str, Any],
    base_clause: str,
    deps: GroupPlanDeps,
) -> list[str]:
    clauses = [base_clause]
    if parsed.minimum_sources:
        clauses.append(
            address_source_filter_sql(
                "addr",
                parsed.minimum_sources,
                has_source_count=address_context.uses_unified_addresses,
            )
        )
        params_by_name["min_address_sources"] = parsed.minimum_sources
    if not parsed.include_mail_addresses:
        type_sql = deps.group_plan_provider_address_type_sql(address_context.address_types)
        clauses.append(f"addr.type IN ({type_sql})")
    if parsed.city:
        params_by_name["location_city"] = parsed.city
        clauses.append("LOWER(COALESCE(addr.city_name, '')) = :location_city")
    if parsed.state:
        params_by_name["location_state"] = parsed.state
        clauses.append(f"{address_context.state_expr} = :location_state")
    if location_zips:
        params_by_name["location_zips"] = location_zips
        clauses.append(address_context.zip_any_clause)
    return clauses


def _build_local_candidate_cte(
    address_context: _GroupPlanAddressContext,
    location_clauses: list[str],
    specialty_filter: Any,
    provider_sex_code: str | None,
    query_params_by_name: dict[str, Any],
    schema: str,
) -> str:
    candidate_taxonomy_predicate = provider_specialty_taxonomy_exists_sql(
        "addr.npi",
        query_params_by_name,
        "cand_provider_specialty",
        specialty_filter,
    )
    candidate_clauses = [clause for clause in location_clauses if clause != "addr.npi = gm.npi"]
    if address_context.uses_unified_addresses and specialty_filter.taxonomy_codes:
        taxonomy_code_keys: list[str] = []
        for idx, taxonomy_code in enumerate(specialty_filter.taxonomy_codes):
            param_key = f"cand_array_taxonomy_code_{idx}"
            query_params_by_name[param_key] = str(taxonomy_code or "").upper()
            taxonomy_code_keys.append(f":{param_key}")
        candidate_clauses.append(
            "addr.taxonomy_array && ("
            "SELECT ARRAY_AGG(int_code) FROM mrf.nucc_taxonomy "
            f"WHERE code IN ({', '.join(taxonomy_code_keys)}))"
        )
    if candidate_taxonomy_predicate:
        candidate_clauses.append(candidate_taxonomy_predicate)
    candidate_provider_sex_predicate = provider_sex_exists_sql(
        "addr.npi",
        query_params_by_name,
        "group_candidate_sex",
        provider_sex_code,
        schema=schema,
    )
    if candidate_provider_sex_predicate:
        candidate_clauses.append(candidate_provider_sex_predicate)
    candidate_where = "\n                      AND ".join(candidate_clauses)
    return f"""WITH local_provider_npis AS MATERIALIZED (
                SELECT DISTINCT addr.npi
                  FROM {address_context.address_table} addr
                 WHERE {candidate_where}
            )
            """


async def _load_exact_member_count(
    session: Any,
    group_member_table: str,
    candidate_cte: str,
    exact_zip_count_sql: str | None,
    filter_sql: str,
    query_params_by_name: Mapping[str, Any],
    *,
    use_local_candidates: bool,
) -> int:
    if use_local_candidates:
        count_sql = f"""
                {candidate_cte}SELECT COUNT(DISTINCT gm.npi)
                  FROM {group_member_table} gm
                  JOIN local_provider_npis local ON local.npi = gm.npi
                 WHERE gm.npi BETWEEN :npi_min AND :npi_max
                """
    elif exact_zip_count_sql is not None:
        count_sql = exact_zip_count_sql
    else:
        count_sql = f"""
                SELECT COUNT(DISTINCT gm.npi)
                 FROM {group_member_table} gm
                 WHERE gm.npi BETWEEN :npi_min AND :npi_max{filter_sql}
                """
    return int((await session.execute(text(count_sql), query_params_by_name)).scalar() or 0)


def _shape_provider_address_entry(
    address_entry: Mapping[str, Any],
    *,
    uses_unified_addresses: bool,
) -> dict[str, Any]:
    provider_address_by_field: dict[str, Any] = {
        "type": address_entry.get("type"),
        "first_line": address_entry.get("first_line"),
        "second_line": address_entry.get("second_line"),
        "city": address_entry.get("city_name"),
        "state": address_entry.get("state_name"),
        "postal_code": address_entry.get("postal_code"),
        "zip5": address_entry.get("zip5") or str(address_entry.get("postal_code") or "")[:5] or None,
        "phone_number": address_entry.get("phone_number"),
    }
    if uses_unified_addresses:
        provider_address_by_field["address_precision"] = address_entry.get("address_precision")
        provider_address_by_field["plan_coverage_match"] = bool(address_entry.get("plan_coverage_match"))
    return provider_address_by_field


def _build_provider_address_sql(
    address_context: _GroupPlanAddressContext,
    address_where: str,
    deps: GroupPlanDeps,
) -> str:
    coverage_match_sql = deps.group_plan_provider_coverage_match_sql(
        "addr",
        array_coverage_supported=address_context.supports_array_coverage,
        plan_bridge_supported=address_context.supports_plan_bridge,
    )
    uses_unified = address_context.uses_unified_addresses
    state_select_sql = (
        "COALESCE(addr.state_code, addr.state_name) AS state_name" if uses_unified else "addr.state_name AS state_name"
    )
    zip5_select_sql = (
        "COALESCE(addr.zip5, LEFT(COALESCE(addr.postal_code, ''), 5)) AS zip5"
        if uses_unified
        else "LEFT(COALESCE(addr.postal_code, ''), 5) AS zip5"
    )
    phone_select_sql = (
        "COALESCE(addr.phone_number, addr.telephone_number) AS phone_number"
        if uses_unified
        else "addr.phone_number AS phone_number"
    )
    precision_select_sql = (
        "addr.address_precision AS address_precision," if uses_unified else "NULL::varchar AS address_precision,"
    )
    type_rank_sql = (
        "CASE addr.type WHEN 'practice' THEN 0 WHEN 'site' THEN 1 WHEN 'primary' THEN 2 WHEN 'secondary' THEN 3 ELSE 4 END"
        if uses_unified
        else "CASE addr.type WHEN 'primary' THEN 0 WHEN 'secondary' THEN 1 ELSE 2 END"
    )
    return f"""
                SELECT addr.npi,
                       addr.type,
                       addr.first_line,
                       addr.second_line,
                       addr.city_name,
                       {state_select_sql},
                       addr.postal_code,
                       {zip5_select_sql},
                       {phone_select_sql},
                       {precision_select_sql}
                       {coverage_match_sql} AS plan_coverage_match
                  FROM {address_context.address_table} addr
                 WHERE {address_where}
                 ORDER BY addr.npi,
                          CASE WHEN {coverage_match_sql} THEN 0 ELSE 1 END,
                          {type_rank_sql},
                          addr.postal_code,
                          addr.first_line
                """


async def _load_provider_addresses(
    session: Any,
    provider_npis: list[int],
    parsed: _GroupPlanQuery,
    address_context: _GroupPlanAddressContext,
    location_zips: list[str],
    plan_ids: list[str],
    deps: GroupPlanDeps,
) -> dict[int, list[dict[str, Any]]]:
    address_params_by_name: dict[str, Any] = {
        "npis": provider_npis,
        "plan_ids": plan_ids,
        **address_context.policy_params_by_name,
    }
    address_clauses = _build_location_clauses(
        parsed,
        address_context,
        location_zips,
        address_params_by_name,
        "addr.npi = ANY(:npis)",
        deps,
    )
    address_sql = _build_provider_address_sql(
        address_context,
        "\n                   AND ".join(address_clauses),
        deps,
    )
    fetched_addresses = (await session.execute(text(address_sql), address_params_by_name)).mappings().all()
    addresses_by_npi: dict[int, list[dict[str, Any]]] = {}
    for fetched_address in fetched_addresses:
        shaped = _shape_provider_address_entry(
            fetched_address,
            uses_unified_addresses=address_context.uses_unified_addresses,
        )
        addresses_by_npi.setdefault(int(fetched_address["npi"]), []).append(shaped)
    return addresses_by_npi


async def _enrich_group_plan_providers(
    session: Any,
    provider_entries: list[dict[str, Any]],
    provider_npis: list[int],
    npi_data_table: Any,
) -> None:
    enrich_records = (
        await session.execute(
            select(
                npi_data_table.c.npi,
                npi_data_table.c.provider_first_name,
                npi_data_table.c.provider_last_name,
                npi_data_table.c.provider_organization_name,
                npi_data_table.c.provider_credential_text,
                npi_data_table.c.entity_type_code,
                npi_data_table.c.provider_sex_code,
            ).where(any_bigint_filter(npi_data_table.c.npi, provider_npis, "provider_npis")),
        )
    ).fetchall()
    npi_by_code = {int(enrichment_entry.npi): enrichment_entry for enrichment_entry in enrich_records}
    for provider_entry in provider_entries:
        npi_entry = npi_by_code.get(provider_entry["npi"])
        if npi_entry is None:
            continue
        person = " ".join(
            name_part for name_part in [npi_entry.provider_first_name, npi_entry.provider_last_name] if name_part
        )
        provider_entry["name"] = person or (npi_entry.provider_organization_name or None)
        provider_entry["credential"] = npi_entry.provider_credential_text
        provider_entry["entity_type_code"] = npi_entry.entity_type_code
        provider_entry["provider_sex_code"] = npi_entry.provider_sex_code


def _build_location_filter_summary(
    parsed: _GroupPlanQuery,
    release_state: _GroupPlanReleaseState,
    address_context: _GroupPlanAddressContext,
    location_zips: list[str],
    *,
    is_exact_count: bool,
) -> dict[str, Any]:
    address_source_label = (
        "unified"
        if address_context.needs_address_scope and address_context.uses_unified_addresses
        else ("npi" if address_context.needs_address_scope else None)
    )
    address_types_list = (
        list(address_context.address_types)
        if address_context.needs_address_scope and not parsed.include_mail_addresses
        else None
    )
    return {
        "requested": address_context.has_location_filter,
        "city": parsed.city or None,
        "state": parsed.state or None,
        "zip5": parsed.zip5 or None,
        "zip_radius_miles": parsed.zip_radius_miles if parsed.zip5 else None,
        "zips_considered": len(location_zips) if location_zips else None,
        "include_mail_addresses": parsed.include_mail_addresses,
        "address_source": address_source_label,
        "address_types": address_types_list,
        "count_requested": parsed.is_count_requested,
        "count_exact": is_exact_count,
        "plan_ids_considered": release_state.resolved_plan_ids,
        "plan_market_types_considered": release_state.resolved_market_types,
    }


def _build_group_plan_response(
    parsed: _GroupPlanQuery,
    release_state: _GroupPlanReleaseState,
    snapshot_scope: _SnapshotScopeInfo,
    address_context: _GroupPlanAddressContext,
    specialty_filter: Any,
    location_zips: list[str],
    provider_entries: list[dict[str, Any]],
    member_page: _GroupPlanMemberPage,
) -> Any:
    next_cursor = str(member_page.provider_npis[-1]) if len(member_page.provider_npis) == parsed.limit else None
    response_by_field: dict[str, Any] = {
        "ok": True,
        "result_state": ("matched" if provider_entries else "no_matching_providers"),
        "plan_id": release_state.plan_id,
        "plan_ids": release_state.resolved_plan_ids,
        "plan_release_id": parsed.plan_release_id or None,
        "market_type": release_state.market_type,
        "plan_market_types": release_state.resolved_market_types,
        "snapshot_id": snapshot_scope.snapshot_id,
        "source_key": snapshot_scope.selected_source_key,
        "snapshots": snapshot_scope.snapshots,
        "resolved": True,
        "query": {"status": "matched" if provider_entries else "no_match"},
        "provider_sex_code": parsed.provider_sex_code,
        "taxonomy_filter": specialty_filter.response_payload(),
        "specialty_warning": None,
        "location_filter": _build_location_filter_summary(
            parsed,
            release_state,
            address_context,
            location_zips,
            is_exact_count=member_page.is_exact_count,
        ),
        "providers": {
            "count": len(provider_entries),
            "total_distinct": member_page.total_distinct,
            "total": member_page.total_distinct,
            "items": provider_entries,
            "next_cursor": next_cursor,
        },
        "exhausted": next_cursor is None,
    }
    if release_state.release_selection is not None:
        annotate_plan_release_response(
            response_by_field,
            release_state.release_selection,
            contributing_bindings=release_state.contributing_bindings,
        )
    return response.json(response_by_field)


def _build_group_plan_base_params(
    parsed: _GroupPlanQuery,
    release_state: _GroupPlanReleaseState,
    snapshot_scope: _SnapshotScopeInfo,
    address_context: _GroupPlanAddressContext,
) -> dict[str, Any]:
    plan_id_variants = sorted(
        {
            plan_id_variant
            for resolved_plan_id in release_state.resolved_plan_ids
            for plan_id_variant in ein_plan_id_variants(resolved_plan_id)
        }
    )
    return {
        "cursor_npi": max(parsed.cursor_npi, 0),
        "limit": parsed.limit,
        "npi_min": NPI_MIN,
        "npi_max": NPI_MAX,
        "plan_ids": plan_id_variants,
        "snapshot_keys": sorted(set(snapshot_scope.shared_snapshot_keys)),
        **address_context.policy_params_by_name,
    }


def _group_plan_filter_sql(
    parsed: _GroupPlanQuery,
    address_context: _GroupPlanAddressContext,
    specialty_filter: Any,
    location_clauses: list[str],
    query_params_by_name: dict[str, Any],
    schema: str,
) -> str:
    taxonomy_predicate = (
        provider_specialty_taxonomy_exists_sql(
            "gm.npi",
            query_params_by_name,
            "group_provider_specialty",
            specialty_filter,
        )
        if specialty_filter.is_active
        else ""
    )
    taxonomy_where = f"\n               AND {taxonomy_predicate}" if taxonomy_predicate else ""
    provider_sex_predicate = provider_sex_exists_sql(
        "gm.npi",
        query_params_by_name,
        "group_provider_sex",
        parsed.provider_sex_code,
        schema=schema,
    )
    provider_sex_where = f"\n               AND {provider_sex_predicate}" if provider_sex_predicate else ""
    location_where = ""
    if address_context.needs_address_scope:
        joined_clauses = "\n                      AND ".join(location_clauses)
        location_predicate = f"""EXISTS (
                    SELECT 1
                      FROM {address_context.address_table} addr
                     WHERE {joined_clauses}
                )"""
        location_where = f"\n               AND {location_predicate}"
    return taxonomy_where + provider_sex_where + location_where


def _plan_member_query_flags(
    parsed: _GroupPlanQuery,
    address_context: _GroupPlanAddressContext,
    specialty_filter: Any,
    location_zips: list[str],
) -> tuple[bool, bool, bool]:
    use_local_candidates = bool(specialty_filter.is_active and location_zips)
    use_exact_zip_count = (
        parsed.is_count_requested
        and parsed.zip5 is not None
        and parsed.zip_radius_miles == 0
        and address_context.uses_unified_addresses
        and not address_context.has_managed_addresses
        and not parsed.include_mail_addresses
        and not use_local_candidates
    )
    should_skip_exact_count = bool(
        address_context.has_location_filter
        and address_context.uses_unified_addresses
        and not use_local_candidates
        and not use_exact_zip_count
        and not address_context.has_managed_addresses
    )
    return use_local_candidates, use_exact_zip_count, should_skip_exact_count


async def _fetch_group_plan_members(
    session: Any,
    parsed: _GroupPlanQuery,
    snapshot_scope: _SnapshotScopeInfo,
    address_context: _GroupPlanAddressContext,
    specialty_filter: Any,
    location_zips: list[str],
    query_params_by_name: dict[str, Any],
    deps: GroupPlanDeps,
) -> _GroupPlanMemberPage:
    location_clauses = _build_location_clauses(
        parsed, address_context, location_zips, query_params_by_name, "addr.npi = gm.npi", deps
    )
    filter_sql = _group_plan_filter_sql(
        parsed, address_context, specialty_filter, location_clauses, query_params_by_name, deps.schema
    )
    use_local_candidates, use_exact_zip_count, should_skip_exact_count = _plan_member_query_flags(
        parsed, address_context, specialty_filter, location_zips
    )
    candidate_cte = (
        _build_local_candidate_cte(
            address_context,
            location_clauses,
            specialty_filter,
            parsed.provider_sex_code,
            query_params_by_name,
            deps.schema,
        )
        if use_local_candidates or use_exact_zip_count
        else ""
    )
    provider_sql, exact_zip_count_sql = group_plan_member_queries(
        snapshot_scope.npi_scope_table_by_key,
        query_params_by_name,
        candidate_cte,
        exact_zip_count=use_exact_zip_count,
        local_candidates=use_local_candidates,
        filter_sql=filter_sql,
    )
    member_records = (await session.execute(text(provider_sql), query_params_by_name)).fetchall()
    provider_npis = [int(member_entry.npi) for member_entry in member_records if member_entry.npi is not None]
    total_distinct: int | None = None
    if parsed.is_count_requested and not should_skip_exact_count:
        total_distinct = await _load_exact_member_count(
            session,
            snapshot_scope.group_member_table,
            candidate_cte,
            exact_zip_count_sql,
            filter_sql,
            query_params_by_name,
            use_local_candidates=use_local_candidates,
        )
    return _GroupPlanMemberPage(
        provider_npis=provider_npis,
        total_distinct=total_distinct,
        is_exact_count=parsed.is_count_requested and not should_skip_exact_count,
    )


async def _hydrate_group_plan_entries(
    session: Any,
    provider_npis: list[int],
    parsed: _GroupPlanQuery,
    address_context: _GroupPlanAddressContext,
    location_zips: list[str],
    plan_ids: list[str],
    deps: GroupPlanDeps,
) -> list[dict[str, Any]]:
    provider_entries: list[dict[str, Any]] = [{"npi": provider_npi} for provider_npi in provider_npis]
    addresses_by_npi: dict[int, list[dict[str, Any]]] = {}
    if address_context.needs_address_scope and provider_npis:
        addresses_by_npi = await _load_provider_addresses(
            session, provider_npis, parsed, address_context, location_zips, plan_ids, deps
        )
    if parsed.include_enrichment and provider_npis:
        await _enrich_group_plan_providers(session, provider_entries, provider_npis, deps.npi_data_table)
    for provider_entry in provider_entries:
        matched_addresses = addresses_by_npi.get(provider_entry["npi"])
        if matched_addresses:
            provider_entry["addresses"] = matched_addresses
            provider_entry["address"] = matched_addresses[0]
    return provider_entries


async def execute_group_plan_providers(
    request: Any,
    args: Mapping[str, Any],
    raw_query_by_name: Mapping[str, Any],
    minimum_sources: int | None,
    *,
    deps: GroupPlanDeps,
) -> Any:
    """Enumerate distinct plan providers across admitted sources, keyset-paginated by NPI."""
    session = get_session(request)
    managed_addresses = group_plan_address_source(deps.schema)
    parsed = _parse_group_plan_query(args, raw_query_by_name, minimum_sources)
    specialty_filter = await deps.resolve_ptg_specialty_or_raise(session, args)
    release_state = await _resolve_group_plan_snapshots(session, parsed, deps)
    if not release_state.snapshot_pairs:
        return _build_no_route_response(parsed, managed_addresses, release_state, specialty_filter)
    snapshot_scope = await _collect_shared_snapshot_tables(session, release_state, managed_addresses, deps)
    address_context = await _resolve_address_context(session, parsed, managed_addresses, deps)
    query_params_by_name = _build_group_plan_base_params(parsed, release_state, snapshot_scope, address_context)
    location_zips = await _resolve_location_zips(session, parsed, deps)
    member_page = await _fetch_group_plan_members(
        session, parsed, snapshot_scope, address_context, specialty_filter, location_zips, query_params_by_name, deps
    )
    provider_entries = await _hydrate_group_plan_entries(
        session,
        member_page.provider_npis,
        parsed,
        address_context,
        location_zips,
        query_params_by_name["plan_ids"],
        deps,
    )
    return _build_group_plan_response(
        parsed,
        release_state,
        snapshot_scope,
        address_context,
        specialty_filter,
        location_zips,
        provider_entries,
        member_page,
    )

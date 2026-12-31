# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Multi-snapshot and plan-release index search entrypoints and table caches."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from typing import Any

from sqlalchemy import text

from api.endpoint.pagination import PaginationParams
from api.network_address_scope import current_network_address_scope
from api.plan_pricing_em_distance import search_plan_pricing_em_distance
from api.plan_pricing_projection import (
    PlanPricingProjectionUnavailable,
    search_plan_pricing_projection,
)
from api.plan_pricing_projection_contract import FACTORIZED_PROJECTION_CONTRACTS as PLAN_PRICING_FACTORIZED_CONTRACTS
from api.plan_pricing_projection_contract import LEGACY_PROJECTION_CONTRACT as LEGACY_PLAN_PRICING_PROJECTION_CONTRACT
from api.plan_release_serving import (
    PlanReleaseServingSelection,
    PlanReleaseSnapshotBinding,
    annotate_plan_release_response,
    binding_query_args,
    has_conflicting_release_selectors,
    prepare_plan_release_bindings,
    resolve_plan_release_serving,
    validate_plan_release_serving_tables,
)
from api.pricing_address_source_filter import normalize_address_source_order
from api.provider_service_source_policy import admitted_plan_release_bindings
from api.ptg2_candidate_audit import (
    PTG2CandidateAuditAccess,
    candidate_audit_access_from_args,
)
from api.ptg2_code_details import _enrich_ptg2_code_details
from api.ptg2_response import (
    _is_request_flag_enabled,
    _shape_ptg2_response,
)
from api.ptg2_serving_utils import _row_mapping
from api.ptg2_serving_utils import has_location_filter as _has_location_filter
from api.ptg2_snapshot import (
    current_network_snapshots_for_plan,
    resolve_current_ptg2_snapshot_id,
)
from api.ptg2_tables import (
    read_serving_tables,
    snapshot_serving_tables,
)
from api.ptg2_types import PTG2ServingTables
from api.ptg_membership_distance import _has_exact_network_totals
from api.ptg_serving.address.models import (
    _PTG2_NETWORK_SERVING_TABLES_CACHE,
    _PTG2_NETWORK_SERVING_TABLES_CACHE_MAX_ENTRIES,
    _PTG2_NETWORK_SERVING_TABLES_REVALIDATION_SQL,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.rate_merging import _sort_ptg2_manifest_provider_items
from api.ptg_serving.manifests.scope import (
    _append_reported_code_system_filter,
    _append_reported_code_value_filter,
    _ptg2_reported_code_lookup_values,
    _require_strict_shared_v3,
    _required_shared_snapshot_key,
    _shared_v3_code_scope_sql,
    _shared_v3_code_table,
)
from api.ptg_serving.search.factorized_cards import (
    _search_factorized_plan_release_cards,
    _uses_factorized_release_cards,
)
from api.ptg_serving.search.manifest_response import (
    _plan_release_no_match_response,
    _plan_release_response_or_no_match,
    _ptg2_manifest_plan_code_values,
)
from api.ptg_serving.search.manifest_search import search_ptg2_serving_table
from process.ptg_parts.ptg2_candidate_attestation import PTG2_CANDIDATE_ATTESTATION_SUPPORTED_CONTRACTS
from process.ptg_parts.ptg2_shared_blocks import PTG2_V3_SHARED_GENERATION
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_SHARED_GENERATION


async def _has_ptg2_table_plan_code(
    session,
    serving_tables: PTG2ServingTables,
    *,
    requested_plan: str,
    requested_system: str | None,
    requested_code: str,
    plan_market_type: str = "",
) -> bool:
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    scope_join_sql, code_filters, query_params_by_name, _ = serving_override(
        "_shared_v3_code_scope_sql", _shared_v3_code_scope_sql
    )(
        serving_tables,
        requested_plan=requested_plan,
        plan_market_type=plan_market_type,
    )
    code_filters.append("code_metadata.snapshot_key = :shared_snapshot_key")
    query_params_by_name["shared_snapshot_key"] = serving_override(
        "_required_shared_snapshot_key", _required_shared_snapshot_key
    )(serving_tables)
    _append_reported_code_value_filter(
        code_filters,
        query_params_by_name,
        column="code_metadata.reported_code",
        param_name="reported_code",
        values=_ptg2_reported_code_lookup_values(requested_system, requested_code),
    )
    _append_reported_code_system_filter(
        code_filters,
        query_params_by_name,
        column="code_metadata.reported_code_system",
        code_system=requested_system,
    )
    exists_result = await session.execute(
        text(
            f"""
            SELECT EXISTS (
                SELECT 1
                FROM {serving_override("_shared_v3_code_table", _shared_v3_code_table)(serving_tables)} code_metadata
                {scope_join_sql}
                WHERE {" AND ".join(code_filters)}
                LIMIT 1
            )
            """
        ),
        query_params_by_name,
    )
    return bool(exists_result.scalar())


async def _has_snapshot_plan_code(
    session,
    snapshot_id: str,
    args: dict[str, Any],
    *,
    serving_tables: PTG2ServingTables | None = None,
) -> bool:
    """Fail closed when a bound shared snapshot cannot prove a requested route."""

    requested = serving_override("_ptg2_manifest_plan_code_values", _ptg2_manifest_plan_code_values)(args)
    if requested is None:
        return True
    requested_plan, requested_system, requested_code = requested
    tables = await serving_override("read_serving_tables", read_serving_tables)(
        session,
        snapshot_id,
        serving_tables=serving_tables,
        candidate_audit_access=candidate_audit_access_from_args(args),
    )
    return await serving_override("_has_ptg2_table_plan_code", _has_ptg2_table_plan_code)(
        session,
        tables,
        requested_plan=requested_plan,
        requested_system=requested_system,
        requested_code=requested_code,
        plan_market_type=args.get("plan_market_type") or args.get("market_type") or "",
    )


async def _search_one_ptg2_snapshot(
    session,
    snapshot_id: str,
    args: dict[str, Any],
    pagination,
    *,
    serving_tables: PTG2ServingTables | None = None,
) -> dict[str, Any] | None:
    db_payload = await serving_override("search_ptg2_serving_table", search_ptg2_serving_table)(
        session,
        snapshot_id,
        args,
        pagination,
        serving_tables=serving_tables,
    )
    if db_payload is not None:
        db_payload = await serving_override("_enrich_ptg2_code_details", _enrich_ptg2_code_details)(
            session, db_payload, args
        )
        return serving_override("_shape_ptg2_response", _shape_ptg2_response)(db_payload, args)
    return None


async def _search_candidate_ptg2_snapshot(
    session,
    args: dict[str, Any],
    pagination,
    *,
    explicit_snapshot: str,
    explicit_source: str,
    candidate_audit_access: PTG2CandidateAuditAccess,
) -> dict[str, Any] | None:
    """Search one validated candidate without resolving its descriptor twice."""

    requested_plan_id = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    requested_market_type = str(args.get("plan_market_type") or args.get("market_type") or "").strip()
    if not candidate_audit_access.is_match(
        snapshot_id=explicit_snapshot,
        source_key=explicit_source,
        plan_id=requested_plan_id,
        plan_market_type=requested_market_type,
    ):
        return None
    serving_tables = await serving_override("snapshot_serving_tables", snapshot_serving_tables)(
        session,
        candidate_audit_access.snapshot_id,
        candidate_audit_access=candidate_audit_access,
    )
    return await serving_override("_search_one_ptg2_snapshot", _search_one_ptg2_snapshot)(
        session,
        candidate_audit_access.snapshot_id,
        args,
        pagination,
        serving_tables=serving_tables,
    )


def _cache_network_serving_tables(serving_tables: PTG2ServingTables) -> None:
    """Remember immutable sealed metadata after its strict database validation."""

    if serving_tables.physical_binding is not None:
        return
    tables_cache = serving_override("_PTG2_NETWORK_SERVING_TABLES_CACHE", _PTG2_NETWORK_SERVING_TABLES_CACHE)
    max_entries = serving_override(
        "_PTG2_NETWORK_SERVING_TABLES_CACHE_MAX_ENTRIES", _PTG2_NETWORK_SERVING_TABLES_CACHE_MAX_ENTRIES
    )
    snapshot_id = str(serving_tables.snapshot_id)
    tables_cache[snapshot_id] = serving_tables
    tables_cache.move_to_end(snapshot_id)
    while len(tables_cache) > max_entries:
        tables_cache.popitem(last=False)


def _is_network_serving_tables_current(
    serving_tables: PTG2ServingTables,
    row_fields: Mapping[str, Any],
) -> bool:
    """Match a cached descriptor to its current published/sealed database chain."""

    if serving_tables.physical_binding is not None or row_fields.get("has_local_physical_binding"):
        return False
    try:
        snapshot_key = int(row_fields["snapshot_key"])
        layout_snapshot_key = int(row_fields["layout_snapshot_key"])
        layout_code_count = int(row_fields["layout_code_count"])
        layout_source_count = int(row_fields["layout_source_count"])
    except KeyError, TypeError, ValueError:
        return False
    audit_sample = serving_tables.audit_sample or {}
    source_set = serving_tables.source_set or {}
    return (
        snapshot_key == serving_tables.shared_snapshot_key
        and str(row_fields.get("storage_generation") or "").strip().lower()
        == str(serving_tables.storage_generation or "").strip().lower()
        and layout_snapshot_key == serving_tables.shared_snapshot_key
        and layout_code_count == serving_tables.code_count
        and layout_source_count == serving_tables.source_count
        and str(row_fields.get("snapshot_coverage_scope_id") or "") == serving_tables.coverage_scope_id
        and str(row_fields.get("layout_coverage_scope_id") or "") == serving_tables.coverage_scope_id
        and str(row_fields.get("attested_coverage_scope_id") or "") == serving_tables.coverage_scope_id
        and str(row_fields.get("snapshot_plan_id") or "").strip() == serving_tables.plan_id
        and str(row_fields.get("snapshot_plan_market_type") or "").strip() == serving_tables.plan_market_type
        and str(row_fields.get("attested_source_key") or "").strip() == serving_tables.source_key
        and str(row_fields.get("attested_audit_sample_digest") or "") == str(audit_sample.get("sample_digest") or "")
        and str(row_fields.get("attested_source_set_digest") or "")
        == str(source_set.get("raw_container_sha256_digest") or "")
    )


async def _is_cached_network_serving_tables_current(
    session,
    serving_tables_by_snapshot_id: Mapping[str, PTG2ServingTables],
) -> bool:
    """Revalidate cached immutable metadata in one live database round trip."""

    snapshot_ids = tuple(serving_tables_by_snapshot_id)
    if not snapshot_ids:
        return True
    validation_result = await session.execute(
        text(_PTG2_NETWORK_SERVING_TABLES_REVALIDATION_SQL),
        {
            "snapshot_ids": list(snapshot_ids),
            "storage_generations": [
                PTG2_V3_SHARED_GENERATION,
                PTG2_V4_SHARED_GENERATION,
            ],
            "attestation_contracts": list(PTG2_CANDIDATE_ATTESTATION_SUPPORTED_CONTRACTS),
        },
    )
    validated_snapshot_ids: set[str] = set()
    for validation_row in validation_result:
        row_fields = _row_mapping(validation_row)
        snapshot_id = str(row_fields.get("snapshot_id") or "")
        serving_tables = serving_tables_by_snapshot_id.get(snapshot_id)
        if serving_tables is None or not _is_network_serving_tables_current(
            serving_tables,
            row_fields,
        ):
            return False
        validated_snapshot_ids.add(snapshot_id)
    return validated_snapshot_ids == set(snapshot_ids)


async def _network_tables_by_snapshot_id(
    session,
    network_snapshots: Sequence[tuple[str, str]],
) -> dict[str, PTG2ServingTables]:
    """Load or cheaply revalidate every published network snapshot descriptor."""

    tables_cache = serving_override("_PTG2_NETWORK_SERVING_TABLES_CACHE", _PTG2_NETWORK_SERVING_TABLES_CACHE)
    snapshot_ids = tuple(dict.fromkeys(str(snapshot_id) for _, snapshot_id in network_snapshots))
    cached_tables_by_snapshot_id = {
        snapshot_id: tables_cache[snapshot_id] for snapshot_id in snapshot_ids if snapshot_id in tables_cache
    }
    cache_is_current = await serving_override(
        "_is_cached_network_serving_tables_current", _is_cached_network_serving_tables_current
    )(session, cached_tables_by_snapshot_id)
    if not cache_is_current:
        for snapshot_id in cached_tables_by_snapshot_id:
            tables_cache.pop(snapshot_id, None)
        cached_tables_by_snapshot_id.clear()
    snapshot_tables_fn = serving_override("snapshot_serving_tables", snapshot_serving_tables)
    for snapshot_id in snapshot_ids:
        if snapshot_id in cached_tables_by_snapshot_id:
            tables_cache.move_to_end(snapshot_id)
            continue
        serving_tables = await snapshot_tables_fn(session, snapshot_id)
        cached_tables_by_snapshot_id[snapshot_id] = serving_tables
        _cache_network_serving_tables(serving_tables)
    return cached_tables_by_snapshot_id


async def _search_multi_ptg2_snapshots(
    session,
    network_snapshots: list[tuple[str, str]],
    args: dict[str, Any],
    pagination,
    *,
    release_selection: PlanReleaseServingSelection | None = None,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any] | None:
    """Union attributable network rows into one globally ordered plan page."""
    args = normalize_address_source_order(args)
    # Pull enough from each network to fill the requested page after the merge:
    # the global window [offset, offset+limit) could be satisfied entirely by a
    # single network, so fetch (offset+limit) rows from each, merge, then slice.
    fetch_count = max(1, int(pagination.offset) + int(pagination.limit))
    sub_pagination = PaginationParams(
        page=1,
        limit=fetch_count,
        offset=0,
        source=getattr(pagination, "source", "page"),
    )

    network_responses = await serving_override("_read_multi_ptg2_snapshots", _read_multi_ptg2_snapshots)(
        session,
        network_snapshots,
        args,
        sub_pagination,
        release_selection,
        **({"contributing_bindings": contributing_bindings} if contributing_bindings is not None else {}),
    )
    if network_responses is None:
        return None
    (
        combined_provider_items,
        total,
        base_query_by_field,
        matched_networks,
    ) = _combine_ptg2_network_results(network_responses)

    if base_query_by_field is None:
        # No network produced a payload, so behave like
        # the single-snapshot path returning no match.
        return None

    response_by_field = _multi_snapshot_response(
        combined_provider_items,
        base_query_by_field,
        network_snapshots,
        matched_networks,
        args,
        pagination,
        total,
        total_is_exact=_has_exact_network_totals(network_responses),
    )
    if release_selection is not None:
        return annotate_plan_release_response(
            response_by_field, release_selection, contributing_bindings=contributing_bindings
        )
    return response_by_field


def _multi_snapshot_response(
    combined_provider_items: list[dict[str, Any]],
    base_query_by_field: Mapping[str, Any],
    network_snapshots: Sequence[tuple[str, str]],
    matched_networks: list[dict[str, str]],
    args: Mapping[str, Any],
    pagination,
    total: int,
    *,
    total_is_exact: bool = False,
) -> dict[str, Any]:
    """Shape one globally ordered page from immutable network responses."""

    request_args = dict(args)
    ordered_items = serving_override("_sort_ptg2_manifest_provider_items", _sort_ptg2_manifest_provider_items)(
        combined_provider_items,
        request_args,
        location_filter_requested=_has_location_filter(request_args),
    )
    start = max(int(pagination.offset), 0)
    end = start + max(int(pagination.limit), 0)
    page_items = ordered_items[start:end]
    query_by_field = {
        **base_query_by_field,
        "source_key": None,
        "snapshot_id": None,
        "snapshots": [snapshot_id for _, snapshot_id in network_snapshots],
        "networks": matched_networks,
        "combined": True,
    }
    return {
        "items": page_items,
        "pagination": {
            "total": total,
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": ((pagination.offset // pagination.limit) + 1 if pagination.limit else 1),
            "has_more": (int(pagination.offset) + len(page_items)) < total,
            "total_is_exact": total_is_exact,
            "total_lower_bound": total,
        },
        "query": query_by_field,
    }


def _combine_ptg2_network_results(
    network_responses: Iterable[tuple[str, str, dict[str, Any] | None]],
) -> tuple[
    list[dict[str, Any]],
    int,
    dict[str, Any] | None,
    list[dict[str, str]],
]:
    combined_provider_items: list[dict[str, Any]] = []
    total = 0
    base_query_by_field: dict[str, Any] | None = None
    matched_networks: list[dict[str, str]] = []
    for source_key, snapshot_id, network_response in network_responses:
        if not network_response:
            continue
        if base_query_by_field is None:
            base_query_by_field = dict(network_response.get("query") or {})
        page_info = network_response.get("pagination") or {}
        page_total = 0
        try:
            page_total = int(page_info.get("total") or 0)
        except TypeError, ValueError:
            page_total = 0
        total += page_total
        network_items = network_response.get("items") or []
        if network_items:
            matched_networks.append({"source_key": source_key, "snapshot_id": snapshot_id})
        for network_item in network_items:
            tagged_provider_item_by_field = dict(network_item)
            if source_key:
                tagged_provider_item_by_field.setdefault("network", source_key)
            combined_provider_items.append(tagged_provider_item_by_field)
    return (
        combined_provider_items,
        total,
        base_query_by_field,
        matched_networks,
    )


async def _read_multi_ptg2_snapshots(
    session,
    network_snapshots: Sequence[tuple[str, str]],
    args: dict[str, Any],
    sub_pagination: PaginationParams,
    release_selection: PlanReleaseServingSelection | None,
    *,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> list[tuple[str, str, dict[str, Any] | None]] | None:
    bindings = contributing_bindings
    if bindings is None:
        bindings = release_selection.in_network_bindings if release_selection is not None else ()
    binding_by_network = {(binding.source_key, binding.snapshot_id): binding for binding in bindings}
    if release_selection is None:
        serving_tables_by_snapshot_id = await serving_override(
            "_network_tables_by_snapshot_id", _network_tables_by_snapshot_id
        )(session, network_snapshots)
    else:
        if tuple(network_snapshots) != tuple(binding_by_network):
            return None
        serving_tables_by_snapshot_id = release_selection.network_tables_by_snapshot(contributing_bindings=bindings)
        if serving_tables_by_snapshot_id is None:
            return None
    network_responses = []
    for source_key, snapshot_id in network_snapshots:
        network_args = args
        if release_selection is not None:
            binding = binding_by_network.get((source_key, snapshot_id))
            if binding is None:
                return None
            network_args = binding_query_args(args, binding)
        network_response = await serving_override("_search_one_ptg2_snapshot", _search_one_ptg2_snapshot)(
            session,
            snapshot_id,
            network_args,
            sub_pagination,
            serving_tables=serving_tables_by_snapshot_id[snapshot_id],
        )
        network_responses.append((source_key, snapshot_id, network_response))
    return network_responses


async def _search_established_plan_release_index(
    session,
    args: dict[str, Any],
    pagination,
    release_selection: PlanReleaseServingSelection,
) -> dict[str, Any] | None:
    """Serve the unchanged full or legacy-card release contract."""
    release_bindings = await serving_override("admitted_plan_release_bindings", admitted_plan_release_bindings)(
        session, release_selection
    )
    release_selection = await prepare_plan_release_bindings(session, release_selection, release_bindings)
    serving_tables_by_snapshot_id = release_selection.network_tables_by_snapshot(contributing_bindings=release_bindings)
    if serving_tables_by_snapshot_id is None:
        return None
    if not release_bindings:
        return _plan_release_no_match_response(
            release_selection, args, pagination, contributing_bindings=release_bindings
        )
    network_snapshots = [(binding.source_key, binding.snapshot_id) for binding in release_bindings]
    if len(release_bindings) > 1:
        response_by_field = await serving_override("_search_multi_ptg2_snapshots", _search_multi_ptg2_snapshots)(
            session,
            network_snapshots,
            args,
            pagination,
            release_selection=release_selection,
            **(
                {"contributing_bindings": release_bindings}
                if serving_override("current_network_address_scope", current_network_address_scope)() is not None
                else {}
            ),
        )
    else:
        binding = release_bindings[0]
        serving_tables = serving_tables_by_snapshot_id.get(binding.snapshot_id)
        if serving_tables is None:
            return None
        response_by_field = await serving_override("_search_one_ptg2_snapshot", _search_one_ptg2_snapshot)(
            session,
            binding.snapshot_id,
            binding_query_args(args, binding),
            pagination,
            serving_tables=serving_tables,
        )
    return _plan_release_response_or_no_match(
        response_by_field,
        release_selection,
        args,
        pagination,
        contributing_bindings=release_bindings,
    )


async def _search_plan_release_index(
    session,
    args: dict[str, Any],
    pagination,
    release_selection: PlanReleaseServingSelection,
) -> dict[str, Any] | None:
    """Route one immutable release to factorized or established serving."""

    projection_contract = getattr(release_selection, "pricing_projection_contract", None)
    is_provider_card_request = str(args.get("view") or "").strip().lower() == "card" and _is_request_flag_enabled(
        args.get("include_providers"), default=True
    )
    if projection_contract in PLAN_PRICING_FACTORIZED_CONTRACTS and (_uses_factorized_release_cards(args, pagination)):
        return await serving_override("_search_factorized_plan_release_cards", _search_factorized_plan_release_cards)(
            session,
            args,
            pagination,
            release_selection,
        )
    if is_provider_card_request and projection_contract not in {
        None,
        LEGACY_PLAN_PRICING_PROJECTION_CONTRACT,
        *PLAN_PRICING_FACTORIZED_CONTRACTS,
    }:
        raise PlanPricingProjectionUnavailable("the selected pricing projection contract is unsupported")
    return await _search_established_plan_release_index(
        session,
        args,
        pagination,
        release_selection,
    )


_RELEASE_SELECTION_UNSET = object()


async def _plan_release_route_selection(
    session,
    args: Mapping[str, Any],
    supplied_selection: PlanReleaseServingSelection | None | object,
) -> tuple[bool, PlanReleaseServingSelection | None]:
    """Resolve or validate the exact release selection for one route."""

    requested_release_id = str(args.get("plan_release_id") or "").strip()
    if not requested_release_id:
        return supplied_selection is not _RELEASE_SELECTION_UNSET, None
    if has_conflicting_release_selectors(args):
        return True, None
    if supplied_selection is _RELEASE_SELECTION_UNSET:
        return True, await serving_override("resolve_plan_release_serving", resolve_plan_release_serving)(
            session,
            requested_release_id,
        )
    if (
        not isinstance(supplied_selection, PlanReleaseServingSelection)
        or supplied_selection.plan_release_id != requested_release_id
    ):
        return True, None
    return True, supplied_selection


async def _search_selected_plan_release(
    session,
    args: dict[str, Any],
    pagination,
    selected_release: PlanReleaseServingSelection | None,
    import_context=None,
) -> dict[str, Any] | None:
    if import_context is not None:
        from api.custom_import_plan_pricing import search_imported_plan_providers

        return await search_imported_plan_providers(session, args, pagination, selected_release, import_context)
    if selected_release is None:
        return None
    em_distance_response = await serving_override("search_plan_pricing_em_distance", search_plan_pricing_em_distance)(
        session,
        selected_release,
        args,
        pagination,
    )
    if em_distance_response is not None:
        return em_distance_response
    projected_response = await serving_override("search_plan_pricing_projection", search_plan_pricing_projection)(
        session,
        selected_release,
        args,
        pagination,
    )
    if projected_response is not None:
        return projected_response
    if (
        selected_release.pricing_projection_contract in PLAN_PRICING_FACTORIZED_CONTRACTS
        and _uses_factorized_release_cards(args, pagination)
    ):
        return await _search_plan_release_index(
            session,
            args,
            pagination,
            selected_release,
        )
    if (
        serving_override("current_network_address_scope", current_network_address_scope)() is None
        and selected_release.network_tables_by_snapshot() is None
    ):
        resolve_fn = serving_override("resolve_plan_release_serving", resolve_plan_release_serving)
        if resolve_fn is resolve_plan_release_serving:
            selected_release = await validate_plan_release_serving_tables(session, selected_release)
        else:
            selected_release = await resolve_fn(
                session,
                selected_release.plan_release_id,
            )
        if selected_release is None:
            return None
    return await _search_plan_release_index(
        session,
        args,
        pagination,
        selected_release,
    )


async def search_current_ptg2_index(
    session,
    args: dict[str, Any],
    pagination,
    *,
    release_selection: PlanReleaseServingSelection | None | object = (_RELEASE_SELECTION_UNSET),
    import_context=None,
) -> dict[str, Any] | None:
    """Resolve current plan snapshots and execute a single or multi-network query."""

    args = normalize_address_source_order(args)
    has_release_route, selected_release = await _plan_release_route_selection(
        session,
        args,
        release_selection,
    )
    if has_release_route:
        return await _search_selected_plan_release(
            session, args, pagination, selected_release, import_context=import_context
        )
    if import_context is not None:
        raise PlanPricingProjectionUnavailable("imported plan queries require a pinned release")
    explicit_snapshot = str(args.get("snapshot_id") or "").strip()
    explicit_source = str(args.get("source_key") or "").strip()
    plan_scoped = bool(str(args.get("plan_id") or args.get("plan_external_id") or "").strip())
    candidate_audit_access = candidate_audit_access_from_args(args)
    if candidate_audit_access is not None:
        return await _search_candidate_ptg2_snapshot(
            session,
            args,
            pagination,
            explicit_snapshot=explicit_snapshot,
            explicit_source=explicit_source,
            candidate_audit_access=candidate_audit_access,
        )
    search_one_fn = serving_override("_search_one_ptg2_snapshot", _search_one_ptg2_snapshot)
    if plan_scoped and not explicit_snapshot and not explicit_source:
        network_snapshots = await serving_override(
            "current_network_snapshots_for_plan", current_network_snapshots_for_plan
        )(session, args)
        if len(network_snapshots) > 1:
            return await serving_override("_search_multi_ptg2_snapshots", _search_multi_ptg2_snapshots)(
                session, network_snapshots, args, pagination
            )
        return (
            await search_one_fn(session, network_snapshots[0][1], args, pagination)
            if len(network_snapshots) == 1
            else None
        )
    snapshot_id = await serving_override("resolve_current_ptg2_snapshot_id", resolve_current_ptg2_snapshot_id)(
        session, args
    )
    return await search_one_fn(session, snapshot_id, args, pagination) if snapshot_id else None

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Manifest serving-table query execution and single-table search entrypoint."""

from __future__ import annotations

from contextlib import nullcontext
from dataclasses import dataclass
from typing import Any

from api.ptg2_candidate_audit import candidate_audit_access_from_args
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_response import _include_ptg2_sources, _price_response_fields
from api.ptg2_tables import read_serving_tables
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import v4_graph_request_scope
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import (
    PTG2LocationScopeError,
    normalize_ptg2_mode,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import _GeoRateSelection
from api.ptg_serving.expansion.cache import (
    _ProviderExpansionSelection,
    _ranked_provider_expansion_materialization,
    _RankedProviderExpansionMaterialization,
)
from api.ptg_serving.expansion.exact_billing import _billing_associations_for_exact_npi_request
from api.ptg_serving.expansion.geo_rates import (
    _declared_geo_rate_count,
    _select_geo_filtered_rate_prefix,
)
from api.ptg_serving.expansion.strict_cost import _strict_cost_provider_expansion_selection
from api.ptg_serving.graph_location.matches import _ptg2_manifest_location_provider_matches
from api.ptg_serving.graph_location.scope import (
    _ExplicitNpiGraphScope,
    _version_three_explicit_npi_graph_scope,
)
from api.ptg_serving.hydration.enrichment import (
    _is_cost_order_descending,
    _uses_oversized_cost_ordered_geo_gate,
)
from api.ptg_serving.hydration.prices import (
    _prices_for_price_sets,
    _ptg2_manifest_filter_prices,
)
from api.ptg_serving.manifests.forward_rows import _merge_manifest_code_variant_rows
from api.ptg_serving.manifests.scope import (
    _hydrate_provider_set_network_names,
    _provider_set_keys_for_ids,
    _require_strict_shared_v3,
)
from api.ptg_serving.search.manifest_items import (
    _build_manifest_response_items,
    _finalize_manifest_search_response,
    _manifest_no_match_response,
    _ManifestItemContext,
    _ManifestResponseBounds,
    _ManifestSearchPlan,
    _materialize_manifest_providers,
    _parse_manifest_search_plan,
)
from api.ptg_serving.search.manifest_response import (
    _procedure_details_for_rows,
    _ptg2_source_provenance_for_rows,
)
from api.ptg_serving.v4_graph.sources import _v4_hot_prefix_limits
from process.ptg_parts.ptg2_candidate_audit_cache import published_snapshot_cache_scope
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


@dataclass(slots=True)
class _ManifestLocationScopeState:
    explicit_npi_scope: _ExplicitNpiGraphScope | None
    provider_set_keys: list[int] | None
    location_providers_by_set: dict[str, list[dict[str, Any]]]
    is_location_selection_exhausted: bool
    no_match: bool = False


@dataclass(slots=True)
class _ManifestSelectedRows:
    serving_rows: list[dict[str, Any]]
    exact_provider_selection: _ProviderExpansionSelection | None
    exact_provider_materialization: _RankedProviderExpansionMaterialization | None
    geo_rate_selection: _GeoRateSelection | None
    is_location_selection_exhausted: bool
    is_serving_row_selection_exhausted: bool


async def _load_manifest_sealed_code_rows(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
) -> list[dict[str, Any]]:
    """Read and validate sealed metadata for the requested code."""
    from api.ptg2_code_scope import load_sealed_code_rows

    return await load_sealed_code_rows(session, serving_tables, args)


async def _apply_oversized_geo_gate(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
) -> tuple[bool, list[dict[str, Any]] | None]:
    uses_gate = _uses_oversized_cost_ordered_geo_gate(
        serving_tables,
        plan.args,
        location_filter_requested=plan.location_filter_requested,
        include_providers=plan.include_providers,
        price_filter_requested=plan.price_filter_requested,
        requested_npi=plan.requested_npi,
        explicit_provider_filter_requested=plan.explicit_provider_filter_requested,
    )
    if not uses_gate:
        return True, None
    code_rows = await _load_manifest_sealed_code_rows(session, serving_tables, plan.args)
    if not code_rows:
        return False, None
    maximum_rate_rows = serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(
        serving_tables
    ).maximum_provider_expansion_rate_rows
    declared_count = serving_override("_declared_geo_rate_count", _declared_geo_rate_count)(code_rows)
    if declared_count > maximum_rate_rows:
        raise PTG2LocationScopeError(
            "Cost-ordered geographic procedure search exceeds the sealed online rate-row limit.",
            allows_distance_retry=not plan.explicit_provider_filter_requested,
        )
    return True, code_rows


def _location_candidate_npi_count(location_providers_by_set: dict[str, list[dict[str, Any]]]) -> int:
    return len(
        {
            int(provider["npi"])
            for providers in location_providers_by_set.values()
            for provider in providers
            if provider.get("npi") not in (None, "")
        }
    )


async def _resolve_pre_rate_location_scope(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
) -> _ManifestLocationScopeState | None:
    provider_set_keys: list[int] | None = None
    explicit_npi_scope = await serving_override(
        "_version_three_explicit_npi_graph_scope",
        _version_three_explicit_npi_graph_scope,
    )(session, serving_tables, plan.args)
    if explicit_npi_scope is not None:
        if not explicit_npi_scope.provider_set_keys:
            return _ManifestLocationScopeState(explicit_npi_scope, None, {}, False, no_match=True)
        provider_set_keys = list(explicit_npi_scope.provider_set_keys)
    should_select_location_early = (
        plan.location_filter_requested
        and not plan.deferred_location_selection
        and not plan.use_geo_rate_prefix_selection
        and not plan.strict_cost_provider_expansion
    )
    if not should_select_location_early:
        return _ManifestLocationScopeState(explicit_npi_scope, provider_set_keys, {}, False)
    location_matches = await serving_override(
        "_ptg2_manifest_location_provider_matches",
        _ptg2_manifest_location_provider_matches,
    )(
        session,
        serving_tables,
        plan.args,
        candidate_limit=plan.rate_candidate_limit,
        plan_id=plan.requested_plan,
        snapshot_id=plan.snapshot_id,
        source_key=serving_tables.source_key or plan.args.get("source_key"),
        provider_set_keys=provider_set_keys,
        explicit_npi_scope=explicit_npi_scope,
        require_exhaustive=plan.location_requires_exhaustive,
        require_provider_set_coverage=(plan.location_requires_exhaustive and not plan.include_providers),
    )
    if location_matches is None:
        return None
    provider_set_ids, location_providers_by_set = location_matches
    location_candidate_count = _location_candidate_npi_count(location_providers_by_set)
    is_exhausted = plan.location_requires_exhaustive or location_candidate_count < plan.rate_candidate_limit
    if not provider_set_ids:
        return _ManifestLocationScopeState(explicit_npi_scope, None, location_providers_by_set, is_exhausted, True)
    provider_set_key_by_id = await serving_override("_provider_set_keys_for_ids", _provider_set_keys_for_ids)(
        session,
        serving_tables,
        sorted(provider_set_ids),
    )
    if set(provider_set_key_by_id) != set(provider_set_ids):
        raise PTG2ManifestArtifactError("PTG2 shared graph references an unknown provider set")
    resolved_keys = list(provider_set_key_by_id.values())
    if not resolved_keys:
        return _ManifestLocationScopeState(explicit_npi_scope, None, location_providers_by_set, is_exhausted, True)
    return _ManifestLocationScopeState(explicit_npi_scope, resolved_keys, location_providers_by_set, is_exhausted)


async def _select_geo_prefix_manifest_rows(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    code_rows: list[dict[str, Any]],
    network_names: list[str],
    is_descending: bool,
) -> _ManifestSelectedRows | None:
    try:
        geo_rate_selection = await serving_override(
            "_select_geo_filtered_rate_prefix",
            _select_geo_filtered_rate_prefix,
        )(
            session,
            serving_tables,
            code_rows=code_rows,
            args=plan.args,
            network_names=network_names,
            target_count=plan.rate_candidate_limit,
            descending=is_descending,
        )
    except PTG2OnlineWorkBudgetExceeded as exc:
        if not plan.location_filter_requested:
            raise
        raise PTG2LocationScopeError(
            "Cost-ordered geographic procedure search exceeds the sealed online work budget.",
            allows_distance_retry=not plan.explicit_provider_filter_requested,
        ) from exc
    if geo_rate_selection is None:
        return None
    geo_rows = [entry if isinstance(entry, dict) else dict(entry) for entry in geo_rate_selection.row_data]
    return _ManifestSelectedRows(
        serving_rows=geo_rows,
        exact_provider_selection=None,
        exact_provider_materialization=None,
        geo_rate_selection=geo_rate_selection,
        is_location_selection_exhausted=geo_rate_selection.exhausted,
        is_serving_row_selection_exhausted=geo_rate_selection.exhausted,
    )


async def _select_manifest_serving_rows(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    code_rows: list[dict[str, Any]],
    location_scope: _ManifestLocationScopeState,
) -> _ManifestSelectedRows | None:
    network_names = serving_tables.network_names or []
    is_descending = _is_cost_order_descending(plan.args)
    if plan.use_geo_rate_prefix_selection:
        return await _select_geo_prefix_manifest_rows(
            session, serving_tables, plan, code_rows, network_names, is_descending
        )
    if plan.strict_cost_provider_expansion:
        return await _select_strict_cost_manifest_rows(
            session, serving_tables, plan, code_rows, location_scope, network_names, is_descending
        )
    merged_rows = await serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)(
        session,
        serving_tables,
        code_rows=code_rows,
        provider_set_keys=location_scope.provider_set_keys,
        source_trace_set_hash=None,
        network_names=network_names,
        limit=None if plan.price_filter_requested else plan.serving_row_limit,
        offset=(
            0
            if (
                plan.include_providers
                or plan.price_filter_requested
                or plan.location_filter_requested
                or plan.direct_npi_filter_requested
            )
            else int(plan.pagination.offset)
        ),
        descending=is_descending,
    )
    if merged_rows is None:
        return None
    is_row_selection_exhausted = plan.serving_row_limit is None or len(merged_rows) < int(plan.serving_row_limit)
    return _ManifestSelectedRows(
        serving_rows=merged_rows,
        exact_provider_selection=None,
        exact_provider_materialization=None,
        geo_rate_selection=None,
        is_location_selection_exhausted=location_scope.is_location_selection_exhausted,
        is_serving_row_selection_exhausted=is_row_selection_exhausted,
    )


async def _select_strict_cost_manifest_rows(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    code_rows: list[dict[str, Any]],
    location_scope: _ManifestLocationScopeState,
    network_names: list[str],
    is_descending: bool,
) -> _ManifestSelectedRows | None:
    try:
        exact_provider_selection = await serving_override(
            "_strict_cost_provider_expansion_selection",
            _strict_cost_provider_expansion_selection,
        )(
            session,
            serving_tables,
            code_rows=code_rows,
            args=plan.args,
            snapshot_id=plan.snapshot_id,
            source_trace_set_hash=None,
            network_names=network_names,
            target_count=max(int(plan.pagination.offset) + int(plan.pagination.limit) + 1, 1),
            descending=is_descending,
        )
    except PTG2OnlineWorkBudgetExceeded as exc:
        if not plan.location_filter_requested:
            raise
        raise PTG2LocationScopeError(
            "Cost-ordered geographic procedure search exceeds the sealed online work budget.",
            allows_distance_retry=not plan.explicit_provider_filter_requested,
        ) from exc
    if exact_provider_selection is None:
        return None
    materialization = serving_override(
        "_ranked_provider_expansion_materialization", _ranked_provider_expansion_materialization
    )(exact_provider_selection)
    is_location_exhausted = (
        exact_provider_selection.exhausted
        if plan.location_filter_requested
        else location_scope.is_location_selection_exhausted
    )
    return _ManifestSelectedRows(
        serving_rows=list(materialization.row_data),
        exact_provider_selection=exact_provider_selection,
        exact_provider_materialization=materialization,
        geo_rate_selection=None,
        is_location_selection_exhausted=is_location_exhausted,
        is_serving_row_selection_exhausted=exact_provider_selection.exhausted,
    )


async def _hydrate_manifest_prices(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    serving_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    price_key_by_set_id: dict[str, int] = {}
    price_set_ids: list[str] = []
    for serving_row in serving_rows:
        price_set_id = manifest_id_fn(serving_row.get("price_set_global_id_128"))
        price_set_ids.append(price_set_id)
        raw_price_key = serving_row.get("price_key")
        if raw_price_key is not None and price_set_id:
            price_key_by_set_id[price_set_id] = int(raw_price_key)
    prices_by_price_set = await serving_override("_prices_for_price_sets", _prices_for_price_sets)(
        session,
        serving_tables,
        price_set_ids,
        price_key_by_set_id=price_key_by_set_id,
    )
    if not plan.price_filter_requested:
        return serving_rows, prices_by_price_set
    filter_prices_fn = serving_override("_ptg2_manifest_filter_prices", _ptg2_manifest_filter_prices)
    prices_by_price_set = {
        price_set_id: filter_prices_fn(prices, plan.args) for price_set_id, prices in prices_by_price_set.items()
    }
    matching_price_set_ids = {price_set_id for price_set_id, prices in prices_by_price_set.items() if prices}
    filtered_rows = [
        serving_row
        for serving_row in serving_rows
        if manifest_id_fn(serving_row.get("price_set_global_id_128")) in matching_price_set_ids
    ]
    return filtered_rows, prices_by_price_set


async def _apply_deferred_manifest_location(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    serving_rows: list[dict[str, Any]],
    location_scope: _ManifestLocationScopeState,
) -> tuple[list[dict[str, Any]] | None, bool]:
    filtered_provider_set_keys = {
        int(serving_row["_ptg_provider_set_key"])
        for serving_row in serving_rows
        if serving_row.get("_ptg_provider_set_key") is not None
    }
    if not filtered_provider_set_keys:
        raise PTG2ManifestArtifactError("PTG2 v3 price-filtered location rows are missing provider-set keys")
    location_matches = await serving_override(
        "_ptg2_manifest_location_provider_matches",
        _ptg2_manifest_location_provider_matches,
    )(
        session,
        serving_tables,
        plan.args,
        candidate_limit=plan.rate_candidate_limit,
        plan_id=plan.requested_plan,
        snapshot_id=plan.snapshot_id,
        source_key=serving_tables.source_key or plan.args.get("source_key"),
        provider_set_keys=filtered_provider_set_keys,
        explicit_npi_scope=location_scope.explicit_npi_scope,
        require_exhaustive=plan.location_requires_exhaustive,
        require_provider_set_coverage=(plan.location_requires_exhaustive and not plan.include_providers),
    )
    if location_matches is None:
        return None, False
    provider_set_ids, location_providers_by_set = location_matches
    location_scope.location_providers_by_set = location_providers_by_set
    if not provider_set_ids:
        return [], True
    location_candidate_count = _location_candidate_npi_count(location_providers_by_set)
    location_scope.is_location_selection_exhausted = (
        plan.location_requires_exhaustive or location_candidate_count < plan.rate_candidate_limit
    )
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    retained_rows = [
        serving_row
        for serving_row in serving_rows
        if manifest_id_fn(serving_row.get("provider_set_global_id_128")) in provider_set_ids
    ]
    if not retained_rows:
        raise PTG2ManifestArtifactError("PTG2 v3 location projection did not retain a matching serving row")
    return retained_rows, False


async def _load_manifest_item_context(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    serving_rows: list[dict[str, Any]],
    selected: _ManifestSelectedRows,
    location_scope: _ManifestLocationScopeState,
    source_provenance_by_key: dict[int, dict[str, Any]],
    prices_by_price_set: dict[str, list[dict[str, Any]]],
) -> tuple[_ManifestItemContext, dict[str, tuple[dict[str, Any], ...]]] | None:
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    retained_price_set_ids = {
        manifest_id_fn(serving_row.get("price_set_global_id_128")) for serving_row in serving_rows
    }
    price_fields_by_price_set = {
        price_set_id: _price_response_fields(prices_by_price_set.get(price_set_id, []))
        for price_set_id in retained_price_set_ids
    }
    providers_by_set = await _materialize_manifest_providers(
        session,
        serving_tables,
        plan,
        serving_rows,
        location_scope.location_providers_by_set,
        location_scope.explicit_npi_scope,
        selected.exact_provider_materialization,
    )
    if providers_by_set is None:
        return None
    billing_associations_by_set = await serving_override(
        "_billing_associations_for_exact_npi_request",
        _billing_associations_for_exact_npi_request,
    )(
        session,
        serving_tables,
        include_providers=plan.include_providers,
        explicit_npi_scope=location_scope.explicit_npi_scope,
        serving_rows=serving_rows,
    )
    procedure_details = await serving_override("_procedure_details_for_rows", _procedure_details_for_rows)(
        session, serving_rows
    )
    item_context = _ManifestItemContext(
        serving_tables=serving_tables,
        plan=plan,
        source_provenance_by_key=source_provenance_by_key,
        price_fields_by_price_set=price_fields_by_price_set,
        providers_by_set=providers_by_set,
        procedure_details=procedure_details,
        exact_provider_materialization=selected.exact_provider_materialization,
    )
    return item_context, billing_associations_by_set


async def _load_manifest_source_provenance(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    serving_rows: list[dict[str, Any]],
) -> dict[int, dict[str, Any]]:
    if not _include_ptg2_sources(plan.args):
        return {}
    provenance_kwargs = (
        {"candidate_audit_access": candidate_audit_access_from_args(plan.args)}
        if getattr(serving_tables, "physical_binding", None) is not None
        else {}
    )
    return await serving_override("_ptg2_source_provenance_for_rows", _ptg2_source_provenance_for_rows)(
        session, serving_tables, serving_rows, **provenance_kwargs
    )


async def _hydrate_and_shape_manifest_rows(
    session,
    serving_tables: PTG2ServingTables,
    plan: _ManifestSearchPlan,
    selected: _ManifestSelectedRows,
    location_scope: _ManifestLocationScopeState,
    total_from_code_rows: int | None,
) -> dict[str, Any] | None:
    """Hydrate network names, prices, deferred locations, providers, and shape the final response."""
    serving_rows = selected.serving_rows
    await serving_override("_hydrate_provider_set_network_names", _hydrate_provider_set_network_names)(
        session, serving_tables, serving_rows
    )
    source_provenance_by_key = await _load_manifest_source_provenance(session, serving_tables, plan, serving_rows)
    serving_rows, prices_by_price_set = await _hydrate_manifest_prices(session, serving_tables, plan, serving_rows)
    if not serving_rows:
        return _manifest_no_match_response(serving_tables, plan)
    is_location_exhausted = selected.is_location_selection_exhausted
    if plan.deferred_location_selection:
        deferred_rows, is_deferred_no_match = await _apply_deferred_manifest_location(
            session, serving_tables, plan, serving_rows, location_scope
        )
        if deferred_rows is None:
            return None
        if is_deferred_no_match:
            return _manifest_no_match_response(serving_tables, plan)
        serving_rows = deferred_rows
        is_location_exhausted = location_scope.is_location_selection_exhausted
    loaded_context = await _load_manifest_item_context(
        session,
        serving_tables,
        plan,
        serving_rows,
        selected,
        location_scope,
        source_provenance_by_key,
        prices_by_price_set,
    )
    if loaded_context is None:
        return None
    item_context, billing_associations_by_set = loaded_context
    response_items = _build_manifest_response_items(serving_rows, item_context)
    if not response_items:
        return None
    bounds = _ManifestResponseBounds(
        total_from_code_rows=total_from_code_rows,
        is_location_selection_exhausted=is_location_exhausted,
        is_serving_row_selection_exhausted=selected.is_serving_row_selection_exhausted,
        exact_provider_selection=selected.exact_provider_selection,
    )
    return _finalize_manifest_search_response(serving_tables, plan, response_items, billing_associations_by_set, bounds)


async def _search_manifest_serving_table(
    session,
    snapshot_id: str,
    args: dict[str, Any],
    pagination,
    serving_tables: PTG2ServingTables,
    mode_value: str,
) -> dict[str, Any] | None:
    """Serve one strict shared V3 snapshot through sparse PostgreSQL reads."""
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    plan = _parse_manifest_search_plan(snapshot_id, args, pagination, serving_tables, mode_value)
    if plan is None:
        return None
    is_gate_passed, code_rows = await _apply_oversized_geo_gate(session, serving_tables, plan)
    if not is_gate_passed:
        return None
    location_scope = await _resolve_pre_rate_location_scope(session, serving_tables, plan)
    if location_scope is None:
        return None
    if location_scope.no_match:
        return _manifest_no_match_response(serving_tables, plan)
    if code_rows is None:
        code_rows = await _load_manifest_sealed_code_rows(session, serving_tables, plan.args)
    if not code_rows:
        return None
    total_from_code_rows: int | None = None
    if not plan.location_filter_requested and not plan.direct_npi_filter_requested:
        total_from_code_rows = sum(int(code_row.get("rate_count") or 0) for code_row in code_rows)
        if total_from_code_rows <= 0:
            return None
    selected = await _select_manifest_serving_rows(session, serving_tables, plan, code_rows, location_scope)
    if selected is None:
        return None
    if not selected.serving_rows:
        is_exact_empty = selected.geo_rate_selection is not None or (
            selected.exact_provider_selection is not None
            and plan.location_filter_requested
            and selected.exact_provider_selection.exhausted
        )
        return _manifest_no_match_response(serving_tables, plan) if is_exact_empty else None
    return await _hydrate_and_shape_manifest_rows(
        session, serving_tables, plan, selected, location_scope, total_from_code_rows
    )


async def search_ptg2_serving_table(
    session,
    snapshot_id: str,
    args: dict[str, Any],
    pagination,
    *,
    serving_tables: PTG2ServingTables | None = None,
) -> dict[str, Any] | None:
    """Serve a published snapshot through the strict shared V3 architecture."""

    mode_value = normalize_ptg2_mode(args.get("mode"))
    candidate_audit_access = candidate_audit_access_from_args(args)
    tables = await serving_override("read_serving_tables", read_serving_tables)(
        session,
        snapshot_id,
        serving_tables=serving_tables,
        candidate_audit_access=candidate_audit_access,
    )
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(tables)
    resolved_args_by_name = dict(args)
    if tables.source_key and not resolved_args_by_name.get("source_key"):
        resolved_args_by_name["source_key"] = tables.source_key
    scope = serving_override("v4_graph_request_scope", v4_graph_request_scope) if tables.uses_v4_graph else nullcontext
    shared_snapshot_key = getattr(tables, "shared_snapshot_key", None)
    cache_ctx = (
        published_snapshot_cache_scope(
            session,
            snapshot_id=snapshot_id,
            shared_snapshot_key=int(shared_snapshot_key),
        )
        if (
            candidate_audit_access is None
            and getattr(tables, "physical_binding", None) is None
            and shared_snapshot_key is not None
        )
        else nullcontext()
    )
    with cache_ctx, scope():
        return await serving_override("_search_manifest_serving_table", _search_manifest_serving_table)(
            session,
            snapshot_id,
            resolved_args_by_name,
            pagination,
            tables,
            mode_value,
        )

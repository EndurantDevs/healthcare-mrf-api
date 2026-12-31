# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Strict cost-ordered provider expansion orchestrator and stage helpers."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from itertools import takewhile
from typing import Any

from api.address_source_filter import parse_min_address_sources
from api.ptg2_db_serving_v3_pages import PTG2_SERVING_BINARY_V3_PAGE_ROWS
from api.ptg2_db_sidecars import ForwardReadBudgetExceeded
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_serving_utils import has_location_filter as _has_location_filter
from api.ptg2_types import (
    PTG2ServingTables,
    _ProviderExpansionRequest,
)
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import PTG2LocationScopeError
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import (
    _GEO_PROVIDER_SCOPE_ERROR,
    _geo_rate_selection_budget,
    _GeoRateSelection,
    _GeoRateSelectionBudget,
    _next_provider_expansion_rate_window,
    _v4_geo_rate_forward_limits,
    _v4_provider_expansion_request_caps,
    _v4_rate_scope_set_ids,
    _V4GeoRateForwardLimits,
)
from api.ptg_serving.expansion.cache import (
    _cache_provider_expansion_selection,
    _provider_expansion_key,
    _provider_expansion_selection_cache_key,
    _provider_expansion_selection_from_cache,
    _ProviderExpansionKey,
    _ProviderExpansionSelection,
    _rank_provider_expansion_prefix,
)
from api.ptg_serving.expansion.geo_completion import (
    _FilteredProviderExpansionRequest,
    _geo_matched_npis_by_set,
    _geo_provider_expansion_completion,
    _GeoProviderCompletionRequest,
    _is_geo_provider_expansion_batch_loaded,
    _next_geo_provider_expansion_batch,
    _rank_filtered_provider_expansion_prefix,
)
from api.ptg_serving.expansion.geo_rates import (
    _declared_geo_rate_count,
    _geo_rate_page_limit,
    _GeoRateSelectionRequest,
    _select_oversized_geo_rate_scope,
)
from api.ptg_serving.expansion.incremental import (
    _incremental_code_scope_provider_set_keys,
    _IncrementalProviderExpansionRequest,
    _select_v4_provider_expansion,
)
from api.ptg_serving.expansion.provider_rows import (
    _provider_set_ids_for_selected_npis,
    _selected_provider_rows_by_set,
)
from api.ptg_serving.expansion.v4_taxonomy_direct import _select_v4_taxonomy_expansion
from api.ptg_serving.expansion.v4_taxonomy_shared import _v4_inferred_taxonomy_projection_rule
from api.ptg_serving.hydration.enrichment import _is_ptg2_provider_filter_requested
from api.ptg_serving.manifests.forward_pages import _manifest_response_row_order
from api.ptg_serving.manifests.forward_rows import _merge_manifest_code_variant_rows
from api.ptg_serving.manifests.scope import _provider_set_keys_for_ids
from api.ptg_serving.v4_graph.lookups import _provider_npis_for_sets
from api.ptg_serving.v4_graph.projection import _shared_forward_entries_for_code_rows
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


@dataclass(frozen=True, slots=True)
class _StrictCostGeoContext:
    budget: _GeoRateSelectionBudget | None
    forward_limits: _V4GeoRateForwardLimits | None
    use_oversized_scope: bool
    oversized_selection: _GeoRateSelection | None


@dataclass(slots=True)
class _StrictCostLoopOutcome:
    serving_rows: list[dict[str, Any]]
    rank_by_key: dict[_ProviderExpansionKey, int]
    selected_npis: tuple[int, ...]
    selected_provider_set_ids: tuple[str, ...]
    filtered_npis_by_set: dict[str, tuple[int, ...]]
    matched_location_rows_by_npi: dict[int, dict[str, Any]]
    is_exhausted: bool


@dataclass(slots=True)
class _GeoForwardLoopState:
    rate_window: int
    geo_batch_result_limit: int
    geo_rate_offset: int = 0
    geo_boundary_price_key: int | None = None
    is_geo_boundary_closed: bool = False
    is_exhausted: bool = False
    serving_rows: list[dict[str, Any]] = field(default_factory=list)
    ranked_serving_rows: list[dict[str, Any]] = field(default_factory=list)
    filtered_npis_by_set: dict[str, tuple[int, ...]] = field(default_factory=dict)
    matched_location_rows_by_npi: dict[int, dict[str, Any]] = field(default_factory=dict)
    rank_by_key: dict[_ProviderExpansionKey, int] = field(default_factory=dict)
    selected_npis: tuple[int, ...] = ()
    selected_provider_set_ids: tuple[str, ...] = ()


def _oversized_geo_filtered_npis(
    serving_rows: list[dict[str, Any]],
    geo_budget: _GeoRateSelectionBudget | None,
) -> tuple[dict[str, tuple[int, ...]], dict[int, tuple[str, ...]]]:
    if geo_budget is None or geo_budget.reverse_geo_scope is None:
        raise PTG2ManifestArtifactError("PTG2 oversized geo provider selection lost its local scope")
    local_npis, is_local_scope_exhausted, _candidate_limit = geo_budget.reverse_geo_scope
    if not is_local_scope_exhausted:
        raise PTG2ManifestArtifactError("PTG2 oversized geo provider selection is not exact")
    provider_set_id_by_key = _v4_rate_scope_set_ids(serving_rows, None)
    scoped_provider_set_ids_by_npi = {
        npi: tuple(
            provider_set_id_by_key[provider_set_key]
            for provider_set_key in geo_budget.reverse_provider_set_keys_by_npi.get(npi, ())
            if provider_set_key in provider_set_id_by_key
        )
        for npi in local_npis
    }
    if set(geo_budget.reverse_provider_set_keys_by_npi) != set(local_npis):
        raise PTG2ManifestArtifactError("PTG2 oversized geo provider membership is incomplete")
    filtered_npis_by_set = {
        provider_set_id: tuple(
            npi for npi in local_npis if provider_set_id in scoped_provider_set_ids_by_npi.get(npi, ())
        )
        for provider_set_id in provider_set_id_by_key.values()
    }
    if any(not provider_npis for provider_npis in filtered_npis_by_set.values()):
        raise PTG2ManifestArtifactError("PTG2 oversized geo rate lost its local provider membership")
    return filtered_npis_by_set, scoped_provider_set_ids_by_npi


async def _select_oversized_geo_provider_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    geo_context: _StrictCostGeoContext,
) -> _StrictCostLoopOutcome | None:
    oversized_selection = geo_context.oversized_selection
    if oversized_selection is None:
        raise PTG2ManifestArtifactError("PTG2 oversized geo provider selection is unavailable")
    if not oversized_selection.exhausted:
        raise PTG2LocationScopeError(_GEO_PROVIDER_SCOPE_ERROR)
    serving_rows = [dict(rate_entry) for rate_entry in oversized_selection.row_data]
    if not serving_rows:
        return _StrictCostLoopOutcome([], {}, (), (), {}, {}, True)
    filtered_npis_by_set, scoped_ids_by_npi = _oversized_geo_filtered_npis(
        serving_rows,
        geo_context.budget,
    )
    rank_fn = serving_override(
        "_rank_filtered_provider_expansion_prefix",
        _rank_filtered_provider_expansion_prefix,
    )
    rank_by_key, selected_npis, selected_provider_set_ids = await rank_fn(
        session,
        serving_tables,
        _FilteredProviderExpansionRequest(
            row_data=serving_rows,
            args=request.args,
            target_count=max(int(request.target_count), 1),
            npis_by_set=filtered_npis_by_set,
            geo_budget=geo_context.budget,
            complete_price_key_boundary=not request.descending,
            scan_to_exhaustion=request.descending,
        ),
    )
    matched_location_rows_by_npi: dict[int, dict[str, Any]] = {}
    if selected_npis:
        matched_npis_by_set = await serving_override("_geo_matched_npis_by_set", _geo_matched_npis_by_set)(
            session,
            serving_tables,
            request.args,
            {npi: scoped_ids_by_npi[npi] for npi in selected_npis},
            matched_location_rows_by_npi,
        )
        if matched_npis_by_set is None:
            return None
    return _StrictCostLoopOutcome(
        serving_rows=serving_rows,
        rank_by_key=rank_by_key,
        selected_npis=selected_npis,
        selected_provider_set_ids=selected_provider_set_ids,
        filtered_npis_by_set=filtered_npis_by_set,
        matched_location_rows_by_npi=matched_location_rows_by_npi,
        is_exhausted=len(rank_by_key) < max(int(request.target_count), 1),
    )


async def _rank_non_geo_provider_window(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    serving_rows: list[dict[str, Any]],
    is_provider_filter_requested: bool,
    filtered_npis_by_set: dict[str, tuple[int, ...]],
) -> tuple[dict[_ProviderExpansionKey, int], tuple[int, ...], tuple[str, ...]]:
    effective_target_count = max(int(request.target_count), 1)
    if is_provider_filter_requested:
        return await serving_override(
            "_rank_filtered_provider_expansion_prefix",
            _rank_filtered_provider_expansion_prefix,
        )(
            session,
            serving_tables,
            _FilteredProviderExpansionRequest(
                row_data=serving_rows,
                args=request.args,
                target_count=effective_target_count,
                npis_by_set=filtered_npis_by_set,
            ),
        )
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    provider_set_ids = tuple(
        dict.fromkeys(
            provider_set_id
            for serving_row in serving_rows
            if (provider_set_id := manifest_id_fn(serving_row.get("provider_set_global_id_128")))
        )
    )
    npis_by_set = await serving_override("_provider_npis_for_sets", _provider_npis_for_sets)(
        session,
        serving_tables,
        provider_set_ids,
        limit_per_set=effective_target_count,
    )
    return _rank_provider_expansion_prefix(
        serving_rows,
        npis_by_set,
        target_count=effective_target_count,
    )


async def _select_non_geo_provider_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    *,
    declared_rate_count: int,
    is_provider_filter_requested: bool,
) -> _StrictCostLoopOutcome | None:
    rate_window = min(
        declared_rate_count,
        max(PTG2_SERVING_BINARY_V3_PAGE_ROWS, max(int(request.target_count), 1)),
    )
    filtered_npis_by_set: dict[str, tuple[int, ...]] = {}
    merge_rows_fn = serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)
    next_window_fn = serving_override("_next_provider_expansion_rate_window", _next_provider_expansion_rate_window)
    while True:
        merged_rows = await merge_rows_fn(
            session,
            serving_tables,
            code_rows=request.code_rows,
            provider_set_keys=None,
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            limit=rate_window,
            offset=0,
            descending=request.descending,
        )
        if merged_rows is None:
            return None
        rank_by_key, selected_npis, selected_provider_set_ids = await _rank_non_geo_provider_window(
            session,
            serving_tables,
            request,
            merged_rows,
            is_provider_filter_requested,
            filtered_npis_by_set,
        )
        is_exhausted = rate_window >= declared_rate_count or len(merged_rows) < rate_window
        if len(rank_by_key) >= request.target_count or is_exhausted:
            return _StrictCostLoopOutcome(
                serving_rows=merged_rows,
                rank_by_key=rank_by_key,
                selected_npis=selected_npis,
                selected_provider_set_ids=selected_provider_set_ids,
                filtered_npis_by_set=filtered_npis_by_set,
                matched_location_rows_by_npi={},
                is_exhausted=is_exhausted,
            )
        next_window = next_window_fn(
            rate_window,
            target_count=request.target_count,
            distinct_count=len(rank_by_key),
            declared_rate_count=declared_rate_count,
        )
        if next_window <= rate_window:
            raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion did not make progress")
        rate_window = next_window


def _geo_boundary_price_key_for_prefix(
    ranked_serving_rows: list[dict[str, Any]],
    filtered_npis_by_set: Mapping[str, tuple[int, ...]],
    rank_by_key: Mapping[_ProviderExpansionKey, int],
    target_count: int,
) -> int:
    boundary_rank = max(int(target_count), 1) - 1
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    boundary_price_key = next(
        (
            _manifest_response_row_order(serving_row)[0]
            for serving_row in ranked_serving_rows
            for npi in filtered_npis_by_set.get(
                manifest_id_fn(serving_row.get("provider_set_global_id_128")) or "",
                (),
            )
            if rank_by_key.get(_provider_expansion_key(serving_row, npi=npi)) == boundary_rank
        ),
        None,
    )
    if boundary_price_key is None:
        raise PTG2ManifestArtifactError("PTG2 geo provider expansion lost its price boundary")
    return boundary_price_key


def _next_bounded_geo_batch(
    geo_page_rows: list[dict[str, Any]],
    page_start: int,
    geo_budget: _GeoRateSelectionBudget,
    loop_state: _GeoForwardLoopState,
    *,
    descending: bool,
) -> list[dict[str, Any]]:
    batch_rows = _next_geo_provider_expansion_batch(
        geo_page_rows,
        page_start,
        geo_budget,
        maximum_possible_results=(
            None if descending or loop_state.geo_boundary_price_key is not None else loop_state.geo_batch_result_limit
        ),
    )
    if not descending and loop_state.geo_boundary_price_key is not None:
        batch_rows = list(
            takewhile(
                lambda rate_row: _manifest_response_row_order(rate_row)[0] == loop_state.geo_boundary_price_key,
                batch_rows,
            )
        )
    return [entry if isinstance(entry, dict) else dict(entry) for entry in batch_rows]


async def _is_bounded_geo_rate_page_consumed(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    geo_budget: _GeoRateSelectionBudget,
    geo_page_rows: list[dict[str, Any]],
    loop_state: _GeoForwardLoopState,
) -> bool:
    rank_fn = serving_override("_rank_filtered_provider_expansion_prefix", _rank_filtered_provider_expansion_prefix)
    page_start = 0
    while page_start < len(geo_page_rows):
        if (
            not request.descending
            and loop_state.geo_boundary_price_key is not None
            and _manifest_response_row_order(geo_page_rows[page_start])[0] != loop_state.geo_boundary_price_key
        ):
            loop_state.is_geo_boundary_closed = True
            return True
        batch_rows = _next_bounded_geo_batch(
            geo_page_rows,
            page_start,
            geo_budget,
            loop_state,
            descending=request.descending,
        )
        if not batch_rows:
            loop_state.is_geo_boundary_closed = True
            return True
        if not await _is_geo_provider_expansion_batch_loaded(
            session,
            serving_tables,
            batch_rows,
            request.args,
            geo_budget,
            loop_state.filtered_npis_by_set,
            loop_state.matched_location_rows_by_npi,
        ):
            return False
        loop_state.ranked_serving_rows.extend(batch_rows)
        page_start += len(batch_rows)
        loop_state.rank_by_key, loop_state.selected_npis, loop_state.selected_provider_set_ids = await rank_fn(
            session,
            serving_tables,
            _FilteredProviderExpansionRequest(
                row_data=loop_state.ranked_serving_rows,
                args=request.args,
                target_count=max(int(request.target_count), 1),
                npis_by_set=loop_state.filtered_npis_by_set,
                geo_budget=geo_budget,
                complete_price_key_boundary=not request.descending,
                scan_to_exhaustion=request.descending,
            ),
        )
        if _is_geo_boundary_closed_after_batch(request, geo_budget, loop_state):
            return True
    return True


def _is_geo_boundary_closed_after_batch(
    request: _ProviderExpansionRequest,
    geo_budget: _GeoRateSelectionBudget,
    loop_state: _GeoForwardLoopState,
) -> bool:
    if request.descending:
        return False
    if loop_state.geo_boundary_price_key is None and len(loop_state.rank_by_key) >= request.target_count:
        loop_state.geo_boundary_price_key = _geo_boundary_price_key_for_prefix(
            loop_state.ranked_serving_rows,
            loop_state.filtered_npis_by_set,
            loop_state.rank_by_key,
            request.target_count,
        )
        loop_state.rate_window = geo_budget.caps.rate_page_rows
    if (
        loop_state.geo_boundary_price_key is not None
        and _manifest_response_row_order(loop_state.ranked_serving_rows[-1])[0] != loop_state.geo_boundary_price_key
    ):
        loop_state.is_geo_boundary_closed = True
        return True
    if loop_state.geo_boundary_price_key is None:
        loop_state.geo_batch_result_limit = min(
            max(
                loop_state.geo_batch_result_limit * 2,
                int(request.target_count) - len(loop_state.rank_by_key),
                1,
            ),
            geo_budget.maximum_candidate_members,
        )
    return False


def _loop_outcome_from_geo_state(loop_state: _GeoForwardLoopState) -> _StrictCostLoopOutcome:
    return _StrictCostLoopOutcome(
        serving_rows=loop_state.serving_rows,
        rank_by_key=loop_state.rank_by_key,
        selected_npis=loop_state.selected_npis,
        selected_provider_set_ids=loop_state.selected_provider_set_ids,
        filtered_npis_by_set=loop_state.filtered_npis_by_set,
        matched_location_rows_by_npi=loop_state.matched_location_rows_by_npi,
        is_exhausted=loop_state.is_exhausted,
    )


async def _select_bounded_geo_provider_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    geo_context: _StrictCostGeoContext,
    declared_rate_count: int,
) -> _StrictCostLoopOutcome | None:
    """Scan bounded geo rate pages until the requested provider prefix or exhaustion is proven."""
    geo_budget = geo_context.budget
    geo_forward_limits = geo_context.forward_limits
    if geo_budget is None or geo_forward_limits is None:
        raise PTG2ManifestArtifactError("PTG2 geo provider expansion lost its forward limits")
    loop_state = _GeoForwardLoopState(
        rate_window=min(declared_rate_count, geo_budget.caps.rate_page_rows if request.descending else 1),
        geo_batch_result_limit=max(int(request.target_count), 1),
    )
    merge_rows_fn = serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)
    while True:
        page_limit = min(
            loop_state.rate_window,
            _geo_rate_page_limit(geo_budget, declared_rate_count, loop_state.geo_rate_offset),
        )
        geo_budget.claim_rate_page(page_limit)
        try:
            geo_page_rows = await merge_rows_fn(
                session,
                serving_tables,
                code_rows=request.code_rows,
                provider_set_keys=None,
                source_trace_set_hash=request.source_trace_set_hash,
                network_names=request.network_names,
                limit=page_limit,
                offset=loop_state.geo_rate_offset,
                descending=request.descending,
                scan_budget=geo_forward_limits.scan_budget,
            )
        except ForwardReadBudgetExceeded as exc:
            raise PTG2OnlineWorkBudgetExceeded("forward_scan") from exc
        if geo_page_rows is None:
            return None
        if len(geo_page_rows) != page_limit:
            raise PTG2ManifestArtifactError("PTG2 geo provider rate page is incomplete")
        loop_state.serving_rows.extend(geo_page_rows)
        loop_state.is_exhausted = loop_state.geo_rate_offset + page_limit >= declared_rate_count
        if not await _is_bounded_geo_rate_page_consumed(
            session, serving_tables, request, geo_budget, geo_page_rows, loop_state
        ):
            return None
        if loop_state.is_exhausted or (not request.descending and loop_state.is_geo_boundary_closed):
            return _loop_outcome_from_geo_state(loop_state)
        loop_state.geo_rate_offset += page_limit
        if not request.descending and loop_state.geo_boundary_price_key is None:
            loop_state.rate_window = min(geo_budget.caps.rate_page_rows, max(loop_state.rate_window * 2, 1))


async def _prepare_strict_cost_geo_context(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    *,
    is_geo_filter_requested: bool,
    declared_rate_count: int,
) -> _StrictCostGeoContext | None:
    if not is_geo_filter_requested:
        return _StrictCostGeoContext(None, None, False, None)
    serving_override("_v4_provider_expansion_request_caps", _v4_provider_expansion_request_caps)(
        serving_tables,
        target_count=max(int(request.target_count), 1),
    )
    geo_budget = serving_override("_geo_rate_selection_budget", _geo_rate_selection_budget)(serving_tables)
    geo_forward_limits = _v4_geo_rate_forward_limits(serving_tables)
    use_oversized_scope = bool(
        declared_rate_count > geo_budget.caps.maximum_rate_rows
        and serving_tables.provider_graph_v4_inferred_taxonomy_candidates is not None
    )
    oversized_selection: _GeoRateSelection | None = None
    if use_oversized_scope:
        oversized_selection = await serving_override(
            "_select_oversized_geo_rate_scope",
            _select_oversized_geo_rate_scope,
        )(
            session,
            serving_tables,
            _GeoRateSelectionRequest(
                code_rows=request.code_rows,
                args=dict(request.args),
                network_names=request.network_names,
                target_count=max(geo_budget.caps.maximum_rate_rows - 1, 1),
                descending=request.descending,
                source_trace_set_hash=request.source_trace_set_hash,
            ),
            geo_budget,
        )
        if oversized_selection is None:
            return None
    return _StrictCostGeoContext(geo_budget, geo_forward_limits, use_oversized_scope, oversized_selection)


async def _complete_non_geo_selection_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    outcome: _StrictCostLoopOutcome,
) -> tuple[list[dict[str, Any]], dict[int, tuple[str, ...]]] | None:
    allowed_provider_set_keys: frozenset[int] | None = None
    if bool(getattr(serving_tables, "uses_v4_graph", False)) and outcome.selected_npis:
        code_scope_entries = await serving_override(
            "_shared_forward_entries_for_code_rows",
            _shared_forward_entries_for_code_rows,
        )(session, serving_tables, request.code_rows)
        allowed_provider_set_keys = frozenset(_incremental_code_scope_provider_set_keys(code_scope_entries))
        if not allowed_provider_set_keys:
            raise PTG2ManifestArtifactError("PTG2 V4 code scope is missing its provider sets")
    provider_set_ids_fn = serving_override("_provider_set_ids_for_selected_npis", _provider_set_ids_for_selected_npis)
    lookup_kwargs = (
        {} if allowed_provider_set_keys is None else {"allowed_provider_set_keys": allowed_provider_set_keys}
    )
    provider_set_ids_by_npi = await provider_set_ids_fn(session, serving_tables, outcome.selected_npis, **lookup_kwargs)
    completion_provider_set_ids = tuple(
        dict.fromkeys(
            (
                *(set_id for npi in outcome.selected_npis for set_id in provider_set_ids_by_npi.get(npi, ())),
                *outcome.selected_provider_set_ids,
            )
        )
    )
    provider_set_key_by_id = await serving_override("_provider_set_keys_for_ids", _provider_set_keys_for_ids)(
        session, serving_tables, completion_provider_set_ids
    )
    if set(provider_set_key_by_id) != set(completion_provider_set_ids):
        raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion references an unknown provider set")
    completion_rows = await serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=provider_set_key_by_id.values(),
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=None,
        offset=0,
        descending=request.descending,
    )
    return None if completion_rows is None else (completion_rows, provider_set_ids_by_npi)


async def _complete_geo_selection_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    geo_context: _StrictCostGeoContext,
    outcome: _StrictCostLoopOutcome,
    declared_rate_count: int,
) -> tuple[list[dict[str, Any]], dict[int, tuple[str, ...]]]:
    if not outcome.selected_npis:
        return [], {}
    if geo_context.budget is None or geo_context.forward_limits is None:
        raise PTG2ManifestArtifactError("PTG2 geo provider expansion lost its forward limits")
    is_source_exhausted = (
        geo_context.oversized_selection.exhausted
        if geo_context.use_oversized_scope and geo_context.oversized_selection is not None
        else len(outcome.serving_rows) == declared_rate_count
    )
    return await serving_override("_geo_provider_expansion_completion", _geo_provider_expansion_completion)(
        session,
        serving_tables,
        _GeoProviderCompletionRequest(
            code_rows=request.code_rows,
            serving_rows=outcome.serving_rows,
            selected_npis=outcome.selected_npis,
            filtered_npis_by_set=outcome.filtered_npis_by_set,
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            descending=request.descending,
            is_source_exhausted=is_source_exhausted,
            budget=geo_context.budget,
            forward_limits=geo_context.forward_limits,
        ),
    )


async def _complete_strict_cost_selection(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    geo_context: _StrictCostGeoContext,
    outcome: _StrictCostLoopOutcome,
    declared_rate_count: int,
) -> _ProviderExpansionSelection | None:
    if geo_context.budget is not None:
        completion_rows, provider_set_ids_by_npi = await _complete_geo_selection_rows(
            session, serving_tables, request, geo_context, outcome, declared_rate_count
        )
    else:
        non_geo_completion = await _complete_non_geo_selection_rows(session, serving_tables, request, outcome)
        if non_geo_completion is None:
            return None
        completion_rows, provider_set_ids_by_npi = non_geo_completion
    providers_by_set = await serving_override("_selected_provider_rows_by_set", _selected_provider_rows_by_set)(
        session,
        serving_tables,
        npis=outcome.selected_npis,
        provider_set_ids_by_npi=provider_set_ids_by_npi,
        args=request.args,
        snapshot_id=request.snapshot_id,
        matched_location_rows_by_npi=(outcome.matched_location_rows_by_npi if geo_context.budget is not None else None),
    )
    if providers_by_set is None:
        return None
    for provider_set_id in outcome.selected_provider_set_ids:
        providers_by_set.setdefault(provider_set_id, [])
    is_selection_exhausted = (
        outcome.is_exhausted
        if geo_context.budget is not None
        else outcome.is_exhausted and len(outcome.rank_by_key) < request.target_count
    )
    return _ProviderExpansionSelection(
        row_data=completion_rows,
        providers_by_set=providers_by_set,
        rank_by_key=outcome.rank_by_key,
        exhausted=is_selection_exhausted,
    )


async def _try_v4_fast_path_selection(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    *,
    is_geo_filter_requested: bool,
    declared_rate_count: int,
    is_provider_filter_requested: bool,
    cache_key: tuple[Any, ...] | None,
) -> tuple[bool, _ProviderExpansionSelection | None]:
    inferred_taxonomy_projection = serving_override(
        "_v4_inferred_taxonomy_projection_rule", _v4_inferred_taxonomy_projection_rule
    )(serving_tables, request.args)
    if is_geo_filter_requested:
        return False, None
    if inferred_taxonomy_projection is not None:
        projection_manifest, projection_rule = inferred_taxonomy_projection
        exact_inferred_selection = await serving_override(
            "_select_v4_taxonomy_expansion", _select_v4_taxonomy_expansion
        )(
            session,
            serving_tables,
            code_rows=request.code_rows,
            args=request.args,
            snapshot_id=request.snapshot_id,
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            target_count=request.target_count,
            descending=request.descending,
            projection_manifest=projection_manifest,
            projection_rule=projection_rule,
        )
        return True, _cache_provider_expansion_selection(cache_key, exact_inferred_selection)
    if bool(getattr(serving_tables, "uses_v4_graph", False)) and not is_provider_filter_requested:
        incremental_selection = await serving_override(
            "_select_v4_provider_expansion",
            _select_v4_provider_expansion,
        )(
            session,
            serving_tables,
            _IncrementalProviderExpansionRequest(
                code_rows=request.code_rows,
                args=request.args,
                snapshot_id=request.snapshot_id,
                source_trace_set_hash=request.source_trace_set_hash,
                network_names=request.network_names,
                target_count=request.target_count,
                descending=request.descending,
                declared_rate_count=declared_rate_count,
            ),
        )
        if incremental_selection is None:
            return True, None
        return True, _cache_provider_expansion_selection(cache_key, incremental_selection)
    return False, None


async def _select_strict_cost_loop_outcome(
    session,
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    geo_context: _StrictCostGeoContext,
    *,
    declared_rate_count: int,
    is_provider_filter_requested: bool,
) -> _StrictCostLoopOutcome | None:
    if geo_context.use_oversized_scope:
        return await _select_oversized_geo_provider_rows(session, serving_tables, request, geo_context)
    if geo_context.budget is None:
        return await _select_non_geo_provider_rows(
            session,
            serving_tables,
            request,
            declared_rate_count=declared_rate_count,
            is_provider_filter_requested=is_provider_filter_requested,
        )
    return await _select_bounded_geo_provider_rows(session, serving_tables, request, geo_context, declared_rate_count)


def _strict_cost_cache_key(
    serving_tables: PTG2ServingTables,
    request: _ProviderExpansionRequest,
    *,
    is_geo_filter_requested: bool,
) -> tuple[Any, ...] | None:
    if is_geo_filter_requested:
        return None
    return _provider_expansion_selection_cache_key(
        serving_tables,
        code_rows=request.code_rows,
        args=request.args,
        snapshot_id=request.snapshot_id,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        target_count=request.target_count,
        descending=request.descending,
    )


async def _strict_cost_provider_expansion_selection(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> _ProviderExpansionSelection | None:
    """Expand cost-ordered rates until the requested provider prefix is complete."""
    request = _ProviderExpansionRequest(**request_options)
    is_geo_filter_requested = (
        _has_location_filter(dict(request.args), include_npi=False) or parse_min_address_sources(request.args) > 0
    )
    cache_key = _strict_cost_cache_key(serving_tables, request, is_geo_filter_requested=is_geo_filter_requested)
    if cache_key is not None and (cached := _provider_expansion_selection_from_cache(cache_key)) is not None:
        return cached
    declared_rate_count = (
        serving_override("_declared_geo_rate_count", _declared_geo_rate_count)(request.code_rows)
        if is_geo_filter_requested
        else sum(max(int(code_row.get("rate_count") or 0), 0) for code_row in request.code_rows)
    )
    if declared_rate_count <= 0:
        return _ProviderExpansionSelection([], {}, {}, True)
    is_provider_filter_requested = serving_override(
        "_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested
    )(dict(request.args))
    is_handled, fast_path_selection = await _try_v4_fast_path_selection(
        session,
        serving_tables,
        request,
        is_geo_filter_requested=is_geo_filter_requested,
        declared_rate_count=declared_rate_count,
        is_provider_filter_requested=is_provider_filter_requested,
        cache_key=cache_key,
    )
    if is_handled:
        return fast_path_selection
    geo_context = await _prepare_strict_cost_geo_context(
        session,
        serving_tables,
        request,
        is_geo_filter_requested=is_geo_filter_requested,
        declared_rate_count=declared_rate_count,
    )
    if geo_context is None:
        return None
    outcome = await _select_strict_cost_loop_outcome(
        session,
        serving_tables,
        request,
        geo_context,
        declared_rate_count=declared_rate_count,
        is_provider_filter_requested=is_provider_filter_requested,
    )
    if outcome is None:
        return None
    selection = await _complete_strict_cost_selection(
        session, serving_tables, request, geo_context, outcome, declared_rate_count
    )
    return None if selection is None else _cache_provider_expansion_selection(cache_key, selection)

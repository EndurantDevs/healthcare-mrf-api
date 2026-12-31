# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Geographic provider expansion batching, filtered ranking, and completion."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import (
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from typing import Any

from api.ptg2_db_sidecars import ForwardReadBudgetExceeded
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_types import (
    PTG2ServingTables,
    _V4PatternCompletionRequest,
)
from api.ptg2_v4_graph import (
    v4_graph_request_scope,
    v4_graph_taxonomy_projection_scope,
)
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import PTG2LocationScopeError
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import (
    _GEO_PROVIDER_SCOPE_ERROR,
    _GeoRateSelectionBudget,
    _rate_row_provider_count,
    _V4GeoRateForwardLimits,
)
from api.ptg_serving.expansion.cache import (
    _filtered_provider_npis_for_expansion_set,
    _provider_expansion_key,
    _ProviderExpansionKey,
)
from api.ptg_serving.expansion.geo_rates import (
    _exact_geo_rate_member_npis,
    _geo_rate_provider_counts,
    _oversized_geo_code_provider_sets,
)
from api.ptg_serving.expansion.v4_taxonomy_pattern import _v4_pattern_completion_rows
from api.ptg_serving.expansion.v4_taxonomy_shared import (
    _v4_direct_npi_memberships,
    _v4_direct_set_ids,
)
from api.ptg_serving.hydration.enrichment import _ptg2_manifest_location_match_limit
from api.ptg_serving.hydration.membership_rows import _membership_location_rows
from api.ptg_serving.manifests.forward_pages import (
    _manifest_code_rows_by_key,
    _manifest_response_row_order,
)
from api.ptg_serving.manifests.scope import _provider_set_ids_for_keys
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _geo_matched_npis_by_set(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    provider_set_ids_by_npi: Mapping[int, Sequence[str]],
    matched_location_rows_by_npi: dict[int, dict[str, Any]],
) -> dict[str, list[int]] | None:
    """Match one exact provider-set union against bounded geo rows."""

    matched_npis_by_set = {
        provider_set_id: []
        for provider_set_ids in provider_set_ids_by_npi.values()
        for provider_set_id in provider_set_ids
    }
    candidate_npis = tuple(provider_set_ids_by_npi)
    chunk_size = max(serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)(), 1)
    for chunk_start in range(0, len(candidate_npis), chunk_size):
        candidate_chunk = candidate_npis[chunk_start : chunk_start + chunk_size]
        location_rows = await serving_override("_membership_location_rows", _membership_location_rows)(
            session,
            serving_tables,
            dict(args),
            candidate_npis=candidate_chunk,
            limit=len(candidate_chunk),
            offset=0,
        )
        if location_rows is None:
            return None
        candidate_npi_set = set(candidate_chunk)
        for location_row in location_rows:
            if location_row.get("npi") in (None, ""):
                continue
            npi = int(location_row["npi"])
            if npi not in candidate_npi_set:
                raise PTG2ManifestArtifactError("PTG2 geo membership escaped its provider-set scope")
            matched_location_rows_by_npi.setdefault(npi, dict(location_row))
            for provider_set_id in provider_set_ids_by_npi[npi]:
                matched_npis_by_set[provider_set_id].append(npi)
    return matched_npis_by_set


async def _is_geo_provider_expansion_batch_loaded(
    session,
    serving_tables: PTG2ServingTables,
    rate_rows: Sequence[Mapping[str, Any]],
    args: Mapping[str, Any],
    budget: _GeoRateSelectionBudget,
    npis_by_set: dict[str, tuple[int, ...]],
    matched_location_rows_by_npi: dict[int, dict[str, Any]],
) -> bool:
    """Batch one sealed rate page through exact membership and geography."""

    provider_counts_by_id = _geo_rate_provider_counts(
        rate_rows,
        budget.provider_counts_by_id,
    )
    if not provider_counts_by_id:
        return True
    if budget.claim_provider_sets(provider_counts_by_id) is None:
        raise PTG2LocationScopeError(_GEO_PROVIDER_SCOPE_ERROR)
    complete_npis_by_set = await serving_override("_exact_geo_rate_member_npis", _exact_geo_rate_member_npis)(
        session,
        serving_tables,
        provider_counts_by_id,
    )
    provider_set_ids_by_npi: dict[int, list[str]] = defaultdict(list)
    for provider_set_id, provider_npis in complete_npis_by_set.items():
        npis_by_set[provider_set_id] = ()
        for npi in provider_npis:
            provider_set_ids_by_npi[int(npi)].append(provider_set_id)
    matched_npis_by_set = await serving_override("_geo_matched_npis_by_set", _geo_matched_npis_by_set)(
        session,
        serving_tables,
        args,
        provider_set_ids_by_npi,
        matched_location_rows_by_npi,
    )
    if matched_npis_by_set is None:
        return False
    npis_by_set.update(
        {provider_set_id: tuple(matched_npis) for provider_set_id, matched_npis in matched_npis_by_set.items()}
    )
    return True


def _next_geo_provider_expansion_batch(
    rate_rows: Sequence[Mapping[str, Any]],
    start: int,
    budget: _GeoRateSelectionBudget,
    *,
    maximum_possible_results: int | None,
) -> list[Mapping[str, Any]]:
    """Take the largest ordered set batch that fits the remaining sealed caps."""

    remaining_members = budget.maximum_candidate_members - budget.candidate_members
    remaining_sets = min(
        budget.caps.maximum_provider_sets,
        budget.maximum_geo_provider_sets - len(budget.provider_set_ids),
    )
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    new_provider_counts_by_id: dict[str, int] = {}
    batch_rows: list[Mapping[str, Any]] = []
    possible_results = 0
    for rate_row in rate_rows[max(int(start), 0) :]:
        provider_set_id = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 geo rate row is missing its provider-set identity")
        provider_count = _rate_row_provider_count(rate_row)
        if provider_count is None:
            raise PTG2ManifestArtifactError("PTG2 geo rate row is missing its provider count")
        known_count = budget.provider_counts_by_id.get(provider_set_id)
        batch_count = new_provider_counts_by_id.get(provider_set_id)
        if known_count is not None and known_count != provider_count:
            raise PTG2ManifestArtifactError("PTG2 geo rate rows disagree on their provider-set count")
        if batch_count is not None and batch_count != provider_count:
            raise PTG2ManifestArtifactError("PTG2 geo rate rows disagree on their provider-set count")
        if known_count is None and batch_count is None:
            if (
                len(new_provider_counts_by_id) >= remaining_sets
                or sum(new_provider_counts_by_id.values()) + provider_count > remaining_members
            ):
                break
            new_provider_counts_by_id[provider_set_id] = provider_count
        batch_rows.append(rate_row)
        possible_results += provider_count
        if maximum_possible_results is not None and possible_results >= max(int(maximum_possible_results), 1):
            break
    if not batch_rows:
        raise PTG2LocationScopeError(_GEO_PROVIDER_SCOPE_ERROR)
    return batch_rows


@dataclass(frozen=True)
class _GeoProviderCompletionRequest:
    code_rows: list[Mapping[str, Any]]
    serving_rows: list[dict[str, Any]]
    selected_npis: tuple[int, ...]
    filtered_npis_by_set: Mapping[str, tuple[int, ...]]
    source_trace_set_hash: str | None
    network_names: list[str]
    descending: bool
    is_source_exhausted: bool
    budget: _GeoRateSelectionBudget
    forward_limits: _V4GeoRateForwardLimits


async def _geo_completion_provider_set_keys(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoProviderCompletionRequest,
) -> tuple[dict[int, tuple[int, ...]], tuple[int, ...]]:
    """Resolve selected-NPI memberships and their exact code intersection."""

    request.budget.require_graph_batch_capacity()
    with (
        v4_graph_request_scope(),
        serving_override("v4_graph_taxonomy_projection_scope", v4_graph_taxonomy_projection_scope)(
            maximum_members=request.forward_limits.maximum_projection_members,
            maximum_pages=request.forward_limits.scan_budget.maximum_fragments,
            maximum_bytes=request.forward_limits.scan_budget.maximum_raw_payload_bytes,
            maximum_batches=request.forward_limits.maximum_graph_batches,
        ),
    ):
        provider_set_keys_by_npi = await serving_override("_v4_direct_npi_memberships", _v4_direct_npi_memberships)(
            session,
            serving_tables,
            request.selected_npis,
            max_members=request.forward_limits.maximum_retained_memberships,
        )
    candidate_provider_set_keys = tuple(
        sorted(
            {
                int(provider_set_key)
                for provider_set_keys in provider_set_keys_by_npi.values()
                for provider_set_key in provider_set_keys
            }
        )
    )
    if not candidate_provider_set_keys:
        raise PTG2ManifestArtifactError("PTG2 geo selected-provider completion has no provider sets")
    completion_provider_set_keys = await serving_override(
        "_oversized_geo_code_provider_sets", _oversized_geo_code_provider_sets
    )(
        session,
        serving_tables,
        tuple(_manifest_code_rows_by_key(request.code_rows)),
        candidate_provider_set_keys,
        request.budget,
        request.forward_limits.maximum_retained_memberships,
        request.forward_limits.maximum_code_sets,
    )
    return provider_set_keys_by_npi, completion_provider_set_keys


async def _geo_completion_memberships(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoProviderCompletionRequest,
    provider_set_keys_by_npi: Mapping[int, tuple[int, ...]],
    completion_provider_set_keys: tuple[int, ...],
) -> tuple[dict[int, str], dict[int, tuple[str, ...]]]:
    """Validate exact selected-provider memberships and charge their union."""

    provider_set_id_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
        session,
        serving_tables,
        completion_provider_set_keys,
    )
    if set(provider_set_id_by_key) != set(completion_provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 geo completion references an unknown provider set")
    provider_set_ids_by_npi = _v4_direct_set_ids(
        request.selected_npis,
        provider_set_keys_by_npi,
        provider_set_id_by_key,
    )
    if any(
        not {
            provider_set_id
            for provider_set_id, provider_npis in request.filtered_npis_by_set.items()
            if npi in provider_npis
        }.issubset(provider_set_ids_by_npi.get(npi, ()))
        for npi in request.selected_npis
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 scoped NPI completion is missing a ranked membership")
    completion_provider_set_ids = tuple(
        dict.fromkeys(
            provider_set_id for npi in request.selected_npis for provider_set_id in provider_set_ids_by_npi[npi]
        )
    )
    request.budget.claim_completion_provider_sets(completion_provider_set_ids)
    return provider_set_id_by_key, provider_set_ids_by_npi


async def _geo_completion_rate_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoProviderCompletionRequest,
    completion_provider_set_keys: tuple[int, ...],
    provider_set_id_by_key: Mapping[int, str],
) -> list[dict[str, Any]]:
    """Read the exact completion rows under the sealed forward budget."""

    try:
        completion_rows, completion_provider_set_id_by_key = await serving_override(
            "_v4_pattern_completion_rows", _v4_pattern_completion_rows
        )(
            session,
            serving_tables,
            _V4PatternCompletionRequest(
                code_rows=request.code_rows,
                prefix_rows=request.serving_rows,
                candidate_provider_set_keys=completion_provider_set_keys,
                source_trace_set_hash=request.source_trace_set_hash,
                network_names=request.network_names,
                descending=request.descending,
                is_source_exhausted=request.is_source_exhausted,
                maximum_occurrences=(
                    len(request.serving_rows)
                    + max(
                        request.budget.caps.maximum_rate_rows - request.budget.rate_rows,
                        0,
                    )
                ),
                maximum_code_sets=min(
                    request.forward_limits.maximum_code_sets,
                    request.budget.maximum_geo_provider_sets,
                ),
                scan_budget=request.forward_limits.scan_budget,
            ),
        )
    except ForwardReadBudgetExceeded as exc:
        raise PTG2OnlineWorkBudgetExceeded("forward_scan") from exc
    if completion_provider_set_id_by_key != provider_set_id_by_key:
        raise PTG2ManifestArtifactError("PTG2 geo completion disagrees with its provider-code scope")
    if not request.is_source_exhausted:
        request.budget.claim_rate_page(len(completion_rows))
    return completion_rows


async def _geo_provider_expansion_completion(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoProviderCompletionRequest,
) -> tuple[list[dict[str, Any]], dict[int, tuple[str, ...]]]:
    """Complete selected NPIs through the bounded filtered-reverse path."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    if (
        request.is_source_exhausted
        and request.serving_rows
        and all(
            (provider_set_id := manifest_id_fn(serving_row.get("provider_set_global_id_128")))
            and provider_set_id in request.filtered_npis_by_set
            for serving_row in request.serving_rows
        )
    ):
        provider_set_ids_by_npi = {
            npi: tuple(
                provider_set_id
                for provider_set_id, provider_npis in (request.filtered_npis_by_set.items())
                if npi in provider_npis
            )
            for npi in request.selected_npis
        }
        if any(not provider_set_ids_by_npi[npi] for npi in request.selected_npis):
            raise PTG2ManifestArtifactError("PTG2 exhausted geo completion lost a selected membership")
        return list(request.serving_rows), provider_set_ids_by_npi

    keys_by_npi, completion_keys = await _geo_completion_provider_set_keys(session, serving_tables, request)
    set_id_by_key, set_ids_by_npi = await _geo_completion_memberships(
        session, serving_tables, request, keys_by_npi, completion_keys
    )
    completion_rows = await _geo_completion_rate_rows(session, serving_tables, request, completion_keys, set_id_by_key)
    return completion_rows, set_ids_by_npi


@dataclass(frozen=True)
class _FilteredProviderExpansionRequest:
    row_data: list[dict[str, Any]]
    args: Mapping[str, Any]
    target_count: int
    npis_by_set: dict[str, tuple[int, ...]]
    geo_budget: _GeoRateSelectionBudget | None = None
    complete_price_key_boundary: bool = False
    scan_to_exhaustion: bool = False


async def _provider_expansion_npis_for_row(
    session,
    serving_tables: PTG2ServingTables,
    request: _FilteredProviderExpansionRequest,
    serving_row: Mapping[str, Any],
    *,
    manifest_id_fn: Any = None,
    filtered_npis_fn: Any = None,
) -> tuple[str, tuple[int, ...]]:
    """Return the authenticated set identity and filtered provider members."""

    resolved_manifest_id_fn = (
        manifest_id_fn if manifest_id_fn is not None else serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    )
    provider_set_id = resolved_manifest_id_fn(serving_row.get("provider_set_global_id_128"))
    if not provider_set_id:
        raise PTG2ManifestArtifactError("PTG2 strict V3 rate is missing its provider-set identity")
    if provider_set_id not in request.npis_by_set:
        if request.geo_budget is not None:
            raise PTG2ManifestArtifactError("PTG2 geo provider expansion missed its sealed set batch")
        resolved_filtered_fn = (
            filtered_npis_fn
            if filtered_npis_fn is not None
            else serving_override(
                "_filtered_provider_npis_for_expansion_set", _filtered_provider_npis_for_expansion_set
            )
        )
        request.npis_by_set[provider_set_id] = await resolved_filtered_fn(
            session,
            serving_tables,
            provider_set_id,
            request.args,
            target_count=request.target_count,
        )
    return provider_set_id, request.npis_by_set[provider_set_id]


async def _rank_filtered_provider_expansion_prefix(
    session,
    serving_tables: PTG2ServingTables,
    request: _FilteredProviderExpansionRequest,
) -> tuple[
    dict[_ProviderExpansionKey, int],
    tuple[int, ...],
    tuple[str, ...],
]:
    """Rank a provider-filtered prefix without expanding every rate member."""

    rank_by_key: dict[_ProviderExpansionKey, int] = {}
    selected_npi_order_by_value: dict[int, None] = {}
    selected_provider_set_order_by_id: dict[str, None] = {}
    boundary_price_key: int | None = None
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    filtered_npis_fn = serving_override(
        "_filtered_provider_npis_for_expansion_set", _filtered_provider_npis_for_expansion_set
    )
    for serving_row in request.row_data:
        row_price_key = _manifest_response_row_order(serving_row)[0]
        if (
            request.complete_price_key_boundary
            and boundary_price_key is not None
            and row_price_key != boundary_price_key
        ):
            break
        provider_set_id, provider_npis = await _provider_expansion_npis_for_row(
            session,
            serving_tables,
            request,
            serving_row,
            manifest_id_fn=manifest_id_fn,
            filtered_npis_fn=filtered_npis_fn,
        )
        for npi in provider_npis:
            key = _provider_expansion_key(serving_row, npi=npi)
            if key in rank_by_key:
                continue
            rank_by_key[key] = len(rank_by_key)
            selected_provider_set_order_by_id[provider_set_id] = None
            selected_npi_order_by_value[int(npi)] = None
            if len(rank_by_key) < request.target_count:
                continue
            if request.scan_to_exhaustion:
                continue
            if request.complete_price_key_boundary:
                boundary_price_key = row_price_key
                continue
            return (
                rank_by_key,
                tuple(selected_npi_order_by_value),
                tuple(selected_provider_set_order_by_id),
            )
    return (
        rank_by_key,
        tuple(selected_npi_order_by_value),
        tuple(selected_provider_set_order_by_id),
    )

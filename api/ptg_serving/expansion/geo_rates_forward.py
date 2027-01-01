# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Forward-first 3-tier geo rate selection state, hot-prefix probing, and Page-0 helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import _GeoRateSelectionBudget
from api.ptg_serving.hydration.enrichment import _ptg2_manifest_location_match_limit
from api.ptg_serving.hydration.membership_rows import _membership_npi_rows
from api.ptg_serving.v4_graph.lookups import _provider_npis_for_sets
from api.ptg_serving.v4_graph.sources import _v4_hot_prefix_limits
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_TIER3_SINGLE_SET_CHUNK_SIZE = 1000


@dataclass
class _ForwardSelectionState:
    """Mutable per-request state shared across 3-tier forward geo rate selection helpers."""

    budget: _GeoRateSelectionBudget
    hot_target: int
    effective_max_sets: int
    effective_max_batches: int
    selected_rows: list[dict[str, Any]] = field(default_factory=list)
    eligibility_by_set: dict[str, bool] = field(default_factory=dict)
    checked_prefix_by_set: dict[str, tuple[int, ...]] = field(default_factory=dict)
    geo_match_by_npi: dict[int, bool] = field(default_factory=dict)
    reverse_geo_scope: tuple[tuple[int, ...], bool] | None = None
    reverse_geo_limit: int = 0
    local_npi_set: frozenset[int] | None = None
    local_npi_keys: tuple[int, ...] | None = None
    local_first_members: frozenset[int] | None = None
    eligible_group_keys: set[int] = field(default_factory=set)
    ineligible_group_keys: set[int] = field(default_factory=set)
    geo_match_by_npi_key: dict[int, bool] = field(default_factory=dict)
    set_key_by_id: dict[str, int] = field(default_factory=dict)
    speculative_charged_by_set: dict[str, int] = field(default_factory=dict)
    tier3_forward_probed_members: int = 0
    stop_on_exhausted_reverse_scope: bool = False
    handover_to_oversized: bool = False
    resume_rate_offset: int = 0
    resume_buffered_rows: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True)
class _ForwardResumeCursor:
    """Continuation cursor for resuming forward geo rate selection after a Page-0 probe."""

    state: _ForwardSelectionState
    rate_offset: int = 0
    buffered_rows: tuple[dict[str, Any], ...] = ()


def _new_forward_selection_state(
    serving_tables: PTG2ServingTables,
    budget: _GeoRateSelectionBudget,
    *,
    maximum_rate_rows: int,
) -> _ForwardSelectionState:
    """Initialize bounded state for 3-tier forward geo rate selection."""
    hot_target = (
        serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables).target
        if serving_tables.uses_v4_graph
        else 201
    )
    is_expanded = maximum_rate_rows > budget.caps.maximum_rate_rows
    return _ForwardSelectionState(
        budget=budget,
        hot_target=hot_target,
        effective_max_sets=max(budget.maximum_geo_provider_sets, maximum_rate_rows)
        if is_expanded
        else budget.maximum_geo_provider_sets,
        effective_max_batches=max(budget.caps.maximum_graph_batches, (maximum_rate_rows // 16) + 16)
        if is_expanded
        else budget.caps.maximum_graph_batches,
    )


def _record_forward_row_set_keys(
    rate_rows: Sequence[Mapping[str, Any]],
    state: _ForwardSelectionState,
) -> None:
    """Capture integer provider_set_key values already present on forward rate rows."""
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    for rate_row in rate_rows:
        raw_key = rate_row.get("_ptg_provider_set_key")
        if raw_key is None:
            continue
        sid = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if sid and sid not in state.set_key_by_id:
            state.set_key_by_id[sid] = int(raw_key)


async def _has_geo_npi_probe_results(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    candidate_npis: Sequence[int],
    geo_match_by_npi: dict[int, bool],
    *,
    local_npi_set: frozenset[int] | None = None,
) -> bool:
    """Check uncached candidate NPIs against geo assurance and update the request memo map."""
    uncached_npis = tuple(sorted({int(npi) for npi in candidate_npis if int(npi) not in geo_match_by_npi}))
    if not uncached_npis:
        return True
    if local_npi_set is not None:
        for npi in uncached_npis:
            geo_match_by_npi[npi] = npi in local_npi_set
        return True
    chunk_size = max(serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)(), 1)
    membership_fn = serving_override("_membership_npi_rows", _membership_npi_rows)
    for chunk_start in range(0, len(uncached_npis), chunk_size):
        chunk = uncached_npis[chunk_start : chunk_start + chunk_size]
        location_rows = await membership_fn(
            session, serving_tables, args, candidate_npis=chunk, limit=len(chunk), offset=0
        )
        if location_rows is None:
            return False
        chunk_set = set(chunk)
        matched_chunk_npis: set[int] = set()
        for location_row in location_rows:
            raw_npi = location_row.get("npi")
            if raw_npi in (None, ""):
                continue
            npi = int(raw_npi)
            if npi not in chunk_set:
                raise PTG2ManifestArtifactError("PTG2 geo membership escaped its candidate NPI scope")
            matched_chunk_npis.add(npi)
        for npi in chunk:
            geo_match_by_npi[npi] = npi in matched_chunk_npis
    return True


async def _probe_tier3_npi_chunks(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    probe_npis: tuple[int, ...],
    geo_match_by_npi: dict[int, bool],
) -> bool | None:
    """Probe remaining Tier-3 candidate NPIs in bounded chunks with limit=1 early exit."""
    match_limit = max(serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)(), 1)
    chunk_size = min(_TIER3_SINGLE_SET_CHUNK_SIZE, match_limit)
    membership_fn = serving_override("_membership_npi_rows", _membership_npi_rows)
    for chunk_start in range(0, len(probe_npis), chunk_size):
        chunk = probe_npis[chunk_start : chunk_start + chunk_size]
        location_rows = await membership_fn(session, serving_tables, args, candidate_npis=chunk, limit=1, offset=0)
        if location_rows is None:
            return None
        chunk_set = set(chunk)
        matched_npis = [
            int(location_row["npi"]) for location_row in location_rows if location_row.get("npi") not in (None, "")
        ]
        if matched_npis:
            for matched_npi in matched_npis:
                if matched_npi not in chunk_set:
                    raise PTG2ManifestArtifactError("PTG2 geo membership escaped its candidate NPI scope")
                geo_match_by_npi[matched_npi] = True
            return True
        for npi in chunk:
            geo_match_by_npi[npi] = False
    return False


def _collect_guaranteed_large_set_ids(
    rate_rows: Sequence[Mapping[str, Any]],
    small_counts: Mapping[str, int],
    state: _ForwardSelectionState,
    normalized_target: int,
) -> list[str]:
    """Identify large sets strictly ahead of the target_count-th potentially-matching small row."""
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    guaranteed_large_ids: list[str] = []
    potential_hits = len(state.selected_rows)
    for rate_row in rate_rows:
        sid = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not sid:
            raise PTG2ManifestArtifactError("PTG2 geo rate row lost its provider-set identity")
        if sid in state.eligibility_by_set:
            if state.eligibility_by_set[sid]:
                potential_hits += 1
                if potential_hits >= normalized_target:
                    break
        elif sid in small_counts:
            potential_hits += 1
            if potential_hits >= normalized_target:
                break
        elif sid not in state.checked_prefix_by_set and sid not in guaranteed_large_ids:
            guaranteed_large_ids.append(sid)
    return guaranteed_large_ids


async def _has_tier1_small_set_results(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    small_counts: Mapping[str, int],
    state: _ForwardSelectionState,
) -> bool:
    """Resolve complete hot-prefix membership for small sets on the current rate page."""
    if not small_counts:
        return True
    small_members = sum(small_counts.values())
    if (
        state.budget.candidate_members + small_members > state.budget.maximum_candidate_members
        or state.budget.graph_batches >= state.effective_max_batches
    ):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    state.budget.candidate_members += small_members
    state.budget.graph_batches += 1
    provider_npis_fn = serving_override("_provider_npis_for_sets", _provider_npis_for_sets)
    small_npis_by_set = await provider_npis_fn(
        session, serving_tables, tuple(small_counts), limit_per_set=state.hot_target
    )
    if set(small_npis_by_set) != set(small_counts) or any(
        len(small_npis_by_set.get(sid, ())) != cnt for sid, cnt in small_counts.items()
    ):
        raise PTG2ManifestArtifactError("PTG2 geo rate membership disagrees with its provider count")
    all_small_npis = [int(npi) for npis in small_npis_by_set.values() for npi in npis]
    if not await _has_geo_npi_probe_results(
        session,
        serving_tables,
        args,
        all_small_npis,
        state.geo_match_by_npi,
        local_npi_set=state.local_npi_set,
    ):
        return False
    for sid, npis in small_npis_by_set.items():
        state.eligibility_by_set[sid] = any(state.geo_match_by_npi.get(int(npi), False) for npi in npis)
    return True


async def _has_tier1_prefix_results(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    small_counts: Mapping[str, int],
    guaranteed_large_ids: Sequence[str],
    state: _ForwardSelectionState,
) -> bool:
    """Resolve small sets and guaranteed Tier-2 large prefixes in a single graph + geo batch."""
    if not small_counts and not guaranteed_large_ids:
        return True
    if not guaranteed_large_ids:
        return await _has_tier1_small_set_results(session, serving_tables, args, small_counts, state)
    combined_members = sum(small_counts.values()) + len(guaranteed_large_ids) * state.hot_target
    if (
        state.budget.candidate_members + combined_members > state.budget.maximum_candidate_members
        or state.budget.graph_batches >= state.effective_max_batches
    ):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    state.budget.candidate_members += combined_members
    state.budget.graph_batches += 1
    combined_ids = tuple((*small_counts.keys(), *guaranteed_large_ids))
    provider_npis_fn = serving_override("_provider_npis_for_sets", _provider_npis_for_sets)
    npis_by_set = await provider_npis_fn(session, serving_tables, combined_ids, limit_per_set=state.hot_target)
    if set(npis_by_set) != set(combined_ids):
        raise PTG2ManifestArtifactError("PTG2 geo rate membership disagrees with its provider count")
    if any(len(npis_by_set.get(sid, ())) != cnt for sid, cnt in small_counts.items()) or any(
        len(npis_by_set.get(sid, ())) != min(state.budget.provider_counts_by_id[sid], state.hot_target)
        for sid in guaranteed_large_ids
    ):
        raise PTG2ManifestArtifactError("PTG2 geo rate membership disagrees with its provider count")
    all_npis = [int(npi) for npis in npis_by_set.values() for npi in npis]
    if not await _has_geo_npi_probe_results(
        session,
        serving_tables,
        args,
        all_npis,
        state.geo_match_by_npi,
        local_npi_set=state.local_npi_set,
    ):
        return False
    for sid in small_counts:
        state.eligibility_by_set[sid] = any(state.geo_match_by_npi.get(int(npi), False) for npi in npis_by_set[sid])
    for sid in guaranteed_large_ids:
        prefix_npis = tuple(int(npi) for npi in npis_by_set[sid])
        state.checked_prefix_by_set[sid] = prefix_npis
        if any(state.geo_match_by_npi.get(npi, False) for npi in prefix_npis):
            state.eligibility_by_set[sid] = True
    return True


def _collect_needed_large_set_ids(
    rate_rows: Sequence[Mapping[str, Any]],
    state: _ForwardSelectionState,
    normalized_target: int,
) -> list[str]:
    """Identify large unresolved sets strictly preceding target_count confirmed hits."""
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    needed_large_ids: list[str] = []
    definite_hits = len(state.selected_rows)
    for rate_row in rate_rows:
        sid = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not sid:
            raise PTG2ManifestArtifactError("PTG2 geo rate row lost its provider-set identity")
        if sid in state.eligibility_by_set:
            if state.eligibility_by_set[sid]:
                definite_hits += 1
                if definite_hits >= normalized_target:
                    break
        elif sid not in state.checked_prefix_by_set and sid not in needed_large_ids:
            needed_large_ids.append(sid)
    return needed_large_ids


async def _has_tier2_large_prefix_results(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    needed_large_ids: Sequence[str],
    state: _ForwardSelectionState,
) -> bool:
    """Short-circuit positive large sets via their sealed hot prefixes."""
    if not needed_large_ids:
        return True
    tier2_members = len(needed_large_ids) * state.hot_target
    if (
        state.budget.candidate_members + tier2_members > state.budget.maximum_candidate_members
        or state.budget.graph_batches >= state.effective_max_batches
    ):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    state.budget.candidate_members += tier2_members
    state.budget.graph_batches += 1
    provider_npis_fn = serving_override("_provider_npis_for_sets", _provider_npis_for_sets)
    prefix_by_set = await provider_npis_fn(
        session, serving_tables, tuple(needed_large_ids), limit_per_set=state.hot_target
    )
    if set(prefix_by_set) != set(needed_large_ids) or any(
        len(prefix_by_set.get(sid, ())) != min(state.budget.provider_counts_by_id[sid], state.hot_target)
        for sid in needed_large_ids
    ):
        raise PTG2ManifestArtifactError("PTG2 geo rate membership disagrees with its provider count")
    all_prefix_npis = [int(npi) for npis in prefix_by_set.values() for npi in npis]
    if not await _has_geo_npi_probe_results(
        session,
        serving_tables,
        args,
        all_prefix_npis,
        state.geo_match_by_npi,
        local_npi_set=state.local_npi_set,
    ):
        return False
    for sid in needed_large_ids:
        prefix_npis = tuple(int(npi) for npi in prefix_by_set[sid])
        state.checked_prefix_by_set[sid] = prefix_npis
        if any(state.geo_match_by_npi.get(npi, False) for npi in prefix_npis):
            state.eligibility_by_set[sid] = True
    return True


def _page0_confirmed_prefix_rows(
    page0_rows: Sequence[dict[str, Any]],
    state: _ForwardSelectionState,
    normalized_target: int,
) -> tuple[list[dict[str, Any]], bool]:
    """Collect confirmed eligible rows ahead of the first unresolved Tier-3 set."""
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    confirmed_rows: list[dict[str, Any]] = []
    has_unresolved_ahead = False
    for rate_row in page0_rows:
        sid = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not sid:
            raise PTG2ManifestArtifactError("PTG2 geo rate row lost its provider-set identity")
        if sid not in state.eligibility_by_set:
            has_unresolved_ahead = True
            break
        if state.eligibility_by_set[sid]:
            confirmed_rows.append(rate_row)
            if len(confirmed_rows) >= normalized_target:
                break
    return confirmed_rows, has_unresolved_ahead


def _seed_forward_state_reverse_scope(
    state: _ForwardSelectionState,
    oversized_budget: _GeoRateSelectionBudget,
) -> None:
    """Carry over any reverse-geo probe result so forward fallback never repeats a failed ZCTA scan."""
    if oversized_budget.reverse_geo_scope is None or state.reverse_geo_scope is not None:
        return
    candidate_npis, is_exhausted, candidate_limit = oversized_budget.reverse_geo_scope
    state.reverse_geo_scope = (candidate_npis, is_exhausted)
    state.reverse_geo_limit = candidate_limit
    if is_exhausted:
        state.local_npi_set = frozenset(candidate_npis)


def _carry_reverse_geo_scope_to_budget(
    state: _ForwardSelectionState,
    budget: _GeoRateSelectionBudget,
) -> None:
    """Carry a complete forward reverse-geo scope onto a fallback budget without re-running SQL."""
    if state.reverse_geo_scope is None or budget.reverse_geo_scope is not None:
        return
    candidate_npis, is_exhausted = state.reverse_geo_scope
    match_limit = max(serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)(), 1)
    effective_limit = min(match_limit, budget.maximum_candidate_members)
    if not is_exhausted and state.reverse_geo_limit < effective_limit:
        return
    carried_limit = max(state.reverse_geo_limit, len(candidate_npis), 1)
    budget.reverse_geo_scope = (candidate_npis, is_exhausted, carried_limit)
    budget.candidate_members = min(
        budget.candidate_members + len(candidate_npis),
        budget.maximum_candidate_members,
    )

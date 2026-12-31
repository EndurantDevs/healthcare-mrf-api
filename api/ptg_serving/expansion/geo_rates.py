# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Geographic rate eligibility, bounded prefix selection, and oversized geo scopes."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import (
    Mapping,
    Sequence,
)
from contextlib import nullcontext
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy.exc import SQLAlchemyError

from api.ptg2_db_serving_v3_pages import PTG2_SERVING_BINARY_V3_PAGE_ROWS
from api.ptg2_db_sidecars import (
    ForwardReadBudget,
    lookup_shared_provider_code_intersections_from_db,
)
from api.ptg2_geo_policy import provider_address_geo_references
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_shared_blocks import PTG2SharedBlockError
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import (
    load_v4_graph_root,
    load_v4_relation_manifest,
    v4_graph_taxonomy_projection_scope,
)
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import PTG2_SCHEMA, PTG2LocationScopeError
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import (
    _geo_rate_selection_budget,
    _GeoRateSelection,
    _GeoRateSelectionBudget,
    _is_v4_member_limit,
    _rate_row_provider_count,
    _v4_direct_io_multiplier,
    _v4_geo_rate_forward_limits,
    _v4_rate_scope_set_ids,
    _V4GeoRateForwardLimits,
)
from api.ptg_serving.graph_location.candidates import (
    _is_graph_location_source_exhausted,
    _shared_provider_set_keys_by_npi,
)
from api.ptg_serving.hydration.enrichment import (
    _filter_npis_by_taxonomy,
    _is_ptg2_provider_filter_requested,
    _ptg2_manifest_location_match_limit,
)
from api.ptg_serving.hydration.membership_rows import _membership_npi_rows
from api.ptg_serving.manifests.forward_pages import (
    _manifest_code_group_rate_count,
    _manifest_code_rows_by_key,
)
from api.ptg_serving.manifests.forward_rows import _merge_manifest_code_variant_rows
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _required_shared_snapshot_key,
)
from api.ptg_serving.v4_graph.lookups import _provider_npis_for_sets
from api.ptg_serving.v4_graph.sources import _v4_hot_prefix_limits
from api.ptg_serving.v4_graph.traversal import _v4_sets_by_npi
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_DENSE_REVERSE_GRAPH_DEGREE_THRESHOLD = 32.0
_DENSE_REVERSE_GRAPH_PRODUCT_THRESHOLD = 1024.0
_DENSE_FORWARD_MAX_RATE_ROWS = 1024
_TIER3_SINGLE_SET_CHUNK_SIZE = 1000


def _geo_rate_provider_counts(
    rate_rows: Sequence[Mapping[str, Any]],
    known_provider_counts_by_id: Mapping[str, int],
) -> dict[str, int]:
    """Read authenticated counts for first-seen sets in one rate page."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    provider_counts_by_id: dict[str, int] = {}
    for rate_row in rate_rows:
        provider_set_id = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 geo rate row is missing its provider-set identity")
        provider_count = _rate_row_provider_count(rate_row)
        if provider_count is None:
            raise PTG2ManifestArtifactError("PTG2 geo rate row is missing its provider count")
        prior_count = known_provider_counts_by_id.get(provider_set_id)
        if prior_count is None:
            prior_count = provider_counts_by_id.setdefault(
                provider_set_id,
                provider_count,
            )
        if prior_count != provider_count:
            raise PTG2ManifestArtifactError("PTG2 geo rate rows disagree on their provider-set count")
    return provider_counts_by_id


async def _exact_geo_rate_member_npis(
    session,
    serving_tables: PTG2ServingTables,
    provider_counts_by_id: Mapping[str, int],
) -> dict[str, tuple[int, ...]]:
    """Expand one preflighted provider-set batch to exact member NPIs without hot-prefix poisoning."""

    if not provider_counts_by_id:
        return {}
    hot_target = (
        serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables).target
        if serving_tables.uses_v4_graph
        else None
    )
    provider_npis_fn = serving_override("_provider_npis_for_sets", _provider_npis_for_sets)
    if hot_target is not None:
        hot_ids = tuple(sid for sid, cnt in provider_counts_by_id.items() if cnt <= hot_target)
        cold_ids = tuple(sid for sid, cnt in provider_counts_by_id.items() if cnt > hot_target)
    else:
        hot_ids = tuple(provider_counts_by_id)
        cold_ids = ()
    npis_by_set: dict[str, tuple[int, ...]] = {}
    if hot_ids:
        max_hot = max(provider_counts_by_id[sid] for sid in hot_ids)
        hot_limit = min(max_hot + 1, hot_target) if hot_target is not None else max(max_hot + 1, 1)
        npis_by_set.update(
            await provider_npis_fn(
                session,
                serving_tables,
                hot_ids,
                limit_per_set=max(hot_limit, 1),
            )
        )
    if cold_ids:
        max_cold = max(provider_counts_by_id[sid] for sid in cold_ids)
        npis_by_set.update(
            await provider_npis_fn(
                session,
                serving_tables,
                cold_ids,
                limit_per_set=max(max_cold + 1, 1),
                use_prefix_cache=False,
            )
        )
    if set(npis_by_set) != set(provider_counts_by_id) or any(
        len(npis_by_set.get(provider_set_id, ())) != provider_count
        for provider_set_id, provider_count in provider_counts_by_id.items()
    ):
        raise PTG2ManifestArtifactError("PTG2 geo rate membership disagrees with its provider count")
    return {
        provider_set_id: tuple(int(npi) for npi in npis_by_set[provider_set_id])
        for provider_set_id in provider_counts_by_id
    }


async def _geo_eligible_provider_sets(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    npis_by_set: Mapping[str, tuple[int, ...]],
) -> set[str] | None:
    """Semi-join exact rate members against source-assured geo locations."""

    provider_set_ids_by_npi: dict[int, set[str]] = defaultdict(set)
    for provider_set_id, provider_npis in npis_by_set.items():
        for npi in provider_npis:
            provider_set_ids_by_npi[int(npi)].add(provider_set_id)
    if not provider_set_ids_by_npi:
        return set()
    candidate_npis = tuple(sorted(provider_set_ids_by_npi))
    chunk_size = max(serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)(), 1)
    eligible_provider_set_ids: set[str] = set()
    for chunk_start in range(0, len(candidate_npis), chunk_size):
        candidate_chunk = candidate_npis[chunk_start : chunk_start + chunk_size]
        location_rows = await serving_override("_membership_npi_rows", _membership_npi_rows)(
            session,
            serving_tables,
            args,
            candidate_npis=candidate_chunk,
            limit=len(candidate_chunk),
            offset=0,
        )
        if location_rows is None:
            return None
        for location_row in location_rows:
            raw_npi = location_row.get("npi")
            if raw_npi in (None, ""):
                continue
            npi = int(raw_npi)
            if npi not in provider_set_ids_by_npi:
                raise PTG2ManifestArtifactError("PTG2 geo membership escaped its candidate NPI scope")
            eligible_provider_set_ids.update(provider_set_ids_by_npi[npi])
        if eligible_provider_set_ids.issuperset(npis_by_set):
            break
    return eligible_provider_set_ids


def _reverse_geo_rate_set_ids(
    rate_rows: Sequence[Mapping[str, Any]],
    provider_counts_by_id: Mapping[str, int],
) -> dict[int, str]:
    """Bind one reverse rate scope to unique provider-set identities."""
    provider_set_id_by_key = {
        provider_set_key: provider_set_id
        for provider_set_key, provider_set_id in _v4_rate_scope_set_ids(
            rate_rows,
            None,
        ).items()
        if provider_set_id in provider_counts_by_id
    }
    if len(provider_set_id_by_key) != len(provider_counts_by_id) or set(provider_set_id_by_key.values()) != set(
        provider_counts_by_id
    ):
        raise PTG2ManifestArtifactError("PTG2 geo rate reverse scope lost a provider-set identity")
    return provider_set_id_by_key


async def _bounded_reverse_geo_npis(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    candidate_limit: int,
) -> tuple[tuple[int, ...], bool] | None:
    """Read one bounded geo scope and report whether its source ended."""

    location_rows = await serving_override("_membership_npi_rows", _membership_npi_rows)(
        session,
        serving_tables,
        args,
        candidate_npis=None,
        limit=candidate_limit,
        offset=0,
    )
    if location_rows is None:
        return None
    is_source_exhausted = not location_rows or _is_graph_location_source_exhausted(
        location_rows,
        candidate_limit,
    )
    candidate_npis = tuple(
        sorted(
            {int(location_row["npi"]) for location_row in location_rows if location_row.get("npi") not in (None, "")}
        )
    )
    return candidate_npis, is_source_exhausted


async def _cached_reverse_geo_scope(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    budget: _GeoRateSelectionBudget,
) -> tuple[tuple[int, ...], bool, int] | None:
    """Read and cache one bounded reverse-geo candidate scope."""

    if budget.reverse_geo_scope is not None:
        return budget.reverse_geo_scope
    candidate_limit = budget.maximum_candidate_members - budget.candidate_members
    if candidate_limit <= 0:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    bounded_geo_scope = await _bounded_reverse_geo_npis(
        session,
        serving_tables,
        args,
        candidate_limit,
    )
    if bounded_geo_scope is None:
        return None
    candidate_npis, is_source_exhausted = bounded_geo_scope
    budget.candidate_members += len(candidate_npis)
    if serving_override("_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested)(args):
        candidate_npis = await serving_override("_filter_npis_by_taxonomy", _filter_npis_by_taxonomy)(
            session,
            args,
            candidate_npis,
            limit=max(len(candidate_npis), 1),
        )
    budget.reverse_geo_scope = candidate_npis, is_source_exhausted, candidate_limit
    return budget.reverse_geo_scope


async def _reverse_geo_eligible_provider_sets(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_rows: Sequence[Mapping[str, Any]],
    provider_counts_by_id: Mapping[str, int],
    budget: _GeoRateSelectionBudget,
) -> set[str] | None:
    """Reverse-intersect one bounded geo scope with oversized V4 sets."""

    provider_set_id_by_key = _reverse_geo_rate_set_ids(
        rate_rows,
        provider_counts_by_id,
    )
    reverse_geo_scope = await serving_override("_cached_reverse_geo_scope", _cached_reverse_geo_scope)(
        session,
        serving_tables,
        args,
        budget,
    )
    if reverse_geo_scope is None:
        return None
    candidate_npis, is_source_exhausted, candidate_limit = reverse_geo_scope
    try:
        matches_by_npi = await serving_override("_shared_provider_set_keys_by_npi", _shared_provider_set_keys_by_npi)(
            session,
            serving_tables,
            candidate_npis,
            provider_set_id_by_key.keys(),
            max_members=candidate_limit,
        )
    except PTG2SharedBlockError as exc:
        if not _is_v4_member_limit(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    eligible_provider_set_keys = {
        int(provider_set_key) for provider_set_keys in matches_by_npi.values() for provider_set_key in provider_set_keys
    }
    # Eligibility is exact only after source exhaustion or a witness for every set.
    if not is_source_exhausted and not eligible_provider_set_keys.issuperset(provider_set_id_by_key):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    return {provider_set_id_by_key[provider_set_key] for provider_set_key in eligible_provider_set_keys}


async def _read_geo_rate_page(
    session,
    serving_tables: PTG2ServingTables,
    *,
    code_rows: Sequence[Mapping[str, Any]],
    network_names: list[str],
    page_limit: int,
    rate_offset: int,
    descending: bool,
    source_trace_set_hash: str | None,
) -> list[dict[str, Any]] | None:
    """Read one complete disjoint page in the requested cost order."""

    rate_rows = await serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)(
        session,
        serving_tables,
        code_rows=code_rows,
        provider_set_keys=None,
        source_trace_set_hash=source_trace_set_hash,
        network_names=network_names,
        limit=page_limit,
        offset=rate_offset,
        descending=descending,
    )
    if rate_rows is None:
        return None
    if len(rate_rows) != page_limit:
        raise PTG2ManifestArtifactError("PTG2 geo rate prefix is incomplete")
    return rate_rows


async def _resolve_geo_rate_eligibility(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_rows: Sequence[Mapping[str, Any]],
    budget: _GeoRateSelectionBudget,
    *,
    use_reverse_geo_scope: bool = False,
) -> dict[str, bool] | None:
    """Resolve geo admission for first-seen sets in one rate page."""

    provider_counts_by_id = _geo_rate_provider_counts(
        rate_rows,
        budget.provider_counts_by_id,
    )
    if not provider_counts_by_id:
        return {}
    claimed_candidate_members = budget.claim_provider_sets(
        provider_counts_by_id,
        use_reverse_geo_scope=use_reverse_geo_scope,
    )
    if claimed_candidate_members is not None:
        npis_by_set = await serving_override("_exact_geo_rate_member_npis", _exact_geo_rate_member_npis)(
            session,
            serving_tables,
            provider_counts_by_id,
        )
        eligible_provider_set_ids = await _geo_eligible_provider_sets(
            session,
            serving_tables,
            args,
            npis_by_set,
        )
    else:
        eligible_provider_set_ids = await _reverse_geo_eligible_provider_sets(
            session,
            serving_tables,
            args,
            rate_rows,
            provider_counts_by_id,
            budget,
        )
    if eligible_provider_set_ids is None:
        return None
    return {provider_set_id: provider_set_id in eligible_provider_set_ids for provider_set_id in provider_counts_by_id}


def _append_geo_eligible_rate_rows(
    rate_rows: Sequence[dict[str, Any]],
    eligibility_by_provider_set_id: Mapping[str, bool],
    selected_rows: list[dict[str, Any]],
    target_count: int,
) -> None:
    """Append admitted rate rows in order through the requested prefix."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    for rate_row in rate_rows:
        provider_set_id = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not provider_set_id or provider_set_id not in eligibility_by_provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 geo rate row lost its provider-set eligibility")
        if eligibility_by_provider_set_id[provider_set_id]:
            selected_rows.append(rate_row)
            if len(selected_rows) >= target_count:
                return


def _geo_rate_page_limit(
    budget: _GeoRateSelectionBudget,
    declared_rate_count: int,
    rate_offset: int,
) -> int:
    """Bound the next rate page before graph or address work begins."""

    remaining_rate_capacity = budget.caps.maximum_rate_rows - budget.rate_rows
    if remaining_rate_capacity <= 0:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    return min(
        budget.caps.rate_page_rows,
        remaining_rate_capacity,
        declared_rate_count - rate_offset,
    )


@dataclass(frozen=True)
class _GeoRateSelectionRequest:
    """Immutable inputs for one bounded aggregate geo-rate scan."""

    code_rows: Sequence[Mapping[str, Any]]
    args: dict[str, Any]
    network_names: list[str]
    target_count: int
    descending: bool
    source_trace_set_hash: str | None = None


def _declared_geo_rate_count(code_rows: Sequence[Mapping[str, Any]]) -> int:
    """Sum authenticated logical rate counts for the requested code variants."""

    logical_rows_by_code_key = _manifest_code_rows_by_key(code_rows)
    if sum(map(len, logical_rows_by_code_key.values())) != len(code_rows):
        raise PTG2ManifestArtifactError("PTG2 code variant is missing its physical code key")
    return sum(
        _manifest_code_group_rate_count(logical_code_rows) * len(logical_code_rows)
        for logical_code_rows in logical_rows_by_code_key.values()
    )


async def _select_geo_filtered_rate_prefix(
    session,
    serving_tables: PTG2ServingTables,
    *,
    code_rows: Sequence[Mapping[str, Any]],
    args: dict[str, Any],
    network_names: list[str],
    target_count: int,
    descending: bool,
    source_trace_set_hash: str | None = None,
) -> _GeoRateSelection | None:
    """Read disjoint cost pages until one geo-filtered response page is proven."""

    return await _select_geo_rate_request(
        session,
        serving_tables,
        _GeoRateSelectionRequest(
            code_rows=code_rows,
            args=args,
            network_names=network_names,
            target_count=target_count,
            descending=descending,
            source_trace_set_hash=source_trace_set_hash,
        ),
    )


def _retain_reverse_provider_set_keys(
    candidate_npis: tuple[int, ...],
    provider_set_keys_by_npi: Mapping[int, Sequence[int]],
    budget: _GeoRateSelectionBudget,
) -> tuple[int, ...]:
    """Retain the bounded local membership map for provider materialization."""

    candidate_npi_set = set(candidate_npis)
    if not set(provider_set_keys_by_npi).issubset(candidate_npi_set):
        raise PTG2ManifestArtifactError("PTG2 oversized geo provider membership escaped its local scope")
    budget.reverse_provider_set_keys_by_npi = {
        int(npi): tuple(int(provider_set_key) for provider_set_key in provider_set_keys_by_npi.get(npi, ()))
        for npi in candidate_npis
    }
    return tuple(
        sorted(
            {
                provider_set_key
                for provider_set_keys in (budget.reverse_provider_set_keys_by_npi.values())
                for provider_set_key in provider_set_keys
            }
        )
    )


async def _oversized_geo_local_provider_sets(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    budget: _GeoRateSelectionBudget,
    forward_limits: _V4GeoRateForwardLimits,
) -> tuple[int, ...] | None:
    """Resolve the bounded exact V4 provider sets for one local geo scope."""

    reverse_geo_scope = await serving_override("_cached_reverse_geo_scope", _cached_reverse_geo_scope)(
        session, serving_tables, dict(args), budget
    )
    if reverse_geo_scope is None:
        return None
    candidate_npis, is_source_exhausted, _candidate_limit = reverse_geo_scope
    if not is_source_exhausted:
        raise PTG2LocationScopeError(
            "Cost-ordered geographic aggregate search is too broad for exact "
            "online execution. Narrow the ZIP radius, add an NPI, or use "
            "view=card with a ready projection."
        )
    if not candidate_npis:
        return ()
    try:
        graph_root = await serving_override("load_v4_graph_root", load_v4_graph_root)(
            session,
            serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
            schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
        )
        physical_work_multiplier = (
            _v4_direct_io_multiplier(serving_tables) if graph_root.representation == "direct_v1" else 1
        )
        with serving_override("v4_graph_taxonomy_projection_scope", v4_graph_taxonomy_projection_scope)(
            maximum_members=forward_limits.maximum_projection_members,
            maximum_pages=forward_limits.scan_budget.maximum_fragments * physical_work_multiplier,
            maximum_bytes=forward_limits.scan_budget.maximum_raw_payload_bytes * physical_work_multiplier,
            maximum_batches=forward_limits.maximum_graph_batches,
        ):
            provider_set_keys_by_npi = await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
                session,
                serving_tables,
                candidate_npis,
                allowed_provider_set_keys=None,
                max_members=forward_limits.maximum_retained_memberships,
                max_projection_members=forward_limits.maximum_projection_members,
            )
    except PTG2OnlineWorkBudgetExceeded as exc:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    except PTG2SharedBlockError as exc:
        if not _is_v4_member_limit(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    return _retain_reverse_provider_set_keys(
        candidate_npis,
        provider_set_keys_by_npi,
        budget,
    )


async def _indexed_geo_location_rows(session, serving_tables, args, ownership, code_keys, *, limit):
    """Apply authenticated code membership before every raw address prefix."""
    from api.ptg2_billing_geo_reader import query_indexed_membership_locations

    return await query_indexed_membership_locations(session, serving_tables, args, ownership, code_keys, limit=limit)


async def _indexed_oversized_geo_provider_sets(session, serving_tables, request, budget, forward_limits):
    """Use only a complete protected source/code attachment for geographic admission."""
    from api.ptg2_billing_geo_reader import indexed_geo_provider_sets

    return await indexed_geo_provider_sets(session, serving_tables, request, budget, forward_limits)


async def _oversized_geo_code_provider_sets(
    session,
    serving_tables: PTG2ServingTables,
    code_keys: tuple[int, ...],
    local_provider_set_keys: tuple[int, ...],
    budget: _GeoRateSelectionBudget,
    maximum_retained_memberships: int,
    maximum_code_sets: int,
) -> tuple[int, ...]:
    """Keep only bounded local sets that contain a requested code variant."""

    if len(local_provider_set_keys) > maximum_code_sets:
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    try:
        code_keys_by_provider_set = await serving_override(
            "lookup_shared_provider_code_intersections_from_db", lookup_shared_provider_code_intersections_from_db
        )(
            session,
            serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
            local_provider_set_keys,
            code_keys,
            max_retained_memberships=(
                min(
                    maximum_retained_memberships,
                    (budget.maximum_geo_provider_sets + 1) * max(len(code_keys), 1),
                )
            ),
            schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
        )
    except PTG2ManifestArtifactError as exc:
        if "provider-code intersections exceed their retention limit" not in str(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    if set(code_keys_by_provider_set) != set(local_provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 provider-code artifact is missing a local provider set")
    matching_provider_set_keys = tuple(
        provider_set_key for provider_set_key in local_provider_set_keys if code_keys_by_provider_set[provider_set_key]
    )
    if len(matching_provider_set_keys) > budget.maximum_geo_provider_sets:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    return matching_provider_set_keys


async def _read_oversized_geo_rate_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    budget: _GeoRateSelectionBudget,
    provider_set_keys: tuple[int, ...],
    scan_budget: ForwardReadBudget,
) -> _GeoRateSelection | None:
    """Read one bounded ordered page from the exact local provider sets."""

    target_count = max(int(request.target_count), 1)
    read_limit = min(target_count + 1, budget.caps.maximum_rate_rows)
    scoped_rate_rows = await serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=provider_set_keys,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=read_limit,
        offset=0,
        descending=request.descending,
        scan_budget=scan_budget,
    )
    if scoped_rate_rows is None:
        return None
    budget.claim_rate_page(len(scoped_rate_rows))
    return _GeoRateSelection(
        tuple(scoped_rate_rows[:target_count]),
        exhausted=len(scoped_rate_rows) < read_limit,
    )


async def _select_oversized_geo_rate_scope(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    budget: _GeoRateSelectionBudget,
) -> _GeoRateSelection | None:
    """Read cost rows only for provider sets reached by an exact local scope."""

    if max(int(request.target_count), 1) > budget.caps.maximum_rate_rows:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    code_keys = tuple(_manifest_code_rows_by_key(request.code_rows))
    if len(code_keys) > budget.caps.maximum_rate_rows:
        raise PTG2OnlineWorkBudgetExceeded("forward_scan")
    forward_limits = _v4_geo_rate_forward_limits(serving_tables)
    budget.maximum_candidate_members = min(
        budget.maximum_candidate_members,
        serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)(),
    )
    provider_set_keys = await _indexed_oversized_geo_provider_sets(
        session, serving_tables, request, budget, forward_limits
    )
    if provider_set_keys is None:
        local_provider_set_keys = await serving_override(
            "_oversized_geo_local_provider_sets", _oversized_geo_local_provider_sets
        )(session, serving_tables, request.args, budget, forward_limits)
        if local_provider_set_keys is None:
            return None
        if not local_provider_set_keys:
            return _GeoRateSelection((), True)
        provider_set_keys = await serving_override(
            "_oversized_geo_code_provider_sets", _oversized_geo_code_provider_sets
        )(
            session,
            serving_tables,
            code_keys,
            local_provider_set_keys,
            budget,
            forward_limits.maximum_retained_memberships,
            forward_limits.maximum_code_sets,
        )
    if not provider_set_keys:
        return _GeoRateSelection((), True)
    return await serving_override("_read_oversized_geo_rate_rows", _read_oversized_geo_rate_rows)(
        session,
        serving_tables,
        request,
        budget,
        provider_set_keys,
        forward_limits.scan_budget,
    )


async def _select_bounded_geo_rate_scope(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    budget: _GeoRateSelectionBudget,
    declared_rate_count: int,
) -> _GeoRateSelection | None:
    """Scan authenticated national rate pages within their sealed work budget."""

    selected_rows: list[dict[str, Any]] = []
    eligibility_by_provider_set_id: dict[str, bool] = {}
    rate_offset = 0
    normalized_target = max(int(request.target_count), 1)
    while rate_offset < declared_rate_count and len(selected_rows) < normalized_target:
        page_limit = _geo_rate_page_limit(
            budget,
            declared_rate_count,
            rate_offset,
        )
        rate_rows = await _read_geo_rate_page(
            session,
            serving_tables,
            code_rows=request.code_rows,
            network_names=request.network_names,
            page_limit=page_limit,
            rate_offset=rate_offset,
            descending=request.descending,
            source_trace_set_hash=request.source_trace_set_hash,
        )
        if rate_rows is None:
            return None
        budget.claim_rate_page(len(rate_rows))
        page_eligibility_by_provider_set_id = await _resolve_geo_rate_eligibility(
            session,
            serving_tables,
            request.args,
            rate_rows,
            budget,
            use_reverse_geo_scope=declared_rate_count > budget.caps.rate_page_rows,
        )
        if page_eligibility_by_provider_set_id is None:
            return None
        eligibility_by_provider_set_id.update(page_eligibility_by_provider_set_id)
        _append_geo_eligible_rate_rows(
            rate_rows,
            eligibility_by_provider_set_id,
            selected_rows,
            normalized_target,
        )
        rate_offset += len(rate_rows)
    return _GeoRateSelection(
        tuple(selected_rows),
        exhausted=(rate_offset >= declared_rate_count and len(selected_rows) < normalized_target),
    )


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


async def _is_v4_reverse_graph_dense(
    session,
    serving_tables: PTG2ServingTables,
) -> bool:
    """Detect dense NPI->group/pattern reverse graphs where forward probing avoids edge blowups."""
    if not serving_tables.uses_v4_graph:
        return False
    load_root_fn = serving_override("load_v4_graph_root", load_v4_graph_root)
    load_manifest_fn = serving_override("load_v4_relation_manifest", load_v4_relation_manifest)
    if (load_root_fn is load_v4_graph_root or load_manifest_fn is load_v4_relation_manifest) and (
        not callable(getattr(session, "execute", None))
        or not callable(getattr(session, "get_bind", None))
        or serving_override("_shared_provider_set_keys_by_npi", _shared_provider_set_keys_by_npi)
        is not _shared_provider_set_keys_by_npi
    ):
        return False
    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    payload_schema = serving_override("_payload_schema", _payload_schema)(serving_tables)
    try:
        graph_root = await load_root_fn(session, snapshot_key, schema_name=payload_schema)
        first_rel, second_rel = (
            ("npi_patterns", "pattern_sets")
            if graph_root.representation == "pattern_v1"
            else ("npi_groups_exact", "group_sets_direct")
        )
        first_manifest = await load_manifest_fn(
            session, snapshot_key=snapshot_key, relation=first_rel, schema_name=payload_schema
        )
        first_avg = int(getattr(first_manifest, "logical_member_count", 0) or 0) / max(
            int(getattr(first_manifest, "owner_count", 0) or 0), 1
        )
        if first_avg > _DENSE_REVERSE_GRAPH_DEGREE_THRESHOLD:
            return True
        second_manifest = await load_manifest_fn(
            session, snapshot_key=snapshot_key, relation=second_rel, schema_name=payload_schema
        )
    except SQLAlchemyError, PTG2SharedBlockError:
        raise
    except PTG2ManifestArtifactError, AttributeError, KeyError, TypeError, ValueError:
        return False
    second_avg = int(getattr(second_manifest, "logical_member_count", 0) or 0) / max(
        int(getattr(second_manifest, "owner_count", 0) or 0), 1
    )
    return (first_avg * second_avg) > _DENSE_REVERSE_GRAPH_PRODUCT_THRESHOLD


async def _has_geo_npi_probe_results(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    candidate_npis: Sequence[int],
    geo_match_by_npi: dict[int, bool],
) -> bool:
    """Check uncached candidate NPIs against geo assurance and update the request memo map."""
    uncached_npis = tuple(sorted({int(npi) for npi in candidate_npis if int(npi) not in geo_match_by_npi}))
    if not uncached_npis:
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
        matched_npis = [int(row["npi"]) for row in location_rows if row.get("npi") not in (None, "")]
        if matched_npis:
            for matched_npi in matched_npis:
                if matched_npi not in chunk_set:
                    raise PTG2ManifestArtifactError("PTG2 geo membership escaped its candidate NPI scope")
                geo_match_by_npi[matched_npi] = True
            return True
        for npi in chunk:
            geo_match_by_npi[npi] = False
    return False


async def _resolve_tier3_large_set(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    provider_set_id: str,
    state: _ForwardSelectionState,
) -> bool | None:
    """Resolve an unresolved large set strictly ahead of target_count via bounded early-exit chunks."""
    provider_count = state.budget.provider_counts_by_id[provider_set_id]
    already_checked_prefix = state.checked_prefix_by_set.get(provider_set_id, ())
    remaining_members = max(provider_count - len(already_checked_prefix), 0)
    if (
        state.budget.candidate_members + remaining_members > state.budget.maximum_candidate_members
        or state.budget.graph_batches >= state.effective_max_batches
    ):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    state.budget.candidate_members += remaining_members
    state.budget.graph_batches += 1
    provider_npis_fn = serving_override("_provider_npis_for_sets", _provider_npis_for_sets)
    if serving_tables.uses_v4_graph and provider_npis_fn is _provider_npis_for_sets:
        forward_limits = _v4_geo_rate_forward_limits(serving_tables)
        projection_ctx = serving_override("v4_graph_taxonomy_projection_scope", v4_graph_taxonomy_projection_scope)(
            maximum_members=max(forward_limits.maximum_projection_members, provider_count * 4),
            maximum_pages=max(forward_limits.scan_budget.maximum_fragments, 512),
            maximum_bytes=max(forward_limits.scan_budget.maximum_raw_payload_bytes, 32 * 1024 * 1024),
            maximum_batches=max(forward_limits.maximum_graph_batches, 64),
        )
    else:
        projection_ctx = nullcontext()
    with projection_ctx:
        full_map = await provider_npis_fn(
            session,
            serving_tables,
            (provider_set_id,),
            limit_per_set=max(provider_count + 1, 1),
            use_hot_prefixes=False,
            use_prefix_cache=False,
        )
    full_npis = tuple(int(npi) for npi in full_map.get(provider_set_id, ()))
    if len(full_npis) != provider_count:
        raise PTG2ManifestArtifactError("PTG2 geo rate membership disagrees with its provider count")
    if any(state.geo_match_by_npi.get(npi) is True for npi in full_npis):
        return True
    probe_npis = tuple(npi for npi in full_npis if npi not in state.geo_match_by_npi)
    if not probe_npis:
        return False
    return await _probe_tier3_npi_chunks(session, serving_tables, args, probe_npis, state.geo_match_by_npi)


async def _has_tier1_small_set_results(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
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
        session, serving_tables, request.args, all_small_npis, state.geo_match_by_npi
    ):
        return False
    for sid, npis in small_npis_by_set.items():
        state.eligibility_by_set[sid] = any(state.geo_match_by_npi.get(int(npi), False) for npi in npis)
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
    request: _GeoRateSelectionRequest,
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
        session, serving_tables, request.args, all_prefix_npis, state.geo_match_by_npi
    ):
        return False
    for sid in needed_large_ids:
        prefix_npis = tuple(int(npi) for npi in prefix_by_set[sid])
        state.checked_prefix_by_set[sid] = prefix_npis
        if any(state.geo_match_by_npi.get(npi, False) for npi in prefix_npis):
            state.eligibility_by_set[sid] = True
    return True


async def _has_page_eligible_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    rate_rows: Sequence[dict[str, Any]],
    state: _ForwardSelectionState,
    normalized_target: int,
) -> bool:
    """Walk one cost-ordered rate page, lazily resolving remaining Tier-3 large sets on demand."""
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    for rate_row in rate_rows:
        sid = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not sid:
            raise PTG2ManifestArtifactError("PTG2 geo rate row lost its provider-set identity")
        if sid not in state.eligibility_by_set:
            tier3_result = await _resolve_tier3_large_set(session, serving_tables, request.args, sid, state)
            if tier3_result is None:
                return False
            state.eligibility_by_set[sid] = tier3_result
        if state.eligibility_by_set[sid]:
            state.selected_rows.append(rate_row)
            if len(state.selected_rows) >= normalized_target:
                break
    return True


async def _fetch_buffered_rate_window(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    *,
    rate_offset: int,
    page_limit: int,
    remaining_rate_capacity: int,
    declared_rate_count: int,
) -> list[dict[str, Any]] | None:
    """Prefetch one ascending hot page or wider shard window to avoid quadratic shard re-reads."""
    if not request.descending and rate_offset == 0:
        fetch_limit = min(
            max(page_limit, PTG2_SERVING_BINARY_V3_PAGE_ROWS),
            remaining_rate_capacity,
            declared_rate_count - rate_offset,
        )
    else:
        fetch_limit = min(
            max(page_limit, 256 if rate_offset < 256 else remaining_rate_capacity),
            remaining_rate_capacity,
            declared_rate_count - rate_offset,
        )
    fetched_rows = await _read_geo_rate_page(
        session,
        serving_tables,
        code_rows=request.code_rows,
        network_names=request.network_names,
        page_limit=fetch_limit,
        rate_offset=rate_offset,
        descending=request.descending,
        source_trace_set_hash=request.source_trace_set_hash,
    )
    return None if fetched_rows is None else list(fetched_rows)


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


async def _has_processed_forward_page(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    rate_rows: Sequence[dict[str, Any]],
    state: _ForwardSelectionState,
    normalized_target: int,
) -> bool:
    """Charge sets and run Tier 1/2/3 geo checks for one buffered rate slice."""
    state.budget.rate_rows += len(rate_rows)
    new_counts_by_id = _geo_rate_provider_counts(rate_rows, state.budget.provider_counts_by_id)
    if len(state.budget.provider_set_ids) + len(new_counts_by_id) > state.effective_max_sets:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    state.budget.provider_counts_by_id.update(new_counts_by_id)
    state.budget.provider_set_ids.update(new_counts_by_id)
    small_counts = {sid: cnt for sid, cnt in new_counts_by_id.items() if cnt <= state.hot_target}
    if not await _has_tier1_small_set_results(session, serving_tables, request, small_counts, state):
        return False
    needed_large_ids = _collect_needed_large_set_ids(rate_rows, state, normalized_target)
    if not await _has_tier2_large_prefix_results(session, serving_tables, request, needed_large_ids, state):
        return False
    return await _has_page_eligible_rows(session, serving_tables, request, rate_rows, state, normalized_target)


async def _select_forward_first_geo_rate_prefix(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    budget: _GeoRateSelectionBudget,
    declared_rate_count: int,
    *,
    maximum_rate_rows: int,
) -> _GeoRateSelection | None:
    """Resolve cost-ordered geo rates via buffered windowing and 3-tier hot-prefix probing."""
    state = _new_forward_selection_state(serving_tables, budget, maximum_rate_rows=maximum_rate_rows)
    rate_offset = 0
    normalized_target = max(int(request.target_count), 1)
    page_rows_target = min(max(normalized_target * 4, 16), budget.caps.rate_page_rows)
    buffered_rows: list[dict[str, Any]] = []
    buffered_end = 0
    while rate_offset < declared_rate_count and len(state.selected_rows) < normalized_target:
        remaining_rate_capacity = maximum_rate_rows - budget.rate_rows
        if remaining_rate_capacity <= 0:
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")
        page_limit = min(page_rows_target, remaining_rate_capacity, declared_rate_count - rate_offset)
        if rate_offset >= buffered_end:
            fetched = await _fetch_buffered_rate_window(
                session,
                serving_tables,
                request,
                rate_offset=rate_offset,
                page_limit=page_limit,
                remaining_rate_capacity=remaining_rate_capacity,
                declared_rate_count=declared_rate_count,
            )
            if fetched is None:
                return None
            buffered_rows = fetched
            buffered_end = rate_offset + len(buffered_rows)
        slice_start = len(buffered_rows) - (buffered_end - rate_offset)
        rate_rows = buffered_rows[slice_start : slice_start + page_limit]
        if not rate_rows:
            break
        if not await _has_processed_forward_page(session, serving_tables, request, rate_rows, state, normalized_target):
            return None
        rate_offset += len(rate_rows)
        page_rows_target = min(page_rows_target * 2, budget.caps.rate_page_rows)
    return _GeoRateSelection(
        tuple(state.selected_rows),
        exhausted=(rate_offset >= declared_rate_count and len(state.selected_rows) < normalized_target),
    )


def _can_fallback_to_forward_geo_rates(session) -> bool:
    """Allow forward fallback on real sessions or when forward readers are explicitly mocked."""
    return callable(getattr(session, "execute", None)) or (
        serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)
        is not _merge_manifest_code_variant_rows
        and serving_override("_provider_npis_for_sets", _provider_npis_for_sets) is not _provider_npis_for_sets
    )


async def _select_oversized_or_forward_geo_rates(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    budget: _GeoRateSelectionBudget,
    declared_rate_count: int,
) -> _GeoRateSelection | None:
    """Try oversized reverse-geo scope and fall back to bounded forward probing when needed."""
    try:
        return await serving_override("_select_oversized_geo_rate_scope", _select_oversized_geo_rate_scope)(
            session, serving_tables, request, budget
        )
    except PTG2LocationScopeError, PTG2OnlineWorkBudgetExceeded:
        if not _can_fallback_to_forward_geo_rates(session):
            raise
        forward_budget = serving_override("_geo_rate_selection_budget", _geo_rate_selection_budget)(serving_tables)
        return await _select_forward_first_geo_rate_prefix(
            session,
            serving_tables,
            request,
            forward_budget,
            declared_rate_count,
            maximum_rate_rows=forward_budget.caps.maximum_rate_rows,
        )


async def _select_bounded_or_forward_geo_rates(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
    budget: _GeoRateSelectionBudget,
    declared_rate_count: int,
    *,
    has_attempted_forward: bool,
) -> _GeoRateSelection | None:
    """Try bounded geo selection and fall back once to forward probing on budget exhaustion."""
    try:
        return await _select_bounded_geo_rate_scope(session, serving_tables, request, budget, declared_rate_count)
    except PTG2OnlineWorkBudgetExceeded:
        if (
            has_attempted_forward
            or not _can_fallback_to_forward_geo_rates(session)
            or budget.maximum_candidate_members <= 1
        ):
            raise
        forward_budget = serving_override("_geo_rate_selection_budget", _geo_rate_selection_budget)(serving_tables)
        return await _select_forward_first_geo_rate_prefix(
            session,
            serving_tables,
            request,
            forward_budget,
            declared_rate_count,
            maximum_rate_rows=forward_budget.caps.maximum_rate_rows,
        )


async def _select_geo_rate_request(
    session,
    serving_tables: PTG2ServingTables,
    request: _GeoRateSelectionRequest,
) -> _GeoRateSelection | None:
    """Execute one prevalidated aggregate geo-rate selection request."""
    declared_rate_count = serving_override("_declared_geo_rate_count", _declared_geo_rate_count)(request.code_rows)
    if declared_rate_count <= 0:
        return _GeoRateSelection((), True)
    budget = serving_override("_geo_rate_selection_budget", _geo_rate_selection_budget)(serving_tables)
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    geo_ctx = (
        provider_address_geo_references(session, schema_name=schema, request_args=request.args)
        if callable(getattr(session, "scalar", None))
        else nullcontext()
    )
    async with geo_ctx:
        has_attempted_forward = False
        if await _is_v4_reverse_graph_dense(session, serving_tables):
            try:
                return await _select_forward_first_geo_rate_prefix(
                    session,
                    serving_tables,
                    request,
                    budget,
                    declared_rate_count,
                    maximum_rate_rows=max(budget.caps.maximum_rate_rows, _DENSE_FORWARD_MAX_RATE_ROWS),
                )
            except PTG2OnlineWorkBudgetExceeded:
                has_attempted_forward = True
                budget = serving_override("_geo_rate_selection_budget", _geo_rate_selection_budget)(serving_tables)
        if (
            declared_rate_count > budget.caps.maximum_rate_rows
            and serving_tables.provider_graph_v4_inferred_taxonomy_candidates is not None
        ):
            if has_attempted_forward:
                return await serving_override("_select_oversized_geo_rate_scope", _select_oversized_geo_rate_scope)(
                    session, serving_tables, request, budget
                )
            return await _select_oversized_or_forward_geo_rates(
                session, serving_tables, request, budget, declared_rate_count
            )
        return await _select_bounded_or_forward_geo_rates(
            session,
            serving_tables,
            request,
            budget,
            declared_rate_count,
            has_attempted_forward=has_attempted_forward,
        )

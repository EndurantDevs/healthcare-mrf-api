# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Explicit NPI and local-distance V4/legacy graph scope resolution."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from typing import Any

from api.address_source_filter import parse_min_address_sources
from api.provider_specialty_filters import resolve_provider_specialty_filter
from api.ptg2_code_filters import _normalize_npi
from api.ptg2_db_sidecars import (
    ForwardReadBudgetExceeded,
    lookup_shared_graph_members_from_db,
)
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_shared_blocks import (
    PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
    PTG2_V3_GRAPH_NPI_TO_GROUP,
    PTG2SharedBlockError,
)
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import (
    load_v4_graph_root,
    v4_graph_taxonomy_projection_scope,
)
from api.ptg_membership_distance import (
    _LocalDistanceGraphState,
    _new_local_taxonomy_locations,
)
from api.ptg_serving.address.corroboration import _inferred_provider_taxonomy_rule
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import (
    _is_v4_member_limit,
    _v4_direct_io_multiplier,
    _v4_geo_rate_forward_limits,
    _V4GeoRateForwardLimits,
)
from api.ptg_serving.graph_location.candidates import (
    _graph_location_candidates,
    _graph_location_probe_batch_size,
    _GraphLocationCandidates,
    _is_graph_location_source_exhausted,
    _next_graph_location_probe_limit,
)
from api.ptg_serving.hydration.enrichment import (
    _is_inferred_taxonomy_only_provider_filter,
    _is_ptg2_provider_filter_requested,
    _ptg2_manifest_location_match_limit,
)
from api.ptg_serving.hydration.membership_rows import _membership_location_rows
from api.ptg_serving.hydration.membership_sql import _membership_exact_scope_npis
from api.ptg_serving.hydration.membership_templates import (
    _MEMBERSHIP_EXACT_NPI_SCOPE_LIMIT,
    _uses_npi_search_taxonomy_projection,
)
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _require_strict_shared_v3,
    _required_shared_snapshot_key,
)
from api.ptg_serving.search.manifest_response import _ptg2_manifest_plan_code_values
from api.ptg_serving.v4_graph.primitives import _uses_negotiated_rate_only_filter
from api.ptg_serving.v4_graph.projection import _shared_rate_code_scope_rows
from api.ptg_serving.v4_graph.sources import _v4_hot_prefix_limits
from api.ptg_serving.v4_graph.traversal import (
    _scoped_rate_provider_set_keys,
    _shared_rate_provider_set_keys,
    _v4_sets_by_npi,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


@dataclass(frozen=True)
class _ExplicitNpiGraphScope:
    npi: int
    provider_set_keys: tuple[int, ...]


_V4_PATTERN_EXACT_NPI_PROVIDER_SET_LIMIT = 512


_V4_PATTERN_EXACT_NPI_PROJECTION_MEMBER_LIMIT = 2_048


async def _v4_bounded_npi_sets(
    session,
    serving_tables: PTG2ServingTables,
    requested_npi: int,
) -> tuple[int, ...] | None:
    """Load one hot V4 NPI membership within its exact online limits."""
    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    root = await serving_override("load_v4_graph_root", load_v4_graph_root)(
        session,
        snapshot_key,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if root.representation == "direct_v1":
        maximum_provider_sets = serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(
            serving_tables
        ).maximum_provider_expansion_provider_sets
        maximum_projection_members = None
    elif root.representation == "pattern_v1":
        maximum_provider_sets = _V4_PATTERN_EXACT_NPI_PROVIDER_SET_LIMIT
        maximum_projection_members = _V4_PATTERN_EXACT_NPI_PROJECTION_MEMBER_LIMIT
    else:
        return None
    try:
        provider_set_keys_by_npi = await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
            session,
            serving_tables,
            (requested_npi,),
            allowed_provider_set_keys=None,
            max_members=maximum_provider_sets,
            max_projection_members=maximum_projection_members,
        )
    except (PTG2SharedBlockError, PTG2ManifestArtifactError) as exc:
        if not _is_v4_member_limit(exc):
            raise
        return None
    if set(provider_set_keys_by_npi) != {requested_npi}:
        raise PTG2ManifestArtifactError("PTG2 V4 exact-NPI projection is incomplete")
    return tuple(provider_set_keys_by_npi[requested_npi])


async def _bounded_v4_npi_scope(
    session,
    serving_tables: PTG2ServingTables,
    requested_npi: int,
) -> _ExplicitNpiGraphScope | None:
    """Resolve bounded V4 NPI membership before one filtered code read."""

    provider_set_keys = await _v4_bounded_npi_sets(
        session,
        serving_tables,
        requested_npi,
    )
    if provider_set_keys is None:
        return None
    if not provider_set_keys:
        return _ExplicitNpiGraphScope(requested_npi, ())
    return _ExplicitNpiGraphScope(
        requested_npi,
        tuple(provider_set_keys),
    )


async def _v4_explicit_npi_scope(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    requested_npi: int,
) -> _ExplicitNpiGraphScope:
    """Resolve one exact NPI against an optional plan/code provider-set scope."""

    allowed_provider_set_keys: frozenset[int] | None = None
    requested_plan_code = serving_override("_ptg2_manifest_plan_code_values", _ptg2_manifest_plan_code_values)(
        dict(args)
    )
    if requested_plan_code is not None:
        bounded_scope = await _bounded_v4_npi_scope(
            session,
            serving_tables,
            requested_npi,
        )
        if bounded_scope is not None:
            return bounded_scope
        requested_plan, requested_system, requested_code = requested_plan_code
        allowed_provider_set_keys = frozenset(
            await serving_override("_shared_rate_provider_set_keys", _shared_rate_provider_set_keys)(
                session,
                serving_tables,
                plan_id=requested_plan,
                plan_market_type=str(args.get("plan_market_type") or args.get("market_type") or ""),
                reported_code=requested_code,
                code_system=requested_system,
            )
        )
        if not allowed_provider_set_keys:
            return _ExplicitNpiGraphScope(requested_npi, ())
    provider_set_keys_by_npi = await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
        session,
        serving_tables,
        (requested_npi,),
        allowed_provider_set_keys=allowed_provider_set_keys,
    )
    return _ExplicitNpiGraphScope(
        requested_npi,
        provider_set_keys_by_npi.get(requested_npi, ()),
    )


async def _legacy_explicit_npi_scope(
    session,
    serving_tables: PTG2ServingTables,
    requested_npi: int,
) -> _ExplicitNpiGraphScope:
    """Resolve one exact NPI through the legacy two-hop shared graph."""

    shared_snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
        serving_tables
    )
    group_keys_by_npi = await serving_override(
        "lookup_shared_graph_members_from_db", lookup_shared_graph_members_from_db
    )(
        session,
        shared_snapshot_key,
        PTG2_V3_GRAPH_NPI_TO_GROUP,
        (requested_npi,),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    group_keys = tuple(sorted(group_keys_by_npi.get(requested_npi, ())))
    if not group_keys:
        return _ExplicitNpiGraphScope(requested_npi, ())
    provider_set_keys_by_group = await serving_override(
        "lookup_shared_graph_members_from_db", lookup_shared_graph_members_from_db
    )(
        session,
        shared_snapshot_key,
        PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
        group_keys,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if set(provider_set_keys_by_group) != set(group_keys):
        raise PTG2ManifestArtifactError("PTG2 shared graph is missing a group-to-provider-set owner")
    provider_set_keys = tuple(
        sorted(
            {
                int(provider_set_key)
                for group_provider_set_keys in provider_set_keys_by_group.values()
                for provider_set_key in group_provider_set_keys
            }
        )
    )
    return _ExplicitNpiGraphScope(requested_npi, provider_set_keys)


async def _version_three_explicit_npi_graph_scope(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
) -> _ExplicitNpiGraphScope | None:
    """Resolve one NPI to dense provider-set keys before reading a code block."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    requested_npi = serving_override("_normalize_npi", _normalize_npi)(args.get("npi"))
    if requested_npi is None:
        return None
    if serving_tables.uses_v4_graph:
        return await _v4_explicit_npi_scope(
            session,
            serving_tables,
            args,
            requested_npi,
        )
    return await _legacy_explicit_npi_scope(
        session,
        serving_tables,
        requested_npi,
    )


async def _graph_candidates_for_rate_scope(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_provider_set_keys: frozenset[int],
    candidate_limit: int,
    explicit_npi_scope: _ExplicitNpiGraphScope | None,
    *,
    require_provider_set_coverage: bool = False,
) -> _GraphLocationCandidates | None:
    """Use exact-NPI membership when available, otherwise retain broad traversal."""

    if explicit_npi_scope is None:
        return await serving_override("_graph_location_candidates", _graph_location_candidates)(
            session,
            serving_tables,
            args,
            rate_provider_set_keys,
            candidate_limit,
            require_provider_set_coverage=require_provider_set_coverage,
        )
    matching_provider_set_keys = rate_provider_set_keys.intersection(explicit_npi_scope.provider_set_keys)
    if not matching_provider_set_keys:
        return _GraphLocationCandidates([], {})
    location_rows = await serving_override("_membership_location_rows", _membership_location_rows)(
        session,
        serving_tables,
        args,
        candidate_npis=(explicit_npi_scope.npi,),
        limit=1,
    )
    if location_rows is None:
        return None
    return _GraphLocationCandidates(
        location_rows,
        {explicit_npi_scope.npi: set(matching_provider_set_keys)},
    )


def _scoped_graph_provider_set_keys(
    provider_set_keys: Iterable[int] | None,
    explicit_npi_scope: _ExplicitNpiGraphScope | None,
) -> set[int] | None:
    """Intersect an optional caller scope with exact-NPI graph membership."""

    normalized_provider_set_keys = (
        {int(provider_set_key) for provider_set_key in provider_set_keys} if provider_set_keys is not None else None
    )
    if explicit_npi_scope is None:
        return normalized_provider_set_keys
    explicit_provider_set_keys = set(explicit_npi_scope.provider_set_keys)
    if normalized_provider_set_keys is None:
        return explicit_provider_set_keys
    return normalized_provider_set_keys.intersection(explicit_provider_set_keys)


@dataclass(frozen=True)
class _LocalDistanceGraphRequest:
    candidate_limit: int
    code_rows: Sequence[Mapping[str, Any]]
    forward_limits: _V4GeoRateForwardLimits
    code_system: str | None = None
    code: str | None = None


async def _local_v4_memberships(
    session,
    serving_tables: PTG2ServingTables,
    npis: tuple[int, ...],
    request: _LocalDistanceGraphRequest,
    state: _LocalDistanceGraphState,
) -> dict[int, tuple[int, ...]]:
    """Resolve exact new-NPI memberships under the cumulative sealed cap."""

    if not npis:
        return {}

    from api.ptg_membership_reader import indexed_memberships

    indexed = await indexed_memberships(session, serving_tables, npis, request, state)
    if indexed is not None:
        return indexed

    remaining = request.forward_limits.maximum_retained_memberships - state.retained_memberships
    try:
        memberships = await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
            session,
            serving_tables,
            npis,
            max_members=max(remaining, 0),
            max_projection_members=request.forward_limits.maximum_projection_members,
        )
    except (PTG2SharedBlockError, PTG2ManifestArtifactError) as exc:
        if not _is_v4_member_limit(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("retained_memberships") from exc
    if set(memberships) != set(npis):
        raise PTG2ManifestArtifactError("PTG2 V4 nearby NPI membership is incomplete")
    state.retained_memberships += sum(map(len, memberships.values()))
    return memberships


async def _classify_local_code_sets(
    session,
    serving_tables: PTG2ServingTables,
    memberships: Mapping[int, Sequence[int]],
    request: _LocalDistanceGraphRequest,
    state: _LocalDistanceGraphState,
) -> None:
    """Classify each first-seen local provider set under one forward budget."""

    unknown_sets = tuple(
        sorted(
            {
                int(provider_set_key)
                for provider_set_keys in memberships.values()
                for provider_set_key in provider_set_keys
            }.difference(state.code_sets, state.noncode_sets)
        )
    )
    if len(state.code_sets) + len(state.noncode_sets) + len(unknown_sets) > (request.forward_limits.maximum_code_sets):
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    if not unknown_sets:
        return
    try:
        new_code_sets = set(
            await serving_override("_scoped_rate_provider_set_keys", _scoped_rate_provider_set_keys)(
                session,
                serving_tables,
                request.code_rows,
                provider_set_keys=unknown_sets,
                scan_budget=request.forward_limits.scan_budget,
            )
        )
    except ForwardReadBudgetExceeded as exc:
        scan_budget = request.forward_limits.scan_budget
        if (
            max(
                scan_budget.active_read_row_capacity,
                scan_budget.active_result_row_capacity,
            )
            > request.forward_limits.maximum_code_occurrences
        ):
            raise PTG2OnlineWorkBudgetExceeded("code_occurrences") from exc
        raise PTG2OnlineWorkBudgetExceeded("forward_scan") from exc
    scan_budget = request.forward_limits.scan_budget
    if (
        max(
            scan_budget.active_read_row_capacity,
            scan_budget.active_result_row_capacity,
        )
        > request.forward_limits.maximum_code_occurrences
    ):
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    if not new_code_sets.issubset(unknown_sets):
        raise PTG2ManifestArtifactError("PTG2 local code intersection escaped its provider-set scope")
    state.code_sets.update(new_code_sets)
    state.noncode_sets.update(set(unknown_sets).difference(new_code_sets))


def _append_local_code_matches(
    locations: Sequence[dict[str, Any]],
    memberships: Mapping[int, Sequence[int]],
    candidate_limit: int,
    state: _LocalDistanceGraphState,
) -> None:
    """Append complete local-code matches through the requested page prefix."""

    for location in locations:
        npi = int(location["npi"])
        matching_sets = set(memberships[npi]).intersection(state.code_sets)
        if not matching_sets:
            continue
        state.matching_sets_by_npi[npi] = matching_sets
        state.matched_locations.append(location)
        if len(state.matched_locations) >= candidate_limit:
            return


async def _scan_local_distance_graph(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    request: _LocalDistanceGraphRequest,
    batch_size: int,
    max_candidates: int,
    *,
    candidate_npis: tuple[int, ...] | None = None,
    coarse_taxonomy_knn: bool = False,
) -> _GraphLocationCandidates | None:
    """Grow one stable distance prefix until its code-matched page is proven."""

    state = _LocalDistanceGraphState()
    probe_limit = batch_size
    while probe_limit <= max_candidates:
        locations = await serving_override("_membership_location_rows", _membership_location_rows)(
            session,
            serving_tables,
            args,
            candidate_npis=candidate_npis,
            coarse_taxonomy_knn=coarse_taxonomy_knn,
            limit=probe_limit,
            offset=0,
        )
        if locations is None:
            return None
        new_locations = _new_local_taxonomy_locations(locations, state)
        new_npis = tuple(
            dict.fromkeys(
                int(location["npi"]) for location in new_locations if int(location["npi"]) not in state.seen_npis
            )
        )
        memberships = await serving_override("_local_v4_memberships", _local_v4_memberships)(
            session, serving_tables, new_npis, request, state
        )
        await serving_override("_classify_local_code_sets", _classify_local_code_sets)(
            session, serving_tables, memberships, request, state
        )
        state.seen_npis.update(new_npis)
        for location in new_locations:
            npi = int(location["npi"])
            memberships.setdefault(npi, tuple(state.matching_sets_by_npi.get(npi, ())))
        _append_local_code_matches(new_locations, memberships, request.candidate_limit, state)
        if len(state.matched_locations) >= request.candidate_limit:
            return state.candidates()
        if not locations or _is_graph_location_source_exhausted(locations, probe_limit):
            break
        if probe_limit >= max_candidates:
            raise PTG2ManifestArtifactError("PTG2 location traversal reached its configured exactness bound")
        probe_limit = _next_graph_location_probe_limit(
            probe_limit,
            batch_size=batch_size,
            max_candidates=max_candidates,
            observed_matches=len(state.matched_locations),
            required_matches=request.candidate_limit,
        )
    return state.candidates()


async def _bounded_exact_distance_npis(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    max_candidates: int,
    candidate_limit: int,
) -> tuple[tuple[int, ...] | None, bool]:
    """Return an exact NPI scope or admit an attested coarse KNN prefix."""

    filter_args_by_name = dict(args)
    has_taxonomy_filter = bool(
        serving_override("resolve_provider_specialty_filter", resolve_provider_specialty_filter)(
            filter_args_by_name
        ).active
        or serving_override("_inferred_provider_taxonomy_rule", _inferred_provider_taxonomy_rule)(filter_args_by_name)
        is not None
    )
    if not has_taxonomy_filter or not _uses_npi_search_taxonomy_projection():
        return None, False
    exact_npi_limit = min(
        serving_override("_MEMBERSHIP_EXACT_NPI_SCOPE_LIMIT", _MEMBERSHIP_EXACT_NPI_SCOPE_LIMIT),
        max(int(max_candidates), 1),
    )
    exact_scope_npis = await serving_override("_membership_exact_scope_npis", _membership_exact_scope_npis)(
        session,
        serving_tables,
        args,
        limit=exact_npi_limit + 1,
    )
    if len(exact_scope_npis) > exact_npi_limit:
        return None, _uses_ascending_distance_order(args, candidate_limit)
    return exact_scope_npis, False


async def _local_inferred_distance_graph_candidates(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    *,
    plan_id: str,
    requested_code: str,
    requested_system: str | None,
    candidate_limit: int,
) -> _GraphLocationCandidates | None:
    """Intersect one exact nearby taxonomy prefix with its bounded code sets."""

    plan_market_type = str(args.get("plan_market_type") or args.get("market_type") or "")
    code_rows = await serving_override("_shared_rate_code_scope_rows", _shared_rate_code_scope_rows)(
        session,
        serving_tables,
        plan_id=plan_id,
        plan_market_type=plan_market_type,
        reported_code=requested_code,
        code_system=requested_system,
    )
    if not code_rows:
        return _GraphLocationCandidates([], {}, taxonomy_filtered=True)
    forward_limits = _v4_geo_rate_forward_limits(serving_tables)
    request = _LocalDistanceGraphRequest(candidate_limit, code_rows, forward_limits, requested_system, requested_code)
    batch_size = serving_override("_graph_location_probe_batch_size", _graph_location_probe_batch_size)(
        candidate_limit, taxonomy_filter_requested=False
    )
    max_candidates = max(
        serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)() * 20, batch_size
    )
    candidate_npis, coarse_taxonomy_knn = await _bounded_exact_distance_npis(
        session, serving_tables, args, max_candidates, candidate_limit
    )
    if candidate_npis == ():
        return _GraphLocationCandidates([], {}, taxonomy_filtered=True)
    graph_root = await serving_override("load_v4_graph_root", load_v4_graph_root)(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    multiplier = _v4_direct_io_multiplier(serving_tables) if graph_root.representation == "direct_v1" else 1
    with serving_override("v4_graph_taxonomy_projection_scope", v4_graph_taxonomy_projection_scope)(
        maximum_members=forward_limits.maximum_projection_members,
        maximum_pages=forward_limits.scan_budget.maximum_fragments * multiplier,
        maximum_bytes=forward_limits.scan_budget.maximum_raw_payload_bytes * multiplier,
        maximum_batches=forward_limits.maximum_graph_batches,
    ):
        return await _scan_local_distance_graph(
            session,
            serving_tables,
            args,
            request,
            batch_size,
            max_candidates,
            candidate_npis=candidate_npis,
            coarse_taxonomy_knn=coarse_taxonomy_knn,
        )


def _uses_source_npi_threshold(args):
    """Keep positive exact-NPI filtering within its explicitly selected source snapshot."""
    return bool(
        parse_min_address_sources(args)
        and serving_override("_normalize_npi", _normalize_npi)(args.get("npi")) is not None
        and (str(args.get("snapshot_id") or "").strip() or str(args.get("source_key") or "").strip())
    )


async def _request_rate_provider_set_keys(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    request_options: Mapping[str, Any],
    provider_set_keys: set[int] | None,
) -> frozenset[int]:
    """Read exact code-bearing sets inside the selected plan or exact source scope."""

    scoped_set_keys = tuple(sorted(provider_set_keys)) if provider_set_keys is not None else None
    if not request_options["plan_id"] and scoped_set_keys is not None and _uses_source_npi_threshold(args):
        from api.ptg2_code_scope import load_sealed_code_rows

        code_rows = await load_sealed_code_rows(session, serving_tables, args)
        return frozenset(
            await serving_override("_scoped_rate_provider_set_keys", _scoped_rate_provider_set_keys)(
                session,
                serving_tables,
                code_rows,
                provider_set_keys=scoped_set_keys,
                scan_budget=None,
            )
        )
    return frozenset(
        await serving_override("_shared_rate_provider_set_keys", _shared_rate_provider_set_keys)(
            session,
            serving_tables,
            plan_id=request_options["plan_id"],
            plan_market_type=(args.get("plan_market_type") or args.get("market_type") or ""),
            reported_code=request_options["requested_code"],
            code_system=request_options.get("requested_system"),
            provider_set_keys=scoped_set_keys,
        )
    )


async def _graph_candidates_for_request(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    **request_options: Any,
) -> _GraphLocationCandidates | None:
    """Resolve a code scope, preferring exact-NPI traversal for v3 snapshots."""

    requested_code = request_options["requested_code"]
    requested_system = request_options.get("requested_system")
    plan_id = request_options["plan_id"]
    candidate_limit = request_options["candidate_limit"]
    provider_set_keys = request_options.get("provider_set_keys")
    explicit_npi_scope = request_options.get("explicit_npi_scope")
    if explicit_npi_scope is None:
        explicit_npi_scope = await serving_override(
            "_version_three_explicit_npi_graph_scope", _version_three_explicit_npi_graph_scope
        )(session, serving_tables, args)
    if explicit_npi_scope is not None and not explicit_npi_scope.provider_set_keys:
        return _GraphLocationCandidates([], {})
    scoped_provider_set_keys = _scoped_graph_provider_set_keys(
        provider_set_keys,
        explicit_npi_scope,
    )
    if scoped_provider_set_keys is not None and not scoped_provider_set_keys:
        return _GraphLocationCandidates([], {})
    if _uses_local_distance_rate_scope(
        serving_tables,
        args,
        request_options,
        scoped_provider_set_keys,
        explicit_npi_scope,
        candidate_limit,
    ):
        return await serving_override(
            "_local_inferred_distance_graph_candidates", _local_inferred_distance_graph_candidates
        )(
            session,
            serving_tables,
            args,
            plan_id=plan_id,
            requested_code=requested_code,
            requested_system=requested_system,
            candidate_limit=candidate_limit,
        )
    rate_provider_set_keys = await serving_override("_request_rate_provider_set_keys", _request_rate_provider_set_keys)(
        session, serving_tables, args, request_options, scoped_provider_set_keys
    )
    if not rate_provider_set_keys:
        return _GraphLocationCandidates([], {})
    return await serving_override("_graph_candidates_for_rate_scope", _graph_candidates_for_rate_scope)(
        session,
        serving_tables,
        args,
        rate_provider_set_keys,
        candidate_limit,
        explicit_npi_scope,
        require_provider_set_coverage=bool(request_options.get("require_provider_set_coverage", False)),
    )


def _uses_local_distance_rate_scope(
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    request_options: Mapping[str, Any],
    provider_set_keys: set[int] | None,
    explicit_npi_scope: _ExplicitNpiGraphScope | None,
    candidate_limit: int,
) -> bool:
    """Admit bounded V4 distance and legacy exhaustive exact-rate scopes."""

    configured_match_limit = serving_override(
        "_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit
    )()
    uses_distance_order = _uses_ascending_distance_order(args, candidate_limit)
    uses_exhaustive_rate_scope = bool(
        request_options.get("require_exhaustive", False)
        and _uses_negotiated_rate_only_filter(args)
        and candidate_limit <= configured_match_limit + 1
    )
    return bool(
        serving_tables.uses_v4_graph
        and serving_tables.provider_graph_v4_inferred_taxonomy_candidates is not None
        and (
            uses_distance_order
            or (
                uses_exhaustive_rate_scope
                and (
                    not serving_override("_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested)(
                        dict(args)
                    )
                    or serving_override(
                        "_is_inferred_taxonomy_only_provider_filter", _is_inferred_taxonomy_only_provider_filter
                    )(args)
                )
            )
        )
        and provider_set_keys is None
        and explicit_npi_scope is None
        and not request_options.get("require_provider_set_coverage", False)
    )


def _uses_ascending_distance_order(args: Mapping[str, Any], candidate_limit: int) -> bool:
    """Identify the bounded ascending distance lane."""

    return bool(
        str(args.get("order_by") or "").strip().lower() in {"", "distance", "distance_miles"}
        and str(args.get("order") or "asc").strip().lower() == "asc"
        and candidate_limit
        <= serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)()
    )

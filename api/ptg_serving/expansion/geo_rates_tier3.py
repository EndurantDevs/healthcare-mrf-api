# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cost-adaptive integer-key V4 Tier-3 and Meet-in-the-Middle geo rate resolution."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_shared_blocks import PTG2SharedBlockError
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import (
    V4RelationManifest,
    load_v4_graph_root,
    load_v4_relation_manifest,
    lookup_v4_relation_intersections,
    lookup_v4_relation_members,
    v4_graph_taxonomy_projection_scope,
    v4_npi_keys_for_values,
    v4_npi_values_for_keys,
)
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import (
    _is_v4_member_limit,
    _v4_geo_rate_forward_limits,
)
from api.ptg_serving.hydration.enrichment import (
    _filter_npis_by_taxonomy,
    _is_ptg2_provider_filter_requested,
    _ptg2_manifest_location_match_limit,
)
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _provider_set_keys_for_ids,
    _required_shared_snapshot_key,
)
from api.ptg_serving.v4_graph.lookups import _provider_npis_for_sets
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_TIER3_V4_MAX_PAGES = 2_560
_TIER3_V4_MAX_BYTES = 42 * 1024 * 1024
_TIER3_V4_MAX_MEMBERS = 1_500_000
_SMALL_GROUP_FORWARD_PAGE_THRESHOLD = 64.0
_GROUP_STREAM_BATCH_SIZE = 256
_SPECULATIVE_GROUP_STREAM_BATCH_SIZE = 64
_DENSE_NPI_GROUPS_AVG_DEGREE = 16.0
_DENSE_FORWARD_TIER3_MEMBER_CAP = 8_500
_SPARSE_FORWARD_TIER3_MEMBER_CAP = 1_500
_DENSE_FORWARD_HUGE_SET_MEMBERS = 8_000
_DENSE_FORWARD_HUGE_SET_GROUPS = 2_048
_DENSE_FORWARD_SPECULATIVE_CHUNKS = 2
_SPARSE_FORWARD_HUGE_SET_MEMBERS = 1_500
_SPARSE_FORWARD_HUGE_SET_GROUPS = 512
_MITM_CHUNK_MEMBER_FRACTION = 0.25
_MITM_TOTAL_MEMBER_FRACTION = 0.75


@dataclass(frozen=True)
class _Tier3GraphContext:
    """Shared per-page V4 graph context passed across Tier-3 resolution helpers."""

    session: Any
    serving_tables: PTG2ServingTables
    args: dict[str, Any]
    snapshot_key: int
    payload_schema: str
    state: Any


@dataclass(frozen=True)
class _Tier3PageCallbacks:
    """Geo-probing callbacks injected by geo_rates to preserve monkeypatch hooks."""

    bounded_reverse_fn: Any
    probe_npis_fn: Any
    probe_chunks_fn: Any


def _est_relation_pages(manifest: V4RelationManifest, owner_count: int) -> float:
    """Estimate distinct locator + member pages touched by an owner-key batch."""
    if owner_count <= 0 or manifest.owner_count <= 0:
        return 0.0
    locator_span = max(int(manifest.locator_owner_span), 1)
    members_per_page = max(int(manifest.members_per_page), 1)
    total_locators = (manifest.owner_count + locator_span - 1) // locator_span
    total_members = max((manifest.vector_member_count + members_per_page - 1) // members_per_page, 1)
    avg_degree = manifest.vector_member_count / manifest.owner_count
    locator_pages = (
        total_locators * (1.0 - ((total_locators - 1) / total_locators) ** owner_count) if total_locators > 1 else 1.0
    )
    member_pages = min(float(total_members), owner_count * (1.0 + avg_degree / members_per_page))
    return locator_pages + member_pages


def _can_use_direct_tier3(session: Any, serving_tables: PTG2ServingTables) -> bool:
    """Enable integer-key V4 Tier-3 resolution on live DB sessions without graph mocks."""
    return (
        bool(serving_tables.uses_v4_graph)
        and serving_override("_provider_npis_for_sets", _provider_npis_for_sets) is _provider_npis_for_sets
        and callable(getattr(session, "execute", None))
        and callable(getattr(session, "get_bind", None))
    )


def _tier3_v4_projection_limits(serving_tables: PTG2ServingTables) -> tuple[int, int, int, int]:
    """Compute effective V4 projection limits for Tier-3 / Meet-in-the-Middle lookups."""
    if isinstance(serving_tables.provider_graph_v4_inferred_taxonomy_candidates, Mapping):
        forward_limits = _v4_geo_rate_forward_limits(serving_tables)
        return (
            max(forward_limits.maximum_projection_members, _TIER3_V4_MAX_MEMBERS),
            max(forward_limits.scan_budget.maximum_fragments, _TIER3_V4_MAX_PAGES),
            max(forward_limits.scan_budget.maximum_raw_payload_bytes, _TIER3_V4_MAX_BYTES),
            max(forward_limits.maximum_graph_batches, 64),
        )
    return _TIER3_V4_MAX_MEMBERS, _TIER3_V4_MAX_PAGES, _TIER3_V4_MAX_BYTES, 64


def _tier3_v4_projection_scope(serving_tables: PTG2ServingTables):
    """Bound per-request Tier-3 / Meet-in-the-Middle V4 I/O with an explicit circuit breaker."""
    max_members, max_pages, max_bytes, max_batches = _tier3_v4_projection_limits(serving_tables)
    return serving_override("v4_graph_taxonomy_projection_scope", v4_graph_taxonomy_projection_scope)(
        maximum_members=max_members,
        maximum_pages=max_pages,
        maximum_bytes=max_bytes,
        maximum_batches=max_batches,
    )


def _unresolved_tier3_set_ids(
    rate_rows: Sequence[Mapping[str, Any]],
    state: Any,
    normalized_target: int,
) -> list[str]:
    """Collect unresolved sets strictly ahead of the target_count-th confirmed hit."""
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    unresolved_ids: list[str] = []
    seen_ids: set[str] = set()
    confirmed = len(state.selected_rows)
    for rate_row in rate_rows:
        sid = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not sid:
            raise PTG2ManifestArtifactError("PTG2 geo rate row lost its provider-set identity")
        if sid in state.eligibility_by_set:
            if state.eligibility_by_set[sid]:
                confirmed += 1
                if confirmed >= normalized_target:
                    break
        elif sid not in seen_ids:
            seen_ids.add(sid)
            unresolved_ids.append(sid)
    return unresolved_ids


async def _ensure_set_keys_for_ids(
    ctx: _Tier3GraphContext,
    set_ids: Sequence[str],
) -> dict[str, int]:
    """Resolve integer provider_set_key values reusing keys captured on forward rows."""
    missing_ids = [sid for sid in set_ids if sid not in ctx.state.set_key_by_id]
    if missing_ids:
        fetched = await serving_override("_provider_set_keys_for_ids", _provider_set_keys_for_ids)(
            ctx.session, ctx.serving_tables, missing_ids
        )
        if set(fetched) != set(missing_ids):
            raise PTG2ManifestArtifactError("PTG2 geo rate provider set identity is missing")
        ctx.state.set_key_by_id.update({sid: int(key) for sid, key in fetched.items()})
    return {sid: ctx.state.set_key_by_id[sid] for sid in set_ids}


def _apply_cached_group_eligibility(
    set_ids: Sequence[str],
    set_key_by_id: Mapping[str, int],
    groups_by_set_key: Mapping[int, tuple[int, ...]],
    state: Any,
) -> dict[str, tuple[int, ...]]:
    """Resolve any set decided by already-known group hits or misses and return remaining groups."""
    remaining_by_sid: dict[str, tuple[int, ...]] = {}
    for sid in set_ids:
        group_keys = groups_by_set_key.get(set_key_by_id[sid], ())
        if not group_keys and state.budget.provider_counts_by_id.get(sid, 0) > 0:
            raise PTG2ManifestArtifactError("PTG2 geo rate membership disagrees with its provider count")
        if any(group_key in state.eligible_group_keys for group_key in group_keys):
            state.eligibility_by_set[sid] = True
            continue
        unresolved_groups = tuple(group_key for group_key in group_keys if group_key not in state.ineligible_group_keys)
        if not unresolved_groups:
            state.eligibility_by_set[sid] = False
            continue
        remaining_by_sid[sid] = unresolved_groups
    return remaining_by_sid


def _remaining_tier3_members(
    set_ids: Sequence[str] | Mapping[str, Any],
    state: Any,
) -> int:
    """Count remaining unchecked candidate members across unresolved Tier-3 sets."""
    return sum(
        max(
            state.budget.provider_counts_by_id[sid]
            - len(state.checked_prefix_by_set.get(sid, ()))
            - state.speculative_charged_by_set.get(sid, 0),
            0,
        )
        for sid in set_ids
    )


def _can_batch_small_groups(
    remaining_by_sid: Mapping[str, tuple[int, ...]],
    state: Any,
) -> bool:
    """Check whether batching all remaining small-group sets fits the candidate and batch budgets."""
    return (
        state.budget.candidate_members + _remaining_tier3_members(remaining_by_sid, state)
        <= state.budget.maximum_candidate_members
        and state.budget.graph_batches < state.effective_max_batches
    )


async def _lookup_set_groups_bounded(
    ctx: _Tier3GraphContext,
    set_keys: tuple[int, ...],
) -> dict[int, tuple[int, ...]]:
    """Read set_groups_direct under the Tier-3 V4 projection scope circuit breaker."""
    try:
        with _tier3_v4_projection_scope(ctx.serving_tables):
            return await lookup_v4_relation_members(
                ctx.session,
                snapshot_key=ctx.snapshot_key,
                relation="set_groups_direct",
                owner_keys=set_keys,
                schema_name=ctx.payload_schema,
            )
    except PTG2SharedBlockError as exc:
        if not _is_v4_member_limit(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc


async def _load_tier3_reverse_geo_scope(
    ctx: _Tier3GraphContext,
    bounded_reverse_fn: Any,
    *,
    reserved_forward_members: int = 0,
) -> tuple[tuple[int, ...], bool] | None:
    """Lazily load and cache one bounded local geo NPI scope while reserving forward fallback budget."""
    if ctx.state.reverse_geo_scope is not None:
        return ctx.state.reverse_geo_scope
    match_limit = max(serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)(), 1)
    remaining = ctx.state.budget.maximum_candidate_members - ctx.state.budget.candidate_members
    if remaining <= 0:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    reserved = max(int(reserved_forward_members), 0)
    if reserved <= remaining:
        available_reverse = remaining - reserved
        if available_reverse <= 0:
            return (), False
        candidate_limit = min(match_limit, available_reverse)
    else:
        candidate_limit = min(match_limit, remaining)
    bounded = await bounded_reverse_fn(ctx.session, ctx.serving_tables, ctx.args, candidate_limit)
    if bounded is None:
        return None
    candidate_npis, is_exhausted = bounded
    ctx.state.budget.candidate_members += len(candidate_npis)
    if serving_override("_is_ptg2_provider_filter_requested", _is_ptg2_provider_filter_requested)(ctx.args):
        candidate_npis = await serving_override("_filter_npis_by_taxonomy", _filter_npis_by_taxonomy)(
            ctx.session, ctx.args, candidate_npis, limit=max(len(candidate_npis), 1)
        )
    ctx.state.reverse_geo_scope = (candidate_npis, is_exhausted)
    ctx.state.reverse_geo_limit = candidate_limit
    if is_exhausted:
        ctx.state.local_npi_set = frozenset(candidate_npis)
    return ctx.state.reverse_geo_scope


async def _ensure_local_npi_keys(
    ctx: _Tier3GraphContext,
    local_npis: tuple[int, ...],
) -> tuple[int, ...]:
    """Translate exhausted local NPIs to snapshot-local integer keys once per request."""
    if ctx.state.local_npi_keys is not None:
        return ctx.state.local_npi_keys
    if not local_npis:
        ctx.state.local_npi_keys = ()
        return ()
    key_by_npi = await v4_npi_keys_for_values(
        ctx.session,
        snapshot_key=ctx.snapshot_key,
        npis=local_npis,
        schema_name=ctx.payload_schema,
    )
    ctx.state.local_npi_keys = tuple(sorted({int(npi_key) for npi_key in key_by_npi.values()}))
    return ctx.state.local_npi_keys


async def _has_small_group_npi_matches(
    ctx: _Tier3GraphContext,
    unseen_npi_keys: tuple[int, ...],
    probe_npis_fn: Any,
) -> bool:
    """Resolve unseen small-group NPI keys against the local NPI set or a single geo probe."""
    if not unseen_npi_keys:
        return True
    npi_by_key = await v4_npi_values_for_keys(
        ctx.session,
        snapshot_key=ctx.snapshot_key,
        npi_keys=unseen_npi_keys,
        schema_name=ctx.payload_schema,
    )
    if ctx.state.local_npi_set is not None:
        for npi_key, npi in npi_by_key.items():
            is_matched = int(npi) in ctx.state.local_npi_set
            ctx.state.geo_match_by_npi[int(npi)] = is_matched
            ctx.state.geo_match_by_npi_key[int(npi_key)] = is_matched
        return True
    if not await probe_npis_fn(
        ctx.session, ctx.serving_tables, ctx.args, tuple(npi_by_key.values()), ctx.state.geo_match_by_npi
    ):
        return False
    for npi_key, npi in npi_by_key.items():
        ctx.state.geo_match_by_npi_key[int(npi_key)] = bool(ctx.state.geo_match_by_npi.get(int(npi), False))
    return True


async def _has_small_group_batch_match(
    ctx: _Tier3GraphContext,
    remaining_by_sid: Mapping[str, tuple[int, ...]],
    probe_npis_fn: Any,
) -> bool:
    """Resolve a small-group Tier-3 batch in one integer-key V4 round-trip plus one geo probe."""
    additional_members = sum(
        max(
            ctx.state.budget.provider_counts_by_id[sid] - len(ctx.state.checked_prefix_by_set.get(sid, ())),
            0,
        )
        for sid in remaining_by_sid
    )
    if (
        ctx.state.budget.candidate_members + additional_members > ctx.state.budget.maximum_candidate_members
        or ctx.state.budget.graph_batches >= ctx.state.effective_max_batches
    ):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    ctx.state.budget.candidate_members += additional_members
    ctx.state.budget.graph_batches += 1
    union_groups = tuple(sorted({group_key for gkeys in remaining_by_sid.values() for group_key in gkeys}))
    with _tier3_v4_projection_scope(ctx.serving_tables):
        npi_keys_by_group = await lookup_v4_relation_members(
            ctx.session,
            snapshot_key=ctx.snapshot_key,
            relation="group_npis_exact",
            owner_keys=union_groups,
            schema_name=ctx.payload_schema,
        )
    unseen_npi_keys = tuple(
        sorted(
            {
                int(npi_key)
                for npi_keys in npi_keys_by_group.values()
                for npi_key in npi_keys
                if int(npi_key) not in ctx.state.geo_match_by_npi_key
            }
        )
    )
    if not await _has_small_group_npi_matches(ctx, unseen_npi_keys, probe_npis_fn):
        return False
    for group_key, npi_keys in npi_keys_by_group.items():
        if any(ctx.state.geo_match_by_npi_key.get(int(npi_key), False) for npi_key in npi_keys):
            ctx.state.eligible_group_keys.add(group_key)
        else:
            ctx.state.ineligible_group_keys.add(group_key)
    for sid, group_keys in remaining_by_sid.items():
        ctx.state.eligibility_by_set[sid] = any(group_key in ctx.state.eligible_group_keys for group_key in group_keys)
    return True


def _mark_partial_mitm_hits(
    local_groups: set[int],
    remaining_by_sid: Mapping[str, tuple[int, ...]],
    state: Any,
) -> None:
    """Record confirmed positive hits from completed MITM chunks without marking misses."""
    if not local_groups:
        return
    state.eligible_group_keys.update(local_groups)
    for sid, group_keys in remaining_by_sid.items():
        if sid not in state.eligibility_by_set and not local_groups.isdisjoint(group_keys):
            state.eligibility_by_set[sid] = True


async def _has_mitm_tier3_matches(
    ctx: _Tier3GraphContext,
    local_npi_keys: tuple[int, ...],
    remaining_by_sid: Mapping[str, tuple[int, ...]],
    npi_groups_manifest: V4RelationManifest,
) -> bool:
    """Resolve large sets via chunked npi_groups_exact MITM; return False to fall back safely."""
    max_members = _tier3_v4_projection_limits(ctx.serving_tables)[0]
    avg_degree = max(npi_groups_manifest.vector_member_count / max(npi_groups_manifest.owner_count, 1), 1.0)
    if len(local_npi_keys) * avg_degree > max_members * _MITM_TOTAL_MEMBER_FRACTION:
        return False
    chunk_size = max(1, min(len(local_npi_keys), int((max_members * _MITM_CHUNK_MEMBER_FRACTION) / avg_degree)))
    chunk_count = (len(local_npi_keys) + chunk_size - 1) // chunk_size
    remaining_batches = ctx.state.effective_max_batches - ctx.state.budget.graph_batches
    if remaining_batches < chunk_count + 1:
        return False
    local_groups: set[int] = set()
    for start in range(0, len(local_npi_keys), chunk_size):
        if ctx.state.budget.graph_batches >= ctx.state.effective_max_batches:
            _mark_partial_mitm_hits(local_groups, remaining_by_sid, ctx.state)
            return False
        ctx.state.budget.graph_batches += 1
        chunk = local_npi_keys[start : start + chunk_size]
        try:
            with _tier3_v4_projection_scope(ctx.serving_tables):
                groups_by_npi_key = await lookup_v4_relation_members(
                    ctx.session,
                    snapshot_key=ctx.snapshot_key,
                    relation="npi_groups_exact",
                    owner_keys=chunk,
                    schema_name=ctx.payload_schema,
                )
        except PTG2OnlineWorkBudgetExceeded:
            _mark_partial_mitm_hits(local_groups, remaining_by_sid, ctx.state)
            return False
        except PTG2SharedBlockError as exc:
            if not _is_v4_member_limit(exc):
                raise
            _mark_partial_mitm_hits(local_groups, remaining_by_sid, ctx.state)
            return False
        for group_keys in groups_by_npi_key.values():
            local_groups.update(group_keys)
    frozen_groups = frozenset(local_groups)
    ctx.state.local_first_members = frozen_groups
    ctx.state.eligible_group_keys.update(frozen_groups)
    for sid, group_keys in remaining_by_sid.items():
        ctx.state.eligibility_by_set[sid] = not frozen_groups.isdisjoint(group_keys)
    return True


async def _has_local_group_chunk_hit(
    ctx: _Tier3GraphContext,
    group_chunk_keys: tuple[int, ...],
    local_npi_keys: tuple[int, ...],
) -> bool:
    """Intersect one group chunk against local_npi_keys and update group caches."""
    if any(group_key in ctx.state.eligible_group_keys for group_key in group_chunk_keys):
        return True
    if ctx.state.budget.graph_batches >= ctx.state.effective_max_batches:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    ctx.state.budget.graph_batches += 1
    matches = await lookup_v4_relation_intersections(
        ctx.session,
        snapshot_key=ctx.snapshot_key,
        relation="group_npis_exact",
        owner_keys=group_chunk_keys,
        allowed_member_keys=local_npi_keys,
        schema_name=ctx.payload_schema,
    )
    for group_key, hit_npi_keys in matches.items():
        if hit_npi_keys:
            ctx.state.eligible_group_keys.add(group_key)
        else:
            ctx.state.ineligible_group_keys.add(group_key)
    return any(matches.values())


async def _is_set_intersecting_local_keys(
    ctx: _Tier3GraphContext,
    group_keys: tuple[int, ...],
    local_npi_keys: tuple[int, ...],
) -> bool:
    """Stream one large set's groups against known local_npi_keys with zero geo SQL."""
    ordered_groups = tuple(sorted(group_keys))
    try:
        with _tier3_v4_projection_scope(ctx.serving_tables):
            for start in range(0, len(ordered_groups), _GROUP_STREAM_BATCH_SIZE):
                group_chunk_keys = tuple(
                    group_key
                    for group_key in ordered_groups[start : start + _GROUP_STREAM_BATCH_SIZE]
                    if group_key not in ctx.state.ineligible_group_keys
                )
                if group_chunk_keys and await _has_local_group_chunk_hit(ctx, group_chunk_keys, local_npi_keys):
                    return True
    except PTG2SharedBlockError as exc:
        if not _is_v4_member_limit(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    return False


async def _probe_group_batch_forward_geo(
    ctx: _Tier3GraphContext,
    group_chunk_keys: tuple[int, ...],
    probe_chunks_fn: Any,
    *,
    max_probes: int | None = None,
) -> tuple[bool | None, int]:
    """Evaluate one bounded group batch against cached and live geo probes."""
    if ctx.state.budget.graph_batches >= ctx.state.effective_max_batches:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    ctx.state.budget.graph_batches += 1
    npi_keys_by_group = await lookup_v4_relation_members(
        ctx.session,
        snapshot_key=ctx.snapshot_key,
        relation="group_npis_exact",
        owner_keys=group_chunk_keys,
        schema_name=ctx.payload_schema,
    )
    batch_npi_keys = tuple(sorted({int(nk) for nks in npi_keys_by_group.values() for nk in nks}))
    if any(ctx.state.geo_match_by_npi_key.get(nk) is True for nk in batch_npi_keys):
        for group_key, npi_keys in npi_keys_by_group.items():
            if any(ctx.state.geo_match_by_npi_key.get(int(nk), False) for nk in npi_keys):
                ctx.state.eligible_group_keys.add(group_key)
        return True, 0
    unseen_keys = tuple(nk for nk in batch_npi_keys if nk not in ctx.state.geo_match_by_npi_key)
    if not unseen_keys:
        ctx.state.ineligible_group_keys.update(group_chunk_keys)
        return False, 0
    npi_by_key = await v4_npi_values_for_keys(
        ctx.session, snapshot_key=ctx.snapshot_key, npi_keys=unseen_keys, schema_name=ctx.payload_schema
    )
    has_cached_hit = any(ctx.state.geo_match_by_npi.get(int(npi)) is True for npi in npi_by_key.values())
    is_partial = False
    probed_count = 0
    if not has_cached_hit:
        probe_npis = tuple(int(npi) for npi in npi_by_key.values() if int(npi) not in ctx.state.geo_match_by_npi)
        if max_probes is not None and len(probe_npis) > max_probes:
            probe_npis = probe_npis[:max_probes]
            is_partial = True
        if probe_npis:
            probed_count = len(probe_npis)
            hit = await probe_chunks_fn(
                ctx.session, ctx.serving_tables, ctx.args, probe_npis, ctx.state.geo_match_by_npi
            )
            if hit is None:
                return None, probed_count
            has_cached_hit = bool(hit)
    for npi_key, npi in npi_by_key.items():
        if int(npi) in ctx.state.geo_match_by_npi:
            ctx.state.geo_match_by_npi_key[int(npi_key)] = bool(ctx.state.geo_match_by_npi[int(npi)])
    if has_cached_hit:
        return True, probed_count
    if not is_partial:
        ctx.state.ineligible_group_keys.update(group_chunk_keys)
    return False, probed_count


def _next_unresolved_group_chunk(
    ordered_groups: tuple[int, ...],
    start: int,
    chunk_width: int,
    ineligible_group_keys: set[int],
) -> tuple[int, ...]:
    """Slice one chunk of groups not yet marked ineligible."""
    return tuple(
        group_key for group_key in ordered_groups[start : start + chunk_width] if group_key not in ineligible_group_keys
    )


async def _probe_set_forward_geo(
    ctx: _Tier3GraphContext,
    sid: str,
    group_keys: tuple[int, ...],
    probe_chunks_fn: Any,
) -> bool | None:
    """Stream one set's groups in bounded batches with early-exit geo probing."""
    remaining_members = _remaining_tier3_members((sid,), ctx.state)
    if ctx.state.budget.candidate_members + remaining_members > ctx.state.budget.maximum_candidate_members:
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    ctx.state.budget.candidate_members += remaining_members
    ordered_groups = tuple(sorted(group_keys))
    try:
        with _tier3_v4_projection_scope(ctx.serving_tables):
            for start in range(0, len(ordered_groups), _GROUP_STREAM_BATCH_SIZE):
                group_chunk_keys = _next_unresolved_group_chunk(
                    ordered_groups, start, _GROUP_STREAM_BATCH_SIZE, ctx.state.ineligible_group_keys
                )
                if not group_chunk_keys:
                    continue
                if any(group_key in ctx.state.eligible_group_keys for group_key in group_chunk_keys):
                    return True
                batch_match, _probed = await _probe_group_batch_forward_geo(ctx, group_chunk_keys, probe_chunks_fn)
                if batch_match is None or batch_match:
                    return batch_match
    except PTG2SharedBlockError as exc:
        if not _is_v4_member_limit(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("candidate_members") from exc
    return False


async def _probe_set_speculative_chunks(
    ctx: _Tier3GraphContext,
    sid: str,
    group_keys: tuple[int, ...],
    probe_chunks_fn: Any,
    *,
    remaining_probe_cap: int,
) -> bool | None:
    """Probe a bounded prefix of a huge dense set; return True only on a proven hit."""
    ordered_groups = tuple(sorted(group_keys))
    chunks_run = 0
    probed_left = remaining_probe_cap
    try:
        with _tier3_v4_projection_scope(ctx.serving_tables):
            for start in range(0, len(ordered_groups), _SPECULATIVE_GROUP_STREAM_BATCH_SIZE):
                if chunks_run >= _DENSE_FORWARD_SPECULATIVE_CHUNKS or probed_left <= 0:
                    return False
                group_chunk_keys = _next_unresolved_group_chunk(
                    ordered_groups, start, _SPECULATIVE_GROUP_STREAM_BATCH_SIZE, ctx.state.ineligible_group_keys
                )
                if not group_chunk_keys:
                    continue
                if any(group_key in ctx.state.eligible_group_keys for group_key in group_chunk_keys):
                    return True
                chunks_run += 1
                budget_room = max(ctx.state.budget.maximum_candidate_members - ctx.state.budget.candidate_members, 0)
                chunk_probe_cap = min(probed_left, budget_room)
                if chunk_probe_cap <= 0:
                    return False
                batch_match, probed_count = await _probe_group_batch_forward_geo(
                    ctx, group_chunk_keys, probe_chunks_fn, max_probes=chunk_probe_cap
                )
                if probed_count > 0:
                    ctx.state.budget.candidate_members += probed_count
                    ctx.state.tier3_forward_probed_members += probed_count
                    ctx.state.speculative_charged_by_set[sid] = (
                        ctx.state.speculative_charged_by_set.get(sid, 0) + probed_count
                    )
                    probed_left -= probed_count
                if batch_match is None or batch_match:
                    return batch_match
    except PTG2OnlineWorkBudgetExceeded:
        return False
    except PTG2SharedBlockError as exc:
        if not _is_v4_member_limit(exc):
            raise
        return False
    return False


async def _probe_one_forward_tier3_set(
    ctx: _Tier3GraphContext,
    sid: str,
    group_keys: tuple[int, ...],
    probe_chunks_fn: Any,
    *,
    is_dense_reverse: bool,
) -> tuple[bool | None, bool]:
    """Probe one medium or speculative huge set; return (hit_or_none, should_continue)."""
    member_cap = _DENSE_FORWARD_TIER3_MEMBER_CAP if is_dense_reverse else _SPARSE_FORWARD_TIER3_MEMBER_CAP
    huge_members = _DENSE_FORWARD_HUGE_SET_MEMBERS if is_dense_reverse else _SPARSE_FORWARD_HUGE_SET_MEMBERS
    huge_groups = _DENSE_FORWARD_HUGE_SET_GROUPS if is_dense_reverse else _SPARSE_FORWARD_HUGE_SET_GROUPS
    rem_members = _remaining_tier3_members((sid,), ctx.state)
    if rem_members > huge_members or len(group_keys) > huge_groups:
        if not is_dense_reverse or ctx.state.tier3_forward_probed_members >= member_cap:
            return False, False
        speculative = await _probe_set_speculative_chunks(
            ctx,
            sid,
            group_keys,
            probe_chunks_fn,
            remaining_probe_cap=member_cap - ctx.state.tier3_forward_probed_members,
        )
        if speculative is True:
            ctx.state.eligibility_by_set[sid] = True
            return True, True
        return speculative, False
    if (
        ctx.state.tier3_forward_probed_members + rem_members > member_cap
        or ctx.state.budget.candidate_members + rem_members > ctx.state.budget.maximum_candidate_members
    ):
        return False, False
    is_eligible = await _probe_set_forward_geo(ctx, sid, group_keys, probe_chunks_fn)
    if is_eligible is None:
        return None, False
    ctx.state.eligibility_by_set[sid] = is_eligible
    ctx.state.tier3_forward_probed_members += rem_members
    return is_eligible, True


async def _try_forward_tier3_prefix(
    ctx: _Tier3GraphContext,
    rate_rows: Sequence[Mapping[str, Any]],
    remaining_by_sid: Mapping[str, tuple[int, ...]],
    normalized_target: int,
    *,
    is_dense_reverse: bool,
    probe_chunks_fn: Any,
) -> bool | None:
    """Resolve medium Tier-3 sets forward in cost order before paying for reverse-geo."""
    if ctx.state.reverse_geo_scope is not None:
        return True
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    confirmed = len(ctx.state.selected_rows)
    for rate_row in rate_rows:
        sid = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not sid:
            raise PTG2ManifestArtifactError("PTG2 geo rate row lost its provider-set identity")
        if sid in ctx.state.eligibility_by_set:
            if ctx.state.eligibility_by_set[sid]:
                confirmed += 1
                if confirmed >= normalized_target:
                    return True
            continue
        group_keys = remaining_by_sid.get(sid)
        if group_keys is None:
            continue
        is_eligible, should_continue = await _probe_one_forward_tier3_set(
            ctx, sid, group_keys, probe_chunks_fn, is_dense_reverse=is_dense_reverse
        )
        if is_eligible is None:
            return None
        if is_eligible:
            confirmed += 1
            if confirmed >= normalized_target:
                return True
        if not should_continue:
            break
    return True


async def _has_sequential_tier3_matches(
    ctx: _Tier3GraphContext,
    rate_rows: Sequence[Mapping[str, Any]],
    remaining_by_sid: Mapping[str, tuple[int, ...]],
    normalized_target: int,
    *,
    local_npi_keys: tuple[int, ...] | None,
    probe_chunks_fn: Any,
) -> bool:
    """Resolve remaining large sets lazily in cost order until target_count hits are secured."""
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    confirmed = len(ctx.state.selected_rows)
    for rate_row in rate_rows:
        sid = manifest_id_fn(rate_row.get("provider_set_global_id_128"))
        if not sid:
            raise PTG2ManifestArtifactError("PTG2 geo rate row lost its provider-set identity")
        if sid not in ctx.state.eligibility_by_set and sid in remaining_by_sid:
            if local_npi_keys is not None:
                is_eligible: bool | None = await _is_set_intersecting_local_keys(
                    ctx, remaining_by_sid[sid], local_npi_keys
                )
            else:
                is_eligible = await _probe_set_forward_geo(ctx, sid, remaining_by_sid[sid], probe_chunks_fn)
            if is_eligible is None:
                return False
            ctx.state.eligibility_by_set[sid] = is_eligible
        if ctx.state.eligibility_by_set.get(sid):
            confirmed += 1
            if confirmed >= normalized_target:
                break
    return True


async def _has_reverse_tier3_matches(
    ctx: _Tier3GraphContext,
    rate_rows: Sequence[Mapping[str, Any]],
    remaining_by_sid: Mapping[str, tuple[int, ...]],
    normalized_target: int,
    est_fwd_all: float,
    npi_groups_manifest: V4RelationManifest,
    callbacks: _Tier3PageCallbacks,
) -> bool:
    """Pick Meet-in-the-Middle or lazy streaming based on local reverse-geo scope exhaustion."""
    first_sid = next(iter(remaining_by_sid))
    reserved_forward = _remaining_tier3_members((first_sid,), ctx.state)
    reverse_scope = await _load_tier3_reverse_geo_scope(
        ctx, callbacks.bounded_reverse_fn, reserved_forward_members=reserved_forward
    )
    if reverse_scope is None:
        return False
    local_npis, is_exhausted = reverse_scope
    if is_exhausted and ctx.state.stop_on_exhausted_reverse_scope:
        ctx.state.handover_to_oversized = True
        return True
    local_npi_keys: tuple[int, ...] | None = None
    if is_exhausted:
        local_npi_keys = await _ensure_local_npi_keys(ctx, local_npis)
        if not local_npi_keys:
            for sid in remaining_by_sid:
                ctx.state.eligibility_by_set[sid] = False
            return True
        est_rev = _est_relation_pages(npi_groups_manifest, len(local_npi_keys))
        if est_rev <= est_fwd_all and est_rev <= _TIER3_V4_MAX_PAGES:
            if await _has_mitm_tier3_matches(ctx, local_npi_keys, remaining_by_sid, npi_groups_manifest):
                return True
            still_needed = _unresolved_tier3_set_ids(rate_rows, ctx.state, normalized_target)
            remaining_by_sid = {sid: remaining_by_sid[sid] for sid in still_needed if sid in remaining_by_sid}
            if not remaining_by_sid:
                return True
    return await _has_sequential_tier3_matches(
        ctx,
        rate_rows,
        remaining_by_sid,
        normalized_target,
        local_npi_keys=local_npi_keys,
        probe_chunks_fn=callbacks.probe_chunks_fn,
    )


async def _has_large_tier3_matches(
    ctx: _Tier3GraphContext,
    rate_rows: Sequence[Mapping[str, Any]],
    remaining_by_sid: Mapping[str, tuple[int, ...]],
    normalized_target: int,
    est_fwd_all: float,
    callbacks: _Tier3PageCallbacks,
) -> bool:
    """Resolve large Tier-3 sets via density-aware forward probing then reverse-geo MITM."""
    npi_groups_manifest = await serving_override("load_v4_relation_manifest", load_v4_relation_manifest)(
        ctx.session, snapshot_key=ctx.snapshot_key, relation="npi_groups_exact", schema_name=ctx.payload_schema
    )
    is_dense_reverse = (
        npi_groups_manifest.vector_member_count / max(npi_groups_manifest.owner_count, 1)
    ) > _DENSE_NPI_GROUPS_AVG_DEGREE
    fwd_ok = await _try_forward_tier3_prefix(
        ctx,
        rate_rows,
        remaining_by_sid,
        normalized_target,
        is_dense_reverse=is_dense_reverse,
        probe_chunks_fn=callbacks.probe_chunks_fn,
    )
    if fwd_ok is None:
        return False
    still_needed = _unresolved_tier3_set_ids(rate_rows, ctx.state, normalized_target)
    remaining_by_sid = {sid: remaining_by_sid[sid] for sid in still_needed if sid in remaining_by_sid}
    if not remaining_by_sid:
        return True
    return await _has_reverse_tier3_matches(
        ctx, rate_rows, remaining_by_sid, normalized_target, est_fwd_all, npi_groups_manifest, callbacks
    )


async def resolve_direct_tier3_page(
    session: Any,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    rate_rows: Sequence[Mapping[str, Any]],
    state: Any,
    normalized_target: int,
    *,
    callbacks: _Tier3PageCallbacks,
) -> bool | None:
    """Resolve Tier-3 large sets on one page using cost-adaptive integer-key V4 traversal.

    Returns True when handled, False when geo assurance is unavailable, or None to
    fall back to the legacy per-set `_provider_npis_for_sets` path.
    """
    if not _can_use_direct_tier3(session, serving_tables):
        return None
    unresolved_ids = _unresolved_tier3_set_ids(rate_rows, state, normalized_target)
    if not unresolved_ids:
        return True
    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    payload_schema = serving_override("_payload_schema", _payload_schema)(serving_tables)
    graph_root = await serving_override("load_v4_graph_root", load_v4_graph_root)(
        session, snapshot_key, schema_name=payload_schema
    )
    if graph_root.representation != "direct_v1":
        return None
    ctx = _Tier3GraphContext(session, serving_tables, args, snapshot_key, payload_schema, state)
    set_key_by_id = await _ensure_set_keys_for_ids(ctx, unresolved_ids)
    groups_by_set_key = await _lookup_set_groups_bounded(ctx, tuple(set_key_by_id.values()))
    if state.local_first_members is not None:
        for sid in unresolved_ids:
            state.eligibility_by_set[sid] = not state.local_first_members.isdisjoint(
                groups_by_set_key.get(set_key_by_id[sid], ())
            )
        return True
    remaining_by_sid = _apply_cached_group_eligibility(unresolved_ids, set_key_by_id, groups_by_set_key, state)
    still_needed = _unresolved_tier3_set_ids(rate_rows, state, normalized_target)
    remaining_by_sid = {sid: remaining_by_sid[sid] for sid in still_needed if sid in remaining_by_sid}
    if not remaining_by_sid:
        return True
    group_npis_manifest = await serving_override("load_v4_relation_manifest", load_v4_relation_manifest)(
        session, snapshot_key=snapshot_key, relation="group_npis_exact", schema_name=payload_schema
    )
    est_fwd_all = _est_relation_pages(
        group_npis_manifest, len({gk for gkeys in remaining_by_sid.values() for gk in gkeys})
    )
    if est_fwd_all <= _SMALL_GROUP_FORWARD_PAGE_THRESHOLD:
        if _can_batch_small_groups(remaining_by_sid, state):
            return await _has_small_group_batch_match(ctx, remaining_by_sid, callbacks.probe_npis_fn)
        return await _has_sequential_tier3_matches(
            ctx,
            rate_rows,
            remaining_by_sid,
            normalized_target,
            local_npi_keys=None,
            probe_chunks_fn=callbacks.probe_chunks_fn,
        )
    return await _has_large_tier3_matches(ctx, rate_rows, remaining_by_sid, normalized_target, est_fwd_all, callbacks)

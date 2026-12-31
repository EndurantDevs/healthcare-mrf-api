# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 projected membership queries and reverse-set helpers."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import (
    Iterable,
    Mapping,
)
from typing import Any

from api.ptg2_db_sidecars import ForwardReadBudget
from api.ptg2_shared_blocks import (
    PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
    PTG2_V3_GRAPH_NPI_TO_GROUP,
    PTG2_V3_GRAPH_PROVIDER_SET_TO_GROUP,
)
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import (
    load_v4_graph_root,
    lookup_v4_relation_member_prefixes,
    lookup_v4_relation_members,
    v4_npi_keys_for_values,
    v4_npi_values_for_keys,
)
from api.ptg_serving.address.models import (
    _PTG2_PROVIDER_NPI_PREFIX_CACHE,
    _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES,
    PTG2_SCHEMA,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.forward_pages import _version_three_provider_counts_for_keys
from api.ptg_serving.manifests.forward_rows import _lookup_shared_forward_rows
from api.ptg_serving.manifests.scope import (
    _append_reported_code_system_filter,
    _append_reported_code_value_filter,
    _provider_set_ids_for_keys,
    _provider_set_keys_for_ids,
    _ptg2_reported_code_lookup_values,
    _require_strict_shared_v3,
    _required_shared_snapshot_key,
    _shared_v3_code_scope_sql,
)
from api.ptg_serving.v4_graph.primitives import (
    _bounded_shared_forward_entries,
    _load_v4_component_sources,
    _provider_cache_snapshot_key,
    _ptg2_npi_from_member_id,
    _ptg2_npi_member_id,
    _shared_provider_group_ids_for_keys,
    _shared_provider_group_keys_for_ids,
    _shared_rate_code_rows,
    _v4_npi_projection_relations,
    _V4GraphReadBounds,
    _V4GroupPrefixRound,
    _V4NpiPrefixState,
    _V4NpiProjection,
    _V4SetGroupSources,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


def _merge_v4_source_groups(
    provider_set_key: int,
    group_sources: _V4SetGroupSources,
    groups_by_pattern: Mapping[int, tuple[int, ...]],
    groups_by_component: Mapping[int, tuple[int, ...]],
) -> tuple[int, ...]:
    if provider_set_key in group_sources.component_keys_by_set:
        group_keys = {
            int(group_key)
            for component_key in group_sources.component_keys_by_set[provider_set_key]
            for group_key in groups_by_component.get(int(component_key), ())
        }
    else:
        group_keys = {
            int(group_key)
            for pattern_key in group_sources.pattern_keys_by_set.get(provider_set_key, ())
            for group_key in groups_by_pattern.get(int(pattern_key), ())
        }
    return tuple(sorted(group_keys))


async def _load_v4_npi_projection(
    session,
    snapshot_key: int,
    normalized_npis: tuple[int, ...],
    read_bounds: _V4GraphReadBounds,
) -> _V4NpiProjection:
    """Load the first V4 NPI projection and its selected representation."""

    npi_key_by_value = await serving_override("v4_npi_keys_for_values", v4_npi_keys_for_values)(
        session,
        snapshot_key=snapshot_key,
        npis=normalized_npis,
        schema_name=read_bounds.schema_name,
    )
    root = await serving_override("load_v4_graph_root", load_v4_graph_root)(
        session,
        snapshot_key,
        schema_name=read_bounds.schema_name,
    )
    first_relation, second_relation, _ = _v4_npi_projection_relations(root.representation)
    first_members_by_npi_key = await serving_override("lookup_v4_relation_members", lookup_v4_relation_members)(
        session,
        snapshot_key=snapshot_key,
        relation=first_relation,
        owner_keys=npi_key_by_value.values(),
        schema_name=read_bounds.schema_name,
        max_members=read_bounds.max_members,
    )
    first_member_keys = tuple(
        sorted({int(first_member_key) for members in first_members_by_npi_key.values() for first_member_key in members})
    )
    return _V4NpiProjection(
        npi_key_by_value=npi_key_by_value,
        representation=root.representation,
        second_relation=second_relation,
        first_members_by_npi_key=first_members_by_npi_key,
        first_member_keys=first_member_keys,
    )


async def _legacy_graph_owner_keys(
    session,
    serving_tables: PTG2ServingTables,
    direction: int,
    owner_ids: list[str],
) -> Mapping[str, int]:
    """Translate legacy graph owner IDs to dense relation keys."""

    if direction == PTG2_V3_GRAPH_NPI_TO_GROUP:
        owner_key_by_id = {
            owner_id: npi for owner_id in owner_ids if (npi := _ptg2_npi_from_member_id(owner_id)) is not None
        }
        if len(owner_key_by_id) != len(owner_ids):
            raise PTG2ManifestArtifactError("PTG2 shared NPI graph owner is malformed")
        return owner_key_by_id
    if direction == PTG2_V3_GRAPH_PROVIDER_SET_TO_GROUP:
        return await serving_override("_provider_set_keys_for_ids", _provider_set_keys_for_ids)(
            session,
            serving_tables,
            owner_ids,
        )
    return await serving_override("_shared_provider_group_keys_for_ids", _shared_provider_group_keys_for_ids)(
        session,
        serving_tables,
        owner_ids,
    )


async def _legacy_graph_member_ids(
    session,
    serving_tables: PTG2ServingTables,
    direction: int,
    member_keys: set[int],
) -> Mapping[int, str]:
    """Translate legacy dense member keys to stable relation IDs."""

    if direction in {
        PTG2_V3_GRAPH_NPI_TO_GROUP,
        PTG2_V3_GRAPH_PROVIDER_SET_TO_GROUP,
    }:
        return await serving_override("_shared_provider_group_ids_for_keys", _shared_provider_group_ids_for_keys)(
            session,
            serving_tables,
            member_keys,
        )
    if direction == PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET:
        return await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
            session,
            serving_tables,
            member_keys,
        )
    npi_member_id_fn = serving_override("_ptg2_npi_member_id", _ptg2_npi_member_id)
    return {npi: npi_member_id_fn(npi) for npi in member_keys}


async def _shared_forward_entries_for_code_rows(
    session,
    serving_tables: PTG2ServingTables,
    code_rows: Iterable[Mapping[str, Any]],
    *,
    provider_set_keys: Iterable[int] | None = None,
    scan_budget: ForwardReadBudget | None = None,
) -> list[Any]:
    """Load compatible forward entries, bounding filtered reads when requested."""

    normalized_provider_set_keys = (
        tuple(sorted({int(provider_set_key) for provider_set_key in provider_set_keys}))
        if provider_set_keys is not None
        else None
    )
    if scan_budget is not None:
        return await _bounded_shared_forward_entries(
            session,
            serving_tables,
            code_rows,
            normalized_provider_set_keys,
            scan_budget,
        )
    provider_counts_by_key = await serving_override(
        "_version_three_provider_counts_for_keys",
        _version_three_provider_counts_for_keys,
    )(
        session,
        serving_tables,
        normalized_provider_set_keys,
    )
    lookup_forward_rows_fn = serving_override("_lookup_shared_forward_rows", _lookup_shared_forward_rows)
    forward_entries: list[Any] = []
    for code_row in code_rows:
        code_key = code_row.get("code_key")
        if code_key is None:
            continue
        code_entries = await lookup_forward_rows_fn(
            session,
            serving_tables,
            int(code_key),
            provider_set_keys=normalized_provider_set_keys,
            provider_counts_by_key=provider_counts_by_key,
        )
        forward_entries.extend(code_entries)
    return forward_entries


async def _provider_group_ids_for_key_members(
    session,
    serving_tables: PTG2ServingTables,
    groups_by_provider_set: Mapping[int, tuple[int, ...]],
    *,
    graph_label: str,
) -> tuple[str, ...]:
    """Validate dense provider-group keys and return stable IDs."""

    group_keys = tuple(
        sorted(
            {
                int(group_key)
                for provider_set_group_keys in groups_by_provider_set.values()
                for group_key in provider_set_group_keys
            }
        )
    )
    group_id_by_key = await serving_override(
        "_shared_provider_group_ids_for_keys",
        _shared_provider_group_ids_for_keys,
    )(
        session,
        serving_tables,
        group_keys,
    )
    if set(group_id_by_key) != set(group_keys):
        raise PTG2ManifestArtifactError(f"{graph_label} references a missing provider-group dictionary key")
    return tuple(group_id_by_key[group_key] for group_key in group_keys)


async def _shared_rate_code_scope_rows(
    session,
    serving_tables: PTG2ServingTables,
    *,
    plan_id: str,
    plan_market_type: str,
    reported_code: str,
    code_system: str | None,
) -> list[dict[str, Any]]:
    """Resolve exact logical plan/code metadata without reading its rate block."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    if not plan_id or not reported_code:
        return []
    scope_join_sql, filters, params, plan_order = serving_override(
        "_shared_v3_code_scope_sql",
        _shared_v3_code_scope_sql,
    )(
        serving_tables,
        requested_plan=plan_id,
        plan_market_type=plan_market_type,
    )
    filters.append("code_metadata.snapshot_key = :shared_snapshot_key")
    params["shared_snapshot_key"] = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
        serving_tables
    )
    _append_reported_code_value_filter(
        filters,
        params,
        column="code_metadata.reported_code",
        param_name="reported_code",
        values=_ptg2_reported_code_lookup_values(code_system, reported_code),
    )
    _append_reported_code_system_filter(
        filters,
        params,
        column="code_metadata.reported_code_system",
        code_system=code_system,
    )
    return await serving_override("_shared_rate_code_rows", _shared_rate_code_rows)(
        session,
        serving_tables,
        scope_join_sql,
        filters,
        params,
        plan_order,
    )


def _cached_provider_npi_prefixes(
    serving_tables: PTG2ServingTables,
    provider_set_ids: tuple[str, ...],
    requested_limit: int,
) -> tuple[dict[str, tuple[int, ...]], tuple[str, ...]]:
    """Return reusable prefixes and provider sets that still need loading."""

    shared_snapshot_key = _provider_cache_snapshot_key(serving_tables)
    prefix_cache = serving_override("_PTG2_PROVIDER_NPI_PREFIX_CACHE", _PTG2_PROVIDER_NPI_PREFIX_CACHE)
    npis_by_set: dict[str, tuple[int, ...]] = {}
    missing_provider_set_ids: list[str] = []
    for provider_set_id in provider_set_ids:
        cache_key = (shared_snapshot_key, provider_set_id)
        cache_entry = prefix_cache.get(cache_key)
        if cache_entry is None:
            missing_provider_set_ids.append(provider_set_id)
            continue
        cached_limit, cached_npis, is_complete = cache_entry
        if not is_complete and cached_limit < requested_limit:
            missing_provider_set_ids.append(provider_set_id)
            continue
        prefix_cache.move_to_end(cache_key)
        npis_by_set[provider_set_id] = cached_npis[:requested_limit]
    return npis_by_set, tuple(missing_provider_set_ids)


def _provider_npi_prefix_cache_state(
    serving_tables: PTG2ServingTables,
) -> tuple[Any, int, int | str]:
    """Resolve prefix cache state once per batch to avoid inner-loop lookups."""

    return (
        serving_override("_PTG2_PROVIDER_NPI_PREFIX_CACHE", _PTG2_PROVIDER_NPI_PREFIX_CACHE),
        serving_override(
            "_PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES",
            _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES,
        ),
        _provider_cache_snapshot_key(serving_tables),
    )


def _cache_provider_npi_prefix(
    serving_tables: PTG2ServingTables,
    provider_set_id: str,
    requested_limit: int,
    npis: tuple[int, ...],
    *,
    is_complete: bool,
    cache_state: tuple[Any, int, int | str] | None = None,
) -> None:
    """Store one bounded provider-set prefix under its sealed snapshot key."""

    prefix_cache, max_entries, snapshot_key = (
        cache_state if cache_state is not None else _provider_npi_prefix_cache_state(serving_tables)
    )
    cache_key = (
        snapshot_key,
        provider_set_id,
    )
    prefix_cache[cache_key] = (
        requested_limit,
        npis,
        is_complete,
    )
    prefix_cache.move_to_end(cache_key)
    while len(prefix_cache) > max_entries:
        prefix_cache.popitem(last=False)


async def _load_v4_group_sources(
    session,
    *,
    snapshot_key: int,
    provider_set_keys: Iterable[int],
    maximum_pattern_degree: int,
    maximum_component_degree: int | None,
    schema_name: str = PTG2_SCHEMA,
) -> _V4SetGroupSources:
    """Choose the bounded pattern or exact component first hop per set."""

    normalized_set_keys = tuple(sorted({int(key) for key in provider_set_keys}))
    if not normalized_set_keys:
        return _V4SetGroupSources({}, {})
    pattern_prefixes = await serving_override(
        "lookup_v4_relation_member_prefixes",
        lookup_v4_relation_member_prefixes,
    )(
        session,
        snapshot_key=int(snapshot_key),
        relation="set_patterns",
        owner_keys=normalized_set_keys,
        schema_name=schema_name,
        limit_per_owner=maximum_pattern_degree + 1,
    )
    if set(pattern_prefixes) != set(normalized_set_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 set-pattern relation is incomplete")
    overflow_set_keys = tuple(
        provider_set_key
        for provider_set_key in normalized_set_keys
        if len(pattern_prefixes[provider_set_key]) > maximum_pattern_degree
    )
    overflow_set_key_set = frozenset(overflow_set_keys)
    pattern_keys_by_set = {
        provider_set_key: pattern_prefixes[provider_set_key]
        for provider_set_key in normalized_set_keys
        if provider_set_key not in overflow_set_key_set
    }
    if not overflow_set_keys:
        return _V4SetGroupSources(pattern_keys_by_set, {})
    component_keys_by_set = await _load_v4_component_sources(
        session,
        snapshot_key=int(snapshot_key),
        overflow_set_keys=overflow_set_keys,
        maximum_component_degree=maximum_component_degree,
        schema_name=schema_name,
    )
    return _V4SetGroupSources(
        pattern_keys_by_set=pattern_keys_by_set,
        component_keys_by_set=component_keys_by_set,
    )


def _index_new_v4_groups(
    prefix_round: _V4GroupPrefixRound,
    state: _V4NpiPrefixState,
) -> dict[int, list[str]]:
    """Index only newly exposed groups while enforcing stable prefix growth."""

    provider_set_ids_by_group: dict[int, list[str]] = defaultdict(list)
    for provider_set_id, group_keys in prefix_round.group_keys_by_set.items():
        previous_group_keys = state.group_keys_by_set[provider_set_id]
        if group_keys[: len(previous_group_keys)] != previous_group_keys:
            raise PTG2ManifestArtifactError("PTG2 V4 provider-group prefix changed")
        for group_key in group_keys[len(previous_group_keys) :]:
            provider_set_ids_by_group[int(group_key)].append(provider_set_id)
        state.group_keys_by_set[provider_set_id] = group_keys
    return provider_set_ids_by_group


def _append_v4_group_npis(
    state: _V4NpiPrefixState,
    group_npi_keys: tuple[int, ...],
    provider_set_ids: Iterable[str],
    target_count_by_set: Mapping[str, int],
) -> None:
    """Append one group's ordered NPIs to every still-active owner."""

    for provider_set_id in provider_set_ids:
        if provider_set_id in state.completed_provider_set_ids:
            continue
        selected_npi_keys = state.selected_npi_keys_by_set[provider_set_id]
        seen_npi_keys = state.seen_npi_keys_by_set[provider_set_id]
        target_count = target_count_by_set[provider_set_id]
        for npi_key in group_npi_keys:
            normalized_npi_key = int(npi_key)
            if normalized_npi_key in seen_npi_keys:
                continue
            seen_npi_keys.add(normalized_npi_key)
            selected_npi_keys.append(normalized_npi_key)
            if len(selected_npi_keys) >= target_count:
                state.completed_provider_set_ids.add(provider_set_id)
                break


def _active_v4_group_batch(
    ordered_group_keys: tuple[int, ...],
    batch_start: int,
    batch_size: int,
    provider_set_ids_by_group: Mapping[int, list[str]],
    state: _V4NpiPrefixState,
) -> tuple[int, ...]:
    return tuple(
        group_key
        for group_key in ordered_group_keys[batch_start : batch_start + batch_size]
        if any(
            provider_set_id not in state.completed_provider_set_ids
            for provider_set_id in provider_set_ids_by_group[group_key]
        )
    )


def _v4_group_batch_member_limit(
    group_batch_keys: tuple[int, ...],
    provider_set_ids_by_group: Mapping[int, list[str]],
    state: _V4NpiPrefixState,
    target_count_by_set: Mapping[str, int],
) -> int:
    active_provider_set_ids = {
        provider_set_id
        for group_key in group_batch_keys
        for provider_set_id in provider_set_ids_by_group[group_key]
        if provider_set_id not in state.completed_provider_set_ids
    }
    return max(target_count_by_set[provider_set_id] for provider_set_id in active_provider_set_ids)


def _mark_v4_prefix_completion(
    prefix_round: _V4GroupPrefixRound,
    state: _V4NpiPrefixState,
    target_count_by_set: Mapping[str, int],
) -> None:
    for provider_set_id, is_complete in prefix_round.is_complete_by_set.items():
        selected_count = len(state.selected_npi_keys_by_set[provider_set_id])
        target_count = target_count_by_set[provider_set_id]
        if selected_count >= target_count:
            state.completed_provider_set_ids.add(provider_set_id)
        elif is_complete:
            raise PTG2ManifestArtifactError("PTG2 V4 provider count exceeds exact graph membership")


def _bounded_v4_prefix_round(
    raw_prefix_round: _V4GroupPrefixRound,
    group_limit: int,
) -> _V4GroupPrefixRound:
    return _V4GroupPrefixRound(
        group_keys_by_set={
            provider_set_id: group_keys[:group_limit]
            for provider_set_id, group_keys in (raw_prefix_round.group_keys_by_set.items())
        },
        is_complete_by_set={
            provider_set_id: (raw_prefix_round.is_complete_by_set[provider_set_id] and len(group_keys) <= group_limit)
            for provider_set_id, group_keys in (raw_prefix_round.group_keys_by_set.items())
        },
    )


async def _resolve_v4_npi_member_ids(
    session,
    snapshot_key: int,
    provider_set_ids: tuple[str, ...],
    state: _V4NpiPrefixState,
    *,
    schema_name: str = PTG2_SCHEMA,
) -> dict[str, tuple[str, ...]]:
    """Resolve dense keys only after bounded graph traversal completes."""

    selected_npi_keys = {
        npi_key
        for provider_set_npi_keys in state.selected_npi_keys_by_set.values()
        for npi_key in provider_set_npi_keys
    }
    npi_by_key = await serving_override("v4_npi_values_for_keys", v4_npi_values_for_keys)(
        session,
        snapshot_key=snapshot_key,
        npi_keys=selected_npi_keys,
        schema_name=schema_name,
    )
    if set(npi_by_key) != selected_npi_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 NPI dictionary is incomplete")
    npi_member_id_fn = serving_override("_ptg2_npi_member_id", _ptg2_npi_member_id)
    return {
        provider_set_id: tuple(
            npi_member_id_fn(npi_by_key[npi_key]) for npi_key in state.selected_npi_keys_by_set[provider_set_id]
        )
        for provider_set_id in provider_set_ids
    }

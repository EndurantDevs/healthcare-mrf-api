# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 multi-step graph traversal and bounded NPI prefix walkers."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from typing import Any

from api.ptg2_db_sidecars import (
    ForwardReadBudget,
    lookup_shared_graph_members_from_db,
)
from api.ptg2_shared_blocks import (
    PTG2_V3_GRAPH_GROUP_TO_NPI,
    PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
    PTG2_V3_GRAPH_NPI_TO_GROUP,
    PTG2_V3_GRAPH_PROVIDER_SET_TO_GROUP,
)
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import (
    load_v4_graph_root,
    load_v4_relation_manifest,
    lookup_v4_ordered_npi_prefix_overrides,
    lookup_v4_relation_member_prefixes,
    lookup_v4_relation_members,
    record_v4_hot_prefix_request,
    record_v4_npi_prefix_override_sets,
    v4_graph_request_scope,
)
from api.ptg_serving.address.models import PTG2_SCHEMA
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _provider_set_metadata_for_ids,
    _required_shared_snapshot_key,
)
from api.ptg_serving.v4_graph.primitives import (
    _is_v4_group_prefix_complete,
    _is_v4_reverse_scope_cheaper,
    _load_v4_source_groups,
    _normalized_optional_integer_keys,
    _normalized_projection_member_limit,
    _require_legacy_projection_bound,
    _v4_npi_prefix_digest,
    _v4_npi_projection_relations,
    _v4_sets_from_first_members,
    _V4GraphReadBounds,
    _V4GroupPrefixRound,
    _V4NpiGroupSources,
    _V4NpiPrefixState,
    _V4NpiProjection,
)
from api.ptg_serving.v4_graph.projection import (
    _active_v4_group_batch,
    _append_v4_group_npis,
    _bounded_v4_prefix_round,
    _index_new_v4_groups,
    _legacy_graph_member_ids,
    _legacy_graph_owner_keys,
    _load_v4_group_sources,
    _load_v4_npi_projection,
    _mark_v4_prefix_completion,
    _merge_v4_source_groups,
    _resolve_v4_npi_member_ids,
    _shared_forward_entries_for_code_rows,
    _shared_rate_code_scope_rows,
    _v4_group_batch_member_limit,
)
from api.ptg_serving.v4_graph.sources import (
    _v4_group_prefix_for_set,
    _v4_group_source_owner_keys,
    _v4_group_source_scopes,
    _v4_hot_prefix_limits,
    _v4_initial_projection_read_bounds,
    _v4_members_via_projection,
    _v4_npi_batch_size,
    _v4_npi_scope,
    _v4_npi_source_metadata,
    _v4_npi_targets_by_set,
    _v4_override_metadata_by_key,
    _v4_pattern_members_for_sets,
    _v4_second_hop_read_bounds,
    _v4_sets_by_npi_reverse,
    _v4_sets_from_projection,
    _v4_source_scope,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _v4_groups_via_sources(
    session,
    *,
    snapshot_key: int,
    provider_set_keys: Iterable[int],
    max_members: int | None,
    maximum_pattern_degree: int,
    maximum_component_degree: int | None,
    schema_name: str = PTG2_SCHEMA,
) -> dict[int, tuple[int, ...]]:
    """Resolve exact set groups through a bounded per-set pattern/component hop."""

    normalized_set_keys = tuple(sorted({int(key) for key in provider_set_keys}))
    if not normalized_set_keys:
        return {}
    member_budget = None if max_members is None else int(max_members)
    group_sources = await serving_override(
        "_load_v4_pattern_set_group_sources",
        _load_v4_pattern_set_group_sources,
    )(
        session,
        snapshot_key=int(snapshot_key),
        provider_set_keys=normalized_set_keys,
        maximum_pattern_degree=maximum_pattern_degree,
        maximum_component_degree=maximum_component_degree,
        schema_name=schema_name,
    )
    pattern_keys, component_keys = _v4_group_source_owner_keys(group_sources)
    groups_by_pattern, groups_by_component = await serving_override(
        "_load_v4_source_groups",
        _load_v4_source_groups,
    )(
        session,
        snapshot_key=int(snapshot_key),
        pattern_keys=pattern_keys,
        component_keys=component_keys,
        member_budget=member_budget,
        schema_name=schema_name,
    )
    if set(groups_by_pattern) != set(pattern_keys) or set(groups_by_component) != set(component_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 provider-group relation is incomplete")
    members_by_set: dict[int, tuple[int, ...]] = {}
    returned_member_count = 0
    for provider_set_key in normalized_set_keys:
        members = _merge_v4_source_groups(
            provider_set_key,
            group_sources,
            groups_by_pattern,
            groups_by_component,
        )
        if member_budget is not None and len(members) > member_budget:
            raise PTG2ManifestArtifactError("PTG2 V4 graph selection exceeds max_members")
        returned_member_count += len(members)
        if member_budget is not None and returned_member_count > member_budget:
            raise PTG2ManifestArtifactError("PTG2 V4 graph selection exceeds max_members")
        members_by_set[provider_set_key] = members
    return members_by_set


_v4_set_group_members_through_sources = _v4_groups_via_sources


async def _v4_members_through_projection(
    session,
    serving_tables: PTG2ServingTables,
    *,
    owner_keys: Iterable[int],
    direct_relation: str,
    projection_relation: str,
    projected_member_relation: str,
    max_members: int | None = None,
    enforce_hot_component_degree: bool = False,
) -> dict[int, tuple[int, ...]]:
    """Resolve a direct or pattern-factored relation without flat expansion."""

    member_budget = None if max_members is None else int(max_members)
    if member_budget is not None and member_budget < 0:
        raise PTG2ManifestArtifactError("max_members must be non-negative")
    normalized_owner_keys = tuple(sorted({int(owner_key) for owner_key in owner_keys}))
    if not normalized_owner_keys:
        return {}
    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    payload_schema = serving_override("_payload_schema", _payload_schema)(serving_tables)
    root = await serving_override("load_v4_graph_root", load_v4_graph_root)(
        session,
        snapshot_key,
        schema_name=payload_schema,
    )
    if root.representation == "direct_v1":
        return await serving_override("lookup_v4_relation_members", lookup_v4_relation_members)(
            session,
            snapshot_key=snapshot_key,
            relation=direct_relation,
            owner_keys=normalized_owner_keys,
            schema_name=payload_schema,
            max_members=member_budget,
        )
    if projection_relation == "set_patterns" and projected_member_relation == "pattern_groups":
        hot_limits = serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables)
        return await _v4_set_group_members_through_sources(
            session,
            snapshot_key=snapshot_key,
            provider_set_keys=normalized_owner_keys,
            max_members=member_budget,
            maximum_pattern_degree=hot_limits.maximum_patterns_per_set,
            maximum_component_degree=(
                hot_limits.maximum_components_per_fallback_set if enforce_hot_component_degree else None
            ),
            schema_name=payload_schema,
        )
    return await _v4_members_via_projection(
        session,
        snapshot_key=snapshot_key,
        owner_keys=normalized_owner_keys,
        projection_relation=projection_relation,
        projected_member_relation=projected_member_relation,
        member_budget=member_budget,
        schema_name=payload_schema,
    )


async def _v4_reverse_members_for_sets(
    session,
    *,
    snapshot_key: int,
    representation: str,
    first_member_count: int,
    allowed_provider_sets: tuple[int, ...],
    forward_relation: str,
    maximum_pattern_degree: int,
    read_bounds: _V4GraphReadBounds,
) -> Mapping[int, tuple[int, ...]] | None:
    """Choose a bounded reverse projection when its manifest cost is lower."""

    _, _, reverse_relation = _v4_npi_projection_relations(representation)
    load_manifest_fn = serving_override("load_v4_relation_manifest", load_v4_relation_manifest)
    forward_manifest = await load_manifest_fn(
        session,
        snapshot_key=snapshot_key,
        relation=forward_relation,
        schema_name=read_bounds.schema_name,
    )
    reverse_manifest = await load_manifest_fn(
        session,
        snapshot_key=snapshot_key,
        relation=reverse_relation,
        schema_name=read_bounds.schema_name,
    )
    if not _is_v4_reverse_scope_cheaper(
        first_member_count=first_member_count,
        allowed_provider_set_count=len(allowed_provider_sets),
        forward_member_count=forward_manifest.logical_member_count,
        forward_owner_count=forward_manifest.owner_count,
        reverse_member_count=reverse_manifest.logical_member_count,
        reverse_owner_count=reverse_manifest.owner_count,
    ):
        return None
    if representation != "pattern_v1":
        return await serving_override("lookup_v4_relation_members", lookup_v4_relation_members)(
            session,
            snapshot_key=snapshot_key,
            relation=reverse_relation,
            owner_keys=allowed_provider_sets,
            schema_name=read_bounds.schema_name,
            max_members=read_bounds.max_members,
        )
    return await _v4_pattern_members_for_sets(
        session,
        snapshot_key=snapshot_key,
        reverse_relation=reverse_relation,
        allowed_provider_sets=allowed_provider_sets,
        maximum_pattern_degree=maximum_pattern_degree,
        read_bounds=read_bounds,
    )


async def _v4_scoped_reverse_sets(
    session,
    serving_tables: PTG2ServingTables,
    snapshot_key: int,
    normalized_npis: tuple[int, ...],
    projection: _V4NpiProjection,
    allowed_provider_sets: tuple[int, ...] | None,
    read_bounds: _V4GraphReadBounds,
) -> dict[int, tuple[int, ...]] | None:
    """Resolve a code-scoped reverse result when that direction is cheaper."""

    if allowed_provider_sets is None:
        return None
    first_members_by_allowed_set = await serving_override(
        "_v4_reverse_members_for_sets",
        _v4_reverse_members_for_sets,
    )(
        session,
        snapshot_key=snapshot_key,
        representation=projection.representation,
        first_member_count=len(projection.first_member_keys),
        allowed_provider_sets=allowed_provider_sets,
        forward_relation=projection.second_relation,
        maximum_pattern_degree=(
            serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables).maximum_patterns_per_set
        ),
        read_bounds=read_bounds,
    )
    if first_members_by_allowed_set is None:
        return None
    return _v4_sets_by_npi_reverse(
        normalized_npis=normalized_npis,
        npi_key_by_value=projection.npi_key_by_value,
        first_members_by_npi_key=projection.first_members_by_npi_key,
        first_members_by_allowed_set=first_members_by_allowed_set,
        allowed_provider_sets=allowed_provider_sets,
        max_members=read_bounds.max_members,
    )


async def _v4_sets_by_normalized_npis(
    session,
    serving_tables: PTG2ServingTables,
    normalized_npis: tuple[int, ...],
    allowed_provider_set_keys: Iterable[int] | None,
    schema_name: str,
    max_members: int | None,
    max_projection_members: int | None,
) -> dict[int, tuple[int, ...]]:
    """Resolve one already-normalized NPI membership request."""

    allowed_provider_sets = _normalized_optional_integer_keys(allowed_provider_set_keys)
    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    read_bounds = _v4_initial_projection_read_bounds(
        schema_name,
        max_members,
        max_projection_members,
    )
    with v4_graph_request_scope():
        projection = await _load_v4_npi_projection(
            session,
            snapshot_key,
            normalized_npis,
            read_bounds,
        )
        if not projection.first_member_keys:
            return {npi: () for npi in normalized_npis}
        read_bounds = _v4_second_hop_read_bounds(
            projection,
            read_bounds,
            max_projection_members,
        )
        reverse_sets = await serving_override("_v4_scoped_reverse_sets", _v4_scoped_reverse_sets)(
            session,
            serving_tables,
            snapshot_key,
            normalized_npis,
            projection,
            allowed_provider_sets,
            read_bounds,
        )
        if reverse_sets is not None:
            return reverse_sets
        provider_sets_by_first_member = await _v4_sets_from_projection(
            session,
            snapshot_key=snapshot_key,
            projection=projection,
            allowed_provider_sets=allowed_provider_sets,
            read_bounds=read_bounds,
        )
    return _v4_sets_from_first_members(
        normalized_npis,
        projection.npi_key_by_value,
        projection.first_members_by_npi_key,
        provider_sets_by_first_member,
        allowed_provider_sets,
        max_members=max_members,
    )


async def _v4_sets_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    npis: Iterable[int],
    *,
    allowed_provider_set_keys: Iterable[int] | None = None,
    schema_name: str = PTG2_SCHEMA,
    max_members: int | None = None,
    max_projection_members: int | None = None,
) -> dict[int, tuple[int, ...]]:
    """Resolve hot NPI-to-set membership through the selected V4 representation."""

    normalized_npis = tuple(sorted({int(npi) for npi in npis}))
    if not normalized_npis:
        return {}
    return await _v4_sets_by_normalized_npis(
        session,
        serving_tables,
        normalized_npis,
        allowed_provider_set_keys,
        (
            serving_override("_payload_schema", _payload_schema)(serving_tables)
            if getattr(serving_tables, "physical_binding", None)
            else schema_name
        ),
        max_members,
        max_projection_members,
    )


async def _legacy_shared_graph_members_many(
    session,
    serving_tables: PTG2ServingTables,
    name: str,
    owner_ids: list[str],
    *,
    max_members: int | None,
    max_projection_members: int | None = None,
) -> dict[str, tuple[str, ...]]:
    """Resolve legacy shared-graph member IDs with a projection bound."""

    max_projection_members = _normalized_projection_member_limit(max_projection_members)
    direction_by_name = {
        "provider_npi_group": PTG2_V3_GRAPH_NPI_TO_GROUP,
        "provider_group_npi": PTG2_V3_GRAPH_GROUP_TO_NPI,
        "provider_inverted": PTG2_V3_GRAPH_GROUP_TO_PROVIDER_SET,
        "provider_forward": PTG2_V3_GRAPH_PROVIDER_SET_TO_GROUP,
    }
    direction = direction_by_name.get(name)
    if direction is None:
        raise PTG2ManifestArtifactError(f"unsupported PTG2 shared graph artifact: {name}")
    owner_key_by_id = await serving_override("_legacy_graph_owner_keys", _legacy_graph_owner_keys)(
        session,
        serving_tables,
        direction,
        owner_ids,
    )
    members_by_owner_key = await serving_override(
        "lookup_shared_graph_members_from_db",
        lookup_shared_graph_members_from_db,
    )(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        direction,
        owner_key_by_id.values(),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
        max_members=max_members,
        max_total_members=max_projection_members,
    )
    _require_legacy_projection_bound(
        members_by_owner_key,
        max_projection_members,
    )
    member_keys = {member_key for members in members_by_owner_key.values() for member_key in members}
    member_id_by_key = await serving_override("_legacy_graph_member_ids", _legacy_graph_member_ids)(
        session,
        serving_tables,
        direction,
        member_keys,
    )
    if set(member_id_by_key) != member_keys:
        raise PTG2ManifestArtifactError("PTG2 shared graph references a missing support dictionary key")
    return {
        owner_id: tuple(
            member_id_by_key[member_key]
            for member_key in members_by_owner_key.get(owner_key_by_id.get(owner_id, -1), ())
        )
        for owner_id in owner_ids
    }


async def _shared_rate_provider_set_keys(
    session,
    serving_tables: PTG2ServingTables,
    *,
    plan_id: str,
    plan_market_type: str = "",
    reported_code: str,
    code_system: str | None,
    provider_set_keys: Iterable[int] | None = None,
    scan_budget: ForwardReadBudget | None = None,
) -> tuple[int, ...]:
    """Resolve a plan/code rate to dense provider-set keys only."""

    code_rows = await serving_override("_shared_rate_code_scope_rows", _shared_rate_code_scope_rows)(
        session,
        serving_tables,
        plan_id=plan_id,
        plan_market_type=plan_market_type,
        reported_code=reported_code,
        code_system=code_system,
    )
    return await serving_override("_scoped_rate_provider_set_keys", _scoped_rate_provider_set_keys)(
        session,
        serving_tables,
        code_rows,
        provider_set_keys=provider_set_keys,
        scan_budget=scan_budget,
    )


async def _scoped_rate_provider_set_keys(
    session,
    serving_tables: PTG2ServingTables,
    code_rows: Sequence[Mapping[str, Any]],
    *,
    provider_set_keys: Iterable[int] | None,
    scan_budget: ForwardReadBudget | None,
) -> tuple[int, ...]:
    """Intersect preloaded exact code rows with an optional provider-set scope."""

    if not code_rows:
        return ()
    forward_rows = await serving_override(
        "_shared_forward_entries_for_code_rows",
        _shared_forward_entries_for_code_rows,
    )(
        session,
        serving_tables,
        code_rows,
        provider_set_keys=provider_set_keys,
        scan_budget=scan_budget,
    )
    return tuple(sorted({int(forward_entry.provider_set_key) for forward_entry in forward_rows}))


async def _apply_v4_npi_prefix_overrides(
    session,
    snapshot_key: int,
    group_sources: _V4NpiGroupSources,
    target_count_by_set: Mapping[str, int],
    state: _V4NpiPrefixState,
    prefix_target: int,
) -> None:
    """Authenticate sparse exact prefixes and mark their owners complete."""

    if not group_sources.prefix_override_by_id:
        return
    expected_count_by_key, metadata_by_key = _v4_override_metadata_by_key(
        group_sources,
        prefix_target,
    )
    prefixes_by_key = await serving_override(
        "lookup_v4_ordered_npi_prefix_overrides",
        lookup_v4_ordered_npi_prefix_overrides,
    )(
        session,
        snapshot_key=int(snapshot_key),
        provider_set_keys=expected_count_by_key,
        schema_name=group_sources.schema_name,
        max_members=sum(expected_count_by_key.values()),
    )
    if set(prefixes_by_key) != set(expected_count_by_key):
        raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix relation is incomplete")
    for provider_set_id, metadata in group_sources.prefix_override_by_id.items():
        prefix_members = prefixes_by_key[metadata.provider_set_key]
        if (
            len(prefix_members) != expected_count_by_key[metadata.provider_set_key]
            or _v4_npi_prefix_digest(prefix_members) != metadata_by_key[metadata.provider_set_key].prefix_member_digest
        ):
            raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix failed authentication")
        selected_members = prefix_members[: target_count_by_set[provider_set_id]]
        state.selected_npi_keys_by_set[provider_set_id].extend(selected_members)
        state.seen_npi_keys_by_set[provider_set_id].update(selected_members)
        state.completed_provider_set_ids.add(provider_set_id)
    record_v4_npi_prefix_override_sets(len(group_sources.prefix_override_by_id))


_load_v4_pattern_set_group_sources = _load_v4_group_sources


async def _load_v4_npi_group_sources(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_ids: tuple[str, ...],
) -> _V4NpiGroupSources:
    """Load the compact relation owners needed by bounded provider serving."""

    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    payload_schema = serving_override("_payload_schema", _payload_schema)(serving_tables)
    metadata_by_id = await serving_override("_provider_set_metadata_for_ids", _provider_set_metadata_for_ids)(
        session,
        serving_tables,
        provider_set_ids,
    )
    source_metadata = _v4_npi_source_metadata(
        metadata_by_id,
        provider_set_ids,
    )
    root = await serving_override("load_v4_graph_root", load_v4_graph_root)(
        session,
        snapshot_key,
        schema_name=payload_schema,
    )
    pattern_keys_by_set: Mapping[int, tuple[int, ...]] | None = None
    component_keys_by_set: Mapping[int, tuple[int, ...]] = {}
    if root.representation == "pattern_v1" and source_metadata.ordinary_provider_set_keys:
        hot_limits = serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables)
        group_sources = await serving_override(
            "_load_v4_pattern_set_group_sources",
            _load_v4_pattern_set_group_sources,
        )(
            session,
            snapshot_key=snapshot_key,
            provider_set_keys=source_metadata.ordinary_provider_set_keys,
            maximum_pattern_degree=hot_limits.maximum_patterns_per_set,
            maximum_component_degree=(hot_limits.maximum_components_per_fallback_set),
            schema_name=payload_schema,
        )
        pattern_keys_by_set = group_sources.pattern_keys_by_set
        component_keys_by_set = group_sources.component_keys_by_set
    return _V4NpiGroupSources(
        provider_set_key_by_id=source_metadata.provider_set_key_by_id,
        provider_count_by_id=source_metadata.provider_count_by_id,
        prefix_override_by_id=source_metadata.prefix_override_by_id,
        pattern_keys_by_set=pattern_keys_by_set,
        component_keys_by_set=component_keys_by_set,
        schema_name=payload_schema,
    )


async def _read_v4_group_prefixes(
    session,
    snapshot_key: int,
    group_sources: _V4NpiGroupSources,
    active_provider_set_ids: tuple[str, ...],
    prefix_size: int,
) -> _V4GroupPrefixRound:
    """Read and merge one bounded group window for every active set."""

    source_scopes = _v4_group_source_scopes(
        group_sources,
        active_provider_set_ids,
    )
    lookup_prefixes_fn = serving_override(
        "lookup_v4_relation_member_prefixes",
        lookup_v4_relation_member_prefixes,
    )
    group_keys_by_relation: dict[str, Mapping[int, tuple[int, ...]]] = {}
    for source_relation, source_owner_keys in source_scopes:
        group_keys_by_source = await lookup_prefixes_fn(
            session,
            snapshot_key=snapshot_key,
            relation=source_relation,
            owner_keys=source_owner_keys,
            schema_name=group_sources.schema_name,
            limit_per_owner=prefix_size,
        )
        if set(group_keys_by_source) != set(source_owner_keys):
            raise PTG2ManifestArtifactError("PTG2 V4 provider-group relation is incomplete")
        group_keys_by_relation[source_relation] = group_keys_by_source
    group_keys_by_set: dict[str, tuple[int, ...]] = {}
    is_complete_by_set: dict[str, bool] = {}
    for provider_set_id in active_provider_set_ids:
        group_keys, source_prefixes = _v4_group_prefix_for_set(
            group_sources,
            provider_set_id,
            group_keys_by_relation,
            prefix_size,
        )
        group_keys_by_set[provider_set_id] = group_keys
        is_complete_by_set[provider_set_id] = _is_v4_group_prefix_complete(
            group_keys,
            source_prefixes,
            prefix_size,
        )
    return _V4GroupPrefixRound(group_keys_by_set, is_complete_by_set)


async def _collect_v4_npi_batches(
    session,
    snapshot_key: int,
    provider_set_ids_by_group: Mapping[int, list[str]],
    state: _V4NpiPrefixState,
    target_count_by_set: Mapping[str, int],
    maximum_batch_size: int,
    *,
    schema_name: str = PTG2_SCHEMA,
) -> None:
    """Read small group batches until each owner has its exact NPI prefix."""

    ordered_group_keys = tuple(sorted(provider_set_ids_by_group))
    batch_size = _v4_npi_batch_size(
        provider_set_ids_by_group,
        state,
        state.batch_target_count_by_set or target_count_by_set,
        maximum_batch_size,
    )
    lookup_prefixes_fn = serving_override(
        "lookup_v4_relation_member_prefixes",
        lookup_v4_relation_member_prefixes,
    )
    for batch_start in range(0, len(ordered_group_keys), batch_size):
        group_batch_keys = _active_v4_group_batch(
            ordered_group_keys,
            batch_start,
            batch_size,
            provider_set_ids_by_group,
            state,
        )
        if not group_batch_keys:
            continue
        group_member_limit = _v4_group_batch_member_limit(
            group_batch_keys,
            provider_set_ids_by_group,
            state,
            target_count_by_set,
        )
        # Every group owner is sorted and unique. While a set still has fewer
        # than L selected NPIs, that group's first L members either supply
        # enough non-duplicates to reach L or prove the group is exhausted;
        # no later member can be needed for this bounded prefix.
        npi_keys_by_group = await lookup_prefixes_fn(
            session,
            snapshot_key=snapshot_key,
            relation="group_npis_exact",
            owner_keys=group_batch_keys,
            schema_name=schema_name,
            limit_per_owner=group_member_limit,
        )
        if set(npi_keys_by_group) != set(group_batch_keys):
            raise PTG2ManifestArtifactError("PTG2 V4 group-NPI relation is incomplete")
        for group_key in group_batch_keys:
            _append_v4_group_npis(
                state,
                npi_keys_by_group[group_key],
                provider_set_ids_by_group[group_key],
                target_count_by_set,
            )


async def _walk_v4_npi_prefixes(
    session,
    snapshot_key: int,
    group_sources: _V4NpiGroupSources,
    provider_set_ids: tuple[str, ...],
    target_count_by_set: Mapping[str, int],
    state: _V4NpiPrefixState,
    group_work_limit: int,
    maximum_batch_size: int,
) -> None:
    """Walk each ordinary set once within its sealed group-work limit."""

    state.completed_provider_set_ids.update(
        provider_set_id for provider_set_id, target_count in target_count_by_set.items() if target_count == 0
    )
    active_provider_set_ids = state.active_provider_set_ids(provider_set_ids)
    if not active_provider_set_ids:
        return
    normalized_group_limit = int(group_work_limit)
    if normalized_group_limit <= 0:
        raise PTG2ManifestArtifactError("PTG2 V4 hot group-work limit must be positive")
    raw_prefix_round = await _read_v4_group_prefixes(
        session, snapshot_key, group_sources, active_provider_set_ids, normalized_group_limit + 1
    )
    prefix_round = _bounded_v4_prefix_round(raw_prefix_round, normalized_group_limit)
    provider_set_ids_by_group = _index_new_v4_groups(prefix_round, state)
    await _collect_v4_npi_batches(
        session,
        snapshot_key,
        provider_set_ids_by_group,
        state,
        target_count_by_set,
        maximum_batch_size,
        schema_name=group_sources.schema_name,
    )
    _mark_v4_prefix_completion(prefix_round, state, target_count_by_set)
    if state.active_provider_set_ids(provider_set_ids):
        raise PTG2ManifestArtifactError("PTG2 V4 hot provider traversal exceeds its sealed group-work limit")


async def _v4_npi_prefixes_by_set(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_ids: tuple[str, ...],
    *,
    limit_per_set: int,
) -> dict[str, tuple[str, ...]]:
    """Read exact group-first NPI prefixes without expanding complete V4 sets."""

    requested_limit = max(int(limit_per_set), 1)
    hot_limits = serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables)
    if requested_limit > hot_limits.target:
        raise PTG2ManifestArtifactError("PTG2 V4 hot prefix request exceeds its sealed target")
    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    state = _V4NpiPrefixState.for_provider_sets(provider_set_ids)
    with v4_graph_request_scope():
        record_v4_hot_prefix_request()
        with (
            serving_override("_v4_source_scope", _v4_source_scope)(
                hot_limits,
                len(provider_set_ids),
            ),
            _v4_npi_scope(hot_limits, len(provider_set_ids)),
        ):
            group_sources = await _load_v4_npi_group_sources(session, serving_tables, provider_set_ids)
            target_count_by_set = _v4_npi_targets_by_set(group_sources, requested_limit)
            state.batch_target_count_by_set = _v4_npi_targets_by_set(group_sources, hot_limits.target)
            await _apply_v4_npi_prefix_overrides(
                session, snapshot_key, group_sources, target_count_by_set, state, hot_limits.target
            )
            await _walk_v4_npi_prefixes(
                session,
                snapshot_key,
                group_sources,
                provider_set_ids,
                target_count_by_set,
                state,
                hot_limits.maximum_group_keys_per_set,
                hot_limits.group_npi_batch_size,
            )
            return await _resolve_v4_npi_member_ids(
                session,
                snapshot_key,
                provider_set_ids,
                state,
                schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
            )

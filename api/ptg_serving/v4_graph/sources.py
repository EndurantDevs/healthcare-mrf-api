# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 pattern/component source group loaders and merge helpers."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping

from api.ptg2_shared_blocks import PTG2SharedBlockError
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import (
    lookup_v4_relation_intersections,
    lookup_v4_relation_member_prefixes,
    lookup_v4_relation_members,
    v4_graph_hot_npi_scope,
    v4_graph_hot_source_scope,
    v4_npi_keys_for_values,
    v4_npi_values_for_keys,
)
from api.ptg_serving.address.models import PTG2_SCHEMA
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _ProviderSetGraphMetadata,
)
from api.ptg_serving.v4_graph.primitives import (
    _merge_sorted_group_keys,
    _projected_members_by_owner,
    _ptg2_npi_from_member_id,
    _ptg2_npi_member_id,
    _shared_provider_group_ids_for_keys,
    _shared_provider_group_keys_for_ids,
    _v4_group_npi_lookup,
    _v4_single_npi_reverse_sets,
    _V4GraphReadBounds,
    _V4HotPrefixLimits,
    _V4NpiGroupSources,
    _V4NpiPrefixState,
    _V4NpiProjection,
    _V4NpiSourceMetadata,
    _V4SetGroupSources,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


def _v4_group_source_owner_keys(
    group_sources: _V4SetGroupSources,
) -> tuple[tuple[int, ...], tuple[int, ...]]:
    pattern_keys = tuple(
        sorted({int(pattern_key) for members in group_sources.pattern_keys_by_set.values() for pattern_key in members})
    )
    component_keys = tuple(
        sorted(
            {
                int(component_key)
                for members in group_sources.component_keys_by_set.values()
                for component_key in members
            }
        )
    )
    return pattern_keys, component_keys


async def _v4_members_via_projection(
    session,
    *,
    snapshot_key: int,
    owner_keys: tuple[int, ...],
    projection_relation: str,
    projected_member_relation: str,
    member_budget: int | None,
    schema_name: str = PTG2_SCHEMA,
) -> dict[int, tuple[int, ...]]:
    """Load and flatten one factored V4 relation."""

    lookup_members_fn = serving_override("lookup_v4_relation_members", lookup_v4_relation_members)
    projection_budget = member_budget if projection_relation == "set_patterns" else None
    projections_by_owner = await lookup_members_fn(
        session,
        snapshot_key=snapshot_key,
        relation=projection_relation,
        owner_keys=owner_keys,
        schema_name=schema_name,
        max_members=projection_budget,
    )
    projection_keys = tuple(
        sorted(
            {
                int(projection_key)
                for projection_members in projections_by_owner.values()
                for projection_key in projection_members
            }
        )
    )
    members_by_projection = await lookup_members_fn(
        session,
        snapshot_key=snapshot_key,
        relation=projected_member_relation,
        owner_keys=projection_keys,
        schema_name=schema_name,
        max_members=member_budget,
    )
    return _projected_members_by_owner(
        owner_keys,
        projections_by_owner,
        members_by_projection,
        member_budget,
    )


def _v4_sets_by_npi_reverse(
    *,
    normalized_npis: tuple[int, ...],
    npi_key_by_value: Mapping[int, int],
    first_members_by_npi_key: Mapping[int, tuple[int, ...]],
    first_members_by_allowed_set: Mapping[int, tuple[int, ...]],
    allowed_provider_sets: tuple[int, ...],
    max_members: int | None = None,
) -> dict[int, tuple[int, ...]]:
    """Invert only the code-scoped set edges, never the whole snapshot graph."""

    if len(normalized_npis) == 1:
        return _v4_single_npi_reverse_sets(
            normalized_npis[0],
            npi_key_by_value,
            first_members_by_npi_key,
            first_members_by_allowed_set,
            allowed_provider_sets,
            max_members,
        )
    npis_by_first_member: dict[int, list[int]] = defaultdict(list)
    for npi in normalized_npis:
        npi_key = npi_key_by_value.get(npi)
        if npi_key is None:
            continue
        for first_member in first_members_by_npi_key.get(npi_key, ()):
            npis_by_first_member[int(first_member)].append(npi)
    matches_by_npi: dict[int, list[int]] = {npi: [] for npi in normalized_npis}
    retained_member_count = 0
    for provider_set_key in allowed_provider_sets:
        matched_npis: set[int] = set()
        for first_member in first_members_by_allowed_set.get(provider_set_key, ()):
            matched_npis.update(npis_by_first_member.get(int(first_member), ()))
        for npi in matched_npis:
            matches_by_npi[npi].append(provider_set_key)
            retained_member_count += 1
            if max_members is not None and retained_member_count > int(max_members):
                raise PTG2SharedBlockError("PTG V4 graph selection exceeds max_members")
    return {npi: tuple(provider_set_keys) for npi, provider_set_keys in matches_by_npi.items()}


async def _v4_pattern_members_for_sets(
    session,
    *,
    snapshot_key: int,
    reverse_relation: str,
    allowed_provider_sets: tuple[int, ...],
    maximum_pattern_degree: int,
    read_bounds: _V4GraphReadBounds,
) -> Mapping[int, tuple[int, ...]] | None:
    """Read a bounded set-to-pattern projection or select the forward path."""

    bounded_patterns = await serving_override(
        "lookup_v4_relation_member_prefixes",
        lookup_v4_relation_member_prefixes,
    )(
        session,
        snapshot_key=snapshot_key,
        relation=reverse_relation,
        owner_keys=allowed_provider_sets,
        schema_name=read_bounds.schema_name,
        limit_per_owner=maximum_pattern_degree + 1,
        max_members=read_bounds.max_members,
    )
    if set(bounded_patterns) != set(allowed_provider_sets):
        raise PTG2ManifestArtifactError("PTG2 V4 set-pattern relation is incomplete")
    if any(len(pattern_keys) > maximum_pattern_degree for pattern_keys in bounded_patterns.values()):
        return None
    return bounded_patterns


async def _v4_sets_from_projection(
    session,
    *,
    snapshot_key: int,
    projection: _V4NpiProjection,
    allowed_provider_sets: tuple[int, ...] | None,
    read_bounds: _V4GraphReadBounds,
) -> Mapping[int, tuple[int, ...]]:
    """Read the second NPI projection with an optional exact set scope."""

    if allowed_provider_sets is None:
        return await serving_override("lookup_v4_relation_members", lookup_v4_relation_members)(
            session,
            snapshot_key=snapshot_key,
            relation=projection.second_relation,
            owner_keys=projection.first_member_keys,
            schema_name=read_bounds.schema_name,
            max_members=read_bounds.max_members,
        )
    return await serving_override("lookup_v4_relation_intersections", lookup_v4_relation_intersections)(
        session,
        snapshot_key=snapshot_key,
        relation=projection.second_relation,
        owner_keys=projection.first_member_keys,
        allowed_member_keys=allowed_provider_sets,
        schema_name=read_bounds.schema_name,
        max_members=read_bounds.max_members,
    )


def _v4_second_hop_read_bounds(
    projection: _V4NpiProjection,
    read_bounds: _V4GraphReadBounds,
    max_projection_members: int | None,
) -> _V4GraphReadBounds:
    """Charge first-hop members against an explicit projection budget."""

    if max_projection_members is None:
        return read_bounds
    first_member_count = sum(len(first_members) for first_members in projection.first_members_by_npi_key.values())
    remaining_members = int(max_projection_members) - first_member_count
    if remaining_members < 0:
        raise PTG2SharedBlockError("PTG V4 graph selection exceeds max_members")
    return _V4GraphReadBounds(read_bounds.schema_name, remaining_members)


def _v4_initial_projection_read_bounds(
    schema_name: str,
    max_members: int | None,
    max_projection_members: int | None,
) -> _V4GraphReadBounds:
    """Select the first-hop cap without changing legacy reader semantics."""

    projection_member_limit = max_members if max_projection_members is None else int(max_projection_members)
    return _V4GraphReadBounds(schema_name, projection_member_limit)


async def _v4_npi_groups(
    session,
    serving_tables: PTG2ServingTables,
    snapshot_key: int,
    owner_ids: list[str],
    max_members: int | None,
) -> dict[str, tuple[str, ...]]:
    """Translate NPI owner IDs to exact provider-group IDs."""

    npi_by_owner_id = {
        owner_id: npi for owner_id in owner_ids if (npi := _ptg2_npi_from_member_id(owner_id)) is not None
    }
    if len(npi_by_owner_id) != len(owner_ids):
        raise PTG2ManifestArtifactError("PTG2 V4 NPI graph owner is malformed")
    payload_schema = serving_override("_payload_schema", _payload_schema)(serving_tables)
    npi_key_by_value = await serving_override("v4_npi_keys_for_values", v4_npi_keys_for_values)(
        session,
        snapshot_key=snapshot_key,
        npis=npi_by_owner_id.values(),
        schema_name=payload_schema,
    )
    group_keys_by_npi_key = await serving_override("lookup_v4_relation_members", lookup_v4_relation_members)(
        session,
        snapshot_key=snapshot_key,
        relation="npi_groups_exact",
        owner_keys=npi_key_by_value.values(),
        schema_name=payload_schema,
        max_members=max_members,
    )
    group_keys = {int(group_key) for members in group_keys_by_npi_key.values() for group_key in members}
    group_id_by_key = await serving_override(
        "_shared_provider_group_ids_for_keys",
        _shared_provider_group_ids_for_keys,
    )(session, serving_tables, group_keys)
    if set(group_id_by_key) != group_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing provider-group key")
    return {
        owner_id: tuple(
            group_id_by_key[group_key]
            for group_key in group_keys_by_npi_key.get(npi_key_by_value.get(npi_by_owner_id[owner_id], -1), ())
        )
        for owner_id in owner_ids
    }


async def _v4_group_npis(
    session,
    serving_tables: PTG2ServingTables,
    snapshot_key: int,
    owner_ids: list[str],
    max_members: int | None,
    max_projection_members: int | None = None,
) -> dict[str, tuple[str, ...]]:
    """Translate provider-group owner IDs to exact NPI member IDs."""

    payload_schema = serving_override("_payload_schema", _payload_schema)(serving_tables)
    owner_key_by_id = await serving_override(
        "_shared_provider_group_keys_for_ids",
        _shared_provider_group_keys_for_ids,
    )(session, serving_tables, owner_ids)
    lookup, lookup_options_by_name = _v4_group_npi_lookup(
        len(owner_key_by_id),
        max_members,
        max_projection_members,
    )
    npi_keys_by_group = await lookup(
        session,
        snapshot_key=snapshot_key,
        relation="group_npis_exact",
        owner_keys=owner_key_by_id.values(),
        schema_name=payload_schema,
        **lookup_options_by_name,
    )
    npi_keys = {int(npi_key) for members in npi_keys_by_group.values() for npi_key in members}
    npi_by_key = await serving_override("v4_npi_values_for_keys", v4_npi_values_for_keys)(
        session,
        snapshot_key=snapshot_key,
        npi_keys=npi_keys,
        schema_name=payload_schema,
    )
    if set(npi_by_key) != npi_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing NPI dictionary key")
    npi_member_id_fn = serving_override("_ptg2_npi_member_id", _ptg2_npi_member_id)
    return {
        owner_id: tuple(
            npi_member_id_fn(npi_by_key[npi_key])
            for npi_key in npi_keys_by_group.get(owner_key_by_id.get(owner_id, -1), ())
        )
        for owner_id in owner_ids
    }


def _v4_hot_prefix_limits(
    serving_tables: PTG2ServingTables,
) -> _V4HotPrefixLimits:
    """Read hard online limits from the already-sealed serving manifest."""

    sealed_limits_by_field = serving_tables.provider_graph_v4_hot_prefix
    if not isinstance(sealed_limits_by_field, dict):
        raise PTG2ManifestArtifactError("PTG2 V4 serving tables are missing sealed hot-prefix limits")
    field_names = (
        "npi_prefix_target",
        "max_set_patterns_per_set",
        "max_set_components_per_fallback_set",
        "max_online_group_keys_per_set",
        "max_online_source_owners_per_set",
        "max_online_source_members_per_set",
        "max_online_source_pages_per_set",
        "max_online_source_bytes_per_set",
        "online_group_npi_batch_size",
        "max_online_group_npi_members_per_set",
        "max_online_group_npi_locator_pages_per_set",
        "max_online_group_npi_member_pages_per_set",
        "max_online_group_npi_bytes_per_set",
        "max_online_group_npi_batches_per_set",
        "provider_expansion_rate_page_rows",
        "max_online_provider_expansion_rate_rows",
        "max_online_provider_expansion_provider_sets",
        "max_online_provider_expansion_graph_batches",
    )
    try:
        parsed_limits = tuple(int(sealed_limits_by_field[field_name]) for field_name in field_names)
    except (KeyError, TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("PTG2 V4 sealed hot-prefix limits are malformed") from exc
    if any(parsed_limit <= 0 for parsed_limit in parsed_limits):
        raise PTG2ManifestArtifactError("PTG2 V4 sealed hot-prefix limits must be positive")
    return _V4HotPrefixLimits(*parsed_limits)


def _v4_override_metadata_by_key(
    group_sources: _V4NpiGroupSources,
    prefix_target: int,
) -> tuple[dict[int, int], dict[int, _ProviderSetGraphMetadata]]:
    expected_count_by_key: dict[int, int] = {}
    metadata_by_key: dict[int, _ProviderSetGraphMetadata] = {}
    for metadata in group_sources.prefix_override_by_id.values():
        expected_count = min(
            int(metadata.provider_count),
            int(prefix_target),
        )
        if metadata.prefix_member_count != expected_count or metadata.prefix_member_digest is None:
            raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix count is inconsistent")
        expected_count_by_key[metadata.provider_set_key] = expected_count
        metadata_by_key[metadata.provider_set_key] = metadata
    return expected_count_by_key, metadata_by_key


def _v4_npi_source_metadata(
    metadata_by_id: Mapping[str, _ProviderSetGraphMetadata],
    provider_set_ids: tuple[str, ...],
) -> _V4NpiSourceMetadata:
    """Separate ordinary provider sets from exact prefix overrides."""

    provider_set_key_by_id = {
        provider_set_id: metadata.provider_set_key for provider_set_id, metadata in metadata_by_id.items()
    }
    provider_count_by_id = {
        provider_set_id: metadata.provider_count for provider_set_id, metadata in metadata_by_id.items()
    }
    if set(provider_set_key_by_id) != set(provider_set_ids):
        raise PTG2ManifestArtifactError("PTG2 V4 provider-set dictionary is incomplete")
    prefix_override_by_id = {
        provider_set_id: metadata
        for provider_set_id, metadata in metadata_by_id.items()
        if metadata.prefix_member_count is not None
    }
    ordinary_provider_set_keys = tuple(
        metadata.provider_set_key
        for provider_set_id, metadata in metadata_by_id.items()
        if provider_set_id not in prefix_override_by_id
    )
    return _V4NpiSourceMetadata(
        provider_set_key_by_id,
        provider_count_by_id,
        prefix_override_by_id,
        ordinary_provider_set_keys,
    )


def _v4_npi_targets_by_set(
    sources: _V4NpiGroupSources,
    requested_limit: int,
) -> dict[str, int]:
    """Bound each graph walk by its audited exact provider-set cardinality."""

    if set(sources.provider_count_by_id) != set(sources.provider_set_key_by_id):
        raise PTG2ManifestArtifactError("PTG2 V4 provider counts are incomplete")
    normalized_counts_by_id: dict[str, int] = {}
    for provider_set_id, provider_count in sources.provider_count_by_id.items():
        normalized_count = int(provider_count)
        if normalized_count < 0:
            raise PTG2ManifestArtifactError("PTG2 V4 provider count is negative")
        normalized_counts_by_id[provider_set_id] = normalized_count
    return {
        provider_set_id: min(
            int(requested_limit),
            normalized_counts_by_id[provider_set_id],
        )
        for provider_set_id in sources.provider_set_key_by_id
    }


def _v4_group_source_scopes(
    group_sources: _V4NpiGroupSources,
    active_provider_set_ids: tuple[str, ...],
) -> tuple[tuple[str, tuple[int, ...]], ...]:
    """Choose direct, pattern, and component owners for one prefix round."""

    if group_sources.pattern_keys_by_set is None:
        return (
            (
                "set_groups_direct",
                tuple(
                    group_sources.provider_set_key_by_id[provider_set_id] for provider_set_id in active_provider_set_ids
                ),
            ),
        )
    scopes: list[tuple[str, tuple[int, ...]]] = []
    pattern_keys = tuple(
        sorted(
            {
                int(pattern_key)
                for provider_set_id in active_provider_set_ids
                for pattern_key in group_sources.pattern_keys_by_set.get(
                    group_sources.provider_set_key_by_id[provider_set_id],
                    (),
                )
            }
        )
    )
    if pattern_keys:
        scopes.append(("pattern_groups", pattern_keys))
    component_keys = tuple(
        sorted(
            {
                int(component_key)
                for provider_set_id in active_provider_set_ids
                for component_key in group_sources.component_keys_by_set.get(
                    group_sources.provider_set_key_by_id[provider_set_id],
                    (),
                )
            }
        )
    )
    if component_keys:
        scopes.append(("component_groups", component_keys))
    return tuple(scopes)


def _v4_group_prefix_for_set(
    group_sources: _V4NpiGroupSources,
    provider_set_id: str,
    group_keys_by_relation: Mapping[str, Mapping[int, tuple[int, ...]]],
    prefix_size: int,
) -> tuple[tuple[int, ...], tuple[tuple[int, ...], ...]]:
    provider_set_key = group_sources.provider_set_key_by_id[provider_set_id]
    if group_sources.pattern_keys_by_set is None:
        groups_by_source = group_keys_by_relation.get("set_groups_direct", {})
        source_prefixes = (groups_by_source.get(provider_set_key, ()),)
        return source_prefixes[0], source_prefixes
    if provider_set_key in group_sources.component_keys_by_set:
        groups_by_source = group_keys_by_relation.get("component_groups", {})
        source_prefixes = tuple(
            groups_by_source.get(int(component_key), ())
            for component_key in group_sources.component_keys_by_set[provider_set_key]
        )
    else:
        groups_by_source = group_keys_by_relation.get("pattern_groups", {})
        source_prefixes = tuple(
            groups_by_source.get(int(pattern_key), ())
            for pattern_key in group_sources.pattern_keys_by_set.get(
                provider_set_key,
                (),
            )
        )
    return (
        _merge_sorted_group_keys(source_prefixes, prefix_size),
        source_prefixes,
    )


def _v4_npi_batch_size(
    provider_set_ids_by_group: Mapping[int, list[str]],
    state: _V4NpiPrefixState,
    target_count_by_set: Mapping[str, int],
    maximum_batch_size: int,
) -> int:
    active_targets = tuple(
        int(target_count_by_set[provider_set_id])
        for provider_set_ids in provider_set_ids_by_group.values()
        for provider_set_id in provider_set_ids
        if provider_set_id not in state.completed_provider_set_ids
    )
    return max(
        1,
        min(
            int(maximum_batch_size),
            max(active_targets, default=1),
        ),
    )


def _v4_source_scope(
    hot_limits: _V4HotPrefixLimits,
    provider_set_count: int,
):
    request_set_count = max(int(provider_set_count), 1)
    return v4_graph_hot_source_scope(
        maximum_owners=(hot_limits.maximum_source_owners_per_set * request_set_count),
        maximum_members=(hot_limits.maximum_source_members_per_set * request_set_count),
        maximum_pages=(hot_limits.maximum_source_pages_per_set * request_set_count),
        maximum_bytes=(hot_limits.maximum_source_bytes_per_set * request_set_count),
    )


def _v4_npi_scope(
    hot_limits: _V4HotPrefixLimits,
    provider_set_count: int,
):
    request_set_count = max(int(provider_set_count), 1)
    return v4_graph_hot_npi_scope(
        maximum_members=(hot_limits.maximum_group_npi_members_per_set * request_set_count),
        maximum_locator_pages=(hot_limits.maximum_group_npi_locator_pages_per_set * request_set_count),
        maximum_member_pages=(hot_limits.maximum_group_npi_member_pages_per_set * request_set_count),
        maximum_bytes=(hot_limits.maximum_group_npi_bytes_per_set * request_set_count),
        maximum_batches=(hot_limits.maximum_group_npi_batches_per_set * request_set_count),
    )

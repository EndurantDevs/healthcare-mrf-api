# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""High-level shared graph member, rate-scope, and provider NPI lookups."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import (
    Iterable,
    Mapping,
)

from api.ptg2_db_sidecars import lookup_shared_graph_members_from_db
from api.ptg2_shared_blocks import PTG2_V3_GRAPH_PROVIDER_SET_TO_GROUP
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import (
    record_v4_cold_exact_request,
    v4_graph_request_scope,
)
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import _ManifestRateScope
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.scope import (
    _deduplicate_ptg2_manifest_ids,
    _payload_schema,
    _provider_set_ids_for_keys,
    _provider_set_keys_for_ids,
    _require_strict_shared_v3,
    _required_shared_snapshot_key,
)
from api.ptg_serving.v4_graph.primitives import (
    _collect_limited_graph_batch,
    _normalized_projection_member_limit,
    _ptg2_build_rate_scope,
    _ptg2_npi_from_member_id,
    _shared_provider_group_ids_for_keys,
    _shared_provider_group_keys_for_ids,
    _translated_graph_members,
)
from api.ptg_serving.v4_graph.projection import (
    _cache_provider_npi_prefix,
    _cached_provider_npi_prefixes,
    _provider_group_ids_for_key_members,
    _provider_npi_prefix_cache_state,
)
from api.ptg_serving.v4_graph.sources import (
    _v4_group_npis,
    _v4_hot_prefix_limits,
    _v4_npi_groups,
)
from api.ptg_serving.v4_graph.traversal import (
    _legacy_shared_graph_members_many,
    _shared_rate_provider_set_keys,
    _v4_members_through_projection,
    _v4_npi_prefixes_by_set,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _shared_graph_members_by_id(
    session,
    serving_tables: PTG2ServingTables,
    name: str,
    owner_ids: list[str] | tuple[str, ...],
    *,
    max_members: int | None = None,
    max_projection_members: int | None = None,
) -> dict[str, tuple[str, ...]]:
    """Resolve dense shared-graph members for normalized 128-bit owner IDs."""

    max_projection_members = _normalized_projection_member_limit(max_projection_members)
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    owner_id_list = list(_deduplicate_ptg2_manifest_ids(tuple(owner_ids)))
    if not owner_id_list:
        return {}
    graph_read_options_by_name: dict[str, int | None] = {"max_members": max_members}
    if max_projection_members is not None:
        graph_read_options_by_name["max_projection_members"] = max_projection_members
    return await serving_override("_shared_graph_members_many", _shared_graph_members_many)(
        session,
        serving_tables,
        name,
        owner_id_list,
        **graph_read_options_by_name,
    )


async def _v4_projected_graph_identity_maps(
    session,
    serving_tables: PTG2ServingTables,
    name: str,
    owner_ids: list[str],
    max_members: int | None,
) -> tuple[Mapping[str, int], Mapping[int, tuple[int, ...]], Mapping[int, str]]:
    if name == "provider_inverted":
        owner_key_by_id = await serving_override(
            "_shared_provider_group_keys_for_ids",
            _shared_provider_group_keys_for_ids,
        )(session, serving_tables, owner_ids)
        members_by_owner_key = await serving_override(
            "_v4_members_through_projection",
            _v4_members_through_projection,
        )(
            session,
            serving_tables,
            owner_keys=owner_key_by_id.values(),
            direct_relation="group_sets_direct",
            projection_relation="group_patterns",
            projected_member_relation="pattern_sets",
            max_members=max_members,
        )
        member_id_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
            session,
            serving_tables,
            {int(member_key) for members in members_by_owner_key.values() for member_key in members},
        )
        return (owner_key_by_id, members_by_owner_key, member_id_by_key)
    if name != "provider_forward":
        raise PTG2ManifestArtifactError(f"unsupported PTG V4 shared graph artifact: {name}")
    owner_key_by_id = await serving_override("_provider_set_keys_for_ids", _provider_set_keys_for_ids)(
        session, serving_tables, owner_ids
    )
    members_by_owner_key = await serving_override(
        "_v4_members_through_projection",
        _v4_members_through_projection,
    )(
        session,
        serving_tables,
        owner_keys=owner_key_by_id.values(),
        direct_relation="set_groups_direct",
        projection_relation="set_patterns",
        projected_member_relation="pattern_groups",
        max_members=max_members,
    )
    member_id_by_key = await serving_override(
        "_shared_provider_group_ids_for_keys",
        _shared_provider_group_ids_for_keys,
    )(
        session,
        serving_tables,
        {int(member_key) for members in members_by_owner_key.values() for member_key in members},
    )
    return (owner_key_by_id, members_by_owner_key, member_id_by_key)


async def _v4_shared_graph_members_many(
    session,
    serving_tables: PTG2ServingTables,
    name: str,
    owner_ids: list[str],
    *,
    max_members: int | None,
    max_projection_members: int | None = None,
) -> dict[str, tuple[str, ...]]:
    """Translate legacy graph artifact names through packed V4 relations."""

    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    with v4_graph_request_scope():
        if name == "provider_npi_group":
            return await _v4_npi_groups(
                session,
                serving_tables,
                snapshot_key,
                owner_ids,
                max_members,
            )
        if name == "provider_group_npi":
            return await _v4_group_npis(
                session,
                serving_tables,
                snapshot_key,
                owner_ids,
                max_members,
                max_projection_members,
            )
        identity_maps = await _v4_projected_graph_identity_maps(
            session,
            serving_tables,
            name,
            owner_ids,
            max_members,
        )
        return _translated_graph_members(
            owner_ids,
            *identity_maps,
            max_members,
        )


async def _shared_graph_members_many(
    session,
    serving_tables: PTG2ServingTables,
    name: str,
    owner_ids: list[str],
    *,
    max_members: int | None,
    max_projection_members: int | None = None,
) -> dict[str, tuple[str, ...]]:
    """Resolve shared-graph member IDs for each requested owner ID."""

    max_projection_members = _normalized_projection_member_limit(max_projection_members)
    if not serving_tables.uses_v4_graph:
        return await _legacy_shared_graph_members_many(
            session,
            serving_tables,
            name,
            owner_ids,
            max_members=max_members,
            max_projection_members=max_projection_members,
        )
    graph_read_options_by_name: dict[str, int | None] = {"max_members": max_members}
    if max_projection_members is not None:
        graph_read_options_by_name["max_projection_members"] = max_projection_members
    return await serving_override("_v4_shared_graph_members_many", _v4_shared_graph_members_many)(
        session,
        serving_tables,
        name,
        owner_ids,
        **graph_read_options_by_name,
    )


async def _shared_graph_members_for_id(
    session,
    serving_tables: PTG2ServingTables,
    name: str,
    owner_id: str,
    *,
    max_members: int | None = None,
) -> tuple[str, ...]:
    owner_id = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)(owner_id)
    if not owner_id:
        return ()
    members_by_owner = await serving_override("_shared_graph_members_by_id", _shared_graph_members_by_id)(
        session,
        serving_tables,
        name,
        (owner_id,),
        max_members=max_members,
    )
    return members_by_owner.get(owner_id, ())


async def _manifest_sets_by_group(
    session,
    serving_tables: PTG2ServingTables,
    group_ids: list[str] | tuple[str, ...],
    *,
    max_members: int | None = None,
) -> dict[str, tuple[str, ...]]:
    normalized_group_ids = _deduplicate_ptg2_manifest_ids(tuple(group_ids))
    if not normalized_group_ids:
        return {}
    return await serving_override("_shared_graph_members_by_id", _shared_graph_members_by_id)(
        session,
        serving_tables,
        "provider_inverted",
        normalized_group_ids,
        max_members=max_members,
    )


async def _shared_rate_scope(
    session,
    serving_tables: PTG2ServingTables,
    *,
    plan_id: str,
    plan_market_type: str = "",
    reported_code: str,
    code_system: str | None,
    provider_set_keys: Iterable[int] | None = None,
) -> _ManifestRateScope:
    group_ids = await serving_override("_shared_rate_provider_groups", _shared_rate_provider_groups)(
        session,
        serving_tables,
        plan_id=plan_id,
        plan_market_type=plan_market_type,
        reported_code=reported_code,
        code_system=code_system,
        provider_set_keys=provider_set_keys,
    )
    return _ptg2_build_rate_scope(group_ids)


async def _shared_group_ids_for_set_keys(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_keys: Iterable[int],
) -> tuple[str, ...]:
    """Resolve dense provider-set keys to stable provider-group IDs."""

    normalized_provider_set_keys = tuple(sorted({int(provider_set_key) for provider_set_key in provider_set_keys}))
    if not normalized_provider_set_keys:
        return ()
    if serving_tables.uses_v4_graph:
        with v4_graph_request_scope():
            groups_by_provider_set = await serving_override(
                "_v4_members_through_projection",
                _v4_members_through_projection,
            )(
                session,
                serving_tables,
                owner_keys=normalized_provider_set_keys,
                direct_relation="set_groups_direct",
                projection_relation="set_patterns",
                projected_member_relation="pattern_groups",
            )
        return await _provider_group_ids_for_key_members(
            session,
            serving_tables,
            groups_by_provider_set,
            graph_label="PTG2 V4 graph",
        )
    groups_by_provider_set = await serving_override(
        "lookup_shared_graph_members_from_db",
        lookup_shared_graph_members_from_db,
    )(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        PTG2_V3_GRAPH_PROVIDER_SET_TO_GROUP,
        normalized_provider_set_keys,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    return await _provider_group_ids_for_key_members(
        session,
        serving_tables,
        groups_by_provider_set,
        graph_label="PTG2 shared graph",
    )


async def _shared_rate_provider_groups(
    session,
    serving_tables: PTG2ServingTables,
    *,
    plan_id: str,
    plan_market_type: str = "",
    reported_code: str,
    code_system: str | None,
    provider_set_keys: Iterable[int] | None = None,
) -> tuple[str, ...]:
    """Resolve the shared-graph groups that carry one plan/code rate."""

    provider_set_scope = await serving_override("_shared_rate_provider_set_keys", _shared_rate_provider_set_keys)(
        session,
        serving_tables,
        plan_id=plan_id,
        plan_market_type=plan_market_type,
        reported_code=reported_code,
        code_system=code_system,
        provider_set_keys=provider_set_keys,
    )
    return await serving_override("_shared_group_ids_for_set_keys", _shared_group_ids_for_set_keys)(
        session,
        serving_tables,
        provider_set_scope,
    )


async def _provider_npis_for_sets(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_global_ids: list[str] | tuple[str, ...],
    *,
    limit_per_set: int | None = None,
    use_prefix_cache: bool = True,
    use_hot_prefixes: bool = True,
) -> dict[str, tuple[int, ...]]:
    """Load bounded NPI prefixes for sealed provider sets."""

    if type(use_prefix_cache) is not bool or type(use_hot_prefixes) is not bool:
        raise ValueError("PTG2 provider membership read mode is invalid")
    provider_set_ids = _deduplicate_ptg2_manifest_ids(tuple(provider_set_global_ids))
    if limit_per_set is None or not use_prefix_cache:
        uncached_provider_set_ids = provider_set_ids
        requested_limit = None if limit_per_set is None else max(int(limit_per_set), 1)
        npis_by_set: dict[str, tuple[int, ...]] = {}
    else:
        requested_limit = max(int(limit_per_set), 1)
        npis_by_set, uncached_provider_set_ids = _cached_provider_npi_prefixes(
            serving_tables,
            provider_set_ids,
            requested_limit,
        )
        if not uncached_provider_set_ids:
            return {provider_set_id: npis_by_set.get(provider_set_id, ()) for provider_set_id in provider_set_ids}
    member_ids_by_set = await serving_override("_provider_npi_member_ids_by_set", _provider_npi_member_ids_by_set)(
        session,
        serving_tables,
        uncached_provider_set_ids,
        limit_per_set=requested_limit,
        use_hot_prefixes=use_hot_prefixes,
    )
    cache_state = (
        _provider_npi_prefix_cache_state(serving_tables)
        if requested_limit is not None and use_prefix_cache and uncached_provider_set_ids
        else None
    )
    for provider_set_id in uncached_provider_set_ids:
        npis = tuple(
            dict.fromkeys(
                npi
                for member_id in member_ids_by_set.get(provider_set_id, ())
                if (npi := _ptg2_npi_from_member_id(member_id)) is not None
            )
        )
        npis_by_set[provider_set_id] = npis[:requested_limit] if requested_limit is not None else npis
        if cache_state is not None and requested_limit is not None:
            _cache_provider_npi_prefix(
                serving_tables,
                provider_set_id,
                requested_limit,
                npis_by_set[provider_set_id],
                is_complete=(len(member_ids_by_set.get(provider_set_id, ())) < requested_limit),
                cache_state=cache_state,
            )
    return {provider_set_id: npis_by_set.get(provider_set_id, ()) for provider_set_id in provider_set_ids}


async def _provider_npi_member_ids_by_set(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_ids: tuple[str, ...],
    *,
    limit_per_set: int | None,
    use_hot_prefixes: bool = True,
) -> dict[str, tuple[str, ...]]:
    """Resolve provider-set NPI membership through the dense shared graph."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    if type(use_hot_prefixes) is not bool:
        raise ValueError("PTG2 provider membership read mode is invalid")
    if serving_tables.uses_v4_graph:
        with v4_graph_request_scope():
            hot_target = serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables).target
            if use_hot_prefixes and limit_per_set is not None and max(int(limit_per_set), 1) <= hot_target:
                return await serving_override("_v4_npi_prefixes_by_set", _v4_npi_prefixes_by_set)(
                    session,
                    serving_tables,
                    provider_set_ids,
                    limit_per_set=max(int(limit_per_set), 1),
                )
            serving_override("record_v4_cold_exact_request", record_v4_cold_exact_request)()
            return await serving_override("_cold_provider_npi_member_ids_by_set", _cold_provider_npi_member_ids_by_set)(
                session,
                serving_tables,
                provider_set_ids,
                limit_per_set=limit_per_set,
            )
    return await serving_override("_cold_provider_npi_member_ids_by_set", _cold_provider_npi_member_ids_by_set)(
        session,
        serving_tables,
        provider_set_ids,
        limit_per_set=limit_per_set,
    )


async def _cold_npi_members_by_set(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_ids: tuple[str, ...],
    *,
    limit_per_set: int | None,
) -> dict[str, tuple[str, ...]]:
    """Use retained exact V3 graph indexes without a hot-latency promise."""

    members_by_id_fn = serving_override("_shared_graph_members_by_id", _shared_graph_members_by_id)
    groups_by_set = await members_by_id_fn(
        session,
        serving_tables,
        "provider_forward",
        provider_set_ids,
    )
    if limit_per_set is not None:
        return await _limited_graph_member_ids_by_set(
            session,
            serving_tables,
            groups_by_set,
            max(int(limit_per_set), 1),
        )
    group_ids = tuple(
        dict.fromkeys(
            group_id for provider_set_id in provider_set_ids for group_id in groups_by_set.get(provider_set_id, ())
        )
    )
    member_ids_by_group = await members_by_id_fn(
        session,
        serving_tables,
        "provider_group_npi",
        group_ids,
    )
    return {
        provider_set_id: tuple(
            dict.fromkeys(
                member_id
                for group_id in groups_by_set.get(provider_set_id, ())
                for member_id in member_ids_by_group.get(group_id, ())
            )
        )
        for provider_set_id in provider_set_ids
    }


_cold_provider_npi_member_ids_by_set = _cold_npi_members_by_set


async def _limited_graph_member_ids_by_set(
    session,
    serving_tables: PTG2ServingTables,
    groups_by_set: dict[str, tuple[str, ...]],
    limit_per_set: int,
) -> dict[str, tuple[str, ...]]:
    """Read graph groups in bounded batches until every set has enough NPIs."""
    member_ids_by_set: dict[str, list[str]] = {provider_set_id: [] for provider_set_id in groups_by_set}
    seen_ids_by_set: dict[str, set[str]] = {provider_set_id: set() for provider_set_id in groups_by_set}
    provider_sets_by_group: dict[str, list[str]] = defaultdict(list)
    ordered_group_ids: list[str] = []
    for provider_set_id, group_ids in groups_by_set.items():
        for group_id in group_ids:
            if group_id not in provider_sets_by_group:
                ordered_group_ids.append(group_id)
            provider_sets_by_group[group_id].append(provider_set_id)
    members_by_id_fn = serving_override("_shared_graph_members_by_id", _shared_graph_members_by_id)
    for batch_start in range(0, len(ordered_group_ids), 256):
        group_batch_ids = tuple(ordered_group_ids[batch_start : batch_start + 256])
        member_ids_by_group = await members_by_id_fn(
            session,
            serving_tables,
            "provider_group_npi",
            group_batch_ids,
            max_members=limit_per_set,
        )
        _collect_limited_graph_batch(
            group_batch_ids,
            member_ids_by_group,
            provider_sets_by_group,
            member_ids_by_set,
            seen_ids_by_set,
            limit_per_set,
        )
        if all(len(member_ids) >= limit_per_set for member_ids in member_ids_by_set.values()):
            break
    return {provider_set_id: tuple(member_ids) for provider_set_id, member_ids in member_ids_by_set.items()}

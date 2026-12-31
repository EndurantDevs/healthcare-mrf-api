# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exact-NPI provider group and billing association resolution."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
)
from typing import Any

from api.ptg2_billing_associations import load_provider_group_billing_associations
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_shared_blocks import PTG2SharedBlockError
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import (
    load_v4_graph_root,
    lookup_v4_relation_intersections,
)
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import PTG2_SCHEMA
from api.ptg_serving.compat import serving_override
from api.ptg_serving.graph_location.scope import _ExplicitNpiGraphScope
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _provider_set_keys_for_ids,
    _required_shared_snapshot_key,
)
from api.ptg_serving.v4_graph.lookups import _shared_graph_members_for_id
from api.ptg_serving.v4_graph.primitives import (
    _ptg2_npi_member_id,
    _shared_provider_group_keys_for_ids,
)
from api.ptg_serving.v4_graph.sources import (
    _v4_hot_prefix_limits,
    _v4_source_scope,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_PTG2_EXACT_BILLING_MAX_PROVIDER_GROUPS = 2048


_PTG2_EXACT_BILLING_MAX_ASSOCIATION_EDGES = 8192


def _validated_exact_group_keys_by_set(
    groups_by_set: Mapping[int, tuple[int, ...]],
    *,
    provider_set_keys: tuple[int, ...],
    exact_group_keys: tuple[int, ...],
) -> dict[int, tuple[int, ...]]:
    """Keep a complete set scope containing only requested exact groups."""

    allowed_group_keys = frozenset(exact_group_keys)
    has_invalid_scope = set(groups_by_set) != set(provider_set_keys) or any(
        not set(group_keys).issubset(allowed_group_keys) for group_keys in groups_by_set.values()
    )
    if has_invalid_scope:
        raise PTG2ManifestArtifactError("PTG2 V4 exact billing-association projection is incomplete")
    association_edge_count = sum(len(group_keys) for group_keys in groups_by_set.values())
    max_association_edges = serving_override(
        "_PTG2_EXACT_BILLING_MAX_ASSOCIATION_EDGES", _PTG2_EXACT_BILLING_MAX_ASSOCIATION_EDGES
    )
    if association_edge_count > max_association_edges:
        raise PTG2ManifestArtifactError("PTG2 exact billing association scope exceeds its edge limit")
    return dict(groups_by_set)


async def _v4_exact_source_groups(
    session,
    *,
    snapshot_key: int,
    relation: str,
    owner_keys: tuple[int, ...],
    exact_group_keys: tuple[int, ...],
    maximum_projection_members: int,
    schema_name: str = PTG2_SCHEMA,
) -> dict[int, tuple[int, ...]]:
    """Read one exact group intersection within its remaining logical budget."""

    if not owner_keys:
        return {}
    return await serving_override("lookup_v4_relation_intersections", lookup_v4_relation_intersections)(
        session,
        snapshot_key=snapshot_key,
        relation=relation,
        owner_keys=owner_keys,
        allowed_member_keys=exact_group_keys,
        schema_name=schema_name,
        max_members=maximum_projection_members,
    )


async def _v4_pattern_exact_groups(
    session,
    *,
    snapshot_key: int,
    provider_set_keys: tuple[int, ...],
    exact_group_keys: tuple[int, ...],
    schema_name: str = PTG2_SCHEMA,
) -> dict[int, tuple[int, ...]]:
    """Transpose exact group incidence without expanding whole pattern groups."""
    from api.ptg2_billing_exact_reader import transpose_exact_pattern_groups

    return await transpose_exact_pattern_groups(
        session,
        snapshot_key=snapshot_key,
        provider_set_keys=provider_set_keys,
        exact_group_keys=exact_group_keys,
        schema_name=schema_name,
    )


async def _v4_exact_groups_by_set(
    session,
    serving_tables: PTG2ServingTables,
    *,
    provider_set_keys: Iterable[int],
    exact_group_keys: Iterable[int],
    allow_direct_transpose: bool = False,
) -> dict[int, tuple[int, ...]]:
    """Intersect retained V4 sets with only the exact NPI's groups."""

    normalized_set_keys = tuple(sorted({int(key) for key in provider_set_keys}))
    normalized_group_keys = tuple(sorted({int(key) for key in exact_group_keys}))
    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    schema_name = serving_override("_payload_schema", _payload_schema)(serving_tables)
    with serving_override("_v4_source_scope", _v4_source_scope)(
        serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables), len(normalized_set_keys)
    ):
        graph_root = await serving_override("load_v4_graph_root", load_v4_graph_root)(
            session, snapshot_key, schema_name=schema_name
        )
        if graph_root.representation == "direct_v1":
            from api.ptg2_billing_exact_reader import resolve_exact_direct_groups

            groups_by_set = await resolve_exact_direct_groups(
                session,
                snapshot_key=snapshot_key,
                provider_set_keys=normalized_set_keys,
                exact_group_keys=normalized_group_keys,
                allow_transpose=allow_direct_transpose,
                schema_name=schema_name,
            )
        else:
            groups_by_set = await _v4_pattern_exact_groups(
                session,
                snapshot_key=snapshot_key,
                provider_set_keys=normalized_set_keys,
                exact_group_keys=normalized_group_keys,
                schema_name=schema_name,
            )
    return _validated_exact_group_keys_by_set(
        groups_by_set, provider_set_keys=normalized_set_keys, exact_group_keys=normalized_group_keys
    )


async def _exact_provider_set_keys_by_id(
    session,
    serving_tables: PTG2ServingTables,
    serving_rows: Iterable[Mapping[str, Any]],
) -> dict[str, int]:
    """Resolve every retained rate option to one V4 provider-set key."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    provider_set_ids: list[str] = []
    for serving_row in serving_rows:
        provider_set_id = manifest_id_fn(serving_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 exact billing association references an unknown provider set")
        if provider_set_id not in provider_set_ids:
            provider_set_ids.append(provider_set_id)
    if not provider_set_ids:
        raise PTG2ManifestArtifactError("PTG2 exact billing association has no provider set")
    max_provider_groups = serving_override(
        "_PTG2_EXACT_BILLING_MAX_PROVIDER_GROUPS", _PTG2_EXACT_BILLING_MAX_PROVIDER_GROUPS
    )
    if len(provider_set_ids) > max_provider_groups:
        raise PTG2ManifestArtifactError("PTG2 exact billing association scope exceeds its provider-set limit")
    provider_set_keys_by_id = await serving_override("_provider_set_keys_for_ids", _provider_set_keys_for_ids)(
        session,
        serving_tables,
        tuple(provider_set_ids),
    )
    if set(provider_set_keys_by_id) != set(provider_set_ids):
        raise PTG2ManifestArtifactError("PTG2 exact billing association references an unknown provider set")
    return provider_set_keys_by_id


async def _exact_group_keys_by_id(
    session,
    serving_tables: PTG2ServingTables,
    npi: int,
) -> dict[str, int]:
    """Resolve the exact NPI's bounded provider-group witness dictionary."""

    max_provider_groups = serving_override(
        "_PTG2_EXACT_BILLING_MAX_PROVIDER_GROUPS", _PTG2_EXACT_BILLING_MAX_PROVIDER_GROUPS
    )
    exact_group_ids = await serving_override("_shared_graph_members_for_id", _shared_graph_members_for_id)(
        session,
        serving_tables,
        "provider_npi_group",
        serving_override("_ptg2_npi_member_id", _ptg2_npi_member_id)(npi),
        max_members=max_provider_groups,
    )
    if not exact_group_ids:
        raise PTG2ManifestArtifactError("PTG2 exact billing association has no provider-group witness")
    group_keys_by_id = await serving_override(
        "_shared_provider_group_keys_for_ids", _shared_provider_group_keys_for_ids
    )(
        session,
        serving_tables,
        exact_group_ids,
    )
    if set(group_keys_by_id) != set(exact_group_ids):
        raise PTG2ManifestArtifactError("PTG2 exact billing association references an unknown provider group")
    return group_keys_by_id


def _exact_group_ids_by_set(
    provider_set_keys_by_id: Mapping[str, int],
    group_keys_by_id: Mapping[str, int],
    group_keys_by_set: Mapping[int, tuple[int, ...]],
) -> dict[str, tuple[str, ...]]:
    """Translate exact V4 group intersections back to stable public IDs."""

    group_id_by_key = {
        provider_group_key: provider_group_id for provider_group_id, provider_group_key in group_keys_by_id.items()
    }
    if len(group_id_by_key) != len(group_keys_by_id):
        raise PTG2ManifestArtifactError("PTG2 exact billing association provider-group keys are inconsistent")
    group_ids_by_set = {
        provider_set_id: tuple(group_id_by_key[group_key] for group_key in group_keys_by_set.get(provider_set_key, ()))
        for provider_set_id, provider_set_key in provider_set_keys_by_id.items()
    }
    if any(not group_ids for group_ids in group_ids_by_set.values()):
        raise PTG2ManifestArtifactError("PTG2 exact billing association omitted a provider-set witness")
    return group_ids_by_set


async def _exact_npi_billing_associations_by_set(
    session,
    serving_tables: PTG2ServingTables,
    *,
    npi: int,
    serving_rows: Iterable[Mapping[str, Any]],
) -> dict[str, tuple[dict[str, Any], ...]]:
    """Resolve one bounded exact-NPI group and billing map for all options."""

    from api.ptg2_billing_exact_reader import exact_billing_groups_for_npi

    provider_set_keys_by_id = await _exact_provider_set_keys_by_id(session, serving_tables, serving_rows)
    group_ids_by_set = await exact_billing_groups_for_npi(
        session,
        serving_tables,
        npi=npi,
        provider_set_keys_by_id=provider_set_keys_by_id,
    )
    association_by_group = await serving_override(
        "load_provider_group_billing_associations", load_provider_group_billing_associations
    )(
        session,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
        snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        provider_group_refs={group_id for group_ids in group_ids_by_set.values() for group_id in group_ids},
    )
    return {
        provider_set_id: tuple(association_by_group[group_id] for group_id in group_ids)
        for provider_set_id, group_ids in group_ids_by_set.items()
    }


async def _billing_associations_for_exact_npi_request(
    session,
    serving_tables: PTG2ServingTables,
    *,
    include_providers: bool,
    explicit_npi_scope: _ExplicitNpiGraphScope | None,
    serving_rows: Iterable[Mapping[str, Any]],
) -> dict[str, tuple[dict[str, Any], ...]]:
    """Load billing evidence only for a provider-expanded exact V4 NPI."""

    if not include_providers or explicit_npi_scope is None or not serving_tables.uses_v4_graph:
        return {}
    try:
        return await serving_override("_exact_npi_billing_associations_by_set", _exact_npi_billing_associations_by_set)(
            session,
            serving_tables,
            npi=explicit_npi_scope.npi,
            serving_rows=serving_rows,
        )
    except (PTG2SharedBlockError, PTG2ManifestArtifactError) as exc:
        from api.ptg2_billing_exact_reader import is_exact_billing_capacity_error

        if not is_exact_billing_capacity_error(exc):
            raise
        raise PTG2OnlineWorkBudgetExceeded("retained_memberships") from exc

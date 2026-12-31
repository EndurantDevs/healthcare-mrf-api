# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 graph read bounds, NPI/member ID conversions, and low-level loaders."""

from __future__ import annotations

import hashlib
import heapq
from collections.abc import (
    Iterable,
    Mapping,
)
from dataclasses import (
    dataclass,
    field,
)
from typing import Any

from sqlalchemy import text

from api.ptg2_code_filters import _normalize_code_system
from api.ptg2_db_sidecars import (
    ForwardReadBudget,
    ForwardReadBudgetExceeded,
)
from api.ptg2_response import (
    _canonical_catalog_code,
    _normalize_filter_string_list,
    _normalize_string_list,
    _optional_decimal,
)
from api.ptg2_serving_utils import _row_mapping
from api.ptg2_shared_blocks import PTG2SharedBlockError
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import (
    lookup_v4_relation_member_prefixes,
    lookup_v4_relation_members,
    record_v4_component_fallback_sets,
)
from api.ptg2_v4_intersection import intersect_sorted_u32
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import (
    _PTG2_V4_NPI_PREFIX_DIGEST_DOMAIN,
    PTG2_SCHEMA,
    _ManifestRateScope,
    _ptg2_sql_scope_limit,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.forward_rows import _lookup_shared_forward_prefix_rows
from api.ptg_serving.manifests.scope import (
    _canonical_code_metadata_row,
    _deduplicate_ptg2_manifest_ids,
    _ProviderSetGraphMetadata,
    _ptg2_manifest_id_bytes,
    _required_shared_snapshot_key,
    _shared_v3_code_table,
    _shared_v3_provider_group_table,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _shared_provider_group_ids_for_keys(
    session,
    serving_tables: PTG2ServingTables,
    provider_group_keys: Iterable[int],
) -> dict[int, str]:
    keys = tuple(sorted({int(provider_group_key) for provider_group_key in provider_group_keys}))
    if not keys:
        return {}
    group_query_result = await session.execute(
        text(
            f"""
            SELECT provider_group_key, provider_group_global_id_128
              FROM {_shared_v3_provider_group_table(serving_tables)}
             WHERE snapshot_key = :shared_snapshot_key
               AND provider_group_key = ANY(CAST(:provider_group_keys AS integer[]))
            """
        ),
        {
            "shared_snapshot_key": serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
                serving_tables
            ),
            "provider_group_keys": keys,
        },
    )
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    return {
        int(provider_group_key): manifest_id
        for group_mapping in (_row_mapping(raw_group_row) for raw_group_row in group_query_result)
        if (provider_group_key := group_mapping.get("provider_group_key")) is not None
        and (manifest_id := manifest_id_fn(group_mapping.get("provider_group_global_id_128")))
    }


async def _shared_provider_group_keys_for_ids(
    session,
    serving_tables: PTG2ServingTables,
    provider_group_ids: Iterable[str],
) -> dict[str, int]:
    ids = tuple(_deduplicate_ptg2_manifest_ids(tuple(provider_group_ids)))
    if not ids:
        return {}
    group_query_result = await session.execute(
        text(
            f"""
            SELECT provider_group_key, provider_group_global_id_128
              FROM {_shared_v3_provider_group_table(serving_tables)}
             WHERE snapshot_key = :shared_snapshot_key
               AND provider_group_global_id_128 = ANY(CAST(:provider_group_ids AS bytea[]))
            """
        ),
        {
            "shared_snapshot_key": serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
                serving_tables
            ),
            "provider_group_ids": [bytes.fromhex(provider_group_id) for provider_group_id in ids],
        },
    )
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    return {
        manifest_id: int(provider_group_key)
        for group_mapping in (_row_mapping(raw_group_row) for raw_group_row in group_query_result)
        if (provider_group_key := group_mapping.get("provider_group_key")) is not None
        and (manifest_id := manifest_id_fn(group_mapping.get("provider_group_global_id_128")))
    }


async def _load_v4_source_groups(
    session,
    *,
    snapshot_key: int,
    pattern_keys: tuple[int, ...],
    component_keys: tuple[int, ...],
    member_budget: int | None,
    schema_name: str = PTG2_SCHEMA,
) -> tuple[dict[int, tuple[int, ...]], dict[int, tuple[int, ...]]]:
    lookup_members_fn = serving_override("lookup_v4_relation_members", lookup_v4_relation_members)
    groups_by_pattern = (
        await lookup_members_fn(
            session,
            snapshot_key=snapshot_key,
            relation="pattern_groups",
            owner_keys=pattern_keys,
            schema_name=schema_name,
            max_members=member_budget,
        )
        if pattern_keys
        else {}
    )
    groups_by_component = (
        await lookup_members_fn(
            session,
            snapshot_key=snapshot_key,
            relation="component_groups",
            owner_keys=component_keys,
            schema_name=schema_name,
            max_members=member_budget,
        )
        if component_keys
        else {}
    )
    return groups_by_pattern, groups_by_component


def _projected_members_by_owner(
    owner_keys: tuple[int, ...],
    projections_by_owner: Mapping[int, tuple[int, ...]],
    members_by_projection: Mapping[int, tuple[int, ...]],
    member_budget: int | None,
) -> dict[int, tuple[int, ...]]:
    """Flatten selected projection members while enforcing the request budget."""

    members_by_owner: dict[int, tuple[int, ...]] = {}
    returned_member_count = 0
    for owner_key in owner_keys:
        members = tuple(
            sorted(
                {
                    int(member_key)
                    for projection_key in projections_by_owner.get(owner_key, ())
                    for member_key in members_by_projection.get(int(projection_key), ())
                }
            )
        )
        returned_member_count += len(members)
        if member_budget is not None and (len(members) > member_budget or returned_member_count > member_budget):
            raise PTG2ManifestArtifactError("PTG2 V4 graph selection exceeds max_members")
        members_by_owner[owner_key] = members
    return members_by_owner


def _is_v4_reverse_scope_cheaper(
    *,
    first_member_count: int,
    allowed_provider_set_count: int,
    forward_member_count: int,
    forward_owner_count: int,
    reverse_member_count: int,
    reverse_owner_count: int,
) -> bool:
    """Compare exact integer cross-products of the two average fanouts."""

    if not first_member_count or not allowed_provider_set_count:
        return True
    if not forward_owner_count:
        return False
    if not reverse_owner_count:
        return True
    forward_score = int(first_member_count) * int(forward_member_count) * int(reverse_owner_count)
    reverse_score = int(allowed_provider_set_count) * int(reverse_member_count) * int(forward_owner_count)
    return reverse_score <= forward_score


def _v4_single_npi_reverse_sets(
    npi: int,
    npi_key_by_value: Mapping[int, int],
    first_members_by_npi_key: Mapping[int, tuple[int, ...]],
    first_members_by_allowed_set: Mapping[int, tuple[int, ...]],
    allowed_provider_sets: tuple[int, ...],
    max_members: int | None,
) -> dict[int, tuple[int, ...]]:
    """Resolve one NPI through the code-scoped reverse relation."""

    npi_key = npi_key_by_value.get(npi)
    if npi_key is None:
        return {npi: ()}
    first_member_set = frozenset(first_members_by_npi_key.get(npi_key, ()))
    provider_set_keys: list[int] = []
    for provider_set_key in allowed_provider_sets:
        if first_member_set.isdisjoint(first_members_by_allowed_set.get(provider_set_key, ())):
            continue
        provider_set_keys.append(provider_set_key)
        if max_members is not None and len(provider_set_keys) > int(max_members):
            raise PTG2SharedBlockError("PTG V4 graph selection exceeds max_members")
    return {npi: tuple(provider_set_keys)}


def _v4_npi_projection_relations(
    representation: str,
) -> tuple[str, str, str]:
    if representation == "pattern_v1":
        return "npi_patterns", "pattern_sets", "set_patterns"
    return "npi_groups_exact", "group_sets_direct", "set_groups_direct"


@dataclass(frozen=True)
class _V4GraphReadBounds:
    schema_name: str
    max_members: int | None


@dataclass(frozen=True)
class _V4NpiProjection:
    npi_key_by_value: Mapping[int, int]
    representation: str
    second_relation: str
    first_members_by_npi_key: Mapping[int, tuple[int, ...]]
    first_member_keys: tuple[int, ...]


def _v4_sets_from_first_members(
    normalized_npis: tuple[int, ...],
    npi_key_by_value: Mapping[int, int],
    first_members_by_npi_key: Mapping[int, tuple[int, ...]],
    provider_sets_by_first_member: Mapping[int, tuple[int, ...]],
    allowed_provider_sets: tuple[int, ...] | None,
    *,
    max_members: int | None = None,
) -> dict[int, tuple[int, ...]]:
    provider_set_keys_by_npi: dict[int, tuple[int, ...]] = {}
    retained_member_count = 0
    allowed_provider_set_key_set = None if allowed_provider_sets is None else frozenset(allowed_provider_sets)
    intersect_fn = serving_override("intersect_sorted_u32", intersect_sorted_u32)
    for npi in normalized_npis:
        npi_key = npi_key_by_value.get(npi)
        if npi_key is None:
            provider_set_keys_by_npi[npi] = ()
            continue
        provider_set_keys = tuple(
            sorted(
                {
                    int(provider_set_key)
                    for first_member_key in first_members_by_npi_key.get(npi_key, ())
                    for provider_set_key in provider_sets_by_first_member.get(int(first_member_key), ())
                    if allowed_provider_set_key_set is None or int(provider_set_key) in allowed_provider_set_key_set
                }
            )
        )
        if allowed_provider_sets is not None and provider_set_keys:
            provider_set_keys = intersect_fn(provider_set_keys, allowed_provider_sets)
        retained_member_count += len(provider_set_keys)
        if max_members is not None and retained_member_count > int(max_members):
            raise PTG2SharedBlockError("PTG V4 graph selection exceeds max_members")
        provider_set_keys_by_npi[npi] = provider_set_keys
    return provider_set_keys_by_npi


def _normalized_optional_integer_keys(
    values: Iterable[int] | None,
) -> tuple[int, ...] | None:
    if values is None:
        return None
    return tuple(sorted({int(value) for value in values}))


def _v4_group_npi_lookup(
    owner_count: int,
    max_members: int | None,
    max_projection_members: int | None,
) -> tuple[Any, dict[str, int]]:
    """Choose the bounded V4 group-to-NPI lookup and its options."""

    if max_members is None:
        lookup_options_by_name = {} if max_projection_members is None else {"max_members": max_projection_members}
        return serving_override("lookup_v4_relation_members", lookup_v4_relation_members), lookup_options_by_name
    return serving_override("lookup_v4_relation_member_prefixes", lookup_v4_relation_member_prefixes), {
        "limit_per_owner": max_members,
        "max_members": (max_members * owner_count if max_projection_members is None else max_projection_members),
    }


def _translated_graph_members(
    owner_ids: Iterable[str],
    owner_key_by_id: Mapping[str, int],
    members_by_owner_key: Mapping[int, tuple[int, ...]],
    member_id_by_key: Mapping[int, str],
    max_members: int | None,
) -> dict[str, tuple[str, ...]]:
    """Validate and translate dense graph keys to stable identifiers."""

    expected_member_keys = {int(member_key) for members in members_by_owner_key.values() for member_key in members}
    if set(member_id_by_key) != expected_member_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing support dictionary key")
    total_member_count = sum(len(members) for members in members_by_owner_key.values())
    if max_members is not None and total_member_count > int(max_members):
        raise PTG2ManifestArtifactError("PTG2 V4 graph selection exceeds max_members")
    return {
        owner_id: tuple(
            member_id_by_key[member_key]
            for member_key in members_by_owner_key.get(owner_key_by_id.get(owner_id, -1), ())
        )
        for owner_id in owner_ids
    }


def _require_legacy_projection_bound(
    members_by_owner_key: Mapping[int, tuple[int, ...]],
    max_projection_members: int | None,
) -> None:
    """Fail closed if a legacy graph reader escapes its aggregate bound."""

    if (
        max_projection_members is not None
        and sum(len(member_keys) for member_keys in members_by_owner_key.values()) > max_projection_members
    ):
        raise PTG2ManifestArtifactError("PTG2 shared graph selection exceeds max_projection_members")


def _normalized_projection_member_limit(
    max_projection_members: int | None,
) -> int | None:
    """Require one exact non-negative aggregate graph bound."""

    if max_projection_members is None:
        return None
    if type(max_projection_members) is not int or max_projection_members < 0:
        raise ValueError("PTG2 max_projection_members must be a non-negative integer")
    return max_projection_members


def _ptg2_build_rate_scope(group_ids: tuple[str, ...]) -> _ManifestRateScope:
    normalized_group_ids = tuple(sorted(set(_deduplicate_ptg2_manifest_ids(group_ids))))
    sql_group_ids = normalized_group_ids if len(normalized_group_ids) <= _ptg2_sql_scope_limit() else ()
    binary_group_ids = [_ptg2_manifest_id_bytes(group_id) for group_id in normalized_group_ids]
    if any(not group_id for group_id in binary_group_ids):
        raise PTG2ManifestArtifactError("PTG2 shared graph returned a malformed provider-group id")
    return _ManifestRateScope(
        group_ids=sql_group_ids,
        group_id_bytes=frozenset(binary_group_ids),
        id_count=len(normalized_group_ids),
    )


async def _bounded_shared_forward_entries(
    session,
    serving_tables: PTG2ServingTables,
    code_rows: Iterable[Mapping[str, Any]],
    provider_set_keys: tuple[int, ...] | None,
    scan_budget: ForwardReadBudget,
) -> list[Any]:
    """Retain at most one authenticated occurrence sentinel across code reads."""

    maximum_rows = scan_budget.maximum_row_capacity
    if maximum_rows is None:
        raise ForwardReadBudgetExceeded("PTG2 bounded forward read is missing its row-capacity budget")
    forward_entries: list[Any] = []
    seen_code_keys: set[int] = set()
    lookup_prefix_rows_fn = serving_override(
        "_lookup_shared_forward_prefix_rows",
        _lookup_shared_forward_prefix_rows,
    )
    for code_row in code_rows:
        code_key = code_row.get("code_key")
        if code_key is None or int(code_key) in seen_code_keys:
            continue
        normalized_code_key = int(code_key)
        seen_code_keys.add(normalized_code_key)
        remaining_rows = maximum_rows - max(
            scan_budget.active_read_row_capacity,
            scan_budget.active_result_row_capacity,
        )
        if remaining_rows <= 0:
            raise ForwardReadBudgetExceeded("PTG2 forward read exceeds its sealed row-capacity budget")
        code_entries = await lookup_prefix_rows_fn(
            session,
            serving_tables,
            normalized_code_key,
            provider_set_keys=provider_set_keys,
            provider_counts_by_key=None,
            limit=remaining_rows,
            descending=False,
            scan_budget=scan_budget,
        )
        scan_budget.reserve_row_capacity(
            read_rows=len(code_entries),
            result_rows=len(code_entries),
        )
        forward_entries.extend(code_entries)
    return forward_entries


async def _shared_rate_code_rows(
    session,
    serving_tables: PTG2ServingTables,
    scope_join_sql: str,
    filters: list[str],
    params: dict[str, Any],
    plan_order: str,
) -> list[dict[str, Any]]:
    """Read bound code metadata for one shared plan/code scope."""

    code_query_result = await session.execute(
        text(
            f"""
            SELECT code_metadata.code_key,
                   logical_scope.plan_id,
                   logical_scope.plan_market_type,
                   code_metadata.reported_code_system,
                   code_metadata.reported_code
              FROM {serving_override("_shared_v3_code_table", _shared_v3_code_table)(serving_tables)} code_metadata
              {scope_join_sql}
             WHERE {" AND ".join(filters)}
             ORDER BY {plan_order}, code_metadata.reported_code, code_metadata.code_key
            """
        ),
        params,
    )
    normalize_code_system_fn = serving_override("_normalize_code_system", _normalize_code_system)
    return [
        _canonical_code_metadata_row(code_record, normalize_code_system_fn=normalize_code_system_fn)
        for code_record in code_query_result
    ]


def _ptg2_npi_from_member_id(member_id: str) -> int | None:
    try:
        raw = bytes.fromhex(member_id)
    except ValueError:
        return None
    if len(raw) != 16:
        return None
    npi = int.from_bytes(raw[8:16], "big", signed=False)
    return npi if npi > 0 else None


def _ptg2_npi_member_id(npi: int) -> str:
    return (b"\x00" * 8 + int(npi).to_bytes(8, "big", signed=False)).hex()


def _provider_cache_snapshot_key(serving_tables: PTG2ServingTables) -> int | str:
    """Separate native families that retain the same producer payload key."""

    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    binding = getattr(serving_tables, "physical_binding", None)
    return repr(binding) if binding else snapshot_key


def _merge_sorted_group_keys(
    member_lists: Iterable[tuple[int, ...]],
    limit: int,
) -> tuple[int, ...]:
    """Merge ordered owner prefixes into one deterministic unique prefix."""

    selected_member_keys: list[int] = []
    previous: int | None = None
    has_previous = False
    for member_key in heapq.merge(*member_lists):
        normalized_key = int(member_key)
        if has_previous and normalized_key == previous:
            continue
        selected_member_keys.append(normalized_key)
        previous = normalized_key
        has_previous = True
        if len(selected_member_keys) >= int(limit):
            break
    return tuple(selected_member_keys)


def _is_v4_group_prefix_complete(
    group_prefix: tuple[int, ...],
    source_prefixes: Iterable[tuple[int, ...]],
    requested_prefix: int,
) -> bool:
    """Return true only when every source and the merged view are exhausted."""

    return len(group_prefix) < int(requested_prefix) and all(
        len(source_prefix) < int(requested_prefix) for source_prefix in source_prefixes
    )


@dataclass(frozen=True)
class _V4SetGroupSources:
    """Per-set exact first-hop owners for one pattern-layout request."""

    pattern_keys_by_set: Mapping[int, tuple[int, ...]]
    component_keys_by_set: Mapping[int, tuple[int, ...]]


@dataclass(frozen=True)
class _V4NpiGroupSources:
    provider_set_key_by_id: Mapping[str, int]
    provider_count_by_id: Mapping[str, int]
    prefix_override_by_id: Mapping[str, _ProviderSetGraphMetadata]
    pattern_keys_by_set: Mapping[int, tuple[int, ...]] | None
    component_keys_by_set: Mapping[int, tuple[int, ...]] = field(default_factory=dict)
    schema_name: str = PTG2_SCHEMA


@dataclass(frozen=True)
class _V4NpiSourceMetadata:
    provider_set_key_by_id: Mapping[str, int]
    provider_count_by_id: Mapping[str, int]
    prefix_override_by_id: Mapping[str, _ProviderSetGraphMetadata]
    ordinary_provider_set_keys: tuple[int, ...]


@dataclass(frozen=True)
class _V4HotPrefixLimits:
    target: int
    maximum_patterns_per_set: int
    maximum_components_per_fallback_set: int
    maximum_group_keys_per_set: int
    maximum_source_owners_per_set: int
    maximum_source_members_per_set: int
    maximum_source_pages_per_set: int
    maximum_source_bytes_per_set: int
    group_npi_batch_size: int
    maximum_group_npi_members_per_set: int
    maximum_group_npi_locator_pages_per_set: int
    maximum_group_npi_member_pages_per_set: int
    maximum_group_npi_bytes_per_set: int
    maximum_group_npi_batches_per_set: int
    provider_expansion_rate_page_rows: int
    maximum_provider_expansion_rate_rows: int
    maximum_provider_expansion_provider_sets: int
    maximum_provider_expansion_graph_batches: int


def _v4_npi_prefix_digest(npi_keys: Iterable[int]) -> bytes:
    normalized_keys = tuple(int(npi_key) for npi_key in npi_keys)
    digest = hashlib.sha256()
    digest.update(_PTG2_V4_NPI_PREFIX_DIGEST_DOMAIN)
    digest.update(len(normalized_keys).to_bytes(8, "big"))
    for npi_key in normalized_keys:
        if npi_key < 0 or npi_key > 0xFFFFFFFF:
            raise PTG2ManifestArtifactError("PTG2 V4 ordered NPI prefix contains an invalid key")
        digest.update(npi_key.to_bytes(4, "big"))
    return digest.digest()


@dataclass(frozen=True)
class _V4GroupPrefixRound:
    group_keys_by_set: Mapping[str, tuple[int, ...]]
    is_complete_by_set: Mapping[str, bool]


@dataclass
class _V4NpiPrefixState:
    selected_npi_keys_by_set: dict[str, list[int]]
    seen_npi_keys_by_set: dict[str, set[int]]
    group_keys_by_set: dict[str, tuple[int, ...]]
    completed_provider_set_ids: set[str]
    batch_target_count_by_set: dict[str, int] = field(default_factory=dict)

    @classmethod
    def for_provider_sets(
        cls,
        provider_set_ids: tuple[str, ...],
    ) -> _V4NpiPrefixState:
        """Initialize empty exact-prefix state for each requested provider set."""

        return cls(
            selected_npi_keys_by_set={provider_set_id: [] for provider_set_id in provider_set_ids},
            seen_npi_keys_by_set={provider_set_id: set() for provider_set_id in provider_set_ids},
            group_keys_by_set={provider_set_id: () for provider_set_id in provider_set_ids},
            completed_provider_set_ids=set(),
        )

    def active_provider_set_ids(
        self,
        provider_set_ids: tuple[str, ...],
    ) -> tuple[str, ...]:
        """Return requested provider sets whose exact prefix is not complete."""

        return tuple(
            provider_set_id
            for provider_set_id in provider_set_ids
            if provider_set_id not in self.completed_provider_set_ids
        )


async def _load_v4_component_sources(
    session,
    *,
    snapshot_key: int,
    overflow_set_keys: tuple[int, ...],
    maximum_component_degree: int | None,
    schema_name: str = PTG2_SCHEMA,
) -> dict[int, tuple[int, ...]]:
    if maximum_component_degree is None:
        component_members = await serving_override("lookup_v4_relation_members", lookup_v4_relation_members)(
            session,
            snapshot_key=int(snapshot_key),
            relation="set_components",
            owner_keys=overflow_set_keys,
            schema_name=schema_name,
        )
        if set(component_members) != set(overflow_set_keys):
            raise PTG2ManifestArtifactError("PTG2 V4 set-component fallback relation is incomplete")
        record_v4_component_fallback_sets(len(overflow_set_keys))
        return {set_key: component_members[set_key] for set_key in overflow_set_keys}
    component_prefixes = await serving_override(
        "lookup_v4_relation_member_prefixes",
        lookup_v4_relation_member_prefixes,
    )(
        session,
        snapshot_key=int(snapshot_key),
        relation="set_components",
        owner_keys=overflow_set_keys,
        schema_name=schema_name,
        limit_per_owner=maximum_component_degree + 1,
    )
    if set(component_prefixes) != set(overflow_set_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 set-component fallback relation is incomplete")
    if any(
        len(component_prefixes[provider_set_key]) > maximum_component_degree for provider_set_key in overflow_set_keys
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 set-component fallback degree exceeds its configured maximum")
    record_v4_component_fallback_sets(len(overflow_set_keys))
    return {provider_set_key: component_prefixes[provider_set_key] for provider_set_key in overflow_set_keys}


def _collect_limited_graph_batch(
    group_batch_ids: tuple[str, ...],
    member_ids_by_group: dict[str, tuple[str, ...]],
    provider_sets_by_group: dict[str, list[str]],
    member_ids_by_set: dict[str, list[str]],
    seen_ids_by_set: dict[str, set[str]],
    limit_per_set: int,
) -> None:
    """Accumulate one graph-owner batch without exceeding per-set limits."""
    for group_id in group_batch_ids:
        for provider_set_id in provider_sets_by_group[group_id]:
            if len(member_ids_by_set[provider_set_id]) >= limit_per_set:
                continue
            for member_id in member_ids_by_group.get(group_id, ()):
                if member_id in seen_ids_by_set[provider_set_id]:
                    continue
                seen_ids_by_set[provider_set_id].add(member_id)
                member_ids_by_set[provider_set_id].append(member_id)
                if len(member_ids_by_set[provider_set_id]) >= limit_per_set:
                    break


def _is_price_filter_match(price: dict[str, Any], args: dict[str, Any]) -> bool:
    service_codes = _normalize_filter_string_list(
        args.get("pos") or args.get("place_of_service") or args.get("service_code"),
        code_system="POS",
    )
    if service_codes:
        price_service_codes = {
            _canonical_catalog_code("POS", code)
            for code in _normalize_string_list(price.get("service_code"))
            if code not in (None, "", "null")
        }
        if not price_service_codes.intersection(service_codes):
            return False

    modifier_codes = _normalize_filter_string_list(
        args.get("modifier") or args.get("modifiers") or args.get("billing_code_modifier"),
        upper=True,
    )
    if modifier_codes:
        price_modifiers = {modifier.upper() for modifier in _normalize_string_list(price.get("billing_code_modifier"))}
        if price_modifiers != set(modifier_codes):
            return False

    requested_rate = _optional_decimal(args.get("rate") or args.get("negotiated_rate"))
    if requested_rate is not None:
        price_rate = _optional_decimal(price.get("negotiated_rate"))
        if price_rate is None:
            return False
        tolerance = _optional_decimal(args.get("rate_tolerance") or args.get("negotiated_rate_tolerance"))
        if tolerance is None:
            tolerance = _optional_decimal("0.01")
        if tolerance is None or abs(price_rate - requested_rate) > tolerance:
            return False

    return True


def _uses_negotiated_rate_only_filter(args: Mapping[str, Any]) -> bool:
    return bool(
        _optional_decimal(args.get("rate") or args.get("negotiated_rate")) is not None
        and not any(
            args.get(field)
            for field in (
                "pos",
                "place_of_service",
                "service_code",
                "modifier",
                "modifiers",
                "billing_code_modifier",
            )
        )
    )


def _ptg2_price_atom_attr_specs() -> tuple[tuple[str, str, str, str], ...]:
    """Describe lean price-atom dictionary attributes in response order."""
    return (
        ("negotiated_type", "negotiated_type_key", "text", "negotiated_type.text_value AS negotiated_type"),
        ("expiration_date", "expiration_date_key", "text", "expiration_date.text_value AS expiration_date"),
        (
            "service_code",
            "service_code_key",
            "array",
            "COALESCE(service_code.text_array, ARRAY[]::text[]) AS service_code",
        ),
        ("billing_class", "billing_class_key", "text", "billing_class.text_value AS billing_class"),
        ("setting", "setting_key", "text", "setting.text_value AS setting"),
        (
            "billing_code_modifier",
            "billing_code_modifier_key",
            "array",
            "COALESCE(billing_code_modifier.text_array, ARRAY[]::text[]) AS billing_code_modifier",
        ),
        (
            "additional_information",
            "additional_information_key",
            "text",
            "additional_information.text_value AS additional_information",
        ),
    )


_HYDRATION_KEY_SET_BYTES = 256


_HYDRATION_DICTIONARY_MAP_BYTES = 224

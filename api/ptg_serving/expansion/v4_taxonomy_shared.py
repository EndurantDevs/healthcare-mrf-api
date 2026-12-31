# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared V4 inferred-taxonomy expansion prefixes, validation, and windowing."""

from __future__ import annotations

import heapq
from collections import defaultdict
from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from typing import Any

from api.ptg2_db_serving_v3_pages import PTG2_SERVING_BINARY_V3_PAGE_ROWS
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_shared_blocks import PTG2SharedBlockError
from api.ptg2_types import (
    PTG2ServingTables,
    _V4DirectSetPrefix,
)
from api.ptg2_v4_graph import (
    lookup_v4_ordered_npi_prefix_overrides,
    lookup_v4_relation_intersections,
    lookup_v4_relation_members,
    record_v4_npi_prefix_override_sets,
)
from api.ptg_serving.address.corroboration import _inferred_provider_taxonomy_rule
from api.ptg_serving.address.models import PTG2_SCHEMA
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import (
    _next_provider_expansion_rate_window,
    _rate_row_provider_count,
)
from api.ptg_serving.expansion.cache import _provider_expansion_key
from api.ptg_serving.hydration.enrichment import _is_inferred_taxonomy_only_provider_filter
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _provider_set_metadata_for_ids,
    _ProviderSetGraphMetadata,
    _required_shared_snapshot_key,
)
from api.ptg_serving.v4_graph.primitives import _v4_npi_prefix_digest
from api.ptg_serving.v4_graph.sources import _v4_hot_prefix_limits
from api.ptg_serving.v4_graph.traversal import _v4_sets_by_npi
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError
from process.ptg_parts.ptg2_v4_taxonomy_candidates import (
    V4InferredTaxonomyProjectionRule,
    inferred_provider_taxonomy_rule_digest,
    resolve_inferred_taxonomy_projection_rule_manifest,
)


def _v4_inferred_taxonomy_projection_rule(
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
) -> tuple[Mapping[str, Any], V4InferredTaxonomyProjectionRule] | None:
    """Resolve the sealed rule required by inferred-only V4 selection."""

    if not bool(getattr(serving_tables, "uses_v4_graph", False)):
        return None
    if not serving_override("_is_inferred_taxonomy_only_provider_filter", _is_inferred_taxonomy_only_provider_filter)(
        args
    ):
        return None
    projection_manifest = getattr(
        serving_tables,
        "provider_graph_v4_inferred_taxonomy_candidates",
        None,
    )
    if projection_manifest is None:
        raise PTG2OnlineWorkBudgetExceeded("inferred_taxonomy_projection")
    rule = serving_override("_inferred_provider_taxonomy_rule", _inferred_provider_taxonomy_rule)(dict(args))
    if rule is None:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy selection lost its rule")
    rule_manifest = resolve_inferred_taxonomy_projection_rule_manifest(
        projection_manifest,
        inferred_provider_taxonomy_rule_digest(rule),
    )
    if rule_manifest is None:
        # The sealed cap+1 witness explicitly opts this rule out of the hot
        # sidecar. Preserve the exact legacy provider-filter path.
        return None
    return projection_manifest, rule_manifest


def _validate_v4_inferred_taxonomy_candidates(
    candidates: Any,
    projection_rule: V4InferredTaxonomyProjectionRule,
) -> None:
    """Recheck the loaded candidate projection against its sealed rule."""

    has_projection_identity_changed = (
        candidates.rule_digest != projection_rule.rule_digest
        or candidates.catalog_digest != projection_rule.catalog_digest
        or candidates.member_digest != projection_rule.member_digest
        or candidates.member_count != projection_rule.member_count
        or len(candidates.npi_keys) != candidates.member_count
        or candidates.representation != projection_rule.representation
        or candidates.pattern_count != projection_rule.pattern_count
        or candidates.pattern_member_count != projection_rule.pattern_member_count
        or candidates.pattern_member_bytes != projection_rule.pattern_member_bytes
        or candidates.pattern_member_digest != projection_rule.pattern_member_digest
    )
    if has_projection_identity_changed:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy candidates changed from their seal")
    if candidates.member_count > int(projection_rule.max_online_inferred_taxonomy_candidates):
        raise PTG2OnlineWorkBudgetExceeded("candidate_members")
    if candidates.representation != "pattern_v1":
        return
    if (
        len(candidates.npi_keys_by_pattern) != candidates.pattern_count
        or sum(len(npi_keys) for npi_keys in candidates.npi_keys_by_pattern.values()) != candidates.pattern_member_count
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy pattern projection changed from its seal")
    if candidates.pattern_member_count > int(projection_rule.max_online_candidate_pattern_projection_members):
        raise PTG2OnlineWorkBudgetExceeded("candidate_pattern_projection_members")


_V4DenseProviderExpansionKey = tuple[int, str, str, str, str]


def _v4_dense_provider_expansion_key(
    serving_row: Mapping[str, Any],
    npi_key: int,
) -> _V4DenseProviderExpansionKey:
    """Build the provider key before resolving the dense NPI dictionary."""

    logical_key = _provider_expansion_key(serving_row, npi=0)
    return (int(npi_key), *logical_key[2:])


def _v4_pattern_candidate_prefix(
    serving_rows: list[dict[str, Any]],
    pattern_keys_by_set: Mapping[int, tuple[int, ...]],
    npi_keys_by_pattern: Mapping[int, tuple[int, ...]],
    *,
    target_count: int,
) -> tuple[tuple[tuple[int, int], ...], bool]:
    """Rank a dense candidate prefix without materializing NPI-to-set edges."""

    normalized_target = max(int(target_count), 1)
    selected_occurrences: list[tuple[int, int]] = []
    seen_npi_keys_by_signature: dict[tuple[str, str, str, str], set[int]] = defaultdict(set)
    consumed_patterns_by_signature: dict[tuple[str, str, str, str], set[int]] = defaultdict(set)
    for row_index, serving_row in enumerate(serving_rows):
        try:
            provider_set_key = int(serving_row["_ptg_provider_set_key"])
        except (KeyError, TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse row is missing its provider-set key") from exc
        dense_key = _v4_dense_provider_expansion_key(serving_row, 0)
        signature = dense_key[1:]
        consumed_patterns = consumed_patterns_by_signature[signature]
        new_pattern_keys = tuple(
            pattern_key
            for pattern_key in pattern_keys_by_set.get(provider_set_key, ())
            if pattern_key not in consumed_patterns
        )
        if not new_pattern_keys:
            continue
        postings = tuple(npi_keys_by_pattern[pattern_key] for pattern_key in new_pattern_keys)
        seen_npi_keys = seen_npi_keys_by_signature[signature]
        previous_npi_key: int | None = None
        for raw_npi_key in heapq.merge(*postings):
            npi_key = int(raw_npi_key)
            if npi_key == previous_npi_key:
                continue
            previous_npi_key = npi_key
            if npi_key in seen_npi_keys:
                continue
            seen_npi_keys.add(npi_key)
            selected_occurrences.append((row_index, npi_key))
            if len(selected_occurrences) >= normalized_target:
                return tuple(selected_occurrences), False
        consumed_patterns.update(new_pattern_keys)
    return tuple(selected_occurrences), True


def _v4_direct_candidate_prefix(
    serving_rows: list[dict[str, Any]],
    candidate_npi_keys_by_set: Mapping[int, tuple[int, ...]],
    *,
    target_count: int,
) -> tuple[tuple[tuple[int, int], ...], bool]:
    """Rank one direct-layout candidate prefix without broad reverse work."""

    normalized_target = max(int(target_count), 1)
    selected_occurrences: list[tuple[int, int]] = []
    seen_npi_keys_by_signature: dict[tuple[str, str, str, str], set[int]] = defaultdict(set)
    for row_index, serving_row in enumerate(serving_rows):
        try:
            provider_set_key = int(serving_row["_ptg_provider_set_key"])
        except (KeyError, TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse row is missing its provider-set key") from exc
        signature = _v4_dense_provider_expansion_key(serving_row, 0)[1:]
        seen_npi_keys = seen_npi_keys_by_signature[signature]
        for npi_key in candidate_npi_keys_by_set.get(provider_set_key, ()):
            normalized_npi_key = int(npi_key)
            if normalized_npi_key in seen_npi_keys:
                continue
            seen_npi_keys.add(normalized_npi_key)
            selected_occurrences.append((row_index, normalized_npi_key))
            if len(selected_occurrences) >= normalized_target:
                return tuple(selected_occurrences), False
    return tuple(selected_occurrences), True


def _v4_direct_group_keys(
    groups_by_set: Mapping[int, tuple[int, ...]],
    provider_set_keys: tuple[int, ...],
) -> tuple[int, ...]:
    """Validate the visited-set projection and return its distinct groups."""

    if set(groups_by_set) != set(provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy set-group projection is incomplete")
    return tuple(sorted({int(group_key) for set_group_keys in groups_by_set.values() for group_key in set_group_keys}))


def _v4_direct_set_candidate_map(
    groups_by_set: Mapping[int, tuple[int, ...]],
    candidate_keys_by_group: Mapping[int, tuple[int, ...]],
    candidate_npi_keys: tuple[int, ...],
) -> dict[int, tuple[int, ...]]:
    """Project candidate NPI keys back to each visited provider set."""

    candidate_npi_key_set = frozenset(candidate_npi_keys)
    if any(
        not set(group_npi_keys).issubset(candidate_npi_key_set) for group_npi_keys in candidate_keys_by_group.values()
    ):
        raise PTG2ManifestArtifactError(
            "PTG2 V4 inferred-taxonomy group-NPI projection escaped its sealed candidate scope"
        )
    return {
        provider_set_key: tuple(
            sorted(
                {
                    int(npi_key)
                    for group_key in set_group_keys
                    for npi_key in candidate_keys_by_group.get(
                        int(group_key),
                        (),
                    )
                }
            )
        )
        for provider_set_key, set_group_keys in groups_by_set.items()
    }


async def _v4_direct_set_candidates(
    session,
    *,
    snapshot_key: int,
    provider_set_keys: tuple[int, ...],
    candidate_npi_keys: tuple[int, ...],
    schema_name: str = PTG2_SCHEMA,
) -> dict[int, tuple[int, ...]]:
    """Intersect visited direct-layout sets with the sealed candidate vector."""

    groups_by_set = await serving_override("lookup_v4_relation_members", lookup_v4_relation_members)(
        session,
        snapshot_key=snapshot_key,
        relation="set_groups_direct",
        owner_keys=provider_set_keys,
        schema_name=schema_name,
        max_members=None,
    )
    group_keys = _v4_direct_group_keys(groups_by_set, provider_set_keys)
    if not group_keys:
        return {provider_set_key: () for provider_set_key in provider_set_keys}
    candidate_npi_keys_by_group = await serving_override(
        "lookup_v4_relation_intersections", lookup_v4_relation_intersections
    )(
        session,
        snapshot_key=snapshot_key,
        relation="group_npis_exact",
        owner_keys=group_keys,
        allowed_member_keys=candidate_npi_keys,
        schema_name=schema_name,
        max_members=None,
    )
    if set(candidate_npi_keys_by_group) != set(group_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy group-NPI projection is incomplete")
    return _v4_direct_set_candidate_map(
        groups_by_set,
        candidate_npi_keys_by_group,
        candidate_npi_keys,
    )


def _v4_direct_prefix_metadata(
    provider_set_id_by_key: Mapping[int, str],
    metadata_by_id: Mapping[str, _ProviderSetGraphMetadata],
) -> dict[int, _ProviderSetGraphMetadata]:
    """Bind dictionary metadata back to the exact rate-scoped dense keys."""

    expected_provider_set_ids = set(provider_set_id_by_key.values())
    if set(metadata_by_id) != expected_provider_set_ids:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy provider-set dictionary is incomplete")
    metadata_by_key = {metadata.provider_set_key: metadata for metadata in metadata_by_id.values()}
    if (
        len(metadata_by_key) != len(metadata_by_id)
        or set(metadata_by_key) != set(provider_set_id_by_key)
        or any(
            metadata_by_id[provider_set_id].provider_set_key != provider_set_key
            for provider_set_key, provider_set_id in (provider_set_id_by_key.items())
        )
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy provider-set keys are inconsistent")
    return metadata_by_key


def _validate_direct_provider_counts(
    serving_rows: Sequence[Mapping[str, Any]],
    metadata_by_key: Mapping[int, _ProviderSetGraphMetadata],
) -> None:
    """Cross-check optional rate cardinalities against the set dictionary."""

    for serving_row in serving_rows:
        provider_set_key = int(serving_row["_ptg_provider_set_key"])
        if provider_set_key not in metadata_by_key:
            continue
        provider_count = _rate_row_provider_count(serving_row)
        if provider_count is not None and provider_count != metadata_by_key[provider_set_key].provider_count:
            raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy rate provider count is inconsistent")


def _v4_direct_expected_prefix_counts(
    metadata_by_key: Mapping[int, _ProviderSetGraphMetadata],
    prefix_target: int,
) -> dict[int, int]:
    """Select override owners and authenticate their declared cardinalities."""

    expected_count_by_key = {
        provider_set_key: min(metadata.provider_count, prefix_target)
        for provider_set_key, metadata in metadata_by_key.items()
        if metadata.prefix_member_count is not None
    }
    if any(
        metadata_by_key[provider_set_key].prefix_member_count != expected_count
        or metadata_by_key[provider_set_key].prefix_member_digest is None
        for provider_set_key, expected_count in expected_count_by_key.items()
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix count is inconsistent")
    return expected_count_by_key


def _v4_direct_shape_prefixes(
    metadata_by_key: Mapping[int, _ProviderSetGraphMetadata],
    prefixes_by_key: Mapping[int, tuple[int, ...]],
    expected_count_by_key: Mapping[int, int],
    candidate_npi_keys: tuple[int, ...],
) -> dict[int, _V4DirectSetPrefix]:
    """Verify prefix payloads and retain candidate members in stored order."""

    candidate_scope = frozenset(candidate_npi_keys)
    authenticated_prefix_by_set: dict[int, _V4DirectSetPrefix] = {}
    for provider_set_key, expected_count in expected_count_by_key.items():
        provider_metadata = metadata_by_key[provider_set_key]
        prefix_members = prefixes_by_key[provider_set_key]
        if (
            len(prefix_members) != expected_count
            or _v4_npi_prefix_digest(prefix_members) != provider_metadata.prefix_member_digest
        ):
            raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix failed authentication")
        authenticated_prefix_by_set[provider_set_key] = _V4DirectSetPrefix(
            candidate_npi_keys=tuple(npi_key for npi_key in prefix_members if npi_key in candidate_scope),
            is_complete=provider_metadata.provider_count <= len(prefix_members),
        )
    return authenticated_prefix_by_set


async def _v4_direct_ordered_set_prefixes(
    session,
    serving_tables: PTG2ServingTables,
    serving_rows: Sequence[Mapping[str, Any]],
    provider_set_id_by_key: Mapping[int, str],
    candidate_npi_keys: tuple[int, ...],
) -> dict[int, _V4DirectSetPrefix]:
    """Authenticate sparse ordered prefixes and intersect the candidate scope."""

    metadata_by_id = await serving_override("_provider_set_metadata_for_ids", _provider_set_metadata_for_ids)(
        session,
        serving_tables,
        provider_set_id_by_key.values(),
    )
    metadata_by_key = _v4_direct_prefix_metadata(
        provider_set_id_by_key,
        metadata_by_id,
    )
    _validate_direct_provider_counts(serving_rows, metadata_by_key)
    expected_count_by_key = _v4_direct_expected_prefix_counts(
        metadata_by_key,
        serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables).target,
    )
    if not expected_count_by_key:
        return {}
    prefixes_by_key = await serving_override(
        "lookup_v4_ordered_npi_prefix_overrides", lookup_v4_ordered_npi_prefix_overrides
    )(
        session,
        snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        provider_set_keys=tuple(expected_count_by_key),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
        max_members=sum(expected_count_by_key.values()),
    )
    if set(prefixes_by_key) != set(expected_count_by_key):
        raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix relation is incomplete")
    authenticated_prefix_by_set = _v4_direct_shape_prefixes(
        metadata_by_key,
        prefixes_by_key,
        expected_count_by_key,
        candidate_npi_keys,
    )
    record_v4_npi_prefix_override_sets(len(authenticated_prefix_by_set))
    return authenticated_prefix_by_set


def _v4_direct_prefix_fallback_keys(
    serving_rows: Sequence[Mapping[str, Any]],
    known_exact_set_keys: frozenset[int],
    candidate_npi_keys_by_set: Mapping[int, tuple[int, ...]],
    prefix_by_set: Mapping[int, _V4DirectSetPrefix],
    *,
    target_count: int,
) -> tuple[int, ...]:
    """Find prefixes whose unknown tail can still outrank the target page."""

    normalized_target = max(int(target_count), 1)
    selected_count = 0
    fallback_set_keys: list[int] = []
    fallback_set_key_set: set[int] = set()
    seen_npi_keys_by_signature: dict[tuple[str, str, str, str], set[int]] = defaultdict(set)
    for serving_row in serving_rows:
        provider_set_key = int(serving_row["_ptg_provider_set_key"])
        signature = _v4_dense_provider_expansion_key(serving_row, 0)[1:]
        seen_npi_keys = seen_npi_keys_by_signature[signature]
        for npi_key in candidate_npi_keys_by_set.get(provider_set_key, ()):
            if npi_key in seen_npi_keys:
                continue
            seen_npi_keys.add(npi_key)
            selected_count += 1
            if selected_count >= normalized_target:
                return tuple(fallback_set_keys)
        prefix_evidence = prefix_by_set.get(provider_set_key)
        if (
            provider_set_key not in known_exact_set_keys
            and (prefix_evidence is None or not prefix_evidence.is_complete)
            and provider_set_key not in fallback_set_key_set
        ):
            fallback_set_key_set.add(provider_set_key)
            fallback_set_keys.append(provider_set_key)
    return tuple(fallback_set_keys)


def _v4_direct_merge_fallback(
    prefix_by_set: Mapping[int, _V4DirectSetPrefix],
    exact_candidates_by_set: Mapping[int, tuple[int, ...]],
) -> dict[int, tuple[int, ...]]:
    """Keep authenticated prefix order ahead of each exact fallback tail."""

    merged_candidates_by_set: dict[int, tuple[int, ...]] = {}
    for provider_set_key, exact_candidates in exact_candidates_by_set.items():
        prefix_evidence = prefix_by_set.get(provider_set_key)
        if prefix_evidence is None:
            merged_candidates_by_set[provider_set_key] = exact_candidates
            continue
        prefix_candidates = prefix_evidence.candidate_npi_keys
        prefix_candidate_set = frozenset(prefix_candidates)
        if not prefix_candidate_set.issubset(exact_candidates):
            raise PTG2ManifestArtifactError(
                "PTG2 V4 inferred-taxonomy exact fallback disagrees with its authenticated NPI prefix"
            )
        merged_candidates_by_set[provider_set_key] = prefix_candidates + tuple(
            npi_key for npi_key in exact_candidates if npi_key not in prefix_candidate_set
        )
    return merged_candidates_by_set


async def _v4_direct_npi_memberships(
    session,
    serving_tables: PTG2ServingTables,
    selected_npis: tuple[int, ...],
    *,
    max_members: int,
) -> dict[int, tuple[int, ...]]:
    """Resolve all exact memberships for only the selected provider NPIs."""

    try:
        return await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
            session,
            serving_tables,
            selected_npis,
            max_members=max_members,
        )
    except PTG2SharedBlockError as exc:
        if str(exc) != "PTG V4 graph selection exceeds max_members":
            raise
        raise PTG2OnlineWorkBudgetExceeded("retained_memberships") from exc


def _v4_direct_set_ids(
    selected_npis: tuple[int, ...],
    provider_set_keys_by_npi: Mapping[int, tuple[int, ...]],
    provider_set_id_by_key: Mapping[int, str],
) -> dict[int, tuple[str, ...]]:
    """Retain selected-NPI memberships that have an exact-code rate witness."""

    provider_set_ids_by_npi = {
        npi: tuple(
            provider_set_id_by_key[provider_set_key]
            for provider_set_key in provider_set_keys_by_npi.get(npi, ())
            if provider_set_key in provider_set_id_by_key
        )
        for npi in selected_npis
    }
    if any(not provider_set_ids for provider_set_ids in provider_set_ids_by_npi.values()):
        raise PTG2ManifestArtifactError(
            "PTG2 V4 inferred-taxonomy selected candidate lost its exact provider-set membership"
        )
    return provider_set_ids_by_npi


def _validate_v4_direct_ranked_memberships(
    selected_occurrences: tuple[tuple[int, int], ...],
    prefix_rows: Sequence[Mapping[str, Any]],
    npi_by_key: Mapping[int, int],
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
    provider_set_id_by_key: Mapping[int, str],
) -> None:
    """Require direct completion to retain every ranked set witness."""

    for row_index, npi_key in selected_occurrences:
        witness_provider_set_key = int(prefix_rows[row_index]["_ptg_provider_set_key"])
        witness_provider_set_id = provider_set_id_by_key.get(witness_provider_set_key)
        if witness_provider_set_id is None or witness_provider_set_id not in provider_set_ids_by_npi.get(
            int(npi_by_key[npi_key]), ()
        ):
            raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy completion lost a ranked membership")


def _is_v4_rate_prefix_exhausted(
    code_rows: Iterable[Mapping[str, Any]],
    serving_rows: Sequence[Mapping[str, Any]],
    *,
    rate_window: int,
) -> bool:
    """Return whether one authenticated prefix covers every declared row."""

    declared_occurrences = sum(max(int(code_row.get("rate_count") or 0), 0) for code_row in code_rows)
    expected_row_count = min(int(rate_window), declared_occurrences)
    if len(serving_rows) != expected_row_count:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy rate prefix is incomplete")
    return int(rate_window) >= declared_occurrences


def _next_v4_taxonomy_rate_window(
    current_window: int,
    *,
    target_count: int,
    distinct_count: int,
    declared_occurrences: int,
    maximum_occurrences: int,
) -> int:
    """Grow an exact rate prefix without crossing its sealed online cap."""

    return min(
        int(maximum_occurrences),
        serving_override("_next_provider_expansion_rate_window", _next_provider_expansion_rate_window)(
            int(current_window),
            target_count=max(int(target_count), 1),
            distinct_count=max(int(distinct_count), 0),
            declared_rate_count=max(int(declared_occurrences), 0),
        ),
    )


def _next_pattern_rate_window(
    current_window: int,
    *,
    target_count: int,
    distinct_count: int,
    declared_occurrences: int,
    maximum_occurrences: int,
) -> int:
    """Grow a pattern prefix without consuming the page seal speculatively."""

    if int(distinct_count) <= 0:
        return _next_v4_taxonomy_rate_window(
            current_window,
            target_count=target_count,
            distinct_count=distinct_count,
            declared_occurrences=declared_occurrences,
            maximum_occurrences=maximum_occurrences,
        )
    normalized_current = int(current_window)
    normalized_distinct = max(int(distinct_count), 1)
    projected = (normalized_current * max(int(target_count), 1) + normalized_distinct - 1) // normalized_distinct
    maximum_growth = max(PTG2_SERVING_BINARY_V3_PAGE_ROWS // 4, 1)
    return min(
        int(maximum_occurrences),
        max(int(declared_occurrences), 0),
        max(
            normalized_current + 1,
            min(projected, normalized_current + maximum_growth),
        ),
    )


def _v4_selected_pattern_memberships(
    selected_npi_keys: tuple[int, ...],
    npi_keys_by_pattern: Mapping[int, tuple[int, ...]],
    pattern_keys_by_set: Mapping[int, tuple[int, ...]],
    provider_set_id_by_key: Mapping[int, str],
    *,
    max_members: int,
) -> dict[int, tuple[str, ...]]:
    """Complete only selected candidate memberships from loaded projections."""

    normalized_max_members = int(max_members)
    if normalized_max_members < 0:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy retained-membership cap is invalid")
    selected_npi_key_set = frozenset(selected_npi_keys)
    patterns_by_npi_key: dict[int, set[int]] = {npi_key: set() for npi_key in selected_npi_keys}
    for pattern_key, posting in npi_keys_by_pattern.items():
        for npi_key in posting:
            if npi_key in selected_npi_key_set:
                patterns_by_npi_key[npi_key].add(int(pattern_key))
    retained_members = 0
    provider_set_ids_by_npi_key: dict[int, tuple[str, ...]] = {}
    for npi_key in selected_npi_keys:
        npi_patterns = patterns_by_npi_key[npi_key]
        provider_set_ids: list[str] = []
        for provider_set_key in sorted(provider_set_id_by_key):
            if npi_patterns.isdisjoint(pattern_keys_by_set.get(provider_set_key, ())):
                continue
            provider_set_ids.append(provider_set_id_by_key[provider_set_key])
            retained_members += 1
            if retained_members > normalized_max_members:
                raise PTG2OnlineWorkBudgetExceeded("retained_memberships")
        if not provider_set_ids:
            raise PTG2ManifestArtifactError(
                "PTG2 V4 inferred-taxonomy selected candidate lost its exact provider-set membership"
            )
        provider_set_ids_by_npi_key[npi_key] = tuple(provider_set_ids)
    return provider_set_ids_by_npi_key


def _validate_v4_pattern_ranked_memberships(
    selected_occurrences: tuple[tuple[int, int], ...],
    prefix_rows: Sequence[Mapping[str, Any]],
    provider_set_ids_by_npi_key: Mapping[int, tuple[str, ...]],
    provider_set_id_by_key: Mapping[int, str],
) -> None:
    """Require completion to retain every provider-set ranking witness."""

    for row_index, npi_key in selected_occurrences:
        witness_provider_set_key = int(prefix_rows[row_index]["_ptg_provider_set_key"])
        witness_provider_set_id = provider_set_id_by_key.get(witness_provider_set_key)
        if witness_provider_set_id is None or witness_provider_set_id not in provider_set_ids_by_npi_key.get(
            npi_key, ()
        ):
            raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy completion lost a ranked membership")

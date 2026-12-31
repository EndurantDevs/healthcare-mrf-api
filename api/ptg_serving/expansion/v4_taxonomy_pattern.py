# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 pattern-backed inferred-taxonomy provider expansion."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import (
    dataclass,
    field,
)
from typing import Any

from api.ptg2_db_serving_v3_pages import PTG2_SERVING_BINARY_V3_PAGE_ROWS
from api.ptg2_db_sidecars import ForwardReadBudget
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_shared_blocks import PTG2SharedBlockError
from api.ptg2_types import (
    PTG2ServingTables,
    _V4PatternCompletionRequest,
    _V4PatternContext,
    _V4PatternPrefix,
    _V4PatternTaxonomyRequest,
)
from api.ptg2_v4_graph import (
    lookup_v4_relation_intersections,
    lookup_v4_relation_members,
    v4_graph_request_scope,
    v4_graph_taxonomy_projection_scope,
    v4_npi_values_for_keys,
)
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import PTG2_SCHEMA
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import (
    _v4_provider_expansion_request_caps,
    _v4_rate_scope_set_ids,
)
from api.ptg_serving.expansion.cache import (
    _provider_expansion_key,
    _ProviderExpansionKey,
    _ProviderExpansionSelection,
)
from api.ptg_serving.expansion.provider_rows import _selected_provider_rows_by_set
from api.ptg_serving.expansion.v4_taxonomy_shared import (
    _is_v4_rate_prefix_exhausted,
    _next_pattern_rate_window,
    _v4_pattern_candidate_prefix,
    _v4_selected_pattern_memberships,
    _validate_v4_pattern_ranked_memberships,
)
from api.ptg_serving.manifests.forward_rows import _merge_manifest_code_variant_rows
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _required_shared_snapshot_key,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _v4_pattern_completion_projection(
    session,
    *,
    snapshot_key: int,
    selected_npi_keys: tuple[int, ...],
    npi_keys_by_pattern: Mapping[int, tuple[int, ...]],
    max_members: int,
    schema_name: str = PTG2_SCHEMA,
) -> tuple[tuple[int, ...], dict[int, tuple[int, ...]]]:
    """Resolve every set reached by patterns of the selected provider NPIs."""

    selected_npi_key_set = frozenset(selected_npi_keys)
    selected_pattern_keys = tuple(
        sorted(
            pattern_key
            for pattern_key, pattern_npi_keys in npi_keys_by_pattern.items()
            if not selected_npi_key_set.isdisjoint(pattern_npi_keys)
        )
    )
    if not selected_pattern_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy selected candidate lost its pattern")
    try:
        provider_set_keys_by_pattern = await serving_override("lookup_v4_relation_members", lookup_v4_relation_members)(
            session,
            snapshot_key=snapshot_key,
            relation="pattern_sets",
            owner_keys=selected_pattern_keys,
            schema_name=schema_name,
            max_members=max_members,
        )
    except PTG2SharedBlockError as exc:
        if str(exc) != "PTG V4 graph selection exceeds max_members":
            raise
        raise PTG2OnlineWorkBudgetExceeded("retained_memberships") from exc
    if set(provider_set_keys_by_pattern) != set(selected_pattern_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy pattern-set projection is incomplete")
    pattern_keys_by_set: dict[int, list[int]] = defaultdict(list)
    for pattern_key in selected_pattern_keys:
        for provider_set_key in provider_set_keys_by_pattern[pattern_key]:
            pattern_keys_by_set[int(provider_set_key)].append(int(pattern_key))
    return (
        tuple(sorted(pattern_keys_by_set)),
        {provider_set_key: tuple(pattern_keys) for provider_set_key, pattern_keys in pattern_keys_by_set.items()},
    )


@dataclass
class _V4PatternPrefixState:
    """Mutable state for the bounded pattern rate-prefix loop."""

    rate_window: int
    serving_rows: list[dict[str, Any]] = field(default_factory=list)
    pattern_keys_by_set: dict[int, tuple[int, ...]] = field(default_factory=dict)
    selected_occurrences: tuple[tuple[int, int], ...] = ()
    is_candidate_prefix_exhausted: bool = False
    is_source_exhausted: bool = False


async def _v4_pattern_completion_rate_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _V4PatternCompletionRequest,
) -> list[dict[str, Any]]:
    """Read only exact-code rates reached by the selected patterns."""

    candidate_key_set = frozenset(request.candidate_provider_set_keys)
    if request.is_source_exhausted:
        return [
            serving_row
            for serving_row in request.prefix_rows
            if int(serving_row["_ptg_provider_set_key"]) in candidate_key_set
        ]
    remaining_occurrences = request.maximum_occurrences - len(request.prefix_rows)
    if remaining_occurrences < 0:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    completion_rows = await serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=request.candidate_provider_set_keys,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=remaining_occurrences + 1,
        offset=0,
        descending=request.descending,
        scan_budget=request.scan_budget,
        retained_row_count=len(request.prefix_rows),
    )
    if completion_rows is None:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy completion rows are unavailable")
    return completion_rows


async def _v4_pattern_completion_rows(
    session,
    serving_tables: PTG2ServingTables,
    request: _V4PatternCompletionRequest,
) -> tuple[list[dict[str, Any]], dict[int, str]]:
    """Read all exact-code rates belonging to selected provider patterns."""

    completion_rows = await serving_override("_v4_pattern_completion_rate_rows", _v4_pattern_completion_rate_rows)(
        session,
        serving_tables,
        request,
    )
    completion_work = (
        len(request.prefix_rows) if request.is_source_exhausted else len(request.prefix_rows) + len(completion_rows)
    )
    if completion_work > request.maximum_occurrences:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    provider_set_id_by_key = _v4_rate_scope_set_ids(
        completion_rows,
        request.candidate_provider_set_keys,
    )
    prefix_provider_set_keys = {int(prefix_row["_ptg_provider_set_key"]) for prefix_row in request.prefix_rows}
    if len(prefix_provider_set_keys | set(provider_set_id_by_key)) > request.maximum_code_sets:
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    return completion_rows, provider_set_id_by_key


def _v4_pattern_context(
    serving_tables: PTG2ServingTables,
    request: _V4PatternTaxonomyRequest,
) -> _V4PatternContext | None:
    """Validate one request and bind its immutable online-work limits."""

    normalized_target_count = max(int(request.target_count), 1)
    serving_override("_v4_provider_expansion_request_caps", _v4_provider_expansion_request_caps)(
        serving_tables,
        target_count=normalized_target_count,
    )
    maximum_occurrences = int(request.projection_rule.max_online_filtered_reverse_code_occurrences)
    if maximum_occurrences <= 0:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    declared_occurrences = sum(max(int(code_row.get("rate_count") or 0), 0) for code_row in request.code_rows)
    if declared_occurrences == 0:
        return None
    return _V4PatternContext(
        request=request,
        normalized_target_count=normalized_target_count,
        maximum_occurrences=maximum_occurrences,
        declared_occurrences=declared_occurrences,
        scan_budget=serving_override("ForwardReadBudget", ForwardReadBudget)(
            maximum_fragments=int(request.projection_rule.max_online_inferred_taxonomy_graph_pages),
            maximum_raw_payload_bytes=int(request.projection_rule.max_online_inferred_taxonomy_graph_bytes),
            maximum_row_capacity=maximum_occurrences + 1,
        ),
        pattern_keys=tuple(sorted(request.candidates.npi_keys_by_pattern)),
        snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )


async def _v4_pattern_update_candidates(
    session,
    context: _V4PatternContext,
    serving_rows: list[dict[str, Any]],
    pattern_keys_by_set: dict[int, tuple[int, ...]],
) -> None:
    """Load and validate candidate patterns for newly reached rate sets."""

    provider_set_keys = tuple(sorted(_v4_rate_scope_set_ids(serving_rows, None)))
    if len(provider_set_keys) > int(context.request.projection_rule.max_online_filtered_reverse_code_sets):
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    new_provider_set_keys = tuple(
        provider_set_key for provider_set_key in provider_set_keys if provider_set_key not in pattern_keys_by_set
    )
    if not new_provider_set_keys:
        return
    new_pattern_keys_by_set = await serving_override(
        "lookup_v4_relation_intersections", lookup_v4_relation_intersections
    )(
        session,
        snapshot_key=context.snapshot_key,
        relation="set_patterns",
        owner_keys=new_provider_set_keys,
        allowed_member_keys=context.pattern_keys,
        schema_name=context.schema_name,
        max_members=None,
    )
    if set(new_pattern_keys_by_set) != set(new_provider_set_keys) or any(
        not set(set_pattern_keys).issubset(context.pattern_keys)
        for set_pattern_keys in new_pattern_keys_by_set.values()
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy set-pattern projection is incomplete")
    pattern_keys_by_set.update(new_pattern_keys_by_set)


async def _v4_pattern_read_window(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4PatternContext,
    state: _V4PatternPrefixState,
) -> None:
    """Read, authenticate, and rank one bounded pattern rate window."""

    request = context.request
    serving_rows = await serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=None,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=state.rate_window,
        offset=0,
        descending=request.descending,
        scan_budget=context.scan_budget,
    )
    if serving_rows is None:
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse rate rows are unavailable")
    state.serving_rows = serving_rows
    await _v4_pattern_update_candidates(
        session,
        context,
        serving_rows,
        state.pattern_keys_by_set,
    )
    (
        state.selected_occurrences,
        state.is_candidate_prefix_exhausted,
    ) = serving_override("_v4_pattern_candidate_prefix", _v4_pattern_candidate_prefix)(
        serving_rows,
        state.pattern_keys_by_set,
        request.candidates.npi_keys_by_pattern,
        target_count=context.normalized_target_count,
    )
    state.is_source_exhausted = _is_v4_rate_prefix_exhausted(
        request.code_rows,
        serving_rows,
        rate_window=state.rate_window,
    )


def _should_advance_v4_pattern_window(
    context: _V4PatternContext,
    state: _V4PatternPrefixState,
) -> bool:
    """Return completion or grow the next bounded rate window."""

    if len(state.selected_occurrences) >= context.normalized_target_count or state.is_source_exhausted:
        return False
    if state.rate_window >= context.maximum_occurrences:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    next_window = _next_pattern_rate_window(
        state.rate_window,
        target_count=context.normalized_target_count,
        distinct_count=len(state.selected_occurrences),
        declared_occurrences=context.declared_occurrences,
        maximum_occurrences=context.maximum_occurrences,
    )
    if next_window <= state.rate_window:
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy rate prefix did not make progress")
    state.serving_rows.clear()
    state.rate_window = next_window
    return True


async def _v4_pattern_ranked_prefix(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4PatternContext,
) -> _V4PatternPrefix:
    """Grow one authenticated prefix and resolve its selected patterns."""

    state = _V4PatternPrefixState(
        rate_window=min(
            context.maximum_occurrences,
            PTG2_SERVING_BINARY_V3_PAGE_ROWS,
            context.declared_occurrences,
        )
    )
    while True:
        await _v4_pattern_read_window(
            session,
            serving_tables,
            context,
            state,
        )
        if not _should_advance_v4_pattern_window(context, state):
            break
    selected_npi_keys = tuple(dict.fromkeys(npi_key for _row_index, npi_key in state.selected_occurrences))
    completion_provider_set_keys: tuple[int, ...] = ()
    completion_pattern_keys_by_set: dict[int, tuple[int, ...]] = {}
    if selected_npi_keys:
        (
            completion_provider_set_keys,
            completion_pattern_keys_by_set,
        ) = await _v4_pattern_completion_projection(
            session,
            snapshot_key=context.snapshot_key,
            selected_npi_keys=selected_npi_keys,
            npi_keys_by_pattern=(context.request.candidates.npi_keys_by_pattern),
            max_members=int(context.request.projection_rule.max_online_inferred_taxonomy_retained_memberships),
            schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
        )
    return _V4PatternPrefix(
        serving_rows=state.serving_rows,
        selected_occurrences=state.selected_occurrences,
        selected_npi_keys=selected_npi_keys,
        completion_provider_set_keys=completion_provider_set_keys,
        completion_pattern_keys_by_set=completion_pattern_keys_by_set,
        is_candidate_prefix_exhausted=state.is_candidate_prefix_exhausted,
        is_source_exhausted=state.is_source_exhausted,
    )


async def _v4_pattern_npi_identity(
    session,
    context: _V4PatternContext,
    prefix: _V4PatternPrefix,
) -> tuple[dict[int, int], dict[_ProviderExpansionKey, int]]:
    """Resolve selected dense NPIs and restore their exact response ranks."""

    npi_by_key = await serving_override("v4_npi_values_for_keys", v4_npi_values_for_keys)(
        session,
        snapshot_key=context.snapshot_key,
        npi_keys=prefix.selected_npi_keys,
        schema_name=context.schema_name,
    )
    if set(npi_by_key) != set(prefix.selected_npi_keys) or len(set(npi_by_key.values())) != len(
        prefix.selected_npi_keys
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy NPI dictionary is incomplete")
    rank_by_key = {
        _provider_expansion_key(
            prefix.serving_rows[row_index],
            npi=int(npi_by_key[npi_key]),
        ): rank
        for rank, (row_index, npi_key) in enumerate(prefix.selected_occurrences)
    }
    if len(rank_by_key) != len(prefix.selected_occurrences):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy dense ranking is not unique")
    return npi_by_key, rank_by_key


def _v4_pattern_retained_rows(
    completion_rows: list[dict[str, Any]],
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
) -> list[dict[str, Any]]:
    """Retain completion rates reached by at least one selected provider."""

    retained_provider_set_ids = {
        provider_set_id for provider_set_ids in provider_set_ids_by_npi.values() for provider_set_id in provider_set_ids
    }
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    return [
        serving_row
        for serving_row in completion_rows
        if manifest_id_fn(serving_row.get("provider_set_global_id_128")) in retained_provider_set_ids
    ]


def _v4_pattern_memberships(
    context: _V4PatternContext,
    prefix: _V4PatternPrefix,
    provider_set_id_by_key: Mapping[int, str],
) -> dict[int, tuple[str, ...]]:
    """Resolve and authenticate selected pattern memberships."""

    memberships_by_npi_key = _v4_selected_pattern_memberships(
        prefix.selected_npi_keys,
        context.request.candidates.npi_keys_by_pattern,
        {
            provider_set_key: prefix.completion_pattern_keys_by_set[provider_set_key]
            for provider_set_key in provider_set_id_by_key
        },
        provider_set_id_by_key,
        max_members=int(context.request.projection_rule.max_online_inferred_taxonomy_retained_memberships),
    )
    _validate_v4_pattern_ranked_memberships(
        prefix.selected_occurrences,
        prefix.serving_rows,
        memberships_by_npi_key,
        provider_set_id_by_key,
    )
    return memberships_by_npi_key


async def _v4_pattern_completion(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4PatternContext,
    prefix: _V4PatternPrefix,
    npi_by_key: Mapping[int, int],
) -> tuple[list[dict[str, Any]], tuple[int, ...], dict[int, tuple[str, ...]]]:
    """Complete exact rate memberships for the selected dense NPIs."""

    request = context.request
    completion_rows, provider_set_id_by_key = await serving_override(
        "_v4_pattern_completion_rows", _v4_pattern_completion_rows
    )(
        session,
        serving_tables,
        _V4PatternCompletionRequest(
            code_rows=request.code_rows,
            prefix_rows=prefix.serving_rows,
            candidate_provider_set_keys=(prefix.completion_provider_set_keys),
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            descending=request.descending,
            is_source_exhausted=prefix.is_source_exhausted,
            maximum_occurrences=context.maximum_occurrences,
            maximum_code_sets=int(request.projection_rule.max_online_filtered_reverse_code_sets),
            scan_budget=context.scan_budget,
        ),
    )
    memberships_by_npi_key = _v4_pattern_memberships(
        context,
        prefix,
        provider_set_id_by_key,
    )
    selected_npis = tuple(int(npi_by_key[npi_key]) for npi_key in prefix.selected_npi_keys)
    provider_set_ids_by_npi = {
        int(npi_by_key[npi_key]): memberships_by_npi_key[npi_key] for npi_key in prefix.selected_npi_keys
    }
    return (
        _v4_pattern_retained_rows(
            completion_rows,
            provider_set_ids_by_npi,
        ),
        selected_npis,
        provider_set_ids_by_npi,
    )


async def _v4_pattern_selection(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4PatternContext,
    prefix: _V4PatternPrefix,
) -> _ProviderExpansionSelection:
    """Materialize one completed pattern-prefix provider selection."""

    npi_by_key, rank_by_key = await _v4_pattern_npi_identity(
        session,
        context,
        prefix,
    )
    completion_rows, selected_npis, provider_set_ids_by_npi = await _v4_pattern_completion(
        session,
        serving_tables,
        context,
        prefix,
        npi_by_key,
    )
    providers_by_set = await serving_override("_selected_provider_rows_by_set", _selected_provider_rows_by_set)(
        session,
        serving_tables,
        npis=selected_npis,
        provider_set_ids_by_npi=provider_set_ids_by_npi,
        args=context.request.args,
        snapshot_id=context.request.snapshot_id,
    )
    if providers_by_set is None:
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse provider enrichment is unavailable")
    return _ProviderExpansionSelection(
        row_data=completion_rows,
        providers_by_set=providers_by_set,
        rank_by_key=rank_by_key,
        exhausted=(prefix.is_source_exhausted and prefix.is_candidate_prefix_exhausted),
    )


async def _select_v4_pattern_taxonomy_expansion(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> _ProviderExpansionSelection:
    """Serve one exact pattern quotient with bounded, target-first work."""

    context = _v4_pattern_context(
        serving_tables,
        _V4PatternTaxonomyRequest(**request_options),
    )
    if context is None:
        return _ProviderExpansionSelection([], {}, {}, True)
    request = context.request
    with (
        v4_graph_request_scope(),
        serving_override("v4_graph_taxonomy_projection_scope", v4_graph_taxonomy_projection_scope)(
            maximum_members=int(request.projection_rule.max_online_candidate_pattern_projection_members),
            maximum_pages=int(request.projection_rule.max_online_inferred_taxonomy_graph_pages),
            maximum_bytes=int(request.projection_rule.max_online_inferred_taxonomy_graph_bytes),
            maximum_batches=int(request.projection_rule.max_online_inferred_taxonomy_graph_batches),
        ),
    ):
        prefix = await _v4_pattern_ranked_prefix(
            session,
            serving_tables,
            context,
        )
    if not prefix.selected_occurrences:
        return _ProviderExpansionSelection(
            [],
            {},
            {},
            prefix.is_source_exhausted and prefix.is_candidate_prefix_exhausted,
        )
    return await _v4_pattern_selection(
        session,
        serving_tables,
        context,
        prefix,
    )


_select_v4_pattern_inferred_taxonomy_provider_expansion = _select_v4_pattern_taxonomy_expansion

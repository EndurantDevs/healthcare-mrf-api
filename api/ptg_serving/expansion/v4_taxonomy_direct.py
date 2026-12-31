# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 direct-relation inferred-taxonomy provider expansion."""

from __future__ import annotations

from typing import Any

from api.ptg2_db_serving_v3_pages import PTG2_SERVING_BINARY_V3_PAGE_ROWS
from api.ptg2_db_sidecars import ForwardReadBudget
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_types import (
    PTG2ServingTables,
    _V4DirectContext,
    _V4DirectPrefix,
    _V4DirectResolved,
    _V4PatternCompletionRequest,
    _V4TaxonomyRequest,
)
from api.ptg2_v4_graph import (
    v4_graph_request_scope,
    v4_graph_taxonomy_projection_scope,
    v4_npi_values_for_keys,
)
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import (
    _v4_direct_io_multiplier,
    _v4_provider_expansion_request_caps,
    _v4_rate_scope_set_ids,
)
from api.ptg_serving.expansion.cache import (
    _provider_expansion_key,
    _ProviderExpansionSelection,
)
from api.ptg_serving.expansion.provider_rows import _selected_provider_rows_by_set
from api.ptg_serving.expansion.v4_taxonomy_pattern import (
    _select_v4_pattern_taxonomy_expansion,
    _v4_pattern_completion_rows,
)
from api.ptg_serving.expansion.v4_taxonomy_shared import (
    _is_v4_rate_prefix_exhausted,
    _next_v4_taxonomy_rate_window,
    _v4_direct_candidate_prefix,
    _v4_direct_merge_fallback,
    _v4_direct_npi_memberships,
    _v4_direct_ordered_set_prefixes,
    _v4_direct_prefix_fallback_keys,
    _v4_direct_set_candidates,
    _v4_direct_set_ids,
    _validate_v4_direct_ranked_memberships,
    _validate_v4_inferred_taxonomy_candidates,
)
from api.ptg_serving.manifests.forward_rows import _merge_manifest_code_variant_rows
from api.ptg_serving.manifests.scope import (
    _payload_schema,
    _required_shared_snapshot_key,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError
from process.ptg_parts.ptg2_v4_taxonomy_candidates import load_v4_inferred_taxonomy_candidates


def _v4_direct_context(
    serving_tables: PTG2ServingTables,
    request: _V4TaxonomyRequest,
    candidates: Any,
) -> _V4DirectContext:
    maximum_occurrences = int(request.projection_rule.max_online_filtered_reverse_code_occurrences)
    if maximum_occurrences <= 0:
        raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
    declared_occurrences = sum(max(int(code_row.get("rate_count") or 0), 0) for code_row in request.code_rows)
    scan_budget = serving_override("ForwardReadBudget", ForwardReadBudget)(
        maximum_fragments=int(request.projection_rule.max_online_inferred_taxonomy_graph_pages),
        maximum_raw_payload_bytes=int(request.projection_rule.max_online_inferred_taxonomy_graph_bytes),
        maximum_row_capacity=maximum_occurrences + 1,
    )
    return _V4DirectContext(
        request=request,
        candidates=candidates,
        snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        maximum_occurrences=maximum_occurrences,
        maximum_code_sets=int(request.projection_rule.max_online_filtered_reverse_code_sets),
        declared_occurrences=declared_occurrences,
        scan_budget=scan_budget,
        candidate_npi_keys=tuple(sorted(candidates.npi_keys)),
    )


async def _v4_direct_read_window(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
    rate_window: int,
    candidate_npi_keys_by_set: dict[int, tuple[int, ...]],
) -> _V4DirectPrefix:
    """Read, authenticate, and rank one bounded direct-layout rate prefix."""

    request = context.request
    serving_rows = await serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=None,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=rate_window,
        offset=0,
        descending=request.descending,
        scan_budget=context.scan_budget,
    )
    if serving_rows is None:
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse rate rows are unavailable")
    await _v4_direct_update_candidates(
        session,
        serving_tables,
        context,
        serving_rows,
        candidate_npi_keys_by_set,
    )
    selected_occurrences, is_candidate_prefix_exhausted = _v4_direct_candidate_prefix(
        serving_rows,
        candidate_npi_keys_by_set,
        target_count=max(int(request.target_count), 1),
    )
    return _V4DirectPrefix(
        serving_rows=serving_rows,
        selected_occurrences=selected_occurrences,
        is_candidate_prefix_exhausted=is_candidate_prefix_exhausted,
        is_source_exhausted=_is_v4_rate_prefix_exhausted(
            request.code_rows,
            serving_rows,
            rate_window=rate_window,
        ),
    )


async def _v4_direct_update_candidates(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
    serving_rows: list[dict[str, Any]],
    candidate_npi_keys_by_set: dict[int, tuple[int, ...]],
) -> None:
    """Project only newly visited rate sets into the sealed candidate scope."""

    provider_set_id_by_key = _v4_rate_scope_set_ids(serving_rows, None)
    provider_set_keys = tuple(sorted(provider_set_id_by_key))
    if len(provider_set_keys) > context.maximum_code_sets:
        raise PTG2OnlineWorkBudgetExceeded("code_sets")
    known_exact_set_keys = frozenset(candidate_npi_keys_by_set)
    new_provider_set_keys = tuple(
        provider_set_key for provider_set_key in provider_set_keys if provider_set_key not in known_exact_set_keys
    )
    if not new_provider_set_keys:
        return
    new_provider_set_id_by_key = {
        provider_set_key: provider_set_id_by_key[provider_set_key] for provider_set_key in new_provider_set_keys
    }
    prefix_by_set = await serving_override("_v4_direct_ordered_set_prefixes", _v4_direct_ordered_set_prefixes)(
        session,
        serving_tables,
        serving_rows,
        new_provider_set_id_by_key,
        context.candidate_npi_keys,
    )
    candidate_npi_keys_by_set.update(
        {
            provider_set_key: prefix_evidence.candidate_npi_keys
            for provider_set_key, prefix_evidence in prefix_by_set.items()
        }
    )
    fallback_set_keys = _v4_direct_prefix_fallback_keys(
        serving_rows,
        known_exact_set_keys,
        candidate_npi_keys_by_set,
        prefix_by_set,
        target_count=context.request.target_count,
    )
    if fallback_set_keys:
        exact_candidates_by_set = await serving_override("_v4_direct_set_candidates", _v4_direct_set_candidates)(
            session,
            snapshot_key=context.snapshot_key,
            provider_set_keys=fallback_set_keys,
            candidate_npi_keys=context.candidate_npi_keys,
            schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
        )
        candidate_npi_keys_by_set.update(
            _v4_direct_merge_fallback(
                prefix_by_set,
                exact_candidates_by_set,
            )
        )


async def _v4_direct_ranked_prefix(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
) -> _V4DirectPrefix:
    target_count = max(int(context.request.target_count), 1)
    rate_window = min(
        context.maximum_occurrences,
        PTG2_SERVING_BINARY_V3_PAGE_ROWS,
        context.declared_occurrences,
    )
    candidate_npi_keys_by_set: dict[int, tuple[int, ...]] = {}
    while True:
        prefix = await serving_override("_v4_direct_read_window", _v4_direct_read_window)(
            session,
            serving_tables,
            context,
            rate_window,
            candidate_npi_keys_by_set,
        )
        if len(prefix.selected_occurrences) >= target_count or prefix.is_source_exhausted:
            return prefix
        if rate_window >= context.maximum_occurrences:
            raise PTG2OnlineWorkBudgetExceeded("code_occurrences")
        next_window = _next_v4_taxonomy_rate_window(
            rate_window,
            target_count=target_count,
            distinct_count=len(prefix.selected_occurrences),
            declared_occurrences=context.declared_occurrences,
            maximum_occurrences=context.maximum_occurrences,
        )
        if next_window <= rate_window:
            raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy rate prefix did not make progress")
        prefix.serving_rows.clear()
        rate_window = next_window


async def _v4_direct_resolve_prefix(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
    prefix: _V4DirectPrefix,
) -> _V4DirectResolved:
    selected_npi_keys = tuple(dict.fromkeys(npi_key for _row_index, npi_key in prefix.selected_occurrences))
    npi_by_key = await serving_override("v4_npi_values_for_keys", v4_npi_values_for_keys)(
        session,
        snapshot_key=context.snapshot_key,
        npi_keys=selected_npi_keys,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if set(npi_by_key) != set(selected_npi_keys) or len(set(npi_by_key.values())) != len(selected_npi_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy NPI dictionary is incomplete")
    selected_npis = tuple(int(npi_by_key[npi_key]) for npi_key in selected_npi_keys)
    provider_set_keys_by_npi = await serving_override("_v4_direct_npi_memberships", _v4_direct_npi_memberships)(
        session,
        serving_tables,
        selected_npis,
        max_members=int(context.request.projection_rule.max_online_inferred_taxonomy_retained_memberships),
    )
    return _V4DirectResolved(
        prefix=prefix,
        selected_npi_keys=selected_npi_keys,
        selected_npis=selected_npis,
        npi_by_key=npi_by_key,
        provider_set_keys_by_npi=provider_set_keys_by_npi,
    )


def _v4_direct_rank_by_key(
    resolved: _V4DirectResolved,
) -> dict[tuple[Any, ...], int]:
    rank_by_key = {
        _provider_expansion_key(
            resolved.prefix.serving_rows[row_index],
            npi=int(resolved.npi_by_key[npi_key]),
        ): rank
        for rank, (row_index, npi_key) in enumerate(resolved.prefix.selected_occurrences)
    }
    if len(rank_by_key) != len(resolved.prefix.selected_occurrences):
        raise PTG2ManifestArtifactError("PTG2 V4 inferred-taxonomy dense ranking is not unique")
    return rank_by_key


async def _v4_direct_completion(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
    resolved: _V4DirectResolved,
) -> tuple[list[dict[str, Any]], dict[int, tuple[str, ...]]]:
    """Complete exact-code rates and memberships for selected providers only."""

    completion_provider_set_keys = tuple(
        sorted(
            {
                int(provider_set_key)
                for provider_set_keys in (resolved.provider_set_keys_by_npi.values())
                for provider_set_key in provider_set_keys
            }
        )
    )
    request = context.request
    completion_rows, provider_set_id_by_key = await serving_override(
        "_v4_pattern_completion_rows", _v4_pattern_completion_rows
    )(
        session,
        serving_tables,
        _V4PatternCompletionRequest(
            code_rows=request.code_rows,
            prefix_rows=resolved.prefix.serving_rows,
            candidate_provider_set_keys=completion_provider_set_keys,
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            descending=request.descending,
            is_source_exhausted=resolved.prefix.is_source_exhausted,
            maximum_occurrences=context.maximum_occurrences,
            maximum_code_sets=context.maximum_code_sets,
            scan_budget=context.scan_budget,
        ),
    )
    provider_set_ids_by_npi = _v4_direct_set_ids(
        resolved.selected_npis,
        resolved.provider_set_keys_by_npi,
        provider_set_id_by_key,
    )
    _validate_v4_direct_ranked_memberships(
        resolved.prefix.selected_occurrences,
        resolved.prefix.serving_rows,
        resolved.npi_by_key,
        provider_set_ids_by_npi,
        provider_set_id_by_key,
    )
    retained_provider_set_ids = {
        provider_set_id for provider_set_ids in provider_set_ids_by_npi.values() for provider_set_id in provider_set_ids
    }
    return (
        _v4_direct_retained_rows(
            completion_rows,
            retained_provider_set_ids,
        ),
        provider_set_ids_by_npi,
    )


def _v4_direct_retained_rows(
    completion_rows: list[dict[str, Any]],
    retained_provider_set_ids: set[str],
) -> list[dict[str, Any]]:
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    return [
        serving_row
        for serving_row in completion_rows
        if manifest_id_fn(serving_row.get("provider_set_global_id_128")) in retained_provider_set_ids
    ]


def _v4_direct_projection_scope(
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
):
    """Apply a bounded physical-I/O compatibility cap for direct_v1 graphs."""

    rule = context.request.projection_rule
    physical_work_multiplier = _v4_direct_io_multiplier(serving_tables)
    return serving_override("v4_graph_taxonomy_projection_scope", v4_graph_taxonomy_projection_scope)(
        maximum_members=int(rule.max_online_candidate_pattern_projection_members),
        maximum_pages=int(rule.max_online_inferred_taxonomy_graph_pages) * physical_work_multiplier,
        maximum_bytes=int(rule.max_online_inferred_taxonomy_graph_bytes) * physical_work_multiplier,
        maximum_batches=int(rule.max_online_inferred_taxonomy_graph_batches),
    )


async def _v4_direct_selection(
    session,
    serving_tables: PTG2ServingTables,
    context: _V4DirectContext,
) -> _ProviderExpansionSelection:
    """Resolve and enrich one bounded direct-layout taxonomy result page."""

    request = context.request
    with (
        v4_graph_request_scope(),
        _v4_direct_projection_scope(serving_tables, context),
    ):
        prefix = await _v4_direct_ranked_prefix(
            session,
            serving_tables,
            context,
        )
        if not prefix.selected_occurrences:
            return _ProviderExpansionSelection([], {}, {}, True)
        resolved = await _v4_direct_resolve_prefix(
            session,
            serving_tables,
            context,
            prefix,
        )
    completion_rows, provider_set_ids_by_npi = await _v4_direct_completion(
        session,
        serving_tables,
        context,
        resolved,
    )
    providers_by_set = await serving_override("_selected_provider_rows_by_set", _selected_provider_rows_by_set)(
        session,
        serving_tables,
        npis=resolved.selected_npis,
        provider_set_ids_by_npi=provider_set_ids_by_npi,
        args=request.args,
        snapshot_id=request.snapshot_id,
    )
    if providers_by_set is None:
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse provider enrichment is unavailable")
    return _ProviderExpansionSelection(
        row_data=completion_rows,
        providers_by_set=providers_by_set,
        rank_by_key=_v4_direct_rank_by_key(resolved),
        exhausted=(prefix.is_source_exhausted and prefix.is_candidate_prefix_exhausted),
    )


async def _select_v4_taxonomy_expansion(
    session,
    serving_tables: PTG2ServingTables,
    **request_options: Any,
) -> _ProviderExpansionSelection:
    """Serve one inferred-only CPT page through exact scoped reverse edges."""

    request = _V4TaxonomyRequest(**request_options)
    serving_override("_v4_provider_expansion_request_caps", _v4_provider_expansion_request_caps)(
        serving_tables,
        target_count=max(int(request.target_count), 1),
    )
    snapshot_key = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables)
    candidates = await serving_override("load_v4_inferred_taxonomy_candidates", load_v4_inferred_taxonomy_candidates)(
        session,
        snapshot_key=snapshot_key,
        rule_digest=request.projection_rule.rule_digest,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
        projection_manifest=request.projection_manifest,
    )
    _validate_v4_inferred_taxonomy_candidates(
        candidates,
        request.projection_rule,
    )
    if candidates.representation == "pattern_v1":
        return await serving_override("_select_v4_pattern_taxonomy_expansion", _select_v4_pattern_taxonomy_expansion)(
            session,
            serving_tables,
            code_rows=request.code_rows,
            args=request.args,
            snapshot_id=request.snapshot_id,
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            target_count=max(int(request.target_count), 1),
            descending=request.descending,
            projection_rule=request.projection_rule,
            candidates=candidates,
        )
    context = _v4_direct_context(serving_tables, request, candidates)
    if context.declared_occurrences == 0 or not context.candidate_npi_keys:
        return _ProviderExpansionSelection([], {}, {}, True)
    return await _v4_direct_selection(session, serving_tables, context)


_select_v4_inferred_taxonomy_provider_expansion = _select_v4_taxonomy_expansion

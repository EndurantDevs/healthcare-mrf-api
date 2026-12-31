# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Incremental V4 cost-ordered provider expansion state and page consumption."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import (
    dataclass,
    field,
)
from typing import Any

from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.compat import serving_override
from api.ptg_serving.expansion.budgets import (
    _rate_row_provider_count,
    _v4_provider_expansion_request_caps,
    _V4ProviderExpansionBudget,
)
from api.ptg_serving.expansion.cache import (
    _provider_expansion_key,
    _ProviderExpansionKey,
    _ProviderExpansionSelection,
)
from api.ptg_serving.expansion.provider_rows import _selected_provider_rows_by_set
from api.ptg_serving.manifests.forward_rows import _merge_manifest_code_variant_rows
from api.ptg_serving.manifests.scope import _provider_set_ids_for_keys
from api.ptg_serving.v4_graph.lookups import _provider_npis_for_sets
from api.ptg_serving.v4_graph.projection import _shared_forward_entries_for_code_rows
from api.ptg_serving.v4_graph.traversal import _v4_sets_by_npi
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


@dataclass
class _IncrementalProviderExpansionState:
    """Ordered distinct provider keys proven by an incremental rate prefix."""

    target_count: int
    row_data: list[dict[str, Any]] = field(default_factory=list)
    npis_by_set: dict[str, tuple[int, ...]] = field(default_factory=dict)
    rank_by_key: dict[_ProviderExpansionKey, int] = field(default_factory=dict)
    selected_npis: dict[int, None] = field(default_factory=dict)
    selected_provider_set_ids: dict[str, None] = field(default_factory=dict)
    manifest_id_fn: Any = field(default_factory=lambda: serving_override("_ptg2_manifest_id", _ptg2_manifest_id))

    @property
    def is_full(self) -> bool:
        """Return true once the requested ordered distinct prefix is proven."""

        return len(self.rank_by_key) >= self.target_count

    def provider_set_id(self, serving_row: Mapping[str, Any]) -> str:
        """Read the authenticated provider-set identity for one rate row."""

        provider_set_id = self.manifest_id_fn(serving_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 strict V3 rate is missing its provider-set identity")
        return provider_set_id

    def append_rate_row(self, serving_row: dict[str, Any]) -> None:
        """Append one ordered row and any new provider expansion keys it proves."""

        provider_set_id = self.provider_set_id(serving_row)
        if provider_set_id not in self.npis_by_set:
            raise PTG2ManifestArtifactError("PTG2 V4 provider expansion used an unvisited provider set")
        self.row_data.append(serving_row)
        provider_npis = self.npis_by_set[provider_set_id]
        candidates: tuple[int | None, ...] = provider_npis or (None,)
        for npi in candidates:
            expansion_key = _provider_expansion_key(serving_row, npi=npi)
            if expansion_key in self.rank_by_key:
                continue
            self.rank_by_key[expansion_key] = len(self.rank_by_key)
            self.selected_provider_set_ids[provider_set_id] = None
            if npi is not None:
                self.selected_npis[int(npi)] = None
            if self.is_full:
                break


def _incremental_provider_set_ids_by_npi(
    state: _IncrementalProviderExpansionState,
) -> dict[int, tuple[str, ...]]:
    """Invert only memoized visited sets for selected provider NPIs."""

    return {
        npi: tuple(
            provider_set_id for provider_set_id, provider_npis in state.npis_by_set.items() if npi in provider_npis
        )
        for npi in state.selected_npis
    }


@dataclass(frozen=True)
class _IncrementalProviderExpansionRequest:
    """Immutable ordered-rate inputs for one V4 expansion proof."""

    code_rows: list[Mapping[str, Any]]
    args: Mapping[str, Any]
    snapshot_id: str
    source_trace_set_hash: str | None
    network_names: list[str]
    target_count: int
    descending: bool
    declared_rate_count: int


@dataclass(frozen=True)
class _IncrementalProviderCompletionScope:
    """Exact selected-NPI memberships and rate work for one CPT scope."""

    provider_set_ids_by_npi: dict[int, tuple[str, ...]]
    provider_set_keys: frozenset[int]
    rate_row_count: int


def _incremental_selected_provider_set_keys(
    state: _IncrementalProviderExpansionState,
) -> dict[str, int]:
    """Recover authenticated dense keys for selected NPI-free rank rows."""

    provider_set_key_by_id: dict[str, int] = {}
    for serving_row in state.row_data:
        provider_set_id = state.provider_set_id(serving_row)
        if provider_set_id not in state.selected_provider_set_ids:
            continue
        raw_provider_set_key = serving_row.get("_ptg_provider_set_key")
        if isinstance(raw_provider_set_key, bool):
            raise PTG2ManifestArtifactError("PTG2 V4 completion row has an invalid provider-set key")
        if raw_provider_set_key is None:
            raise PTG2ManifestArtifactError("PTG2 V4 completion row is missing its provider-set key")
        try:
            provider_set_key = int(raw_provider_set_key)
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 completion row is missing its provider-set key") from exc
        existing_key = provider_set_key_by_id.setdefault(
            provider_set_id,
            provider_set_key,
        )
        if existing_key != provider_set_key:
            raise PTG2ManifestArtifactError("PTG2 V4 completion rows disagree on provider-set identity")
    if set(provider_set_key_by_id) != set(state.selected_provider_set_ids):
        raise PTG2ManifestArtifactError("PTG2 V4 completion is missing a selected provider-set key")
    return provider_set_key_by_id


def _incremental_code_scope_provider_set_keys(
    code_scope_entries: Iterable[Any],
) -> tuple[int, ...]:
    """Validate compact CPT entries while retaining occurrence cardinality."""

    provider_set_keys: list[int] = []
    for code_scope_entry in code_scope_entries:
        raw_provider_set_key = getattr(
            code_scope_entry,
            "provider_set_key",
            None,
        )
        if isinstance(raw_provider_set_key, bool):
            raise PTG2ManifestArtifactError("PTG2 V4 compact code scope has an invalid provider-set key")
        if raw_provider_set_key is None:
            raise PTG2ManifestArtifactError("PTG2 V4 compact code scope is missing a provider-set key")
        try:
            provider_set_keys.append(int(raw_provider_set_key))
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 compact code scope is missing a provider-set key") from exc
    if not provider_set_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 code scope is missing its provider sets")
    return tuple(provider_set_keys)


def _validate_incremental_completion_memberships(
    state: _IncrementalProviderExpansionState,
    provider_set_ids_by_npi: Mapping[int, tuple[str, ...]],
) -> None:
    """Require scoped reverse membership to include every ranked witness."""

    visited_provider_set_ids_by_npi = _incremental_provider_set_ids_by_npi(state)
    if any(
        not set(visited_provider_set_ids).issubset(provider_set_ids_by_npi.get(npi, ()))
        for npi, visited_provider_set_ids in (visited_provider_set_ids_by_npi.items())
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 scoped NPI completion is missing a ranked membership")


async def _incremental_completion_keys_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    state: _IncrementalProviderExpansionState,
    allowed_provider_set_keys: frozenset[int],
    budget: _V4ProviderExpansionBudget,
) -> dict[int, tuple[int, ...]]:
    """Intersect selected NPI memberships with the exact compact CPT scope."""

    budget.require_graph_batch_capacity()
    selected_npis = tuple(state.selected_npis)
    provider_set_keys_by_npi = await serving_override("_v4_sets_by_npi", _v4_sets_by_npi)(
        session,
        serving_tables,
        selected_npis,
        allowed_provider_set_keys=allowed_provider_set_keys,
    )
    normalized_keys_by_npi = {
        npi: tuple(int(provider_set_key) for provider_set_key in provider_set_keys_by_npi.get(npi, ()))
        for npi in selected_npis
    }
    if any(
        not set(provider_set_keys).issubset(allowed_provider_set_keys)
        for provider_set_keys in normalized_keys_by_npi.values()
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 scoped NPI completion escaped its CPT provider sets")
    return normalized_keys_by_npi


async def _incremental_completion_ids_by_npi(
    session,
    serving_tables: PTG2ServingTables,
    state: _IncrementalProviderExpansionState,
    provider_set_keys_by_npi: Mapping[int, tuple[int, ...]],
) -> tuple[dict[int, tuple[str, ...]], dict[int, str]]:
    """Map scoped dense memberships to authenticated provider-set IDs."""

    referenced_provider_set_keys = {
        provider_set_key
        for provider_set_keys in provider_set_keys_by_npi.values()
        for provider_set_key in provider_set_keys
    }
    provider_set_id_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
        session,
        serving_tables,
        referenced_provider_set_keys,
    )
    if set(provider_set_id_by_key) != referenced_provider_set_keys:
        raise PTG2ManifestArtifactError("PTG2 V4 graph references a missing provider-set dictionary key")
    provider_set_ids_by_npi = {
        npi: tuple(
            provider_set_id_by_key[provider_set_key] for provider_set_key in provider_set_keys_by_npi.get(npi, ())
        )
        for npi in state.selected_npis
    }
    _validate_incremental_completion_memberships(
        state,
        provider_set_ids_by_npi,
    )
    return provider_set_ids_by_npi, provider_set_id_by_key


def _incremental_completion_set_union(
    state: _IncrementalProviderExpansionState,
    provider_set_id_by_key: Mapping[int, str],
    allowed_provider_set_keys: frozenset[int],
) -> tuple[frozenset[int], dict[int, str]]:
    """Add selected NPI-free rank sets to the reverse membership union."""

    selected_provider_set_key_by_id = _incremental_selected_provider_set_keys(state)
    completion_provider_set_keys = frozenset(
        set(provider_set_id_by_key) | set(selected_provider_set_key_by_id.values())
    )
    if not completion_provider_set_keys.issubset(allowed_provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 selected provider set is absent from its CPT code scope")
    completion_provider_set_id_by_key = dict(provider_set_id_by_key)
    for provider_set_id, provider_set_key in selected_provider_set_key_by_id.items():
        existing_provider_set_id = completion_provider_set_id_by_key.setdefault(
            provider_set_key,
            provider_set_id,
        )
        if existing_provider_set_id != provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 V4 completion provider-set identity is inconsistent")
    return completion_provider_set_keys, completion_provider_set_id_by_key


async def _resolve_incremental_provider_completion_scope(
    session,
    serving_tables: PTG2ServingTables,
    state: _IncrementalProviderExpansionState,
    request: _IncrementalProviderExpansionRequest,
    budget: _V4ProviderExpansionBudget,
) -> _IncrementalProviderCompletionScope:
    """Resolve selected NPIs only within the compact exact CPT set scope."""

    code_scope_entries = await serving_override(
        "_shared_forward_entries_for_code_rows", _shared_forward_entries_for_code_rows
    )(
        session,
        serving_tables,
        request.code_rows,
    )
    code_scope_provider_set_keys = _incremental_code_scope_provider_set_keys(code_scope_entries)
    allowed_provider_set_keys = frozenset(code_scope_provider_set_keys)
    provider_set_keys_by_npi = await _incremental_completion_keys_by_npi(
        session,
        serving_tables,
        state,
        allowed_provider_set_keys,
        budget,
    )
    provider_set_ids_by_npi, provider_set_id_by_key = await _incremental_completion_ids_by_npi(
        session,
        serving_tables,
        state,
        provider_set_keys_by_npi,
    )
    completion_provider_set_keys, completion_provider_set_id_by_key = _incremental_completion_set_union(
        state,
        provider_set_id_by_key,
        allowed_provider_set_keys,
    )
    budget.charge_completion_provider_sets(
        tuple(
            completion_provider_set_id_by_key[provider_set_key]
            for provider_set_key in sorted(completion_provider_set_keys)
        )
    )
    completion_rate_row_count = sum(
        provider_set_key in completion_provider_set_keys for provider_set_key in code_scope_provider_set_keys
    )
    if completion_rate_row_count <= 0:
        raise PTG2ManifestArtifactError("PTG2 V4 selected provider completion has no rate rows")
    budget.require_rate_capacity(completion_rate_row_count)
    return _IncrementalProviderCompletionScope(
        provider_set_ids_by_npi=provider_set_ids_by_npi,
        provider_set_keys=frozenset(completion_provider_set_keys),
        rate_row_count=completion_rate_row_count,
    )


async def _read_incremental_v4_completion_rows(
    session,
    serving_tables: PTG2ServingTables,
    *,
    request: _IncrementalProviderExpansionRequest,
    completion_scope: _IncrementalProviderCompletionScope,
    budget: _V4ProviderExpansionBudget,
) -> list[dict[str, Any]] | None:
    """Read the exact completion set through sealed-size physical pages."""

    completion_rows: list[dict[str, Any]] = []
    completion_offset = 0
    while completion_offset < completion_scope.rate_row_count:
        page_limit = min(
            budget.caps.rate_page_rows,
            completion_scope.rate_row_count - completion_offset,
        )
        page_rows = await serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)(
            session,
            serving_tables,
            code_rows=request.code_rows,
            provider_set_keys=completion_scope.provider_set_keys,
            source_trace_set_hash=request.source_trace_set_hash,
            network_names=request.network_names,
            limit=page_limit,
            offset=completion_offset,
            descending=request.descending,
        )
        if page_rows is None:
            return None
        if len(page_rows) != page_limit:
            raise PTG2ManifestArtifactError("PTG2 V4 selected provider completion is incomplete")
        budget.charge_rate_rows(len(page_rows))
        completion_rows.extend(page_rows)
        completion_offset += len(page_rows)
    return completion_rows


async def _materialize_incremental_provider_selection(
    session,
    serving_tables: PTG2ServingTables,
    state: _IncrementalProviderExpansionState,
    *,
    request: _IncrementalProviderExpansionRequest,
    budget: _V4ProviderExpansionBudget,
    exhausted: bool,
) -> _ProviderExpansionSelection | None:
    """Complete every selected NPI before materializing its merged rate item."""

    selected_npis = tuple(state.selected_npis)
    if selected_npis:
        completion_scope = await _resolve_incremental_provider_completion_scope(
            session,
            serving_tables,
            state,
            request,
            budget,
        )
        completion_rows = await _read_incremental_v4_completion_rows(
            session,
            serving_tables,
            request=request,
            completion_scope=completion_scope,
            budget=budget,
        )
        if completion_rows is None:
            return None
        providers_by_set = await serving_override("_selected_provider_rows_by_set", _selected_provider_rows_by_set)(
            session,
            serving_tables,
            npis=selected_npis,
            provider_set_ids_by_npi=(completion_scope.provider_set_ids_by_npi),
            args=request.args,
            snapshot_id=request.snapshot_id,
        )
        if providers_by_set is None:
            return None
    else:
        completion_rows = state.row_data
        providers_by_set = {}
    for provider_set_id in state.selected_provider_set_ids:
        providers_by_set.setdefault(provider_set_id, [])
    return _ProviderExpansionSelection(
        row_data=completion_rows,
        providers_by_set=providers_by_set,
        rank_by_key=state.rank_by_key,
        exhausted=exhausted and not state.is_full,
    )


async def _read_incremental_v4_rate_page(
    session,
    serving_tables: PTG2ServingTables,
    *,
    request: _IncrementalProviderExpansionRequest,
    rate_offset: int,
    budget: _V4ProviderExpansionBudget,
) -> tuple[bool, list[dict[str, Any]], bool]:
    """Read one sealed-size physical page and charge every returned rate row."""

    if budget.remaining_rate_rows <= 0:
        raise PTG2ManifestArtifactError(
            "PTG2 V4 hot provider expansion exceeded its rate-row cap; an explicit exact cold request is required"
        )
    page_limit = min(
        budget.caps.rate_page_rows,
        budget.remaining_rate_rows,
        request.declared_rate_count - rate_offset,
    )
    rate_rows = await serving_override("_merge_manifest_code_variant_rows", _merge_manifest_code_variant_rows)(
        session,
        serving_tables,
        code_rows=request.code_rows,
        provider_set_keys=None,
        source_trace_set_hash=request.source_trace_set_hash,
        network_names=request.network_names,
        limit=page_limit,
        offset=rate_offset,
        descending=request.descending,
    )
    if rate_rows is None:
        return False, [], False
    if len(rate_rows) > page_limit:
        raise PTG2ManifestArtifactError("PTG2 V4 incremental rate page exceeded its sealed row contract")
    budget.charge_rate_rows(len(rate_rows))
    return True, rate_rows, len(rate_rows) < page_limit


def _next_incremental_provider_set_batch(
    rate_rows: Sequence[dict[str, Any]],
    state: _IncrementalProviderExpansionState,
) -> tuple[str, ...]:
    """Select only sets mathematically needed to cover the remaining prefix."""

    remaining_results = state.target_count - len(state.rank_by_key)
    provider_set_ids: list[str] = []
    possible_result_count = 0
    for serving_row in rate_rows:
        provider_set_id = state.provider_set_id(serving_row)
        if provider_set_id in state.npis_by_set or provider_set_id in provider_set_ids:
            break
        provider_set_ids.append(provider_set_id)
        provider_count = _rate_row_provider_count(serving_row)
        possible_result_count += max(provider_count or 0, 1)
        if possible_result_count >= remaining_results:
            break
    return tuple(provider_set_ids)


def _validate_incremental_provider_set_prefixes(
    provider_set_ids: tuple[str, ...],
    rate_rows: Sequence[dict[str, Any]],
    npis_by_set: Mapping[str, tuple[int, ...]],
    state: _IncrementalProviderExpansionState,
) -> None:
    """Reject a provider prefix that exceeds its authenticated set count."""

    provider_count_by_id: dict[str, int] = {}
    for serving_row in rate_rows:
        provider_set_id = state.provider_set_id(serving_row)
        if provider_set_id not in provider_set_ids:
            continue
        provider_count = _rate_row_provider_count(serving_row)
        if provider_count is not None:
            existing_count = provider_count_by_id.setdefault(
                provider_set_id,
                provider_count,
            )
            if existing_count != provider_count:
                raise PTG2ManifestArtifactError("PTG2 V4 rate rows disagree on their provider-set count")
    if any(
        len(npis_by_set.get(provider_set_id, ())) != min(provider_count, state.target_count)
        for provider_set_id, provider_count in provider_count_by_id.items()
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 provider prefix disagrees with its authenticated provider count")
    if any(provider_set_id not in npis_by_set for provider_set_id in provider_count_by_id):
        raise PTG2ManifestArtifactError("PTG2 V4 provider prefix is missing an authenticated provider set")


async def _load_incremental_provider_set_batch(
    session,
    serving_tables: PTG2ServingTables,
    rate_rows: Sequence[dict[str, Any]],
    state: _IncrementalProviderExpansionState,
    budget: _V4ProviderExpansionBudget,
) -> None:
    """Load one necessary first-seen set batch through the bounded V4 graph."""

    provider_set_ids = _next_incremental_provider_set_batch(
        rate_rows,
        state,
    )
    budget.charge_provider_set_batch(provider_set_ids)
    npis_by_set = await serving_override("_provider_npis_for_sets", _provider_npis_for_sets)(
        session,
        serving_tables,
        provider_set_ids,
        limit_per_set=state.target_count,
    )
    normalized_npis_by_set = {
        provider_set_id: tuple(npis_by_set.get(provider_set_id, ())) for provider_set_id in provider_set_ids
    }
    _validate_incremental_provider_set_prefixes(
        provider_set_ids,
        rate_rows,
        normalized_npis_by_set,
        state,
    )
    state.npis_by_set.update(normalized_npis_by_set)


async def _consume_incremental_v4_rate_page(
    session,
    serving_tables: PTG2ServingTables,
    rate_rows: Sequence[dict[str, Any]],
    state: _IncrementalProviderExpansionState,
    budget: _V4ProviderExpansionBudget,
) -> None:
    """Consume a physical rate page while graph-loading only its needed sets."""

    rate_index = 0
    while rate_index < len(rate_rows) and not state.is_full:
        serving_row = rate_rows[rate_index]
        provider_set_id = state.provider_set_id(serving_row)
        if provider_set_id not in state.npis_by_set:
            await _load_incremental_provider_set_batch(
                session,
                serving_tables,
                rate_rows[rate_index:],
                state,
                budget,
            )
        state.append_rate_row(serving_row)
        rate_index += 1


async def _select_v4_provider_expansion(
    session,
    serving_tables: PTG2ServingTables,
    request: _IncrementalProviderExpansionRequest,
) -> _ProviderExpansionSelection | None:
    """Prove a V4 provider prefix from bounded physical rate pages."""

    normalized_target = max(int(request.target_count), 1)
    budget = _V4ProviderExpansionBudget(
        serving_override("_v4_provider_expansion_request_caps", _v4_provider_expansion_request_caps)(
            serving_tables,
            target_count=normalized_target,
        )
    )
    state = _IncrementalProviderExpansionState(normalized_target)
    rate_offset = 0
    is_source_exhausted = False
    while rate_offset < request.declared_rate_count and not state.is_full:
        is_supported, rate_rows, is_short_page = await serving_override(
            "_read_incremental_v4_rate_page", _read_incremental_v4_rate_page
        )(
            session,
            serving_tables,
            request=request,
            rate_offset=rate_offset,
            budget=budget,
        )
        if not is_supported:
            return None
        if not rate_rows:
            is_source_exhausted = True
            break
        await serving_override("_consume_incremental_v4_rate_page", _consume_incremental_v4_rate_page)(
            session,
            serving_tables,
            rate_rows,
            state,
            budget,
        )
        rate_offset += len(rate_rows)
        if is_short_page:
            is_source_exhausted = True
            break
    return await serving_override(
        "_materialize_incremental_provider_selection", _materialize_incremental_provider_selection
    )(
        session,
        serving_tables,
        state,
        request=request,
        budget=budget,
        exhausted=(is_source_exhausted or rate_offset >= request.declared_rate_count),
    )

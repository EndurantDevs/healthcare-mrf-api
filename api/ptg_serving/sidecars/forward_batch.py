# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Forward batch workspace budgeting, filter normalization, and fragment views."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
    Sized,
)
from dataclasses import dataclass
from typing import Any

from api.ptg2_candidate_audit_capacity import CandidateAuditDecodedRetentionBudget
from api.ptg2_shared_blocks import (
    PTG2SharedBlockError,
    dense_source_key_bits,
)
from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.forward_decode import (
    _normalized_source_filter,
    _ordered_forward_fragments,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_COORDINATE_MAP_RETAINED_BYTES,
    _FORWARD_COORDINATE_RETAINED_BYTES,
    _FORWARD_FILTER_MAP_ENTRY_RETAINED_BYTES,
    _FORWARD_OCCURRENCE_BATCH_FROZEN_CODE_RETAINED_BYTES,
    _FORWARD_OCCURRENCE_BATCH_FROZEN_ROW_RETAINED_BYTES,
    _FORWARD_OCCURRENCE_BATCH_MAP_RETAINED_BYTES,
    _FORWARD_OCCURRENCE_BATCH_MUTABLE_CODE_RETAINED_BYTES,
    _FORWARD_OCCURRENCE_BATCH_ROW_RETAINED_BYTES,
    _FORWARD_OCCURRENCE_WORKSPACE_RETAINED_BYTES,
    _FORWARD_PROVIDER_FILTER_COPY_RETAINED_BYTES,
    _FORWARD_REQUEST_BASE_RETAINED_BYTES,
    _FORWARD_REQUEST_CODE_RETAINED_BYTES,
    _FORWARD_SOURCE_FILTER_COPY_RETAINED_BYTES,
    _ForwardBatchFragmentView,
    _ForwardBatchOptions,
    _ForwardTemporaryRetention,
)
from api.ptg_serving.sidecars.shards import (
    _computed_forward_shard_keys,
    _discover_forward_shard_keys,
    _forward_provider_range_for_block,
    _normalized_code_key,
    _normalized_provider_set_filter,
    _normalized_provider_shard_span,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


def _budgeted_forward_input_length(value: Any, *, category: str) -> int:
    """Return a non-consuming size for one budgeted internal filter."""

    if not isinstance(value, Sized):
        raise PTG2ManifestArtifactError(f"PTG2 budgeted {category} must expose a bounded size")
    return len(value)


def _forward_filter_map_entry_count(options: _ForwardBatchOptions) -> int:
    """Count every supplied mapping entry retained during normalization."""

    return sum(
        len(filters_by_code)
        for filters_by_code in (
            options.provider_set_keys_by_code,
            options.source_keys_by_code,
        )
        if filters_by_code is not None
    )


def _forward_provider_filter_copy_count(
    options: _ForwardBatchOptions,
    code_count: int,
) -> int:
    """Count provider memberships copied into temporary forward indexes."""

    filters_by_code = options.provider_set_keys_by_code
    if filters_by_code is not None:
        provider_count = sum(
            _budgeted_forward_input_length(
                provider_keys,
                category="provider filter",
            )
            for provider_keys in filters_by_code.values()
        )
        return 2 * provider_count
    provider_keys = options.provider_set_keys
    if provider_keys is None:
        return 0
    provider_count = _budgeted_forward_input_length(
        provider_keys,
        category="provider filter",
    )
    return provider_count * (code_count + 1)


def _forward_source_filter_copy_count(options: _ForwardBatchOptions) -> int:
    """Count source memberships copied into normalized forward filters."""

    source_filters_by_code = options.source_keys_by_code
    if source_filters_by_code is None:
        return 0
    return sum(
        _budgeted_forward_input_length(
            source_keys,
            category="source filter",
        )
        for source_keys in source_filters_by_code.values()
    )


def _forward_occurrence_filter_count(options: _ForwardBatchOptions) -> int:
    """Count exact occurrence coordinates copied into forward workspaces."""

    occurrence_keys = options.occurrence_keys
    if occurrence_keys is None:
        return 0
    return _budgeted_forward_input_length(
        occurrence_keys,
        category="occurrence filter",
    )


def _claim_forward_request_workspace(
    temporary_retention: _ForwardTemporaryRetention,
    code_keys: tuple[int, ...],
    options: _ForwardBatchOptions,
) -> None:
    """Preclaim normalized filter, shard, and fanout-index allocations."""

    if temporary_retention.budget is None:
        return
    code_count = len(code_keys)
    temporary_retention.claim(
        _FORWARD_REQUEST_BASE_RETAINED_BYTES + code_count * _FORWARD_REQUEST_CODE_RETAINED_BYTES,
        category="the decoded forward request workspace",
    )
    temporary_retention.claim(
        _forward_filter_map_entry_count(options) * _FORWARD_FILTER_MAP_ENTRY_RETAINED_BYTES,
        category="decoded forward filter-map entries",
    )
    temporary_retention.claim(
        _forward_provider_filter_copy_count(options, code_count) * _FORWARD_PROVIDER_FILTER_COPY_RETAINED_BYTES,
        category="decoded forward provider-filter copies",
    )
    temporary_retention.claim(
        _forward_source_filter_copy_count(options) * _FORWARD_SOURCE_FILTER_COPY_RETAINED_BYTES,
        category="decoded forward source-filter copies",
    )
    temporary_retention.claim(
        _forward_occurrence_filter_count(options) * _FORWARD_OCCURRENCE_WORKSPACE_RETAINED_BYTES,
        category="decoded forward occurrence-filter workspace",
    )


def _normalized_batch_provider_filters(
    options: _ForwardBatchOptions,
    code_keys: tuple[int, ...],
) -> dict[int, tuple[int, ...]] | None:
    normalize_filter = sidecars_override("_normalized_provider_set_filter", _normalized_provider_set_filter)
    filters_by_code = options.provider_set_keys_by_code
    if filters_by_code is None:
        provider_filter = normalize_filter(options.provider_set_keys)
        if provider_filter is None:
            return None
        return {code_key: provider_filter for code_key in code_keys}
    if options.provider_set_keys is not None:
        raise PTG2ManifestArtifactError("PTG2 batch provider filters must use one filter mode")
    normalized_filters_by_code: dict[int, tuple[int, ...]] = {}
    for raw_code_key, provider_set_keys in filters_by_code.items():
        code_key = _normalized_code_key(raw_code_key)
        if code_key in normalized_filters_by_code:
            raise PTG2ManifestArtifactError("PTG2 batch provider filters contain a duplicate code key")
        normalized_filters_by_code[code_key] = normalize_filter(provider_set_keys) or ()
    if set(normalized_filters_by_code) != set(code_keys):
        raise PTG2ManifestArtifactError("PTG2 batch provider filters must cover exactly the requested codes")
    return normalized_filters_by_code


def _normalized_batch_source_filters(
    options: _ForwardBatchOptions,
    code_keys: tuple[int, ...],
) -> dict[int, frozenset[int]] | None:
    source_filters_by_code = options.source_keys_by_code
    if source_filters_by_code is None:
        return None
    if isinstance(options.source_count, bool):
        raise PTG2ManifestArtifactError("PTG2 batch source filter requires a valid source count")
    try:
        source_count = int(options.source_count)
        dense_source_key_bits(source_count)
    except (TypeError, ValueError, PTG2SharedBlockError) as exc:
        raise PTG2ManifestArtifactError("PTG2 batch source filter requires a valid source count") from exc
    normalized_filters_by_code: dict[int, frozenset[int]] = {}
    for raw_code_key, source_keys in source_filters_by_code.items():
        code_key = _normalized_code_key(raw_code_key)
        if code_key in normalized_filters_by_code:
            raise PTG2ManifestArtifactError("PTG2 batch source filters contain a duplicate code key")
        source_filter = _normalized_source_filter(source_keys, source_count)
        if not source_filter:
            raise PTG2ManifestArtifactError("PTG2 batch source filter must not be empty")
        normalized_filters_by_code[code_key] = source_filter
    if set(normalized_filters_by_code) != set(code_keys):
        raise PTG2ManifestArtifactError("PTG2 batch source filters must cover exactly the requested codes")
    return normalized_filters_by_code


def _normalized_batch_occurrence_filters(
    options: _ForwardBatchOptions,
    code_keys: tuple[int, ...],
) -> dict[int, frozenset[tuple[int, int]]] | None:
    """Normalize exact code/provider/source triples for one batch visit."""

    if options.occurrence_keys is None:
        return None
    if isinstance(options.source_count, bool):
        raise PTG2ManifestArtifactError("PTG2 batch occurrence filter requires a valid source count")
    try:
        source_count = int(options.source_count)
        dense_source_key_bits(source_count)
    except (TypeError, ValueError, PTG2SharedBlockError) as exc:
        raise PTG2ManifestArtifactError("PTG2 batch occurrence filter requires a valid source count") from exc
    normalized_filters_by_code: dict[int, set[tuple[int, int]]] = {code_key: set() for code_key in code_keys}
    normalize_filter = sidecars_override("_normalized_provider_set_filter", _normalized_provider_set_filter)
    for raw_occurrence_key in options.occurrence_keys:
        try:
            raw_code_key, raw_provider_set_key, raw_source_key = raw_occurrence_key
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 batch occurrence filter has an invalid coordinate") from exc
        code_key = _normalized_code_key(raw_code_key)
        if code_key not in normalized_filters_by_code:
            raise PTG2ManifestArtifactError("PTG2 batch occurrence filter contains an unexpected code key")
        provider_filter = normalize_filter((raw_provider_set_key,))
        source_filter = _normalized_source_filter((raw_source_key,), source_count)
        if not provider_filter or not source_filter:
            raise PTG2ManifestArtifactError("PTG2 batch occurrence filter must not be empty")
        normalized_filters_by_code[code_key].add((provider_filter[0], next(iter(source_filter))))
    if any(not occurrence_filter for occurrence_filter in normalized_filters_by_code.values()):
        raise PTG2ManifestArtifactError("PTG2 batch occurrence filters must cover exactly the requested codes")
    return {
        code_key: frozenset(occurrence_filter) for code_key, occurrence_filter in normalized_filters_by_code.items()
    }


async def _forward_batch_shards_and_filters(
    session: Any,
    options: _ForwardBatchOptions,
    code_keys: tuple[int, ...],
    filters_by_code: dict[int, tuple[int, ...]] | None,
    temporary_retention: _ForwardTemporaryRetention | None = None,
) -> tuple[
    dict[int, tuple[int, ...]],
    Mapping[int, tuple[int, ...] | None],
    bool,
]:
    if filters_by_code is None:
        discovery_options_by_name: dict[str, Any] = {}
        if temporary_retention is not None and temporary_retention.budget is not None:
            discovery_options_by_name["temporary_retention"] = temporary_retention
        shard_keys_by_code = await sidecars_override("_discover_forward_shard_keys", _discover_forward_shard_keys)(
            session,
            shared_snapshot_key=options.shared_snapshot_key,
            schema_name=options.schema_name,
            code_keys=code_keys,
            provider_shard_span=_normalized_provider_shard_span(options.provider_shard_span),
            **discovery_options_by_name,
        )
        return shard_keys_by_code, {code_key: None for code_key in code_keys}, True
    provider_shard_span = _normalized_provider_shard_span(options.provider_shard_span)
    shard_keys_by_code = {
        code_key: _computed_forward_shard_keys(
            (code_key,),
            filters_by_code[code_key],
            provider_shard_span,
        )[code_key]
        for code_key in code_keys
    }
    return shard_keys_by_code, filters_by_code, False


@dataclass
class _MutableForwardOccurrenceBatch:
    occurrences_by_code: dict[int, list[tuple[int, int, int]]]
    retention_budget: CandidateAuditDecodedRetentionBudget | None
    max_occurrences: int | None
    occurrence_count: int = 0

    def retain(
        self,
        code_key: int,
        provider_set_key: int,
        price_key: int,
        source_key: int,
    ) -> None:
        """Claim and append one occurrence within the total result bound."""

        if self.max_occurrences is not None and self.occurrence_count >= self.max_occurrences:
            raise PTG2ManifestArtifactError("PTG2 forward occurrence result exceeds its limit")
        if self.retention_budget is not None:
            self.retention_budget.claim(
                _FORWARD_OCCURRENCE_BATCH_ROW_RETAINED_BYTES,
                category="a forward occurrence result row",
            )
        try:
            self.occurrences_by_code[code_key].append((provider_set_key, price_key, source_key))
        except BaseException:
            if self.retention_budget is not None:
                self.retention_budget.release(_FORWARD_OCCURRENCE_BATCH_ROW_RETAINED_BYTES)
            raise
        self.occurrence_count += 1

    def release(self) -> None:
        """Release every mutable result claim after an incomplete visit."""

        if self.retention_budget is not None:
            self.retention_budget.release(_mutable_forward_occurrence_batch_retained_bytes(self.occurrences_by_code))


def _new_mutable_forward_occurrence_batch(
    code_keys: tuple[int, ...],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
    max_occurrences: int | None,
) -> _MutableForwardOccurrenceBatch:
    """Allocate the mutable occurrence containers only after claiming them."""

    mutable_container_bytes = (
        _FORWARD_OCCURRENCE_BATCH_MAP_RETAINED_BYTES
        + len(code_keys) * _FORWARD_OCCURRENCE_BATCH_MUTABLE_CODE_RETAINED_BYTES
    )
    if retention_budget is not None:
        retention_budget.claim(
            mutable_container_bytes,
            category="the mutable forward occurrence result",
        )
    try:
        occurrences_by_code = {code_key: [] for code_key in code_keys}
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(mutable_container_bytes)
        raise
    return _MutableForwardOccurrenceBatch(
        occurrences_by_code,
        retention_budget,
        max_occurrences,
    )


def _mutable_forward_occurrence_batch_retained_bytes(
    decoded_by_code: Mapping[int, list[tuple[int, int, int]]],
) -> int:
    """Return claims owned by one mutable forward occurrence result."""

    return (
        _FORWARD_OCCURRENCE_BATCH_MAP_RETAINED_BYTES
        + len(decoded_by_code) * _FORWARD_OCCURRENCE_BATCH_MUTABLE_CODE_RETAINED_BYTES
        + sum(len(occurrences) for occurrences in decoded_by_code.values())
        * _FORWARD_OCCURRENCE_BATCH_ROW_RETAINED_BYTES
    )


def forward_occurrence_batch_retained_bytes(
    occurrences_by_code: Mapping[int, tuple[tuple[int, int, int], ...]],
) -> int:
    """Return the budget claim retained by an immutable occurrence result."""

    if not occurrences_by_code:
        return 0
    return (
        _FORWARD_OCCURRENCE_BATCH_MAP_RETAINED_BYTES
        + len(occurrences_by_code) * _FORWARD_OCCURRENCE_BATCH_FROZEN_CODE_RETAINED_BYTES
        + sum(len(occurrences) for occurrences in occurrences_by_code.values())
        * (_FORWARD_OCCURRENCE_BATCH_ROW_RETAINED_BYTES + _FORWARD_OCCURRENCE_BATCH_FROZEN_ROW_RETAINED_BYTES)
    )


def _freeze_forward_occurrence_batch(
    decoded_by_code: dict[int, list[tuple[int, int, int]]],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> dict[int, tuple[tuple[int, int, int], ...]]:
    """Freeze a mutable occurrence result while charging its allocation peak."""

    if retention_budget is None:
        return {code_key: tuple(occurrences) for code_key, occurrences in decoded_by_code.items()}
    frozen_container_bytes = (
        _FORWARD_OCCURRENCE_BATCH_MAP_RETAINED_BYTES
        + len(decoded_by_code) * _FORWARD_OCCURRENCE_BATCH_FROZEN_CODE_RETAINED_BYTES
        + sum(len(occurrences) for occurrences in decoded_by_code.values())
        * _FORWARD_OCCURRENCE_BATCH_FROZEN_ROW_RETAINED_BYTES
    )
    retention_budget.claim(
        frozen_container_bytes,
        category="the frozen forward occurrence result",
    )
    try:
        frozen_by_code = {code_key: tuple(occurrences) for code_key, occurrences in decoded_by_code.items()}
    except BaseException:
        retention_budget.release(frozen_container_bytes)
        raise
    mutable_container_bytes = (
        _FORWARD_OCCURRENCE_BATCH_MAP_RETAINED_BYTES
        + len(decoded_by_code) * _FORWARD_OCCURRENCE_BATCH_MUTABLE_CODE_RETAINED_BYTES
    )
    decoded_by_code.clear()
    retention_budget.release(mutable_container_bytes)
    return frozen_by_code


def _forward_batch_fragment_views(
    code_keys: tuple[int, ...],
    fragments_by_code: Mapping[int, Iterable[Mapping[str, Any]]],
    shard_keys_by_code: Mapping[int, Iterable[int]],
    filters_by_code: Mapping[int, Iterable[int] | None],
    source_filters_by_code: Mapping[int, frozenset[int]] | None,
    occurrence_filters_by_code: Mapping[
        int,
        frozenset[tuple[int, int]],
    ]
    | None,
    provider_shard_span: int | None,
) -> tuple[_ForwardBatchFragmentView, ...]:
    """Validate logical shard coordinates before any physical payload parse."""

    views: list[_ForwardBatchFragmentView] = []
    for code_key in code_keys:
        provider_filter = (
            None
            if filters_by_code[code_key] is None
            else frozenset(int(key) for key in filters_by_code[code_key] or ())
        )
        source_filter = None if source_filters_by_code is None else source_filters_by_code[code_key]
        occurrence_filter = None if occurrence_filters_by_code is None else occurrence_filters_by_code[code_key]
        views.extend(
            _forward_code_fragment_views(
                code_key,
                fragments_by_code[code_key],
                shard_keys_by_code[code_key],
                provider_filter,
                source_filter,
                occurrence_filter,
                provider_shard_span,
            )
        )
    return tuple(views)


def _forward_code_fragment_views(
    code_key: int,
    fragment_rows: Iterable[Mapping[str, Any]],
    shard_keys: Iterable[int],
    provider_filter: frozenset[int] | None,
    source_filter: frozenset[int] | None,
    occurrence_filter: frozenset[tuple[int, int]] | None,
    provider_shard_span: int | None,
) -> tuple[_ForwardBatchFragmentView, ...]:
    """Build the logical views for one code after validating exact scope."""

    rows_by_block = _validated_forward_rows_by_block(
        code_key,
        fragment_rows,
        shard_keys,
        provider_shard_span,
    )
    views: list[_ForwardBatchFragmentView] = []
    provider_range_fn = sidecars_override("_forward_provider_range_for_block", _forward_provider_range_for_block)
    for block_key in sorted(rows_by_block):
        provider_key_min, provider_key_max = provider_range_fn(
            code_key,
            block_key,
            provider_shard_span,
        )
        block_occurrence_filter = _forward_block_occurrence_filter(
            occurrence_filter,
            provider_key_min,
            provider_key_max,
        )
        for fragment_row in _ordered_forward_fragments(rows_by_block[block_key]):
            views.append(
                _ForwardBatchFragmentView(
                    code_key=code_key,
                    block_key=block_key,
                    fragment_no=int(fragment_row.get("block_no") or 0),
                    provider_key_min=provider_key_min,
                    provider_key_max=provider_key_max,
                    provider_filter=provider_filter,
                    source_filter=source_filter,
                    occurrence_filter=block_occurrence_filter,
                    fragment_row=fragment_row,
                )
            )
    return tuple(views)


def _validate_forward_occurrence_scope(
    provider_filter: frozenset[int] | None,
    source_filter: frozenset[int] | None,
    occurrence_filter: frozenset[tuple[int, int]] | None,
) -> None:
    """Require exact occurrence coordinates to agree with broad read scope."""

    if occurrence_filter is None:
        return
    exact_provider_filter = frozenset(provider_set_key for provider_set_key, _source_key in occurrence_filter)
    if provider_filter is None or exact_provider_filter != provider_filter:
        raise PTG2ManifestArtifactError("PTG2 batch occurrence filter must equal its provider scope")
    if source_filter is not None and any(
        source_key not in source_filter for _provider_set_key, source_key in occurrence_filter
    ):
        raise PTG2ManifestArtifactError("PTG2 batch occurrence filter exceeds its source scope")


def _validate_forward_batch_occurrence_scopes(
    code_keys: tuple[int, ...],
    filters_by_code: Mapping[int, Iterable[int]] | None,
    source_filters_by_code: Mapping[int, frozenset[int]] | None,
    occurrence_filters_by_code: Mapping[
        int,
        frozenset[tuple[int, int]],
    ]
    | None,
) -> None:
    """Reject inconsistent exact scope before shard discovery or payload I/O."""

    if occurrence_filters_by_code is None:
        return
    for code_key in code_keys:
        provider_filter = None if filters_by_code is None else frozenset(filters_by_code[code_key])
        source_filter = None if source_filters_by_code is None else source_filters_by_code[code_key]
        _validate_forward_occurrence_scope(
            provider_filter,
            source_filter,
            occurrence_filters_by_code[code_key],
        )


def _forward_block_occurrence_filter(
    occurrence_filter: frozenset[tuple[int, int]] | None,
    provider_key_min: int,
    provider_key_max: int,
) -> frozenset[tuple[int, int]] | None:
    """Restrict exact coordinates to one already-selected provider shard."""

    if occurrence_filter is None:
        return None
    block_filter = frozenset(
        (provider_set_key, source_key)
        for provider_set_key, source_key in occurrence_filter
        if provider_key_min <= provider_set_key < provider_key_max
    )
    if not block_filter:
        raise PTG2ManifestArtifactError("PTG2 batch occurrence filter is empty for a requested shard")
    return block_filter


def _validated_forward_rows_by_block(
    code_key: int,
    fragment_rows: Iterable[Mapping[str, Any]],
    expected_block_keys: Iterable[int],
    provider_shard_span: int | None,
) -> dict[int, list[Mapping[str, Any]]]:
    expected_key_set = {int(block_key) for block_key in expected_block_keys}
    rows_by_block: dict[int, list[Mapping[str, Any]]] = {}
    provider_range_fn = sidecars_override("_forward_provider_range_for_block", _forward_provider_range_for_block)
    for fragment_row in fragment_rows:
        block_key = int(fragment_row.get("block_key") or 0)
        if block_key not in expected_key_set:
            raise PTG2ManifestArtifactError("PTG2 v3 forward read returned an unexpected shard block")
        provider_range_fn(
            code_key,
            block_key,
            provider_shard_span,
        )
        rows_by_block.setdefault(block_key, []).append(fragment_row)
    return rows_by_block


def _forward_fragment_physical_identity(
    view: _ForwardBatchFragmentView,
) -> tuple[Any, ...]:
    """Require the sealed physical identity used by the read-once ledger."""

    raw_block_hash = view.fragment_row.get("_block_hash")
    if isinstance(raw_block_hash, (bytes, bytearray, memoryview)) and raw_block_hash:
        return ("physical", bytes(raw_block_hash))
    raise PTG2ManifestArtifactError("PTG2 v3 forward fragment is missing its physical block identity")


def _retained_forward_rows_by_coordinate(
    views: Iterable[_ForwardBatchFragmentView],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> tuple[
    dict[tuple[int, int, int], list[tuple[int, int, int]]],
    int,
]:
    """Allocate the coordinate map only after its deep size is claimed."""

    retained_bytes = 0
    if retention_budget is not None:
        retention_budget.claim(
            _FORWARD_COORDINATE_MAP_RETAINED_BYTES,
            category="the decoded forward coordinate map",
        )
        retained_bytes = _FORWARD_COORDINATE_MAP_RETAINED_BYTES
    retained_by_coordinate: dict[tuple[int, int, int], list[tuple[int, int, int]]] = {}
    try:
        for view in views:
            if retention_budget is not None:
                retention_budget.claim(
                    _FORWARD_COORDINATE_RETAINED_BYTES,
                    category="a decoded forward coordinate bucket",
                )
            coordinate = (view.code_key, view.block_key, view.fragment_no)
            if coordinate in retained_by_coordinate:
                if retention_budget is not None:
                    retention_budget.release(_FORWARD_COORDINATE_RETAINED_BYTES)
                continue
            retained_by_coordinate[coordinate] = []
            retained_bytes += _FORWARD_COORDINATE_RETAINED_BYTES
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(retained_bytes)
        raise
    return retained_by_coordinate, retained_bytes

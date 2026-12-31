# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Physical-fragment forward batch execution and forward price index builders."""

from __future__ import annotations

from collections.abc import (
    Callable,
    Iterable,
    Mapping,
)
from typing import Any

from api.ptg2_candidate_audit_capacity import (
    CandidateAuditDecodedRetentionBudget,
    retain_unique_integer_keys,
)
from api.ptg2_shared_blocks import claim_shared_block_processing
from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.forward_batch import (
    _claim_forward_request_workspace,
    _forward_batch_fragment_views,
    _forward_batch_shards_and_filters,
    _forward_fragment_physical_identity,
    _freeze_forward_occurrence_batch,
    _mutable_forward_occurrence_batch_retained_bytes,
    _new_mutable_forward_occurrence_batch,
    _normalized_batch_occurrence_filters,
    _normalized_batch_provider_filters,
    _normalized_batch_source_filters,
    _retained_forward_rows_by_coordinate,
    _validate_forward_batch_occurrence_scopes,
)
from api.ptg_serving.sidecars.forward_decode import _visit_serving_binary_by_code_record
from api.ptg_serving.sidecars.forward_rows import (
    _flatten_forward_shard_keys,
    _group_forward_fragments_by_code,
    _lookup_forward_references,
    _materialize_forward_rows,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_COORDINATE_MAP_RETAINED_BYTES,
    _FORWARD_COORDINATE_RETAINED_BYTES,
    _FORWARD_FANOUT_ROW_RETAINED_BYTES,
    _FORWARD_FRAGMENT_WORKSPACE_RETAINED_BYTES,
    _FORWARD_OCCURRENCE_RETAINED_BYTES,
    _FORWARD_PRICE_KEY_RETAINED_BYTES,
    _FORWARD_RESULT_MAP_RETAINED_BYTES,
    _FORWARD_RESULT_OCCURRENCE_RETAINED_BYTES,
    _FORWARD_RESULT_PRICE_KEY_RETAINED_BYTES,
    _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
    PTG2ServingBinaryRow,
    _ForwardBatchFragmentView,
    _ForwardBatchOptions,
    _ForwardFanoutCapture,
    _ForwardFragmentCursor,
    _ForwardFragmentValidation,
    _ForwardTemporaryRetention,
    _ParsedForwardFragment,
)
from api.ptg_serving.sidecars.shards import (
    _normalized_code_key,
    _normalized_price_item_count,
    _shared_serving_binary_payload_rows_for_keys,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _decoded_forward_batch_keys(
    session: Any,
    code_keys: tuple[int, ...],
    options: _ForwardBatchOptions,
    *,
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
    max_occurrences: int | None = None,
) -> dict[int, list[tuple[int, int, int]]]:
    """Visit bounded forward keys into one fully claimed mutable result."""

    if max_occurrences is not None and (type(max_occurrences) is not int or max_occurrences < 0):
        raise ValueError("PTG2 forward occurrence limit must not be negative")
    mutable_batch = _new_mutable_forward_occurrence_batch(
        code_keys,
        retention_budget,
        max_occurrences,
    )
    try:
        await sidecars_override("_visit_forward_batch_keys", _visit_forward_batch_keys)(
            session,
            code_keys,
            options,
            mutable_batch.retain,
            retention_budget=retention_budget,
        )
    except BaseException:
        mutable_batch.release()
        raise
    return mutable_batch.occurrences_by_code


def _parse_forward_batch_physical_fragments_once(
    views: tuple[_ForwardBatchFragmentView, ...],
    *,
    options: _ForwardBatchOptions,
    price_item_count: int,
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> tuple[
    dict[tuple[Any, ...], _ParsedForwardFragment],
    dict[tuple[int, int, int], list[tuple[int, int, int]]],
]:
    """Parse each physical payload once and fan retained rows to logical views."""

    views_by_identity = _forward_views_by_physical_identity(views)
    parsed_by_identity: dict[tuple[Any, ...], _ParsedForwardFragment] = {}
    retained_by_coordinate, retained_coordinate_bytes = _retained_forward_rows_by_coordinate(views, retention_budget)
    parse_physical_fn = sidecars_override(
        "_parse_physical_forward_fragment_once",
        _parse_physical_forward_fragment_once,
    )
    try:
        for identity, physical_views in views_by_identity.items():
            parsed_by_identity[identity] = parse_physical_fn(
                tuple(physical_views),
                options,
                price_item_count,
                retained_by_coordinate,
                retention_budget,
            )
    except BaseException:
        if retention_budget is not None:
            retained_row_count = sum(len(retained_rows) for retained_rows in retained_by_coordinate.values())
            retention_budget.release(
                retained_coordinate_bytes + retained_row_count * _FORWARD_FANOUT_ROW_RETAINED_BYTES
            )
        raise
    return parsed_by_identity, retained_by_coordinate


def _forward_fanout_capture(
    physical_views: tuple[_ForwardBatchFragmentView, ...],
    retained_by_coordinate: dict[
        tuple[int, int, int],
        list[tuple[int, int, int]],
    ],
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> _ForwardFanoutCapture:
    """Index exact logical views once before visiting physical occurrences."""

    exact_views_by_occurrence: dict[
        tuple[int, int],
        list[_ForwardBatchFragmentView],
    ] = {}
    fallback_views: list[_ForwardBatchFragmentView] = []
    provider_filter_set: set[int] = set()
    is_provider_scope_unrestricted = False
    for view in physical_views:
        if view.occurrence_filter is None:
            fallback_views.append(view)
            if view.provider_filter is None:
                is_provider_scope_unrestricted = True
            else:
                provider_filter_set.update(view.provider_filter)
            continue
        for occurrence_key in view.occurrence_filter:
            provider_filter_set.add(occurrence_key[0])
            exact_views_by_occurrence.setdefault(occurrence_key, []).append(view)
    return _ForwardFanoutCapture(
        exact_views_by_occurrence={
            occurrence_key: tuple(views) for occurrence_key, views in exact_views_by_occurrence.items()
        },
        fallback_views=tuple(fallback_views),
        provider_filter_set=(None if is_provider_scope_unrestricted else frozenset(provider_filter_set)),
        retained_by_coordinate=retained_by_coordinate,
        retention_budget=retention_budget,
    )


def _forward_views_by_physical_identity(
    views: tuple[_ForwardBatchFragmentView, ...],
) -> dict[tuple[Any, ...], list[_ForwardBatchFragmentView]]:
    views_by_identity: dict[tuple[Any, ...], list[_ForwardBatchFragmentView]] = {}
    for view in views:
        identity = _forward_fragment_physical_identity(view)
        views_by_identity.setdefault(identity, []).append(view)
    return views_by_identity


def _parse_physical_forward_fragment_once(
    physical_views: tuple[_ForwardBatchFragmentView, ...],
    options: _ForwardBatchOptions,
    price_item_count: int,
    retained_by_coordinate: dict[
        tuple[int, int, int],
        list[tuple[int, int, int]],
    ],
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> _ParsedForwardFragment:
    representative = physical_views[0]
    raw_block_hash = representative.fragment_row.get("_block_hash")
    if not isinstance(raw_block_hash, (bytes, bytearray, memoryview)) or not raw_block_hash:
        raise PTG2ManifestArtifactError("PTG2 v3 forward fragment is missing its physical block identity")
    sidecars_override("claim_shared_block_processing", claim_shared_block_processing)(
        schema_name=options.schema_name,
        block_hash=bytes(raw_block_hash),
    )
    fanout_capture = sidecars_override("_forward_fanout_capture", _forward_fanout_capture)(
        physical_views,
        retained_by_coordinate,
        retention_budget,
    )
    last_cursor, source_count = sidecars_override(
        "_visit_serving_binary_by_code_record",
        _visit_serving_binary_by_code_record,
    )(
        representative.fragment_row,
        provider_filter=fanout_capture.provider_filter_set,
        fragment_cursor=_ForwardFragmentCursor(),
        validation=_ForwardFragmentValidation(
            expected_source_count=options.source_count,
            price_item_count=price_item_count,
        ),
        occurrence_consumer=fanout_capture,
        first_occurrence_consumer=fanout_capture.capture_first,
    )
    if (
        fanout_capture.first_provider_set_key is None
        or fanout_capture.first_occurrence is None
        or last_cursor.provider_set_key is None
        or last_cursor.occurrence is None
    ):
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragment has no occurrences")
    return _ParsedForwardFragment(
        first_provider_set_key=fanout_capture.first_provider_set_key,
        first_occurrence=fanout_capture.first_occurrence,
        last_cursor=last_cursor,
        source_count=source_count,
    )


def _emit_forward_batch_logical_views(
    views: tuple[_ForwardBatchFragmentView, ...],
    parsed_by_identity: Mapping[tuple[Any, ...], _ParsedForwardFragment],
    retained_by_coordinate: Mapping[tuple[int, int, int], Iterable[tuple[int, int, int]]],
    occurrence_consumer: Callable[[int, int, int, int], None],
) -> None:
    """Validate each logical ordering context and emit its physical fan-out."""

    previous_cursor_by_block: dict[tuple[int, int], _ForwardFragmentCursor] = {}
    observed_source_count_by_code: dict[int, int] = {}
    for view in views:
        parsed = parsed_by_identity[_forward_fragment_physical_identity(view)]
        last_provider_set_key = parsed.last_cursor.provider_set_key
        if (
            last_provider_set_key is None
            or parsed.first_provider_set_key < view.provider_key_min
            or int(last_provider_set_key) >= view.provider_key_max
        ):
            raise PTG2ManifestArtifactError("PTG2 v3 provider set is outside its forward shard")
        block_identity = (view.code_key, view.block_key)
        previous_cursor = previous_cursor_by_block.get(block_identity)
        if previous_cursor is not None:
            if previous_cursor.provider_set_key is None or previous_cursor.occurrence is None:
                raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code occurrences are not ordered")
            previous_provider_set_key = int(previous_cursor.provider_set_key)
            if parsed.first_provider_set_key < previous_provider_set_key or (
                parsed.first_provider_set_key == previous_provider_set_key
                and parsed.first_occurrence < previous_cursor.occurrence
            ):
                raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code occurrences are not ordered")
        previous_cursor_by_block[block_identity] = parsed.last_cursor
        observed_source_count = observed_source_count_by_code.setdefault(
            view.code_key,
            parsed.source_count,
        )
        if observed_source_count != parsed.source_count:
            raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragments disagree on source_count")
        for provider_set_key, price_key, source_key in retained_by_coordinate[
            (view.code_key, view.block_key, view.fragment_no)
        ]:
            occurrence_consumer(
                view.code_key,
                provider_set_key,
                price_key,
                source_key,
            )


async def _visit_forward_batch_keys(
    session: Any,
    code_keys: tuple[int, ...],
    options: _ForwardBatchOptions,
    occurrence_consumer: Callable[[int, int, int, int], None],
    *,
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> None:
    """Fetch the union of all code shards once and visit their occurrences."""

    temporary_retention = _ForwardTemporaryRetention(retention_budget)
    try:
        _claim_forward_request_workspace(
            temporary_retention,
            code_keys,
            options,
        )
        await sidecars_override(
            "_visit_forward_batch_keys_with_retention",
            _visit_forward_batch_keys_with_retention,
        )(
            session,
            code_keys,
            options,
            occurrence_consumer,
            retention_budget,
            temporary_retention,
        )
    finally:
        temporary_retention.release()


async def _visit_forward_batch_keys_with_retention(
    session: Any,
    code_keys: tuple[int, ...],
    options: _ForwardBatchOptions,
    occurrence_consumer: Callable[[int, int, int, int], None],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
    temporary_retention: _ForwardTemporaryRetention,
) -> None:
    """Visit forward rows while one exact temporary claim remains active."""

    price_item_count = _normalized_price_item_count(options.price_dictionary_item_count)
    source_filters_by_code = _normalized_batch_source_filters(
        options,
        code_keys,
    )
    occurrence_filters_by_code = _normalized_batch_occurrence_filters(
        options,
        code_keys,
    )
    views = await _fetch_forward_batch_fragment_views(
        session,
        code_keys,
        options,
        source_filters_by_code,
        occurrence_filters_by_code,
        temporary_retention,
    )
    parsed_by_identity, retained_by_coordinate = _parse_forward_batch_physical_fragments_once(
        views,
        options=options,
        price_item_count=price_item_count,
        retention_budget=retention_budget,
    )
    retained_coordinate_bytes = 0
    if retention_budget is not None:
        retained_coordinate_bytes = (
            _FORWARD_COORDINATE_MAP_RETAINED_BYTES + len(retained_by_coordinate) * _FORWARD_COORDINATE_RETAINED_BYTES
        )
    try:
        _emit_forward_batch_logical_views(
            views,
            parsed_by_identity,
            retained_by_coordinate,
            occurrence_consumer,
        )
    finally:
        if retention_budget is not None:
            retained_row_count = sum(len(retained_rows) for retained_rows in retained_by_coordinate.values())
            retention_budget.release(
                retained_coordinate_bytes + retained_row_count * _FORWARD_FANOUT_ROW_RETAINED_BYTES
            )


async def _fetch_forward_batch_fragment_views(
    session: Any,
    code_keys: tuple[int, ...],
    options: _ForwardBatchOptions,
    source_filters_by_code: Mapping[int, frozenset[int]] | None,
    occurrence_filters_by_code: Mapping[int, frozenset[tuple[int, int]]] | None,
    temporary_retention: _ForwardTemporaryRetention | None = None,
) -> tuple[_ForwardBatchFragmentView, ...]:
    """Fetch selected shards and bind them to validated logical views."""

    filters_by_code = _normalized_batch_provider_filters(options, code_keys)
    _validate_forward_batch_occurrence_scopes(
        code_keys, filters_by_code, source_filters_by_code, occurrence_filters_by_code
    )
    shards_and_filters_fn = sidecars_override("_forward_batch_shards_and_filters", _forward_batch_shards_and_filters)
    shard_keys_by_code, filters_by_code, requires_all = await shards_and_filters_fn(
        session, options, code_keys, filters_by_code, temporary_retention
    )
    if requires_all and any(not shard_keys_by_code[code_key] for code_key in code_keys):
        raise PTG2ManifestArtifactError("PTG2 v3 forward artifact is missing referenced code shards")
    block_keys = _flatten_forward_shard_keys(shard_keys_by_code)
    if not block_keys:
        return ()
    payload_rows_fn = sidecars_override(
        "_shared_serving_binary_payload_rows_for_keys", _shared_serving_binary_payload_rows_for_keys
    )
    fragment_rows = await payload_rows_fn(
        session,
        shared_snapshot_key=options.shared_snapshot_key,
        schema_name=options.schema_name,
        artifact_kind=_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
        block_keys=block_keys,
        require_all=requires_all,
    )
    if temporary_retention is not None:
        temporary_retention.claim(
            len(fragment_rows) * _FORWARD_FRAGMENT_WORKSPACE_RETAINED_BYTES,
            category="decoded forward fragment-view workspace",
        )
    group_fragments_fn = sidecars_override("_group_forward_fragments_by_code", _group_forward_fragments_by_code)
    fragments_by_code = group_fragments_fn(fragment_rows, shard_keys_by_code, options.provider_shard_span)
    build_views_fn = sidecars_override("_forward_batch_fragment_views", _forward_batch_fragment_views)
    return build_views_fn(
        code_keys,
        fragments_by_code,
        shard_keys_by_code,
        filters_by_code,
        source_filters_by_code,
        occurrence_filters_by_code,
        options.provider_shard_span,
    )


async def lookup_binary_code_batch_from_db(
    session: Any,
    code_keys: Iterable[int],
    **read_options: Any,
) -> dict[int, tuple[PTG2ServingBinaryRow, ...]]:
    """Read and decode a fresh batch of strict V3 forward code blocks."""

    options = _ForwardBatchOptions(**read_options)
    normalized_code_keys = tuple(sorted({_normalized_code_key(code_key) for code_key in code_keys}))
    if not normalized_code_keys:
        return {}
    decoded_by_code = await _decoded_forward_batch_keys(
        session,
        normalized_code_keys,
        options,
    )
    all_decoded_keys = [entry for entries in decoded_by_code.values() for entry in entries]
    provider_counts_by_key, price_ids_by_key = await sidecars_override(
        "_lookup_forward_references",
        _lookup_forward_references,
    )(session, options, all_decoded_keys)
    materialize_rows_fn = sidecars_override("_materialize_forward_rows", _materialize_forward_rows)
    return {
        code_key: materialize_rows_fn(
            code_key,
            decoded_by_code[code_key],
            provider_counts_by_key,
            price_ids_by_key,
        )
        for code_key in normalized_code_keys
    }


async def _lookup_forward_occurrences_batch_claimed(
    session: Any,
    code_keys: Iterable[int],
    *,
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
    max_occurrences: int | None,
    read_options: Mapping[str, Any],
) -> dict[int, tuple[tuple[int, int, int], ...]]:
    """Own normalized-code claims while building one occurrence result."""

    if max_occurrences is not None and (type(max_occurrences) is not int or max_occurrences < 0):
        raise ValueError("PTG2 forward occurrence limit must not be negative")
    options = _ForwardBatchOptions(**read_options)
    normalized_code_keys, retained_code_key_bytes = sidecars_override(
        "retain_unique_integer_keys", retain_unique_integer_keys
    )(
        (_normalized_code_key(code_key) for code_key in code_keys),
        retention_budget,
        category="forward occurrence code",
    )
    if not normalized_code_keys:
        if retention_budget is not None:
            retention_budget.release(retained_code_key_bytes)
        return {}
    decoded_by_code: dict[int, list[tuple[int, int, int]]] | None = None
    try:
        decoded_by_code = await _decoded_forward_batch_keys(
            session,
            normalized_code_keys,
            options,
            retention_budget=retention_budget,
            max_occurrences=max_occurrences,
        )
        return _freeze_forward_occurrence_batch(decoded_by_code, retention_budget)
    except BaseException:
        if retention_budget is not None and decoded_by_code is not None:
            retention_budget.release(_mutable_forward_occurrence_batch_retained_bytes(decoded_by_code))
        raise
    finally:
        if retention_budget is not None:
            retention_budget.release(retained_code_key_bytes)


async def lookup_forward_occurrences_batch_from_db(
    session: Any,
    code_keys: Iterable[int],
    *,
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
    max_occurrences: int | None = None,
    **read_options: Any,
) -> dict[int, tuple[tuple[int, int, int], ...]]:
    """Read exact forward occurrences and retain their result budget claim.

    A supplied budget continues to own the immutable result claim after this
    call. The result consumer must release
    :func:`forward_occurrence_batch_retained_bytes` when the result dies.
    """

    retention_entry_bytes = 0 if retention_budget is None else retention_budget.retained_bytes
    try:
        return await sidecars_override(
            "_lookup_forward_occurrences_batch_claimed",
            _lookup_forward_occurrences_batch_claimed,
        )(
            session,
            code_keys,
            retention_budget=retention_budget,
            max_occurrences=max_occurrences,
            read_options=read_options,
        )
    except BaseException:
        if retention_budget is not None and retention_budget.retained_bytes > retention_entry_bytes:
            retention_budget.release(retention_budget.retained_bytes - retention_entry_bytes)
        raise


async def lookup_forward_price_index_from_db(
    session: Any,
    code_keys: Iterable[int],
    *,
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
    **read_options: Any,
) -> dict[tuple[int, int, int], tuple[int, ...]]:
    """Index selected forward prices without retaining intermediate rows."""

    options = _ForwardBatchOptions(**read_options)
    normalized_code_keys, retained_code_key_bytes = sidecars_override(
        "retain_unique_integer_keys", retain_unique_integer_keys
    )(
        (_normalized_code_key(code_key) for code_key in code_keys),
        retention_budget,
        category="forward code",
    )
    if not normalized_code_keys:
        if retention_budget is not None:
            retention_budget.release(retained_code_key_bytes)
        return {}
    try:
        price_keys_by_occurrence = await sidecars_override(
            "_mutable_forward_price_index",
            _mutable_forward_price_index,
        )(
            session,
            normalized_code_keys,
            options,
            retention_budget,
        )
    finally:
        del normalized_code_keys
        if retention_budget is not None:
            retention_budget.release(retained_code_key_bytes)
    try:
        frozen_price_keys_by_occurrence, retained_freeze_peak_bytes = sidecars_override(
            "_build_frozen_forward_price_index",
            _build_frozen_forward_price_index,
        )(
            price_keys_by_occurrence,
            retention_budget,
        )
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(_mutable_forward_index_retained_bytes(price_keys_by_occurrence))
        raise
    price_keys_by_occurrence.clear()
    if retention_budget is not None:
        retention_budget.release(retained_freeze_peak_bytes)
    return frozen_price_keys_by_occurrence


def _append_forward_price_membership(
    price_keys_by_occurrence: dict[tuple[int, int, int], list[int]],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
    code_key: int,
    provider_set_key: int,
    price_key: int,
    source_key: int,
) -> None:
    """Claim and append one unique price membership to a mutable index."""

    is_occurrence_claimed = retention_budget is not None
    if retention_budget is not None:
        retention_budget.claim(
            _FORWARD_OCCURRENCE_RETAINED_BYTES,
            category="a forward occurrence lookup",
        )
    try:
        occurrence_key = (code_key, provider_set_key, source_key)
        retained_price_keys = price_keys_by_occurrence.get(occurrence_key)
        if retained_price_keys is None:
            retained_price_keys = []
            price_keys_by_occurrence[occurrence_key] = retained_price_keys
        elif retention_budget is not None:
            retention_budget.release(_FORWARD_OCCURRENCE_RETAINED_BYTES)
            is_occurrence_claimed = False
    except BaseException:
        if retention_budget is not None and is_occurrence_claimed:
            retention_budget.release(_FORWARD_OCCURRENCE_RETAINED_BYTES)
        raise
    if retained_price_keys and retained_price_keys[-1] == price_key:
        return
    if retention_budget is not None:
        retention_budget.claim(
            _FORWARD_PRICE_KEY_RETAINED_BYTES,
            category="a forward price membership",
        )
    try:
        retained_price_keys.append(price_key)
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(_FORWARD_PRICE_KEY_RETAINED_BYTES)
        raise


async def _mutable_forward_price_index(
    session: Any,
    code_keys: tuple[int, ...],
    options: _ForwardBatchOptions,
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> dict[tuple[int, int, int], list[int]]:
    """Visit forward rows and own all claims in the mutable result index."""

    price_keys_by_occurrence: dict[tuple[int, int, int], list[int]] = {}

    def retain_price_key(
        code_key: int,
        provider_set_key: int,
        price_key: int,
        source_key: int,
    ) -> None:
        """Append one visited price key to the claimed mutable index."""

        _append_forward_price_membership(
            price_keys_by_occurrence,
            retention_budget,
            code_key,
            provider_set_key,
            price_key,
            source_key,
        )

    try:
        await sidecars_override("_visit_forward_batch_keys", _visit_forward_batch_keys)(
            session,
            code_keys,
            options,
            retain_price_key,
            retention_budget=retention_budget,
        )
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(_mutable_forward_index_retained_bytes(price_keys_by_occurrence))
        raise
    return price_keys_by_occurrence


def _mutable_forward_index_retained_bytes(
    price_keys_by_occurrence: Mapping[tuple[int, int, int], list[int]],
) -> int:
    """Return the claims owned by one partially built mutable index."""

    return len(price_keys_by_occurrence) * _FORWARD_OCCURRENCE_RETAINED_BYTES + sum(
        len(price_keys) * _FORWARD_PRICE_KEY_RETAINED_BYTES for price_keys in price_keys_by_occurrence.values()
    )


def _freeze_forward_price_index(
    price_keys_by_occurrence: Mapping[tuple[int, int, int], list[int]],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> dict[tuple[int, int, int], tuple[int, ...]]:
    """Compatibility wrapper that releases its frozen-map peak claim."""

    frozen_price_keys_by_occurrence, retained_result_bytes = sidecars_override(
        "_build_frozen_forward_price_index",
        _build_frozen_forward_price_index,
    )(
        price_keys_by_occurrence,
        retention_budget,
    )
    if retention_budget is not None:
        retention_budget.release(retained_result_bytes)
    return frozen_price_keys_by_occurrence


def _build_frozen_forward_price_index(
    price_keys_by_occurrence: Mapping[tuple[int, int, int], list[int]],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> tuple[dict[tuple[int, int, int], tuple[int, ...]], int]:
    """Build a frozen index while leaving its old-plus-new peak claimed."""

    if retention_budget is None:
        return (
            {occurrence_key: tuple(price_keys) for occurrence_key, price_keys in price_keys_by_occurrence.items()},
            0,
        )
    retained_result_bytes = _FORWARD_RESULT_MAP_RETAINED_BYTES
    retention_budget.claim(
        retained_result_bytes,
        category="the frozen forward occurrence map",
    )
    frozen_price_keys_by_occurrence: dict[tuple[int, int, int], tuple[int, ...]] = {}
    try:
        for occurrence_key, price_keys in price_keys_by_occurrence.items():
            occurrence_bytes = (
                _FORWARD_RESULT_OCCURRENCE_RETAINED_BYTES + len(price_keys) * _FORWARD_RESULT_PRICE_KEY_RETAINED_BYTES
            )
            retention_budget.claim(
                occurrence_bytes,
                category="a frozen forward occurrence",
            )
            retained_result_bytes += occurrence_bytes
            frozen_price_keys_by_occurrence[occurrence_key] = tuple(price_keys)
    except BaseException:
        retention_budget.release(retained_result_bytes)
        raise
    return frozen_price_keys_by_occurrence, retained_result_bytes

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native PyO3 dispatchers for strict PTG V3/V4 binary block decoding."""

from __future__ import annotations

from collections.abc import Callable
from collections.abc import Set as AbstractSet
from typing import Any

try:
    import ptg2_address_canon as _NATIVE
except ImportError:
    _NATIVE = None

_SHARED_TAG = "shared:"
_MANIFEST_TAG = "manifest:"


def _as_pybytes(raw_buffer: bytes | bytearray | memoryview) -> bytes:
    """Ensure PyO3 receives an exact Python bytes object for zero-copy borrowing."""

    return raw_buffer if type(raw_buffer) is bytes else bytes(raw_buffer)


def _raise_classified_decode_error(
    error: ValueError,
    shared_error_cls: type[Exception],
    manifest_error_cls: type[Exception],
) -> None:
    """Translate a tagged Rust ValueError into the exact Python contract exception."""

    message = str(error)
    if message.startswith(_SHARED_TAG):
        raise shared_error_cls(message[len(_SHARED_TAG) :]) from error
    if message.startswith(_MANIFEST_TAG):
        raise manifest_error_cls(message[len(_MANIFEST_TAG) :]) from error
    raise manifest_error_cls(message) from error


def native_read_strict_uvarint(
    encoded_bytes: bytes | bytearray | memoryview,
    offset: int,
    shared_error_cls: type[Exception],
) -> tuple[int, int] | None:
    """Decode one canonical unsigned 64-bit varint through Rust when available."""

    decoder = getattr(_NATIVE, "ptg2_read_strict_uvarint", None)
    if decoder is None:
        return None
    normalized_offset = int(offset)
    if normalized_offset < 0:
        raise shared_error_cls("shared PTG payload ended inside a uvarint")
    try:
        decoded_int, next_offset = decoder(_as_pybytes(encoded_bytes), normalized_offset)
    except (OverflowError, ValueError) as exc:
        raise shared_error_cls(str(exc)) from exc
    return int(decoded_int), int(next_offset)


def native_decode_dense_source_header(
    encoded_bytes: bytes | bytearray | memoryview,
    offset: int,
    format_version: int,
    expected_source_count: int | None,
    shared_error_cls: type[Exception],
) -> tuple[int, int, int] | None:
    """Validate and decode a dense-source header through Rust when available."""

    decoder = getattr(_NATIVE, "ptg2_decode_dense_source_header", None)
    if decoder is None:
        return None
    normalized_offset = int(offset)
    normalized_version = int(format_version)
    if normalized_offset < 0 or not 0 <= normalized_version <= 255:
        raise shared_error_cls("shared PTG payload has an unsupported format version")
    expected_count = None if expected_source_count is None else int(expected_source_count)
    try:
        source_count, source_bits, next_offset = decoder(
            _as_pybytes(encoded_bytes),
            normalized_offset,
            normalized_version,
            expected_count,
        )
    except (OverflowError, ValueError) as exc:
        raise shared_error_cls(str(exc)) from exc
    return int(source_count), int(source_bits), int(next_offset)


def native_decode_dense_source_vector(
    encoded_bytes: bytes | bytearray | memoryview,
    offset: int,
    entry_count: int,
    source_count: int,
    source_bits: int,
    shared_error_cls: type[Exception],
) -> tuple[tuple[int, ...], int] | None:
    """Unpack a bit-packed dense source-key vector through Rust when available."""

    decoder = getattr(_NATIVE, "ptg2_decode_dense_source_vector", None)
    if decoder is None:
        return None
    normalized_offset = int(offset)
    if normalized_offset < 0:
        raise shared_error_cls("shared PTG source vector is truncated")
    try:
        decoded_keys, end_offset = decoder(
            _as_pybytes(encoded_bytes),
            normalized_offset,
            int(entry_count),
            int(source_count),
            int(source_bits),
        )
    except (OverflowError, ValueError) as exc:
        raise shared_error_cls(str(exc)) from exc
    return tuple(decoded_keys), int(end_offset)


def native_decode_forward_occurrences(
    fragment_bytes: bytes | bytearray | memoryview,
    cursor: int,
    source_shape: tuple[int, int],
    bounds: tuple[int | None, tuple[int, int] | None],
    error_classes: tuple[type[Exception], type[Exception]],
    collect_pairs: bool = True,
) -> tuple[list[tuple[int, int]], int, tuple[int, int]] | None:
    """Decode one provider set's ordered price/source pairs in Rust when available."""

    decoder = getattr(_NATIVE, "ptg2_decode_forward_occurrences", None)
    if decoder is None:
        return None
    normalized_cursor = int(cursor)
    if normalized_cursor < 0:
        raise error_classes[0]("shared PTG payload ended inside a uvarint")
    price_item_count, previous_occurrence = bounds
    normalized_item_limit = None if price_item_count is None else int(price_item_count)
    if normalized_item_limit is not None and normalized_item_limit < 0:
        normalized_item_limit = 0
    try:
        decoded_pairs, end_offset, last_pair = decoder(
            _as_pybytes(fragment_bytes),
            normalized_cursor,
            (int(source_shape[0]), int(source_shape[1])),
            (normalized_item_limit, previous_occurrence),
            bool(collect_pairs),
        )
    except ValueError as exc:
        _raise_classified_decode_error(exc, error_classes[0], error_classes[1])
    return decoded_pairs, int(end_offset), last_pair


def _filter_u32_list(raw_keys: AbstractSet[int] | None) -> list[int] | None:
    """Extract in-range u32 filter keys, dropping impossible negative/oversized keys."""

    if raw_keys is None:
        return None
    return [int(key) for key in raw_keys if 0 <= int(key) <= 0xFFFF_FFFF]


def native_decode_forward_fragment(
    fragment_bytes: bytes | bytearray | memoryview,
    entry_count: int,
    bounds: tuple[int | None, int | None, int | None, int | None],
    cursor_state: tuple[int | None, tuple[int, int] | None],
    filters: tuple[AbstractSet[int] | None, AbstractSet[int] | None],
    error_classes: tuple[type[Exception], type[Exception]],
    prefix_bound: tuple[int, bool] | None = None,
) -> tuple[list[tuple[int, int, int]], tuple[int, int, int], int, tuple[int, int], int] | None:
    """Validate and filter one grouped by-code forward fragment in Rust when available."""

    decoder = getattr(_NATIVE, "ptg2_decode_forward_fragment", None)
    if decoder is None:
        return None
    expected_sources, price_limit, provider_min, provider_max = bounds
    normalized_price_limit = None if price_limit is None else max(int(price_limit), 0)
    normalized_bounds: tuple[Any, ...] = (
        None if expected_sources is None else int(expected_sources),
        normalized_price_limit,
        None if provider_min is None else int(provider_min),
        None if provider_max is None else int(provider_max),
    )
    prev_provider, prev_occ = cursor_state
    normalized_cursor = (
        None if prev_provider is None else int(prev_provider),
        prev_occ,
    )
    provider_list = _filter_u32_list(filters[0])
    source_list = _filter_u32_list(filters[1])
    normalized_prefix = None if prefix_bound is None else (max(int(prefix_bound[0]), 0), bool(prefix_bound[1]))
    try:
        return decoder(
            _as_pybytes(fragment_bytes),
            int(entry_count),
            normalized_bounds,
            normalized_cursor,
            (provider_list, source_list),
            normalized_prefix,
        )
    except ValueError as exc:
        _raise_classified_decode_error(exc, error_classes[0], error_classes[1])
    raise AssertionError("unreachable")


def try_visit_native_forward_occurrences(
    fragment_bytes: bytes | bytearray | memoryview,
    cursor: int,
    source_shape: tuple[int, int],
    bounds: tuple[int | None, tuple[int, int] | None],
    consumers: tuple[Callable[[int, int], None] | None, Callable[[int, int], None] | None],
    error_classes: tuple[type[Exception], type[Exception]],
) -> tuple[int, tuple[int, int]] | None:
    """Decode and dispatch native forward occurrences when available."""

    occurrence_consumer, first_occurrence_consumer = consumers
    native_occurrences = native_decode_forward_occurrences(
        fragment_bytes,
        cursor,
        source_shape,
        bounds,
        error_classes,
        collect_pairs=occurrence_consumer is not None,
    )
    if native_occurrences is None:
        return None
    decoded_pairs, end_offset, last_pair = native_occurrences
    if first_occurrence_consumer is not None and decoded_pairs:
        first_occurrence_consumer(*decoded_pairs[0])
    if occurrence_consumer is not None:
        for price_key, source_key in decoded_pairs:
            occurrence_consumer(price_key, source_key)
    return end_offset, last_pair


def try_visit_native_forward_fragment(
    fragment_bytes: bytes | bytearray | memoryview,
    entry_count: int,
    validation: Any,
    fragment_cursor: Any,
    provider_filter: AbstractSet[int] | None,
    consumers: tuple[Callable[[int, int, int], None], Callable[[int, int, int], None] | None],
    error_classes: tuple[type[Exception], type[Exception]],
) -> tuple[int, tuple[int, int], int] | None:
    """Validate, filter, and dispatch one grouped forward fragment natively when available."""

    prefix_bound = getattr(validation, "prefix_bound", None)
    allow_unbounded_native = bool(getattr(validation, "allow_unbounded_native", False))
    if prefix_bound is None and not allow_unbounded_native:
        return None
    bounds = (
        validation.expected_source_count,
        validation.price_item_count,
        validation.provider_key_min,
        validation.provider_key_max,
    )
    native_fragment = native_decode_forward_fragment(
        fragment_bytes,
        entry_count,
        bounds,
        (fragment_cursor.provider_set_key, fragment_cursor.occurrence),
        (provider_filter, validation.source_filter),
        error_classes,
        prefix_bound=prefix_bound,
    )
    if native_fragment is None:
        return None
    selected_triples, first_triple, last_provider_key, last_occ, source_count = native_fragment
    occurrence_consumer, first_occurrence_consumer = consumers
    if first_occurrence_consumer is not None:
        first_occurrence_consumer(*first_triple)
    for provider_key, price_key, source_key in selected_triples:
        occurrence_consumer(provider_key, price_key, source_key)
    return last_provider_key, last_occ, source_count


def require_forward_provider_key(
    provider_set_key: int,
    previous_provider_set_key: int | None,
    validation: Any,
    manifest_error_cls: type[Exception],
) -> None:
    """Validate ordering and shard bounds for one forward fragment provider set key."""

    if (
        previous_provider_set_key is not None and provider_set_key < previous_provider_set_key
    ) or provider_set_key > 2**31 - 1:
        raise manifest_error_cls("PTG2 v3 grouped by-code provider sets are not ordered")
    if (validation.provider_key_min is not None and provider_set_key < int(validation.provider_key_min)) or (
        validation.provider_key_max is not None and provider_set_key >= int(validation.provider_key_max)
    ):
        raise manifest_error_cls("PTG2 v3 provider set is outside its forward shard")


def forward_provider_consumers(
    provider_set_key: int,
    source_filter: frozenset[int] | None,
    occurrence_consumer: Callable[[int, int, int], None] | None,
    first_occurrence_consumer: Callable[[int, int, int], None] | None,
) -> tuple[Callable[[int, int], None] | None, Callable[[int, int], None] | None]:
    """Bind provider-scoped occurrence consumers for pure-Python forward fragment iteration."""

    def _consume(price_key: int, source_key: int) -> None:
        if source_filter is None or source_key in source_filter:
            assert occurrence_consumer is not None
            occurrence_consumer(provider_set_key, price_key, source_key)

    def _capture_first(price_key: int, source_key: int) -> None:
        assert first_occurrence_consumer is not None
        first_occurrence_consumer(provider_set_key, price_key, source_key)

    return (
        _consume if occurrence_consumer is not None else None,
        _capture_first if first_occurrence_consumer is not None else None,
    )


def visit_python_multi_source_occurrences(
    price_key_array: Any,
    encoded_sources: memoryview,
    source_key_at: Callable[..., int],
    source_shape: tuple[int, int],
    previous_occurrence: tuple[int, int] | None,
    consumers: tuple[Callable[[int, int], None] | None, Callable[[int, int], None] | None],
    manifest_error_cls: type[Exception],
) -> tuple[int, int]:
    """Validate and emit ordered multi-source occurrences in the pure-Python fallback path."""

    source_count, source_bits = source_shape
    occurrence_consumer, first_occurrence_consumer = consumers
    last_occurrence = previous_occurrence
    for occurrence_index, price_key in enumerate(price_key_array):
        source_key = source_key_at(
            encoded_sources,
            occurrence_index,
            source_count=source_count,
            source_bits=source_bits,
        )
        occurrence = (price_key, source_key)
        if last_occurrence is not None and occurrence < last_occurrence:
            raise manifest_error_cls("PTG2 v3 grouped by-code occurrences are not ordered")
        last_occurrence = occurrence
        if occurrence_index == 0 and first_occurrence_consumer is not None:
            first_occurrence_consumer(price_key, source_key)
        if occurrence_consumer is not None:
            occurrence_consumer(price_key, source_key)
    assert last_occurrence is not None
    return last_occurrence

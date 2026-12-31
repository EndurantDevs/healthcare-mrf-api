# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Forward binary occurrence decoding, shard visiting, and row materialization."""

from __future__ import annotations

from array import array
from collections.abc import (
    Callable,
    Iterable,
    Mapping,
)
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from typing import Any

from api.ptg2_native_decode import (
    forward_provider_consumers,
    require_forward_provider_key,
    try_visit_native_forward_fragment,
    try_visit_native_forward_occurrences,
    visit_python_multi_source_occurrences,
)
from api.ptg2_shared_blocks import (
    PTG2SharedBlockError,
    decode_dense_source_header,
    dense_source_key_bits,
    read_strict_uvarint,
)
from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.models import (
    _ForwardFragmentCursor,
    _ForwardFragmentValidation,
    _ForwardShardVisitOptions,
    _PreparedProviderSetFilter,
)
from api.ptg_serving.sidecars.shards import (
    _decode_serving_binary_payload,
    _forward_provider_range_for_block,
    _normalized_code_key,
    _prepare_provider_set_filter,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


def _decode_forward_occurrences(
    fragment_bytes: bytes,
    cursor: int,
    *,
    source_count: int,
    source_bits: int,
) -> tuple[list[tuple[int, int]], int]:
    """Decode and validate one provider set's ordered price/source pairs."""

    occurrences: list[tuple[int, int]] = []
    cursor, _last_occurrence = sidecars_override("_visit_forward_occurrences", _visit_forward_occurrences)(
        fragment_bytes,
        cursor,
        source_count=source_count,
        source_bits=source_bits,
        occurrence_consumer=lambda price_key, source_key: occurrences.append((price_key, source_key)),
    )
    return occurrences, cursor


def _dense_source_vector_view(
    payload: bytes,
    offset: int,
    *,
    entry_count: int,
    source_count: int,
    source_bits: int,
) -> tuple[memoryview, int]:
    """Validate one packed source vector without expanding it."""

    if int(source_bits) != dense_source_key_bits(source_count):
        raise PTG2SharedBlockError("PTG2 v3 grouped by-code source vector width is invalid")
    total_bits = int(entry_count) * int(source_bits)
    byte_count = (total_bits + 7) // 8
    end = int(offset) + byte_count
    if end > len(payload):
        raise PTG2SharedBlockError("PTG2 v3 grouped by-code source vector is truncated")
    encoded = memoryview(payload)[int(offset) : end]
    if total_bits % 8 and encoded and int(encoded[-1]) >> (total_bits % 8):
        raise PTG2SharedBlockError("PTG2 v3 grouped by-code source vector has non-zero padding bits")
    return encoded, end


def _dense_source_key_at(
    encoded: memoryview,
    entry_index: int,
    *,
    source_count: int,
    source_bits: int,
) -> int:
    source_key = 0
    bit_offset = int(entry_index) * int(source_bits)
    for source_bit in range(int(source_bits)):
        if int(encoded[bit_offset // 8]) & (1 << (bit_offset % 8)):
            source_key |= 1 << source_bit
        bit_offset += 1
    if source_key >= int(source_count):
        raise PTG2SharedBlockError("PTG2 v3 grouped by-code source key is out of range")
    return source_key


_DEFAULT_READ_STRICT_UVARINT, _DEFAULT_DECODE_DENSE_SOURCE_HEADER = read_strict_uvarint, decode_dense_source_header


_DEFAULT_DENSE_SOURCE_KEY_AT = _dense_source_key_at


def _visit_single_source_forward_occurrences(
    fragment_bytes: bytes,
    cursor: int,
    *,
    price_key_count: int,
    occurrence_consumer: Callable[[int, int], None] | None,
    first_occurrence_consumer: Callable[[int, int], None] | None,
    price_item_count: int | None,
    previous_occurrence: tuple[int, int] | None,
    read_uvarint: Callable[[bytes | bytearray | memoryview, int], tuple[int, int]] | None = None,
) -> tuple[int, tuple[int, int]]:
    """Validate and deliver zero-bit source occurrences in one pass."""

    if price_key_count <= 0:
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code occurrence count is invalid")
    uvarint_reader = read_uvarint or sidecars_override("read_strict_uvarint", read_strict_uvarint)
    for price_index in range(price_key_count):
        price_key, cursor = uvarint_reader(fragment_bytes, cursor)
        if price_key > 2**32 - 1 or (price_item_count is not None and price_key >= int(price_item_count)):
            raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code price key is out of range")
        occurrence = (price_key, 0)
        if previous_occurrence is not None and occurrence < previous_occurrence:
            raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code occurrences are not ordered")
        previous_occurrence = occurrence
        if price_index == 0 and first_occurrence_consumer is not None:
            first_occurrence_consumer(price_key, 0)
        if occurrence_consumer is not None:
            occurrence_consumer(price_key, 0)
    if previous_occurrence is None:
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code occurrence count is invalid")
    _encoded_sources, source_vector_end = _dense_source_vector_view(
        fragment_bytes,
        cursor,
        entry_count=price_key_count,
        source_count=1,
        source_bits=0,
    )
    return source_vector_end, previous_occurrence


def _validated_forward_price_key_array(
    fragment_bytes: bytes,
    cursor: int,
    *,
    price_key_count: int,
    price_item_count: int | None,
    read_uvarint: Callable[[bytes | bytearray | memoryview, int], tuple[int, int]] | None = None,
) -> tuple[array, int]:
    """Decode bounded price keys needed by a packed multi-source vector."""

    uvarint_reader = read_uvarint or sidecars_override("read_strict_uvarint", read_strict_uvarint)
    price_key_array = array("I")
    for _price_index in range(price_key_count):
        price_key, cursor = uvarint_reader(fragment_bytes, cursor)
        if price_key > 2**32 - 1 or (price_item_count is not None and price_key >= int(price_item_count)):
            raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code price key is out of range")
        price_key_array.append(price_key)
    return price_key_array, cursor


@dataclass(frozen=True)
class _ForwardDecodeHooks:
    read_uvarint: Callable[[bytes | bytearray | memoryview, int], tuple[int, int]]
    dense_source_key_at: Callable[..., int]
    visit_occurrences: Callable[..., tuple[int, tuple[int, int]]]
    try_native_occurrences: Callable[..., tuple[int, tuple[int, int]] | None]


def _resolved_forward_decode_hooks() -> _ForwardDecodeHooks:
    return _ForwardDecodeHooks(
        read_uvarint=sidecars_override("read_strict_uvarint", read_strict_uvarint),
        dense_source_key_at=sidecars_override("_dense_source_key_at", _dense_source_key_at),
        visit_occurrences=sidecars_override("_visit_forward_occurrences", _visit_forward_occurrences),
        try_native_occurrences=sidecars_override(
            "try_visit_native_forward_occurrences", try_visit_native_forward_occurrences
        ),
    )


def _try_native_occurrences_with_hooks(
    fragment_bytes: bytes,
    cursor: int,
    source_shape: tuple[int, int],
    occurrence_bounds: tuple[int | None, tuple[int, int] | None],
    consumers: tuple[Callable[[int, int], None] | None, Callable[[int, int], None] | None],
    hooks: _ForwardDecodeHooks,
) -> tuple[int, tuple[int, int]] | None:
    if (
        consumers[0] is not None
        or hooks.read_uvarint is not _DEFAULT_READ_STRICT_UVARINT
        or hooks.dense_source_key_at is not _DEFAULT_DENSE_SOURCE_KEY_AT
    ):
        return None
    return hooks.try_native_occurrences(
        fragment_bytes,
        cursor,
        source_shape,
        occurrence_bounds,
        consumers,
        (PTG2SharedBlockError, PTG2ManifestArtifactError),
    )


def _visit_forward_occurrences_with_hooks(
    fragment_bytes: bytes,
    cursor: int,
    source_shape: tuple[int, int],
    occurrence_bounds: tuple[int | None, tuple[int, int] | None],
    consumers: tuple[Callable[[int, int], None] | None, Callable[[int, int], None] | None],
    hooks: _ForwardDecodeHooks,
) -> tuple[int, tuple[int, int]]:
    """Validate occurrences using hooks resolved once per fragment."""

    native_result = _try_native_occurrences_with_hooks(
        fragment_bytes, cursor, source_shape, occurrence_bounds, consumers, hooks
    )
    if native_result is not None:
        return native_result
    source_count, source_bits = source_shape
    price_item_count, previous_occurrence = occurrence_bounds
    occurrence_consumer, first_occurrence_consumer = consumers
    price_key_count, cursor = hooks.read_uvarint(fragment_bytes, cursor)
    if price_key_count <= 0:
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code occurrence count is invalid")
    if source_count == 1 and source_bits == 0:
        return _visit_single_source_forward_occurrences(
            fragment_bytes,
            cursor,
            price_key_count=price_key_count,
            occurrence_consumer=occurrence_consumer,
            first_occurrence_consumer=first_occurrence_consumer,
            price_item_count=price_item_count,
            previous_occurrence=previous_occurrence,
            read_uvarint=hooks.read_uvarint,
        )
    price_key_array, cursor = _validated_forward_price_key_array(
        fragment_bytes,
        cursor,
        price_key_count=price_key_count,
        price_item_count=price_item_count,
        read_uvarint=hooks.read_uvarint,
    )
    encoded_sources, source_vector_end = _dense_source_vector_view(
        fragment_bytes, cursor, entry_count=price_key_count, source_count=source_count, source_bits=source_bits
    )
    last_occurrence = visit_python_multi_source_occurrences(
        price_key_array,
        encoded_sources,
        hooks.dense_source_key_at,
        source_shape,
        previous_occurrence,
        consumers,
        PTG2ManifestArtifactError,
    )
    return source_vector_end, last_occurrence


def _visit_forward_occurrences(
    fragment_bytes: bytes,
    cursor: int,
    *,
    source_count: int,
    source_bits: int,
    occurrence_consumer: Callable[[int, int], None] | None,
    first_occurrence_consumer: Callable[[int, int], None] | None = None,
    price_item_count: int | None = None,
    previous_occurrence: tuple[int, int] | None = None,
) -> tuple[int, tuple[int, int]]:
    """Validate occurrences with constant temporary memory."""

    return _visit_forward_occurrences_with_hooks(
        fragment_bytes,
        cursor,
        (source_count, source_bits),
        (price_item_count, previous_occurrence),
        (occurrence_consumer, first_occurrence_consumer),
        _resolved_forward_decode_hooks(),
    )


_DEFAULT_VISIT_FORWARD_OCCURRENCES = _visit_forward_occurrences


def _has_default_forward_fragment_hooks() -> bool:
    return (
        sidecars_override("_visit_forward_occurrences", _visit_forward_occurrences)
        is _DEFAULT_VISIT_FORWARD_OCCURRENCES
        and sidecars_override("decode_dense_source_header", decode_dense_source_header)
        is _DEFAULT_DECODE_DENSE_SOURCE_HEADER
        and sidecars_override("read_strict_uvarint", read_strict_uvarint) is _DEFAULT_READ_STRICT_UVARINT
        and sidecars_override("_dense_source_key_at", _dense_source_key_at) is _DEFAULT_DENSE_SOURCE_KEY_AT
    )


def _visit_forward_provider_with_hooks(
    fragment_bytes: bytes,
    cursor: int,
    provider_set_key: int,
    fragment_cursor: _ForwardFragmentCursor,
    *,
    source_shape: tuple[int, int],
    provider_filter: AbstractSet[int] | None,
    validation: _ForwardFragmentValidation,
    consumers_and_hooks: tuple[
        Callable[[int, int, int], None],
        Callable[[int, int, int], None] | None,
        _ForwardDecodeHooks,
    ],
) -> tuple[int, _ForwardFragmentCursor]:
    occurrence_consumer, first_occurrence_consumer, hooks = consumers_and_hooks
    provider_delta, cursor = hooks.read_uvarint(fragment_bytes, cursor)
    provider_set_key += provider_delta
    require_forward_provider_key(
        provider_set_key, fragment_cursor.provider_set_key, validation, PTG2ManifestArtifactError
    )
    provider_consumers = forward_provider_consumers(
        provider_set_key,
        validation.source_filter,
        occurrence_consumer if provider_filter is None or provider_set_key in provider_filter else None,
        first_occurrence_consumer,
    )
    previous_occurrence = fragment_cursor.occurrence if fragment_cursor.provider_set_key == provider_set_key else None
    if hooks.visit_occurrences is _DEFAULT_VISIT_FORWARD_OCCURRENCES:
        cursor, previous_occurrence = _visit_forward_occurrences_with_hooks(
            fragment_bytes,
            cursor,
            source_shape,
            (validation.price_item_count, previous_occurrence),
            provider_consumers,
            hooks,
        )
    else:
        source_count, source_bits = source_shape
        cursor, previous_occurrence = hooks.visit_occurrences(
            fragment_bytes,
            cursor,
            source_count=source_count,
            source_bits=source_bits,
            occurrence_consumer=provider_consumers[0],
            first_occurrence_consumer=provider_consumers[1],
            price_item_count=validation.price_item_count,
            previous_occurrence=previous_occurrence,
        )
    return cursor, _ForwardFragmentCursor(provider_set_key, previous_occurrence)


def _visit_forward_provider(
    fragment_bytes: bytes,
    cursor: int,
    provider_set_key: int,
    fragment_cursor: _ForwardFragmentCursor,
    *,
    source_shape: tuple[int, int],
    provider_filter: AbstractSet[int] | None,
    validation: _ForwardFragmentValidation,
    consumers: tuple[Callable[[int, int, int], None], Callable[[int, int, int], None] | None],
) -> tuple[int, _ForwardFragmentCursor]:
    return _visit_forward_provider_with_hooks(
        fragment_bytes,
        cursor,
        provider_set_key,
        fragment_cursor,
        source_shape=source_shape,
        provider_filter=provider_filter,
        validation=validation,
        consumers_and_hooks=(consumers[0], consumers[1], _resolved_forward_decode_hooks()),
    )


def _visit_forward_fragment_unchecked(
    fragment_row: Mapping[str, Any],
    *,
    provider_filter: AbstractSet[int] | None,
    fragment_cursor: _ForwardFragmentCursor,
    validation: _ForwardFragmentValidation,
    occurrence_consumer: Callable[[int, int, int], None],
    first_occurrence_consumer: Callable[[int, int, int], None] | None = None,
) -> tuple[_ForwardFragmentCursor, int]:
    """Validate one grouped fragment and visit selected occurrences."""

    fragment_bytes = sidecars_override("_decode_serving_binary_payload", _decode_serving_binary_payload)(fragment_row)
    entry_count = int(fragment_row.get("entry_count") or 0)
    if sidecars_override("_has_default_forward_fragment_hooks", _has_default_forward_fragment_hooks)():
        native_result = sidecars_override("try_visit_native_forward_fragment", try_visit_native_forward_fragment)(
            fragment_bytes,
            entry_count,
            validation,
            fragment_cursor,
            provider_filter,
            (occurrence_consumer, first_occurrence_consumer),
            (PTG2SharedBlockError, PTG2ManifestArtifactError),
        )
        if native_result is not None:
            return _ForwardFragmentCursor(native_result[0], native_result[1]), native_result[2]
    source_count, source_bits, cursor = sidecars_override(
        "decode_dense_source_header",
        decode_dense_source_header,
    )(
        fragment_bytes,
        0,
        format_version=2,
        expected_source_count=validation.expected_source_count,
    )
    if entry_count <= 0:
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragment has an invalid entry count")
    hooks = _resolved_forward_decode_hooks()
    provider_set_key = 0
    for provider_index in range(entry_count):
        cursor, fragment_cursor = _visit_forward_provider_with_hooks(
            fragment_bytes,
            cursor,
            provider_set_key,
            fragment_cursor,
            source_shape=(source_count, source_bits),
            provider_filter=provider_filter,
            validation=validation,
            consumers_and_hooks=(
                occurrence_consumer,
                first_occurrence_consumer if provider_index == 0 else None,
                hooks,
            ),
        )
        assert fragment_cursor.provider_set_key is not None
        provider_set_key = fragment_cursor.provider_set_key
    if cursor != len(fragment_bytes):
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragment has trailing bytes")
    if fragment_cursor.occurrence is None:
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragment has no occurrences")
    return fragment_cursor, source_count


def _decode_forward_fragment_unchecked(
    fragment_row: Mapping[str, Any],
    *,
    provider_filter: AbstractSet[int] | None,
    expected_source_count: int | None,
    previous_provider_set_key: int | None,
    previous_occurrence: tuple[int, int] | None,
    provider_key_min: int | None = None,
    provider_key_max: int | None = None,
    price_item_count: int | None = None,
) -> tuple[list[tuple[int, int, int]], int, tuple[int, int], int]:
    """Decode one grouped strict V3 forward fragment."""

    decoded_keys: list[tuple[int, int, int]] = []
    fragment_cursor, source_count = sidecars_override(
        "_visit_forward_fragment_unchecked",
        _visit_forward_fragment_unchecked,
    )(
        fragment_row,
        provider_filter=provider_filter,
        fragment_cursor=_ForwardFragmentCursor(previous_provider_set_key, previous_occurrence),
        validation=_ForwardFragmentValidation(
            expected_source_count,
            price_item_count,
            provider_key_min,
            provider_key_max,
            allow_unbounded_native=True,
        ),
        occurrence_consumer=lambda provider_key, price_key, source_key: decoded_keys.append(
            (provider_key, price_key, source_key)
        ),
    )
    if fragment_cursor.provider_set_key is None or fragment_cursor.occurrence is None:
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragment has no ordering state")
    return decoded_keys, fragment_cursor.provider_set_key, fragment_cursor.occurrence, source_count


_decode_serving_binary_by_code_record_unchecked = _decode_forward_fragment_unchecked


def _decode_serving_binary_by_code_record(
    fragment_row: Mapping[str, Any],
    *,
    provider_filter: AbstractSet[int] | None,
    expected_source_count: int | None,
    previous_provider_set_key: int | None,
    previous_occurrence: tuple[int, int] | None,
    provider_key_min: int | None = None,
    provider_key_max: int | None = None,
    price_item_count: int | None = None,
) -> tuple[list[tuple[int, int, int]], int, tuple[int, int], int]:
    try:
        return sidecars_override(
            "_decode_serving_binary_by_code_record_unchecked",
            _decode_serving_binary_by_code_record_unchecked,
        )(
            fragment_row,
            provider_filter=provider_filter,
            expected_source_count=expected_source_count,
            previous_provider_set_key=previous_provider_set_key,
            previous_occurrence=previous_occurrence,
            provider_key_min=provider_key_min,
            provider_key_max=provider_key_max,
            price_item_count=price_item_count,
        )
    except PTG2ManifestArtifactError:
        raise
    except Exception as exc:
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragment is corrupt") from exc


def _visit_serving_binary_by_code_record(
    fragment_row: Mapping[str, Any],
    *,
    provider_filter: AbstractSet[int] | None,
    fragment_cursor: _ForwardFragmentCursor,
    validation: _ForwardFragmentValidation,
    occurrence_consumer: Callable[[int, int, int], None],
    first_occurrence_consumer: Callable[[int, int, int], None] | None = None,
) -> tuple[_ForwardFragmentCursor, int]:
    try:
        return sidecars_override(
            "_visit_forward_fragment_unchecked",
            _visit_forward_fragment_unchecked,
        )(
            fragment_row,
            provider_filter=provider_filter,
            fragment_cursor=fragment_cursor,
            validation=validation,
            occurrence_consumer=occurrence_consumer,
            first_occurrence_consumer=first_occurrence_consumer,
        )
    except PTG2ManifestArtifactError:
        raise
    except Exception as exc:
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragment is corrupt") from exc


def _decode_serving_binary_code_records(
    fragment_rows: Iterable[Mapping[str, Any]],
    *,
    provider_set_keys: Iterable[int] | None,
    expected_source_count: int | None = None,
    provider_key_min: int | None = None,
    provider_key_max: int | None = None,
    price_item_count: int | None = None,
    source_keys: Iterable[int] | None = None,
) -> list[tuple[int, int, int]]:
    decoded_keys, _source_count = _decode_code_records_with_source_count(
        fragment_rows,
        provider_set_keys=provider_set_keys,
        expected_source_count=expected_source_count,
        provider_key_min=provider_key_min,
        provider_key_max=provider_key_max,
        price_item_count=price_item_count,
        source_keys=source_keys,
    )
    return decoded_keys


def _decode_code_records_with_source_count(
    fragment_rows: Iterable[Mapping[str, Any]],
    *,
    provider_set_keys: Iterable[int] | None,
    expected_source_count: int | None = None,
    provider_key_min: int | None = None,
    provider_key_max: int | None = None,
    price_item_count: int | None = None,
    source_keys: Iterable[int] | None = None,
) -> tuple[list[tuple[int, int, int]], int | None]:
    decoded_keys: list[tuple[int, int, int]] = []
    observed_source_count = sidecars_override(
        "_visit_code_records_with_source_count",
        _visit_code_records_with_source_count,
    )(
        fragment_rows,
        provider_set_keys=provider_set_keys,
        expected_source_count=expected_source_count,
        provider_key_min=provider_key_min,
        provider_key_max=provider_key_max,
        price_item_count=price_item_count,
        source_keys=source_keys,
        occurrence_consumer=lambda provider_key, price_key, source_key: decoded_keys.append(
            (provider_key, price_key, source_key)
        ),
    )
    return decoded_keys, observed_source_count


def _normalized_source_filter(
    source_keys: Iterable[int] | None,
    expected_source_count: int | None,
) -> frozenset[int] | None:
    if source_keys is None:
        return None
    normalized_source_keys: set[int] = set()
    for raw_source_key in source_keys:
        if isinstance(raw_source_key, bool):
            raise PTG2ManifestArtifactError("PTG2 batch source filter contains an invalid source key")
        try:
            source_key = int(raw_source_key)
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 batch source filter contains an invalid source key") from exc
        if source_key < 0 or (expected_source_count is not None and source_key >= int(expected_source_count)):
            raise PTG2ManifestArtifactError("PTG2 batch source filter contains an invalid source key")
        normalized_source_keys.add(source_key)
    return frozenset(normalized_source_keys)


def _ordered_forward_fragments(
    fragment_rows: Iterable[Mapping[str, Any]],
) -> tuple[Mapping[str, Any], ...]:
    ordered_fragments = tuple(
        sorted(
            fragment_rows,
            key=lambda fragment_row: int(fragment_row.get("block_no") or 0),
        )
    )
    fragment_numbers = tuple(int(fragment_row.get("block_no") or 0) for fragment_row in ordered_fragments)
    if fragment_numbers != tuple(range(len(ordered_fragments))):
        raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragments are not contiguous")
    return ordered_fragments


def _visit_code_records_with_source_count(
    fragment_rows: Iterable[Mapping[str, Any]],
    *,
    provider_set_keys: Iterable[int] | _PreparedProviderSetFilter | None,
    occurrence_consumer: Callable[[int, int, int], None],
    expected_source_count: int | None = None,
    provider_key_min: int | None = None,
    provider_key_max: int | None = None,
    price_item_count: int | None = None,
    source_keys: Iterable[int] | None = None,
) -> int | None:
    """Validate ordered fragments while sending selected rows to one sink."""

    provider_filter = (
        provider_set_keys
        if isinstance(provider_set_keys, _PreparedProviderSetFilter)
        else _prepare_provider_set_filter(provider_set_keys)
    )
    source_filter = _normalized_source_filter(
        source_keys,
        expected_source_count,
    )
    largest_source_key = max(source_filter) if source_filter else None
    ordered_fragments = _ordered_forward_fragments(fragment_rows)
    fragment_validation = _ForwardFragmentValidation(
        expected_source_count=expected_source_count,
        price_item_count=price_item_count,
        provider_key_min=provider_key_min,
        provider_key_max=provider_key_max,
        source_filter=source_filter,
    )
    fragment_cursor = _ForwardFragmentCursor()
    observed_source_count: int | None = None
    visit_record_fn = sidecars_override("_visit_serving_binary_by_code_record", _visit_serving_binary_by_code_record)
    for fragment_row in ordered_fragments:
        fragment_cursor, fragment_source_count = visit_record_fn(
            fragment_row,
            provider_filter=provider_filter.keys,
            fragment_cursor=fragment_cursor,
            validation=fragment_validation,
            occurrence_consumer=occurrence_consumer,
        )
        if largest_source_key is not None and largest_source_key >= fragment_source_count:
            raise PTG2ManifestArtifactError("PTG2 batch source filter contains an invalid source key")
        if observed_source_count not in (None, fragment_source_count):
            raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragments disagree on source_count")
        observed_source_count = fragment_source_count
    return observed_source_count


def _decode_forward_shards_for_code(
    fragment_rows: Iterable[Mapping[str, Any]],
    *,
    code_key: int,
    expected_block_keys: Iterable[int],
    provider_set_keys: Iterable[int] | None,
    expected_source_count: int | None,
    price_item_count: int,
    provider_shard_span: int | None = None,
    source_keys: Iterable[int] | None = None,
) -> list[tuple[int, int, int]]:
    decoded_keys: list[tuple[int, int, int]] = []
    _visit_forward_shards_for_code(
        fragment_rows,
        options=_ForwardShardVisitOptions(
            code_key=code_key,
            expected_block_keys=expected_block_keys,
            provider_set_keys=provider_set_keys,
            expected_source_count=expected_source_count,
            price_item_count=price_item_count,
            provider_shard_span=provider_shard_span,
            source_keys=source_keys,
        ),
        occurrence_consumer=lambda provider_key, price_key, source_key: decoded_keys.append(
            (provider_key, price_key, source_key)
        ),
    )
    return decoded_keys


def _visit_forward_shards_for_code(
    fragment_rows: Iterable[Mapping[str, Any]],
    *,
    options: _ForwardShardVisitOptions,
    occurrence_consumer: Callable[[int, int, int], None],
) -> None:
    """Validate one code's selected shards and stream retained occurrences."""

    normalized_code_key = _normalized_code_key(options.code_key)
    prepared_provider_filter = _prepare_provider_set_filter(options.provider_set_keys)
    expected_keys = tuple(sorted({int(key) for key in options.expected_block_keys}))
    expected_key_set = set(expected_keys)
    fragments_by_block: dict[int, list[Mapping[str, Any]]] = {}
    provider_range_fn = sidecars_override("_forward_provider_range_for_block", _forward_provider_range_for_block)
    for fragment_row in fragment_rows:
        block_key = int(fragment_row.get("block_key") or 0)
        if block_key not in expected_key_set:
            raise PTG2ManifestArtifactError("PTG2 v3 forward read returned an unexpected shard block")
        provider_range_fn(
            normalized_code_key,
            block_key,
            options.provider_shard_span,
        )
        fragments_by_block.setdefault(block_key, []).append(fragment_row)

    visit_records_fn = sidecars_override(
        "_visit_code_records_with_source_count",
        _visit_code_records_with_source_count,
    )
    observed_source_count: int | None = None
    for block_key in sorted(fragments_by_block):
        provider_key_min, provider_key_max = provider_range_fn(
            normalized_code_key,
            block_key,
            options.provider_shard_span,
        )
        shard_source_count = visit_records_fn(
            fragments_by_block[block_key],
            provider_set_keys=prepared_provider_filter,
            occurrence_consumer=occurrence_consumer,
            expected_source_count=options.expected_source_count,
            provider_key_min=provider_key_min,
            provider_key_max=provider_key_max,
            price_item_count=options.price_item_count,
            source_keys=options.source_keys,
        )
        if observed_source_count not in (None, shard_source_count):
            raise PTG2ManifestArtifactError("PTG2 v3 forward shards disagree on source_count")
        observed_source_count = shard_source_count

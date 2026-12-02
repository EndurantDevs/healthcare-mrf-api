# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Pure structural admission for retained UHC formulary JSON payloads."""

from __future__ import annotations

from pathlib import Path
from typing import Any, BinaryIO, Callable, Iterator

import ijson
from ijson.backends import python as strict_ijson

try:
    import ptg2_address_canon as _native_stream
except ImportError:
    _native_stream = None

_DEFAULT_IJSON_BASIC_PARSE = ijson.basic_parse
_DEFAULT_STRICT_BASIC_PARSE = getattr(strict_ijson, "basic_parse", None)


class UHCDrugPayloadError(ValueError):
    """Reject a payload without exposing its contents."""


MAX_JSON_NESTING_DEPTH = 32
MAX_JSON_RECORD_BYTES = 67_108_864
MAX_JSON_SCALAR_BYTES = 1_048_576
_SOURCE_JSON_ERRORS = (ijson.JSONError, ValueError, ArithmeticError, SystemError)
_SURROGATE_ESCAPE_PREFIXES = tuple(f"\\ud{suffix}".encode() for suffix in "89abcdef")


def _is_root_array_item_start(event_name: str) -> bool:
    if event_name == "end_array":
        return False
    if event_name != "start_map":
        raise UHCDrugPayloadError("array item is not an object")
    return True


def _require_unique_map_key(
    container_keys: list[set[str] | None],
    event_value: object,
) -> None:
    current_keys = container_keys[-1]
    if current_keys is None or event_value in current_keys:
        raise UHCDrugPayloadError("duplicate JSON key is invalid")
    current_keys.add(event_value)


def _close_map(container_keys: list[set[str] | None]) -> None:
    if container_keys[-1] is None:
        raise UHCDrugPayloadError("JSON nesting is invalid")
    container_keys.pop()


def _close_array(container_keys: list[set[str] | None]) -> None:
    if container_keys[-1] is not None:
        raise UHCDrugPayloadError("JSON nesting is invalid")
    container_keys.pop()


def _apply_container_event(
    container_keys: list[set[str] | None],
    event_name: str,
    event_value: object,
) -> None:
    if event_name == "map_key":
        _require_unique_map_key(container_keys, event_value)
        return
    if event_name == "start_map":
        container_keys.append(set())
        return
    if event_name == "start_array":
        container_keys.append(None)
        return
    if event_name == "end_map":
        _close_map(container_keys)
        return
    if event_name == "end_array":
        _close_array(container_keys)


def _json_event_bytes(event_name: str, event_value: object) -> int:
    if event_name in {"string", "map_key"}:
        if type(event_value) is not str:
            raise UHCDrugPayloadError("JSON scalar is invalid")
        scalar_byte_count = len(event_value.encode("utf-8"))
        if scalar_byte_count > MAX_JSON_SCALAR_BYTES:
            raise UHCDrugPayloadError("JSON scalar is too large")
        return scalar_byte_count + 2
    if event_name in {"number", "boolean", "null"}:
        try:
            return len(str(event_value).encode("utf-8")) + 1
        except ValueError, ArithmeticError, SystemError:
            raise UHCDrugPayloadError("JSON scalar is invalid") from None
    return 1


def _object_array_item_count(
    parser: Iterator[tuple[str, Any]],
    cancel_check: Callable[[], None] | None,
) -> int:
    item_count = 0
    item_byte_count = 0
    container_keys: list[set[str] | None] = [None]
    event_index = 0
    while True:
        if cancel_check is not None and event_index > 0 and event_index % 1_024 == 0:
            cancel_check()
        try:
            event_name, event_value = next(parser)
            event_index += 1
            if len(container_keys) == 1:
                if not _is_root_array_item_start(event_name):
                    return item_count
                item_count += 1
                item_byte_count = _json_event_bytes(event_name, event_value)
                container_keys.append(set())
                continue
            item_byte_count += _json_event_bytes(event_name, event_value)
            if item_byte_count > MAX_JSON_RECORD_BYTES:
                raise UHCDrugPayloadError("JSON record is too large")
            _apply_container_event(container_keys, event_name, event_value)
            if len(container_keys) > MAX_JSON_NESTING_DEPTH:
                raise UHCDrugPayloadError("JSON nesting is invalid")
        except StopIteration:
            break
        except UHCDrugPayloadError:
            raise
        except _SOURCE_JSON_ERRORS:
            raise UHCDrugPayloadError("UHC drug JSON structure is invalid") from None
    raise UHCDrugPayloadError("root array is incomplete")


def _has_surrogate_escape(
    input_file: BinaryIO,
    cancel_check: Callable[[], None] | None,
) -> bool:
    overlap = b""
    has_surrogate_escape = False
    chunk_scanner = getattr(_native_stream, "uhc_chunk_has_surrogate_escape", None)
    while source_chunk := input_file.read(1_048_576):
        if cancel_check is not None:
            cancel_check()
        if chunk_scanner is not None:
            has_chunk_surrogate, overlap = chunk_scanner(overlap, source_chunk)
            if has_chunk_surrogate:
                has_surrogate_escape = True
            continue
        lowered_chunk = (overlap + source_chunk).lower()
        if any(prefix in lowered_chunk for prefix in _SURROGATE_ESCAPE_PREFIXES):
            has_surrogate_escape = True
        overlap = lowered_chunk[-3:]
    return has_surrogate_escape


def _seekable_surrogate_escape(
    input_file: BinaryIO,
    cancel_check: Callable[[], None] | None,
) -> bool | None:
    try:
        start_offset = input_file.tell()
        input_file.seek(start_offset)
    except AttributeError, OSError:
        return None
    try:
        return _has_surrogate_escape(input_file, cancel_check)
    finally:
        input_file.seek(start_offset)


def _can_use_native_uhc_validator() -> bool:
    return (
        callable(getattr(_native_stream, "uhc_count_drug_stream_items", None))
        and ijson.basic_parse is _DEFAULT_IJSON_BASIC_PARSE
        and getattr(strict_ijson, "basic_parse", None) is _DEFAULT_STRICT_BASIC_PARSE
    )


def count_uhc_drug_stream_items(
    input_file: BinaryIO,
    *,
    cancel_check: Callable[[], None] | None = None,
    has_surrogate_escape: bool | None = None,
) -> int:
    """Validate one stream and return its exact nonzero top-level item count."""

    if cancel_check is not None:
        cancel_check()
    native_counter = getattr(_native_stream, "uhc_count_drug_stream_items", None)
    if _can_use_native_uhc_validator() and callable(native_counter):
        try:
            return int(
                native_counter(
                    input_file,
                    int(MAX_JSON_NESTING_DEPTH),
                    int(MAX_JSON_RECORD_BYTES),
                    int(MAX_JSON_SCALAR_BYTES),
                    cancel_check,
                )
            )
        except ValueError as exc:
            if str(exc).startswith("uhc_invalid:"):
                raise UHCDrugPayloadError("UHC drug JSON structure is invalid") from None
            raise
    if has_surrogate_escape is None:
        has_surrogate_escape = _seekable_surrogate_escape(input_file, cancel_check)
    parser_backend = strict_ijson if has_surrogate_escape is not False else ijson
    parser = iter(parser_backend.basic_parse(input_file, use_float=False))
    try:
        first_event, _first_value = next(parser)
    except (StopIteration, *_SOURCE_JSON_ERRORS):
        raise UHCDrugPayloadError("UHC drug JSON structure is invalid") from None
    if first_event != "start_array":
        raise UHCDrugPayloadError("UHC drug JSON structure is invalid")
    try:
        item_count = _object_array_item_count(parser, cancel_check)
    except UHCDrugPayloadError:
        raise UHCDrugPayloadError("UHC drug JSON structure is invalid") from None
    try:
        trailing_event = next(parser, None)
    except _SOURCE_JSON_ERRORS:
        raise UHCDrugPayloadError("UHC drug JSON structure is invalid") from None
    if trailing_event is not None or item_count <= 0:
        raise UHCDrugPayloadError("UHC drug JSON structure is invalid")
    if cancel_check is not None:
        cancel_check()
    return item_count


def count_reopenable_uhc_drug_stream_items(
    open_input: Callable[[], Any],
    *,
    cancel_check: Callable[[], None] | None = None,
) -> int:
    """Validate one reopenable stream without buffering retained bytes."""

    with open_input() as scan_file:
        has_surrogate_escape = _has_surrogate_escape(scan_file, cancel_check)
    with open_input() as input_file:
        return count_uhc_drug_stream_items(
            input_file,
            cancel_check=cancel_check,
            has_surrogate_escape=has_surrogate_escape,
        )


def uhc_drug_object_array_item_count(
    source_path: Path,
    *,
    cancel_check: Callable[[], None] | None = None,
) -> int:
    """Return the nonzero item count for one complete top-level object array."""

    native_path_counter = getattr(_native_stream, "uhc_count_drug_path_items", None)
    if cancel_check is None and _can_use_native_uhc_validator() and callable(native_path_counter):
        try:
            return int(
                native_path_counter(
                    str(source_path),
                    int(MAX_JSON_NESTING_DEPTH),
                    int(MAX_JSON_RECORD_BYTES),
                    int(MAX_JSON_SCALAR_BYTES),
                )
            )
        except OSError, ValueError:
            raise UHCDrugPayloadError("UHC drug JSON structure is invalid") from None
    try:
        with source_path.open("rb") as input_file:
            return count_uhc_drug_stream_items(
                input_file,
                cancel_check=cancel_check,
            )
    except OSError:
        raise UHCDrugPayloadError("UHC drug JSON structure is invalid") from None


__all__ = (
    "MAX_JSON_RECORD_BYTES",
    "MAX_JSON_SCALAR_BYTES",
    "UHCDrugPayloadError",
    "count_reopenable_uhc_drug_stream_items",
    "count_uhc_drug_stream_items",
    "uhc_drug_object_array_item_count",
)

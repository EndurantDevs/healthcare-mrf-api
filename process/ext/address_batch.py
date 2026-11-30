# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Bounded native address preparation with explicit SQL fallback markers."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Sequence
from typing import Any

from process.ext import address_fast

MAX_ROWS = 25_000
# Payload bytes; MAX_ROWS separately bounds fixed-width container overhead.
MAX_INPUT_BYTES = 16 * 1024 * 1024
MAX_FIELD_BYTES = 1024 * 1024
RESULT_FIELDS = frozenset(
    {
        "address_key",
        "identity_key",
        "premise_key",
        "premise_identity_key",
        "line1_norm",
        "unit_norm",
        "city_norm",
        "state_code",
        "zip5",
        "zip4",
        "country_code",
        "formatted_address",
        "entity_street_key",
        "entity_line1_norm",
        "entity_line2_norm",
        "entity_city_norm",
        "entity_state_code",
        "entity_zip5",
        "entity_country_norm",
        "entity_keyable",
    }
)
logger = logging.getLogger(__name__)


def is_native_available() -> bool:
    """Let callers retain SQL without creating unused address scratch."""
    return callable(getattr(address_fast._fast_module(), "prepare_address_batch", None))


def _utf8_byte_length(field_text: str) -> int:
    return len(field_text) if field_text.isascii() else len(field_text.encode("utf-8"))


def _bounded_rows(address_rows: Iterable[Sequence[Any]]) -> list[address_fast.AddressRow]:
    prepared_rows = []
    input_bytes = 0
    for address_row in address_rows:
        if len(prepared_rows) == MAX_ROWS:
            raise ValueError("Address preparation batch exceeds row limit")
        normalized_tuple = address_fast._row_tuple(address_row)
        lengths = [_utf8_byte_length(field_text) for field_text in normalized_tuple if field_text is not None]
        if any(length > MAX_FIELD_BYTES for length in lengths):
            raise ValueError("Address preparation field exceeds byte limit")
        input_bytes += sum(lengths)
        if input_bytes > MAX_INPUT_BYTES:
            raise ValueError("Address preparation batch exceeds byte limit")
        prepared_rows.append(normalized_tuple)
    return prepared_rows


def _is_valid_result(batch_output: Any, expected_rows: int) -> bool:
    return (
        type(batch_output) is list
        and len(batch_output) == expected_rows
        and all(
            entry is None
            or type(entry) is dict
            and entry.keys() == RESULT_FIELDS
            and all(field_val is None or type(field_val) is str for field_val in entry.values())
            for entry in batch_output
        )
    )


def _is_valid_json_result(batch_output: Any, expected_rows: int) -> bool:
    return (
        type(batch_output) is list
        and len(batch_output) == expected_rows
        and all(entry is None or type(entry) is str and entry.startswith("{") for entry in batch_output)
    )


def _is_valid_formatted_result(batch_output: Any, expected_rows: int) -> bool:
    return (
        type(batch_output) is list
        and len(batch_output) == expected_rows
        and all(
            type(entry) is tuple
            and len(entry) == 2
            and type(entry[0]) is bool
            and (entry[1] is None or (entry[0] and type(entry[1]) is str))
            for entry in batch_output
        )
    )


def prepare_address_batch(rows: Iterable[Sequence[Any]]) -> list[dict[str, str | None] | None] | None:
    """Prepare each distinct tuple once; None retains the caller's SQL calculation."""
    prepared_rows = _bounded_rows(rows)
    if not prepared_rows:
        return []
    native = getattr(address_fast._fast_module(), "prepare_address_batch", None)
    if not callable(native):
        return None
    unique_rows = list(dict.fromkeys(prepared_rows))
    try:
        batch_output = native(unique_rows)
    except Exception:
        logger.warning("Native address preparation failed; retaining SQL fallback")
        return None
    if not _is_valid_result(batch_output, len(unique_rows)):
        logger.warning("Native address preparation output differs; retaining SQL fallback")
        return None
    output_by_input = dict(zip(unique_rows, batch_output, strict=True))
    return [
        None if output_by_input[address_row] is None else output_by_input[address_row].copy()
        for address_row in prepared_rows
    ]


_DEFAULT_PREPARE_ADDRESS_BATCH = prepare_address_batch


def prepare_address_batch_json(
    address_rows: Iterable[Sequence[Any]], *, is_deduplicated: bool = False
) -> list[str | None] | None:
    """Serialize prepared tuples directly in Rust unless prepare_address_batch is overridden."""
    if prepare_address_batch is not _DEFAULT_PREPARE_ADDRESS_BATCH:
        prepared_dicts = prepare_address_batch(address_rows)
        if prepared_dicts is None:
            return None
        return [
            None if entry is None else json.dumps(entry, ensure_ascii=False, separators=(",", ":"))
            for entry in prepared_dicts
        ]
    prepared_rows = _bounded_rows(address_rows)
    if not prepared_rows:
        return []
    fast_module = address_fast._fast_module()
    native_json = getattr(fast_module, "prepare_address_batch_json", None)
    if not callable(native_json):
        prepared_dicts = prepare_address_batch(prepared_rows)
        if prepared_dicts is None:
            return None
        return [
            None if entry is None else json.dumps(entry, ensure_ascii=False, separators=(",", ":"))
            for entry in prepared_dicts
        ]
    unique_rows = prepared_rows if is_deduplicated else list(dict.fromkeys(prepared_rows))
    try:
        encoded_rows = native_json(unique_rows)
    except Exception:
        logger.warning("Native JSON address preparation failed; retaining SQL fallback")
        return None
    if not _is_valid_json_result(encoded_rows, len(unique_rows)):
        logger.warning("Native JSON address preparation output differs; retaining SQL fallback")
        return None
    if is_deduplicated:
        return encoded_rows
    encoded_by_input = dict(zip(unique_rows, encoded_rows, strict=True))
    return [encoded_by_input[address_row] for address_row in prepared_rows]


def format_address_batch(
    address_rows: Iterable[Sequence[Any]], *, is_deduplicated: bool = False
) -> list[tuple[bool, str | None]] | None:
    """Render display labels directly in Rust, returning (is_accepted, label) per tuple."""
    prepared_rows = _bounded_rows(address_rows)
    if not prepared_rows:
        return []
    native_format = getattr(address_fast._fast_module(), "format_address_batch", None)
    if not callable(native_format):
        prepared_dicts = prepare_address_batch(prepared_rows)
        if prepared_dicts is None:
            return None
        return [(entry is not None, None if entry is None else entry["formatted_address"]) for entry in prepared_dicts]
    unique_rows = prepared_rows if is_deduplicated else list(dict.fromkeys(prepared_rows))
    try:
        formatted_rows = native_format(unique_rows)
    except Exception:
        logger.warning("Native address formatting failed; retaining fallback")
        return None
    if not _is_valid_formatted_result(formatted_rows, len(unique_rows)):
        logger.warning("Native address formatting output differs; retaining fallback")
        return None
    if is_deduplicated:
        return formatted_rows
    formatted_by_input = dict(zip(unique_rows, formatted_rows, strict=True))
    return [formatted_by_input[address_row] for address_row in prepared_rows]
